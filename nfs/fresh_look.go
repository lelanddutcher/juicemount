package nfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE SERVER'S FILE AS IT IS NOW.
//
// Before an upload writes over a file on the server it compares that file with
// the one that the save expects. Another file there is a teammate's, and the save
// becomes a conflict copy beside it. That look must not come from a cache.
//
// Through the FUSE mount an lstat does: the kernel keeps attributes for 10 s and
// names for 60 s (health/volume_settings.go), and the save itself fills that cache
// a few seconds before its upload. Every change that a teammate makes in between
// is invisible to lstat, and to fstat of a descriptor that is open.
//
// So lookNow asks Redis, which is what JuiceFS itself acts on: which file the
// name has, and the attributes of that file, in one round trip.
//
// A name is in a folder, and Redis knows folders by their number. The act that
// follows goes through the kernel, which finds the folder by its path. When a
// teammate renamed the folder and made another one under its name, the mirror can
// still have the former number. So the question always goes to the folder that the
// kernel has at the path.
//
// The rules for the callers:
//
//   - The last look comes directly before the act (the rename or the truncate).
//     A rename compares once more in the same step (rename_expect.go); for a
//     truncate the time of one call is left.
//   - What the row records about the server's file (its base, and the upload's
//     record) is read the same way. Two looks from two sources can differ for
//     this Mac's own change.
//   - No answer is never "unchanged": the upload waits and is tried again. An
//     refusal, or an answer that makes no sense, costs a try, so the app shows
//     such a save as paused instead of as waiting for the server.
//
// The engine without a mount has no kernel in between; its look is the answer of
// JuiceFS.

// errServerSilent: Redis did not answer. It counts as a server that is away
// (isInfraUnavailable), so it costs the save none of its tries.
var errServerSilent = fmt.Errorf("the metadata server did not say what the file is now: %w", syscall.ENOTCONN)

// errServerRefuses: Redis answered with an error that waiting does not end.
var errServerRefuses = errors.New("the metadata server refuses to say what the file is now")

// The calls that the kernel can answer from its cache. Tests put a cache there.
var (
	kernelLstat = unix.Lstat
	kernelFstat = unix.Fstat
	// dropCachedBytes makes the next read of a file ask the server.
	dropCachedBytes = (*JuiceMountHandler).refreshContentNow
	// redisFileAt is the question to Redis.
	redisFileAt = (*metadata.RedisClient).FileAt
)

// lookNowTimeout bounds one question to Redis.
const lookNowTimeout = drainBaseProbeTimeout

// lookNow returns the file at name as the server has it now. Only an existing
// regular file costs the round trip.
func (d *Drainer) lookNow(rt drainRoute, name string) (unix.Stat_t, error) {
	st, _, err := d.lookNowWithParent(rt, name)
	return st, err
}

// lookNowWithParent is lookNow, also returning the parent folder inode that
// Redis (or the local test directory) resolved for name.
func (d *Drainer) lookNowWithParent(rt drainRoute, name string) (unix.Stat_t, uint64, error) {
	st, err := d.nsLstatUnix(rt, name)
	if err != nil || rt.active() || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, 0, err
	}
	return d.askServerWithParent(name, st)
}

// askServer puts what Redis has at name into st, the kernel's answer.
func (d *Drainer) askServer(name string, st unix.Stat_t) (unix.Stat_t, error) {
	st, _, err := d.askServerWithParent(name, st)
	return st, err
}

func (d *Drainer) askServerWithParent(name string, st unix.Stat_t) (unix.Stat_t, uint64, error) {
	if d.ns == nil || d.ns.redisClient.Load() == nil {
		var dst unix.Stat_t
		if err := kernelLstat(filepath.Dir(d.backendPath(name)), &dst); err == nil {
			return st, uint64(dst.Ino), nil //nolint:unconvert // int types differ on Darwin
		}
		return st, 0, nil // a folder that stands for the volume (tests)
	}
	now, parentIno, err := d.fileInRedisWithParent(name, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	if err != nil {
		return st, 0, err
	}
	setStat(&st, now)
	return st, parentIno, nil
}

func setStat(st *unix.Stat_t, now metadata.FileNow) {
	st.Ino, st.Size = now.Inode, now.Size
	st.Mtim, st.Ctim = unix.NsecToTimespec(now.MtimeNs), unix.NsecToTimespec(now.CtimeNs)
	setNum(&st.Nlink, now.Nlink)
	st.Uid = now.Owner
	setNum(&st.Mode, uint64(st.Mode)&^0o7777|uint64(now.Mode))
}

// setNum stores n in a field of a stat, whose size differs between systems.
func setNum[T uint16 | uint32 | uint64](to *T, n uint64) { *to = T(min(n, uint64(^T(0)))) }

// kernelFolder is the number of the folder that the kernel has at name's path.
func (d *Drainer) kernelFolder(name string) (uint64, error) {
	st, err, ok := lstatUnixWithTimeout(filepath.Dir(d.backendPath(name)), drainBaseProbeTimeout)
	if !ok {
		return 0, errServerSilent
	}
	return uint64(st.Ino), err //nolint:unconvert // int types differ on Darwin
}

// fileInRedis asks for the file at name, which the caller takes for inode, in the
// folder that the kernel has there: the act will use that one. The mirror's number
// for it is nearly always the same. It is asked for at once, so that the kernel's,
// which can take a round trip of its own, costs no time.
func (d *Drainer) fileInRedis(name string, inode uint64) (metadata.FileNow, error) {
	now, _, err := d.fileInRedisWithParent(name, inode)
	return now, err
}

func (d *Drainer) fileInRedisWithParent(name string, inode uint64) (metadata.FileNow, uint64, error) {
	rc := d.ns.redisClient.Load()
	rel, err := d.engineRel(name)
	if err != nil {
		return metadata.FileNow{}, 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(lookNowTimeout, mutationOpTimeout()))
	defer cancel()
	ask := func(folder uint64) (metadata.FileNow, uint64, error) {
		now, err := redisFileAt(rc, ctx, folder, path.Base(rel), inode)
		switch {
		case err == nil, errors.Is(err, os.ErrNotExist), errors.Is(err, metadata.ErrMirrorConflict):
		case metadata.IsRefusal(err):
			err = fmt.Errorf("%w: %w", errServerRefuses, err)
		default:
			err = fmt.Errorf("%w (%w)", errServerSilent, err)
		}
		return now, folder, err
	}
	dir := path.Clean(path.Dir(rel))
	listed, err := rc.FolderInode(dir)
	if dir == "." { // the volume's top folder has no other number
		return ask(listed)
	}
	type answer struct {
		now    metadata.FileNow
		folder uint64
		err    error
	}
	early := make(chan answer, 1)
	if err == nil {
		go func() {
			now, folder, err := ask(listed)
			early <- answer{now, folder, err}
		}()
	}
	there, ferr := d.kernelFolder(name)
	if err == nil {
		if a := <-early; ferr == nil && there == listed {
			return a.now, a.folder, a.err
		}
	}
	if ferr != nil {
		return metadata.FileNow{}, 0, ferr
	}
	return ask(there)
}

// replaceAtName renames stage over the file at dest, if that is still the file
// that the save expects. matches is false when it is another one, and lookErr is
// set when the look has no answer; nothing is renamed then. juicefs compares once
// more inside the rename (rename_expect.go), and when it finds another file than
// the look did, the look is made again.
//
// Once the first look observes a matching file, its exact (inode, size, mtime,
// ctime) is pinned across any retry after EBUSY: if a teammate modified the
// file between the look and the rename (even with the same size and mtime,
// changing only ctime while stage.replace.ctimeNs == 0), the retry refuses to
// overwrite it and returns matches=false so the save goes beside it.
//
// One later change time is not a teammate's: this Mac's own change of a name of
// that file since the first look (ownNameMoved).
func (d *Drainer) replaceAtName(rt drainRoute, stage *drainStage, dest string) (matches bool, replaced replacedTarget, lookErr, err error) {
	var pinned *lookPin
	ownBefore := ownNames.of(stage.replace.ino)
	for looks := 0; looks <= drainLooksLimit; looks++ {
		matches, replaced, lookErr, err = d.replaceOnce(rt, stage, dest, pinned)
		if !matches || !nameTaken(err) {
			if errors.Is(err, errExpectNotSaid) {
				return false, replacedTarget{}, err, nil
			}
			return matches, replaced, lookErr, err
		}
		if pinned == nil {
			pinned = &lookPin{file: replaced.old, own: ownBefore}
		}
	}
	return false, replacedTarget{}, errDestinationChanging, nil
}

// A teammate can swap the folder between the look and the rename. Through the
// mount the rename then finds no stage in the new folder, and fails. Without a
// mount the two ends of a rename are resolved one after the other, so the folder
// is resolved once, for the look and for both ends.
func (d *Drainer) replaceOnce(rt drainRoute, stage *drainStage, dest string, pinned *lookPin) (matches bool, replaced replacedTarget, lookErr, err error) {
	if !rt.active() {
		st, parentIno, err := d.lookNowWithParent(rt, dest)
		if err != nil || !stage.replace.matches(&st) {
			return false, replacedTarget{}, err, nil
		}
		over := fileNow(&st)
		if pinned != nil && !pinned.still(stage.replace, over) {
			return false, replacedTarget{}, nil, nil
		}
		destName := filepath.Base(dest)
		if rel, rerr := d.engineRel(dest); rerr == nil {
			destName = path.Base(rel)
		}
		rep := replacedTarget{parentIno: parentIno, destName: destName, old: over}
		return true, rep, nil, d.ns.renameOver(stage.ino, over, func() error { return d.nsRename(rt, stage.path, dest, 0) })
	}
	rel, err := d.engineRel(dest)
	if err != nil {
		return false, replacedTarget{}, syscall.EINVAL, nil
	}
	ctx, cancel := writeCtx()
	defer cancel()
	folder, name, err := d.ns.writeParent(ctx, rt.me, rel)
	if err != nil {
		return false, replacedTarget{}, err, nil
	}
	a, err := rt.me.Lookup(ctx, folder, name)
	if err != nil {
		return false, replacedTarget{}, err, nil
	}
	st := engineUnixStat(a)
	if !stage.replace.matches(&st) {
		return false, replacedTarget{}, nil, nil
	}
	over := fileNow(&st)
	if pinned != nil && !pinned.still(stage.replace, over) {
		return false, replacedTarget{}, nil, nil
	}
	rep := replacedTarget{parentIno: folder.Ino, destName: name, old: over}
	return true, rep, nil, d.ns.renameOver(stage.ino, over, func() error {
		return rt.we.Rename(ctx, folder, path.Base(stage.path), folder, name, 0)
	})
}

// lookPin is the file that the first look of an install found, and up to when its
// change time was this Mac's own (ownNames) just before that look.
type lookPin struct {
	file metadata.FileNow
	own  int64
}

// still reports that over, a later look, is the pinned file and that no teammate
// changed it in between.
func (p *lookPin) still(expect *replaceExpect, over metadata.FileNow) bool {
	return sameObservedFile(p.file, over) || expect.ownNameMoved(p, over)
}

// ownNameMoved reports that over is the pinned file with nothing but a later change
// time, and that this Mac gave it that one since the first look: it changed one of the
// names of the file. A program closes the old file that it had open while the save
// that replaces it is installed, and the NFS client removes the hidden name
// (removeHiddenName). The rename of the save compares the exact change time, finds
// another one, and the look is made again. Without this the save became a conflict
// copy of this Mac's own close.
//
// It is no more than what every look of such a save allows (replaceExpect.matches):
//
//   - the save has a base whose change time is a bound of this Mac's own changes
//     (negative). An exact one, or none, keeps the exact pin.
//   - the number, the length and the date are the pinned ones, exactly.
//   - this Mac noted a change of a name of the file since the first look, and the
//     change time is not later than that note. A note is made only for a file that
//     was as this Mac knew it in the same step as the change (removeOnly). A
//     teammate's change before that leaves no note, and one after it is later.
func (r *replaceExpect) ownNameMoved(pinned *lookPin, over metadata.FileNow) bool {
	own := ownNames.of(r.ino)
	return r.ctimeNs < -1 && pinned.file.Inode == over.Inode && pinned.file.Size == over.Size && pinned.file.MtimeNs == over.MtimeNs &&
		over.CtimeNs > pinned.file.CtimeNs && own != pinned.own && over.CtimeNs <= own
}

func sameObservedFile(a, b metadata.FileNow) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.MtimeNs == b.MtimeNs && a.CtimeNs == b.CtimeNs
}

// sameFile reports whether two looks found one file that did not change in
// between.
func sameFile(a, b *unix.Stat_t) bool {
	return a.Ino == b.Ino && a.Size == b.Size && a.Mtim.Nano() == b.Mtim.Nano() && a.Ctim.Nano() == b.Ctim.Nano()
}

// changedSinceLook ends an attempt to write into a file: the last look, directly
// before the first byte, found it changed. now is what it is; the upload decides
// again for that.
type changedSinceLook struct {
	now unix.Stat_t
	// inPlace, when set: the file did not change, but a new one cannot take its
	// place, for this reason.
	inPlace string
}

func (*changedSinceLook) Error() string { return errDestinationChanging.Error() }

// lookAgain is the last look before the first byte into the open file that the
// kernel describes as st. It returns nil when the file is still examined.
func (d *Drainer) lookAgain(name string, st unix.Stat_t, examined *unix.Stat_t) error {
	now, err := d.askServer(name, st)
	if err == nil && !sameFile(&now, examined) {
		err = &changedSinceLook{now: now}
	}
	return err
}

// bytesNow makes a read of dest give the server's bytes. JuiceFS and the kernel
// keep the bytes of a file that changed as long as its date is the same, so
// JuiceFS is told to drop them first (content_refresh.go). why says that dest
// cannot be compared: the kernel still has another file at the name than the
// server (ino), or JuiceFS did not drop the bytes in several tries. This Mac's
// own rename would have shown the kernel the new file.
func (d *Drainer) bytesNow(rt drainRoute, row *metadata.SpoolRow, dest string, ino uint64) (why string, _ error) {
	if d.ns == nil || d.ns.redisClient.Load() == nil {
		return "", nil // a folder that stands for the volume (tests)
	}
	err := dropCachedBytes(d.ns, ino, d.backendPath(dest))
	if err != nil {
		if row.DrainAttempts < directUnknownTries {
			return "", fmt.Errorf("drop the cached bytes of the destination: %w", err)
		}
		// Only the count and this line tell how often it happens (on a Mac, the
		// kernel can refuse the notify each time).
		jmlog.Warn("drain: the server's file cannot be compared with this save: its cached bytes were not dropped",
			"path", row.NFSPath, "inode", ino, "tries", row.DrainAttempts+1, "count", d.metrics.Uncompared.Add(1), "error", err.Error())
		return "the server's file could not be compared with this save (" + err.Error() + ")", nil
	}
	f, err := d.nsOpenRead(rt, dest)
	if err != nil {
		return "", err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err == nil && statInode(fi) != ino {
		why = "the server's file is not the one that this drain wrote"
	}
	return why, err
}

// lookFollows reports whether the decision for st, a look that can be old, is
// checked by a later look directly before the act: base says that st may be
// written over. Any other decision needs the server's own word first.
func lookFollows(base metadata.SpoolBase, st *unix.Stat_t, tainted bool) bool {
	switch base.Kind {
	case metadata.SpoolBaseReplace:
		return !tainted && expectOf(base).matches(st)
	case metadata.SpoolBasePresent, metadata.SpoolBaseMoved, metadata.SpoolBaseWeak:
		ok, _ := drainBaseAllowsInPlace(base, st, tainted)
		return ok
	}
	return false
}

// baseNow is the base of a save that opens now over the file of row e.
//
// It is the version that the application can have worked on, not simply what the
// server has. A teammate's change of the last seconds is not part of it while
//
//   - the mirror does not show it: its row is another version, or
//   - the kernel still has the version before, and nothing on this Mac opened the
//     new file.
//
// The base is then the older version, and the upload makes a conflict copy. A
// difference that this Mac made itself never counts. A change that was made before
// the save, kept the length and the date, and was not shown stays unseen.
//
// Without an answer of Redis the kernel's own is taken. It can be old, and then
// the upload, which asks Redis again, makes a conflict copy.
//
// The second value is the server's file now.
func (d *Drainer) baseNow(name string, e *metadata.Entry) (metadata.SpoolBase, unix.Stat_t, error) {
	type answer struct {
		st  unix.Stat_t
		err error
		ok  bool
	}
	kernel := make(chan answer, 1) // beside the question to Redis: together one round trip
	go func() {
		st, err, ok := drainBaseLstat(filepath.Join(d.fuseRoot, name), drainBaseProbeTimeout)
		kernel <- answer{st, err, ok}
	}()
	file := d.ns.fileOf(e.Inode)
	now, err := d.fileInRedis(name, file)
	was := <-kernel
	st := was.st // for what only the kernel says, when Redis has no answer
	if err == nil {
		st = unix.Stat_t{}
		if now.Regular {
			st.Mode |= unix.S_IFREG
		}
		setStat(&st, now)
	} else if d.ns.redisClient.Load() != nil {
		st.Uid = ownerUnknown // the kernel does not know it
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) && was.ok {
		now, err = metadata.FileNow{Inode: uint64(was.st.Ino), Regular: was.st.Mode&unix.S_IFMT == unix.S_IFREG, //nolint:unconvert // int types differ on Darwin
			Size: was.st.Size, MtimeNs: was.st.Mtim.Nano(), CtimeNs: was.st.Ctim.Nano()}, was.err
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, st, nil
	case err != nil:
		return metadata.SpoolBase{}, st, err
	case !now.Regular:
		return metadata.SpoolBase{}, st, nil
	}
	base := metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: now.Inode, MtimeNs: now.MtimeNs, CtimeNs: now.CtimeNs, Len: now.Size}
	base, own := d.shownBase(name, e, now, base)
	if own || base.Ino != now.Inode || base.CtimeNs == 0 {
		return base, st, nil
	}
	// Without the change time: the kernel can keep the old one after a rename or a
	// chmod of this Mac's own, and that must not cost a conflict copy.
	if ino := uint64(was.st.Ino); was.ok && was.err == nil && was.st.Mode&unix.S_IFMT == unix.S_IFREG && //nolint:unconvert // int types differ on Darwin
		(ino != now.Inode || was.st.Size != now.Size || was.st.Mtim.Nano() != now.MtimeNs) &&
		(ino == now.Inode || !d.ns.reads.RecentlyOpened(now.Inode, 0)) {
		return metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: ino, MtimeNs: was.st.Mtim.Nano(), Len: was.st.Size}, st, nil
	}
	return base, st, nil
}

// shownBase returns base, the server's file now, or what the save may replace when
// this Mac shows another version: that one, or nothing when its number on the server
// is not known. own: the difference is this Mac's own upload or write.
func (d *Drainer) shownBase(name string, e *metadata.Entry, now metadata.FileNow, base metadata.SpoolBase) (_ metadata.SpoolBase, own bool) {
	file, other, own := d.showsOther(name, e, now)
	switch {
	case !other:
		return base, own
	case syntheticInode(file): // a base needs a number
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAtomicConflict}, false
	}
	return metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: file, MtimeNs: e.Mtime.UnixNano(), Len: e.Size}, false
}

// showsOther reports whether row e shows another version than now, the server's file
// at name. file is the number that the version of the row has on the server, or a
// local one while that is not known.
//
// The row can be this Mac's own note of its last upload: no word of the server has
// confirmed it yet. It says as much as any other row. The upload knows the number of
// the file that it made, and has read the date back from the server. After a restart
// the number can be unknown. The length and the date then decide, and where the date
// is not exact, the record of the upload.
func (d *Drainer) showsOther(name string, e *metadata.Entry, now metadata.FileNow) (file uint64, other, own bool) {
	file = e.Inode
	if d.ns != nil {
		file = d.ns.fileOf(e.Inode)
	}
	if d.placedNow(now) || // or this Mac's own write into that file
		(file == now.Inode && d.spool.Meta().Owner().OwnBytesMarked(name, now.Size, time.Unix(0, now.MtimeNs))) {
		return file, false, true
	}
	if e.Size != now.Size || !sameDate(e, now.MtimeNs) {
		return file, true, false
	}
	if !syntheticInode(file) {
		return file, file != now.Inode, false
	}
	if e.MtimeNsecKnown {
		return file, false, false
	}
	sent, err := d.spool.Meta().UploadedInode(name, e.Size)
	return file, err != nil || sent != 0 && sent != now.Inode, false
}

// sameDate reports whether the mirror's row has the date mtimeNs. A confirmed
// whole-second row matches only that whole second; a confirmed row stamped with
// non-zero nanoseconds while MtimeNsecKnown is false accepts mtimeNs at or
// shortly before e.Mtime, never a later edit after e.Mtime. Only an unconfirmed
// local note (LocalOnly) allows the +-2 s window until Redis's word arrives.
func sameDate(e *metadata.Entry, mtimeNs int64) bool {
	if e.MtimeNsecKnown {
		return e.Mtime.UnixNano() == mtimeNs
	}
	if e.LocalOnly {
		return time.Unix(0, mtimeNs).Sub(e.Mtime).Abs() <= 2*time.Second
	}
	if e.Mtime.Nanosecond() == 0 {
		return time.Unix(0, mtimeNs).Unix() == e.Mtime.Unix()
	}
	diff := time.Unix(0, mtimeNs).Sub(e.Mtime)
	return diff <= 0 && diff >= -time.Second
}

// placedNow reports whether now is the file of an upload that has its name and
// did not end: the mirror gets its row with the end.
func (d *Drainer) placedNow(now metadata.FileNow) bool {
	var rows []int64
	d.installedMu.Lock()
	for id, v := range d.installed {
		if v.placed && v.ino == now.Inode {
			rows = append(rows, id)
		}
	}
	d.installedMu.Unlock()
	for _, id := range rows {
		row, err := d.spool.Meta().Get(id)
		if err == nil && row.Size == now.Size && (row.DrainState == metadata.DrainDraining || row.DrainState == metadata.DrainReady) {
			return true
		}
	}
	return false
}
