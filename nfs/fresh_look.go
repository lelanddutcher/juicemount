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
// name has, and the attributes of that file, in one round trip. The kernel's
// answer is still used for one thing. The act that follows goes through the
// kernel, which can have another file at the name than Redis: then the two
// inodes differ, and the caller sees a file that it did not expect.
//
// The rules for the callers:
//
//   - The last look comes directly before the act (the rename or the truncate).
//     What is left is the time of one call.
//   - What the row records about the server's file (its base, and the upload's
//     record) is read the same way. Two looks from two sources can differ for
//     this Mac's own change.
//   - No answer is never "unchanged": the upload waits and is tried again. An
//     answer that makes no sense costs a try, so the app shows such a save as
//     paused instead of as waiting for the server.
//
// The engine without a mount has no kernel in between; its look is the answer of
// JuiceFS.

// errServerSilent: Redis did not answer. It counts as a server that is away
// (isInfraUnavailable), so it costs the save none of its tries.
var errServerSilent = fmt.Errorf("the metadata server did not say what the file is now: %w", syscall.ENOTCONN)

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
	st, err := d.nsLstatUnix(rt, name)
	if err != nil || rt.active() || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, err
	}
	return d.askServer(name, st)
}

// askServer puts what Redis has at name into st, the kernel's answer.
func (d *Drainer) askServer(name string, st unix.Stat_t) (unix.Stat_t, error) {
	if d.ns == nil || d.ns.redisClient.Load() == nil {
		return st, nil // a folder that stands for the volume (tests)
	}
	now, err := d.fileInRedis(name, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	if err != nil {
		return st, err
	}
	setStat(&st, now)
	return st, nil
}

func setStat(st *unix.Stat_t, now metadata.FileNow) {
	st.Ino, st.Size = now.Inode, now.Size
	st.Mtim, st.Ctim = unix.NsecToTimespec(now.MtimeNs), unix.NsecToTimespec(now.CtimeNs)
}

// fileInRedis asks for the file at name, which the caller takes for inode.
func (d *Drainer) fileInRedis(name string, inode uint64) (metadata.FileNow, error) {
	rc := d.ns.redisClient.Load()
	rel, err := d.engineRel(name)
	if err != nil {
		return metadata.FileNow{}, err
	}
	folder, err := rc.FolderInode(path.Clean(path.Dir(rel)))
	if err != nil { // the mirror does not list it yet
		fi, serr := os.Stat(filepath.Dir(d.backendPath(name)))
		if serr != nil {
			return metadata.FileNow{}, serr
		}
		folder = statInode(fi)
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(lookNowTimeout, mutationOpTimeout()))
	defer cancel()
	now, err := redisFileAt(rc, ctx, folder, path.Base(rel), inode)
	if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, metadata.ErrMirrorConflict) {
		err = fmt.Errorf("%w (%w)", errServerSilent, err)
	}
	return now, err
}

// sameFile reports whether two looks found one file that did not change in
// between.
func sameFile(a, b *unix.Stat_t) bool {
	return a.Ino == b.Ino && a.Size == b.Size && a.Mtim.Nano() == b.Mtim.Nano() && a.Ctim.Nano() == b.Ctim.Nano()
}

// changedSinceLook ends an attempt to write into a file: the last look, directly
// before the first byte, found it changed. now is what it is; the upload decides
// again for that.
type changedSinceLook struct{ now unix.Stat_t }

func (*changedSinceLook) Error() string { return errDestinationChanging.Error() }

// lookAgain is the last look before the first byte into the open file that the
// kernel describes as st. It returns nil when the file is still examined.
func (d *Drainer) lookAgain(name string, st unix.Stat_t, examined *unix.Stat_t) error {
	now, err := d.askServer(name, st)
	if err == nil && !sameFile(&now, examined) {
		err = &changedSinceLook{now}
	}
	return err
}

// bytesNow makes a read of dest give the server's bytes. JuiceFS and the kernel
// keep the bytes of a file that changed as long as its date is the same, so
// JuiceFS is told to drop them first (content_refresh.go). It reports false when
// dest cannot be compared: the kernel still has another file at the name than
// the server (ino), or JuiceFS did not drop the bytes in several tries. This
// Mac's own rename would have shown the kernel the new file.
func (d *Drainer) bytesNow(rt drainRoute, row *metadata.SpoolRow, dest string, ino uint64) (bool, error) {
	if d.ns == nil || d.ns.redisClient.Load() == nil {
		return true, nil // a folder that stands for the volume (tests)
	}
	err := dropCachedBytes(d.ns, ino, d.backendPath(dest))
	if err != nil && !errors.Is(err, errControlUnsupported) && !errors.Is(err, os.ErrNotExist) {
		if row.DrainAttempts < directUnknownTries {
			return false, fmt.Errorf("drop the cached bytes of the destination: %w", err)
		}
		return false, nil
	}
	f, err := d.nsOpenRead(rt, dest)
	if err != nil {
		return false, err
	}
	defer f.Close()
	fi, err := f.Stat()
	return err == nil && statInode(fi) == ino, err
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
func (d *Drainer) baseNow(name string, e *metadata.Entry) (metadata.SpoolBase, error) {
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
	now, err := d.fileInRedis(name, e.Inode)
	was := <-kernel
	switch {
	case errors.Is(err, os.ErrNotExist):
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, nil
	case err != nil:
		return metadata.SpoolBase{}, err
	case !now.Regular:
		return metadata.SpoolBase{}, nil
	}
	base := metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: now.Inode, MtimeNs: now.MtimeNs, CtimeNs: now.CtimeNs, Len: now.Size}
	if d.placedNow(now) || // or this Mac's own write into that file
		(e.Inode == now.Inode && d.spool.Meta().Owner().OwnBytesMarked(name, now.Size, time.Unix(0, now.MtimeNs))) {
		return base, nil
	}
	if !e.LocalOnly && !syntheticInode(e.Inode) && (e.Inode != now.Inode || e.Size != now.Size || !sameDate(e, now.MtimeNs)) {
		return metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: e.Inode, MtimeNs: e.Mtime.UnixNano(), Len: e.Size}, nil
	}
	// Without the change time: the kernel can keep the old one after a rename or a
	// chmod of this Mac's own, and that must not cost a conflict copy.
	if ino := uint64(was.st.Ino); was.ok && was.err == nil && was.st.Mode&unix.S_IFMT == unix.S_IFREG && //nolint:unconvert // int types differ on Darwin
		(ino != now.Inode || was.st.Size != now.Size || was.st.Mtim.Nano() != now.MtimeNs) &&
		(ino == now.Inode || !d.ns.reads.RecentlyOpened(now.Inode, 0)) {
		return metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: ino, MtimeNs: was.st.Mtim.Nano(), Len: was.st.Size}, nil
	}
	return base, nil
}

// sameDate reports whether the mirror's row has the date mtimeNs. A row without
// nanoseconds is this Mac's own note of a change (an upload, a write), and can be
// some moments off until Redis's word arrives.
func sameDate(e *metadata.Entry, mtimeNs int64) bool {
	if e.MtimeNsecKnown {
		return e.Mtime.UnixNano() == mtimeNs
	}
	return time.Unix(0, mtimeNs).Sub(e.Mtime).Abs() <= 2*time.Second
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
