package nfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A SAVE THAT EMPTIES A FILE AND WRITES IT AGAIN.
//
// `cat > x`, `cp` over a file, many editors and exporters cut a file to 0 bytes and
// then write all of it. Nothing of the old bytes is left, so the save needs nothing
// from the server: it goes to the local copy (the spool) and is uploaded like any
// other. The program never waits for the link.
//
// The upload gives the name a new file in one rename (the base "replace",
// drainer_publish.go). So the server and every teammate go from the whole old file
// to the whole new one. If the server's file is not the one that was emptied, it
// stays, and the save becomes a conflict copy.
//
// A teammate's version that nobody at this Mac has read stays too, whatever this Mac
// lists (file_conflicts.go). The save goes beside it. Only a change of a part of that
// file is refused: its bytes would have to go into the teammate's.
//
// The program did not make a new file, so the new one keeps what the old one had
// (SpoolBase.Keep): its mode, its group and its extended attributes. On this Mac it
// also keeps its handle (metadata/file_identity.go).
//
// These go to the server's file directly, as before (savesWhole, ordinaryFile):
//
//   - a file with more than one name (hard links): all names must get the bytes
//   - a file of another user, or one that may not be written: a new one would
//     belong to this user from then on, and a read-only one stays what it is
//   - the files that other programs look at while they change (liveNameRe)
//   - a file that is larger than the room for local copies

// liveNameRe names files that say something at each moment, so that a copy which is
// uploaded later does harm. SQLite empties "-journal" to end a change, and another
// client that still finds the old journal undoes the change. A lock is only good at
// once, and a log grows all day without the pause that starts an upload.
var liveNameRe = regexp.MustCompile(`(?i)(-journal|-wal|-shm|\.wal|\.lock|\.lck|\.prlock|\.pid|\.log)$`)

// roomToSpare is free besides the size of the old file, when a save in place starts.
const roomToSpare = 16 << 20

// savesWhole reports whether a save that empties the file of row goes to the local
// copy. It asks nobody.
func (h *JuiceMountHandler) savesWhole(name string, row *metadata.Entry) bool {
	return row != nil && row.Mode.IsRegular() && !liveNameRe.MatchString(name) && !isDerivativePath(name)
}

// ordinaryFile reports whether a new file can take the place of st without a
// difference that a person would see. The owner in st is the one that the volume has:
// the macFUSE mount shows every file as this user's (juicefs patch 0049), so there it
// comes from Redis (setStat), and nobody (ownerUnknown) without an answer of Redis.
func ordinaryFile(st *unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink <= 1 && int(st.Uid) == derivClobberEUID() && st.Mode&0o200 != 0
}

const ownerUnknown = ^uint32(0)

// TruncateFile implements internal/nfs.FileTruncater for a SETATTR of the size. It
// starts a save in the local copy when nothing of the old bytes is left. handled is
// false when the usual way is right: the file's save is open in the local copy, or
// the server's file is changed directly. Without a link that second way does not
// exist, so any other size is refused then.
func (jfs *juiceFS) TruncateFile(filename string, size int64) (handled bool, err error) {
	h := jfs.handler
	filename = strings.TrimPrefix(filename, "/")
	spool, offline := h.spool.Load(), pin.IsOffline()
	if spool == nil {
		if offline {
			return true, pin.ErrOfflineNotAvailable
		}
		return false, nil
	}
	if save, active := spool.LookupActive(filename); active && (size != 0 || !spool.leavesUpload(save)) {
		return false, nil
	} else if !active && size != 0 {
		if offline {
			jmlog.Warn("offline: refusing unsafe partial truncate without spool shadow",
				"in_mount", filename, "size", size)
			return true, pin.ErrOfflineNotAvailable
		}
		return false, nil
	}
	_ = spool.endedOver.refuses(jfs.file, true, h.store.SameFile) // it starts the file again
	if !offline && !h.savesWhole(filename, h.store.LookupByPath(filename)) {
		return false, nil
	}
	if err := h.movesFirstUnlessSaved(filename); err != nil {
		return true, err
	}
	h.clearExclusiveCreate(filename)
	defer func() { jfs.noteWait(err) }()
	// Longer than one try: a look at the server takes a round trip, and macOS comes
	// back only 4 s after "try later".
	deadline := time.Now().Add(max(mutationOpTimeout(), turnOpenWait))
	return runNamespaceOperationUntil(h, []string{filename}, deadline, func(op *namespaceOperation) (bool, error) {
		op.what = "empty the file"
		save, err := jfs.startOver(op, filename, true)
		if err != nil {
			if !op.mutated {
				err = jfs.sendAgain(filename, err)
			}
			return true, err
		}
		if save == nil {
			return false, nil
		}
		// SETATTR gives out no open file. The WRITEs open the save themselves.
		save.ReleaseHandle()
		h.refusedWrites.worked(jfs.file)
		return true, nil
	}, nil)
}

// startOver starts a save of all of filename in the local copy: the program cut the
// file to 0 bytes (cut), or it writes into a file that is empty. The caller owns the
// name and has to release the handle of the save. nil: this file is changed on the
// server directly.
func (jfs *juiceFS) startOver(op *namespaceOperation, filename string, cut bool) (*SpoolEntry, error) {
	h := jfs.handler
	spool, offline := h.spool.Load(), pin.IsOffline()
	row := h.store.LookupByPath(filename)
	if row == nil || row.IsDir {
		if offline {
			return nil, os.ErrNotExist
		}
		return nil, nil
	}
	if now := h.store.LookupByInode(jfs.file); jfs.file != 0 && now != nil && now.Path != filename {
		return nil, errFileReplaced // renamed since the handle was resolved
	}
	if err := jfs.checkResend(filename, 0); err != nil {
		return nil, err
	}
	if err := jfs.checkHandleName(filename); err != nil {
		return nil, err
	}
	inode := row.Inode
	var base metadata.SpoolBase
	var epoch uint64
	if save, active := spool.LookupActive(filename); active {
		if !spool.leavesUpload(save) {
			return nil, nil
		}
		// The upload of the save before has not reached the name, and it does not
		// while this operation owns it. The new save replaces the same file.
		before := h.localSave(filename)
		base, epoch, inode = before.base, before.epoch, save.Inode()
		if !savedWhole(base) {
			return nil, nil
		}
		if base.Kind == metadata.SpoolBaseAtomicConflict {
			base.Keep = true // the server's file is not touched, and half a save is not the end
		}
		// That upload can have taken the name without an answer. The record of what it
		// sent lets the upload of the new save replace that file too (sent_files.go).
		spool.sent.mu.Lock() // until the new row is there
		defer spool.sent.mu.Unlock()
		if before.base.Kind == metadata.SpoolBaseReplace { // else nothing of it was sent under this name
			if err := spool.noteSent(filename, before, false); err != nil {
				return nil, err // nothing has changed yet
			}
		}
		if _, err := spool.cancelForDelete(filename); err != nil {
			op.mutated = true
			return nil, err
		}
	} else {
		if !offline && !spool.hasRoomFor(row.Size+roomToSpare) {
			jmlog.Info("no room for a local copy of this save; it goes to the server directly", "path", filename, "size_before", row.Size)
			return nil, nil
		}
		var ok bool
		var err error
		if base, epoch, ok, err = h.baseOver(filename, row); err != nil || (!ok && !offline) {
			return nil, err
		}
		if !cut && base.Len != 0 {
			return nil, nil // the row is behind: the file has bytes, and they stay
		}
	}
	save, err := spool.openOver(filename, base, epoch)
	if err != nil {
		return nil, err
	}
	if inode == 0 {
		inode = h.nextSyntheticInode()
	}
	save.SetInode(inode)
	h.laterDates.drop(filename, nil) // it was for the bytes before
	h.clampWriteSize(filename, 0)
	if err := h.store.SetSizeExact(filename, 0, time.Now()); err != nil {
		// Nobody has seen this save yet, so ending it takes everything back.
		if _, cancelErr := spool.cancelForDelete(filename); cancelErr != nil {
			op.mutated = true
		}
		return nil, err
	}
	h.inPlaceHoles.forget(filename)
	h.invalidateReadCaches(filename)
	h.invalidateWriteFDs(filename, false)
	return save, nil
}

// baseOver is the file on the server that a save over the file of row e replaces.
// Without a link, and when nobody answers (a slow link, the first seconds after a
// start), it is what this Mac knows. ok is false for a file that has to be changed
// directly. The error says "try later".
func (h *JuiceMountHandler) baseOver(name string, e *metadata.Entry) (base metadata.SpoolBase, epoch uint64, ok bool, err error) {
	d := h.drainer.Load()
	if d == nil {
		return base, 0, false, nil
	}
	leases := d.ProjectLeases()
	epoch = leases.EpochFor(name)
	leases.Touch(name)
	if d.spool.conflicts.unseen(name, h) != nil {
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAtomicConflict, Keep: true}, epoch, true, nil
	}
	offline := pin.IsOffline()
	if !offline {
		base, st, err := d.baseOfRow(name, e)
		if err == nil {
			if base.Kind == metadata.SpoolBasePresent && d.nsRoute().active() { // baseNow has done it for the mount
				base, _ = d.shownBase(name, e, metadata.FileNow{Inode: base.Ino, Size: base.Len, MtimeNs: base.MtimeNs}, base)
			}
			if base.Kind == metadata.SpoolBaseAtomicConflict {
				base.Keep = true // a version that this Mac did not show stays as it is
				return base, epoch, true, nil
			}
			if base.Kind != metadata.SpoolBasePresent || !ordinaryFile(&st) {
				return base, epoch, false, nil
			}
			// The end of the upload gives the file the mode that this Mac shows
			// (applyLegacyDrainEffects), and nobody told it about a teammate's chmod.
			if mode := os.FileMode(st.Mode & 0o777); e.Mode.Perm() != mode {
				if err := h.store.UpdateMode(name, mode); err != nil {
					jmlog.Info("save in place: the mode of the file is not taken over yet; client retries", "path", name, "error", err.Error())
					return base, epoch, false, errFUSETimeout
				}
			}
			base.Kind, base.Keep = metadata.SpoolBaseReplace, true
			return base, epoch, true, nil
		}
		jmlog.Info("the server does not say which file this save replaces; the upload compares it with what this Mac knows", "path", name, "error", err.Error())
	}
	// What the server has now counts when the upload starts (openDrainTargetOnce).
	if base = h.knownBase(e, localSave{}); base.Kind == metadata.SpoolBaseReplace {
		base.Keep = true
		return base, epoch, true, nil
	}
	if !offline {
		return base, epoch, false, errFUSETimeout
	}
	base, epoch = d.probeBase(name)
	return base, epoch, false, nil
}

// leavesUpload reports whether a save is complete, waits for its upload or is in it,
// and replaces a file of the server. Until the upload gives it the name, the server
// has the old file, so another save can take its place at once instead of waiting for
// the end of an upload that nobody needs any more.
func (s *SpoolStore) leavesUpload(save *SpoolEntry) bool {
	save.mu.RLock()
	closed := save.closed && save.replacement == nil && !save.shutdownSealed && save.streamDest == ""
	id := save.id
	save.mu.RUnlock()
	if !closed || s.hasPendingBoundContinuation(id) {
		return false
	}
	base, _, err := s.meta.DrainBase(id)
	return err == nil && savedWhole(base)
}

// savedWhole: the upload of a save with this base never writes into the server's file
// at its name.
func savedWhole(base metadata.SpoolBase) bool {
	return base.Kind == metadata.SpoolBaseReplace || base.Kind == metadata.SpoolBaseAtomicConflict
}

// hasRoomFor reports whether n more bytes fit in the space for local copies.
func (s *SpoolStore) hasRoomFor(n int64) bool {
	limit := s.effectiveCapacity()
	return limit <= 0 || limit-s.used.Load() >= n
}

// openOver is OpenWrite for a save of the whole file that base describes.
func (s *SpoolStore) openOver(nfsPath string, base metadata.SpoolBase, epoch uint64) (*SpoolEntry, error) {
	shard := s.pathShard(nfsPath)
	shard.Lock()
	defer shard.Unlock()
	if s.closed.Load() {
		return nil, fmt.Errorf("spool: store is closed")
	}
	if s.hasPendingBoundContinuationPath(nfsPath) {
		return nil, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
	}
	if _, active := s.index.Lookup(nfsPath); active {
		return nil, ErrSpoolBusy
	}
	return s.newEntryLocked(nfsPath, base, epoch, true)
}

// AN UNFINISHED SAVE OVER A FILE: the disk of this Mac is full, the program got "no
// space left", and it does not write again. Its bytes are a part of a file. They must
// not replace the whole one on the server.

// lostWrites are the parts of a save that found no room. Several WRITEs can be under
// way when the disk gets full, and a program can send any of them again, or not.
type lostWrites struct {
	some  atomic.Bool // asked at each WRITE
	mu    sync.Mutex
	parts [][2]int64 // from, to; no two overlap
}

// add records that the WRITE of these bytes ended with err.
func (l *lostWrites) add(from, to int64, err error) {
	if !errors.Is(err, syscall.ENOSPC) || from >= to {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropLocked(from, to)
	l.parts = append(l.parts, [2]int64{from, to})
	l.some.Store(true)
}

// came records that these bytes are there after all, or that the file ends before
// them and nothing is missing.
func (l *lostWrites) came(from, to int64) {
	if !l.some.Load() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropLocked(from, to)
	l.some.Store(len(l.parts) != 0)
}

func (l *lostWrites) dropLocked(from, to int64) {
	var left [][2]int64
	for _, part := range l.parts {
		if before := [2]int64{part[0], min(part[1], from)}; before[0] < before[1] {
			left = append(left, before)
		}
		if behind := [2]int64{max(part[0], to), part[1]}; behind[0] < behind[1] {
			left = append(left, behind)
		}
	}
	l.parts = left
}

// replacesServerFile reports that the upload of the save takes the place of a file that
// the server has: the save emptied that file, or its program moved it over the file. The
// caller holds e.mu.
func (e *SpoolEntry) replacesServerFile() (bool, error) {
	if e.over {
		return true, nil
	}
	base, _, err := e.store.meta.DrainBase(e.id) // a rename changes it
	return base.Kind == metadata.SpoolBaseReplace || intoServerFile(base), err
}

// giveUp ends a save over a file of the server that had no room. The file on the
// server was never touched, and this Mac shows it again.
func (s *SpoolStore) giveUp(e *SpoolEntry) bool {
	h, name := s.handler.Load(), e.NFSPath()
	if h == nil {
		return false
	}
	op := h.namespace.begin([]string{name})
	if op == nil {
		return false // the next sweep tries again
	}
	op.what = "end a save that had no room"
	if now, ok := s.LookupActive(name); !ok || now != e || !e.lost.some.Load() {
		op.finish(nil)
		return false
	}
	size := e.WrittenEnd()
	_, err := s.cancelForDelete(name)
	if err == nil {
		s.endedOver.add(e.Inode(), ErrSpoolFull)
		h.clearWriteSize(name)
		err = h.settleName(name)
	}
	op.mutated = err != nil
	op.finish(err)
	jmlog.Warn("a save had no room on this Mac's disk and its program got an error; the file on the server stays as it was",
		"path", name, "bytes_that_fitted", size, "error", fmt.Sprint(err))
	return true
}

// endedOver are the files of the server whose save in place ended without its bytes. The
// program that made the save can go on, and it holds the number of that file. Its later
// WRITEs would go into the old version, which must stay whole. So a WRITE is refused
// until nobody has tried one for endedOverQuiet. A program that starts the file again
// (size 0) is free at once.
type endedOver struct {
	some  atomic.Bool // asked at each WRITE into a file of the server
	mu    sync.Mutex
	files map[uint64]endedOverFile
}

type endedOverFile struct {
	until time.Time
	err   error
	cut   bool // the volume went away: only until it is mounted again
}

const endedOverQuiet = 10 * time.Minute

func (o *endedOver) add(inode uint64, err error) { o.put(inode, endedOverFile{err: err}) }

func (o *endedOver) addCut(inode uint64, err error) {
	o.put(inode, endedOverFile{err: err, cut: true})
}

// forgetCut: the volume is mounted again, so no program of the mount before is left.
func (o *endedOver) forgetCut() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for inode, f := range o.files {
		if f.cut {
			delete(o.files, inode)
		}
	}
	o.some.Store(len(o.files) != 0)
}

func (o *endedOver) put(inode uint64, f endedOverFile) {
	if inode == 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.files == nil {
		o.files = make(map[uint64]endedOverFile)
	}
	f.until = time.Now().Add(endedOverQuiet)
	o.files[inode] = f
	o.some.Store(true)
}

// refuses returns the answer to a WRITE through a handle of file, or nil. again: the
// program starts the file anew. same reports two numbers of one file.
func (o *endedOver) refuses(file uint64, again bool, same func(a, b uint64) bool) error {
	if file == 0 || !o.some.Load() {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var refused error
	for inode, f := range o.files {
		switch {
		case time.Now().After(f.until), again && same(file, inode):
			delete(o.files, inode)
		case same(file, inode):
			f.until = time.Now().Add(endedOverQuiet)
			o.files[inode] = f
			refused = f.err
		}
	}
	o.some.Store(len(o.files) != 0)
	return refused
}

// WHAT THE NEW FILE KEEPS (SpoolBase.Keep).

// refusedForGood reports that the server, or this mount, does not take a part of what
// the file had. Any other error can be a server that is away, or full, and the upload
// tries again.
func refusedForGood(err error) bool {
	for _, no := range []error{syscall.EPERM, syscall.EACCES, syscall.ENOTSUP, syscall.EINVAL, syscall.E2BIG, syscall.ERANGE} {
		if errors.Is(err, no) {
			return true
		}
	}
	return false
}

// keepWhatItHad gives the stage what st, the file at dest that it replaces, has. When
// that is refused for good, the caller writes into the old file instead.
func (d *Drainer) keepWhatItHad(rt drainRoute, dest string, stage *drainStage, st *unix.Stat_t) error {
	fi, err := stage.f.Stat()
	if err != nil {
		return err
	}
	if sys, ok := fi.Sys().(*syscall.Stat_t); ok && sys.Gid != st.Gid {
		if err := d.nsChgrp(rt, stage, st.Gid); err != nil {
			return err
		}
	}
	if mode := os.FileMode(st.Mode & 0o777); fi.Mode().Perm() != mode {
		if err := stage.f.Chmod(mode); err != nil {
			return err
		}
	}
	attrs, err := d.attrsOf(rt, dest, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	if err != nil {
		return fmt.Errorf("read the attributes of the file that is replaced: %w", err)
	}
	for name, value := range attrs {
		if rt.active() {
			return fmt.Errorf("attribute %q: %w", name, syscall.ENOTSUP) // the helper has no call for it
		}
		if err := setPathAttr(d.backendPath(stage.path), name, value, 0); err != nil {
			return fmt.Errorf("attribute %q: %w", name, err)
		}
	}
	return nil
}

var setPathAttr, listPathAttrs = unix.Lsetxattr, unix.Llistxattr // tests refuse them

func (d *Drainer) nsChgrp(rt drainRoute, stage *drainStage, gid uint32) error {
	if rt.active() {
		return rt.setAttr(mutationOpTimeout(), NodeRef{Ino: stage.ino}, EngineSetAttr{Set: wire.SetAttrGid, Gid: gid})
	}
	return os.Lchown(d.backendPath(stage.path), -1, int(gid))
}

// attrsOf reads the extended attributes of the file at name with that inode. The name
// that a file had before a program hid it belongs to that file alone.
func (d *Drainer) attrsOf(rt drainRoute, name string, inode uint64) (map[string][]byte, error) {
	inRedis := func() (map[string][]byte, error) {
		var rc *metadata.RedisClient
		if d.ns != nil {
			rc = d.ns.redisClient.Load()
		}
		if rc == nil {
			return nil, nil // a folder that stands for the volume (tests)
		}
		ctx, cancel := context.WithTimeout(context.Background(), lookNowTimeout)
		defer cancel()
		attrs, err := rc.FileAttrs(ctx, inode)
		delete(attrs, historypath.FormerNameAttr)
		return attrs, err
	}
	if rt.active() {
		return inRedis()
	}
	file := d.backendPath(name)
	size, err := listPathAttrs(file, nil)
	if errors.Is(err, unix.ENOTSUP) {
		// This mount passes no attributes, but the file can have some.
		attrs, err := inRedis()
		if err == nil && len(attrs) > 0 {
			err = fmt.Errorf("the mount does not pass the attributes of the file: %w", syscall.ENOTSUP)
		}
		return nil, err
	}
	if err != nil || size == 0 {
		return nil, err
	}
	names := make([]byte, size)
	if size, err = listPathAttrs(file, names); err != nil {
		return nil, err
	}
	attrs := make(map[string][]byte)
	for _, name := range strings.Split(strings.TrimSuffix(string(names[:size]), "\x00"), "\x00") {
		if name == "" || ownedBySystem(name) || name == historypath.FormerNameAttr {
			continue
		}
		n, err := unix.Lgetxattr(file, name, nil)
		if errors.Is(err, errNoAttr) {
			continue // gone since
		} else if err != nil {
			return nil, err
		}
		value := make([]byte, n)
		if n > 0 {
			if n, err = unix.Lgetxattr(file, name, value); err != nil {
				return nil, err
			}
		}
		attrs[name] = value[:n]
	}
	return attrs, nil
}

// errNoAttr says that a file does not have the attribute: ENOATTR or ENODATA.
var errNoAttr = func() error {
	if runtime.GOOS == "darwin" {
		return syscall.Errno(93)
	}
	return syscall.Errno(61)
}()

// ownedBySystem: the kernel makes these itself, and refuses them from a program.
func ownedBySystem(attr string) bool {
	return strings.HasPrefix(attr, "security.") || strings.HasPrefix(attr, "system.") || attr == "com.apple.provenance"
}

// inPlaceInstead: the file at dest cannot be replaced by a new one, so the upload
// writes into it, as it does for a file that was changed and not saved whole.
func inPlaceInstead(row *metadata.SpoolRow, why string) {
	jmlog.Info("drain: this save is written into the server's file, not put in its place", "path", path.Base(row.NFSPath), "reason", why)
}
