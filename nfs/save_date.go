package nfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	nfsfile "github.com/lelanddutcher/juicemount/internal/nfs/file"
	"github.com/lelanddutcher/juicemount/metadata"
)

// ONE DATE PER SAVE.
//
// An application keeps the date of a file it saved, to the nanosecond, and says
// "changed by another application" when it finds another one. So a save has one
// date from the answer to its WRITE on: while it waits, through the upload,
// after the next look at the server, after a restart and on other clients. Only
// a write or an application that sets a date moves it.
//
// The date of a waiting save is the one of its local copy, read back after each
// write. The copy keeps it across a restart, and the upload gives exactly it to
// the server's file. An in-place write has the date JuiceFS gave it
// (writeFile.operationDate). The mirror keeps both with their nanoseconds, and
// calls them known only when the server has them.

// ModTime is the date of the save.
func (e *SpoolEntry) ModTime() time.Time {
	if at := e.wanted.Load(); at != nil {
		return *at
	}
	if at := e.date.Load(); at != nil {
		return *at
	}
	return e.LastWrite()
}

// ChangeTime is the inode status change time of the waiting save. Unlike
// ModTime, setting a historical timestamp moves ChangeTime forward to now so
// macOS XNU never mistakes a freshly copied AppleDouble sidecar for a stale
// orphan. While ShownDate is held still during streaming writes, ChangeTime
// stays stable too.
func (e *SpoolEntry) ChangeTime() time.Time {
	shown := e.ShownDate()
	ct := e.ctime.Load()
	if ct == 0 {
		return shown
	}
	t := time.Unix(0, ct)
	if shown.After(t) {
		return shown
	}
	return t
}

func (e *SpoolEntry) noteChange(at time.Time) {
	if at.IsZero() {
		at = time.Now()
	}
	e.ctime.Store(at.UnixNano())
}

// fileInfoCtime extracts a distinct inode ctime from fi when available, or
// returns the zero time if fi carries no ctime.
func fileInfoCtime(fi os.FileInfo) time.Time {
	if fi == nil {
		return time.Time{}
	}
	if ct, ok := fi.(nfslib.ChangeTimeInfo); ok {
		if t := ct.ChangeTime(); !t.IsZero() {
			return t
		}
	}
	if info := nfsfile.GetInfo(fi); info != nil && !info.Ctime.IsZero() {
		return info.Ctime
	}
	return time.Time{}
}

// What a client hears about the date of a save (ShownDate) is ModTime, but it moves in the
// answer to a WRITE only.
//
// macOS takes a date that it did not expect for a change by somebody else: before it
// answers `ls` it writes out all that it holds of the file, and it forgets what it has read.
// While the WRITEs wait for room, that takes as long as the uploads: each look at the
// folder waited 10 s. A new date is expected only in the answer to a WRITE that names the
// one before (nfslib.DatedWriter). A COMMIT cannot bring one.
//
// The date stands still in a pause of the program too, however long: with the bytes that
// macOS writes out at an unexpected date comes a COMMIT, and that looks like the close of
// the file. A program that only looked at the file put half of it on the server.

// dateEvery: the date of a large save moves once in this time. A look at the file beside
// each move is a chance that macOS hears of it in the wrong order.
const dateEvery = time.Second

func (e *SpoolEntry) ShownDate() time.Time {
	at := e.still.Load()
	if at == nil {
		return e.ModTime()
	}
	if e.writing.Load() {
		return *at
	}
	e.still.CompareAndSwap(at, nil)
	return e.ModTime()
}

// tellDateLocked decides whether the answer to this WRITE brings the new date, after which
// the save is size long. Until then clients hear still. The caller holds e.mu.
func (e *SpoolEntry) tellDateLocked(size int64, newest func() bool) {
	told := e.still.Load()
	if told == nil || size > largeSaveBytes && !e.dateNow && !e.dateOwed && e.ModTime().Sub(*told).Abs() < dateEvery {
		return
	}
	if e.dateOwed = !newest(); !e.dateOwed {
		e.dateNow = false
		e.still.Store(nil)
	}
}

// endDateLocked: a COMMIT can be the end of the save, and the program remembers the date
// that it sees then. So the save keeps the one that clients heard last, if that is as good
// as the real one, and else shows the real one now, not some seconds later. While WRITEs
// wait for room, a COMMIT is in the middle. The caller holds e.mu.
func (e *SpoolEntry) endDateLocked() {
	if e.moreWaitsLocked() {
		return
	}
	if told := e.still.Load(); told != nil && !e.dateOwed {
		e.noteDate(*told)
		e.keepDateLocked()
	}
	e.dateNow, e.dateOwed = true, false
	e.still.Store(nil)
}

// moreWaitsLocked: a WRITE waits for room, or was told to come later. A COMMIT is not the
// end of the save then. The caller holds e.mu.
func (e *SpoolEntry) moreWaitsLocked() bool { return e.parked > 0 || e.store.clock.sleeps(e.id) }

// readDateLocked takes the date from the local copy, which was just written or
// cut. The caller holds e.mu, or e is not published yet.
func (e *SpoolEntry) readDateLocked() {
	if e.file != nil {
		if fi, err := e.file.Stat(); err == nil {
			e.noteDate(fi.ModTime())
			return
		}
	}
	e.noteDate(time.Now())
	e.keepDateLocked()
}

// noteDate: the bytes changed at that time, or the copy says so. It ends a date
// that an application wanted before.
func (e *SpoolEntry) noteDate(at time.Time) {
	e.date.Store(&at)
	e.wanted.Store(nil)
}

// keepDateLocked gives the local copy the date that the client saw, if
// something other than a write moved it (punching a hole does).
func (e *SpoolEntry) keepDateLocked() {
	at := e.date.Load()
	if at == nil || e.file == nil {
		return
	}
	fi, err := e.file.Stat()
	if err == nil && fi.ModTime().Equal(*at) {
		return
	}
	if err == nil {
		err = replacementFDSetMtime(int(e.file.Fd()), at.UnixNano())
	}
	if err != nil {
		jmlog.Warn("spool: the local copy did not take its date", "path", e.nfsPath, "error", err.Error())
	}
}

// restoreDate takes the date of a save from before the start.
func (e *SpoolEntry) restoreDate() {
	if fi, err := os.Lstat(e.spoolFile); err == nil {
		e.noteDate(fi.ModTime())
		e.noteChange(fileInfoCtime(fi))
	}
}

// setDate gives the save the date an application chose. writingOnly: only while
// the save is open for writing, when no upload can run; done=false otherwise.
func (e *SpoolEntry) setDate(t time.Time, writingOnly bool) (done bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if writingOnly && (e.closed || e.shutdownSealed || e.file == nil) {
		return false, nil
	}
	if e.replacement != nil {
		// The accepted image is proven by its date too, so the copy keeps it and
		// the server's file gets the wanted one at the end (settledDate). A stop
		// of the app before that loses it.
		e.wanted.Store(&t)
		e.still.Store(nil)
		e.noteChange(time.Now())
		return true, nil
	}
	if e.file != nil {
		err = replacementFDSetMtime(int(e.file.Fd()), t.UnixNano())
	} else {
		err = os.Chtimes(e.spoolFile, t, t)
	}
	if err == nil {
		e.noteDate(t)
		e.noteChange(time.Now())
		e.still.Store(nil)
		e.noteDateLocked(t)
		e.who.signed = time.Now()
	}
	return true, err
}

// noteDateLocked makes the date of the local copy survive a power cut, when
// nothing else will. Bytes that came after the last record bring a COMMIT, and
// its flush takes the date along. Any other date goes into the notes of ended
// saves: a program sets it after its last byte (macOS sends every byte and its
// COMMIT before the date), and one flush a second is enough for all of them.
//
// Not for an open save without a byte: a program can create its file, date it and
// only then read what it copies. Its own close brings a record and a flush.
func (e *SpoolEntry) noteDateLocked(at time.Time) {
	if e.rec.open || e.rec.off || e.file != nil && e.writtenEnd == 0 {
		return
	}
	seq := e.rec.seq
	if e.file == nil || e.rec.adopt {
		seq = recordSeqOf(e.spoolFile)
	}
	e.endedLog().note(endedKey(e.spoolFile), endedNote{seq: seq, date: at.UnixNano()})
}

// Chtimes applies the date of an NFS SETATTR (cp -p, ditto, Finder, touch). The
// access time is not kept. mtime is zero when only the access time is set.
func (jc *juiceChange) Chtimes(name string, _, mtime time.Time) error {
	h := jc.handler
	h.clearExclusiveCreate(name)
	if mtime.IsZero() {
		return nil
	}
	rel, err := writeRel(strings.TrimPrefix(name, "/"), false)
	if err != nil {
		return err
	}
	jfs := &juiceFS{handler: h, file: jc.file}
	if row := h.store.LookupByPath(rel); row != nil && row.IsDir && (jc.file == 0 || h.store.SameFile(jc.file, row.Inode)) {
		if h.drainer.Load() != nil {
			return h.dateLater(row, mtime, rowMtimeNs(row))
		}
		if pin.IsOffline() {
			return nil
		}
		err := h.dateFolder(rel, row.Inode, mtime)
		if gone := (*attrsGone)(nil); errors.As(err, &gone) {
			return nil
		}
		return err
	}
	var waiting *SpoolEntry
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(rel); ok {
			waiting = save
			if jc.file != 0 && save.Inode() != 0 {
				if err := jfs.checkHandle(rel, save.Inode()); err != nil {
					return err
				}
			}
			if done, err := save.setDate(mtime, true); done {
				h.dropDate(rel)
				return err
			}
		}
	}
	if err := h.movesFirstUnlessSaved(rel); err != nil {
		return err
	}
	_, err = runNamespaceOperation(h, []string{rel}, func(op *namespaceOperation) (struct{}, error) {
		op.what = "set the date"
		if err := jfs.checkHandleName(rel); err != nil {
			return struct{}{}, err
		}
		if !pin.IsOffline() {
			h.dropDate(rel)
		}
		before := h.beforeChange(rel)
		preCtimeNs := h.beforeChangeCtime(rel, before)
		err := h.setDate(op, rel, mtime, jc.file)
		if err == nil {
			h.changedHere(rel, before, preCtimeNs, h.shownRow(rel)) // late_rename.go
		}
		return struct{}{}, err
	}, nil)
	if waiting != nil && errors.Is(err, errFUSETimeout) {
		// The upload holds the name. The save shows the date, and the server's
		// file gets it from the end of the upload (settleDate) or after it.
		was := waiting.ModTime().UnixNano()
		if _, err := waiting.setDate(mtime, false); err != nil {
			jmlog.Debug("the copy of a save that just ended took no date", "path", rel, "error", err.Error())
		}
		if row := h.store.LookupByPath(rel); row != nil && h.drainer.Load() != nil {
			return h.dateLater(row, mtime, was)
		}
		return nil
	}
	return err
}

// setDate runs while op owns rel, so no upload of rel ends meanwhile: one that
// already read the old date sees the new one at its end (Drainer.settleDate).
// file is the number of the file that the date is for (0: the row's).
func (h *JuiceMountHandler) setDate(op *namespaceOperation, rel string, mtime time.Time, file uint64) error {
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(rel); ok {
			_, err := save.setDate(mtime, false)
			return err
		}
		if row := h.store.LookupByPath(rel); row != nil && !row.IsDir && spool.heldName(rel) && h.drainer.Load() != nil {
			// A restart set the save aside, and the name does not show the server's file
			// yet. The date is for that one.
			return h.dateLater(row, mtime, rowMtimeNs(row))
		}
		if spool.HasPending(rel) || spool.ReadFault(rel) {
			return nil // a save that this Mac cannot read now
		}
		if h.refusesHalfWritten(spool, rel) {
			return nil // a new date would look like a new version
		}
	}
	return h.setServerDate(op, rel, mtime, file)
}

// setServerDate dates the server's file at rel, and only the file that is meant:
// the mirror can be behind a teammate's new file at the name. So the file is
// opened, its number is judged as for a WRITE (checkOpened), and the date goes
// through what was opened.
func (h *JuiceMountHandler) setServerDate(op *namespaceOperation, rel string, mtime time.Time, file uint64) error {
	row := h.store.LookupByPath(rel)
	if row == nil || row.IsDir || !row.Mode.IsRegular() {
		return nil
	}
	if pin.IsOffline() {
		if h.drainer.Load() == nil {
			return nil
		}
		return h.dateLater(row, mtime, rowMtimeNs(row)) // the server gets it when the link is back
	}
	h.inPlaceDates.forget(row.Inode)
	me, we := h.writeRoute()
	if row.MtimeNsecKnown && row.NFSMtime().Equal(mtime) || h.fusePath == "" && we == nil {
		return nil
	}
	if file == 0 {
		file = row.Inode
	}
	listed := false // the row is of the file that gets the date
	var preMark metadata.OwnMtimeMark
	before := func(inode uint64) error {
		if err := (&juiceFS{handler: h, file: file}).checkOpened(rel, inode); err != nil {
			return err
		}
		if listed = h.store.SameFile(row.Inode, inode); listed {
			// Marked first: the feed can bring the change before this returns.
			preMark = h.store.NoteOwnMtime(rel, row.Size, mtime)
		}
		return nil
	}
	known := h.asKnown(rel, row) // before the change: is the file what this Mac knows?
	got, gotCtime, err := h.dateOnServerObserved(me, we, rel, mtime, false, before)
	var refused *nfslib.NFSStatusError
	if errors.As(err, &refused) {
		return err // checkOpened: the handle's file is gone
	}
	if err = h.classifyBlipError(err); err != nil {
		if errors.Is(err, errFUSETimeout) || errors.Is(err, errBackendBlip) || errors.Is(err, context.DeadlineExceeded) {
			return err // the client sends it again
		}
		if errors.Is(err, syscall.ENOENT) && h.movedAway(row, 0) {
			return os.ErrNotExist // it has another name now (SettleHandle)
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrPermission) && !errors.Is(err, syscall.EROFS) && !errors.Is(err, syscall.ENOTSUP) {
			if isInfraUnavailable(err) {
				return errFUSETimeout
			}
			return err // not done
		}
		// As a mode that the server refuses (Chmod): the copy itself is right.
		jmlog.Warn("the server did not take the date of a file", "path", rel, "error", err.Error())
		return nil
	}
	op.mutated = true
	if !listed {
		return nil // the feed brings the row of this file
	}
	var verifiedCtime time.Time
	if known {
		ino := h.numberOnServer(row)
		h.noteVerifiedOwnAttrAt(ino, h.postOwnAttrCtime(rel, ino, row.Size, got.UnixNano()))
		verifiedCtime = gotCtime
	}
	if err := h.store.SetOwnMtimeObserved(rel, row.Inode, got, verifiedCtime, preMark); err != nil {
		return err
	}
	h.used.retag(rel, h.fileOf(row.Inode), row.Size, got.UnixNano())
	h.sidecar.retag(rel, got.UnixNano(), row.Size)
	return nil
}

// dateOnServer gives the file or folder at rel the date at, if before accepts its
// number, and returns the date that it has then.
func (h *JuiceMountHandler) dateOnServer(me MetaEngine, we WriteEngine, rel string, at time.Time, dir bool, before func(inode uint64) error) (time.Time, error) {
	got, _, err := h.dateOnServerObserved(me, we, rel, at, dir, before)
	return got, err
}

func (h *JuiceMountHandler) dateOnServerObserved(me MetaEngine, we WriteEngine, rel string, at time.Time, dir bool, before func(inode uint64) error) (mtime, ctime time.Time, err error) {
	if we != nil {
		ctx, cancel := foregroundCtx()
		defer cancel()
		err := whenFree(ctx, func() (err error) {
			mtime, ctime, err = h.engineChtimesObserved(ctx, me, we, rel, at, dir, before)
			return foregroundErr(err)
		})
		if errors.Is(err, syscall.ESTALE) {
			err = errFileReplaced // since the look at its number: the next try decides
		}
		return mtime, ctime, err
	}
	start := time.Now()
	timer := time.NewTimer(mutationOpTimeout())
	wait, depth, ok := acquireFUSEGate(nfsLstatGate, timer)
	timer.Stop()
	if !ok {
		metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpChmod, metrics.FUSEGateNFSLstat,
			0, wait, time.Since(start), metrics.FUSEOutcomeGateTimeout)
		return time.Time{}, time.Time{}, errFUSETimeout
	}
	defer func() { <-nfsLstatGate }()
	cleanRel := strings.TrimPrefix(path.Clean("/"+rel), "/")
	// For the volume root (cleanRel == ""), its parent directory lives on the
	// host outside the FUSE mount, so only FD-pinned updates may run.
	mtime, ctime, err = dateOpenedNodeObserved(path.Join(h.fusePath, cleanRel), at, dir, cleanRel != "", before)
	metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpChmod, metrics.FUSEGateNFSLstat,
		depth, wait, time.Since(start), metrics.FUSEOutcomeOK)
	return mtime, ctime, err
}

// checkOpened is the rule for a change through jfs's handle when the file at
// name was opened and has inode on the volume: a file that this client does not
// mean is refused, and one that a teammate renamed is followed (OpenFile).
func (jfs *juiceFS) checkOpened(name string, inode uint64) error {
	jfs.handler.store.AdoptFileInode(name, jfs.file, inode)
	return jfs.checkHandle(name, inode)
}

// testBeforeDate runs between the look at a file's number and the change of its
// date (tests).
var testBeforeDate func(name string)

// testOpenedInode is the number of an opened file (tests with a volume that
// cannot choose the numbers of its folders replace it).
var testOpenedInode = func(_ string, fi os.FileInfo) uint64 { return statInode(fi) }

// dateOpenedFile opens the file or folder at name and gives it the date at, if
// before accepts its inode. It returns the date that the file has then.
func dateOpenedFile(name string, at time.Time, dir bool, before func(inode uint64) error) (time.Time, error) {
	return dateOpenedNode(name, at, dir, true, before)
}

func dateOpenedNode(name string, at time.Time, dir, allowParentFallback bool, before func(inode uint64) error) (time.Time, error) {
	got, _, err := dateOpenedNodeObserved(name, at, dir, allowParentFallback, before)
	return got, err
}

func dateOpenedFileObserved(name string, at time.Time, dir bool, before func(inode uint64) error) (mtime, ctime time.Time, err error) {
	return dateOpenedNodeObserved(name, at, dir, true, before)
}

func dateOpenedNodeObserved(name string, at time.Time, dir, allowParentFallback bool, before func(inode uint64) error) (mtime, ctime time.Time, err error) {
	const flags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	f, err := os.OpenFile(name, os.O_RDONLY|flags, 0)
	if !dir && errors.Is(err, os.ErrPermission) {
		f, err = os.OpenFile(name, os.O_WRONLY|flags, 0)
	}
	if err != nil {
		if errors.Is(err, syscall.ELOOP) { // a link has the name
			if fi, lerr := os.Lstat(name); lerr == nil {
				if berr := before(statInode(fi)); berr != nil {
					err = berr
				}
			}
		}
		return time.Time{}, time.Time{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if err := before(testOpenedInode(name, fi)); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !datable(fi.Mode(), dir) {
		return time.Time{}, time.Time{}, syscall.ESTALE
	}
	if testBeforeDate != nil {
		testBeforeDate(name)
	}
	if dir {
		got, err := dateDir(f, name, fi, at, allowParentFallback)
		return got, time.Time{}, err
	}
	return dateFileObserved(f, at)
}

func datable(mode os.FileMode, dir bool) bool { return mode.IsRegular() && !dir || mode.IsDir() && dir }

// dateFile gives f the date at and returns the one that it has then: macFUSE can
// cut it, and a date is called known only when the server has it.
func dateFile(f *os.File, at time.Time) (time.Time, error) {
	got, _, err := dateFileObserved(f, at)
	return got, err
}

func dateFileTimes(f *os.File, at time.Time) (mtime, ctime time.Time, err error) {
	return dateFileObserved(f, at)
}

func dateFileObserved(f *os.File, at time.Time) (mtime, ctime time.Time, err error) {
	if err := replacementFDSetMtime(int(f.Fd()), at.UnixNano()); err != nil {
		return time.Time{}, time.Time{}, err
	}
	fi, err := testDateRead(f)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	var st unix.Stat_t
	if kernelFstat(int(f.Fd()), &st) == nil {
		ctime = time.Unix(0, st.Ctim.Nano())
	} else {
		ctime = fileInfoCtime(fi)
	}
	return fi.ModTime(), ctime, nil
}

// errDirMtimeUnchanged is returned when every directory mtime syscall returned
// nil without actually moving the directory's mtime on readback. Wrapping
// syscall.ENOTSUP lets waiting_attrs retry with backoff and eventually warn
// instead of falsely settling the date as done on the first silent no-op.
var errDirMtimeUnchanged = fmt.Errorf("directory mtime unchanged after update: %w", syscall.ENOTSUP)

// dateDir gives the opened directory f the date at and verifies via fstat
// readback that the mtime moved. On Darwin macFUSE, SYS_FSETATTRLIST on an
// O_RDONLY directory descriptor can silently succeed without changing mtime.
// Directories therefore try FD-pinned utimensat first, then FD-pinned futimes
// (bypassing vfs_attrlist on Darwin), and finally parent-FD-pinned utimensat
// with AT_SYMLINK_NOFOLLOW after verifying inode, device, directory type, and
// FUSE mount identity.
func dateDir(f *os.File, name string, pre os.FileInfo, at time.Time, allowParentFallback bool) (time.Time, error) {
	preMtime := pre.ModTime()
	ns := at.UnixNano()
	var lastErr error
	try := func(set func() error) (time.Time, bool, error) {
		if err := set(); err != nil {
			lastErr = err
			return time.Time{}, false, nil
		}
		fi, err := testDateRead(f)
		if err != nil {
			return time.Time{}, false, err
		}
		got := fi.ModTime()
		if dirDateApplied(got, at) || dirDateConcurrentChange(got, preMtime, at) {
			return got, true, nil
		}
		return got, false, nil
	}
	if got, ok, err := try(func() error { return dirFDSetMtime(int(f.Fd()), ns) }); err != nil || ok {
		return got, err
	}
	if got, ok, err := try(func() error { return dirFDSetMtimeFutimes(int(f.Fd()), ns) }); err != nil || ok {
		return got, err
	}
	if allowParentFallback {
		if got, ok, err := try(func() error { return dateDirByParentFD(name, pre, ns) }); err != nil || ok {
			return got, err
		}
	}
	if lastErr != nil {
		return time.Time{}, lastErr
	}
	return time.Time{}, errDirMtimeUnchanged
}

// dirDateApplied reports whether readback got matches want exactly or at
// microsecond truncation (as produced by futimes or a microsecond-resolution
// mount). Coarser differences (such as an unchanged timestamp within 1 second)
// are rejected so silent no-ops trigger fallback.
func dirDateApplied(got, want time.Time) bool {
	return got.Equal(want) || got.Equal(truncMicro(want))
}

func truncMicro(t time.Time) time.Time {
	return time.Unix(t.Unix(), int64(t.Nanosecond()/1000)*1000)
}

// dirDateConcurrentChange reports that another writer advanced the directory's
// mtime past pre while we dated it (e.g. creating a child in the folder), so
// the update did not silently no-op and must not retry or clobber newer work.
func dirDateConcurrentChange(got, pre, want time.Time) bool {
	return got.After(pre) && (got.After(want) || !want.After(pre))
}

func dateDirByParentFD(name string, pre os.FileInfo, ns int64) error {
	preSt, ok := pre.Sys().(*syscall.Stat_t)
	if !ok {
		return syscall.ESTALE
	}
	clean := filepath.Clean(name)
	base := filepath.Base(clean)
	if base == "" || base == "." || base == "/" || base == ".." {
		return syscall.ESTALE
	}
	parent := filepath.Dir(clean)
	parentFD, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(parentFD)
	if err := pin.FUSEIdentityCheckFD(uintptr(parentFD)); err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstatat(parentFD, base, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if uint64(st.Ino) != uint64(preSt.Ino) || uint64(st.Dev) != uint64(preSt.Dev) || !fuseFileMode(uint32(st.Mode)).IsDir() { //nolint:unconvert // int types differ on Darwin
		return syscall.ESTALE
	}
	if err := pin.FUSEIdentityCheckDev(uint64(st.Dev)); err != nil { //nolint:unconvert // int32 on Darwin
		return err
	}
	return dirParentFDSetMtime(parentFD, base, ns)
}

var (
	dirFDSetMtime        = dirFDSetMtimeDefault
	dirFDSetMtimeFutimes = dirFDSetMtimeFutimesDefault
	dirParentFDSetMtime  = func(parentFD int, base string, ns int64) error {
		stamp := unix.NsecToTimespec(ns)
		return unix.UtimesNanoAt(parentFD, base, []unix.Timespec{stamp, stamp}, unix.AT_SYMLINK_NOFOLLOW)
	}
)

var testDateRead = (*os.File).Stat // replaced by tests

// engineChtimes is dateOpenedFile over the engine, which changes a file by its
// number and answers with the date that the file has then.
func (h *JuiceMountHandler) engineChtimes(ctx context.Context, me MetaEngine, we WriteEngine, rel string, at time.Time, dir bool, before func(inode uint64) error) (time.Time, error) {
	got, _, err := h.engineChtimesObserved(ctx, me, we, rel, at, dir, before)
	return got, err
}

func (h *JuiceMountHandler) engineChtimesObserved(ctx context.Context, me MetaEngine, we WriteEngine, rel string, at time.Time, dir bool, before func(inode uint64) error) (mtime, ctime time.Time, err error) {
	a, ref, err := h.metaResolve(ctx, me, rel, false)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if err := before(ref.Ino); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !datable(a.Mode, dir) {
		return time.Time{}, time.Time{}, syscall.ESTALE
	}
	if testBeforeDate != nil {
		testBeforeDate(rel)
	}
	return engineDateObserved(ctx, we, ref, at)
}

func engineDate(ctx context.Context, we WriteEngine, ref NodeRef, at time.Time) (time.Time, error) {
	got, _, err := engineDateObserved(ctx, we, ref, at)
	return got, err
}

func engineDateTimes(ctx context.Context, we WriteEngine, ref NodeRef, at time.Time) (time.Time, time.Time, error) {
	return engineDateObserved(ctx, we, ref, at)
}

func engineDateObserved(ctx context.Context, we WriteEngine, ref NodeRef, at time.Time) (mtime, ctime time.Time, err error) {
	a, err := we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: at, Mtime: at})
	return a.Mtime, a.Ctime, err
}

func (f *engineEffectFile) SetMtime(at time.Time) (time.Time, error) {
	ctx, cancel := writeCtx()
	defer cancel()
	return engineDate(ctx, f.rt.we, f.ref, at)
}

func (f *engineEffectFile) SetMtimeTimes(at time.Time) (mtime, ctime time.Time, err error) {
	ctx, cancel := writeCtx()
	defer cancel()
	return engineDateTimes(ctx, f.rt.we, f.ref, at)
}

// dateUploaded gives the uploaded file the date of its save, through the
// descriptor f that wrote it, or by its number over the engine. It returns the
// date that the file has then.
func (d *Drainer) dateUploaded(rt drainRoute, f *os.File, name string, inode uint64, at time.Time) (time.Time, error) {
	mtime, _, err := d.dateUploadedTimes(rt, f, name, inode, at)
	return mtime, err
}

func (d *Drainer) dateUploadedTimes(rt drainRoute, f *os.File, name string, inode uint64, at time.Time) (time.Time, time.Time, error) {
	if testBeforeDate != nil {
		testBeforeDate(name)
	}
	if f != nil {
		return dateFileTimes(f, at)
	}
	rel, err := d.engineRel(name)
	if err != nil {
		return time.Time{}, time.Time{}, syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	return engineDateTimes(ctx, rt.we, NodeRef{Ino: inode, RelPath: rel}, at)
}

// waitingFileInfo is a save that waits for its upload, in a listing. row is the
// date of its mirror row: the listing's cookie verifier hashes dates, and one
// that moves with each WRITE would break a listing of several pages.
type waitingFileInfo struct {
	os.FileInfo
	row time.Time
}

func (w waitingFileInfo) ChangeTime() time.Time {
	if ct, ok := w.FileInfo.(nfslib.ChangeTimeInfo); ok {
		if t := ct.ChangeTime(); !t.IsZero() {
			return t
		}
	}
	return w.ModTime()
}

// settleDate runs at the end of an upload, while the drainer owns the name: an
// application can have set the date after the upload read it.
func (d *Drainer) settleDate(p *pendingDrain) {
	e, ok := d.spool.index.Lookup(p.row.NFSPath)
	if !ok || e.ID() != p.row.ID {
		return
	}
	want := e.ModTime()
	if want.Equal(p.asked) || p.exact && want.Equal(p.mtime) || p.mtime.IsZero() {
		return
	}
	mark := func(at time.Time) {
		if owner := d.spool.Meta().Owner(); owner != nil {
			owner.NoteOwnContent(p.row.NFSPath, p.row.Size, at)
		}
	}
	mark(want)
	var got, gotCtime time.Time
	var err error
	switch {
	case p.fd != nil:
		got, gotCtime, err = dateFileTimes(p.fd, want)
	case p.engFD != nil:
		if setter, ok := p.engFD.(interface {
			SetMtimeTimes(time.Time) (time.Time, time.Time, error)
		}); ok {
			got, gotCtime, err = setter.SetMtimeTimes(want)
		} else {
			got, err = p.engFD.SetMtime(want)
			if err == nil {
				gotCtime = time.Now()
			}
		}
	default:
		return
	}
	if err != nil {
		jmlog.Warn("drain: the server's file did not take the date of the save", "path", p.row.NFSPath, "error", err.Error())
		return
	}
	if !got.Equal(want) {
		mark(got)
	}
	p.mtime, p.exact = got, true
	if !gotCtime.IsZero() {
		p.ctime = gotCtime
	}
	if p.ctimeNs != 0 || (d.ns != nil && d.ns.tracksLateRename(p.row.NFSPath)) {
		p.ctimeNs = 0
		var fi os.FileInfo
		var statErr error
		if p.fd != nil {
			fi, statErr = p.fd.Stat()
		} else if p.engFD != nil {
			fi, statErr = p.engFD.Stat()
		}
		if statErr == nil {
			if c := fileCtimeNs(fi); c != 0 {
				p.ctimeNs = c
			}
		}
	}
}
