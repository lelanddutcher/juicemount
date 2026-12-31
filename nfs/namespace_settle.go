package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// SETTLING THE NAMES OF A FAILED OPERATION.
//
// An operation that changed something and then failed leaves its names in
// doubt: the volume, the mirror and the spool may disagree. Serving them could
// show the wrong file, and running the next change on them could overwrite the
// right one, so they stay held (H8). They used to stay held until the next
// start, which hid the file, blocked its folder's listing and told a client
// that wanted the name to try later without end.
//
// The truth is on the volume and in the spool. A settle loop looks there,
// makes the mirror agree and releases the names. While the volume does not
// answer, the names stay held and the loop goes on.

// settleGrace is how long a caller that needs such a name is told to try
// later. After it the answer is an I/O error, so no call waits without end;
// the loop goes on and the name comes back when the volume answers.
//
// Without a link nobody can settle a name. When the link is back the grace begins again:
// a write that came during a long outage must not hear of an I/O error in the seconds
// that the look needs.
//
// A time without the engine helper does not count either: nobody can settle a name then,
// and an error would make macOS throw away the bytes of a WRITE that the next helper
// takes. The limit of refusedRunLimit holds all the same, so no program hangs for ever.
const settleGrace = 20 * time.Second

// graceLeftLocked is how much of settleGrace is left.
func (op *namespaceOperation) graceLeftLocked() time.Duration {
	from := op.failedAt
	if back := op.owner.linkBackLocked(); back.After(from) {
		from = back
	}
	if time.Since(from) >= refusedRunLimit {
		return 0
	}
	if away := op.owner.away; away != nil && away() {
		op.noHelper, op.backAt = true, time.Time{}
		return settleGrace
	}
	if op.noHelper {
		if op.backAt.IsZero() {
			op.backAt = time.Now()
		}
		if op.backAt.After(from) {
			from = op.backAt
		}
	}
	return settleGrace - time.Since(from)
}

func (c *namespaceCoordinator) linkBackLocked() time.Time {
	if c.linkBack != nil {
		return c.linkBack()
	}
	return pin.OfflineEnded()
}

const (
	// settleFirstWait is how long the failed operation itself waits for the
	// first look, so that its names are normally free when the call returns.
	settleFirstWait = time.Second
	settleMaxPause  = 5 * time.Second
	settleLookBound = 2 * time.Second
)

// errHeldByJournal refuses to settle a name whose durable journal (a prepared
// create, an in-place write, an accepted replacement) is not finished. That
// journal has its own recovery.
var errHeldByJournal = errors.New("an unfinished change is recorded for this name")

// tryLaterLocked reports whether a caller of a failed operation's name should
// come back: the names are being settled, and not for too long yet. The settle loop does
// it, or the drainer (settles) as soon as the link is back.
func (op *namespaceOperation) tryLaterLocked() bool {
	drainer := op.settles && !pin.IsOffline() && op.owner.linkBackLocked().After(op.failedAt)
	return (op.settling || op.settles && op.noHelper || drainer) && op.graceLeftLocked() > 0
}

// busyNamespace is a retryable (NFS3ERR_JUKEBOX) refusal for a busy, settling,
// or in-flight namespace name. It matches both errFUSETimeout (for JUKEBOX and
// client retry handling) and nfslib.ErrNameBusy (so logs distinguish busy names
// from a wedged FUSE mount).
type busyNamespace struct {
	msg   string
	cause error
}

func (e busyNamespace) Error() string {
	if e.cause != nil {
		return e.msg + ": " + e.cause.Error()
	}
	return e.msg
}

func (e busyNamespace) Is(target error) bool {
	return target == errFUSETimeout || target == nfslib.ErrNameBusy
}

func (e busyNamespace) Unwrap() error { return e.cause }

// refusal is the answer to a caller whose begin was refused: try later while
// the names are in work, an I/O error once a failed operation has held one of
// them past the grace.
func (c *namespaceCoordinator) refusal(names ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	live := 0
	activeName, settlingName := "", ""
	for op, held := range c.active {
		if !op.failed {
			live++
		}
		// Without a link a write inside a file of the server is refused, also behind one
		// whose outcome nobody knows until the link is back.
		alone := op.failed && op.settles && pin.IsOffline()
		hard := alone || (op.failed && !op.tryLaterLocked())
		for _, name := range names {
			clean := cleanNamespaceName(name)
			for _, other := range held {
				if !namespaceConflict(clean, false, other, op.shallow) {
					continue
				}
				if hard {
					if alone {
						return pin.ErrOfflineNotAvailable
					}
					return syscall.EIO
				}
				if op.failed {
					if settlingName == "" {
						settlingName = clean
					}
				} else if activeName == "" {
					activeName = clean
				}
			}
		}
	}
	switch {
	case activeName != "":
		return busyNamespace{msg: "nfs: another request changes " + activeName}
	case settlingName != "":
		return busyNamespace{msg: "nfs: waiting to settle " + settlingName}
	case c.stopping:
		return busyNamespace{msg: "nfs: server is stopping"}
	case live >= 24:
		return busyNamespace{msg: "nfs: too many name changes in flight"}
	case len(names) > 0:
		return busyNamespace{msg: "nfs: another request changes " + cleanNamespaceName(names[0])}
	default:
		return busyNamespace{msg: "nfs: name is busy"}
	}
}

// heldUploads answers a change of a name whose last upload step is still
// repeated (spool_set_aside.go): try later at first, because that normally ends
// within seconds, and an I/O error once the same upload refused for longer than
// the grace. Without a link nobody repeats the step, so the answer is "not available
// offline" at once, and the grace begins when the link is back.
type heldUploads struct {
	mu    sync.Mutex
	since map[string]time.Time // completion ID -> first refusal
}

func (u *heldUploads) refusal(err error) error {
	var held *metadata.PendingDrainCompletion
	if !errors.As(err, &held) || len(held.Rows) == 0 {
		return err
	}
	id, now := held.Rows[0].CompletionID, time.Now()
	if pin.IsOffline() {
		return fmt.Errorf("%w: %w", pin.ErrOfflineNotAvailable, err)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.since) >= 1024 {
		for k, at := range u.since {
			if now.Sub(at) > time.Hour {
				delete(u.since, k)
			}
		}
	}
	first, ok := u.since[id]
	if !ok {
		if u.since == nil {
			u.since = make(map[string]time.Time)
		}
		first, u.since[id] = now, now
	}
	if now.Sub(first) < settleGrace {
		return busyNamespace{msg: "nfs: waiting for upload completion", cause: err}
	}
	return fmt.Errorf("%w: %w", syscall.EIO, err)
}

// settleFailed logs the failure and runs settle until it succeeds. It returns
// after the first look, or after settleFirstWait.
func (c *namespaceCoordinator) settleFailed(op *namespaceOperation, names []string, cause error, settle func() error) {
	what := op.what
	if what == "" {
		what = "change"
	}
	reason := "a step after the change failed"
	if cause != nil {
		reason = cause.Error()
	}
	jmlog.Warn("an operation failed after it changed something; its names are held until the volume shows their state",
		"operation", what, "names", strings.Join(names, ", "), "error", reason, "will_settle", settle != nil)
	if settle == nil {
		return
	}
	first := make(chan struct{})
	go c.settleLoop(op, what, names, settle, first)
	timer := time.NewTimer(settleFirstWait)
	defer timer.Stop()
	select {
	case <-first:
	case <-timer.C:
	}
}

func (c *namespaceCoordinator) settleLoop(op *namespaceOperation, what string, names []string, settle func() error, first chan struct{}) {
	pause := 50 * time.Millisecond
	warned := false
	for {
		c.mu.Lock()
		quit, stopping := c.quit, c.stopping
		c.mu.Unlock()
		err := error(nil)
		if !stopping {
			err = settle()
		}
		c.mu.Lock()
		held := time.Since(op.failedAt)
		switch {
		case !stopping && err == nil:
			delete(c.active, op)
			op.settling = false
		case stopping || c.stopping || errors.Is(err, errHeldByJournal):
			op.settling = false
		}
		again := op.settling && err != nil
		c.signalLocked()
		c.mu.Unlock()
		if first != nil {
			close(first)
			first = nil
		}
		if !again {
			if err == nil && !stopping {
				jmlog.Info("names of a failed operation are settled and free again",
					"operation", what, "names", strings.Join(names, ", "), "held_ms", held.Milliseconds())
			}
			return
		}
		if !warned && held > settleGrace {
			warned = true
			jmlog.Warn("names of a failed operation are not settled yet; calls on them get an I/O error until the volume answers",
				"operation", what, "names", strings.Join(names, ", "), "error", err.Error())
		}
		select {
		case <-quit:
		case <-time.After(pause):
		}
		pause = min(2*pause, settleMaxPause)
	}
}

// volumeLstat reports what the volume holds at rel. nil, nil: surely nothing.
// An error means the volume did not say.
func (h *JuiceMountHandler) volumeLstat(rel string) (os.FileInfo, error) {
	if pin.IsOffline() {
		return nil, pin.ErrOfflineNotAvailable
	}
	if err := h.cacheBackendError(); err != nil {
		return nil, err
	}
	if h.metaRoute() == nil {
		// Without the mount, every path below it reads as "no such file".
		if h.fusePath == "" {
			return nil, syscall.EIO
		}
		if ok, why := pin.FUSEIdentityState(); !ok {
			return nil, fmt.Errorf("the volume is not mounted: %s", why)
		}
	}
	missing, ok := h.lstatNotExistRel(metrics.FUSESrcForeground, rel, settleLookBound)
	if !ok {
		return nil, errFUSETimeout
	}
	if missing {
		// The check above is up to 2 s old, and a mount that died since is a
		// plain folder where every path is missing. So check after the look
		// (as metadata/redis.go does before a prune).
		if h.metaRoute() == nil {
			if ok, why := pin.FUSEIdentityFresh(); !ok {
				return nil, fmt.Errorf("the volume is not mounted: %s", why)
			}
		}
		return nil, nil
	}
	fi, ok := h.lstatRel(metrics.FUSESrcForeground, rel, settleLookBound)
	if !ok {
		return nil, errFUSETimeout
	}
	if fi == nil {
		return nil, fmt.Errorf("look at %q on the volume: %w", rel, syscall.EIO)
	}
	return fi, nil
}

// endReplaced ends the save that waited at name, after a rename has put a file of the server
// there. Before the server's answer it must not: the rename can still be refused, and that
// save is the only copy of its text. The operation of the caller owns the name.
func (h *JuiceMountHandler) endReplaced(name string) error {
	spool := h.spool.Load()
	if spool == nil {
		return nil
	}
	var activeIno uint64
	if active, ok := spool.LookupActive(name); ok {
		activeIno = active.Inode()
	}
	had, remove, err := spool.cancelSave(name)
	if err != nil {
		return err
	}
	if (&juiceFS{handler: h}).flushNames(had, name) {
		_ = remove() // it says so in the log
	}
	h.forgetUnuploadedSynthetic(activeIno, name, false)
	return nil
}

// keepReplaced is endReplaced for a rename that the server has not made yet: the local copy
// of the save stays until then (kept_saves.go).
func (h *JuiceMountHandler) keepReplaced(name string) error {
	spool := h.spool.Load()
	if spool == nil {
		return nil
	}
	if _, moved := spool.movedTo(name); !moved {
		return h.endReplaced(name) // the server has the file under this name
	}
	var activeIno uint64
	if active, ok := spool.LookupActive(name); ok {
		activeIno = active.Inode()
	}
	_, err := spool.keepReplaced(name)
	if err == nil {
		h.forgetUnuploadedSynthetic(activeIno, name, false)
	}
	return err
}

// settleNames is the coordinator's settle: each name on its own.
func (h *JuiceMountHandler) settleNames(names []string) error {
	for _, name := range names {
		if err := h.settleName(name); err != nil {
			return err
		}
	}
	return nil
}

// waitsHere reports whether this Mac still has something to upload at name.
func (h *JuiceMountHandler) waitsHere(name string) bool {
	return h.waitsHereExcept(name, 0)
}

// waitsHereExcept reports whether this Mac still has something to upload at name
// other than the spool row ignoreSpoolID (when non-zero).
func (h *JuiceMountHandler) waitsHereExcept(name string, ignoreSpoolID int64) bool {
	spool := h.spool.Load()
	if spool == nil {
		return false
	}
	if se, ok := spool.LookupActive(name); ok && (ignoreSpoolID == 0 || se.ID() != ignoreSpoolID) {
		return true
	}
	if _, ok := spool.pendingDir(name); ok {
		return true
	}
	if ignoreSpoolID == 0 {
		if spool.HasPending(name) {
			return true
		}
	} else if row, err := spool.Meta().LookupByPath(name); err == nil && row != nil && row.ID != ignoreSpoolID {
		return true
	}
	if _, moved := spool.movedTo(name); moved {
		return true // the server does not have it under this name yet
	}
	if row, err := spool.Meta().LookupUndrainedByPath(name); err == nil && row != nil && row.ID != ignoreSpoolID && row.RetiredBy == 0 && row.QualificationHold == "" {
		return true // a save without an open entry, also one whose upload failed
	}
	target, err := spool.Meta().GetPendingSymlink(name)
	return err == nil && target != ""
}

func (h *JuiceMountHandler) journalHolds(name string) error {
	if held, err := h.store.HasUnfinishedChange(name); err != nil {
		return err
	} else if held {
		return fmt.Errorf("%q: %w", name, errHeldByJournal)
	}
	if spool := h.spool.Load(); spool != nil {
		if err := spool.Meta().CheckReplacementUnder(name); err != nil {
			return fmt.Errorf("%q: %w: %w", name, errHeldByJournal, err)
		}
	}
	return nil
}

// settleName makes the mirror row of name agree with the file that has the
// name now: the save that waits in the spool, else the file on the volume.
func (h *JuiceMountHandler) settleName(name string) error {
	if name == "." || name == "" {
		return nil
	}
	if err := h.journalHolds(name); err != nil {
		return err
	}
	row := h.store.LookupByPath(name)
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(name); ok {
			if save.Inode() == 0 {
				save.SetInode(h.nextSyntheticInode())
			}
			if syntheticInode(save.Inode()) {
				h.store.RecordSyntheticHandle(save.Inode(), name)
			}
			if row != nil && !row.IsDir && row.Inode == save.Inode() {
				return h.keepRow(row)
			}
			e := metadata.MakeEntry(name, false, save.WrittenEnd(), save.ModTime(), save.Inode())
			e.LocalOnly = true
			return h.settledRow(e)
		}
		if dir, ok := spool.pendingDir(name); ok {
			if row != nil && row.IsDir {
				return h.keepRow(row)
			}
			e := metadata.MakeEntry(name, true, 0, time.Now(), dir.Inode)
			e.LocalOnly = true
			return h.settledRow(e)
		}
		if m, moved := spool.movedTo(name); moved && !spool.waitsForUpload(name) {
			return h.showMoved(name, m)
		}
		if h.waitsHere(name) {
			return nil // a link, or a save from before the start: its row stands
		}
		if spool.movedFrom(name) {
			if err := h.store.Delete(name); err != nil { // the server's file has another name here
				return err
			}
			if row != nil {
				h.dropNameCaches(name)
				h.clearWriteSize(name)
			}
			return nil
		}
	}
	fi, err := h.volumeLstat(name)
	if err != nil {
		return err
	}
	var shown *metadata.Entry
	if fi != nil {
		// nil: only a mount that is behind another client's rename shows it.
		shown = h.volumeEntry(name, fi)
	}
	if shown == nil {
		// Also without a row in memory: a remove that failed half way took it
		// from there only, and the database would bring it back.
		if err := h.store.Delete(name); err != nil {
			return err
		}
		if row == nil {
			return nil
		}
		if row.IsDir {
			h.clearDirListingTree(name)
		}
		h.dropNameCaches(name)
		h.clearWriteSize(name)
		return nil
	}
	inode := statInode(fi)
	// A half-written file is known by its number, so its row must have that one.
	spool := h.spool.Load()
	renumber := spool != nil && !fi.IsDir() && spool.stillHalfWritten(name, fi) && row != nil && row.Inode != inode
	if row != nil && !renumber && row.IsDir == fi.IsDir() && row.Mode&os.ModeSymlink == fi.Mode()&os.ModeSymlink &&
		(syntheticInode(row.Inode) || row.Inode == inode) &&
		(row.IsDir || row.Size == fi.Size() && row.Mtime.Unix() == fi.ModTime().Unix()) {
		return h.keepRow(row)
	}
	h.clampWriteSize(name, fi.Size())
	return h.settledRow(shown)
}

// keepRow writes a right row again, so that memory and database agree on it.
func (h *JuiceMountHandler) keepRow(row *metadata.Entry) error {
	e := metadata.MakeEntry(row.Path, row.IsDir, row.Size, row.Mtime, row.Inode)
	e.MtimeNsecKnown, e.Mode, e.LocalOnly = row.MtimeNsecKnown, row.Mode, row.LocalOnly
	return h.store.Insert(e)
}

func (h *JuiceMountHandler) settledRow(e *metadata.Entry) error {
	h.noteSingleChildInsert(e.Path)
	if err := h.store.Insert(e); err != nil {
		return err
	}
	h.dropNameCaches(e.Path)
	return nil
}

// dropNameCaches forgets what was read or opened under name and moves the time
// of its folder, so that a client looks the name up again.
func (h *JuiceMountHandler) dropNameCaches(name string) {
	h.invalidateReadCaches(name)
	h.reads.invalidatePath(name, false)
	h.invalidatePooledFDs(name)
	h.store.NoteDirectoryChanged(path.Dir(name))
}

// renameDone stands for "the source left its old name" in settleRename.
const renameDone = ^uint64(0)

// isSource reports whether fi, what the volume has at newpath, is the file that the mirror
// had at the old name. Without the server's number only the length and the second say so,
// and an older version of the file at newpath can have both. That is not enough when a save
// waits there: a yes ends it, and it is the only copy of its text.
func (h *JuiceMountHandler) isSource(row *metadata.Entry, fi os.FileInfo, newpath string) bool {
	if row == nil || fi == nil || row.IsDir != fi.IsDir() {
		return false
	}
	if ino, now := h.numberOnServer(row), statInode(fi); ino != 0 && now != 0 {
		return ino == now
	}
	return !row.IsDir && row.Size == fi.Size() && row.Mtime.Unix() == fi.ModTime().Unix() && !h.waitsHere(newpath)
}

// renameLanded reports whether a backend rename that returned an error has
// happened all the same. The reply can be lost, and macOS moves or deletes the
// "._" file of a name together with the name. localMoved: the source's waiting
// save already moved to newpath in the spool. An error means not known.
func (h *JuiceMountHandler) renameLanded(row *metadata.Entry, oldpath, newpath string, localMoved bool, source *uint64) (bool, error) {
	oldInfo, err := h.volumeLstat(oldpath)
	if err == nil && oldInfo != nil {
		*source = statInode(oldInfo)
	} else if err != nil && row != nil && !syntheticInode(row.Inode) {
		*source = row.Inode // the volume did not say, but the mirror knows the file
	}
	if err != nil || oldInfo != nil {
		return false, err
	}
	if localMoved {
		return true, nil // the source was in the spool only
	}
	newInfo, err := h.volumeLstat(newpath)
	return err == nil && h.isSource(row, newInfo, newpath), err
}

// settleRename ends a rename that failed half way, forward when a part of it
// happened: a save that already moved in the spool takes the file on the
// volume with it. moved reports that newpath now is what oldpath was. source is
// the file that had oldpath on the volume when the rename failed (renameLanded),
// or 0 when nobody knew it. Another client can put its own file there while this
// is repeated, so only that one file moves, and an unknown one never does.
func (h *JuiceMountHandler) settleRename(row *metadata.Entry, oldpath, newpath string, localMoved bool, source *uint64) (moved bool, err error) {
	for _, name := range []string{oldpath, newpath} {
		if err := h.journalHolds(name); err != nil {
			return false, err
		}
	}
	oldInfo, err := h.volumeLstat(oldpath)
	if err != nil {
		return false, err
	}
	if oldInfo != nil && localMoved && !h.waitsHere(oldpath) && *source != 0 && statInode(oldInfo) == *source {
		err := h.renameKnown(oldpath, newpath, shownFile{entry: h.store.LookupByPath(newpath)}, renameGuess{src: *source})
		if errors.Is(err, errTheirs) {
			err = h.leaveUploaded(oldpath, newpath, h.localSave(newpath))
			*source = 0
		}
		if err != nil && !os.IsNotExist(err) {
			return false, err
		}
		if oldInfo, err = h.volumeLstat(oldpath); err != nil {
			return false, err
		}
	}
	newInfo, err := h.volumeLstat(newpath)
	if err != nil {
		return false, err
	}
	moved = oldInfo == nil && !h.waitsHere(oldpath) && (localMoved && h.waitsHere(newpath) || h.isSource(row, newInfo, newpath))
	if moved && !localMoved {
		if err := h.endReplaced(newpath); err != nil {
			return false, err
		}
	}
	if moved && h.store.LookupByPath(oldpath) != nil {
		from, to, err := h.store.CaptureRename(oldpath, newpath)
		if err != nil {
			return false, err
		}
		if from.Incarnation != "" {
			if _, err := h.store.RenameExpected(from, to); err != nil {
				return false, err
			}
		}
		if *source != renameDone { // else rename moved it before the mirror refused
			h.moveWriteSize(oldpath, newpath, row != nil && row.IsDir)
		}
		h.dropNameCaches(oldpath)
		h.dropNameCaches(newpath)
	}
	return moved, h.settleNames([]string{oldpath, newpath})
}
