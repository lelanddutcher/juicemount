package nfs

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A SAVE THAT GOES BESIDE A TEAMMATE'S VERSION.
//
// An upload that finds another file at its name than the save was made from must
// not replace it. Both versions stay, and every Mac shows the same: the name has
// the server's file, and this Mac's version is beside it under a conflict name.
//
// So the save itself gets the conflict name, here and now, as if the user had
// renamed it: its row, its local copy, and the entry in the file list with its
// number. From then on it is an ordinary save of a new file. It is uploaded,
// checked and finished like any other one, also after a restart. A program that
// has the saved file open goes on reading its own bytes, under the new name.
//
//	the upload has not sent anything       it goes to the new name from the start
//	every byte is on the server, in the    the stage takes the new name; nothing is
//	  stage                                sent again
//
// The program can save again without having read the other version. That save goes
// beside it too (file_conflicts.go), and takes the place of the copy that this Mac
// made before, if nobody else changed that.

// besideNames is how many conflict names are tried when some are taken.
const besideNames = 9

// besideHook runs before the save of row gets the name copied. Test-only.
var besideHook func(row *metadata.SpoolRow, copied string)

// saveBeside moves the save of row, which conflicts with the file at dest, to a
// conflict name. stage is its complete upload, or nil. The caller holds no lease of
// the name, and the row is in other hands when this returns.
func (d *Drainer) saveBeside(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, dest, why string) {
	if gone, _ := d.uploadFollows(rt, row, stage); gone {
		return // the other file is in another folder, which has the old name of ours
	}
	if d.mergeAssertionConflict(rt, row, stage, dest, why) {
		return
	}
	moved := d.moveSaveBeside(rt, row, stage, dest, why)
	if moved == 0 {
		return
	}
	defer d.spool.SignalReady()
	// This worker goes on with it, so that the others see it soon. A copy that
	// meets a conflict of its own waits for its turn.
	if withoutConflictTag(row.NFSPath) != row.NFSPath || pin.IsOffline() {
		return
	}
	if next := d.claimRow(moved); next != nil {
		d.besideNext.Store(row.ID, next) // drainOneRoute takes it when this upload has given its slot back
	}
}

// moveSaveBeside returns the row that the save has under its new name, or 0.
func (d *Drainer) moveSaveBeside(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, dest, why string) int64 {
	defer stage.discard() // it is gone from its name when the rename worked
	again := func(what string) {
		if err := d.spool.Meta().ResetToReady(row.ID); err != nil {
			log.Printf("drainer: row %d waits %s; requeue failed: %v", row.ID, what, err)
		}
		d.scheduleDelayedWake(d.backoffDuration(1))
	}
	copied, base, wait, err := d.besideName(rt, row.NFSPath)
	if err != nil {
		d.failTransient(row, fmt.Errorf("name for a conflict copy: %w", err))
		return 0
	}
	if wait {
		again("for the upload of its conflict copy")
		return 0
	}
	op, ok := d.reserveBoth(row.NFSPath, copied)
	if !ok {
		again("for a name that is in use")
		return 0
	}
	var ended error
	defer func() {
		if op != nil {
			op.finish(ended)
		}
	}()
	if besideHook != nil {
		besideHook(row, copied)
	}
	if claimed, err := d.drainStillClaimed(row); err != nil {
		d.failTransient(row, fmt.Errorf("recheck drain claim: %w", err))
		return 0
	} else if !claimed {
		log.Printf("drainer: row %d (%s) canceled before its conflict copy — destination untouched", row.ID, row.NFSPath)
		return 0
	}
	there, err := d.lookNow(rt, dest)
	switch {
	case errors.Is(err, os.ErrNotExist):
		again("because its name is free now")
		return 0
	case err != nil:
		d.failTransient(row, fmt.Errorf("look at the other version: %w", err))
		return 0
	}
	conflict := metadata.FileConflict{Path: row.NFSPath, Copy: copied, RowID: row.ID, There: uint64(there.Ino), //nolint:unconvert // int types differ on Darwin
		Unseen: there.Mode&unix.S_IFMT == unix.S_IFREG && there.Size > 0}
	if stage != nil && base.Kind == metadata.SpoolBaseAbsent {
		// The rename of the stage can work without an answer. The upload then finds
		// its own file at the new name (stagedClaimAdoptable).
		if err := d.spool.Meta().ClaimDrainBaseStaged(row.ID, stage.ino); err != nil {
			stage = nil
			log.Printf("drainer: row %d claim stage before its conflict copy: %v", row.ID, err)
		} else {
			base = metadata.SpoolBase{Kind: metadata.SpoolBaseClaimed, Ino: stage.ino, Staged: true}
		}
	} else {
		stage = nil
	}
	entry, moved, err := d.spool.moveBeside(conflict, base, d.ProjectLeases().EpochFor(copied))
	if err != nil {
		d.failTransient(row, fmt.Errorf("move the save to its conflict copy: %w", err))
		return 0
	}
	// A power cut must not take the new name back: the save would go to a second copy.
	if owner := d.spool.Meta().Owner(); owner != nil {
		if err := testFlushLog(owner); err != nil {
			log.Printf("drainer: row %d: the conflict name is not on disk yet: %v", row.ID, err)
		}
	}
	jmlog.Warn("drain: another version has the name of this save; the save goes to a conflict copy beside it",
		"path", row.NFSPath, "conflict_copy", path.Base(copied), "reason", why)
	if stage != nil {
		if err := d.nsRename(rt, stage.path, d.sibling(dest, copied), wire.RenameFlagNoReplace); err != nil {
			// The next attempt finds the file at the new name, or sends it again.
			log.Printf("drainer: row %d: the uploaded file did not get its conflict name: %v", row.ID, err)
		}
	}
	if d.ns == nil {
		return moved
	}
	d.ns.latchLateRenameTheirsAll(row.NFSPath, d.ns.store.UploadSeq())
	if op != nil {
		op.mutated = true
		op.settle = func() error { return d.ns.showBeside(d, rt, row.NFSPath, copied, dest, entry) }
	}
	ended = d.ns.showBeside(d, rt, row.NFSPath, copied, dest, entry)
	if ended != nil {
		log.Printf("drainer: the names of a conflict copy are not settled yet: %v", ended)
	}
	return moved
}

// sibling is the name copied in the folder of dest, as the drainer names files.
func (d *Drainer) sibling(dest, copied string) string {
	return filepath.Join(filepath.Dir(dest), path.Base(copied))
}

// reserveBoth takes the namespace lease of two names. A nil operation with true: no
// lease is needed.
func (d *Drainer) reserveBoth(a, b string) (*namespaceOperation, bool) {
	if d.onDrainAdmission == nil {
		return nil, true
	}
	if d.ns == nil {
		op := d.onDrainAdmission(a)
		return op, op != nil
	}
	op := d.ns.namespace.beginDrain([]string{a, b})
	if op != nil {
		op.what = "conflict copy"
	}
	return op, op != nil
}

// besideName chooses the name for a save that cannot have name, and says what the
// save expects there. wait: the copy that it replaces is still being uploaded.
func (d *Drainer) besideName(rt drainRoute, name string) (copied string, base metadata.SpoolBase, wait bool, _ error) {
	absent := metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}
	if c := d.spool.conflicts.unseen(name, d.ns); c != nil {
		if d.spool.conflicts.sending(c) {
			return "", absent, true, nil
		}
		if c.Ino != 0 {
			now, err := d.lookNow(rt, d.sibling(name, c.Copy))
			switch {
			case err == nil && now.Mode&unix.S_IFMT == unix.S_IFREG && uint64(now.Ino) == c.Ino && now.Size == c.Len && now.Mtim.Nano() == c.MtimeNs: //nolint:unconvert // int types differ on Darwin
				return c.Copy, metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: c.Ino, MtimeNs: c.MtimeNs, CtimeNs: now.Ctim.Nano(), Len: c.Len}, false, nil
			case err != nil && !errors.Is(err, os.ErrNotExist):
				return "", absent, false, err
			}
			// Somebody works with the copy, or took it away: this is another one.
		}
	}
	host := drainConflictHost()
	for n := 1; n <= besideNames; n++ {
		copied = conflictName(name, host, n)
		free, err := d.nameIsFree(rt, copied)
		if err != nil {
			return "", absent, false, err
		}
		if free {
			return copied, absent, false, nil
		}
	}
	return "", absent, false, fmt.Errorf("no free conflict name for %q: %w", name, os.ErrExist)
}

func (d *Drainer) nameIsFree(rt drainRoute, name string) (bool, error) {
	if d.spool.HasPending(name) || d.spool.waitsForUpload(name) {
		return false, nil
	}
	if owner := d.spool.Meta().Owner(); owner != nil && owner.LookupByPath(name) != nil {
		return false, nil
	}
	_, err := d.nsLstatUnix(rt, name)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil // the rename or the create at the end proves it once more
	}
	return false, err
}

// conflictName is the n-th name for a version of name that whose has: the one form of
// these names, for a save and for a file that is on the server.
func conflictName(name, whose string, n int) string {
	return conflictCopyPath(withoutConflictTag(name), whose, drainConflictNow(), n)
}

// putBeside renames the server's file at, with the number src, which cannot have name,
// to a conflict name beside it. The caller owns at and name.
func (d *Drainer) putBeside(rt drainRoute, at, name string, src *unix.Stat_t) (copied string, _ error) {
	copied, base, wait, err := d.besideName(rt, name)
	if wait {
		return "", errSentBusy // the upload of the last copy ends first
	} else if err != nil {
		return "", err
	}
	op, ok := d.reserve(copied)
	if !ok {
		return "", errSentBusy
	}
	defer op.end()
	there, err := settleLook(d, rt, name)
	if err != nil {
		return "", errors.Join(err, errSentBusy) // the name is free now
	}
	d.noteOwn(at)
	if over, _ := fileOfBase(base); over.Inode == 0 {
		err = settleRename(d, rt, at, copied, wire.RenameFlagNoReplace)
	} else {
		err = d.ns.renameOver(uint64(src.Ino), over, func() error { return d.nsRename(rt, at, copied, 0) }) //nolint:unconvert // int types differ on Darwin
	}
	switch {
	case errors.Is(err, os.ErrExist), nameTaken(err), errors.Is(err, errExpectNotSaid):
		return "", errors.Join(errSentBusy, errNoFreeName) // the next try takes another name
	case err != nil:
		return "", err
	}
	d.ns.noteBeside(name, copied, &there, uint64(src.Ino), src.Mtim.Nano(), src.Size) //nolint:unconvert // int types differ on Darwin
	return copied, nil
}

// noteBeside records that this Mac's file is at copied, beside the server's file there.
func (h *JuiceMountHandler) noteBeside(name, copied string, there *unix.Stat_t, ino uint64, mtimeNs, length int64) {
	spool := h.spool.Load()
	if err := spool.Meta().NoteFileConflict(metadata.FileConflict{Path: name, Copy: copied, There: uint64(there.Ino), //nolint:unconvert // int types differ on Darwin
		Unseen: there.Mode&unix.S_IFMT == unix.S_IFREG && there.Size > 0, Ino: ino, MtimeNs: mtimeNs, Len: length}); err != nil {
		jmlog.Warn("spool: a conflict is not recorded", "path", name, "error", err.Error())
	}
	spool.conflicts.reload(spool.Meta())
}

var conflictTagRe = regexp.MustCompile(`^(.*) \(conflict .{1,200} \d{4}-\d{2}-\d{2} \d{6}(?: \d)?\)(\.[^.]*)?$`)

// withoutConflictTag is the name of the file that name is a conflict copy of, or
// name.
func withoutConflictTag(name string) string {
	return conflictTagRe.ReplaceAllString(name, "$1$2")
}

// moveBeside gives the save c.RowID its new name in the queue, on this Mac only. It
// returns the open save, nil when only the row exists, and the row.
func (s *SpoolStore) moveBeside(c metadata.FileConflict, base metadata.SpoolBase, epoch uint64) (*SpoolEntry, int64, error) {
	s.lockAllShards()
	defer s.unlockAllShards()
	if s.hasPendingBoundContinuationUnder(c.Path, c.Copy) {
		return nil, 0, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
	}
	m, err := s.meta.SaveBeside(c, base, epoch)
	if err != nil {
		return nil, 0, err
	}
	entry := s.followMigration(m)
	s.conflicts.reload(s.meta)
	return entry, m.NewID, nil
}

// showBeside makes the file list show both versions: name is the server's file, and
// copied is the save.
func (h *JuiceMountHandler) showBeside(d *Drainer, rt drainRoute, name, copied, dest string, entry *SpoolEntry) error {
	if entry != nil {
		if !syntheticInode(entry.Inode()) {
			// The number of the file that the save was to change belongs to the name.
			entry.inode.Store(h.nextSyntheticInode())
		}
		if row := h.store.LookupByPath(name); row != nil && row.Inode == entry.Inode() {
			if err := h.moveRow(name, copied); err != nil {
				return err
			}
		}
	}
	h.dropNameCaches(copied)
	if err := h.settleName(copied); err != nil {
		return err
	}
	return h.showServersFile(d, rt, name, dest)
}

// moveRow renames a file in the file list only. The feed can change one of the rows
// at the same time, so it tries again a few times.
func (h *JuiceMountHandler) moveRow(from, to string) error { return h.moveRowOver(from, to, true) }

// moveRowOver is moveRow. ends: the file that to shows is replaced, and handles of it
// lead nowhere any more.
func (h *JuiceMountHandler) moveRowOver(from, to string, ends bool) (err error) {
	for try := 0; try < 20; try++ {
		if try > 0 {
			time.Sleep(10 * time.Millisecond)
		}
		before := h.store.LookupByPath(to)
		var src, dst metadata.MirrorToken
		if src, dst, err = h.store.CaptureRename(from, to); err == nil && src.Incarnation != "" {
			_, err = h.store.RenameExpected(src, dst)
		}
		if err == nil {
			if ends {
				h.noteEnded(before) // the file that this one replaces
			}
			h.moveWriteSize(from, to, false)
		}
		if !errors.Is(err, metadata.ErrMirrorConflict) {
			return err
		}
	}
	return err
}

// showServersFile makes the row of name the file that the server has there now. The
// kernel can still know the one before, so its answer alone is not enough.
func (h *JuiceMountHandler) showServersFile(d *Drainer, rt drainRoute, name, dest string) error {
	return h.showServersFileIgnoring(d, rt, name, dest, 0)
}

func (h *JuiceMountHandler) showServersFileIgnoring(d *Drainer, rt drainRoute, name, dest string, ignoreSpoolID int64) error {
	if h.waitsHereExcept(name, ignoreSpoolID) {
		return h.settleName(name) // a newer save of this Mac
	}
	if err := h.journalHolds(name); err != nil {
		return err
	}
	asked := time.Now()
	st, err := d.lookNow(rt, dest)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return h.settleName(name)
	}
	h.clearWriteSize(name)
	e := metadata.MakeEntry(name, false, st.Size, time.Unix(0, st.Mtim.Nano()), uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	e.MtimeNsecKnown = true
	e.Mode = os.FileMode(st.Mode & 0o777)   //nolint:unconvert // int types differ on Darwin
	h.store.YieldInode(e, uint64(st.Nlink)) //nolint:unconvert // int types differ on Darwin
	if ignoreSpoolID != 0 {
		// waitsHereExcept already proved no other local save waits at name; do not
		// let the outgoing spool row stamp LocalOnly onto the adopted server row.
		e.LocalOnly = false
	}
	h.store.NotifyContentInvalidated(name, false)
	// The file can have the length and the date of the one that was shown here. Nothing
	// else then says that the bytes kept of it are old. The mount can keep them from a
	// run of the app before this one, so it is told also when nothing was opened here.
	h.onScanContentInvalidated(name, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	if h.contentRefresh != nil {
		h.contentRefresh.begin(name, uint64(st.Ino), path.Join(h.fusePath, name)) //nolint:unconvert // int types differ on Darwin
	}
	if err := h.settledRow(e); err != nil {
		return err
	}
	if (rt.active() || h.redisClient.Load() != nil) && !metadata.StreamPartialName(e.Name) {
		h.store.NoteFileHeard(e.Inode, asked)
	}
	h.store.NotifyPathInvalidated(name, false)
	if rc := h.redisClient.Load(); rc != nil && ignoreSpoolID == 0 {
		rc.RereadFolder(path.Dir(name)) // the kernel's word on the mode can be old
	}
	return nil
}

// conflictRenamed follows a rename at this Mac. A save that waited had the name to
// itself here; the other version, which nobody saw, keeps it on the server and is
// shown again. onVolume: the server's file moved.
func (h *JuiceMountHandler) conflictRenamed(from, to string, onVolume bool) {
	spool := h.spool.Load()
	if spool == nil || from == to || spool.conflicts.n.Load() == 0 {
		return
	}
	spool.conflicts.renamed(from, to, onVolume)
	if !onVolume && spool.conflicts.unseen(from, nil) != nil {
		h.showAgain(from)
	}
}

// unseenBeneath reports that a save waits at name over a version that nobody here
// has read.
func (h *JuiceMountHandler) unseenBeneath(name string, save localSave) bool {
	return save.waits && save.base.Kind == metadata.SpoolBaseAtomicConflict && h.spool.Load().conflicts.unseen(name, nil) != nil
}

// showAgain has the folder of name read, which brings the server's file there.
func (h *JuiceMountHandler) showAgain(name string) {
	if rc := h.redisClient.Load(); rc != nil {
		rc.RereadFolder(path.Dir(name))
	}
}

// noteConflictCopySent records how a finished upload left a conflict copy, so that
// the next save can take its place. A finished upload to the name itself ends the
// conflict there: the other version had gone.
func (d *Drainer) noteConflictCopySent(p *pendingDrain) {
	c := &d.spool.conflicts
	if c.n.Load() == 0 {
		return
	}
	c.over(p.row.NFSPath, false)
	if !c.brings(p.row.ID) {
		return
	}
	st, err := d.lookNow(d.nsRoute(), p.dest)
	if ino, ok := serverFileOf(p.backingIdentity); ok && err != nil && !errors.Is(err, os.ErrNotExist) {
		// The link went in this moment. The next save compares the copy with what we sent
		// before it takes its place (besideName), so a change by somebody else stays safe.
		c.sent(p.row.ID, ino, p.mtime.UnixNano(), p.row.Size)
		return
	}
	if err != nil || st.Size != p.row.Size || time.Unix(0, st.Mtim.Nano()).Sub(p.mtime).Abs() > time.Millisecond ||
		!strings.HasSuffix(p.backingIdentity, fmt.Sprintf(":%d", uint64(st.Ino))) { //nolint:unconvert // int types differ on Darwin
		return // somebody changed it already
	}
	c.sent(p.row.ID, uint64(st.Ino), st.Mtim.Nano(), st.Size) //nolint:unconvert // int types differ on Darwin
}

// serverFileOf takes the number of the server's file from a backing identity, "device:number".
func serverFileOf(identity string) (ino uint64, ok bool) {
	_, number, _ := strings.Cut(identity, ":")
	ino, err := strconv.ParseUint(number, 10, 64)
	return ino, err == nil && ino != 0
}

// isUnder reports that name is dir or below it.
func isUnder(name, dir string) bool { return name == dir || strings.HasPrefix(name, dir+"/") }
