package nfs

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// The end of a save that has a front (front.go): the rest goes up, the front gets the
// length and the date of the save, and then its name. A front is always a new file at the
// name: nothing here writes into a file that anybody can see.

func missing(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT)
}

// openFrontTarget is openDrainTarget for the save e of row.
func (d *Drainer) openFrontTarget(rt drainRoute, row *metadata.SpoolRow, e *SpoolEntry, dest string, lease leaseDecision, mtime time.Time) (*drainTarget, bool) {
	f := e.frontNow()
	base, accepted := d.rowDrainBase(row)
	tainted := lease.taints(accepted)
	op, ok := d.beginInstallLease(row)
	if !ok {
		return nil, false
	}
	var ended error
	end := func() {
		if op != nil {
			op.finish(ended)
			op = nil
		}
	}
	defer end()
	if drainPreOpenHook != nil {
		drainPreOpenHook(row)
	}
	if claimed, err := d.drainStillClaimed(row); err != nil {
		d.failTransient(row, fmt.Errorf("recheck drain claim: %w", err))
		return nil, false
	} else if !claimed {
		return nil, false
	}
	if d.spool.waitsForServer(row.NFSPath) {
		if err := d.spool.Meta().DeferReady(row.ID, time.Now()); err != nil {
			jmlog.Warn("drain: put back an upload whose name waits for the server", "path", row.NFSPath, "error", err.Error())
		}
		return nil, false
	}
	st, err := d.lookNow(rt, dest)
	there := err == nil
	if err != nil && !missing(err) {
		d.failTransient(row, fmt.Errorf("look at the name of the save: %w", err))
		return nil, false
	}
	ino := uint64(st.Ino) //nolint:unconvert // int types differ on Darwin
	if there && ino == f.ino.Load() {
		// An earlier attempt gave it the name, and its answer was lost.
		if !mtime.IsZero() && st.Mtim.Nano() != mtime.UnixNano() {
			if err := d.nsChtimes(rt, dest, ino, mtime); err != nil {
				d.failTransient(row, fmt.Errorf("chtimes adopted file: %w", err))
				return nil, false
			}
		}
		if err := d.spool.placeFront(e, true); err != nil {
			d.failTransient(row, err)
			return nil, false
		}
		jmlog.Info("drain: the save has its name already; completing without writing", "path", row.NFSPath)
		return &drainTarget{adoptIno: ino, adoptDev: uint64(st.Dev)}, true //nolint:unconvert // int32 on Darwin
	}
	if there && d.writers.another(row.ID, ino) {
		end()
		d.waitForOtherWriter(row)
		return nil, false
	}
	own, err := d.frontBeside(rt, e, f, dest)
	if errors.Is(err, errFrontGone) {
		if e.isPlaced() {
			d.placedAndReplaced(row, e)
			return nil, false
		}
		end()
		d.frontLost(rt, row, e, f)
		return nil, false
	}
	if err == nil && e.isPlaced() {
		err = d.spool.placeFront(e, false) // the rename of the earlier attempt did not work
	}
	if err != nil {
		d.failTransient(row, fmt.Errorf("find the hidden file of the save: %w", err))
		return nil, false
	}

	var replace *replaceExpect
	conflict, compare := "", false
	if there {
		now := &replaceExpect{ino: ino, mtimeNs: st.Mtim.Nano(), size: st.Size, ctimeNs: st.Ctim.Nano()}
		switch {
		case st.Mode&unix.S_IFMT != unix.S_IFREG:
			d.failTransient(row, fmt.Errorf("destination %q is not a regular file", row.NFSPath))
			return nil, false
		case tainted && base.Kind != metadata.SpoolBaseAbsent:
			conflict = "another Mac held the project after this save was accepted"
		case mayTakeName(base, &st, tainted) || d.olderRowInstalledDestRoute(rt, row, dest, tainted):
			// Only the lists of blocks can tell now. replace is the file exactly as it is
			// at this moment, so a change after the comparison is noticed too.
			replace, compare = now, d.blocksDecide(base, &st)
			if !ordinaryFile(&st) {
				conflict = "the file on the server has other names or another owner, and a save of this size cannot be written into it"
			}
		case base.Kind == metadata.SpoolBaseAbsent:
			conflict = "the name was created elsewhere"
		default:
			conflict = "the file this save replaces changed since the save"
		}
	}
	end()
	if compare && conflict == "" { // not under the lease: a large file has many lists
		if shown, err := d.isShownVersion(row, base, &st); err != nil {
			d.failTransient(row, fmt.Errorf("compare the file on the server with the one that the save replaces: %w", err))
			return nil, false
		} else if !shown {
			conflict = "the file this save replaces changed since the save"
		}
	}
	if conflict != "" {
		d.saveBeside(rt, row, nil, dest, conflict)
		return nil, false
	}
	w, attr, err := d.nsOpenWriteNoFollow(rt, own, wire.OpenFlagWrite)
	if err == nil && attr.Ino != f.ino.Load() {
		_ = w.Close()
		err = errFrontGone
	}
	if err != nil {
		d.failTransient(row, fmt.Errorf("open the hidden file of the save: %w", err))
		return nil, false
	}
	stage := &drainStage{path: own, dev: attr.Dev, ino: attr.Ino, f: w, d: d, rt: rt, replace: replace, parts: e}
	if replace != nil && (base.Keep || base.Kind != metadata.SpoolBaseReplace) {
		if err := d.keepWhatItHad(rt, dest, stage, &st); err != nil {
			_ = w.Close()
			if refusedForGood(err) {
				d.saveBeside(rt, row, nil, dest, "a new file cannot keep what the old one has: "+err.Error())
			} else {
				d.failTransient(row, err)
			}
			return nil, false
		}
	}
	return &drainTarget{f: w, path: own, stage: stage}, true
}

// mayTakeName reports that the file st is the one that the save replaces, as it was.
func mayTakeName(base metadata.SpoolBase, st *unix.Stat_t, tainted bool) bool {
	switch base.Kind {
	case metadata.SpoolBaseReplace:
		return expectOf(base).matches(st)
	case metadata.SpoolBaseClaimed:
		return !tainted && claimedOriginal(base, st)
	case metadata.SpoolBasePresent, metadata.SpoolBaseMoved, metadata.SpoolBaseWeak:
		allowed, _ := drainBaseAllowsInPlace(base, st, tainted)
		return allowed
	}
	return false
}

// frontBeside finds the front, and brings it into the folder of dest if the save has
// moved: a rename inside one folder is one step, and that is the only one that counts.
func (d *Drainer) frontBeside(rt drainRoute, e *SpoolEntry, f *front, dest string) (string, error) {
	own, err := d.whereFront(rt, e, f)
	if err != nil || filepath.Dir(own) == filepath.Dir(dest) {
		return own, err
	}
	near := siblingOf(dest, own)
	if err := d.nsRename(rt, own, near, wire.RenameFlagNoReplace); err != nil {
		return "", err
	}
	return near, d.spool.meta.FrontMoved(e.spoolFile, relativeName(d, rt, near))
}

// placeFront records that the front gets the name of the save now, or that it did not get
// it. While it can have the name, no WRITE goes into the save (goesOnLocked).
func (s *SpoolStore) placeFront(e *SpoolEntry, placed bool) error {
	if err := s.meta.FrontPlaced(e.spoolFile, placed); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.front != nil {
		e.front.placed = placed
	}
	return nil
}

func (e *SpoolEntry) isPlaced() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.front != nil && e.front.placed
}

// notPlaced: the front did not get the name. When the server does not say so, the next
// attempt finds out.
func (d *Drainer) notPlaced(rt drainRoute, e *SpoolEntry, stage *drainStage) {
	st, err := d.nsLstatUnix(rt, stage.path)
	if err != nil || uint64(st.Ino) != stage.ino { //nolint:unconvert // int types differ on Darwin
		return
	}
	if err := d.spool.placeFront(e, false); err != nil {
		log.Printf("drainer: %s: %v", e.NFSPath(), err)
	}
}

// placedAndReplaced: the front had the name of the save, and somebody has replaced or
// removed that file since. The save is over, as if the app had seen its end in time.
func (d *Drainer) placedAndReplaced(row *metadata.SpoolRow, e *SpoolEntry) {
	jmlog.Info("drain: the save had its name on the server, and another version has it now", "path", row.NFSPath)
	if _, err := d.spool.cancelForDelete(row.NFSPath); err != nil {
		d.failTransient(row, fmt.Errorf("end a save that is on the server: %w", err))
		return
	}
	if d.ns != nil {
		d.ns.clearWriteSize(row.NFSPath)
		if err := d.ns.settleName(row.NFSPath); err != nil {
			log.Printf("drainer: %s: the name is not settled yet: %v", row.NFSPath, err)
		}
	}
}

// frontLost: the server has no front any more, or none was made yet.
func (d *Drainer) frontLost(rt drainRoute, row *metadata.SpoolRow, e *SpoolEntry, f *front) {
	f.step.Lock() // the mover can be making it
	defer f.step.Unlock()
	switch err := d.frontIsGone(rt, e, f); {
	case errors.Is(err, errFrontGone):
		d.holdParts(row)
	case errors.Is(err, errSaveChanged):
		// It has all its bytes here: an ordinary upload. Only while the row is still claimed.
		_ = d.spool.Meta().DeferReady(row.ID, time.Now())
		d.scheduleDelayedWake(d.backoffDuration(1))
	default:
		d.failTransient(row, err)
	}
}

// holdParts sets a closed save aside whose other part is gone.
func (d *Drainer) holdParts(row *metadata.SpoolRow) {
	s := d.spool
	if err := s.meta.SetAside(row.ID, savedFrontGone); err != nil {
		d.failTransient(row, fmt.Errorf("set a save aside: %w", err))
		return
	}
	s.afterClaimedFailure(row.ID, row.NFSPath, row.SpoolFile, row.Size)
	s.blockHeld(row.NFSPath, row.ID)
	s.namesToShow.add(row.NFSPath, row.ID)
	s.signalReady()
}

// finishFront sends the rest of the save of row, and gives the front its name.
func (d *Drainer) finishFront(rt drainRoute, row *metadata.SpoolRow, tgt *drainTarget, dest string, mtime time.Time, tainted bool, ph *drainPhases) {
	e, f, stage := tgt.stage.parts, tgt.stage.parts.frontNow(), tgt.stage
	defer stage.f.Close()
	stopped := func() bool { uploadStep("send", row); return d.spool.isTakenBack(row.ID) }
	for {
		n, err := d.movePiece(rt, e, d.spool.pieceSize(d.durableSyncInterval()), stopped)
		claimed, claimErr := d.drainStillClaimed(row)
		switch {
		case claimErr != nil:
			d.failTransient(row, fmt.Errorf("recheck drain claim: %w", claimErr))
			return
		case !claimed || stopped():
			jmlog.Info("drain: stopped the upload of a save that a newer one replaced, or that goes on", "path", row.NFSPath)
			return
		case errors.Is(err, errSaveChanged): // the app stops, or the save has no front any more
			_ = d.spool.Meta().DeferReady(row.ID, time.Now())
			d.scheduleDelayedWake(d.backoffDuration(1))
			return
		case errors.Is(err, errFrontGone):
			d.holdParts(row)
			return
		case err != nil:
			d.failTransient(row, fmt.Errorf("copy to the server: %w", err))
			return
		}
		if n == 0 {
			e.mu.RLock()
			left := extentBytes(e.toMoveLocked())
			e.mu.RUnlock()
			if left == 0 {
				break
			}
			time.Sleep(capacityWaitPoll)
		}
	}
	uploadStep("sent", row)
	ph.mark_(&ph.copy)
	if err := d.cutFront(rt, e, f, row.Size); errors.Is(err, errSaveChanged) {
		jmlog.Info("drain: stopped the upload of a save that goes on", "path", row.NFSPath)
		return
	} else if err != nil {
		d.failTransient(row, fmt.Errorf("give the hidden file the length of the save: %w", err))
		return
	}
	at := time.Now()
	if !mtime.IsZero() {
		osf, _ := stage.f.(*os.File) // nil: the engine goes by the number
		got, err := d.dateUploaded(rt, osf, stage.path, stage.ino, mtime)
		if err != nil {
			d.failTransient(row, fmt.Errorf("give the hidden file the date of the save: %w", err))
			return
		}
		at, stage.mtime = got, got
	}
	uploadStep("dated", row)
	ph.mark_(&ph.chtimes)
	if !d.installNewName(rt, row, stage, dest, tainted) {
		return
	}
	uploadStep("named", row)
	jmlog.Info("drain: the hidden file of a large save has its name", "path", row.NFSPath, "bytes", row.Size, "upload_ms", time.Since(ph.t0).Milliseconds())
	d.finishPublished(rt, row, dest, stage.ino, stage.dev, at, nil, ph)
}

// cutFront gives the front exactly the length of the save: it can be longer, from bytes
// that the program cut off again.
func (d *Drainer) cutFront(rt drainRoute, e *SpoolEntry, f *front, size int64) error {
	f.step.Lock()
	defer f.step.Unlock()
	// A save that goes on (take_back.go) can have bytes behind size, and as soon as they are
	// moved they are only in the front. No piece goes up while step is held, so this look
	// holds until the cut.
	e.mu.RLock()
	ended := e.closed && e.front == f && e.writtenEnd == size
	e.mu.RUnlock()
	if !ended {
		return errSaveChanged
	}
	if err := d.openFront(rt, e, f); err != nil {
		return err
	}
	defer func() {
		_ = f.w.Close()
		f.w = nil
	}()
	fi, err := f.w.Stat()
	if err != nil {
		return err
	}
	if fi.Size() == size {
		return nil
	}
	if err := f.w.Truncate(size); err != nil {
		return err
	}
	return syncFront(f.w)
}

// ---- fronts without a save ---------------------------------------------------

// startFrontSweep removes the hidden files whose save is gone from this Mac. Nobody else
// does: another Mac cannot know whether the save goes on.
func (d *Drainer) startFrontSweep() {
	rt := d.nsRoute()
	if ok, _ := rt.canDrain(); !d.spool.fronts.dirty.Load() || !ok || pin.IsOffline() {
		return
	}
	d.runBeside(&d.spool.fronts.sweep, func() bool {
		d.spool.fronts.dirty.Store(false)
		if err := d.sweepFronts(rt); err != nil {
			d.spool.fronts.dirty.Store(true)
			log.Printf("drainer: hidden files of saves that are gone stay on the server for now: %v", err)
			return false
		}
		return true
	})
}

func (d *Drainer) sweepFronts(rt drainRoute) error {
	fronts, err := d.spool.meta.FrontsWithoutSave()
	if err != nil {
		return err
	}
	var failed []error
	for _, r := range fronts {
		if _, busy := d.spool.fronts.busy.Load(r.SpoolFile); busy {
			failed = append(failed, errors.New("one is written at this moment"))
			continue
		}
		if _, err := os.Lstat(r.SpoolFile); err == nil {
			continue // a local copy without a row: it is listed, and can still need its front
		}
		if ok, reason := rt.canDrain(); !ok || pin.IsOffline() {
			return fmt.Errorf("no link: %s", reason)
		}
		if removed, err := d.removeFront(rt, r); err != nil {
			failed = append(failed, err)
			continue
		} else if removed {
			jmlog.Info("spool: the hidden file of a save that is gone was removed from the server", "file", r.Stage)
		}
		if err := d.spool.meta.ForgetFront(r.SpoolFile); err != nil {
			failed = append(failed, err)
		}
	}
	return errors.Join(failed...)
}

// removeFront removes the hidden file of r at its own name. Without a number that is the
// file at the name: nobody else makes one there.
func (d *Drainer) removeFront(rt drainRoute, r metadata.SpoolFront) (removed bool, err error) {
	name := d.destOf(r.Stage)
	st, err := d.nsLstatUnix(rt, name)
	if missing(err) || errors.Is(err, syscall.ENOTDIR) || err == nil && r.Ino != 0 && uint64(st.Ino) != r.Ino { //nolint:unconvert // int types differ on Darwin
		return false, nil
	}
	if err == nil && !d.folderReady(rt, name) {
		return false, errFolderNotReady
	}
	if err == nil {
		done := d.ownChanges.begin(r.Stage)
		err = d.nsUnlink(rt, name)
		done(err)
	}
	if missing(err) {
		return false, nil
	}
	return err == nil, err
}

// noRoomReasonLocked tells the user why bytes of the save are missing, and what is safe.
// The program heard "no space left on device". The caller holds e.mu.
func (e *SpoolEntry) noRoomReasonLocked() string {
	if e.staysHere != "" {
		return savedNoRoom + " A file of this size goes to the server in parts, and this one cannot: " + e.staysHere + "."
	}
	if !e.serverAway.Load() {
		return savedNoRoom
	}
	moved := extentBytes(e.movedLocked())
	safe := fmt.Sprintf("%s of it are safe on this Mac", sizeText(e.writtenEnd-moved))
	if moved > 0 {
		safe = fmt.Sprintf("%s of it are safe: %s on the server, in a hidden file, and %s on this Mac", sizeText(e.writtenEnd), sizeText(moved), sizeText(e.writtenEnd-moved))
	}
	return fmt.Sprintf("The program heard \"no space left\", but the reason is the server: for some minutes nothing could be sent to it, and this Mac's room for waiting files was full. "+
		"The rest of this file never came. %s. No other Mac sees a half file. When the server is back, save or copy the file again. Then you can delete this one.",
		safe)
}

// sizeText is a size for people.
func sizeText(n int64) string {
	switch {
	case n >= 1e9:
		return fmt.Sprintf("%.1f GB", float64(n)/1e9)
	case n >= 1e6:
		return fmt.Sprintf("%.0f MB", float64(n)/1e6)
	}
	return fmt.Sprintf("%d KB", (n+999)/1000)
}
