package nfs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// One file with a problem never stops the volume (metadata/spool_set_aside.go).
// This file holds the spool side: files without a row, and the upload steps
// that the drainer finishes later.

// savedButUnproved is the reason shown for a save whose end was not recorded.
const savedButUnproved = "This save was not finished when the app stopped, so this Mac cannot prove that its copy is complete."

const (
	savedButDifferent = "The saved copy of this file on this Mac does not match its checksum, so it was not uploaded."
	savedWithoutRow   = "The power went before this Mac had noted this save, and it could not be taken up again, so it was not uploaded."
	savedButNameless  = "This save is complete on this Mac, but its name is no longer in the volume's file list, so it was not uploaded."
)

const savedReplacementDamaged = "This save replaces a file on the server, and its record on this Mac is damaged or not complete."

// osLitter are names the operating system writes into a folder a person opens.
// The spool never uses them and they hold no save.
var osLitter = map[string]bool{".DS_Store": true, ".localized": true, "Icon\r": true, "Thumbs.db": true, "desktop.ini": true}

// setAsideFile moves the local copy of an uploaded row to quarantine/ under a
// free name and lists it in GET /spool with its new place. The row proves that
// the file is an upload's leftover; a file without a row never moves, because
// the row may be in another database.
//
// The order makes a power cut safe: the record is on the disk before the move,
// and both folders are flushed after it. moved=false means that the file is
// still at its old place and is listed there: the caller must keep everything
// that belongs to it, and never remove it. An error is a database error.
func (s *SpoolStore) setAsideFile(file, nfsPath, reason string) (moved bool, err error) {
	dir := filepath.Join(s.root, "quarantine")
	_, statErr := os.Lstat(dir)
	mvErr := os.MkdirAll(dir, 0o755)
	if mvErr == nil && os.IsNotExist(statErr) {
		mvErr = syncSpoolDir(s.root)
	}
	if mvErr == nil && s.hasPart(file) {
		mvErr = errors.New("a part of it is in a hidden file on the server, whose record has this name")
	}
	dest := filepath.Join(dir, filepath.Base(file))
	for n := 1; mvErr == nil; n++ {
		if _, statErr := os.Lstat(dest); os.IsNotExist(statErr) {
			break
		} else if statErr != nil {
			mvErr = statErr
		}
		dest = filepath.Join(dir, fmt.Sprintf("%s.%d", filepath.Base(file), n))
	}
	if mvErr == nil {
		if err := s.recordAside(asideFile(file, dest, nfsPath, reason)); err != nil {
			return false, err
		}
		if mvErr = os.Rename(file, dest); mvErr == nil {
			// Not flushed means only that a power cut can put the file back at
			// its old place, where the next start finds it again.
			if err := errors.Join(syncSpoolDir(dir), syncSpoolDir(filepath.Dir(file))); err != nil {
				log.Printf("spool: flush the move of %s: %v", dest, err)
			}
			return true, nil
		}
	}
	log.Printf("spool: %s could not move to %s and stays in place: %v", file, dir, mvErr)
	return false, s.recordAside(asideFile(file, file, nfsPath, reason))
}

// asideFile describes file for the list; kept is where its bytes will be.
func asideFile(file, kept, nfsPath, reason string) metadata.SetAsideFile {
	var size int64
	if fi, err := os.Lstat(file); err == nil && fi.Mode().IsRegular() {
		size = fi.Size()
	}
	return metadata.SetAsideFile{Path: nfsPath, File: kept, Size: size, Reason: reason + " It is kept at " + kept}
}

func (s *SpoolStore) recordAside(files ...metadata.SetAsideFile) error {
	return s.meta.RecordSetAsideFiles(files)
}

// syncSpoolDir flushes a folder's list of names.
func syncSpoolDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// setAsideViews lists what has no spool row: the files recovery kept, as
// failed entries, and in-place writes the server has not confirmed, as stalled
// ones. Both use the existing fields, so the app shows them with their reason.
func (s *SpoolStore) setAsideViews(resp *SpoolStatusResponse, ageOf func(time.Time) int64) []SpoolEntryView {
	var views []SpoolEntryView
	files, err := s.meta.ListSetAsideFiles(SpoolStatusEntryCap)
	if err != nil {
		resp.Error = err.Error()
	}
	for _, f := range files {
		if _, err := os.Lstat(f.File); err != nil {
			continue // the user took it out of the folder
		}
		name := f.Path
		if name == "" {
			name = filepath.Base(f.File)
		}
		resp.FailedFiles++
		views = append(views, SpoolEntryView{Path: name, Size: f.Size, DrainState: string(metadata.DrainFailed),
			LastError: f.Reason, UpdatedAtUnix: f.At.Unix(), AgeSec: ageOf(f.At)})
	}
	owner := s.meta.Owner()
	if owner == nil {
		return views
	}
	names, err := owner.UnsettledOnlineWrites()
	if err != nil {
		resp.Error = err.Error()
	}
	for _, name := range names {
		if h := s.handler.Load(); h != nil && errors.Is(h.namespace.servingError(name), errFUSETimeout) {
			continue // this write is in progress
		}
		now := time.Now()
		resp.StalledFiles++
		views = append(views, SpoolEntryView{Path: name, DrainState: string(metadata.DrainReady), Stalled: true, UpdatedAtUnix: now.Unix(),
			LastError: "A change to this file on the server was interrupted. It is checked when the server answers."})
	}
	return views
}

// heldCompletionLooks is how often the server must answer "missing" or
// "different" before the local copy is set aside: a mount can answer "no such
// file" for a moment after a publish. Other failures do not count.
const heldCompletionLooks = 3

// heldCompletionLimit is the maximum retry count for a failing last-step
// effect or local-file cleanup before settling the completion hold cleanly.
func (d *Drainer) heldCompletionLimit() int {
	if d.maxAttempts > 0 {
		return d.maxAttempts
	}
	return 5
}

// heldCompletionTransient reports errors caused by temporary connectivity,
// mount identity, lock contention, or transient I/O/space conditions that
// should keep retrying without consuming the permanent-failure ceiling.
func heldCompletionTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, pin.ErrFUSEIdentityGate) ||
		errors.Is(err, pin.ErrOfflineNotAvailable) ||
		errors.Is(err, errFUSETimeout) ||
		errors.Is(err, errBackendBlip) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(err, syscall.EAGAIN) ||
		errors.Is(err, syscall.EBUSY) ||
		errors.Is(err, syscall.EINTR) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, syscall.EIO) ||
		errors.Is(err, syscall.ENOSPC) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked")
}

var errServerCopyNotSeen = errors.New("the server does not show the uploaded file")

// heldCompletion is an upload whose last step failed. The bytes were copied
// and checked; the retry never sends them again unless the row was not done.
type heldCompletion struct {
	cause     error
	tries     int
	permTries int // non-transient failures counted toward heldCompletionLimit
	looks     int // answers that did not show the uploaded file
	due       time.Time

	// main is the file that an uploaded "._" file belongs to, as it was when
	// the "._" file was last known to be on the server (sidecar_restore.go).
	main mainFile

	// unproved: the content of the server's copy is not known to be right. It
	// is compared with the local copy (heldCopyIsWhole).
	unproved  bool
	own       ownBytes // the result, for one state of the server's copy
	compares  int
	comparing bool
}

// heldLocked returns the entry of a row, a new one if there is none. The caller
// that found the failure sets when it is due (retryCompletionLater); the minute
// only covers a caller that does not.
func (d *Drainer) heldLocked(id int64) *heldCompletion {
	h := d.held[id]
	if h == nil {
		h = &heldCompletion{cause: errors.New("the last upload step did not finish"), due: time.Now().Add(time.Minute)}
		if d.held == nil {
			d.held = make(map[int64]*heldCompletion)
		}
		d.held[id] = h
	}
	return h
}

// noteHeld records something about a held row for the next look at it.
func (d *Drainer) noteHeld(id int64, note func(*heldCompletion)) {
	d.heldMu.Lock()
	defer d.heldMu.Unlock()
	note(d.heldLocked(id))
}

// retryCompletionLater puts row on the list finishHeldWork works through. Only
// failures of the same kind make the wait longer: a save that waits for this
// row must hear of its end within settleGrace. No cause means that nothing
// failed: another operation had the name, or the copy is being compared. A save
// that asks again and again must not push the row back.
func (d *Drainer) retryCompletionLater(id int64, cause error) {
	d.heldMu.Lock()
	h := d.heldLocked(id)
	attempts := 1
	switch {
	case cause == nil:
		cause = h.cause
	case errors.Is(cause, errServerCopyNotSeen):
		h.looks++
		attempts = h.looks
	default:
		h.tries++
		if !heldCompletionTransient(cause) {
			h.permTries++
		}
		attempts = h.tries
	}
	h.cause, h.due = cause, time.Now().Add(d.backoffDuration(attempts))
	delay := time.Until(h.due)
	d.heldMu.Unlock()
	d.scheduleDelayedWake(delay)
}

// finishHeldWork finishes what an earlier step or an earlier run left: the
// last step of an upload, and in-place writes whose result is not known. The
// dispatcher calls it only while the server answers. It reports whether
// in-place writes are left, so that the dispatcher comes back soon.
func (d *Drainer) finishHeldWork(rt drainRoute) (unsettled bool) {
	d.heldOnce.Do(func() { // rows an earlier process left; no worker runs yet
		ids, err := d.spool.Meta().HeldCompletions()
		if err != nil {
			log.Printf("drainer: list held completions: %v", err)
		}
		d.heldMu.Lock()
		defer d.heldMu.Unlock()
		if d.held == nil {
			d.held = make(map[int64]*heldCompletion)
		}
		for _, id := range ids {
			d.held[id] = &heldCompletion{cause: errors.New("the app stopped before the last upload step")}
		}
	})
	due := make(map[int64]heldCompletion)
	d.heldMu.Lock()
	for id, h := range d.held {
		if !h.comparing && !time.Now().Before(h.due) {
			due[id] = *h
		}
	}
	d.heldMu.Unlock()
	for id, h := range due {
		again, err := d.finishHeldCompletion(rt, id, h)
		if again || err != nil {
			if err != nil {
				log.Printf("drainer: the last upload step of row %d will be tried again: %v", id, err)
			}
			d.retryCompletionLater(id, err)
			continue
		}
		d.heldMu.Lock()
		delete(d.held, id)
		d.heldMu.Unlock()
	}
	return d.settleOnlineWrites(rt)
}

// finishHeldCompletion decides by the row's durable state. again asks for a
// later try; without an error nothing failed (retryCompletionLater).
func (d *Drainer) finishHeldCompletion(rt drainRoute, id int64, h heldCompletion) (again bool, err error) {
	meta := d.spool.Meta()
	row, err := meta.Get(id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && row.RetiredBy != 0) {
		return false, nil // canceled, or replaced by a newer save
	}
	if err != nil {
		return true, err
	}
	if row.DrainState == metadata.DrainDraining {
		// The done transaction did not commit: an ordinary failed attempt.
		if err := meta.ReleaseUncommittedCompletion(id); err != nil {
			return true, err
		}
		d.failTransient(row, h.cause)
		return false, nil
	}
	item, result, current, found, err := meta.HeldCompletion(row)
	if err != nil || !found || row.DrainState != metadata.DrainDone {
		return false, err
	}
	var op *namespaceOperation
	if d.onDrainAdmission != nil {
		if op = d.onDrainAdmission(row.NFSPath); op == nil {
			return true, nil
		}
		defer op.finish(nil)
	}
	dest := filepath.Join(d.fuseRoot, row.NFSPath)
	st, err := d.nsLstatUnix(rt, dest)
	missing := errors.Is(err, os.ErrNotExist)
	if err != nil && !missing {
		return true, err
	}
	if missing && !rt.active() {
		// Without the mount, every path below it reads as "no such file".
		if ok, why := pin.FUSEIdentityFresh(); !ok {
			return true, fmt.Errorf("%s: %w", why, pin.ErrFUSEIdentityGate)
		}
	}
	// Compare the inode only: a new mount has another device number.
	proven := err == nil && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Size == row.Size &&
		backingIdentityMatches(0, uint64(st.Ino), result.BackingIdentity)
	// The folder can have another name since the upload (folder_follow.go).
	at := row
	var there *namespaceOperation
	if !proven {
		name, now, err := d.uploadedElsewhere(rt, row, result)
		if err != nil {
			return true, err
		}
		if name != "" {
			if d.onDrainAdmission != nil {
				if there = d.onDrainAdmission(name); there == nil {
					return true, nil
				}
				defer there.finish(nil)
			}
			moved := *row
			moved.NFSPath = name
			at, st, dest, proven, missing = &moved, now, filepath.Join(d.fuseRoot, name), true, false
			current = false // the list has the file at its former name
		}
	}
	followed := at != row
	followedEarlier := false
	if proven && !followed && !h.unproved && row.LastError != metadata.HeldCopyUnproved {
		from, ferr := meta.FollowedFrom(row.ID)
		if ferr != nil {
			return true, ferr
		}
		followedEarlier = from != ""
	}
	different := false // read, and not this save's bytes
	if h.unproved && row.LastError != metadata.HeldCopyUnproved {
		if err := meta.MarkHeldCopyUnproved(id); err != nil { // the next start must know it too
			return true, err
		}
	}
	if proven && (followed || followedEarlier || h.unproved || row.LastError == metadata.HeldCopyUnproved) {
		var decided bool
		if proven, decided, err = d.heldCopyIsWhole(rt, at, h, dest, &st); err != nil || !decided {
			return true, err
		}
		different = !proven
	}
	main, isSidecar := mainFileOf(at.NFSPath)
	if isSidecar && proven {
		seen := d.lookAtMainFile(rt, main)
		d.noteHeld(id, func(h *heldCompletion) { h.main = seen })
	}
	parts := false
	if !proven {
		if h.looks < heldCompletionLooks && !different {
			return true, fmt.Errorf("%w: %q", errServerCopyNotSeen, row.NFSPath)
		}
		if _, parts, err = meta.Front(row.SpoolFile); err != nil {
			return true, err
		}
		if parts {
			// The hidden file got the name, so all of the save was on the server. What is left
			// here is its last part, which is no file that anybody can open.
			jmlog.Warn("drain: the file of a large save was changed or removed on the server right after its upload", "path", row.NFSPath)
		} else if _, err := os.Lstat(row.SpoolFile); err == nil {
			if isSidecar && missing {
				took, err := d.macOSTookSidecar(rt, main, h.main)
				if took && err == nil {
					err = d.sendSidecarAgain(row, item, result)
				}
				if took || err != nil {
					return err != nil, err
				}
			}
			moved, err := d.spool.setAsideFile(row.SpoolFile, row.NFSPath,
				"The server's copy of this file changed or was removed before this Mac could confirm its upload, so this Mac's copy was not deleted.")
			if err != nil {
				return true, err
			}
			if !moved {
				if h.permTries < d.heldCompletionLimit() {
					return true, fmt.Errorf("%q waits for a folder for its local copy", row.NFSPath)
				}
				// setAsideFile already recorded the local copy in set_aside_files at
				// its current path; stop retrying forever and settle the hold while
				// leaving the local bytes untouched in place.
				jmlog.Warn("drain: local copy could not move to quarantine; keeping it in place and listing it",
					"path", row.NFSPath, "spool_id", row.ID, "file", row.SpoolFile, "tries", h.tries, "perm_tries", h.permTries)
			}
		} else if !os.IsNotExist(err) {
			return true, err
		}
		current = false
	}
	needsSettle := !proven || followed
	if current && d.onDrainEffects != nil {
		if err := d.repeatDrainEffects(rt, item, result, dest, uint64(st.Ino)); err != nil {
			if !heldCompletionTransient(err) && h.permTries >= d.heldCompletionLimit() {
				jmlog.Warn("drain: last upload step could not apply attributes; settling completion",
					"path", row.NFSPath, "spool_id", row.ID, "tries", h.tries, "perm_tries", h.permTries, "error", err.Error())
				needsSettle = true
			} else {
				return true, err
			}
		}
	}
	save, waits := d.spool.index.Lookup(row.NFSPath)
	var removeErr error
	cleanupErr := d.spool.completeAcknowledged(item, result, func() error {
		if !proven && !parts {
			return nil // the local copy is in quarantine/ or kept in place; nothing here may be removed
		}
		if err := os.Remove(item.SpoolFile); err != nil && !os.IsNotExist(err) {
			removeErr = err
			return err
		}
		return nil
	})
	if cleanupErr != nil {
		if removeErr != nil && !heldCompletionTransient(removeErr) && h.permTries >= d.heldCompletionLimit() {
			if recErr := d.spool.recordAside(asideFile(item.SpoolFile, item.SpoolFile, row.NFSPath,
				"This file was uploaded, but this Mac could not remove its local copy.")); recErr != nil {
				return true, recErr
			}
			jmlog.Warn("drain: local copy of uploaded file could not be removed; listing it and settling completion",
				"path", row.NFSPath, "spool_id", row.ID, "file", item.SpoolFile, "tries", h.tries, "perm_tries", h.permTries, "error", removeErr.Error())
			needsSettle = true
			if err := d.spool.completeAcknowledged(item, result, func() error { return nil }); err != nil {
				return true, err
			}
		} else {
			return true, cleanupErr
		}
	}
	if d.ns != nil {
		// As applyLegacyDrainEffects, which did not run when it is this row's
		// first end: the mark was only for the time before the upload.
		d.ns.clearWriteSize(row.NFSPath)
		if current && proven {
			d.ns.used.is(row.NFSPath, usedFile{file: uint64(st.Ino), size: st.Size, mtimeNs: st.Mtim.Nano(), exact: true}) //nolint:unconvert // int types differ on Darwin
		}
	}
	if waits && save.ID() == id && current && d.ns != nil && op != nil {
		// The date an application set while the end of the upload was held.
		if err := d.ns.setDate(op, row.NFSPath, save.ModTime(), uint64(st.Ino)); err != nil {
			jmlog.Warn("the date of a held upload was not set", "path", row.NFSPath, "error", err.Error())
		}
	}
	if needsSettle && d.ns != nil {
		// This Mac listed the file it uploaded. Show what the server has.
		if err := d.ns.settleName(row.NFSPath); err != nil {
			jmlog.Info("the listing of a set-aside or moved file is not corrected yet", "path", row.NFSPath, "error", err.Error())
		}
	}
	if followed && d.ns != nil {
		if err := d.ns.settleName(at.NFSPath); err != nil {
			jmlog.Info("an uploaded file is not listed in its renamed folder yet", "path", at.NFSPath, "error", err.Error())
		}
		if proven {
			if waits && save.ID() == id && there != nil {
				if err := d.ns.setDate(there, at.NFSPath, save.ModTime(), uint64(st.Ino)); err != nil { //nolint:unconvert // int types differ on Darwin
					jmlog.Warn("the date of a held upload was not set", "path", at.NFSPath, "error", err.Error())
				}
			}
			jmlog.Info("drain: an uploaded file went along with its renamed folder; its upload is complete", "was", row.NFSPath, "now", at.NFSPath)
		}
	}
	d.metrics.DrainsSucceeded.Add(1)
	d.lastDrainSuccessNanos.Store(time.Now().UnixNano())
	if d.onDrainSucceeded != nil {
		succeededAt := row.NFSPath
		if proven {
			succeededAt = at.NFSPath
		}
		d.onDrainSucceeded(succeededAt)
	}
	return false, nil
}

var errHeldCopyUnread = errors.New("the server's copy could not be compared with this Mac's copy")

// heldCopyIsWhole reports whether the server's copy has the bytes of the local
// one. Reading it can take long, so that happens beside the dispatcher and
// without the name's lease: decided=false asks the caller to come back. A result
// counts only for the state of the file that it was made for. A file that never
// stays the same is another client's.
func (d *Drainer) heldCopyIsWhole(rt drainRoute, row *metadata.SpoolRow, h heldCompletion, dest string, st *unix.Stat_t) (whole, decided bool, err error) {
	if _, err := os.Lstat(row.SpoolFile); os.IsNotExist(err) {
		return true, true, nil // an earlier look proved it and removed the local copy
	} else if err != nil {
		return false, false, err
	}
	switch {
	case h.own.covers(st):
		return h.own.why == "", true, nil
	case h.compares >= ownBytesProofLimit:
		return false, true, nil
	}
	d.noteHeld(row.ID, func(h *heldCompletion) { h.comparing = true })
	examined := *st
	checkRow := *row
	if h.tries > checkRow.DrainAttempts {
		checkRow.DrainAttempts = h.tries
	}
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		var own ownBytes
		var err error
		release, admitted := d.acquireDrainFUSESlotFor(false)
		if admitted {
			own, err = d.proveOwnBytes(rt, &checkRow, metadata.SpoolBase{Kind: metadata.SpoolBaseClaimed}, dest, examined)
			release()
		}
		if err != nil {
			log.Printf("drainer: compare the server's copy of row %d: %v", row.ID, err)
		}
		d.noteHeld(row.ID, func(h *heldCompletion) {
			h.comparing = false
			if admitted && err == nil {
				h.own, h.due = own, time.Time{}
				h.compares++
			}
		})
		if admitted && err == nil {
			d.wakeNonBlocking()
		} else {
			d.retryCompletionLater(row.ID, errors.Join(errHeldCopyUnread, err))
		}
	}()
	return false, false, nil
}

// repeatDrainEffects applies the mode and drops stale read caches again. After
// a restart the device number differs and there are no caches: nothing to do.
func (d *Drainer) repeatDrainEffects(rt drainRoute, item metadata.DrainCommitItem, result metadata.DrainCommitResult, dest string, ino uint64) error {
	if rt.active() && d.ns != nil {
		f, err := d.newEngineEffectFile(rt, dest, ino, nil)
		if err != nil {
			return err
		}
		defer f.Close()
		return d.ns.applyEngineDrainEffects(item, result, f, nil)
	}
	f, err := os.OpenFile(dest, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil {
		return err
	} else if id, err := fileIdentity(fi); err != nil || id != result.BackingIdentity {
		return nil
	}
	return d.onDrainEffects(item, result, f, nil)
}

// settleOnlineWrites ends the journal rows of in-place writes that failed or
// whose process died (metadata.SettleOnlineMutations). It reports whether any
// is left.
func (d *Drainer) settleOnlineWrites(rt drainRoute) (left bool) {
	owner := d.spool.Meta().Owner()
	if owner == nil || d.onDrainAdmission == nil {
		return false
	}
	names, err := owner.UnsettledOnlineWrites()
	if err != nil {
		log.Printf("drainer: list unsettled writes: %v", err)
		return true
	}
	for _, name := range names {
		var op *namespaceOperation
		if d.ns != nil {
			op = d.ns.namespace.reclaim(name)
		}
		reclaimed := op != nil
		if op == nil {
			op = d.onDrainAdmission(name)
		}
		if op == nil {
			left = true // a write is in progress; the row may be its own
			continue
		}
		if d.ns != nil {
			d.ns.invalidateWriteFDs(name, false) // it can have the error of that write
		}
		fi, err := d.nsStat(rt, filepath.Join(d.fuseRoot, name), true)
		settled := false
		if err == nil || errors.Is(err, os.ErrNotExist) {
			settled, err = owner.SettleOnlineMutations(name, fi)
		}
		if err == nil && d.ns != nil {
			d.ns.invalidateReadCaches(name)
		}
		op.poison = err != nil && reclaimed
		op.finish(nil)
		if err != nil {
			log.Printf("drainer: write to %s stays unsettled: %v", name, err)
			left = true
			continue
		}
		if settled { // otherwise the write ended by itself meanwhile
			jmlog.Info("an interrupted write is settled; the server's copy is used", "path", name)
		}
	}
	return left
}
