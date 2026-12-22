package nfs

import (
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// One file with a problem never stops the volume (metadata/spool_set_aside.go).
// This file holds the spool side: files without a row, and the upload steps
// that the drainer finishes later.

// savedButUnproved is the reason shown for a save whose end was not recorded.
const savedButUnproved = "This save was not finished when the app stopped, so this Mac cannot prove that its copy is complete."

// osLitter are names the operating system writes into a folder a person opens.
// The spool never uses them and they hold no save.
var osLitter = map[string]bool{".DS_Store": true, ".localized": true, "Icon\r": true, "Thumbs.db": true, "desktop.ini": true}

// setAsideFile keeps a file that no row owns: it moves to quarantine/ under a
// free name and is listed in GET /spool with its new place. A file that cannot
// move stays where it is and is listed there. Nothing is deleted or replaced.
func (s *SpoolStore) setAsideFile(file, nfsPath, reason string) error {
	dir := filepath.Join(s.root, "quarantine")
	err := os.MkdirAll(dir, 0o755)
	dest := filepath.Join(dir, filepath.Base(file))
	for n := 1; err == nil; n++ {
		if _, statErr := os.Lstat(dest); os.IsNotExist(statErr) {
			break
		} else if statErr != nil {
			err = statErr
		}
		dest = filepath.Join(dir, fmt.Sprintf("%s.%d", filepath.Base(file), n))
	}
	if err == nil {
		// Record first: a crash after the move must not hide the file.
		if recordErr := s.recordAside(file, dest, nfsPath, reason); recordErr != nil {
			return recordErr
		}
		if err = os.Rename(file, dest); err == nil {
			return nil
		}
	}
	log.Printf("spool: %s could not move to %s and stays in place: %v", file, dir, err)
	return s.recordAside(file, file, nfsPath, reason)
}

func (s *SpoolStore) recordAside(file, kept, nfsPath, reason string) error {
	var size int64
	if fi, err := os.Lstat(file); err == nil && fi.Mode().IsRegular() {
		size = fi.Size()
	}
	return s.meta.RecordSetAsideFile(metadata.SetAsideFile{Path: nfsPath, File: kept, Size: size,
		Reason: reason + " It is kept at " + kept})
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
		if h := s.conflictHandler; h != nil && errors.Is(h.namespace.servingError(name), errFUSETimeout) {
			continue // this write is in progress
		}
		now := time.Now()
		resp.StalledFiles++
		views = append(views, SpoolEntryView{Path: name, DrainState: string(metadata.DrainReady), Stalled: true, UpdatedAtUnix: now.Unix(),
			LastError: "A change to this file on the server was interrupted. It is checked when the server answers."})
	}
	return views
}

// RecoveryTimeout bounds RecoverOnBoot by the bytes it must read: five
// minutes, plus the time to hash every spooled file at 50 MB/s. A fixed bound
// refused the volume for one very large export.
func (s *SpoolStore) RecoveryTimeout() time.Duration {
	var total int64
	entries, _ := os.ReadDir(filepath.Join(s.root, SpoolFilesSubdir))
	for _, e := range entries {
		if fi, err := e.Info(); err == nil && fi.Mode().IsRegular() {
			total += fi.Size()
		}
	}
	return 5*time.Minute + time.Duration(total/50_000_000)*time.Second
}

// heldCompletionLooks is how often the server copy is looked up before the
// local copy is set aside: a mount can answer "no such file" for a moment
// after a publish.
const heldCompletionLooks = 3

// heldCompletion is an upload whose last step failed. The bytes were copied
// and checked; the retry never sends them again unless the row was not done.
type heldCompletion struct {
	cause error
	tries int
	due   time.Time
}

// retryCompletionLater puts row on the list finishHeldWork works through.
func (d *Drainer) retryCompletionLater(id int64, cause error) {
	d.heldMu.Lock()
	h := d.held[id]
	if h == nil {
		h = &heldCompletion{}
		if d.held == nil {
			d.held = make(map[int64]*heldCompletion)
		}
		d.held[id] = h
	}
	h.tries++
	h.cause, h.due = cause, time.Now().Add(d.backoffDuration(h.tries))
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
		if !time.Now().Before(h.due) {
			due[id] = *h
		}
	}
	d.heldMu.Unlock()
	for id, h := range due {
		again, err := d.finishHeldCompletion(rt, id, h)
		if again || err != nil {
			if err == nil {
				err = h.cause
			}
			log.Printf("drainer: the last upload step of row %d will be tried again: %v", id, err)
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
// later try.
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
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return true, err
	}
	// Compare the inode only: a new mount has another device number.
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != row.Size ||
		!backingIdentityMatches(0, uint64(st.Ino), result.BackingIdentity) {
		if h.tries < heldCompletionLooks {
			return true, fmt.Errorf("the server does not show the uploaded file %q", row.NFSPath)
		}
		if _, err := os.Lstat(row.SpoolFile); err == nil {
			if err := d.spool.setAsideFile(row.SpoolFile, row.NFSPath,
				"The server's copy of this file changed or was removed before this Mac could confirm its upload, so this Mac's copy was not deleted."); err != nil {
				return true, err
			}
		}
		current = false
	}
	if current && d.onDrainEffects != nil {
		if err := d.repeatDrainEffects(rt, item, result, dest, uint64(st.Ino)); err != nil {
			return true, err
		}
	}
	if err := d.spool.completeAcknowledged(item, result, func() error {
		if err := os.Remove(item.SpoolFile); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}); err != nil {
		return true, err
	}
	d.metrics.DrainsSucceeded.Add(1)
	d.lastDrainSuccessNanos.Store(time.Now().UnixNano())
	if d.onDrainSucceeded != nil {
		d.onDrainSucceeded(row.NFSPath)
	}
	return false, nil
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
		if op == nil {
			op = d.onDrainAdmission(name)
		}
		if op == nil {
			left = true // a write is in progress; the row may be its own
			continue
		}
		fi, err := d.nsStat(rt, filepath.Join(d.fuseRoot, name), true)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			_, err = owner.SettleOnlineMutations(name, fi)
		}
		if err == nil && d.ns != nil {
			d.ns.invalidateReadCaches(name)
		}
		op.poison = err != nil && op.settles
		op.finish(nil)
		if err != nil {
			log.Printf("drainer: write to %s stays unsettled: %v", name, err)
			left = true
			continue
		}
		jmlog.Info("an interrupted write is settled; the server's copy is used", "path", name)
	}
	return left
}
