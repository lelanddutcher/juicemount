package nfs

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync/atomic"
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

// spoolReadStall is how long start-up waits for the next block of one file.
// There is no limit for the whole recovery: time grows with the waiting bytes,
// and a slow disk must not refuse the volume.
var spoolReadStall = time.Minute

var errSpoolReadStalled = errors.New("the disk stopped answering while this file was read")

// hashSpoolFileWatched is hashSpoolFile that gives up on a file whose read
// makes no progress. The blocked read ends whenever the disk answers.
func hashSpoolFileWatched(path string) ([]byte, int64, error) {
	type result struct {
		sum []byte
		n   int64
		err error
	}
	var read atomic.Int64
	done := make(chan result, 1)
	go func() {
		f, err := os.Open(path)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer f.Close()
		h := sha256.New()
		n, err := io.CopyBuffer(h, progressReader{f, &read}, make([]byte, 1<<20))
		done <- result{h.Sum(nil), n, err}
	}()
	last := int64(-1)
	for {
		select {
		case r := <-done:
			if r.err != nil {
				return nil, r.n, fmt.Errorf("read the local copy: %w", r.err)
			}
			return r.sum, r.n, nil
		case <-time.After(spoolReadStall):
			now := read.Load()
			if now == last {
				return nil, now, errSpoolReadStalled
			}
			last = now
		}
	}
}

type progressReader struct {
	r    io.Reader
	read *atomic.Int64
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.read.Add(int64(n))
	return n, err
}

// heldCompletionLooks is how often the server must answer "missing" or
// "different" before the local copy is set aside: a mount can answer "no such
// file" for a moment after a publish. Other failures do not count.
const heldCompletionLooks = 3

var errServerCopyNotSeen = errors.New("the server does not show the uploaded file")

// heldCompletion is an upload whose last step failed. The bytes were copied
// and checked; the retry never sends them again unless the row was not done.
type heldCompletion struct {
	cause error
	tries int
	looks int // answers that did not show the uploaded file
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
	if errors.Is(cause, errServerCopyNotSeen) {
		h.looks++
	}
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
	proven := err == nil && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Size == row.Size &&
		backingIdentityMatches(0, uint64(st.Ino), result.BackingIdentity)
	if !proven {
		if h.looks < heldCompletionLooks {
			return true, fmt.Errorf("%w: %q", errServerCopyNotSeen, row.NFSPath)
		}
		if _, err := os.Lstat(row.SpoolFile); err == nil {
			moved, err := d.spool.setAsideFile(row.SpoolFile, row.NFSPath,
				"The server's copy of this file changed or was removed before this Mac could confirm its upload, so this Mac's copy was not deleted.")
			if err != nil {
				return true, err
			}
			if !moved {
				return true, fmt.Errorf("%q waits for a folder for its local copy", row.NFSPath)
			}
		} else if !os.IsNotExist(err) {
			return true, err
		}
		current = false
	}
	if current && d.onDrainEffects != nil {
		if err := d.repeatDrainEffects(rt, item, result, dest, uint64(st.Ino)); err != nil {
			return true, err
		}
	}
	if err := d.spool.completeAcknowledged(item, result, func() error {
		if !proven {
			return nil // the local copy is in quarantine/; nothing here may be removed
		}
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
		reclaimed := op != nil
		if op == nil {
			op = d.onDrainAdmission(name)
		}
		if op == nil {
			left = true // a write is in progress; the row may be its own
			continue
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
