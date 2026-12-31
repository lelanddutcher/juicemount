package nfs

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Reading the waiting saves at start.
//
// Before the volume appears, start-up reads each waiting save and compares its
// checksum: only then may this Mac serve or upload it. A dead disk or very many
// bytes must not keep the volume away, so this has a time limit. A save that was
// not read in time waits: its name is blocked, nothing uploads or deletes it, and
// the status says why. The drainer reads it when the volume is there
// (checkUnread) and it goes on by itself.
var (
	// spoolReadStall ends the read of one file whose disk gives no more bytes.
	// A sleeping drive needs up to 15 s to turn.
	spoolReadStall = 20 * time.Second
	// spoolReadBudget is for all files together. With the rest of the start the
	// volume is there within 90 s.
	spoolReadBudget = 60 * time.Second
	// unreadRetry is the pause before a dead disk is tried again.
	unreadRetry = 5 * time.Minute
)

var (
	errSpoolReadStalled = errors.New("the disk stopped answering while this file was read")
	errSpoolNotRead     = errors.New("the time for reading waiting files at start was over")
)

const (
	unreadLater = "This save is complete on this Mac. The app had no time to check it at start; it checks it now and then uploads it by itself. Until then, the file and the folders above it cannot be renamed or deleted."
	unreadDead  = "The disk did not answer when this save was read. The save stays on this Mac, and the app tries again every few minutes. Until then, the file and the folders above it cannot be renamed or deleted."
)

// readPostponed reports whether err says only that the file was not read yet.
func readPostponed(err error) bool {
	return errors.Is(err, errSpoolReadStalled) || errors.Is(err, errSpoolNotRead)
}

// markUnread blocks the name of a save that was not read. Its row is failed, so
// that no path uploads it; retry and discard leave it alone (isUnread). A row
// that the database keeps queued (an accepted replacement) stays ready, and the
// dispatchers leave it alone.
func (s *SpoolStore) markUnread(r *metadata.SpoolRow, cause error) {
	s.blockRead(r.NFSPath, r.ID)
	s.unread.Store(r.ID, unreadReason(cause))
}

// unreadReason is shown in the status. It is empty for a file that is missing:
// that row stays listed as failed, although the file may come back.
func unreadReason(cause error) string {
	switch {
	case errors.Is(cause, os.ErrNotExist):
		return ""
	case errors.Is(cause, errSpoolNotRead):
		return unreadLater
	}
	return unreadDead
}

func (s *SpoolStore) isUnread(id int64) (reason string, _ bool) {
	v, ok := s.unread.Load(id)
	if !ok {
		return "", false
	}
	return v.(string), true
}

// readBudgetLeft is how long recovery may still read; no limit when it is not
// running.
func (s *SpoolStore) readBudgetLeft() time.Duration {
	until := s.readUntil.Load()
	if until == 0 {
		return 1 << 62
	}
	return time.Until(time.Unix(0, until))
}

// hashWaiting reads a waiting save, within the time that recovery has left.
func (s *SpoolStore) hashWaiting(path string) ([]byte, int64, error) {
	if s.readBudgetLeft() <= 0 {
		return nil, 0, errSpoolNotRead
	}
	return s.hashFileOnRecovery(path)
}

// hashSpoolFileWatched is hashSpoolFile that gives up on a file whose read
// makes no progress, or when recovery has no time left. A blocked read ends
// whenever the disk answers.
func (s *SpoolStore) hashSpoolFileWatched(path string) ([]byte, int64, error) {
	type result struct {
		sum []byte
		n   int64
		err error
	}
	// A read that the disk still blocks cannot be ended. Do not add another one
	// for the same file at each try.
	if _, blocked := s.blockedReads.LoadOrStore(path, true); blocked {
		return nil, 0, errSpoolReadStalled
	}
	src := &watchedReader{}
	defer src.quit.Store(true)
	done := make(chan result, 1)
	go func() {
		defer s.blockedReads.Delete(path)
		f, err := os.Open(path)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer f.Close()
		src.r = f
		h := sha256.New()
		n, err := io.CopyBuffer(h, src, make([]byte, 1<<20))
		done <- result{h.Sum(nil), n, err}
	}()
	tick := time.NewTicker(max(min(spoolReadStall, spoolReadBudget)/20, time.Millisecond))
	defer tick.Stop()
	last, moved := int64(0), time.Now()
	for {
		select {
		case r := <-done:
			if r.err != nil {
				return nil, r.n, fmt.Errorf("read the local copy: %w", r.err)
			}
			return r.sum, r.n, nil
		case <-tick.C:
			if now := src.read.Load(); now != last {
				last, moved = now, time.Now()
			}
			if time.Since(moved) >= spoolReadStall {
				return nil, last, errSpoolReadStalled
			}
			if s.readBudgetLeft() <= 0 {
				return nil, last, errSpoolNotRead
			}
		}
	}
}

type watchedReader struct {
	r    io.Reader
	read atomic.Int64
	quit atomic.Bool
}

func (w *watchedReader) Read(b []byte) (int, error) {
	if w.quit.Load() {
		return 0, errSpoolNotRead
	}
	n, err := w.r.Read(b)
	w.read.Add(int64(n))
	return n, err
}

// checkUnread reads the saves that start-up left, until each is settled. The
// drainer runs it beside the uploads; it needs no server.
func (s *SpoolStore) checkUnread(stop <-chan struct{}) {
	s.readUntil.Store(0)
	ended := make(chan struct{})
	defer close(ended)
	go func() { // a stop also ends the read that is running
		select {
		case <-stop:
			s.readUntil.Store(1)
		case <-ended:
		}
	}()
	for {
		left := false
		s.unread.Range(func(k, _ any) bool {
			select {
			case <-stop:
				return false
			default:
			}
			if err := s.settleUnread(k.(int64)); err != nil {
				log.Printf("spool: waiting row %d is still not read: %v", k, err)
				left = true
			}
			return true
		})
		if !left {
			return
		}
		select {
		case <-stop:
			return
		case <-time.After(unreadRetry):
		}
	}
}

// settleUnread reads one save and decides as start-up does: upload and serve
// it, or hold it. An error means that it stays unread.
func (s *SpoolStore) settleUnread(id int64) error {
	r, err := s.meta.Get(id)
	if errors.Is(err, sql.ErrNoRows) {
		s.unread.Delete(id)
		return nil
	}
	if err != nil {
		return err
	}
	queued := r.DrainState == metadata.DrainReady
	if !queued && r.DrainState != metadata.DrainFailed || r.QualificationHold != "" || r.RetiredBy != 0 {
		s.unread.Delete(id)
		return nil
	}
	parted, err := s.frontProof(r)
	sum, size := r.SHA256, r.Size
	if parted == nil && err == nil {
		sum, size, err = s.hashFileOnRecovery(r.SpoolFile)
	}
	if errors.Is(err, errSpoolNotRead) {
		return err // the app stops
	}
	if errors.Is(err, errSpoolReadStalled) || errors.Is(err, os.ErrNotExist) {
		s.unread.Store(id, unreadReason(err))
		return err
	}
	hold := func(reason string, cause error) error {
		log.Printf("spool: row %d (%s) set aside: %v", r.ID, r.NFSPath, cause)
		if err := s.meta.SetAside(r.ID, reason); err != nil {
			return err
		}
		s.blockHeld(r.NFSPath, r.ID)
		s.namesToShow.add(r.NFSPath, r.ID)
		s.signalReady()
		s.unread.Delete(id)
		return nil
	}
	if err != nil || size != r.Size || !bytes.Equal(sum, r.SHA256) {
		return hold(savedButDifferent, fmt.Errorf("size %d, want %d: %w", size, r.Size, err))
	}
	if isConflictCopyFailure(r.LastError) {
		s.unread.Delete(id) // it is on the server
		return nil
	}
	if !queued && !r.PauseSince.IsZero() && drainPauseNow().Sub(r.PauseSince) >= drainPauseCap {
		s.unread.Delete(id) // it failed for good before; only the user retries it
		return nil
	}
	entry, reason, cause := s.waitingEntry(r)
	if cause != nil {
		return hold(reason, cause)
	}

	shard := s.pathShard(r.NFSPath)
	shard.Lock()
	defer shard.Unlock()
	reset := s.meta.ResetForRetry
	switch {
	case queued:
		reset = func(int64) (bool, error) { return true, nil }
	case !r.PauseSince.IsZero():
		reset = s.meta.ResumeFailedPaused
	}
	// Reserve before the change of state, as retryFailed does, and publish the
	// entry before an upload can finish and look for it.
	s.countLocal(r.SpoolFile, r.Size)
	s.index.Insert(r.NFSPath, entry)
	if ok, err := reset(r.ID); err != nil || !ok {
		s.index.DeleteIfMatches(r.NFSPath, entry)
		s.releaseLocal(r.SpoolFile, r.Size)
		if err == nil {
			err = errors.New("the row changed meanwhile")
		}
		return err
	}
	s.clearReadFault(r.NFSPath, r.ID)
	s.unread.Delete(id)
	jmlog.Info("spool: a waiting save was checked after the start and goes on", "path", r.NFSPath, "size", r.Size)
	s.signalReady()
	return nil
}

// waitingEntry builds the read authority of a save whose bytes are proven. A
// cause says that the row must be held, for the reason.
func (s *SpoolStore) waitingEntry(r *metadata.SpoolRow) (_ *SpoolEntry, reason string, cause error) {
	if _, err := s.meta.InspectSpoolContinuation(r.ID, r.NFSPath, r.SpoolFile); err != nil {
		return nil, savedButUnproved, err
	}
	owner := s.meta.Owner()
	mirror := owner.LookupByPath(r.NFSPath)
	if mirror == nil && strings.HasPrefix(r.NFSPath, "/") {
		mirror = owner.LookupByPath(strings.TrimPrefix(r.NFSPath, "/"))
	}
	if mirror == nil {
		// The app stopped between the two steps of a move to a conflict copy.
		if c, err := s.meta.FileConflictOfRow(r.ID); err == nil && c != nil && c.Copy == r.NFSPath {
			mirror = metadata.MakeEntry(r.NFSPath, false, r.Size, r.CreatedAt, metadata.NewSyntheticInode())
			mirror.LocalOnly = true
			if err := owner.Insert(mirror); err != nil {
				return nil, savedButNameless, err
			}
		}
	}
	if e, err := s.listFollowed(r, mirror); err != nil {
		return nil, savedButNameless, err
	} else if e != nil {
		mirror = e
	}
	if mirror == nil || mirror.Inode == 0 || mirror.IsDir {
		return nil, savedButNameless, errors.New("no mirror entry")
	}
	base, _, err := s.meta.DrainBase(r.ID)
	if err != nil {
		return nil, savedButUnproved, err
	}
	witness, err := s.meta.ReplacementWitness(r)
	if err != nil {
		return nil, savedButUnproved, err
	}
	e, err := s.frontProof(r)
	if err != nil {
		return nil, savedFrontGone, err
	}
	if e == nil {
		e = &SpoolEntry{id: r.ID, nfsPath: r.NFSPath, spoolFile: r.SpoolFile, contiguousEnd: r.Size, closed: true, store: s}
	}
	e.replacement = witness
	e.setEndLocked(r.Size)
	e.cohortID.Store(r.ID)
	inode := mirror.Inode
	if mirrorIsAnother(owner, base, mirror) {
		inode = ownSyntheticInode(r.SpoolFile)
		owner.RecordSyntheticHandle(inode, r.NFSPath)
	}
	e.SetInode(inode)
	e.lastWrite.Store(r.UpdatedAt)
	if witness == nil {
		s.applyNotedDate(r.SpoolFile)
	}
	e.restoreDate()
	return e, "", nil
}

// mirrorIsAnother reports that mirror, the row at a waiting save's name, is of
// another file on the server (such as a teammate's file that took the name)
// rather than of this save. Taking that row's inode on restart would bind the
// save to the teammate's number: moving the save away would leave two rows with
// one number, and an open program could later write into the teammate's file.
func mirrorIsAnother(owner *metadata.Store, base metadata.SpoolBase, mirror *metadata.Entry) bool {
	if mirror == nil || !mirror.Mode.IsRegular() || mirror.LocalOnly || syntheticInode(mirror.Inode) {
		return false
	}
	switch base.Kind {
	case metadata.SpoolBaseAbsent, metadata.SpoolBaseAtomicConflict:
		return true
	case metadata.SpoolBasePresent, metadata.SpoolBaseReplace, metadata.SpoolBaseMoved:
		// SpoolBaseClaimed holds the inode of this Mac's begun upload (which for a
		// staged replace is a new server inode before MarkDrainComplete updates the
		// mirror from the pre-upload inode), so mirror.Inode != base.Ino does not
		// prove that the mirror holds another client's file.
		if base.Ino == 0 {
			return false
		}
		if owner != nil {
			return !owner.SameFile(base.Ino, mirror.Inode)
		}
		return mirror.Inode != base.Ino
	}
	return false
}

// ownSyntheticInode returns the save's own synthetic inode from its on-disk
// record if present, or allocates a fresh synthetic inode.
func ownSyntheticInode(spoolFile string) uint64 {
	if f, err := os.Open(spoolFile); err == nil {
		rec, _, _, recErr := readSpoolRecord(f)
		_ = f.Close()
		if recErr == nil && syntheticInode(rec.Inode) {
			return rec.Inode
		}
	}
	return metadata.NewSyntheticInode()
}
