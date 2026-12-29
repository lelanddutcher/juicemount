package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// The mover: it sends pieces of large saves to their fronts while the room is short
// (front.go). A save that has ended is finished by its upload, with the same steps
// (finishFront).

var (
	errNoFront     = errors.New("this save stays in one piece on this Mac")
	errSaveChanged = errors.New("the save has ended, or goes on under another number")
	errNoRecordFit = errors.New("the record of the local copy cannot hold the parts")
)

// moveFronts runs until the drainer stops.
func (d *Drainer) moveFronts() {
	s := d.spool
	tick := time.NewTicker(frontPoll)
	defer tick.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-tick.C:
		case <-s.fronts.wake:
		}
		d.startFrontSweep() // not in the dispatcher: many small saves keep that busy
		for d.moveOne() {
			d.startFrontSweep()
			select {
			case <-d.stop:
				return
			default:
			}
		}
	}
}

// moveOne sends one piece of the save that has the most bytes here. It returns false when
// there is nothing to do, or when something failed and a wait is better.
func (d *Drainer) moveOne() bool {
	s := d.spool
	if s.freeKept() > 0 {
		// Room at once, and nothing sent for it, so it needs no link. The WRITEs that wait
		// take it first: only when that was not enough does a piece go up, at the next look.
		return false
	}
	rt := d.nsRoute()
	if ok, _ := rt.canDrain(); pin.IsOffline() || !ok {
		return false
	}
	for _, e := range s.savesToMove() {
		n, err := d.moveWithSlot(rt, e)
		switch {
		case errors.Is(err, errDrainStops):
			return false
		case errors.Is(err, errNoFront):
			e.mu.Lock()
			if e.staysHere == "" {
				jmlog.Info("spool: a large save stays whole on this Mac until its upload", "path", e.nfsPath, "reason", err.Error())
				e.staysHere = err.Error()
			}
			e.mu.Unlock()
			continue
		case errors.Is(err, errSaveChanged) || err == nil && n == 0:
			continue
		case err != nil:
			jmlog.Warn("spool: a piece of a large save did not reach the server; it is sent again", "path", e.NFSPath(), "error", err.Error())
			e.mu.Lock()
			e.moveAfter = time.Now().Add(frontRetryWait) // the others go on meanwhile
			e.mu.Unlock()
			continue
		}
		return true
	}
	return false
}

var errDrainStops = errors.New("the app stops")

// moveWithSlot moves one piece as each upload does it: with a place among the calls that
// carry bytes to the server.
func (d *Drainer) moveWithSlot(rt drainRoute, e *SpoolEntry) (int64, error) {
	frontStep("chosen", e)
	release, ok := d.acquireDrainFUSESlotFor(false)
	if !ok {
		return 0, errDrainStops
	}
	defer release()
	return d.movePiece(rt, e, d.spool.pieceSize(d.durableSyncInterval()), nil)
}

// pieceSize is how much goes up before room gets free: what the link carries in
// frontPieceTime, and at first one checkpoint of an upload. Between two pieces the link
// stands still for some round trips, because JuiceFS takes no bytes during a flush.
func (s *SpoolStore) pieceSize(checkpoint int64) int64 {
	n := checkpoint
	if rate := s.fronts.rate.Load(); rate > 0 {
		n = rate * int64(frontPieceTime/time.Second)
	}
	n = min(n, frontPieceMax)
	if ec := s.effectiveCapacity(); ec > 0 {
		n = min(n, ec/2)
	}
	return max(n&^(frontAlign-1), frontAlign)
}

// savesToMove returns the open saves whose bytes go up now, the largest first: those that
// can give room when it is short, and those that go up ahead of their name
// (front_early.go). No other save gets a front.
func (s *SpoolStore) savesToMove() []*SpoolEntry {
	ec := s.effectiveCapacity() // 0: no limit, so the room is never short
	waiting := ec > 0 && s.StallWaiters() > 0
	short := s.roomShort()
	idle := time.Duration(s.fronts.idle.Load())
	least := int64(largeSaveBytes)
	if waiting {
		least = frontMinSmall
	}
	var saves []*SpoolEntry
	bytes := make(map[*SpoolEntry]int64)
	for _, e := range s.index.Snapshot() {
		if e.WrittenEnd() < least {
			continue
		}
		e.mu.RLock()
		here := extentBytes(e.toMoveLocked())
		// Many ranges make the record long, and a WRITE that would split one more waits. Not
		// when the local copy has kept them all: then such a WRITE forgets one (forgetKeptLocked).
		scattered := e.front != nil && len(e.front.moved) >= frontMaxParts/2 && len(e.front.away) != 0
		// What has a front goes up in any case, so the link need not stand still. But a
		// program that writes the same places again and again would send them each time.
		// Not a save that only went up ahead and has every block here (away is empty): the
		// room does not need its bytes on the server, and each piece flushes the local copy
		// under the lock of the save, which holds the WRITEs of a program that goes on after
		// its pause. Its bytes go up when it is silent again (goesAheadLocked).
		steady := e.front != nil && len(e.front.away) != 0 && here >= frontAlign && e.front.again <= extentBytes(e.front.moved)/8
		can := !e.closed && !time.Now().Before(e.moveAfter) && (e.front != nil || e.mayGetFrontLocked()) && e.staysHere == "" && here > 0 &&
			(scattered || steady || short && (e.front != nil || here >= least) || e.goesAheadLocked(idle))
		e.mu.RUnlock()
		if can {
			saves = append(saves, e)
			bytes[e] = here
		}
	}
	largestFirst(saves, bytes)
	return saves
}

// toMoveLocked returns the written ranges that are not in the front. The caller holds e.mu.
func (e *SpoolEntry) toMoveLocked() []spoolExtent {
	written := e.writtenExtents
	if e.contiguousEnd > 0 {
		written = addExtent(written, 0, e.contiguousEnd)
	}
	return cutExtents(written, e.movedLocked())
}

// choosePiece takes up to limit bytes of left. While the save is written, a piece ends
// where a block of JuiceFS ends, and what is smaller than a block waits for more bytes
// unless there is nothing else. scattered: small gaps first, they make the record long.
func choosePiece(left []spoolExtent, limit int64, ended, scattered bool) (piece []spoolExtent) {
	take := func(small bool) {
		for _, x := range left {
			end := min(x.end, x.start+limit)
			at := end &^ (frontAlign - 1)
			if at > x.start && !(ended && end == x.end) {
				end = at
			}
			if limit <= 0 || len(piece) >= frontMaxParts/2 {
				return
			}
			if small == (x.end-x.start < frontAlign) {
				piece = append(piece, spoolExtent{x.start, end})
				limit -= end - x.start
			}
		}
	}
	if scattered || ended {
		take(true)
	}
	take(false)
	if len(piece) == 0 {
		take(true)
	}
	return piece
}

// canHaveFrontLocked says why a save must stay in one piece here, "" if it need not. The
// caller holds e.mu.
func (e *SpoolEntry) canHaveFrontLocked() string {
	switch {
	case e.replacement != nil:
		return "it replaces a file as a whole"
	case e.rec.off:
		return "the local disk takes no record of its parts"
	case isAppleDoubleNFSPath(e.nfsPath) || isDerivativePath(e.nfsPath) || strings.HasPrefix(e.nfsPath, ".juicemount/"):
		return "it is a file of the system"
	}
	return ""
}

// movePiece sends up to limit bytes of e to its front, and frees their blocks here. stop
// is nil for the mover, which leaves a save that has ended to its upload. It returns how
// many bytes were moved.
func (d *Drainer) movePiece(rt drainRoute, e *SpoolEntry, limit int64, stop func() bool) (int64, error) {
	s := d.spool
	s.fronts.busy.Store(e.spoolFile, struct{}{})
	defer func() {
		s.fronts.busy.Delete(e.spoolFile)
		if e.retired.Load() {
			// It was removed while its front was written. A copy that stays, behind a move or
			// on the list of failed saves, still has its front, and its freed blocks count.
			if _, err := os.Lstat(e.spoolFile); os.IsNotExist(err) {
				s.frontEnded(e.spoolFile)
			}
		}
	}()
	f, err := d.frontOf(rt, e)
	if err != nil {
		return 0, err
	}
	f.step.Lock()
	defer f.step.Unlock()
	defer f.inUse()

	e.mu.Lock()
	if e.retired.Load() || e.front != f || f.placed || stop == nil && e.closed || stop != nil && stop() {
		e.mu.Unlock()
		return 0, errSaveChanged
	}
	piece := choosePiece(e.toMoveLocked(), limit, e.closed, len(f.moved) >= frontMaxParts/2)
	f.sending, f.changed = piece, nil
	if !f.ahead && len(piece) != 0 && e.goesAheadLocked(time.Duration(s.fronts.idle.Load())) {
		f.ahead = true
		what := "spool: a large save shows no sign of its end; its bytes go up now, and its name waits for 45 s of silence"
		if e.whoLocked() == whoOpen {
			what = "spool: a program has a large save open and is silent; its bytes go up now, and its name waits for the close"
		}
		jmlog.Info(what,
			"path", e.nfsPath, "bytes", e.writtenEnd, "quiet_ms", time.Since(e.lastWrite.Load()).Milliseconds(),
			"after_a_commit", e.committed, "went_on_after_a_commit_before", e.rec.goesOn, "pauses_before", e.wrongEnds)
	}
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		f.sending, f.changed = nil, nil
		e.mu.Unlock()
	}()
	if len(piece) == 0 {
		return 0, nil
	}

	sent, err := d.sendPiece(rt, e, f, piece, stop)
	if err != nil {
		if f.w != nil {
			_ = f.w.Close() // of a helper or a mount that is gone, perhaps
			f.w = nil
		}
		return 0, err
	}
	frontStep("sent", e)
	return d.settlePiece(e, f, sent)
}

// testFrontStep is for tests: a stop between two steps.
var testFrontStep atomic.Pointer[func(step string, e *SpoolEntry)]

func frontStep(step string, e *SpoolEntry) {
	if at := testFrontStep.Load(); at != nil {
		(*at)(step, e)
	}
}

// sendPiece writes piece into the front and flushes it there.
func (d *Drainer) sendPiece(rt drainRoute, e *SpoolEntry, f *front, piece []spoolExtent, stop func() bool) ([]spoolExtent, error) {
	if err := d.openFront(rt, e, f); err != nil {
		return nil, err
	}
	src, err := os.Open(e.spoolFile)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	buf := make([]byte, 1<<20)
	began := time.Now()
	for _, x := range piece {
		for off := x.start; off < x.end; {
			if e.retired.Load() || stop != nil && stop() {
				return nil, errSaveChanged
			}
			select {
			case <-d.stop:
				return nil, errSaveChanged
			default:
			}
			part := buf[:min(int64(len(buf)), x.end-off)]
			if _, err := src.ReadAt(part, off); err != nil {
				return nil, fmt.Errorf("read the local copy at %d: %w", off, err)
			}
			if n, err := f.w.WriteAt(part, off); err != nil || n != len(part) {
				return nil, fmt.Errorf("write %d bytes at %d of the hidden file (%d done): %w", len(part), off, n, err)
			}
			off += int64(len(part))
		}
	}
	frontStep("written", e)
	written := time.Since(began)
	if err := syncFront(f.w); err != nil {
		return nil, fmt.Errorf("flush the hidden file: %w", err)
	}
	jmlog.Debug("spool: a piece of a large save is on the server", "path", e.NFSPath(), "bytes", extentBytes(piece), "written_ms", written.Milliseconds(), "ms", time.Since(began).Milliseconds())
	d.spool.roomMoves()
	if n := extentBytes(piece); n >= frontAlign {
		rate := &d.spool.fronts.rate
		now := int64(float64(n) / max(time.Since(began).Seconds(), 0.001))
		if was := rate.Load(); was > 0 {
			now = (was + now) / 2
		}
		rate.Store(max(now, 1))
	}
	return piece, nil
}

// syncFront returns when the server has the bytes.
func syncFront(w drainWriteFile) error {
	if osf, ok := w.(*os.File); ok {
		return fuseDurableFile{File: osf}.Sync()
	}
	return w.Sync()
}

// settlePiece: the front has the ranges of sent, durably. The record says so, and then
// their blocks are freed.
func (d *Drainer) settlePiece(e *SpoolEntry, f *front, sent []spoolExtent) (int64, error) {
	s := d.spool
	rw, err := os.OpenFile(e.spoolFile, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer rw.Close()
	if err := testFrontSync(rw); err != nil { // most bytes, without the lock
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.retired.Load() || e.front != f || e.shutdownSealed {
		return 0, errSaveChanged
	}
	arrived := cutExtents(sent, f.changed)
	if len(arrived) == 0 {
		return 0, nil
	}
	was, wasFreed, short := f.moved, f.freed, s.roomShort()
	f.moved, f.freed = addExtents(was, arrived), wasFreed || short
	if err := e.recordMovedLocked(rw); err != nil {
		f.moved, f.freed = was, wasFreed // the bytes are here too, so an older record is right as well
		return 0, err
	}
	frontStep("recorded", e)
	if short {
		e.freeMovedLocked(rw)
	} // else the blocks are kept: a read of them needs no link (front_early.go)
	frontStep("freed", e)
	s.roomMoves()
	return extentBytes(arrived), nil
}

// freeMovedLocked frees the blocks of what is moved. The caller holds e.mu, so no read of
// the local copy runs, and the record with the moved ranges is on the disk. From here on
// this Mac reads them from the front. The record says that blocks are freed before the
// first one is: nobody can ask the file system later. macOS once gave one freed piece less
// than there were (SEEK_HOLE), and that piece of a file would have stayed zeros.
func (e *SpoolEntry) freeMovedLocked(rw *os.File) {
	if !e.front.freed {
		e.front.freed = true
		if err := e.recordMovedLocked(rw); err != nil {
			e.front.freed = false
			jmlog.Warn("spool: the room of a part that is on the server cannot be given back yet", "path", e.nfsPath, "error", err.Error())
			return
		}
	}
	want := cutExtents(blocksIn(e.front.moved), e.freed)
	freed, err := punchBlocks(rw, want)
	if err != nil {
		jmlog.Warn("spool: this disk does not give blocks back; a save must fit in the room", "path", e.nfsPath, "error", err.Error())
		e.staysHere = "the local disk does not give blocks back"
		e.front.away = addExtents(e.front.away, want[:len(freed)+1]) // the one that failed can be free in part
	} else {
		e.front.away = e.front.moved
	}
	if n := extentBytes(freed); n > 0 {
		e.freed = addExtents(e.freed, freed)
		e.store.stretchLocal(e.spoolFile, 0) // it can be the first
		e.store.changeLocal(e.spoolFile, n)
	}
}

var testFrontSync = (*os.File).Sync // tests count and break it

// movedIntoLocked writes into r what is moved. The caller holds e.mu.
func (e *SpoolEntry) movedIntoLocked(r *spoolRecord) {
	r.Moved, r.Front = e.front.moved, e.front.ino.Load()
	if r.Flags &^= recordAllHere; !e.front.freed {
		r.Flags |= recordAllHere
	}
}

// recordMovedLocked writes the record again, with what is moved now, and flushes it. It
// says the same about the end of the save as before: it has the same number, so the mark
// "open" and a note of its end still belong to it. The caller holds e.mu.
func (e *SpoolEntry) recordMovedLocked(f *os.File) error {
	if e.rec.off {
		return errNoFront
	}
	// Everything that was written until now is on the disk after this, so the record
	// needs no checksums.
	if err := testFrontSync(f); err != nil {
		return err
	}
	old, _, _, oldErr := readSpoolRecord(f)
	var rec *spoolRecord
	if e.closed || e.rec.adopt {
		if oldErr != nil {
			return fmt.Errorf("the record of the local copy: %w", oldErr)
		}
		rec = old
		rec.Durable, rec.Fresh = rec.covered(), nil
		e.movedIntoLocked(rec)
	} else {
		for _, x := range e.rec.fresh {
			e.rec.durable = insertExtent(e.rec.durable, x.start, x.end)
		}
		e.rec.durable, e.rec.fresh, e.rec.size = joinExtents(e.rec.durable), nil, e.writtenEnd
		if !e.rec.has {
			// Nothing on the disk speaks for this save yet, and it goes on: the mark comes
			// before the record.
			if err := setFileAttr(f, spoolOpenAttr, []byte(fmt.Sprint(e.rec.seq+1))); err != nil {
				return err
			}
			e.rec.seq++
			e.rec.has, e.rec.open, e.rec.ends, e.rec.ownEnd = true, true, false, false
			oldErr = errBadRecord
		}
		flags := uint64(0)
		if oldErr == nil {
			flags = old.Flags & (recordAsked | recordClosed)
		}
		var err error
		if rec, err = e.recordLocked(flags); err != nil {
			return err
		}
		rec.Seq = e.rec.seq
	}
	encoded := rec.encode()
	if len(encoded) > recordMaxBytes {
		// Very many pieces: as commitTwoFlushesLocked, one range for the whole file.
		rec.Durable, rec.Flags = []spoolExtent{{0, rec.Size}}, rec.Flags|recordWhole
		if !e.closed && !e.rec.adopt {
			e.rec.durable, e.rec.unnamed = rec.Durable, true
		}
		if encoded = rec.encode(); len(encoded) > recordMaxBytes {
			return errNoRecordFit
		}
	}
	if err := setFileAttr(f, spoolRecordAttr, encoded); err != nil {
		return err
	}
	return testFrontSync(f)
}

// ---- the front on the server ------------------------------------------------

// destOf is the path of name, which is relative to the volume, as the drainer writes it.
func (d *Drainer) destOf(name string) string {
	if name == "" {
		return ""
	}
	return filepath.Join(d.fuseRoot, name)
}

// siblingOf puts the last part of name in the folder of dest.
func siblingOf(dest, name string) string {
	if name == "" {
		return dest
	}
	return filepath.Join(filepath.Dir(dest), filepath.Base(name))
}

// mayGetFrontLocked: the save is still written, and nothing reads its local copy as a
// whole. The caller holds e.mu.
func (e *SpoolEntry) mayGetFrontLocked() bool {
	return !e.closed && !e.retired.Load() && !e.shutdownSealed && !e.store.fronts.whole.any(e.spoolFile)
}

// frontOf returns the front of e. If there is none, e gets one, which is made on the
// server when its first piece goes up (makeFront).
func (d *Drainer) frontOf(rt drainRoute, e *SpoolEntry) (*front, error) {
	if f := e.frontNow(); f != nil {
		return f, nil
	}
	e.mu.RLock()
	why, may := e.canHaveFrontLocked(), e.mayGetFrontLocked()
	id, name := e.id, e.nfsPath
	e.mu.RUnlock()
	if !may {
		return nil, errSaveChanged
	}
	if why != "" {
		return nil, fmt.Errorf("%w: %s", errNoFront, why)
	}
	if d.spool.pendingAncestor(name) || d.spool.waitsForServer(name) {
		return nil, errors.New("its folder is not on the server yet")
	}
	if !d.folderReady(rt, name) { // as for an upload: its folder can be closed on the server still
		return nil, errFolderNotReady
	}
	if ok, err := d.makeParentOfSave(rt, e); err != nil || !ok {
		return nil, errors.Join(err, errors.New("its folder is not on the server yet"))
	}
	if err := d.canBeReplaced(rt, id, name); err != nil {
		return nil, err
	}
	stage, err := d.frontPath(name)
	if err != nil {
		return nil, err
	}
	f, err := e.announceFront(id, name, relativeName(d, rt, stage))
	if err != nil {
		return nil, err
	}
	frontStep("announced", e)
	return f, nil
}

// announceFront: from here on the save id at name has a front, for the database and for
// everybody who holds e. All that was looked at without the lock is looked at again: the
// save can have ended while the mover waited for the server.
func (e *SpoolEntry) announceFront(id int64, name, stage string) (*front, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.mayGetFrontLocked() || e.canHaveFrontLocked() != "" || e.front != nil || e.id != id || e.nfsPath != name {
		return nil, errSaveChanged
	}
	if err := e.store.meta.AnnounceFront(id, e.spoolFile, stage); errors.Is(err, metadata.ErrMirrorConflict) {
		return nil, errSaveChanged
	} else if err != nil {
		// The change can be in the database although the call failed: the flush of its log
		// comes after the commit (metadata.flushedTx). Memory says what the database says,
		// and makeFront flushes again before it makes the file.
		if _, found, lookErr := e.store.meta.Front(e.spoolFile); lookErr == nil && found {
			e.front = newFront(0, nil, false)
		}
		return nil, err
	}
	e.front = newFront(0, nil, false)
	return e.front, nil
}

// makeFront makes the front f, which is announced, on the server. The caller holds f.step.
func (d *Drainer) makeFront(rt drainRoute, e *SpoolEntry, f *front) error {
	rec, found, err := d.spool.meta.Front(e.spoolFile)
	if err != nil {
		return err
	}
	if !found {
		return errSaveChanged // it is gone from this Mac
	}
	// The announcement is on the disk before the file is made, also when its own flush failed.
	if owner := d.spool.meta.Owner(); owner != nil {
		if err := owner.FlushLog(); err != nil {
			return fmt.Errorf("make the hidden file: %w", err)
		}
	}
	stage := d.destOf(rec.Stage)
	done := d.ownChanges.begin(rec.Stage) // the new name moves the date of its folder
	w, attr, err := d.nsCreateExclusive(rt, stage, 0o666)
	if errors.Is(err, os.ErrExist) {
		// An earlier try made it, and its number was never known. No byte was sent into it.
		if err = d.nsUnlink(rt, stage); err == nil {
			w, attr, err = d.nsCreateExclusive(rt, stage, 0o666)
		}
	}
	done(err)
	if missing(err) {
		return d.wholeAgain(rt, e, f) // its folder has another name by now, and so must the next one
	}
	if err != nil {
		return fmt.Errorf("make the hidden file: %w", err)
	}
	if osf, ok := w.(*os.File); ok {
		if err := pin.FUSEIdentityCheckFD(osf.Fd()); err != nil {
			_ = w.Close()
			return err
		}
	}
	if attr.Ino == 0 {
		_ = w.Close()
		return errors.New("the hidden file has no number")
	}
	if err := d.spool.meta.FrontMade(e.spoolFile, attr.Ino); err != nil {
		_ = w.Close()
		return err
	}
	f.ino.Store(attr.Ino)
	f.w = w
	frontStep("made", e)
	jmlog.Info("spool: a large save goes to the server while it is written", "path", e.NFSPath(), "bytes_so_far", e.WrittenEnd(), "hidden_file", path.Base(stage))
	return nil
}

// wholeAgain takes from e a front that holds nothing: the save is an ordinary one again.
// The caller holds f.step. It returns errSaveChanged when that is done.
func (d *Drainer) wholeAgain(rt drainRoute, e *SpoolEntry, f *front) error {
	// Only the front that the save has now: an upload can hold an older one (frontLost).
	// Nobody takes f from the save while step is held, so this look holds until the end.
	e.mu.RLock()
	mine := e.front == f && len(f.moved) == 0
	closed, opened := e.closed, e.wrongEnds
	e.mu.RUnlock()
	if !mine {
		return errSaveChanged
	}
	// The hidden file first, while the database still knows its name.
	rec, found, err := d.spool.meta.Front(e.spoolFile)
	if err == nil && found {
		_, err = d.removeFront(rt, rec)
	}
	if err != nil {
		return err
	}
	var sum []byte
	if closed {
		if sum, _, err = hashSpoolFileUnless(e.spoolFile, nil); err != nil {
			return err
		}
		frontStep("summed", e)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.front != f || len(f.moved) != 0 || e.retired.Load() || e.closed != closed || e.wrongEnds != opened {
		return errSaveChanged
	}
	if err := d.spool.meta.FrontNotNeeded(e.spoolFile, sum); err != nil && !errors.Is(err, metadata.ErrMirrorConflict) {
		if _, found, lookErr := d.spool.meta.Front(e.spoolFile); lookErr == nil && !found {
			e.front = nil // as in announceFront: the change is in the database
		}
		return err
	} else if err == nil {
		e.front = nil
	}
	return errSaveChanged
}

// relativeName is the path of name relative to the volume.
func relativeName(d *Drainer, rt drainRoute, name string) string {
	return strings.TrimPrefix(path.Join(d.relativeStageDir(rt, filepath.Dir(name)), filepath.Base(name)), "/")
}

// frontPath makes the name of a new front for the save at name.
func (d *Drainer) frontPath(name string) (string, error) {
	instance, persisted := d.instanceID()
	if !persisted {
		return "", errors.New("this Mac has no number for its hidden files yet")
	}
	drainStageSeq.Lock()
	drainStageSeq.n++
	seq := drainStageSeq.n
	drainStageSeq.Unlock()
	prefix := fmt.Sprintf("%s%s-%x-%d-", frontNamePrefix, instance, time.Now().UnixNano(), seq)
	dest := d.destOf(name)
	return filepath.Join(filepath.Dir(dest), prefix+truncateUTF8(filepath.Base(dest), max(0, 255-len(prefix)))), nil
}

// canBeReplaced: a front ends as a new file at the name. A file that must be written in
// place, because it has other names or another owner, cannot get one.
func (d *Drainer) canBeReplaced(rt drainRoute, id int64, name string) error {
	base, _, err := d.spool.meta.DrainBase(id)
	if err != nil {
		return err
	}
	switch base.Kind {
	case metadata.SpoolBaseAbsent, metadata.SpoolBaseAtomicConflict:
		return nil
	}
	dest := d.destOf(name)
	st, err := d.nsLstatUnix(rt, dest)
	switch {
	case missing(err):
		return nil
	case err != nil:
		return err
	case st.Mode&unix.S_IFMT == unix.S_IFREG && !ordinaryFile(&st):
		return fmt.Errorf("%w: the file on the server has other names or another owner", errNoFront)
	}
	if rt.active() { // keepWhatItHad could not carry them over
		if attrs, err := d.attrsOf(rt, dest, uint64(st.Ino)); err != nil { //nolint:unconvert // int types differ on Darwin
			return err
		} else if len(attrs) != 0 {
			return fmt.Errorf("%w: the file on the server has attributes of its own", errNoFront)
		}
	}
	return nil
}

// openFront opens the front for writing, if it is not open, and makes it if there is none
// yet. The caller holds f.step.
func (d *Drainer) openFront(rt drainRoute, e *SpoolEntry, f *front) error {
	if f.w != nil {
		return nil
	}
	if f.ino.Load() == 0 {
		return d.makeFront(rt, e, f)
	}
	name, err := d.whereFront(rt, e, f)
	if errors.Is(err, errFrontGone) {
		return d.frontIsGone(rt, e, f)
	}
	if err != nil {
		return err
	}
	if name == d.destOf(e.NFSPath()) {
		return errFrontPlaced
	}
	w, attr, err := d.nsOpenWriteNoFollow(rt, name, 0)
	if err != nil {
		return fmt.Errorf("open the hidden file: %w", err)
	}
	if attr.Ino != f.ino.Load() {
		_ = w.Close()
		return fmt.Errorf("open the hidden file: %w", errFrontGone)
	}
	if osf, ok := w.(*os.File); ok {
		if err := pin.FUSEIdentityCheckFD(osf.Fd()); err != nil {
			_ = w.Close()
			return err
		}
	}
	f.w = w
	return nil
}

// errFrontPlaced: an earlier run gave the front the name of the save already.
var errFrontPlaced = errors.New("the save has its name on the server already")

// frontIsGone looks a second time, and then sets the save aside: a part of it was only in
// the front. If nothing was, it goes on without this front. The caller holds f.step.
func (d *Drainer) frontIsGone(rt drainRoute, e *SpoolEntry, f *front) error {
	if f.ino.Load() != 0 {
		select {
		case <-d.stop:
			return errSaveChanged
		case <-time.After(frontRetryWait):
		}
		if _, err := d.whereFront(rt, e, f); !errors.Is(err, errFrontGone) || pin.IsOffline() {
			return errors.Join(errors.New("the hidden file could not be found at once"), err)
		}
	}
	e.mu.RLock()
	lost, closed := extentBytes(f.moved), e.closed
	e.mu.RUnlock()
	if lost == 0 {
		return d.wholeAgain(rt, e, f)
	}
	jmlog.Error("spool: the hidden file with a part of a save is gone from the server; the save is set aside", "path", e.NFSPath(), "bytes_lost", lost)
	if !closed {
		d.spool.setAsideNow(e, savedFrontGone, "its hidden file is gone from the server")
	}
	return errFrontGone
}
