package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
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
			select {
			case <-d.stop:
			case <-time.After(frontRetryWait):
			}
			return false
		}
		return true
	}
	return false
}

var errDrainStops = errors.New("the app stops")

// moveWithSlot moves one piece as each upload does it: with a place among the calls that
// carry bytes to the server.
func (d *Drainer) moveWithSlot(rt drainRoute, e *SpoolEntry) (int64, error) {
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

// savesToMove returns the open saves that can give room, the largest first. No save gets a
// front while there is enough room.
func (s *SpoolStore) savesToMove() []*SpoolEntry {
	ec := s.effectiveCapacity()
	if ec <= 0 {
		return nil // no limit
	}
	waiting := s.StallWaiters() > 0
	short := waiting || ec-s.used.Load() < min(ec/4, frontRoomMax)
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
		scattered := e.front != nil && len(e.front.moved) >= frontMaxParts/2
		// What has a front goes up in any case, so the link need not stand still. But a
		// program that writes the same places again and again would send them each time.
		steady := e.front != nil && here >= frontAlign && e.front.again <= extentBytes(e.front.moved)/8
		can := !e.closed && e.staysHere == "" && here > 0 && (scattered || steady || short && (e.front != nil || here >= least))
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
// can be nil. It returns how many bytes were moved.
func (d *Drainer) movePiece(rt drainRoute, e *SpoolEntry, limit int64, stop func() bool) (int64, error) {
	s := d.spool
	s.fronts.busy.Store(e.spoolFile, struct{}{})
	defer func() {
		s.fronts.busy.Delete(e.spoolFile)
		if e.retired.Load() {
			s.frontEnded(e.spoolFile) // it was removed while its front was written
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
	if e.retired.Load() || e.front != f || f.placed || stop != nil && stop() {
		e.mu.Unlock()
		return 0, errSaveChanged
	}
	piece := choosePiece(e.toMoveLocked(), limit, e.closed, len(f.moved) >= frontMaxParts/2)
	f.sending, f.changed = piece, nil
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
	was := f.moved
	f.moved = addExtents(was, arrived)
	if err := e.recordMovedLocked(rw); err != nil {
		f.moved = was // the bytes are here too, so an older record is right as well
		return 0, err
	}
	frontStep("recorded", e)
	e.freeMovedLocked(rw)
	frontStep("freed", e)
	s.roomMoves()
	return extentBytes(arrived), nil
}

// freeMovedLocked frees the blocks of what is moved. The caller holds e.mu, so no read of
// the local copy runs, and the record with the moved ranges is on the disk.
func (e *SpoolEntry) freeMovedLocked(rw *os.File) {
	freed, err := punchBlocks(rw, cutExtents(blocksIn(e.front.moved), e.freed))
	if err != nil {
		jmlog.Warn("spool: this disk does not give blocks back; a save must fit in the room", "path", e.nfsPath, "error", err.Error())
		e.staysHere = "the local disk does not give blocks back"
	}
	if n := extentBytes(freed); n > 0 {
		e.freed = addExtents(e.freed, freed)
		e.store.stretchLocal(e.spoolFile, 0) // it can be the first
		e.store.changeLocal(e.spoolFile, n)
	}
}

var testFrontSync = (*os.File).Sync // tests count and break it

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
		rec.Moved, rec.Front = e.front.moved, e.front.ino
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

// frontOf returns the front of e, and makes one if there is none.
func (d *Drainer) frontOf(rt drainRoute, e *SpoolEntry) (*front, error) {
	if f := e.frontNow(); f != nil && f.ino != 0 {
		return f, nil
	}
	e.mu.RLock()
	why := e.canHaveFrontLocked()
	id, name, gone := e.id, e.nfsPath, e.retired.Load()
	e.mu.RUnlock()
	if why != "" {
		return nil, fmt.Errorf("%w: %s", errNoFront, why)
	}
	if gone {
		return nil, errSaveChanged
	}
	if d.spool.pendingAncestor(name) || d.spool.waitsForServer(name) {
		return nil, errors.New("its folder is not on the server yet")
	}
	if ok, err := d.makeParentOfSave(rt, e); err != nil || !ok {
		return nil, errors.Join(err, errors.New("its folder is not on the server yet"))
	}
	if err := d.canBeReplaced(rt, id, name); err != nil {
		return nil, err
	}
	// The name first, on the disk: whatever happens after this, the front is known.
	rec, found, err := d.spool.meta.Front(e.spoolFile)
	if err != nil {
		return nil, err
	}
	stage := ""
	if found {
		// It was announced, and a stop came before its number was known. Its bytes
		// were never in a record: take it away and make another one.
		stage = d.destOf(rec.Stage)
		if err := d.nsUnlink(rt, stage); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOENT) {
			return nil, err
		}
	} else {
		if stage, err = d.frontPath(name); err != nil {
			return nil, err
		}
		if err := d.spool.meta.AnnounceFront(id, e.spoolFile, relativeName(d, rt, stage)); err != nil {
			if errors.Is(err, metadata.ErrMirrorConflict) {
				return nil, errSaveChanged
			}
			return nil, err
		}
	}
	frontStep("announced", e)
	w, attr, err := d.nsCreateExclusive(rt, stage, 0o666)
	if err != nil {
		return nil, fmt.Errorf("make the hidden file: %w", err)
	}
	if osf, ok := w.(*os.File); ok {
		if err := pin.FUSEIdentityCheckFD(osf.Fd()); err != nil {
			_ = w.Close()
			return nil, err
		}
	}
	if attr.Ino == 0 {
		_ = w.Close()
		return nil, errors.New("the hidden file has no number")
	}
	if err := d.spool.meta.FrontMade(e.spoolFile, attr.Ino); err != nil {
		_ = w.Close()
		return nil, err
	}
	frontStep("made", e)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.retired.Load() {
		_ = w.Close()
		return nil, errSaveChanged
	}
	e.front = &front{ino: attr.Ino, w: w}
	jmlog.Info("spool: a large save goes to the server while it is written", "path", name, "bytes_so_far", e.writtenEnd, "hidden_file", path.Base(stage))
	return e.front, nil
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

// openFront opens the front for writing, if it is not open. The caller holds f.step.
func (d *Drainer) openFront(rt drainRoute, e *SpoolEntry, f *front) error {
	if f.w != nil {
		return nil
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
	if attr.Ino != f.ino {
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
// the front. If nothing was, the save gets a new front.
func (d *Drainer) frontIsGone(rt drainRoute, e *SpoolEntry, f *front) error {
	select {
	case <-d.stop:
		return errSaveChanged
	case <-time.After(frontRetryWait):
	}
	if _, err := d.whereFront(rt, e, f); !errors.Is(err, errFrontGone) || pin.IsOffline() {
		return errors.Join(errors.New("the hidden file could not be found at once"), err)
	}
	e.mu.Lock()
	lost := extentBytes(f.moved)
	if lost == 0 {
		e.front = nil
		e.mu.Unlock()
		return errors.Join(d.spool.meta.FrontNotNeeded(e.spoolFile), errSaveChanged)
	}
	closed := e.closed
	e.mu.Unlock()
	jmlog.Error("spool: the hidden file with a part of a save is gone from the server; the save is set aside", "path", e.NFSPath(), "bytes_lost", lost)
	if !closed {
		d.spool.setAsideNow(e, savedFrontGone, "its hidden file is gone from the server")
	}
	return errFrontGone
}
