package nfs

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A SAVE THAT IS LARGER THAN THE ROOM.
//
// The local copy of a save waits on this Mac until its upload. A save that is larger than
// the room for local copies got "no space left". Now its bytes go up while the program
// still writes: into a hidden file beside its name, the front. The blocks of what has
// arrived there are freed. When the save has ended and the front has all of it, the front
// takes the name in one rename. Until then every Mac sees the old file, or no file.
//
//	moved   the ranges whose newest bytes are in the front
//	away    the part of moved that is only there: this Mac reads it from the front
//	freed   the ranges of the local copy that have no block, and no room taken
//
// What is moved and not away is kept: the local copy has those bytes too, and a read needs
// no link. A save that goes up ahead of its name keeps its blocks while there is room
// (front_early.go).
//
// Rules:
//
//   - A WRITE always goes to the local copy, also into a moved range. Its bytes leave
//     moved, and go up again later. So no WRITE needs the link, the order of the WRITEs
//     does not matter, and a program can write the beginning last (faststart).
//   - A piece is sent, then flushed on the server, then named in the record of the local
//     copy (spool_record.go, on disk), and only then are its blocks freed. Bytes that a
//     WRITE changed meanwhile are not part of it. A kill between any two steps leaves the
//     bytes in one place at least, and the record says in which.
//   - The front is known before it is made (metadata/spool_fronts.go), and only its own
//     Mac removes it.
//   - It is ours by its number: JuiceFS never gives a number twice.
//   - A save gets its front, and loses one that holds nothing, in one step under
//     SpoolEntry.mu: in the database (punched_end, spool_fronts) and in SpoolEntry.front.
//     So its upload, the mover and the next start never see two different answers.
//   - The blocks of a save have one owner. While it is written that is the mover, from its
//     end on that is its upload. An upload that found no front reads the whole local copy,
//     and until it has stopped to do so, the save gets no front (mayGetFrontLocked).
//
// A save that fits in the room never gets a front, and nothing here runs for it.

const (
	// frontNamePrefix hides the front as each upload's file is hidden, and juicefs takes
	// care of what such a file may replace (rename_expect.go). No sweep of any version takes
	// it for a stage: drainStageName wants a number where this has a word.
	frontNamePrefix = drainStagePrefix + "front-"

	// frontAlign is the block of JuiceFS: a piece ends at one, so that each block is sent
	// once.
	frontAlign = int64(4) << 20
	// frontPieceTime and frontPieceMax bound a piece. The room of its bytes gets free when
	// all of it is up, and a stop sends it again.
	frontPieceTime = 20 * time.Second
	frontPieceMax  = int64(64) << 20
	// frontMinSmall is the smallest save that moves when a call waits for room.
	// Otherwise it is largeSaveBytes.
	frontMinSmall = frontAlign
	// frontMaxParts bounds the ranges of moved: the record must fit in an attribute. A
	// WRITE that would make more waits until the mover has closed some gaps.
	frontMaxParts = 128
	// frontRoomMax: moving begins when less than this is free, or a quarter of the room.
	frontRoomMax = int64(4) << 30
)

var (
	frontReadPatience = 8 * time.Second // a read of moved bytes; then "try later"
	frontPoll         = 250 * time.Millisecond
	frontRetryWait    = 2 * time.Second
	frontIdleClose    = 30 * time.Second
)

const (
	savedFrontGone = "A part of this save was on the server already, in a hidden file, and that file is not there any more. The rest is on this Mac. Save the file again."
	savedHalfUp    = "This save was not finished when the app stopped. A part of it is on the server, in a hidden file, and the rest is on this Mac. \"Save to this Mac\" puts the two together."
	savedNoName    = "The app stopped before this file had its name on the server, and nothing shows whether the program had written all of it. \"Save to this Mac\" gives you the file. Check it, and copy it to the volume again."
)

// front is the hidden file of one save. What has no other word is guarded by
// SpoolEntry.mu.
type front struct {
	ino    atomic.Uint64 // 0: not made yet. It is set once, with step held
	moved  []spoolExtent
	away   []spoolExtent // of moved: the blocks here are freed, or a start found them so
	freed  bool          // blocks of moved are freed, or can be: the record says so first
	placed bool          // it has the name of the save, or gets it now
	ahead  bool          // a piece went up because the save seemed to have ended (front_early.go)
	again  int64         // bytes that were moved, and then written again

	// While a piece goes up: what it is, and what WRITEs changed of it.
	sending []spoolExtent
	changed []spoolExtent

	step sync.Mutex     // one piece at a time; before SpoolEntry.mu
	w    drainWriteFile // guarded by step

	readMu  sync.Mutex
	r       drainReadFile
	reading atomic.Int32

	idle atomic.Pointer[time.Timer] // closes w and r
}

// newFront is the front that a record names. Only the front is proven to have what it
// moved (loadFront), so all of that is away.
func newFront(ino uint64, moved []spoolExtent, placed bool) *front {
	f := &front{moved: moved, away: moved, freed: len(moved) != 0, placed: placed}
	f.ino.Store(ino)
	return f
}

// frontWork is what the store knows of all fronts.
type frontWork struct {
	whole   nameCounts // local copies that an upload reads from the start to the end now
	drainer atomic.Pointer[Drainer]
	wake    chan struct{}
	busy    sync.Map // local copies whose front is made or written at this moment
	sweep   sideJob
	dirty   atomic.Bool               // a front can have lost its save
	rate    atomic.Int64              // bytes that a piece brought to the server in a second
	idle    atomic.Int64              // the sweeper's idle time, in ns; 0: no sweeper runs (front_early.go)
	left    atomic.Pointer[time.Time] // the last ordinary unmount (front_early.go)
}

func (s *SpoolStore) wakeFronts() {
	select {
	case s.fronts.wake <- struct{}{}:
	default:
	}
}

// movedLocked returns what is only in the front. The caller holds e.mu.
func (e *SpoolEntry) movedLocked() []spoolExtent {
	if e.front == nil {
		return nil
	}
	return e.front.moved
}

// MovedBytes is how much of the save is only on the server.
func (e *SpoolEntry) MovedBytes() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return extentBytes(e.movedLocked())
}

// ---- a WRITE, a change of the size -----------------------------------------

// needsLocked is the room that a WRITE of [off,end) takes. The caller holds e.mu.
func (e *SpoolEntry) needsLocked(off, end int64) int64 {
	from, to := blocksAround(off, end) // one byte gives its whole block back to the file
	return max(0, end-e.writtenEnd) + sharedBytes(e.freed, from, to)
}

// changesLocked runs before bytes of [off,end) change. The caller holds e.mu.
func (e *SpoolEntry) changesLocked(off, end int64) {
	if f := e.front; f != nil && sharedBytes(f.sending, off, end) != 0 {
		f.changed = addExtent(f.changed, off, end)
	}
}

// writtenLocked: the local copy has the bytes of [off,end) now. The caller holds e.mu, and
// has taken their room.
func (e *SpoolEntry) writtenLocked(off, end int64) {
	from, to := blocksAround(off, end)
	if n := sharedBytes(e.freed, from, to); n != 0 {
		e.freed = cutExtent(e.freed, from, to)
		e.store.changeLocal(e.spoolFile, -n)
	}
	if e.front != nil {
		e.front.again += sharedBytes(e.front.moved, off, end)
		e.front.moved = cutExtent(e.front.moved, off, end)
		e.front.away = cutExtent(e.front.away, off, end)
		if e.front.ahead {
			// That silence was a pause. The program pauses again, so the next one must be
			// longer before bytes go up for it (quietTime): each time costs a small piece.
			e.front.ahead = false
			e.wrongEnds++
		}
	}
}

// tooManyPartsLocked: a WRITE of [off,end) would split a moved range, and there are as
// many as a record can hold. The mover closes gaps first.
func (e *SpoolEntry) tooManyPartsLocked(off, end int64) bool {
	f := e.front
	return f != nil && len(f.moved) >= frontMaxParts && len(cutExtent(f.moved, off, end)) > len(f.moved)
}

// stretchLocked makes the save longer without taking room: what is added has no block, and
// a WRITE into it takes its room then. The caller holds e.mu.
func (e *SpoolEntry) stretchLocked(size int64) error {
	if err := e.file.Truncate(size); err != nil {
		return err
	}
	// The part of the first block that lies behind the old end counts as taken.
	added := blocksIn([]spoolExtent{{e.writtenEnd, size}})
	n := extentBytes(added)
	e.store.stretchLocal(e.spoolFile, n)
	e.store.used.Add(size - e.writtenEnd - n)
	e.freed = addExtents(e.freed, added)
	e.setEndLocked(size)
	return nil
}

// cutLocked: the save ends at size now. It returns the room that this gives back. The
// caller holds e.mu.
func (e *SpoolEntry) cutLocked(size int64) int64 {
	from, to := blocksAround(size, e.writtenEnd)
	none := sharedBytes(e.freed, from, to)
	if none != 0 {
		e.freed = cutExtent(e.freed, from, to)
		e.store.changeLocal(e.spoolFile, -none)
	}
	if e.front != nil {
		e.changesLocked(size, e.writtenEnd)
		e.front.moved = cutExtent(e.front.moved, size, e.writtenEnd)
		e.front.away = cutExtent(e.front.away, size, e.writtenEnd)
	}
	return e.writtenEnd - size - none
}

// ---- reads -----------------------------------------------------------------

// errFrontBusy: the server did not give the bytes in time.
var errFrontBusy = fmt.Errorf("spool: this part of the save is on the server only, and the server does not answer: %w", errFUSETimeout)

// frontReads bounds the reads of one front that hang on a dead link.
const frontReads = 16

// readFront reads moved bytes. It holds no lock of the entry: this can be a call over the
// link.
func (e *SpoolEntry) readFront(p []byte, off int64) (int, error) {
	d := e.store.fronts.drainer.Load()
	f := e.frontNow()
	if d == nil || f == nil {
		return 0, errFrontBusy
	}
	if f.reading.Add(1) > frontReads {
		f.reading.Add(-1)
		return 0, errFrontBusy
	}
	type answer struct {
		n   int
		err error
	}
	buf, done := make([]byte, len(p)), make(chan answer, 1)
	go func() {
		defer f.reading.Add(-1)
		defer f.inUse()
		n, err := d.readFrontOnce(e, f, buf, off, false)
		if err != nil || n != len(buf) { // the descriptor can be of a helper that is gone
			n, err = d.readFrontOnce(e, f, buf, off, true)
		}
		if err == nil && n != len(buf) {
			err = io.ErrUnexpectedEOF
		}
		done <- answer{n, err}
	}()
	timer := time.NewTimer(frontReadPatience)
	defer timer.Stop()
	select {
	case a := <-done:
		if a.err != nil {
			if e.retired.Load() {
				return 0, pin.ErrSpoolDrained // the file has its name: open it there
			}
			jmlog.Warn("spool: a read of the part of a save that is on the server failed; the program tries again", "path", e.NFSPath(), "off", off, "error", a.err.Error())
			return 0, fmt.Errorf("%w (%w)", errFrontBusy, a.err)
		}
		return copy(p, buf), nil
	case <-timer.C:
		return 0, errFrontBusy
	}
}

func (e *SpoolEntry) frontNow() *front {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.front
}

func (d *Drainer) readFrontOnce(e *SpoolEntry, f *front, p []byte, off int64, fresh bool) (int, error) {
	f.readMu.Lock()
	r := f.r
	if fresh || r == nil {
		if r != nil {
			_ = r.Close()
			f.r = nil
		}
		rt := d.nsRoute()
		name, err := d.whereFront(rt, e, f)
		if err != nil {
			f.readMu.Unlock()
			return 0, err
		}
		if r, err = d.nsOpenRead(rt, name); err != nil {
			f.readMu.Unlock()
			return 0, err
		}
		if fi, err := r.Stat(); err != nil || inodeOnVolume(fi) != f.ino.Load() {
			_ = r.Close()
			f.readMu.Unlock()
			return 0, errors.Join(err, errFrontGone)
		}
		f.r = r
	}
	f.readMu.Unlock()
	n, err := r.ReadAt(p, off)
	if errors.Is(err, io.EOF) && n == len(p) {
		err = nil
	}
	return n, err
}

// errFrontGone: the server answered, and the front is not where it can be.
var errFrontGone = errors.New("the hidden file with a part of the save is not on the server any more")

// whereFront finds the front on the server: at its own name, in the folder of the save,
// which another Mac can have renamed, or at the name of the save.
func (d *Drainer) whereFront(rt drainRoute, e *SpoolEntry, f *front) (string, error) {
	rec, found, err := d.spool.meta.Front(e.spoolFile)
	if err != nil {
		return "", err
	}
	if !found {
		return "", errFrontGone
	}
	dest := d.destOf(e.NFSPath())
	own := d.destOf(rec.Stage)
	ino := f.ino.Load()
	for _, name := range []string{own, siblingOf(dest, own), dest} {
		st, err := d.nsLstatUnix(rt, name)
		if err == nil && uint64(st.Ino) == ino { //nolint:unconvert // int types differ on Darwin
			return name, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.ENOTDIR) {
			return "", err
		}
	}
	return d.frontWithFolder(rt, e, own, ino)
}

// ---- after a start ---------------------------------------------------------

// loadFront gives e the front that its local copy and the database name. f is the open
// local copy and rec its record. The entry is not published yet.
func (e *SpoolEntry) loadFront(f *os.File, rec *spoolRecord) error {
	row, found, err := e.store.meta.Front(e.spoolFile)
	if err != nil {
		return err
	}
	if !found && len(rec.Moved) == 0 {
		return nil
	}
	ino, same := frontNumber(row, rec)
	if !found || !same {
		return errors.New("its local copy names another hidden file than the database")
	}
	e.front = newFront(ino, rec.Moved, row.Placed)
	// A stop can come between the record and the end of the freeing.
	if _, err := punchBlocks(f, blocksIn(rec.Moved)); err != nil {
		jmlog.Warn("spool: the blocks of a part that is on the server stay taken", "path", e.nfsPath, "error", err.Error())
	}
	e.freed = holesOf(f, rec.Size)
	e.store.openLocal(e.spoolFile, extentBytes(e.freed))
	return nil
}

// frontNumber is the number of the front that row and the record of the local copy name.
// false: they name two. The database can have lost the number with the power, and the
// record has it as soon as anything is in the front.
func frontNumber(row metadata.SpoolFront, rec *spoolRecord) (uint64, bool) {
	if row.Ino == 0 {
		return rec.Front, true
	}
	return row.Ino, len(rec.Moved) == 0 || row.Ino == rec.Front
}

// knowFreed finds the blocks that the local copy of row does not have.
func (s *SpoolStore) knowFreed(row *metadata.SpoolRow) {
	if f, err := os.Open(row.SpoolFile); err == nil {
		s.openLocal(row.SpoolFile, extentBytes(holesOf(f, row.Size)))
		_ = f.Close()
	}
}

// frontProof checks a closed save whose first part is on the server. Its row has no
// checksum of the bytes: the proof is the record of its local copy (reopenSave). It
// returns nil and no error for a save without a front.
func (s *SpoolStore) frontProof(r *metadata.SpoolRow) (*SpoolEntry, error) {
	if _, found, err := s.meta.Front(r.SpoolFile); err != nil || !found {
		return nil, err
	}
	f, err := os.OpenFile(r.SpoolFile, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	rec, _, open, err := readSpoolRecord(f)
	if err != nil {
		return nil, fmt.Errorf("the record of its local copy: %w", err)
	}
	if hasLostSign(f) || rec.Size != r.Size || fi.Size() != r.Size || open && rec.Flags&(recordClosed|recordAsked) == 0 {
		return nil, fmt.Errorf("its local copy (%d bytes, %d in the record) is not what the row says (%d)", fi.Size(), rec.Size, r.Size)
	}
	if rec.Boot != bootID() {
		if err := verifyFresh(f, rec); err != nil {
			return nil, err
		}
	}
	e := &SpoolEntry{id: r.ID, nfsPath: r.NFSPath, spoolFile: r.SpoolFile, store: s, closed: true, contiguousEnd: r.Size}
	e.setEndLocked(r.Size)
	e.cohortID.Store(r.ID)
	if err := e.loadFront(f, rec); err != nil {
		return nil, err
	}
	return e, nil
}

// withFront returns the entry that has the front of the claimed row, or nil when it has
// none. A row that waits again after a failure is not in the index. errSaveChanged: the
// save goes on under another number, or it is gone. Its local copy is not this row's any
// more, and frontProof would free blocks that a WRITE has filled since.
func (s *SpoolStore) withFront(row *metadata.SpoolRow) (*SpoolEntry, error) {
	if e, ok := s.index.Lookup(row.NFSPath); ok && e.ID() == row.ID {
		if e.frontNow() == nil {
			return nil, nil
		}
		return e, nil
	}
	if row.PunchedEnd == 0 {
		return nil, nil
	}
	if now, err := s.meta.Get(row.ID); errors.Is(err, sql.ErrNoRows) || err == nil && now.DrainState != metadata.DrainDraining {
		return nil, errSaveChanged
	} else if err != nil {
		return nil, err
	}
	s.stretchLocal(row.SpoolFile, 0) // the room has it, also when none of it was freed yet
	return s.frontProof(row)
}

// ---- the end of a front ----------------------------------------------------

// frontEnded: the save is gone from this Mac, or its front has the name for good.
func (s *SpoolStore) frontEnded(file string) {
	s.forgetLocal(file)
	if _, found, err := s.meta.Front(file); err == nil && !found {
		return
	}
	s.fronts.dirty.Store(true)
	s.signalReady()
}

// inUse closes the open files of the front when nothing used them for a while. So a save
// that ends in any way leaves none behind.
func (f *front) inUse() {
	if t := f.idle.Load(); t != nil {
		t.Reset(frontIdleClose)
		return
	}
	if t := time.AfterFunc(frontIdleClose, f.closeFiles); !f.idle.CompareAndSwap(nil, t) {
		t.Stop()
	}
}

func (f *front) closeFiles() {
	f.step.Lock()
	if f.w != nil {
		_ = f.w.Close()
		f.w = nil
	}
	f.step.Unlock()
	f.readMu.Lock()
	defer f.readMu.Unlock()
	if f.r != nil {
		_ = f.r.Close()
		f.r = nil
	}
}

// largestFirst sorts the saves that can move.
func largestFirst(saves []*SpoolEntry, bytes map[*SpoolEntry]int64) {
	slices.SortFunc(saves, func(a, b *SpoolEntry) int {
		switch {
		case bytes[a] > bytes[b]:
			return -1
		case bytes[a] < bytes[b]:
			return 1
		}
		return 0
	})
}
