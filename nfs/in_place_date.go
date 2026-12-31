package nfs

import (
	"sync"
	"sync/atomic"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE DATE OF A FILE THAT IS WRITTEN IN PLACE, on the server at once.
//
// JuiceFS gives each change a date of its own, and the row has the last one, to the
// nanosecond. What a client hears (shown) can be an older one for a while, as for a
// save that is still local (SpoolEntry.ShownDate):
//
//   - macOS takes a date that it did not expect for a change by somebody else. Before it
//     answers `ls` it writes out all that it holds of the file, and it forgets what it
//     has read. On a slow link `ls` beside a long write took 15 s. It expects a new date
//     only in the answer to a WRITE that names the one before (nfslib.DateTeller).
//   - The program remembers the date that it sees when it closes its file, and says
//     "changed by another application" when it finds another one later.
//
// THE RULES.
//
//  1. A teammate's change is never hidden. "Before" tells macOS to keep its bytes of the
//     file, so it is named only when the juicefs that wrote knows that nobody else
//     changed the file since the state that this client heard of (own_run.go). When that
//     is not proven, the date moves as if somebody else had changed the file.
//  2. While WRITEs wait in the line, the date moves once a second at most, and only in
//     such an answer. A COMMIT in the middle moves nothing.
//  3. The answer to the last WRITE brings the server's date. When it could not (a later
//     question was answered before), the COMMIT does.
//  4. A client that sends no COMMIT hears it quietFor after the last change.

const (
	// inPlaceDatesMax bounds the files. One that is dropped shows the date of its row,
	// and the next change of it is not proven to be the only one.
	inPlaceDatesMax = 1024
	// lateChange is how long a change of a teammate can be on its way to this Mac. An
	// older one was heard, or never will be.
	lateChange = 10 * time.Minute
	// quietFor: after this time without a change the server's date shows in any case.
	quietFor = 2 * time.Second
)

// inPlaceDate is one file. shown and at are equal when no date waits.
type inPlaceDate struct {
	shown       time.Time // what clients hear
	shownCtime  time.Time // ctime held alongside shown while waiting (zero = use live row)
	at          time.Time // the server's, of the last change here: the date of the row
	from        time.Time // the date of the row before that change
	before      time.Time // the bytes under this date and this client's own are those of shown
	beforeCtime time.Time // ctime paired with before in WCC pre_op_attr
	size        int64     // of the file then
	own         bool      // this holds for the date that waits too
	run         ownRun    // the changes up to at; the zero value: not known
	moved       time.Time // when shown moved last
	ended       time.Time // when the last change ended
}

func (f *inPlaceDate) waits() bool { return !f.shown.Equal(f.at) }

// show ends the wait. before: the date that the client may take the new one for its own
// after, or none.
func (f *inPlaceDate) show(before, beforeCtime time.Time) {
	f.shown, f.shownCtime, f.before, f.beforeCtime, f.moved = f.at, time.Time{}, before, beforeCtime, time.Now()
}

type inPlaceDates struct {
	any   atomic.Bool
	mu    sync.Mutex
	files map[uint64]*inPlaceDate // by the inode of the row
}

// changed takes note of a change that the server dated at and that began at from, before
// its row is published. row is the one before it. The caller owns the name. published
// ends it: ok says that the row has the date. theirs: somebody else can have changed the
// file since clients heard its date, and they are not told to keep anything of it.
func (d *inPlaceDates) changed(row *metadata.Entry, at, from time.Time, run ownRun, cut bool) (published func(ok bool), theirs bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	f := d.files[row.Inode]
	heard := row.NFSMtime()
	heardCtime := row.FileInfo().ChangeTime()
	known := f != nil && row.Mtime.Equal(f.at) && heard.Equal(f.at) // clients heard no other date meanwhile
	if !known {
		if len(d.files) >= inPlaceDatesMax || d.files == nil {
			d.files = make(map[uint64]*inPlaceDate)
		}
		f = &inPlaceDate{shown: heard, shownCtime: heardCtime, at: heard}
		d.files[row.Inode] = f
		d.any.Store(true)
	} else if !f.waits() {
		f.shownCtime = heardCtime
	}
	own := run.born || run.sameAs(f.run) || run.known() && f.run.known() && run.start == f.run.end
	still := own
	switch {
	case own:
	case !run.known(): // as if nobody could say: the date moves once a second
		still = time.Since(f.moved) < dateEvery
	case f.run.known():
	default:
		// The first change here. The file had the date that clients know. Either juicefs
		// proved the exact (mtime, ctime) seen when opening/listing matches what the
		// first transaction replaced (patch 0060), or its last change is old enough that
		// waiting for the end of the write hides nothing new.
		still = row.MtimeNsecKnown && heard.UnixNano() == run.start.mtime &&
			(run.seen || from.Sub(time.Unix(0, run.start.ctime)) > lateChange)
	}
	if !f.waits() {
		f.size, f.own = row.Size, true
	}
	f.own = f.own && own
	f.from, f.at, f.run, f.ended = row.Mtime, at, run, time.Now()
	return func(ok bool) {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.files[row.Inode] != f {
			return
		}
		f.ended = time.Now()
		if f.at.Equal(at) {
			// The row has the new date. From here on the one before it can only be somebody
			// else's: a tool of a teammate gives the file the date that it read before our write.
			f.from = time.Time{}
		}
		switch {
		case !ok:
			delete(d.files, row.Inode)
		case cut || !still:
			f.show(time.Time{}, time.Time{})
		}
	}, run.known() && !still
}

// ofLocked is the file of row, when row has the date that is noted here. A date that came
// another way (a teammate's change, a program that set one) shows at once.
func (d *inPlaceDates) ofLocked(row *metadata.Entry) *inPlaceDate {
	f := d.files[row.Inode]
	if f == nil || !row.Mtime.Equal(f.at) && !row.Mtime.Equal(f.from) {
		return nil
	}
	return f
}

// forget ends the wait for a file: a program sets its date.
func (d *inPlaceDates) forget(inode uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.files, inode)
}

// shownDate is the date of row that clients hear.
func (h *JuiceMountHandler) shownDate(row *metadata.Entry) time.Time {
	mt, _, _ := h.shownDates(row)
	return mt
}

// shownDates returns the (mtime, ctime) clients hear for row, and whether
// inPlaceDates is actively holding them still during an in-place write burst.
func (h *JuiceMountHandler) shownDates(row *metadata.Entry) (mtime, ctime time.Time, frozen bool) {
	d := &h.inPlaceDates
	if !d.any.Load() || row.IsDir {
		return row.NFSMtime(), row.NFSCtime(), false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	f := d.ofLocked(row)
	if f == nil || !f.waits() {
		return row.NFSMtime(), row.NFSCtime(), false
	}
	if row.Mtime.Equal(f.at) && time.Since(f.ended) > quietFor && !h.writeTurns.busy(row.Path) {
		f.show(time.Time{}, time.Time{}) // no COMMIT came
		return row.NFSMtime(), row.NFSCtime(), false
	}
	ct := f.shownCtime
	if ct.IsZero() {
		ct = f.shown
	}
	return f.shown, ct, true
}

// TellDate implements internal/nfs.DateTeller.
func (jfs *juiceFS) TellDate(filename string, durable bool, newest func() bool) (before nfslib.Heard, now time.Time) {
	h := jfs.handler
	d, name := &h.inPlaceDates, cleanNamespaceName(filename)
	if !d.any.Load() {
		return before, now
	}
	row := h.store.LookupByPath(name)
	if row == nil || row.IsDir {
		return before, now
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	f := d.ofLocked(row)
	if f == nil || !row.Mtime.Equal(f.at) {
		return before, now
	}
	if f.waits() {
		more := h.writeTurns.writeWaits(name)
		switch {
		case f.own && (!more || time.Since(f.moved) >= dateEvery) && newest():
			f.show(f.shown, f.shownCtime)
		case durable && !more:
			f.show(time.Time{}, time.Time{}) // the end of a save, as a COMMIT
		}
	}
	if f.waits() || f.before.IsZero() {
		return before, now
	}
	return nfslib.Heard{Size: f.size, Date: f.before, Ctime: f.beforeCtime}, f.shown
}

// endInPlaceDate: a COMMIT can be the end of a save, and the program remembers the date
// that it sees then. While WRITEs wait in the line, it is in the middle.
func (h *JuiceMountHandler) endInPlaceDate(name string) {
	d := &h.inPlaceDates
	if !d.any.Load() || h.writeTurns.writeWaits(name) {
		return
	}
	row := h.store.LookupByPath(name)
	if row == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if f := d.ofLocked(row); f != nil && row.Mtime.Equal(f.at) && f.waits() {
		f.show(time.Time{}, time.Time{})
	}
}
