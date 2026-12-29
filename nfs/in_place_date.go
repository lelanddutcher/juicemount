package nfs

import (
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The date of a file that is written in place, on the server at once.
//
// THE PROBLEM. JuiceFS gives each WRITE a date of its own, and macOS drops the
// pages that it keeps of a file when the date moves. A program that writes for
// minutes would lose them at every WRITE. But the date must be the last one
// when the program closes its file and looks: a later move is "changed by
// another application".
//
// THE RULE. A WRITE keeps the date that the row shows for a second. The end of
// a save shows the server's date: a COMMIT, or a WRITE that is stable at once
// (CommitFile). A program can end a save many times a second (a database), so
// there are inPlaceMoves moves in a row and then one a second. A date that is
// not shown then comes with the feed, as for a client that sends no COMMIT.

// inPlaceMoves: a truncate or the first WRITE of a save, and its end.
const inPlaceMoves = 2

// inPlaceDatesMax bounds the files; past it the feed brings the dates.
const inPlaceDatesMax = 1024

type inPlaceDate struct {
	row  metadata.Entry // as the last WRITE left it
	at   time.Time      // the server's date
	left float64        // moves
	last time.Time      // when left was right
}

type inPlaceDates struct {
	mu    sync.Mutex
	files map[string]*inPlaceDate
}

// take uses one move of f, if it has one.
func (f *inPlaceDate) take(now time.Time) bool {
	f.left = min(inPlaceMoves, f.left+max(0, now.Sub(f.last).Seconds()))
	f.last = now
	if f.left < 1 {
		return false
	}
	f.left--
	return true
}

func (d *inPlaceDates) fileLocked(row *metadata.Entry) *inPlaceDate {
	f := d.files[row.Path]
	if f == nil || f.row.Inode != row.Inode {
		if d.files == nil || len(d.files) >= inPlaceDatesMax {
			d.files = make(map[string]*inPlaceDate)
		}
		f = &inPlaceDate{left: inPlaceMoves, last: time.Now()}
		d.files[row.Path] = f
	}
	return f
}

// shown is the date to show for row after an operation that the server dated at.
func (d *inPlaceDates) shown(row *metadata.Entry, at time.Time, cut bool) time.Time {
	if row == nil {
		return at
	}
	age := at.Sub(row.Mtime)
	if !cut && age > 0 && age < time.Second {
		return row.Mtime
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.fileLocked(row).take(time.Now()) && age > 0 {
		return row.Mtime
	}
	return at
}

// wrote records the row e that an operation with the server's date at has left.
func (d *inPlaceDates) wrote(e *metadata.Entry, at time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	f := d.fileLocked(e)
	f.row, f.at = *e, at
}

// showInPlaceDate shows the server's date of the last in-place WRITE of name.
func (h *JuiceMountHandler) showInPlaceDate(name string) error {
	d := &h.inPlaceDates
	waits := func() bool { // d.mu is held
		f := d.files[name]
		return f != nil && !f.at.Equal(f.row.Mtime)
	}
	d.mu.Lock()
	ok := waits()
	d.mu.Unlock()
	if !ok {
		return nil
	}
	defer h.lockInPlaceMutation(name, true)() // no WRITE may be between its row and its date
	d.mu.Lock()
	if !waits() || !d.files[name].take(time.Now()) {
		d.mu.Unlock()
		return nil
	}
	f := d.files[name]
	row, at := f.row, f.at
	f.row.Mtime = at
	d.mu.Unlock()
	if err := h.store.ShowOwnMtime(&row, at); err != nil {
		return err
	}
	if !h.firstTries.none() {
		if after := h.shownRow(name); after != nil && after.MtimeNsecKnown && after.Mtime.Equal(at) && h.store.SameFile(row.Inode, after.Inode) {
			h.changedHere(name, &row, h.beforeChangeCtime(name, &row), after)
		}
	}
	return nil
}
