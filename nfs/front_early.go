package nfs

import (
	"os"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// UPLOAD EARLY, NAME LATE.
//
// NFS has no "close". A save has ended when nothing came for some seconds after a COMMIT
// (earlyLocked). A program that flushes its file and then computes for a while looks the
// same, and its half file got the name on the server. A teammate saw half a file, and then
// watched it grow.
//
// A large save that has no sign of its end therefore does two things at two times:
//
//	after the usual silence     its bytes go up, into a hidden file beside its name
//	                            (the front of front.go). The save stays open
//	after nameQuiet of silence  it is closed, and the hidden file takes the name in one
//	                            rename. All of it is on the server by then, as a rule
//
// A WRITE in between goes to the local copy, as each WRITE does, and only what it changed
// goes up again. A save with a sign of its end is closed after the usual silence.
//
// The blocks of what went up ahead stay on this Mac while there is room (front.away): the
// program, and any other one here, reads the file from the local disk. When the room gets
// short they are freed, without one byte sent, and the save is one of front.go from then on.
//
// After a stop, the record of the local copy names the hidden file and what it holds, as
// for every front, and the rules of spool_resume.go decide whether the save had ended.
//
// The times here are for a save of which nothing more is known. When the kernel says that
// a program has the file open, the save does not end at all, and when a look saw that the
// program closed it, it ends at once (who_writes.go).

// endSignLocked reports that something besides silence says that the program is done with
// the save, and no byte came since:
//
//	a date         a program sets it after its last byte (Finder, cp -p, rsync)
//	a new name     a program moves its new file into place at the end
//	an unmount     macOS refuses an ordinary one while a file is open
//	its own close  the whole time of nameQuiet passed before (offline, or before a stop)
//
// Not the last block that came half full at a COMMIT, which counts for a small save
// (askedLocked). macOS sends it at a close, and just so at a flush in the middle of a file:
// that is the program which pauses next (a flush after 750,000,000 bytes ends in the
// middle of a block). The caller holds e.mu.
func (e *SpoolEntry) endSignLocked() bool {
	if e.rec.open || len(e.rec.fresh) != 0 || e.parked > 0 {
		return false // bytes came after the last COMMIT, or wait for room
	}
	if e.rec.ownEnd || e.rec.renamed || e.leftCleanlyLocked() {
		return true
	}
	note, noted := e.endedLog().noteOf(e.spoolFile)
	return noted && note.date != 0 && e.rec.has && note.seq == e.rec.seq
}

// leftCleanlyLocked: the volume was unmounted without force after the last byte of the
// save, so its program had closed the file.
func (e *SpoolEntry) leftCleanlyLocked() bool {
	if e.store == nil {
		return false
	}
	left := e.store.fronts.left.Load()
	return left != nil && !e.lastWrite.Load().After(*left)
}

// waitsForNameLocked: the save gets its name on the server only after nameQuiet of
// silence. That is each save that has a hidden file, and each large one that can get one,
// unless it has a sign of its end. The caller holds e.mu.
func (e *SpoolEntry) waitsForNameLocked() bool {
	if e.front == nil && (e.writtenEnd <= largeSaveBytes || e.staysHere != "" || e.canHaveFrontLocked() != "") {
		return false // first, so that a small save pays nothing for this rule
	}
	switch e.whoLocked() {
	case whoOpen:
		return true // a program has it open: no sign says more than that (who_writes.go)
	case whoClosed:
		return false
	}
	return !e.endSignLocked()
}

// nameQuiet is how long such a save must be silent. idle is the sweeper's time (30 s):
// macOS waits up to 30 s before it sends a call again that was told to come later, and a
// program that computes between two parts of its file is often done within that.
func nameQuiet(idle time.Duration) time.Duration { return idle + idle/2 }

// goesAheadLocked: the save waits for its name, and the usual silence is over, so its
// bytes go up now. idle is the sweeper's time. The caller holds e.mu.
func (e *SpoolEntry) goesAheadLocked(idle time.Duration) bool {
	return idle > 0 && e.writtenEnd > largeSaveBytes && !e.lost.some.Load() && e.waitsForNameLocked() &&
		e.silentLocked(e.earlyLocked(idle))
}

// roomShort: the saves that are written need the room that sent blocks take.
func (s *SpoolStore) roomShort() bool {
	ec := s.effectiveCapacity()
	return ec > 0 && (s.StallWaiters() > 0 || ec-s.used.Load() < min(ec/4, frontRoomMax))
}

// keptLocked is what the local copy still has of the bytes that are in the front. The
// caller holds e.mu.
func (e *SpoolEntry) keptLocked() []spoolExtent {
	if e.front == nil {
		return nil
	}
	return cutExtents(e.front.moved, e.front.away)
}

// forgetKeptLocked: a WRITE of [off,end) would split a moved range, and the record of the
// local copy can hold no more ranges (frontMaxParts). When the local copy has kept the bytes
// of that range, its smaller side is forgotten: it goes up again later. So a program that
// changes many small places of a file that went up ahead never waits for the mover. A range
// that is only in the front cannot be forgotten (tooManyPartsLocked). The caller holds e.mu.
func (e *SpoolEntry) forgetKeptLocked(off, end int64) {
	f := e.front
	if f == nil || len(f.moved) < frontMaxParts {
		return
	}
	for _, x := range f.moved {
		if x.start < off && end < x.end {
			if sharedBytes(f.away, x.start, x.end) != 0 {
				return
			}
			from, to := x.start, off
			if x.end-end < off-x.start {
				from, to = end, x.end
			}
			f.moved = cutExtent(f.moved, from, to)
			f.again += to - from // it writes what went up: no more of it while it does (savesToMove)
			return
		}
	}
}

// awayLocked is what a read must take from the front. The caller holds e.mu.
func (e *SpoolEntry) awayLocked() []spoolExtent {
	if e.front == nil {
		return nil
	}
	return e.front.away
}

// freeKept gives the room of kept blocks back when the room is short, and returns how
// much that was. The record names all of front.moved already (settlePiece), so nothing is
// sent or written for it.
func (s *SpoolStore) freeKept() (freed int64) {
	if !s.roomShort() {
		return 0
	}
	for _, e := range s.index.Snapshot() {
		e.mu.Lock()
		if f := e.front; f != nil && !e.retired.Load() && e.staysHere == "" && extentBytes(f.moved) != extentBytes(f.away) {
			if rw, err := os.OpenFile(e.spoolFile, os.O_RDWR, 0); err == nil {
				was := extentBytes(e.freed)
				e.freeMovedLocked(rw)
				_ = rw.Close()
				n := extentBytes(e.freed) - was
				freed += n
				jmlog.Info("spool: the room is short; the part of a save that is on the server already leaves this Mac", "path", e.nfsPath, "bytes", n)
			}
		}
		e.mu.Unlock()
	}
	return freed
}
