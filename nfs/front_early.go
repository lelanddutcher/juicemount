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

// endSignLocked reports that something besides silence says that the program is done with
// the save, and no byte came since: what counts after a crash too (endedBefore), and an
// ordinary unmount, which macOS refuses while a file is open. The caller holds e.mu.
func (e *SpoolEntry) endSignLocked() bool {
	if e.rec.open || len(e.rec.fresh) != 0 || e.parked > 0 {
		return false // bytes came after the last COMMIT, or wait for room
	}
	if e.rec.ends || e.rec.renamed || e.leftCleanlyLocked() {
		return true // its last block came half full; a new name; the volume is gone
	}
	note, noted := e.endedLog().noteOf(e.spoolFile)
	return noted && e.rec.has && note.seq == e.rec.seq // a date after the last byte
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
	if e.endSignLocked() {
		return false
	}
	return e.front != nil || e.writtenEnd > largeSaveBytes && e.staysHere == "" && e.canHaveFrontLocked() == ""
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
