/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package meta

import (
	"sync"
)

// WHAT ONLY THIS PROCESS CHANGED (patch 0056).
//
// Who writes inside a file wants to know whether somebody else changed it in
// between. The date does not tell: each commit sets the date of its own bytes,
// and hides the one that was there before.
//
// The transaction of a change has read the attributes that it replaces, and Redis
// refuses it when they moved meanwhile. So each change of this process knows
// exactly which state came before it. Changes that follow each other without a gap
// are a run: what the file had at its start, and what it has at its end. When
// another client changes the file, the next change of this process begins a new
// run, with the state that the other client left as its start.
//
// A state is the date of the bytes and the date of the attributes (mtime and ctime),
// each to the nanosecond. Every change of the bytes sets the second one, from the
// clock of its client.
//
// Only the last jmOwnRunsMax files are kept. A file that is not here, and a change
// that is not noted, makes a run look shorter than it is. It never makes one longer.

const (
	jmOwnRunsMax     = 4096
	jmSeenHistoryMax = 8
	jmCtimeConflict  = -1
)

// JMFileState is one state of a file, in nanoseconds.
type JMFileState struct{ Mtime, Ctime int64 }

// JMOwnRun is the changes of one file that this process made without a gap.
type JMOwnRun struct {
	ID         uint64 // of this run, never 0; the numbers of one process go up
	Born       bool   // it began when this process made the file: Start says nothing
	Seen       bool   // Start matches the exact (Mtime, Ctime) this process saw when opening/listing the file (patch 0060)
	Start, End JMFileState
	used       uint64
}

type jmSeenState struct {
	state       JMFileState
	conflict    bool // true when another Ctime was observed under state.Mtime
	history     [jmSeenHistoryMax]JMFileState
	histLen     uint8
	histNext    uint8
	hasOwn      bool
	hasOwnStart bool
	ownStart    JMFileState
	ownEnd      JMFileState
	used        uint64
}

// recordHistory checks whether mtime was previously seen under a different ctime.
// If so, it marks that mtime conflicted (Ctime == jmCtimeConflict) and returns true.
// Otherwise it records (mtime, ctime) in the bounded inline history and returns false.
func (s *jmSeenState) recordHistory(st JMFileState) bool {
	for i := uint8(0); i < s.histLen; i++ {
		if s.history[i].Mtime == st.Mtime {
			if s.history[i].Ctime == jmCtimeConflict || s.history[i].Ctime != st.Ctime {
				s.history[i].Ctime = jmCtimeConflict
				return true
			}
			return false
		}
	}
	if s.histLen < jmSeenHistoryMax {
		s.history[s.histLen] = st
		s.histLen++
	} else {
		// Preserve conflicted slots over clean ones when rotating the ring.
		idx := s.histNext
		for step := uint8(0); step < jmSeenHistoryMax; step++ {
			cand := (s.histNext + step) % jmSeenHistoryMax
			if s.history[cand].Ctime != jmCtimeConflict {
				idx = cand
				break
			}
		}
		s.history[idx] = st
		s.histNext = (idx + 1) % jmSeenHistoryMax
	}
	return false
}

// setOwnHistory records our own committed state for its mtime while keeping history
// of prior mtimes (so a teammate bouncing back to an earlier mtime is still caught).
func (s *jmSeenState) setOwnHistory(st JMFileState) {
	for i := uint8(0); i < s.histLen; i++ {
		if s.history[i].Mtime == st.Mtime {
			s.history[i].Ctime = st.Ctime
			return
		}
	}
	s.recordHistory(st)
}

func (s *jmSeenState) hasConflict() bool {
	if s.conflict {
		return true
	}
	for i := uint8(0); i < s.histLen; i++ {
		if s.history[i].Ctime == jmCtimeConflict {
			return true
		}
	}
	return false
}

type jmOwnRuns struct {
	sync.Mutex
	files map[Ino]*JMOwnRun
	last  uint64
	clock uint64

	// seenMu protects seen and seenClock independently of the embedded Mutex so
	// read-path observations (see) never block on write-path notes (note).
	// Lock order when both are held (in note): Mutex -> seenMu.
	seenMu    sync.Mutex
	seen      map[Ino]*jmSeenState
	seenClock uint64
}

func jmStateOf(a *Attr) JMFileState {
	return JMFileState{Mtime: a.Mtime*1e9 + int64(a.Mtimensec), Ctime: a.Ctime*1e9 + int64(a.Ctimensec)}
}

// evictSeenLocked bounds r.seen to jmOwnRunsMax, evicting clean entries before
// entries that have latched a same-mtime conflict.
func (r *jmOwnRuns) evictSeenLocked() {
	if len(r.seen) <= jmOwnRunsMax {
		return
	}
	for ino, old := range r.seen {
		if !old.hasConflict() && old.used+jmOwnRunsMax/2 < r.seenClock {
			delete(r.seen, ino)
		}
	}
	if len(r.seen) > jmOwnRunsMax {
		for ino, old := range r.seen {
			if old.used+jmOwnRunsMax/2 < r.seenClock {
				delete(r.seen, ino)
			}
		}
	}
}

// see records the (Mtime, Ctime) of a regular file that this process read from Redis
// when opening, stating, looking up, or listing it (patch 0060). If a different Ctime
// is observed under an already-seen Mtime (directly or after an mtime bounce, excluding
// this process's own current run), conflict is latched so the first write cannot claim Seen.
func (r *jmOwnRuns) see(inode Ino, attr *Attr) {
	if inode == 0 || attr == nil || attr.Typ != TypeFile {
		return
	}
	st := jmStateOf(attr)
	r.seenMu.Lock()
	defer r.seenMu.Unlock()
	if r.seen == nil {
		r.seen = make(map[Ino]*jmSeenState)
	}
	r.seenClock++
	prev := r.seen[inode]
	if prev != nil && prev.hasOwn && (prev.ownEnd == st || (prev.hasOwnStart && prev.ownStart == st)) {
		prev.used = r.seenClock
		return
	}
	switch {
	case prev == nil:
		s := &jmSeenState{state: st, used: r.seenClock}
		s.recordHistory(st)
		r.seen[inode] = s
	case prev.state == st:
		prev.used = r.seenClock
	case prev.state.Mtime == st.Mtime:
		// Another Ctime under the exact same Mtime: keep the earlier state and mark
		// conflict so the first write fails safe.
		prev.recordHistory(st)
		prev.conflict = true
		prev.used = r.seenClock
	default:
		if prev.hasOwn && prev.ownEnd == prev.state && st.Ctime < prev.state.Ctime {
			// Stale concurrent read from before our own run: ignore.
			prev.used = r.seenClock
			return
		}
		// Preserve prior mtime history so bouncing M1 -> M2 -> M1 with a new Ctime
		// still latches conflict.
		conflicted := prev.recordHistory(st)
		prev.state = st
		prev.conflict = conflicted
		prev.used = r.seenClock
	}
	r.evictSeenLocked()
}

// note records a change that is on the server: from the state before, which its
// transaction has read (nil: it made the file), to the state after it. It is called
// inside the transaction, which holds the lock of the file: parts of one file are
// committed at the same time, and their notes must come in the order of the server.
func (r *jmOwnRuns) note(inode Ino, before, after *Attr) {
	r.Lock()
	defer r.Unlock()
	r.seenMu.Lock()
	defer r.seenMu.Unlock()
	if r.files == nil {
		r.files = make(map[Ino]*JMOwnRun)
	}
	if r.seen == nil {
		r.seen = make(map[Ino]*jmSeenState)
	}
	prevRun := r.files[inode]
	run := prevRun
	if before == nil || run == nil || run.End != jmStateOf(before) {
		r.last++
		run = &JMOwnRun{ID: r.last, Born: before == nil}
		if before != nil {
			b := jmStateOf(before)
			run.Start = b
			// Even if r.seen[inode] was evicted by read traffic, prevRun still remembers
			// what our last run left; a different Ctime under that same Mtime means
			// another client edited the file keeping our Mtime.
			sameMtimeMoved := prevRun != nil && prevRun.End.Mtime == b.Mtime && prevRun.End.Ctime != b.Ctime
			if s := r.seen[inode]; !sameMtimeMoved && s != nil && !s.conflict && s.state == b {
				run.Seen = true
			}
		}
		r.files[inode] = run
	}
	r.clock++
	r.seenClock++
	afterState := jmStateOf(after)
	run.End, run.used = afterState, r.clock
	s := r.seen[inode]
	if s == nil {
		s = &jmSeenState{}
		r.seen[inode] = s
	}
	s.state = afterState
	s.conflict = false
	s.hasOwn = true
	s.hasOwnStart = !run.Born
	s.ownStart = run.Start
	s.ownEnd = afterState
	s.used = r.seenClock
	s.setOwnHistory(afterState)
	if len(r.files) > jmOwnRunsMax {
		// The half that was not used for the longest time goes.
		for ino, old := range r.files {
			if old.used+jmOwnRunsMax/2 < r.clock {
				delete(r.files, ino)
			}
		}
	}
	r.evictSeenLocked()
}

func (r *jmOwnRuns) of(inode Ino) (JMOwnRun, bool) {
	r.Lock()
	defer r.Unlock()
	run := r.files[inode]
	if run == nil {
		return JMOwnRun{}, false
	}
	return *run, true
}
