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

const jmOwnRunsMax = 4096

// JMFileState is one state of a file, in nanoseconds.
type JMFileState struct{ Mtime, Ctime int64 }

// JMOwnRun is the changes of one file that this process made without a gap.
type JMOwnRun struct {
	ID         uint64 // of this run, never 0; the numbers of one process go up
	Born       bool   // it began when this process made the file: Start says nothing
	Start, End JMFileState
	used       uint64
}

type jmOwnRuns struct {
	sync.Mutex
	files map[Ino]*JMOwnRun
	last  uint64
	clock uint64
}

func jmStateOf(a *Attr) JMFileState {
	return JMFileState{Mtime: a.Mtime*1e9 + int64(a.Mtimensec), Ctime: a.Ctime*1e9 + int64(a.Ctimensec)}
}

// note records a change that is on the server: from the state before, which its
// transaction has read (nil: it made the file), to the state after it. It is called
// inside the transaction, which holds the lock of the file: parts of one file are
// committed at the same time, and their notes must come in the order of the server.
func (r *jmOwnRuns) note(inode Ino, before, after *Attr) {
	r.Lock()
	defer r.Unlock()
	if r.files == nil {
		r.files = make(map[Ino]*JMOwnRun)
	}
	run := r.files[inode]
	if before == nil || run == nil || run.End != jmStateOf(before) {
		r.last++
		run = &JMOwnRun{ID: r.last, Born: before == nil}
		if before != nil {
			run.Start = jmStateOf(before)
		}
		r.files[inode] = run
	}
	r.clock++
	run.End, run.used = jmStateOf(after), r.clock
	if len(r.files) > jmOwnRunsMax {
		// The half that was not used for the longest time goes.
		for ino, old := range r.files {
			if old.used+jmOwnRunsMax/2 < r.clock {
				delete(r.files, ino)
			}
		}
	}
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
