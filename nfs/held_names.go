package nfs

import (
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// What a folder shows for a save that is set aside.
//
// Nothing uploads such a save by itself, and nobody may read its local copy as
// if it was complete. So its name shows what the server has: the older version
// that the save was meant to replace, or no entry at all. Programs get the
// server's bytes, or "no such file"; both are true. The save itself is in the
// menu, with its name and size. The name is free again: a program can save to
// it, rename it and delete it, and none of that touches the local copy.
//
// A name waits here until the server was asked once. Right after a start, or after the
// save was set aside, that takes a moment: a program that opens the file waits for it
// (awaitShown). Later, and offline, a name that the server may have answers with an I/O
// error. A name that only this Mac made is gone from its folder at once.
//
// The server's file can be half old and half new, when an upload stopped while
// it rewrote that file. Such a file does not open, whatever its name is
// (half_written.go).

// shownNames is the list of names to correct.
type shownNames struct {
	mu   sync.Mutex
	rows map[string]int64     // name -> newest row that was set aside
	from map[string]time.Time // since when the name waits
	// waiting counts the READs in awaitShown. Each keeps one of the service's places
	// for READs while it waits (internal/nfs: 128 for the whole volume).
	waiting atomic.Int32
}

func (n *shownNames) add(name string, id int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.rows == nil {
		n.rows, n.from = make(map[string]int64), make(map[string]time.Time)
	}
	if n.rows[name] < id {
		n.rows[name], n.from[name] = id, time.Now()
	}
}

func (n *shownNames) drop(name string, id int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.rows[name] == id {
		delete(n.rows, name)
		delete(n.from, name)
	}
}

// soon reports that the server is asked about name now, or in a moment.
func (n *shownNames) soon(name string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	from, ok := n.from[name]
	return ok && time.Since(from) < shownSoon
}

// move follows a folder that was renamed on the server.
func (n *shownNames) move(oldDir, newDir string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for name, id := range n.rows {
		if strings.HasPrefix(name, oldDir+"/") {
			now := newDir + strings.TrimPrefix(name, oldDir)
			n.rows[now], n.from[now] = id, n.from[name]
			delete(n.rows, name)
			delete(n.from, name)
		}
	}
}

func (n *shownNames) list() map[string]int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make(map[string]int64, len(n.rows))
	for name, id := range n.rows {
		out[name] = id
	}
	return out
}

func (n *shownNames) has(name string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	_, ok := n.rows[name]
	return ok
}

func (n *shownNames) empty() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.rows) == 0
}

const (
	shownWait = 2 * time.Second  // how long one call waits for the server's answer
	shownSoon = 20 * time.Second // how long a program is told to come again
	// shownWaiters is how many READs wait at once. The next ones are told to come again
	// at once: with all places taken, a READ of any other file was refused for 2 s.
	shownWaiters = 16
)

// awaitShown is for a call that opens name while its reads are blocked. The answer of the
// server is probably on its way: a read waits for it, and a write, which owns the name
// that the answer needs, is told to come again. nil: the name is free.
func (s *SpoolStore) awaitShown(name string, isWrite bool) error {
	waits := false
	defer func() {
		if waits {
			s.namesToShow.waiting.Add(-1)
		}
	}()
	for end := time.Now().Add(shownWait); !pin.IsOffline() && s.namesToShow.soon(name); time.Sleep(20 * time.Millisecond) {
		if isWrite {
			return busyNamespace{msg: "nfs: waiting for server check on " + name} // "try later" for every call that changes something
		}
		if !waits {
			if s.namesToShow.waiting.Add(1) > shownWaiters {
				s.namesToShow.waiting.Add(-1)
				return syscall.EAGAIN // the places are for the other files
			}
			waits = true
		}
		if time.Now().After(end) {
			return syscall.EAGAIN // the same for a READ
		}
		if !s.ReadFault(name) {
			return nil
		}
	}
	if s.ReadFault(name) {
		return syscall.EIO // never serve an older backend image
	}
	return nil
}

// freeName ends the block that row id put on name.
func (s *SpoolStore) freeName(name string, id int64) {
	s.clearReadFault(name, id)
	s.heldFaults.CompareAndDelete(name, id)
}

// releaseHeldNames runs at the end of recovery, before anything is served.
func (s *SpoolStore) releaseHeldNames() {
	owner := s.meta.Owner()
	if owner == nil {
		return // no volume
	}
	s.heldFaults.Range(func(k, v any) bool {
		name, id := k.(string), v.(int64)
		if !s.heldName(name) {
			return true
		}
		s.namesToShow.add(name, id)
		base, _, err := s.meta.DrainBase(id)
		if owner.ClientsKept() && base.Ino != 0 {
			// Its client sends the rest again, and the handle can be the one of the
			// server's file.
			s.endedOver.add(base.Ino, &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale})
		}
		row := owner.LookupByPath(name)
		if row != nil && (row.IsDir || !row.LocalOnly) {
			return true // the server has or had it; it is asked first
		}
		if err != nil || base.Kind != metadata.SpoolBaseAbsent && base.Kind != metadata.SpoolBaseUnknown {
			return true
		}
		if row != nil {
			if err := owner.Delete(name); err != nil {
				log.Printf("spool: %q stays listed until the server answers: %v", name, err)
				return true
			}
		}
		s.freeName(name, id)
		return true
	})
}

// showServerNames makes each waiting name show what the server has. It reports
// whether every name is done.
func (d *Drainer) showServerNames() (done bool) {
	if d.ns == nil || d.onDrainAdmission == nil {
		return true
	}
	done = true
	for name, id := range d.spool.namesToShow.list() {
		select {
		case <-d.stop:
			return true
		default:
		}
		if !d.spool.HasPending(name) {
			op := d.onDrainAdmission(name)
			if op == nil {
				done = false // another operation has the name
				continue
			}
			err := d.ns.settleName(name)
			op.finish(nil)
			if err != nil {
				jmlog.Info("a set-aside name is not corrected yet", "path", name, "error", err.Error())
				done = false
				continue
			}
		} // else a newer save owns the name now
		d.spool.freeName(name, id)
		d.spool.namesToShow.drop(name, id)
	}
	return done
}

// sideJob is work that the dispatcher starts beside itself, one run at a time,
// and starts again later when it did not go through.
type sideJob struct {
	mu      sync.Mutex
	running bool
	tries   int
	next    time.Time
}

// The first repeat comes soon, because most failures at a start are short.
var sideJobWait, sideJobMaxWait = 3 * time.Second, 2 * time.Minute

// runBeside starts work unless it runs already or waits for its next try. Only
// the dispatcher calls it (see awaitShutdown).
func (d *Drainer) runBeside(j *sideJob, work func() (done bool)) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.running || time.Now().Before(j.next) {
		return
	}
	j.running = true
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		done := work()
		j.mu.Lock()
		defer j.mu.Unlock()
		j.running = false
		if done {
			j.tries, j.next = 0, time.Time{}
			return
		}
		wait := min(sideJobWait<<min(j.tries, 10), sideJobMaxWait)
		j.tries++
		j.next = time.Now().Add(wait)
		d.scheduleDelayedWake(wait)
	}()
}
