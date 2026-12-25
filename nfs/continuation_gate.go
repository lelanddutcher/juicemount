package nfs

import (
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// One managed server can run 96 WRITEs. Admit at most the other 95 as
// continuation waiters behind an opener; the gate remains handler-global and
// bounded across server generations and direct callers sharing the handler.
const continuationWaiterCap = nfslib.DefaultRPCSemaphoreSize - nfslib.WriteRPCReserve - 1

// continuationGate serializes only qualified per-RPC spool write opens.
// Namespace ownership still decides whether a mutation may run.
type continuationGate struct {
	mu       sync.Mutex
	lanes    map[string]*continuationLane
	waiters  int // without the looks
	looks    int // that wait, in a line or for an operation (AwaitName)
	limit    int // of the waiters; 0: continuationWaiterCap
	inFlight int
	stopping bool
	changed  chan struct{}
}

type continuationLane struct {
	held  bool
	moved time.Time // when the last holder that did its work left, or the first one came
	queue []*continuationWaiter
}

type continuationWaiter struct {
	ready   chan bool
	granted bool
	look    bool
}

func (g *continuationGate) fullLocked() bool {
	limit := g.limit
	if limit == 0 {
		limit = continuationWaiterCap
	}
	return g.waiters >= limit
}

func (g *continuationGate) leftLocked(w *continuationWaiter) {
	if !w.look {
		g.waiters--
	}
}

// lookEnters counts a look that is going to wait, also one that is the first at
// its name. false: enough of them wait.
func (g *continuationGate) lookEnters() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.looks >= lookWaiterCap {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationWaiterCap)
		return false
	}
	g.looks++
	return true
}

func (g *continuationGate) lookLeaves() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.looks--
}

// gateTurn is the turn of one caller at path.
type gateTurn struct {
	gate  *continuationGate
	path  string
	moved time.Time // the patience counts from here
}

func (t gateTurn) done() { t.gate.release(t.path, true) }

// giveUp ends a turn that did nothing. Those behind have waited for the same
// thing, so their wait ends with this one and does not begin again.
func (t gateTurn) giveUp() { t.gate.release(t.path, false) }

func (g *continuationGate) signalLocked() {
	if g.changed != nil {
		close(g.changed)
	}
	g.changed = make(chan struct{})
}

func (g *continuationGate) release(path string, moved bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	lane := g.lanes[path]
	if lane == nil || !lane.held {
		panic("continuation gate: release without holder")
	}
	g.inFlight--
	if len(lane.queue) != 0 && !g.stopping {
		w := lane.queue[0]
		lane.queue = lane.queue[1:]
		if moved {
			lane.moved = time.Now()
		}
		g.leftLocked(w)
		w.granted = true
		w.ready <- true
	} else {
		delete(g.lanes, path)
	}
	g.signalLocked()
}

func (g *continuationGate) acquire(path string, deadline time.Time, onQueued func()) (func(), error) {
	turn, err := g.acquireAs(path, gateWait{deadline: deadline, onQueued: onQueued})
	if err != nil {
		return nil, err
	}
	return turn.done, nil
}

// gateWait says how a caller waits.
type gateWait struct {
	deadline time.Time
	// patience instead of a deadline: the wait ends when the line has not moved
	// for this long.
	patience time.Duration
	look     bool            // goes to the front of the line, not to its end
	gone     <-chan struct{} // the caller's client has left
	onQueued func()          // the caller has to wait
}

func (wait gateWait) left(lane *continuationLane) time.Duration {
	if wait.patience > 0 {
		return wait.patience - time.Since(lane.moved)
	}
	return time.Until(wait.deadline)
}

func (g *continuationGate) acquireAs(path string, wait gateWait) (turn gateTurn, err error) {
	g.mu.Lock()
	if g.stopping || wait.patience <= 0 && time.Until(wait.deadline) <= 0 {
		// Keep the original short-circuit priority: stop wins if both hold.
		if g.stopping {
			metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationStopped)
		} else {
			metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationEntryExpired)
		}
		g.mu.Unlock()
		return turn, errFUSETimeout
	}
	if g.lanes == nil {
		g.lanes = make(map[string]*continuationLane)
	}
	lane := g.lanes[path]
	if lane == nil {
		lane = &continuationLane{held: true, moved: time.Now()}
		g.lanes[path] = lane
		g.inFlight++
		turn = gateTurn{g, path, lane.moved}
		g.mu.Unlock()
		return turn, nil
	}
	if !wait.look && g.fullLocked() {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationWaiterCap)
		g.mu.Unlock()
		return turn, errFUSETimeout
	}
	w := &continuationWaiter{ready: make(chan bool, 1), look: wait.look}
	if wait.look {
		lane.queue = append([]*continuationWaiter{w}, lane.queue...)
	} else {
		lane.queue = append(lane.queue, w)
		g.waiters++
	}
	g.inFlight++
	g.signalLocked()
	left := wait.left(lane)
	g.mu.Unlock()
	if wait.onQueued != nil {
		wait.onQueued()
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	stopped := false
	for waiting := true; waiting; {
		select {
		case ok := <-w.ready:
			if ok && (wait.patience > 0 || time.Until(wait.deadline) > 0) {
				g.mu.Lock()
				turn = gateTurn{g, path, lane.moved}
				g.mu.Unlock()
				return turn, nil
			}
			stopped = !ok // only beginStop sends false
			waiting = false
		case <-wait.gone:
			waiting = false
		case <-timer.C:
			g.mu.Lock()
			left = wait.left(lane)
			g.mu.Unlock()
			timer.Reset(left)
			waiting = left > 0
		}
	}
	g.mu.Lock()
	if w.granted {
		g.mu.Unlock()
		g.release(path, false)
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationQueuedExpired)
		return turn, errFUSETimeout
	}
	for i, queued := range lane.queue {
		if queued == w {
			lane.queue = append(lane.queue[:i], lane.queue[i+1:]...)
			g.leftLocked(w)
			break
		}
	}
	g.inFlight--
	g.signalLocked()
	g.mu.Unlock()
	if stopped {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationStopped)
	} else {
		metrics.Default().IncAdmissionRefusal(metrics.AdmissionContinuationQueuedExpired)
	}
	return turn, errFUSETimeout
}

func (g *continuationGate) beginStop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopping {
		return
	}
	g.stopping = true
	for _, lane := range g.lanes {
		for _, w := range lane.queue {
			w.ready <- false
		}
		lane.queue = nil
	}
	g.waiters = 0
	g.signalLocked()
}

func (g *continuationGate) stop(timeout time.Duration) bool {
	g.beginStop()
	deadline := time.Now().Add(timeout)
	for {
		g.mu.Lock()
		if g.inFlight == 0 {
			g.mu.Unlock()
			return true
		}
		changed := g.changed
		g.mu.Unlock()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		timer := time.NewTimer(remaining)
		select {
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}
