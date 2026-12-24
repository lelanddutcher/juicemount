package main

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// engineEnd ends the engine of one volume at a Stop or a Quit, after macOS has let
// the volume go: the engine helper, and JuiceFS with its hidden mount, here or in
// the volume owner's process.
//
// Normally it ends last, because everything else uses it: the uploads under way
// get their full time. But a call that hangs in it can hold all of them, and the
// Stop was then refused with the volume off and JuiceFS still running. So it ends
// first, without waiting, when the server does not answer, and also when the time
// of the calls or of the uploads is over.
//
// Nothing is lost by that. An upload counts only after an fsync that the server has
// confirmed (JuiceFS runs without its write-back cache), and after a check that
// the file is on the mount. Until then its row and its bytes stay in the spool, and
// it begins again after the next start.
//
// The caller holds globalLifecycleMu.
type engineEnd struct {
	fuse  *health.FUSEManager
	owner *ownerFacade
	ended bool
	// mayForce: the last try found JuiceFS still at work, and nothing unclear.
	mayForce bool
}

// How long a stop waits for calls that may hang in the engine. Variables for tests.
var (
	engineCallsLook  = 5 * time.Second // then it asks for the server
	engineCallsTime  = 30 * time.Second
	engineUploadTime = 30 * time.Second
	engineAfterEnd   = 10 * time.Second // a call that hung has an error now
)

// engineEndNow tells the engine helper that its time is over (directHelperConfig).
var engineEndNow atomic.Bool

func (e *engineEnd) nothing() bool {
	globalMu.Lock()
	defer globalMu.Unlock()
	return e.fuse == nil && e.owner == nil && globalDirectEngine == nil && globalEngine == nil
}

// away: one silent look is not enough to end the engine.
func (e *engineEnd) away() bool { return !e.nothing() && serverAway() && serverAway() }

// joinCalls waits for the calls of the volume that macOS has just let go.
func (e *engineEnd) joinCalls(join func(time.Duration) bool) bool {
	if join(engineCallsLook) {
		return true
	}
	if !e.away() && join(engineCallsTime-engineCallsLook) {
		return true
	}
	return e.endNow("calls of the volume hang") && join(engineAfterEnd)
}

// joinServer waits for the uploads and for everything else that uses the engine.
func (e *engineEnd) joinServer(join func(time.Duration, func()) bool) bool {
	uploadsHeld := func() {
		if !e.ended && e.away() {
			e.endNow("the server does not answer")
		}
	}
	if join(engineUploadTime, uploadsHeld) {
		return true
	}
	globalMu.Lock()
	began := globalStopPending // false: a mount is there, or on its way
	globalMu.Unlock()
	return began && e.endNow("the uploads had their time") && join(engineAfterEnd, func() {})
}

// end is the ordinary end, when nothing uses the engine any more.
func (e *engineEnd) end() bool {
	return e.stop(false) || e.mayForce && e.endNow("JuiceFS did not end")
}

// endNow ends the engine under the calls that hang in it.
func (e *engineEnd) endNow(why string) bool {
	if e.ended {
		return true
	}
	if e.nothing() {
		return false // whatever hangs does not hang in an engine
	}
	globalMu.Lock()
	drainer := globalDrainer
	globalMu.Unlock()
	if drainer != nil {
		drainer.Stop(0) // no upload begins with an engine that ends
	}
	jmlog.Info("stop: ending JuiceFS before the work that waits for it", "reason", why)
	pin.EndFUSEIdentity()
	return e.stop(true)
}

func (e *engineEnd) stop(now bool) bool {
	if e.ended {
		return true
	}
	// The helper before FUSE (engine-direct design 2.7).
	engineEndNow.Store(now)
	stopEngineShadow()
	engineEndNow.Store(false)
	e.mayForce = false
	if e.fuse != nil {
		e.fuse.SetEndNow(now)
		result := stopManagedFUSE(e.fuse)
		if !result.Complete() {
			e.retained(result.String(), "")
			jmlog.Warn("shutdown incomplete: FUSE dependencies retained", "result", result.String())
			return false
		}
	} else if e.owner != nil && !e.stopOwner(now) {
		return false
	}
	// A later try of this stop must not end them again.
	globalMu.Lock()
	globalFUSE, globalOwner, globalOwnerStopID = nil, nil, ""
	globalMu.Unlock()
	e.ended = true
	return true
}

func (e *engineEnd) retained(result, fallback string) {
	state, _, _ := strings.Cut(result, ":")
	e.mayForce = health.FUSEStopState(state) == health.FUSEInFlight
	recordShutdownOutcome(fuseRetainedOutcome(result, fallback))
}

func (e *engineEnd) stopOwner(now bool) bool {
	globalMu.Lock()
	if globalOwnerStopID == "" {
		id, err := randomOwnerID()
		if err != nil {
			globalMu.Unlock()
			jmlog.Error("owner stop ID unavailable", "error", err)
			return false
		}
		globalOwnerStopID = id
	}
	id := globalOwnerStopID
	globalMu.Unlock()
	var result volumeOwnerReceipt
	var err error
	if confirmOwnerRetired(e.owner.intent) != nil {
		e.owner.endNow.Store(now)
		result, err = stopSelectedOwner(e.owner, id)
	}
	if err != nil {
		if result.OperationState == "error" {
			globalMu.Lock()
			if globalOwnerStopID == id {
				globalOwnerStopID = ""
			}
			globalMu.Unlock()
		}
		e.retained(result.StopResult, err.Error())
		jmlog.Warn("shutdown incomplete: selected owner retains FUSE or Link", "error", err,
			"stop_result", result.StopResult)
		return false
	}
	if err := e.owner.retire(); err != nil {
		recordShutdownOutcome(shutdownOutcome{Reason: shutdownReasonFUSERetained, Detail: err.Error()})
		jmlog.Warn("shutdown incomplete: selected owner terminal settlement pending", "error", err)
		return false
	}
	return true
}
