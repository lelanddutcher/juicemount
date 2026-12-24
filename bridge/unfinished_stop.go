package main

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// A Stop or a Quit can fail after macOS has let the volume go: something still
// uses JuiceFS, for example. The volume is off then, the uploads stand still, and
// the server object is still there. Every step of a stop may run twice. So the next
// Start finishes the stop first, and without a Start the service goes on with it by
// itself. Nobody has to know that a second Quit helps.
//
// After a Quit the volume then comes back, when the app is still open: the person
// has gone on, and the uploads must go on too. After a Stop it stays off.

// stopUnderWay: a stop has begun and has not ended. Under globalLifecycleMu that
// means that it failed. A stop that macOS refused lets the mounts in again.
func stopUnderWay() bool {
	globalMu.Lock()
	defer globalMu.Unlock()
	return globalStopPending || globalServer != nil && globalMountFlights != nil && globalMountFlights.isRetired()
}

// finishStop runs the same stop again. True: nothing is left of it. The caller
// holds globalLifecycleMu.
func finishStop() bool {
	if !stopUnderWay() {
		return true
	}
	jmlog.Info("a stop that did not finish: going on with it")
	if shutdownServerLocked(stopAgain, true) == 0 {
		return false
	}
	jmlog.Info("the stop is finished now")
	return true
}

const stopNotFinished = "error: the last Stop or Quit is not finished yet. JuiceMount goes on with it by itself, and then starts the volume. Files that wait for upload are safe on this Mac"

// finishStopForStart is for a Start. When the stop does not end now, the wish is
// written down, and the volume starts after it.
func finishStopForStart() bool {
	if finishStop() {
		return true
	}
	wantVolumeAfterStop()
	return false
}

// wantVolumeAfterStop: somebody asked for the volume after the stop. The caller
// holds globalLifecycleMu.
func wantVolumeAfterStop() {
	if !servingProcessMode.Load() {
		return
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return
	}
	if r, err := readServingDesiredRecord(scope, servingDesiredLeaf); err == nil && r.Desired == "stopped" {
		writeStopNote(scope, servingStopNote{Revision: r.Revision, Reason: stopByFault, Session: loginSession()})
	}
}

var (
	unfinishedStop atomic.Bool              // for the menu: the last stop has failed
	stopFailed     = make(chan struct{}, 1) // wakes the service's worker
)

// noteStopEnd runs at the end of every stop, under globalLifecycleMu.
func noteStopEnd() {
	failed := stopUnderWay()
	unfinishedStop.Store(failed)
	if failed && servingProcessMode.Load() {
		wakeFinisher()
	}
}

func wakeFinisher() {
	select {
	case stopFailed <- struct{}{}:
	default:
	}
}

// finishPauses lie between two tries to finish a stop. The last one repeats.
var finishPauses = []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second}

// finishStopUntilDone is the service's own way out when nobody clicks anything.
func finishStopUntilDone(ctx context.Context) {
	setRecoveryStatus("finishing-the-last-stop")
	for i := 0; ; i++ {
		if !waitForRecovery(ctx, finishPauses[min(i, len(finishPauses)-1)]) {
			return
		}
		globalLifecycleMu.Lock()
		over := ctx.Err() != nil || finishStop()
		globalLifecycleMu.Unlock()
		if over {
			break
		}
	}
	setRecoveryStatus("the-last-stop-is-finished")
	bringBackAfterQuit(ctx)
}

// The app asks for something every two seconds while it is open. An app that ends
// after its Quit asks no more after some milliseconds.
var appStaysOpen, appLookEnds = 3 * time.Second, 10

var appAskedAt atomic.Int64 // UnixNano of the app's last request

// bringBackAfterQuit starts a volume that a Quit has stopped, when the app is still
// open some seconds later, and one that somebody has asked for since. A volume that
// a person stopped stays off.
func bringBackAfterQuit(ctx context.Context) {
	stopped := func() (servingDesiredRecord, stopReason) {
		scope, _, err := selectedOwnerControlScope()
		if err != nil {
			return servingDesiredRecord{}, stopByUser
		}
		r, err := readServingDesired()
		if err != nil || r.Desired != "stopped" {
			return r, stopByUser
		}
		return r, readStopNote(scope, r.Revision).Reason
	}
	first, reason := stopped()
	if reason == stopByQuit {
		since := time.Now().Add(appStaysOpen).UnixNano()
		for i := 0; appAskedAt.Load() < since; i++ {
			if i == appLookEnds || !waitForRecovery(ctx, time.Second) {
				return // the app has ended; its next start brings the volume back
			}
		}
	}
	globalLifecycleMu.Lock()
	r, now := stopped()
	if ctx.Err() != nil || r.Revision != first.Revision || now != stopByQuit && now != stopByFault || !servingEngineIdle() {
		globalLifecycleMu.Unlock()
		return // the person's own Start, Stop or Quit has taken over
	}
	jmlog.Info("the volume comes back after a Quit that did not end the app")
	wantVolumeAfterStop() // also when this service dies in the middle
	failed := startRecordedServing(r) != ""
	globalLifecycleMu.Unlock()
	if failed {
		startUntilItRuns(ctx)
	}
}
