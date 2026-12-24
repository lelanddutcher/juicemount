package main

import (
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// A Stop or a Quit can fail after macOS has let the volume go: something still
// uses JuiceFS, for example. The volume is off then, the uploads stand still, and
// the server object is still there. Every step of a stop may run twice, so the
// next Start finishes the stop first. Nobody has to know that a second Quit helps.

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
	if shutdownServerLocked(stopByUser, true) == 0 {
		return false
	}
	jmlog.Info("the stop is finished now")
	return true
}

const stopNotFinished = "error: the last Stop or Quit is not finished yet. JuiceMount could not finish it now. Files that wait for upload are safe on this Mac"
