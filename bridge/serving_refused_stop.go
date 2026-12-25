package main

import (
	"errors"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// A Stop writes "stopped" and switches every way back off before it asks macOS
// to unmount, so that a service that dies in between does not bring the volume
// back. When macOS then refuses, because a file is open, the person goes on
// working on the volume, and it needs all of that again: without it nothing
// brings the volume back after a crash.

// servingWish is the intent record, with its note, as it was before a Stop.
type servingWish struct {
	taken  bool
	record servingDesiredRecord
	active uint64 // servingDesiredActiveRevision
	note   servingStopNote
}

// stopAttempt is one Stop or Quit, up to the unmount. The caller holds
// globalLifecycleMu from begin to refused.
type stopAttempt struct {
	wish    servingWish
	flights *nfsMountFlights
	server  *jmnfs.Server
	spool   *jmnfs.SpoolStore
	path    string
	resume  func() // the health monitor's remounts
	armed   bool   // the write check was on
	earlier *stopAttempt
}

// unsettledStop is a stop whose result nobody could see. When the next one shows
// that the volume is still on, both are taken back. Guarded by globalLifecycleMu.
var unsettledStop *stopAttempt

func newStopAttempt(wish servingWish) *stopAttempt {
	lastNFSStopError.Store("")
	globalMu.Lock()
	defer globalMu.Unlock()
	a := &stopAttempt{wish: wish, flights: globalMountFlights, server: globalServer, spool: globalSpool,
		path: retainedNFSPathLocked(), armed: globalNFSWriteVerifyArmed.Load()}
	if a.path == "" {
		a.path = globalWantMountPoint // a mount attempt may still be under way
	}
	if e := unsettledStop; e != nil && e.server == a.server {
		a.earlier, a.armed, a.resume = e, a.armed || e.armed, e.resume
	}
	unsettledStop = nil
	if a.spool != nil {
		a.spool.EndWaits(jmnfs.WaitsEndedByStop) // they would hold the unmount
	}
	return a
}

// disarm switches off what could mount the volume again during the unmount.
func (a *stopAttempt) disarm() {
	if a.server != nil {
		a.server.DisableRestart()
	}
	// The monitor's tick can land in the middle of the unmount and mount the
	// volume that this stop takes away. The server then ends below that mount,
	// and Finder hangs on it.
	globalMu.Lock()
	mon := globalMonitor
	globalMu.Unlock()
	if mon != nil {
		if resume := mon.PauseNFSRemounts(); resume != nil {
			a.resume = resume
		}
	}
}

// unmount asks macOS to let the volume go. After a refusal everything is as it
// was before the stop.
func (a *stopAttempt) unmount(path string) bool {
	if unmountAndClearNFS(path, unmountNFS) {
		return true
	}
	a.refused()
	return false
}

// unmountRuns: the last unmount call has not come back.
func unmountRuns() bool {
	reason, _ := lastNFSStopError.Load().(string)
	return reason == nfscustody.ErrUnmountRuns.Error()
}

type volumeSight int

const (
	volumeUnknown volumeSight = iota
	volumeThere
	volumeGone
)

const stopLooks = 3

var stopLookPause = time.Second

// lookForVolume repeats a look that could not read the mount table.
func lookForVolume(path string) volumeSight {
	if path == "" {
		return volumeGone
	}
	for i := range stopLooks {
		if i > 0 {
			time.Sleep(stopLookPause)
		}
		switch err := nothingMountedAt(path); {
		case err == nil:
			return volumeGone
		case !errors.Is(err, errMountTableUnread):
			return volumeThere
		}
	}
	return volumeUnknown
}

// refused puts everything back after a stop that left the volume mounted, and
// reports whether it did. A volume that is gone, or that nobody can see, stays
// stopped: the person wanted that.
func (a *stopAttempt) refused() bool {
	globalMu.Lock()
	pending := globalStopPending
	globalMu.Unlock()
	if a.server == nil || pending {
		return false // nothing serves here, or the teardown has begun
	}
	sight := lookForVolume(a.path)
	if sight != volumeThere && !a.flights.busy() {
		if sight == volumeGone && unmountRuns() {
			unsettledStop = a // macOS can still refuse it, and then the volume is back
			jmlog.Warn("the volume has left the list of mounts, but macOS has not finished the unmount", "mount_point", a.path)
		}
		if sight == volumeUnknown {
			unsettledStop = a
			recordShutdownOutcome(shutdownOutcome{Reason: shutdownReasonVolumeUnknown})
			jmlog.Warn("the stop stays, but nobody could see whether the volume is off", "mount_point", a.path)
		}
		return false
	}
	err := a.wish.putBack()
	for e := a.earlier; err == nil && e != nil; e = e.earlier {
		err = e.wish.putBack()
	}
	if err != nil {
		jmlog.Error("the volume stays on after a refused stop, but it may not come back after a fault", "error", err.Error())
	}
	if a.spool != nil {
		a.spool.AllowWaits(jmnfs.WaitsEndedByStop)
	}
	a.server.EnableRestart()
	if a.resume != nil {
		a.resume()
	}
	readmitMounted(a.flights, a.path, a.armed)
	if sight == volumeThere {
		reason, _ := lastNFSStopError.Load().(string)
		recordShutdownOutcome(shutdownOutcome{Reason: shutdownReasonVolumeKept, Detail: reason})
	}
	jmlog.Info("the stop was refused; the volume goes on as before", "mount_point", a.path)
	return true
}

// readmitMounted lets the volume be mounted again after a release that macOS
// refused, and switches the write check on again.
func readmitMounted(flights *nfsMountFlights, path string, armed bool) {
	flights.readmit()
	if !armed {
		return
	}
	if !armWriteCheck(path) {
		// The check's own helper still hangs on the volume. Without a check the
		// menu would call the volume broken for as long as the service runs.
		go func() {
			for range 240 {
				time.Sleep(writeCheckRetry)
				if !globalLifecycleMu.TryLock() {
					continue
				}
				over := flights.isRetired() || globalNFSWriteVerifyArmed.Load() || armWriteCheck(path)
				globalLifecycleMu.Unlock()
				if over {
					return
				}
			}
		}()
	}
}

var writeCheckRetry = 500 * time.Millisecond

// armWriteCheck reports false while a helper of an earlier check still runs. The
// caller holds globalLifecycleMu, so no stop is under way.
func armWriteCheck(path string) bool {
	if !globalNFSWriteProbeProcesses.enable(true) {
		return false
	}
	globalNFSWriteVerifyArmed.Store(true)
	globalMu.Lock()
	mounted := retainedNFSPathLocked() != ""
	globalMu.Unlock()
	if mounted { // else the attempt under way does this at its end
		recordAndConfirmNFSMount(path)
	}
	return true
}

// putBack restores the very same record, not a new revision: a mount attempt
// that began before the stop still ends under its number. A crash before this
// leaves the volume stopped, and Start brings it back.
func (w servingWish) putBack() error {
	if !w.taken {
		return nil
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return err
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	if now, err := readServingDesired(); err != nil {
		return err
	} else if now.Desired != "stopped" || now.Revision != w.record.Revision+1 {
		return errors.New("another start or stop has taken over")
	}
	if err := writeServingDesired(w.record); err != nil {
		return err
	}
	servingDesiredActiveRevision = w.active
	// The record first: with this stop's note beside it, a wanted volume is
	// still wanted, and a stopped one stays stopped.
	if w.note.Version != 0 {
		writeStopNote(scope, w.note)
	} else {
		removeStopNote(scope)
	}
	return nil
}
