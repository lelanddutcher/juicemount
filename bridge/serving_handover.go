package main

import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// Hand-over after an update. launchd keeps the old build's service running, and
// that service refuses the new app's requests. The new app asks it to finish:
// the old service releases its volume and exits, and launchd starts the new
// build from the same bundle. Builds without this method are asked with their
// own build name to stop, and the app then registers its agent again.

const handOverMethod = "handover"

// Values of handOverReply.State.
const (
	handOverSameBuild = "same-build" // busy, but this app's own service
	handOverLeaving   = "leaving"    // it exits now; launchd starts the new one
	handOverReplace   = "replace"    // idle, but it cannot exit by itself
	handOverWaiting   = "waiting"    // WaitingFor says why; nothing was changed
	handOverUnknown   = "unknown"
)

type handOverReply struct {
	State      string `json:"state"`
	WaitingFor string `json:"waiting_for,omitempty"` // busy, uploads, volume, files, cache, unmount, check
	Reason     string `json:"reason,omitempty"`      // of "unmount": what macOS or the eject helper said
	Count      int    `json:"count,omitempty"`
}

// Test seam: the process ends without joining other handlers. At that point it
// owns no volume and globalLifecycleMu stays locked, so none can start one.
var exitServingProcess = os.Exit
var servingLeaving atomic.Bool

// handOver runs in the old service. stopVolume means the app has checked that
// no file on the volume is open. Queued uploads do not hold it back: they are
// saved on this Mac and continue in the new build. A running one does.
func handOver(stopVolume bool) handOverReply {
	switch servingQuitState() {
	case quitStateBusy:
		return handOverReply{State: handOverWaiting, WaitingFor: "busy"}
	case quitStateActive:
		if d := globalDrainerAtomic.Load(); d != nil {
			if n := int(d.Metrics().InFlight.Load()); n > 0 {
				return handOverReply{State: handOverWaiting, WaitingFor: "uploads", Count: n}
			}
		}
		if !stopVolume {
			return handOverReply{State: handOverWaiting, WaitingFor: "volume"}
		}
	}
	if wait, reason := releaseVolumeForHandOver(); wait != "" {
		return handOverReply{State: handOverWaiting, WaitingFor: wait, Reason: reason}
	}
	if shutdownServerFor(stopByQuit, true) == 0 {
		// The volume is already unmounted, so no file on it can be the cause.
		return handOverReply{State: handOverWaiting, WaitingFor: "cache"}
	}
	if !globalLifecycleMu.TryLock() {
		return handOverReply{State: handOverWaiting, WaitingFor: "busy"}
	}
	if !servingEngineIdle() {
		globalLifecycleMu.Unlock()
		return handOverReply{State: handOverWaiting, WaitingFor: "busy"}
	}
	servingLeaving.Store(true) // and keep the lifecycle lock
	return handOverReply{State: handOverLeaving}
}

// releaseVolumeForHandOver unmounts the volume before the service gives up
// anything else. When macOS refuses, because a file is open, the volume goes on
// as before: still wanted, still remounted after a fault, Mount Now working and
// the write check on. It returns what to wait for, or "", and the reason.
func releaseVolumeForHandOver() (string, string) {
	if !globalLifecycleMu.TryLock() {
		return "busy", ""
	}
	defer globalLifecycleMu.Unlock()
	globalMu.Lock()
	path, flights := retainedNFSPathLocked(), globalMountFlights
	globalMu.Unlock()
	if path == "" {
		return "", ""
	}
	armed := globalNFSWriteVerifyArmed.Load()
	// No mount attempt and no write check may run into the unmount. The
	// monitor's own remounts go through the same flights.
	idle := flights.retire(30 * time.Second)
	wait, reason := "busy", ""
	if idle {
		if !disarmNFSWriteVerifier("handing over to the new version", 6*time.Second) {
			wait = "check"
		} else {
			lastNFSStopError.Store("")
			if unmountAndClearNFS(path, unmountNFS) {
				return "", "" // the flights stay retired: nothing mounts again
			}
			// An open file is one cause of many: a helper of another version
			// refuses this service, for example.
			wait, reason = "unmount", lastNFSStopError.Load().(string)
			if strings.Contains(reason, "busy") {
				wait = "files"
			}
		}
	}
	flights.readmit()
	if armed && globalNFSWriteProbeProcesses.enable(true) {
		globalNFSWriteVerifyArmed.Store(true)
		recordAndConfirmNFSMount(path)
	}
	return wait, reason
}

func leaveAfterHandOver(req servicecontrol.Request, _ servicecontrol.Response, _ error) {
	if req.Method == handOverMethod && servingLeaving.Load() {
		exitServingProcess(0)
	}
}

func callServingBuild(build, method string, ints []int) (servicecontrol.Response, error) {
	path, err := servingSocketPath()
	if err != nil {
		return servicecontrol.Response{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), serviceDeadline(method))
	defer cancel()
	return callServingProcess(ctx, path, servicecontrol.Request{Version: 1, Build: build, Method: method, Ints: ints})
}

// NFSServerHandOver asks a service of another build to make room. It returns
// handOverReply as JSON. Safe to repeat; it never forces an unmount.
//
//export NFSServerHandOver
func NFSServerHandOver(stopVolume C.int) *C.char {
	data, err := json.Marshal(requestHandOver(stopVolume != 0))
	if err != nil {
		return C.CString("error: " + err.Error())
	}
	return C.CString(string(data))
}

// A refused release is not asked for again at once: each try can cost an
// unmount attempt of up to 30 s on a volume in use, and a service from before
// this method stops remounting the volume from the first try on.
const handOverRetry = time.Minute

var handOverRefused struct {
	sync.Mutex
	at   time.Time
	last handOverReply
	idle bool // refused although no release was asked: only a leftover cache mount
}
var handOverNow = time.Now

func requestHandOver(stopVolume bool) handOverReply {
	handOverRefused.Lock()
	defer handOverRefused.Unlock()
	if (stopVolume || handOverRefused.idle) && !handOverRefused.at.IsZero() && handOverNow().Sub(handOverRefused.at) < handOverRetry {
		return handOverRefused.last
	}
	reply := askHandOverOnce(stopVolume)
	if slices.Contains([]string{"files", "cache", "unmount", "check"}, reply.WaitingFor) {
		handOverRefused.at, handOverRefused.last, handOverRefused.idle = handOverNow(), reply, !stopVolume
	}
	return reply
}

func askHandOverOnce(stopVolume bool) handOverReply {
	stop := 0
	if stopVolume {
		stop = 1
	}
	resp, err := callServingBuild(version.Commit, handOverMethod, []int{stop})
	if classifyServiceProbe(resp, err) == serviceProbeUnreachable {
		return handOverReply{State: handOverLeaving} // it is already gone
	}
	if err != nil {
		return handOverReply{State: handOverUnknown}
	}
	if resp.Error == servingErrBuildDiffers {
		return requestOldHandOver(stopVolume)
	}
	var reply handOverReply
	if resp.Error != "" || json.Unmarshal([]byte(resp.Text), &reply) != nil || reply.State == "" {
		return handOverReply{State: handOverUnknown}
	}
	return reply
}

// requestOldHandOver handles a service from before the hand-over method. Its
// last record names its build; only requests with that name reach it.
func requestOldHandOver(stopVolume bool) handOverReply {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return handOverReply{State: handOverUnknown}
	}
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err == nil && r.Build != version.Commit {
		running, err := callServingBuild(r.Build, "is-running", nil)
		if err != nil {
			return handOverReply{State: handOverWaiting, WaitingFor: "busy"}
		}
		if running.Error == "" {
			if running.Int != 0 && !stopVolume {
				return handOverReply{State: handOverWaiting, WaitingFor: "volume"}
			}
			// Also when no file server runs: a soft stop keeps the cache mounted.
			if stopped, err := callServingBuild(r.Build, "shutdown-forced", nil); err != nil || stopped.Int == 0 {
				return handOverReply{State: handOverWaiting, WaitingFor: oldRefusal(r.Build)}
			}
			return handOverReply{State: handOverReplace}
		}
		if running.Error != servingErrBuildDiffers {
			return handOverReply{State: handOverUnknown}
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return handOverReply{State: handOverUnknown}
	}
	// The running service never wrote a record, so it never started or stopped
	// a volume. Confirm that from the outside before it is replaced.
	l, err := acquireOwnerLifetime(scope)
	if err != nil {
		return handOverReply{State: handOverUnknown}
	}
	l.close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	table, err := observeOwnedNFS(ctx)
	if err != nil || table.Version != 1 || table.Entries == nil {
		return handOverReply{State: handOverUnknown}
	}
	for _, e := range table.Entries {
		// The host is a preference; the export name is always ours.
		if _, export, ok := strings.Cut(e.Source, ":/"); ok && e.Type == "nfs" && validNFSExportPath("/"+export) {
			return handOverReply{State: handOverUnknown}
		}
	}
	return handOverReply{State: handOverReplace}
}

// oldRefusal: the cache steps come after the unmount, so their reasons say that
// the volume itself is already gone.
func oldRefusal(build string) string {
	resp, err := callServingBuild(build, "shutdown-outcome", nil)
	var o shutdownOutcome
	if err == nil && resp.Error == "" && json.Unmarshal([]byte(resp.Text), &o) == nil {
		switch o.Reason {
		case shutdownReasonFUSERetained, shutdownReasonFUSEAdmissionPending, shutdownReasonNetworkVolumesNotGranted:
			return "cache"
		}
	}
	return "files"
}

// Results of NFSServerQuitState.
const (
	quitStateUnknown    = 0
	quitStateStopped    = 1 // no file server, no mount: no copy can be under way
	quitStateActive     = 2
	quitStateBusy       = 3 // a Start or Stop is running
	quitStateNoService  = 4 // nothing listens on the control socket
	quitStateOtherBuild = 5
)

// NFSServerQuitState answers "is there anything to ask about before Quit?"
// over the private socket. The control port is closed while stopped, so its
// silence proves nothing.
//
//export NFSServerQuitState
func NFSServerQuitState() C.int {
	if !serviceClientBuild {
		return C.int(servingQuitState())
	}
	resp, err := callServingBuild(version.Commit, "quit-state", nil)
	switch {
	case classifyServiceProbe(resp, err) == serviceProbeUnreachable:
		return quitStateNoService
	case err == nil && resp.Error == servingErrBuildDiffers:
		return quitStateOtherBuild
	case err != nil || resp.Error != "":
		return quitStateUnknown
	}
	return C.int(resp.Int)
}

func servingQuitState() int {
	if !globalLifecycleMu.TryLock() {
		return quitStateBusy
	}
	defer globalLifecycleMu.Unlock()
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalServer == nil && globalNFSController == nil && globalMountPath == "" && !globalStopPending {
		return quitStateStopped
	}
	return quitStateActive
}
