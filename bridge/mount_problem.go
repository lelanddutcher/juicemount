package main

import (
	"errors"
	"strings"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/internal/nfscustody"
)

// mountProblem says why the user's volume is not mounted while the service
// runs. The last attempt decides; a mounted volume has no problem.
type mountProblem struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

const (
	mountProblemPassword = "password" // the folder needs an administrator
	mountProblemFiles    = "files"    // files in the folder could not be moved
	mountProblemOther    = "other"
	mountProblemEarlier  = "earlier"  // the last connection has not ended; the service goes on trying
	mountProblemRestart  = "restart"  // only a restart of the Mac ends it
	mountProblemEjected  = "ejected"  // somebody ejected the volume (ejected.go)
	mountProblemStopping = "stopping" // the last Stop or Quit did not finish (unfinished_stop.go)
)

var lastMountProblem atomic.Pointer[mountProblem]

func noteMountResult(err error) {
	if err == nil {
		lastMountProblem.Store(nil)
		return
	}
	lastMountProblem.Store(mountProblemOf(err))
}

func mountProblemOf(err error) *mountProblem {
	var occupied *nfscustody.OccupiedError
	var declined *nfscustody.PromptDeclinedError
	var foreign *nfscustody.ForeignFolderError
	switch {
	case errors.As(err, &occupied):
		return &mountProblem{Kind: mountProblemFiles, Text: "The volume is not mounted. " + occupied.Error()}
	case errors.As(err, &foreign):
		kind := mountProblemPassword
		if foreign.Refused { // the password does not help
			kind = mountProblemOther
		}
		return &mountProblem{Kind: kind, Text: "The volume is not mounted. " + foreign.Error()}
	case errors.As(err, &declined), errors.Is(err, nfscustody.ErrNeedsAdministrator):
		return &mountProblem{Kind: mountProblemPassword,
			Text: "The volume is not mounted. macOS needs your password once to make its folder."}
	}
	return &mountProblem{Kind: mountProblemOther, Text: "The volume is not mounted. " + err.Error()}
}

// heldRecoveryProblem: why the service cannot bring its volume back. The first
// minute is an ordinary start and has no problem yet.
func heldRecoveryProblem(status string) *mountProblem {
	held, _, _ := strings.Cut(status, ":")
	switch held {
	case recoveryHeldByNFS, recoveryHeldByUnknown, recoveryHeldByOwner:
		return &mountProblem{Kind: mountProblemEarlier,
			Text: "The volume's last connection has not ended yet. JuiceMount goes on trying by itself. To try now, click Start JuiceMount."}
	case recoveryHeldByEnding:
		return &mountProblem{Kind: mountProblemRestart,
			Text: "JuiceMount's earlier session does not end, because macOS holds it. Restart the Mac, then open JuiceMount. Files that wait for upload are safe on this Mac."}
	case recoveryHeldByAdmission:
		return &mountProblem{Kind: mountProblemRestart,
			Text: "JuiceMount stopped in the middle of mounting the volume, and macOS may still finish that. Restart the Mac, then open JuiceMount. Files that wait for upload are safe on this Mac."}
	}
	return nil
}

// currentMountProblem: nil while an attempt is under way (it may show the
// password window), and while the volume is there. Without a running volume the
// service's own recovery has the word.
func currentMountProblem() *mountProblem {
	if unfinishedStop.Load() {
		return &mountProblem{Kind: mountProblemStopping,
			Text: "The last Stop or Quit did not finish. JuiceMount goes on with it by itself. To use the volume, click Mount Now. Files that wait for upload are safe on this Mac."}
	}
	globalMu.Lock()
	flights, running, custody := globalMountFlights, globalServer != nil, globalNFSController
	globalMu.Unlock()
	if !running {
		return heldRecoveryProblem(recoveryStatus())
	}
	if flights.busy() || mountNowInFlight.Load() {
		return nil
	}
	p := lastMountProblem.Load() // of a Mount Now after the eject, for example
	if volumeEjected.Load() {
		if p != nil {
			return p
		}
		return &mountProblem{Kind: mountProblemEjected,
			Text: "Ejected. The volume stays away until you click Mount Now, open JuiceMount again or log in. Uploads go on."}
	}
	if custody != nil && custody.Active() {
		return nil
	}
	return p
}
