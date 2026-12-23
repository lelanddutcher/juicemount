package main

import (
	"errors"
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
	switch {
	case errors.As(err, &occupied):
		return &mountProblem{Kind: mountProblemFiles, Text: "The volume is not mounted. " + occupied.Error()}
	case errors.As(err, &declined), errors.Is(err, nfscustody.ErrNeedsAdministrator):
		return &mountProblem{Kind: mountProblemPassword,
			Text: "The volume is not mounted. macOS needs your password once to make its folder."}
	}
	return &mountProblem{Kind: mountProblemOther, Text: "The volume is not mounted. " + err.Error()}
}

// currentMountProblem: nil while nothing runs, while an attempt is under way (it
// may show the password window), and while the volume is there.
func currentMountProblem() *mountProblem {
	p := lastMountProblem.Load()
	if p == nil {
		return nil
	}
	globalMu.Lock()
	flights, running, custody := globalMountFlights, globalServer != nil, globalNFSController
	globalMu.Unlock()
	if !running || flights.busy() || mountNowInFlight.Load() || custody != nil && custody.Active() {
		return nil
	}
	return p
}
