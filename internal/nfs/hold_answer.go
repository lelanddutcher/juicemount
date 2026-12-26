package nfs

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/liveness"
)

// A request that the server did not answer in time gets "try later", and the client
// tries again after 4 s, then 8 s, 16 s. When the link has just died, the app knows
// within a few seconds that it is offline, and could then answer at once: from this
// Mac, or "not available offline". So while the server's state is in doubt the answer
// is held back until it is known, and the request then runs again. It is what the
// client would do, only sooner.

const (
	holdLook = 50 * time.Millisecond
	holdFor  = 12 * time.Second // the client waits 40 s for an answer
)

// heldRequests keeps most slots of a class free for requests that need no server.
type heldRequests struct {
	n     atomic.Int32
	limit int32
}

var (
	heldLooks   = heldRequests{limit: DefaultRPCSemaphoreSize / 4}
	heldChanges = heldRequests{limit: MutationRPCSemaphoreSize * 3 / 8} // nfs/hold_answer.go has as many
	heldWrites  = heldRequests{limit: 16}
)

func tryLater(err error) bool {
	var s *NFSStatusError
	return err != nil && (errors.Is(err, ErrFUSETimeout) || errors.Is(err, ErrBackendBlip) || errors.As(err, &s) && s.NFSStatus == NFSStatusJukebox)
}

// whenKnown runs a request, and again when it is known meanwhile whether the server is
// there.
func whenKnown(ctx context.Context, r *request, run, again func() error) error {
	slots := &heldLooks
	switch classifyRPCAdmission(r.Header.Prog, r.Header.Proc) {
	case rpcAdmissionMutation:
		slots = &heldChanges
	case rpcAdmissionWrite:
		slots = &heldWrites
	default:
		if !onlyLooks(r) {
			return run()
		}
	}
	began, offline := time.Now(), pin.IsOffline()
	err := run()
	held := false
	defer func() {
		if held {
			slots.n.Add(-1)
		}
	}()
	for tryLater(err) && !offline && !errors.Is(err, pin.ErrSpoolNoRoom) {
		for !pin.IsOffline() && liveness.InDoubt() {
			if !held {
				if held = slots.n.Add(1) <= slots.limit; !held {
					slots.n.Add(-1)
					return err
				}
			}
			select {
			case <-ctx.Done():
				return err
			case <-time.After(holdLook):
			}
			if time.Since(began) > holdFor {
				return err
			}
		}
		if offline = pin.IsOffline(); !offline && !held {
			return err // nothing was in doubt
		}
		err = again()
		if !offline {
			return err
		}
	}
	return err
}

// EarlierTry is a filesystem that knows what an earlier try of a MKDIR or SYMLINK made
// after its client was told to try later.
type EarlierTry interface {
	// MadeBefore gives ErrFUSETimeout while that try still runs.
	MadeBefore(name, target string) (bool, error)
}

// madeBefore is for a name that exists. nil: an earlier try of this request made it.
func madeBefore(fs any, name, target string) error {
	if e, ok := fs.(EarlierTry); ok {
		if made, err := e.MadeBefore(name, target); made || err != nil {
			return err
		}
	}
	return &NFSStatusError{NFSStatusExist, nil}
}
