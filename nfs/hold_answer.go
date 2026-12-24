package nfs

import (
	"errors"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// WHEN THE LINK DIES DURING A SAVE.
//
// A rename or delete is on its way to the server, and no answer comes. After 0.8 s
// the client is told to try later, and it does so 4 s later or more, then again after
// twice that. Meanwhile the app finds out that the server is gone, the call ends
// (health/server_gone.go), and the save could go on without the server
// (offline_names.go). The program would wait for nothing but the client's next try.
// So the answer is held back while the server's state is in doubt, and the request then
// runs again (internal/nfs/hold_answer.go). It waits here for the first call to end,
// which still holds the names.
//
// An ended call can have taken effect. When the link is back by the time it ends, the
// server is asked again, and says so (askAgain). Else the names are settled when the
// link is back (waiting_moves.go).

// holdFor is far below the 40 s after which the client takes the app for dead.
var holdFor = 12 * time.Second

const (
	holdLook = 50 * time.Millisecond
	// maxHeld and the limit of internal/nfs leave a quarter of the slots for changes.
	maxHeld = nfslib.MutationRPCSemaphoreSize * 3 / 8
)

var heldAnswers atomic.Int32

type heldAnswer struct {
	began time.Time
	quit  <-chan struct{}
	holds bool
}

func (h *JuiceMountHandler) holdAnswer() *heldAnswer {
	_, quit := h.namespace.changes()
	return &heldAnswer{began: time.Now(), quit: quit}
}

// wait waits a moment and reports true, or false when the client gets its answer now.
// It never waits while the server answers.
func (a *heldAnswer) wait() bool { return liveness.InDoubt() && a.pause() }

// pause is wait for something else than the server's state.
func (a *heldAnswer) pause() bool {
	if time.Since(a.began) > holdFor {
		return false
	}
	if !a.holds {
		if heldAnswers.Add(1) > maxHeld {
			heldAnswers.Add(-1)
			return false
		}
		a.holds = true
	}
	select {
	case <-a.quit:
		return false
	case <-time.After(holdLook):
		return true
	}
}

func (a *heldAnswer) end() {
	if a.holds {
		heldAnswers.Add(-1)
	}
}

// lostAnswer reports that err is that of a call that ended because the link died, or
// was away for a moment. It is not the answer to the program: the same request again
// goes the way without the server, or the server answers it.
func (a *heldAnswer) lostAnswer(err error) bool {
	if !noAnswer(err) {
		return false
	}
	if pin.IsOffline() {
		return pin.OfflineSince().After(a.began)
	}
	return liveness.InDoubt() || pin.WasOffline(a.began)
}

// noAnswer reports an error that says nothing about what the server did. juicefs gives
// one when it cannot connect for 5 s, and that can be before the app knows more. The
// helper of the engine without a mount is busy when too many calls wait already.
func noAnswer(err error) bool {
	return errors.Is(err, syscall.EIO) || errors.Is(err, syscall.ENOTCONN) || errors.Is(err, enginehost.ErrNoPlace)
}

// askAgain makes a call to the volume, and makes it again when it ended without an
// answer because the server was away and the link is back now: the server says what
// has become of it. gone: it ended, and there is no link.
func askAgain(call func() error) (gone bool, err error) {
	for try := 0; ; try++ {
		began := time.Now()
		if err = call(); err == nil {
			return false, nil
		}
		if !noAnswer(err) {
			return pin.IsOffline(), err
		}
		// Nobody but the app says whether the server is there.
		doubted, waits := false, time.Now()
		for !pin.IsOffline() && liveness.InDoubt() && time.Since(waits) < holdFor {
			doubted = true
			time.Sleep(holdLook)
		}
		gone = pin.IsOffline()
		if gone || try == 3 || !doubted && !pin.WasOffline(began) {
			return gone, err
		}
	}
}
