package nfs

import (
	"context"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/liveness"
)

func requestOf(proc NFSProcedure) *request {
	return &request{Header: rpc.Header{Prog: nfsServiceID, Proc: uint32(proc)}}
}

// A request that the server did not answer runs again as soon as the app knows that it
// is offline, or that the server is there after all.
func TestRequestRunsAgainWhenTheServerIsKnown(t *testing.T) {
	was := pin.IsUserOffline()
	t.Cleanup(func() { pin.SetOffline(was); liveness.NoDoubt() })
	later := &NFSStatusError{NFSStatusJukebox, ErrFUSETimeout}
	for name, tc := range map[string]struct {
		proc  NFSProcedure
		doubt bool
		then  func()        // after 300 ms
		first error         // of the first run
		runs  int           // in all
		least time.Duration // before the answer
	}{
		"a read, and the server is gone":        {NFSProcedureRead, true, func() { pin.SetOffline(true) }, later, 2, 300 * time.Millisecond},
		"a rename, and the server is gone":      {NFSProcedureRename, true, func() { pin.SetOffline(true) }, later, 2, 300 * time.Millisecond},
		"a write, and the server is gone":       {NFSProcedureWrite, true, func() { pin.SetOffline(true) }, later, 2, 300 * time.Millisecond},
		"a read, and the server answers again":  {NFSProcedureRead, true, liveness.NoDoubt, later, 2, 300 * time.Millisecond},
		"any reply of the server ends it too":   {NFSProcedureRead, true, liveness.Mark, later, 2, 300 * time.Millisecond},
		"the server is there: as always":        {NFSProcedureRead, false, func() {}, later, 1, 0},
		"an answer is not held":                 {NFSProcedureRead, true, func() {}, nil, 1, 0},
		"another error is not held":             {NFSProcedureRead, true, func() {}, &NFSStatusError{NFSStatusIO, nil}, 1, 0},
		"the list of a folder has its own rule": {NFSProcedureReadDirPlus, true, func() {}, later, 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			pin.SetOffline(false)
			liveness.NoDoubt()
			if tc.doubt {
				liveness.Unanswered(liveness.Now())
			}
			timer := time.AfterFunc(300*time.Millisecond, tc.then)
			defer timer.Stop()
			runs, start := 0, time.Now()
			run := func() error {
				if runs++; runs == 1 {
					return tc.first
				}
				return nil
			}
			err := whenKnown(context.Background(), requestOf(tc.proc), run, run)
			took := time.Since(start)
			if runs != tc.runs || (runs == 1) != (err == tc.first) || took < tc.least || took > tc.least+200*time.Millisecond {
				t.Errorf("%d runs, %v after %v", runs, err, took)
			}
		})
	}
}

// Requests that wait leave places for those that need no server.
func TestHeldRequestsLeavePlaces(t *testing.T) {
	was := pin.IsUserOffline()
	pin.SetOffline(false)
	t.Cleanup(func() { pin.SetOffline(was); liveness.NoDoubt() })
	liveness.Unanswered(liveness.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ends := make(chan struct{}, 2*MutationRPCSemaphoreSize)
	fails := func() error { return ErrFUSETimeout }
	for range MutationRPCSemaphoreSize {
		go func() { _ = whenKnown(ctx, requestOf(NFSProcedureRename), fails, fails); ends <- struct{}{} }()
	}
	time.Sleep(300 * time.Millisecond)
	if got, want := len(ends), MutationRPCSemaphoreSize*3/4; got != want {
		t.Errorf("%d of %d requests had their answer at once, want %d", got, MutationRPCSemaphoreSize, want)
	}
	cancel()
	for range MutationRPCSemaphoreSize {
		<-ends
	}
	if n := heldChanges.n.Load(); n != 0 {
		t.Errorf("%d places are still taken", n)
	}
}
