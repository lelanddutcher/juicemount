package nfscustody

import (
	"context"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// TestLIFE30StopPropagatesDeadlineToObserve verifies that Controller.Stop binds
// its timeout onto the context passed to Observe and Retire so an offline or
// hung mount-table observation cannot stall shutdown indefinitely.
func TestLIFE30StopPropagatesDeadlineToObserve(t *testing.T) {
	c, _, spec := noMountController(t)
	var (
		gotDeadline bool
		gotRemain   time.Duration
	)
	c.creator.Observe = func(ctx context.Context) (mounttable.Snapshot, error) {
		if dl, ok := ctx.Deadline(); ok {
			gotDeadline = true
			gotRemain = time.Until(dl)
		}
		<-ctx.Done()
		return mounttable.Snapshot{}, ctx.Err()
	}
	c.mu.Lock()
	c.started = true
	c.record = &mountbroker.Record{
		OperationID: "op-life30-bounded-stop",
		State:       mountbroker.Observed,
		BootID:      "boot",
		Spec:        spec,
		Mount: &mounttable.MountEntry{
			Path:   spec.MountPath,
			Source: spec.Source,
			FSID:   [2]int32{11, 22},
		},
	}
	c.finalized = c.record
	c.mu.Unlock()

	const timeout = 80 * time.Millisecond
	start := time.Now()
	err := c.Stop(context.Background(), timeout)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Stop succeeded despite cancelled observation")
	}
	if !gotDeadline {
		t.Fatal("Observe received a context with no deadline")
	}
	if gotRemain > timeout+50*time.Millisecond {
		t.Fatalf("Observe deadline %v exceeded Stop timeout %v", gotRemain, timeout)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Stop took %v, want bounded near %v", elapsed, timeout)
	}
}
