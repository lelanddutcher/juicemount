package main

import (
	"testing"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/serve"
)

func TestCLICacheLateRecoveryCannotClearLossOrStop(t *testing.T) {
	pin.SetAutoOffline(true, "test")
	t.Cleanup(func() { pin.SetAutoOffline(false, "") })
	o := serve.NewCacheNetworkOwner(nil, nil)
	o.QualificationChanged(true)
	epoch, ready := o.RecoveryCandidate()
	if !ready {
		t.Fatal("qualification did not create a recovery candidate")
	}
	// Recovery has completed its remote/FUSE checks but has not published.
	o.QualificationChanged(false)
	if o.ClearAutoOfflineIfCurrent(epoch) || !pin.IsAutoOffline() {
		t.Fatal("late recovery cleared a completed qualification loss")
	}
	o.QualificationChanged(true)
	epoch, ready = o.RecoveryCandidate()
	if !ready || !o.ClearAutoOfflineIfCurrent(epoch) || pin.IsAutoOffline() {
		t.Fatal("fresh qualified recovery did not clear automatic offline")
	}
	// Interface reset uses the same false qualification callback.
	o.QualificationChanged(false)
	if !pin.IsAutoOffline() || o.ClearAutoOfflineIfCurrent(epoch) {
		t.Fatal("interface loss allowed the previous recovery")
	}
	o.QualificationChanged(true)
	epoch, _ = o.RecoveryCandidate()
	o.ClosePublication()
	if o.ClearAutoOfflineIfCurrent(epoch) || !pin.IsAutoOffline() {
		t.Fatal("late recovery cleared Stop")
	}
	o.QualificationChanged(true)
	if _, ready := o.RecoveryCandidate(); ready {
		t.Fatal("late qualification reopened a stopped owner")
	}
}
