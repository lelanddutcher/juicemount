//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/procid"
)

// The mount of a killed service is gone, but the volume's owner still holds its
// lifetime lock. While it can live the service waits. When it hangs in its end
// the status says so, and nothing starts beside it. When it does end after all,
// the volume comes back by itself.
func TestAnOwnerThatHangsInItsEndIsNamed(t *testing.T) {
	l := newLostHelper(t)
	recoveryPacing(t, 0, time.Millisecond)
	l.lists, l.unmounts = 0, 1
	desired, err := readServingDesired()
	if err != nil {
		t.Fatal(err)
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		t.Fatal(err)
	}
	lifetime, err := acquireOwnerLifetime(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { lifetime.close() }()
	oldAbandoned, oldGone, oldWait := selectedOwnerAbandoned, ownerProcessGone, waitForRecovery
	t.Cleanup(func() { selectedOwnerAbandoned, ownerProcessGone, waitForRecovery = oldAbandoned, oldGone, oldWait })
	inspectRecoveryOwner = func(ServerConfig) (volumeOwnerIntent, error) { return volumeOwnerIntent{}, errors.New("no answer") }
	selectedOwnerAbandoned = func(volumeOwnerIntent) bool {
		free, err := acquireOwnerLifetime(scope)
		if err == nil {
			free.close()
		}
		return err == nil
	}
	process, gone := procid.ID{PID: 4711, Start: 7}, false
	ownerProcessGone = func(id procid.ID) bool { return id == process && gone }
	other := desired.Owner
	other.Instance = "another"

	var seen []string
	steps := []func(){
		func() { noteOwnerProcess(lifetime, desired.Owner, process) }, // after "no note"
		func() { gone = true },                                        // after "it lives"
		func() { noteOwnerProcess(lifetime, other, process) },         // after "it hangs"
		func() { noteOwnerProcess(lifetime, desired.Owner, process) }, // after "the note of another owner"
		func() { // after "it hangs"
			if l.starts != 0 {
				t.Error("started beside an owner that holds its lock")
			}
			lifetime.close()
		},
	}
	waitForRecovery = func(ctx context.Context, _ time.Duration) bool {
		if len(seen) == len(steps) {
			t.Error("the volume did not come back")
			return false
		}
		seen = append(seen, recoveryStatus())
		steps[len(seen)-1]()
		return true
	}
	resumeConfirmedServingOnce(context.Background())
	want := []string{recoveryHeldByOwner, recoveryHeldByOwner, recoveryHeldByEnding, recoveryHeldByOwner, recoveryHeldByEnding}
	if len(seen) != len(want) {
		t.Fatalf("status %q", seen)
	}
	for i := range want {
		if len(seen[i]) < len(want[i]) || seen[i][:len(want[i])] != want[i] {
			t.Errorf("look %d: %q, want %q", i, seen[i], want[i])
		}
	}
	if l.starts != 1 || recoveryStatus() != "resumed" || ownerHangsInItsEnd(desired.Owner) {
		t.Fatalf("starts=%d status=%s", l.starts, recoveryStatus())
	}
}
