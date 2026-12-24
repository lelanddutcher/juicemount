package main

import (
	"os"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
	"github.com/lelanddutcher/juicemount/internal/privatefile/forkstorm"
)

// The hand-over and every Start take the owner's lifetime lock right after an
// earlier owner released it. A child that is just starting must not keep it.
func TestOwnerLifetimeIsFreeAfterClose(t *testing.T) {
	root, err := os.MkdirTemp("", "jm-lock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	scope := appisolation.Scope{Root: root}
	forkstorm.Relock(t, func() error {
		l, err := acquireOwnerLifetime(scope)
		if err == nil {
			l.close()
		}
		return err
	})
	forkstorm.Relock(t, func() error {
		f, err := openExistingRecoveryFence(scope, ownerLifetimeLeaf)
		if err == nil {
			_ = privatefile.CloseLock(f)
		}
		return err
	})
}
