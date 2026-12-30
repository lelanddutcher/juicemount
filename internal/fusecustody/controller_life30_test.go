package fusecustody

import (
	"testing"
	"time"
)

// TestLIFE30SessionAbandonKillsStuckCustodianAndSettles verifies that Session
// implements Abandon so helper-retired FUSE mounts can terminate and reap a
// stuck custodian child instead of failing with "no Abandon" on shutdown.
func TestLIFE30SessionAbandonKillsStuckCustodianAndSettles(t *testing.T) {
	s := startTestSession(t, "permission_hold")
	if s.Settled() {
		t.Fatal("live custodian reported settled before Abandon")
	}
	if err := s.Abandon(helperBound); err != nil {
		t.Fatalf("Abandon failed: %v", err)
	}
	if !s.Settled() {
		t.Fatal("session did not report settled after Abandon")
	}
	// Idempotent second Abandon must also succeed immediately.
	start := time.Now()
	if err := s.Abandon(time.Second); err != nil {
		t.Fatalf("second Abandon failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("second Abandon blocked for %v", elapsed)
	}
}
