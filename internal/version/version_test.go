package version

import "testing"

func TestReleaseVersionOfRecord(t *testing.T) {
	if Version != "0.5.2" {
		t.Fatalf("Version = %q, want 0.5.2", Version)
	}
	if Commit == "" {
		t.Fatal("Commit must never be empty")
	}
}
