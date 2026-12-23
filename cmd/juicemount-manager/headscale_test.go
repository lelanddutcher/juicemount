package main

import (
	"os/exec"
	"testing"
	"time"
)

func TestHeadscaleStartupTimeoutCoversColdPersistentState(t *testing.T) {
	// The release NAS took more than ten seconds to open its persisted state
	// while the ZFS pool was under load. Pin a real cold-start margin so this
	// cannot regress to the former kill-before-listen behavior.
	if hsStartupTimeout < 30*time.Second {
		t.Fatalf("headscale startup timeout = %s, want at least 30s", hsStartupTimeout)
	}
}

func TestHeadscaleUserAlreadyExists(t *testing.T) {
	for _, tc := range []struct {
		name string
		out  string
		want bool
	}{
		{name: "created", out: "User created", want: false},
		{name: "legacy already exists", out: "user jm already exists", want: true},
		{name: "grpc unique constraint", out: "Error: creating user: rpc error: code = Internal desc = creating user: constraint failed: UNIQUE constraint failed: users.name (2067)", want: true},
		{name: "unrelated constraint", out: "constraint failed: FOREIGN KEY constraint failed", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := headscaleUserAlreadyExists(tc.out); got != tc.want {
				t.Fatalf("headscaleUserAlreadyExists(%q) = %v, want %v", tc.out, got, tc.want)
			}
		})
	}
}

// Every headscale command inherits the setting, and an operator's own value stays.
func TestHeadscaleDoesNotAskForUpdates(t *testing.T) {
	for own, want := range map[string]string{"": "true", "false": "false"} {
		t.Setenv("HEADSCALE_DISABLE_CHECK_UPDATES", own)
		newHeadscaleSupervisor()
		out, err := exec.Command("sh", "-c", "printf %s \"$HEADSCALE_DISABLE_CHECK_UPDATES\"").Output()
		if err != nil || string(out) != want {
			t.Errorf("own value %q: a command sees %q (%v), want %q", own, out, err, want)
		}
	}
}
