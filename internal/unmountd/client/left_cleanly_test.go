package client

import "testing"

func TestLeftCleanly(t *testing.T) {
	for _, tc := range []struct {
		out  Outcome
		want bool
	}{
		{Outcome{State: "RETIRED", Reason: ReasonUnmounted, Syscalls: 1}, true},
		{Outcome{State: "RETIRED", Reason: ReasonUnmounted, Syscalls: 3, Forced: true}, false},
		{Outcome{State: "RETIRED", Reason: "fsid absent"}, false}, // somebody else took it away
		{Outcome{State: "RETIRED", Reason: "fsid absent", Syscalls: 1}, false},
		{Outcome{State: "RETIRED"}, false}, // an older helper
		{Outcome{State: "ANOMALY", Reason: ReasonUnmounted}, false},
	} {
		if got := tc.out.LeftCleanly(); got != tc.want {
			t.Errorf("%+v: %v", tc.out, got)
		}
	}
}
