package unmountd

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// LIFE-7: a problem report must say who registered a mount and why it was
// unmounted or forced. The helper's log writer sees these lines.
func TestLogSaysWhoRegisteredAndWhyItForced(t *testing.T) {
	var mu sync.Mutex
	var log strings.Builder
	svc, _ := newTestService(t, newFake(rootEntry(), ourEntry()), nil)
	svc.logf = func(f string, a ...any) { mu.Lock(); defer mu.Unlock(); fmt.Fprintf(&log, f+"\n", a...) }
	mustRegister(t, svc, nfsRegister("op1"))
	if out, err := retire(t, svc, "op1", RetireRequest{Liveness: LivenessAlive, EjectNow: true}, 2*time.Second); err != nil || !out.Forced {
		t.Fatalf("eject now: %+v %v", out, err)
	}
	for _, want := range []string{"registered op=op1 fsid=" + ourFSID.String(), "by uid=", "retire requested uid=",
		"eject_now=true", "forcing op=op1", "op=op1 finished state=" + string(StateRetired)} {
		if !waitFor(t, time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return strings.Contains(log.String(), want) }) {
			t.Fatalf("log lacks %q:\n%s", want, log.String())
		}
	}
}
