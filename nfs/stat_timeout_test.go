package nfs

import (
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// fuseStatTimeout is 800 ms on every link. The dead JM_WAN_MODE switch (read
// once at start, set by nothing a shipped app reaches) no longer moves it, and
// neither does the link class: the budgets that need more on a far link
// (READ open, mutation, warmers) adapt on their own, and coldListGateWait and
// the Lstat/Stat fallbacks scale with this bound.
func TestStatTimeoutStaysAt800msOnEveryLink(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "")
	t.Setenv("JM_WAN_MODE", "1") // the dead switch must not matter
	p := netprofile.Default()
	p.ResetForTransportChange()
	t.Cleanup(func() { p.ForceClass(nil); p.ResetForTransportChange() })

	for _, c := range []netprofile.LinkClass{netprofile.ClassFast, netprofile.ClassMedium, netprofile.ClassSlow, netprofile.ClassMetered} {
		c := c
		p.ForceClass(&c)
		if got := fuseStatTimeout(); got != 800*time.Millisecond {
			t.Errorf("class %v: fuseStatTimeout = %v, want 800ms", c, got)
		}
		if got := coldListGateWait(); got != 3200*time.Millisecond {
			t.Errorf("class %v: coldListGateWait = %v, want 3.2s", c, got)
		}
	}
	fast := netprofile.ClassFast
	p.ForceClass(&fast)
	for i := 0; i < 6; i++ {
		p.ObserveRTT(300 * time.Millisecond)
	}
	if !p.HighLatency() {
		t.Fatal("precondition: profile did not enter high latency")
	}
	if got := fuseStatTimeout(); got != 800*time.Millisecond {
		t.Errorf("high latency: fuseStatTimeout = %v, want 800ms", got)
	}
	// The far-link budgets still adapt independently.
	if got := warmOpTimeout(); got < 2*time.Second {
		t.Errorf("high latency: warmOpTimeout = %v, want >= 2s", got)
	}
	if got := readOpenTimeout(); got != slowReadOpenTimeout {
		t.Errorf("high latency: readOpenTimeout = %v, want %v", got, slowReadOpenTimeout)
	}
}

func TestStatTimeoutExplicitOverrideWins(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "1234")
	if got := fuseStatTimeout(); got != 1234*time.Millisecond {
		t.Fatalf("override: %v, want 1.234s", got)
	}
	for _, bad := range []string{"garbage", "0", "-5"} {
		t.Setenv("JM_FUSE_OP_TIMEOUT_MS", bad)
		if got := fuseStatTimeout(); got != 800*time.Millisecond {
			t.Errorf("invalid override %q gave %v, want 800ms", bad, got)
		}
	}
	restore := setFUSEStatTimeoutForTest(50 * time.Millisecond)
	if got := fuseStatTimeout(); got != 50*time.Millisecond {
		t.Errorf("test override: %v", got)
	}
	restore()
	if got := fuseStatTimeout(); got != 800*time.Millisecond {
		t.Errorf("after restore: %v, want 800ms", got)
	}
}

// A cache-miss Lstat whose no-follow probe times out answers JUKEBOX at once.
// It used to fall through to Stat and spend a second full bound on the same
// wedged mount (1.6 s instead of 0.8 s at the default).
func TestStatLstatProbeTimeoutAnswersJukeboxOnce(t *testing.T) {
	jfs, _, _ := newDirRefreshHarness(t)
	const bound = 150 * time.Millisecond
	t.Cleanup(setFUSEStatTimeoutForTest(bound))

	// Hold every nfsLstatGate slot: both the Lstat probe and a Stat fallback
	// wait the full bound for a slot, like a wedged mount.
	held := 0
	for len(nfsLstatGate) < cap(nfsLstatGate) {
		nfsLstatGate <- struct{}{}
		held++
	}
	t.Cleanup(func() {
		for i := 0; i < held; i++ {
			<-nfsLstatGate
		}
	})

	// The fastest of three: a busy machine can hold up one call, but a second
	// bound makes every call slow.
	elapsed := time.Hour
	for i := 0; i < 3 && elapsed >= 2*bound; i++ {
		start := time.Now()
		_, err := jfs.Lstat("cold/clip.mov")
		elapsed = min(elapsed, time.Since(start))
		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("Lstat = %v, want errFUSETimeout (JUKEBOX)", err)
		}
	}
	if elapsed >= 2*bound {
		t.Fatalf("Lstat took %v: it waited a second bound in Stat (bound %v)", elapsed, bound)
	}
}
