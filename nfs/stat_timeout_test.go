package nfs

import (
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// fuseStatTimeout follows the live link class: 800 ms on a fast or medium
// link, 2 s on a slow, metered or high-latency one. It used to be frozen at
// process start (JM_WAN_MODE, set by nothing), so a Mac that moved from the
// office LAN to a hotel link kept the 800 ms LAN bound.
func TestStatTimeoutFollowsLiveLinkClass(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "")
	t.Setenv("JM_WAN_MODE", "1") // the dead switch must not matter
	p := netprofile.Default()
	p.ResetForTransportChange()
	t.Cleanup(func() { p.ForceClass(nil); p.ResetForTransportChange() })

	want := map[netprofile.LinkClass]time.Duration{
		netprofile.ClassFast:    800 * time.Millisecond,
		netprofile.ClassMedium:  800 * time.Millisecond,
		netprofile.ClassSlow:    2 * time.Second,
		netprofile.ClassMetered: 2 * time.Second,
	}
	// Order matters: LAN → abroad → LAN proves the bound moves both ways live.
	for _, c := range []netprofile.LinkClass{netprofile.ClassFast, netprofile.ClassSlow, netprofile.ClassMedium, netprofile.ClassMetered, netprofile.ClassFast} {
		c := c
		p.ForceClass(&c)
		if got := fuseStatTimeout(); got != want[c] {
			t.Errorf("class %v: fuseStatTimeout = %v, want %v", c, got, want[c])
		}
		if got := mutationOpTimeout(); got < fuseStatTimeout() {
			t.Errorf("class %v: mutation bound %v below stat bound %v", c, got, fuseStatTimeout())
		}
	}

	// High latency alone (measured RTT, class not slow) also widens it.
	fast := netprofile.ClassFast
	p.ForceClass(&fast)
	for i := 0; i < 6; i++ {
		p.ObserveRTT(300 * time.Millisecond)
	}
	if !p.HighLatency() {
		t.Fatal("precondition: profile did not enter high latency")
	}
	if got := fuseStatTimeout(); got != 2*time.Second {
		t.Errorf("high-latency fuseStatTimeout = %v, want 2s", got)
	}
	p.ResetForTransportChange()
	if got := fuseStatTimeout(); got != 800*time.Millisecond {
		t.Errorf("after transport change fuseStatTimeout = %v, want 800ms", got)
	}
}

func TestStatTimeoutExplicitOverrideWins(t *testing.T) {
	p := netprofile.Default()
	slow := netprofile.ClassSlow
	p.ForceClass(&slow)
	t.Cleanup(func() { p.ForceClass(nil) })
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "1234")
	if got := fuseStatTimeout(); got != 1234*time.Millisecond {
		t.Fatalf("override: %v, want 1.234s", got)
	}
	for _, bad := range []string{"garbage", "0", "-5"} {
		t.Setenv("JM_FUSE_OP_TIMEOUT_MS", bad)
		if got := fuseStatTimeout(); got != 2*time.Second {
			t.Errorf("invalid override %q gave %v, want the slow-class 2s", bad, got)
		}
	}
	restore := setFUSEStatTimeoutForTest(50 * time.Millisecond)
	if got := fuseStatTimeout(); got != 50*time.Millisecond {
		t.Errorf("test override: %v", got)
	}
	restore()
	if got := fuseStatTimeout(); got != 2*time.Second {
		t.Errorf("after restore: %v, want 2s", got)
	}
}
