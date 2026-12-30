package nfs

import (
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

func TestReadaheadSequentialDetection(t *testing.T) {
	rm := newReadaheadForTest(t.TempDir(), nil)
	defer rm.Stop()

	inode := uint64(42)

	// Simulate sequential reads (4MB blocks)
	for i := 0; i < 10; i++ {
		offset := int64(i) * readaheadBlockSize
		rm.OnRead(inode, offset, readaheadBlockSize, "test/file.mov")
	}

	triggered, prefetched := rm.Stats()
	t.Logf("Readahead stats: triggered=%d, prefetched=%d blocks", triggered, prefetched)

	if triggered == 0 {
		t.Fatal("expected readahead to trigger on sequential pattern")
	}
}

func TestReadaheadRandomNoTrigger(t *testing.T) {
	rm := newReadaheadForTest(t.TempDir(), nil)
	defer rm.Stop()

	inode := uint64(42)

	// Simulate random reads (not sequential)
	offsets := []int64{100 << 20, 5 << 20, 200 << 20, 50 << 20, 300 << 20}
	for _, off := range offsets {
		rm.OnRead(inode, off, readaheadBlockSize, "test/file.mov")
	}

	triggered, _ := rm.Stats()
	if triggered != 0 {
		t.Fatalf("readahead should NOT trigger on random access, got triggered=%d", triggered)
	}
}

// slowProfile builds a *netprofile.Profile pinned to ClassSlow (SeqThreshold=4,
// the smallPreviewRunBlocks guard = 6) for the S2 short-run-guard tests.
func slowProfile(t *testing.T) *netprofile.Profile {
	t.Helper()
	p := netprofile.New()
	c := netprofile.ClassSlow
	p.ForceClass(&c)
	return p
}

// TestReadaheadServerKillSwitch (S2): JM_SERVER_READAHEAD=0 disables ALL server
// prefetch scheduling — even a long sequential run never trips.
func TestReadaheadServerKillSwitch(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "0")
	rm := newReadaheadForTest(t.TempDir(), nil)
	defer rm.Stop()

	inode := uint64(77)
	for i := 0; i < 20; i++ {
		rm.OnRead(inode, int64(i)*readaheadBlockSize, readaheadBlockSize, "test/file.mov")
	}
	if triggered, _ := rm.Stats(); triggered != 0 {
		t.Fatalf("kill-switch on: triggered=%d, want 0 (no scheduling)", triggered)
	}
	// The kill-switch returns before taking the tracker lock — no tracker created.
	rm.mu.Lock()
	n := len(rm.trackers)
	rm.mu.Unlock()
	if n != 0 {
		t.Fatalf("kill-switch created %d trackers, want 0 (early return before lock)", n)
	}
}

// TestReadaheadShortRunGuard (S2): on a SLOW link a SHORT sequential run (a
// preview probe, hits 4–5) is suppressed — no trigger, the suppressed counter
// rises; a LONGER run (hits ≥6) escalates normally.
func TestReadaheadShortRunGuard(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "") // ensure enabled

	// Short run: 5 sequential blocks. SeqThreshold(slow)=4 trips at hit 4, but
	// the guard (6) suppresses hits 4 and 5 as preview probes.
	shortRM := newReadaheadForTest(t.TempDir(), slowProfile(t))
	defer shortRM.Stop()

	before := metrics.Default().Snapshot().ReadaheadSuppressed
	inode := uint64(101)
	for i := 0; i < 5; i++ {
		shortRM.OnRead(inode, int64(i)*readaheadBlockSize, readaheadBlockSize, "test/preview.mov")
	}
	if triggered, _ := shortRM.Stats(); triggered != 0 {
		t.Fatalf("short run on slow link: triggered=%d, want 0 (guard suppresses preview probe)", triggered)
	}
	if got := metrics.Default().Snapshot().ReadaheadSuppressed - before; got == 0 {
		t.Fatal("short run on slow link did not increment readahead_suppressed")
	}

	// Long run: 12 sequential blocks. Once the run passes the guard (6) the
	// trip escalates.
	longRM := newReadaheadForTest(t.TempDir(), slowProfile(t))
	defer longRM.Stop()
	inode2 := uint64(202)
	for i := 0; i < 12; i++ {
		longRM.OnRead(inode2, int64(i)*readaheadBlockSize, readaheadBlockSize, "test/reel.mov")
	}
	if triggered, _ := longRM.Stats(); triggered == 0 {
		t.Fatal("long sequential run on slow link never escalated past the guard")
	}
}

// A metered link must not turn a preview-sized run into speculative traffic,
// but a real sequential read must retain one bounded request in flight. This
// guards the cellular failure where disabling readahead serialized foreground
// subreads and used only a fraction of the available pipe.
func TestMeteredReadaheadStartsOnlyAfterStrongSequentialSignal(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	p := netprofile.New()
	c := netprofile.ClassMetered
	p.ForceClass(&c)
	rm := newReadaheadForTest(t.TempDir(), p)
	defer rm.Stop()

	inode := uint64(252)
	for i := 0; i < 6; i++ { // five sequential hits: still below threshold six
		rm.OnRead(inode, int64(i)*readaheadBlockSize, readaheadBlockSize, "test/preview.mov")
	}
	if triggered, _ := rm.Stats(); triggered != 0 {
		t.Fatalf("metered preview run triggered %d prefetches, want 0", triggered)
	}

	rm.OnRead(inode, 6*readaheadBlockSize, readaheadBlockSize, "test/reel.mov")
	if triggered, _ := rm.Stats(); triggered != 1 {
		t.Fatalf("metered sequential run triggered %d prefetches, want exactly 1", triggered)
	}
}

// Production NFS reads reach ReadaheadManager as 256 KiB subreads, not as the
// 4 MiB synthetic blocks used by the original tests. A real 1 MiB sequential
// demand must start one bounded WAN prefetch even though the historical six-hit
// guard has not fired; a smaller Finder-style probe must remain speculative-
// traffic-free.
func TestMeteredReadaheadRecognizesSubdividedOneMiBRun(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	p := netprofile.New()
	c := netprofile.ClassMetered
	p.ForceClass(&c)
	rm := newReadaheadForTest(t.TempDir(), p)
	defer rm.Stop()

	const chunk = 256 << 10
	inode := uint64(253)
	for i := 0; i < 3; i++ {
		rm.OnRead(inode, int64(i)*chunk, chunk, "test/preview.mov")
	}
	if triggered, _ := rm.Stats(); triggered != 0 {
		t.Fatalf("sub-1MiB preview triggered %d prefetches, want 0", triggered)
	}

	rm.OnRead(inode, 3*chunk, chunk, "test/reel.mov")
	if triggered, _ := rm.Stats(); triggered != 1 {
		t.Fatalf("1MiB sequential WAN run triggered %d prefetches, want exactly 1", triggered)
	}
}

// TestReadaheadGuardOffOnFastLink (S2): the guard is DISABLED on a fast link —
// a fast-class run trips exactly as before (10GbE behavior unchanged). A short
// run of SeqThreshold(fast)=2 blocks must trip.
func TestReadaheadGuardOffOnFastLink(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	p := netprofile.New()
	c := netprofile.ClassFast
	p.ForceClass(&c)

	rm := newReadaheadForTest(t.TempDir(), p)
	defer rm.Stop()

	inode := uint64(303)
	// Fast SeqThreshold=2; a short 3-block run must trip (guard is 0 on fast).
	for i := 0; i < 3; i++ {
		rm.OnRead(inode, int64(i)*readaheadBlockSize, readaheadBlockSize, "test/file.mov")
	}
	if triggered, _ := rm.Stats(); triggered == 0 {
		t.Fatal("fast link: short run did not trip — the guard must be disabled on fast (10GbE unchanged)")
	}
}

func TestReadaheadCleanup(t *testing.T) {
	oldTTL := trackerTTL
	trackerTTL = 50 * time.Millisecond
	t.Cleanup(func() { trackerTTL = oldTTL })

	rm := newReadaheadForTest(t.TempDir(), nil)
	defer rm.Stop()

	// Add some trackers
	rm.OnRead(1, 0, 4096, "a.txt")
	rm.OnRead(2, 0, 4096, "b.txt")

	rm.mu.Lock()
	count := len(rm.trackers)
	rm.mu.Unlock()

	if count != 2 {
		t.Fatalf("expected 2 trackers, got %d", count)
	}

	// Force age the trackers
	rm.mu.Lock()
	for _, tr := range rm.trackers {
		tr.lastAccess = time.Now().Add(-2 * trackerTTL)
	}
	rm.mu.Unlock()

	// Wait for cleanup ticker to evict stale trackers.
	deadline := time.Now().Add(2 * time.Second)
	for {
		rm.mu.Lock()
		count = len(rm.trackers)
		rm.mu.Unlock()
		if count == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if count != 0 {
		t.Fatalf("expected 0 trackers after cleanup, got %d", count)
	}
}
