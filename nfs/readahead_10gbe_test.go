package nfs

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

type prefetchMockEngine struct {
	*poolMockEngine
	mu         sync.Mutex
	prefetchFn func(ctx context.Context, ref NodeRef, off, length int64) error
	calls      []prefetchCall
}

type prefetchCall struct {
	ino    uint64
	off    int64
	length int64
}

func (e *prefetchMockEngine) Prefetch(ctx context.Context, ref NodeRef, off, length int64) error {
	e.mu.Lock()
	e.calls = append(e.calls, prefetchCall{ino: ref.Ino, off: off, length: length})
	fn := e.prefetchFn
	e.mu.Unlock()
	if fn != nil {
		return fn(ctx, ref, off, length)
	}
	return nil
}

func (e *prefetchMockEngine) snapshotCalls() []prefetchCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]prefetchCall, len(e.calls))
	copy(out, e.calls)
	return out
}

func fastProfile(t *testing.T) *netprofile.Profile {
	t.Helper()
	p := netprofile.New()
	c := netprofile.ClassFast
	p.ForceClass(&c)
	return p
}

func TestReadaheadDirectPrefetchAndENOSYSFallback(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	t.Run("direct-prefetch-skips-open", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()

		rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
		defer rm.Stop()
		rm.shareReads(pool)

		const inode = uint64(701)
		const fileSize = int64(10 << 20) // 2.5 blocks -> only block at 8 MiB (2 MiB) ahead of 4..8 MiB
		for i := 0; i < 3; i++ {
			rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "clip.mov", fileSize)
		}
		waitWindowIdle(t, rm, inode)

		if opens := eng.opens.Load(); opens != 0 {
			t.Fatalf("direct Prefetch opened %d ReadHandles, want 0", opens)
		}
		calls := eng.snapshotCalls()
		sort.Slice(calls, func(i, j int) bool { return calls[i].off < calls[j].off })
		if len(calls) != 2 {
			t.Fatalf("direct Prefetch calls = %+v, want 2 blocks (4MiB and 8MiB)", calls)
		}
		if calls[0].off != 4<<20 || calls[0].length != 4<<20 {
			t.Fatalf("call[0] = %+v, want off=4MiB len=4MiB", calls[0])
		}
		if calls[1].off != 8<<20 || calls[1].length != 2<<20 {
			t.Fatalf("call[1] = %+v, want off=8MiB len=2MiB (clamped to EOF)", calls[1])
		}
	})

	t.Run("enosys-falls-back-to-readat", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		var readCalls atomic.Int64
		eng.openFn = func(context.Context, NodeRef, int) (ReadHandle, EngineAttr, error) {
			return &enosysFallbackHandle{ino: 702, reads: &readCalls}, EngineAttr{Ino: 702, Size: 16 << 20, Mode: 0o644}, nil
		}
		eng.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
			return syscall.ENOSYS
		}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()

		rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
		defer rm.Stop()
		rm.shareReads(pool)

		const inode = uint64(702)
		for i := 0; i < 3; i++ {
			rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "fallback.mov", 16<<20)
		}
		waitWindowIdle(t, rm, inode)

		if readCalls.Load() == 0 {
			t.Fatal("ENOSYS from Prefetch did not fall back to ReadAt")
		}
		if eng.opens.Load() == 0 {
			t.Fatal("ENOSYS fallback did not lazily open a ReadHandle")
		}
	})
}

type enosysFallbackHandle struct {
	ino   uint64
	reads *atomic.Int64
}

func (h *enosysFallbackHandle) Ino() uint64   { return h.ino }
func (h *enosysFallbackHandle) Epoch() uint64 { return 1 }
func (h *enosysFallbackHandle) ReadAt(_ context.Context, p []byte, _ int64) (int, error) {
	h.reads.Add(1)
	return len(p), nil
}
func (h *enosysFallbackHandle) Stat(context.Context) (EngineAttr, error) {
	return EngineAttr{Ino: h.ino, Size: 16 << 20, Mode: 0o644}, nil
}
func (h *enosysFallbackHandle) Close() error { return nil }

func TestReadaheadEOFClamping(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)

	const inode = uint64(703)
	const fileSize = int64(8 << 20)
	// Reading inside block 1 (4..8 MiB) on an 8 MiB file must not schedule anything at >= 8 MiB.
	rm.OnReadSized(inode, 4<<20, 1<<20, "exact8m.mov", fileSize)
	rm.OnReadSized(inode, 5<<20, 1<<20, "exact8m.mov", fileSize)
	rm.OnReadSized(inode, 6<<20, 1<<20, "exact8m.mov", fileSize)
	waitWindowIdle(t, rm, inode)

	if calls := eng.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("expected 0 prefetch calls past 8 MiB EOF, got %+v", calls)
	}
}

func TestReadaheadLiftsWindowCapWithoutFUSE(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	fastPol := fastProfile(t).Readahead()
	if !fastPol.ParallelFetch || fastPol.Blocks != 16 || fastPol.Workers != 8 {
		t.Fatalf("unexpected fast policy %+v", fastPol)
	}

	// UsesFUSE=true keeps conservative FUSE gate cap (< 16).
	fuseEng := newPoolMockEngine()
	fuseEng.caps = EngineCaps{UsesFUSE: true, ReadLaneWidth: 16}
	fusePool := newReadHandlePool(fuseEng, 0, 0)
	defer fusePool.Stop()
	fuseRM := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	defer fuseRM.Stop()
	fuseRM.shareReads(fusePool)
	if got := fuseRM.windowBlockCap(fastPol); got > 7 {
		t.Fatalf("UsesFUSE=true windowBlockCap = %d, want <= 7", got)
	}

	// UsesFUSE=false lifts windowBlockCap to pol.Workers (8 on ClassFast, 4 on
	// ClassSlow), strictly above the FUSE gate cap without exceeding pol.Workers.
	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	var inflight, peak atomic.Int32
	gate := make(chan struct{})
	allEight := make(chan struct{})
	eng.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
		cur := inflight.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		if cur == 8 {
			select {
			case <-allEight:
			default:
				close(allEight)
			}
		}
		<-gate
		inflight.Add(-1)
		return nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)
	if got := rm.windowBlockCap(fastPol); got != 8 {
		t.Fatalf("UsesFUSE=false ClassFast windowBlockCap = %d, want 8 (pol.Workers)", got)
	}
	if got := rm.windowBlockCap(slowProfile(t).Readahead()); got != 4 {
		t.Fatalf("UsesFUSE=false ClassSlow windowBlockCap = %d, want 4 (pol.Workers)", got)
	}

	const inode = uint64(704)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "big.mov", 128<<20)
	}
	select {
	case <-allEight:
	case <-time.After(3 * time.Second):
		close(gate)
		t.Fatalf("peak concurrent prefetch blocks = %d, want 8", peak.Load())
	}
	if peak.Load() > 8 {
		close(gate)
		t.Fatalf("peak concurrent prefetch blocks = %d, exceeded pol.Workers=8", peak.Load())
	}
	close(gate)
	waitWindowIdle(t, rm, inode)
}

func TestReadaheadInflightBlockDedup(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	entered := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	counts := map[int64]int{}
	var conc4M, maxConc4M atomic.Int32
	eng.prefetchFn = func(_ context.Context, _ NodeRef, off, _ int64) error {
		mu.Lock()
		counts[off]++
		mu.Unlock()
		if off == 4<<20 {
			if c := conc4M.Add(1); c > maxConc4M.Load() {
				maxConc4M.Store(c)
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
			conc4M.Add(-1)
		}
		return nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)

	const inode = uint64(705)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "dedup.mov", 128<<20)
	}
	<-entered

	// Wait until round 1 finishes claiming its remaining blocks AND every
	// non-blocked round-1 goroutine (including 8 MiB) has left inflightBlocks,
	// so only 4 MiB remains in flight when round 2 starts.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rm.mu.Lock()
		pumping := rm.trackers[inode].pumping
		inflight := len(rm.inflightBlocks)
		rm.mu.Unlock()
		if !pumping && inflight == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Seek back then re-trigger while block 4 MiB is still in flight; dedup
	// must skip 4 MiB instead of issuing a duplicate concurrent fetch.
	rm.OnReadSized(inode, 100<<20, 1<<20, "dedup.mov", 128<<20)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "dedup.mov", 128<<20)
	}

	// Wait for round 2 to reach block 8 MiB while 4 MiB is still in flight.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		c8 := counts[8<<20]
		mu.Unlock()
		if c8 >= 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	mu.Lock()
	got4M := counts[4<<20]
	got8M := counts[8<<20]
	mu.Unlock()
	close(release)
	waitWindowIdle(t, rm, inode)

	// L1: inflightBlocks must be empty immediately after rounds settle.
	rm.mu.Lock()
	remainingInflight := len(rm.inflightBlocks)
	rm.mu.Unlock()
	if remainingInflight != 0 {
		t.Fatalf("inflightBlocks not cleared after completion: %d", remainingInflight)
	}
	if maxConc4M.Load() > 1 {
		t.Fatalf("block 4 MiB peak concurrency = %d, want 1", maxConc4M.Load())
	}
	if got8M < 2 || got4M != 1 {
		t.Fatalf("while 4 MiB was in flight: counts[4MiB]=%d (want 1) counts[8MiB]=%d (want >=2)", got4M, got8M)
	}
}

// C1 regression: two concurrent streams saturating windowCapOverride=2 must not
// deadlock stream 2 when admitWindowBlock returns false with inflight==0.
func TestReadaheadNoDeadlockWhenWindowSlotsSaturated(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	twoInflight := make(chan struct{})
	release := make(chan struct{})
	var count atomic.Int32
	eng.prefetchFn = func(ctx context.Context, _ NodeRef, _, _ int64) error {
		if count.Add(1) == 2 {
			close(twoInflight)
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	rm.windowCapOverride = 2
	rm.shareReads(pool)

	// Stream 1 saturates both manager-wide window slots.
	for i := 0; i < 3; i++ {
		rm.OnReadSized(710, int64(i)*1<<20, 1<<20, "s1.mov", 64<<20)
	}
	select {
	case <-twoInflight:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("stream 1 never saturated windowCapOverride=2")
	}

	// Stream 2 triggers while all slots are busy (inflight==0 for stream 2);
	// its pump must exit immediately rather than deadlocking on <-done.
	for i := 0; i < 3; i++ {
		rm.OnReadSized(711, int64(i)*1<<20, 1<<20, "s2.mov", 64<<20)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rm.mu.Lock()
		tr := rm.trackers[711]
		pumping := tr != nil && tr.pumping
		rm.mu.Unlock()
		if !pumping {
			break
		}
		time.Sleep(time.Millisecond)
	}
	rm.mu.Lock()
	stillPumping := rm.trackers[711].pumping
	rm.mu.Unlock()
	if stillPumping {
		close(release)
		t.Fatal("stream 2 deadlocked (still pumping with saturated slots)")
	}

	close(release)
	stopped := make(chan struct{})
	go func() {
		rm.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("rm.Stop deadlocked with saturated window slots")
	}
}

// C2 regression: simulated ClassBulk=2 returning EAGAIN on blocks 3..8 must roll
// back tr.windowNext to the lowest shed offset so zero blocks are skipped.
func TestReadaheadEAGAINShedRollsBackWindowNext(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	bulkSem := make(chan struct{}, 2)
	var rejectExtra atomic.Bool
	rejectExtra.Store(true)
	var mu sync.Mutex
	succeeded := map[int64]bool{}
	eng.prefetchFn = func(_ context.Context, _ NodeRef, off, _ int64) error {
		if rejectExtra.Load() {
			select {
			case bulkSem <- struct{}{}:
				defer func() { <-bulkSem }()
				time.Sleep(15 * time.Millisecond)
			default:
				return syscall.EAGAIN
			}
		}
		mu.Lock()
		succeeded[off] = true
		mu.Unlock()
		return nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)

	const inode = uint64(712)
	const fileSize = int64(36 << 20) // blocks 4..32 MiB ahead of [0..3 MiB]
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "bulk.mov", fileSize)
	}
	waitWindowIdle(t, rm, inode)

	rm.mu.Lock()
	rolledBackNext := rm.trackers[inode].windowNext
	rm.mu.Unlock()
	if rolledBackNext >= 36<<20 {
		t.Fatalf("tr.windowNext = %d after EAGAIN sheds, want rollback to lowest shed offset", rolledBackNext)
	}

	// Lift bulk contention and resume sequential reads; all remaining blocks must warm.
	rejectExtra.Store(false)
	rm.OnReadSized(inode, 3<<20, 1<<20, "bulk.mov", fileSize)
	waitWindowIdle(t, rm, inode)

	mu.Lock()
	defer mu.Unlock()
	for off := int64(4 << 20); off < fileSize; off += readaheadBlockSize {
		if !succeeded[off] {
			t.Fatalf("block %d was permanently skipped after EAGAIN rollback (succeeded=%v)", off, succeeded)
		}
	}
}

type statterMockEngine struct {
	*prefetchMockEngine
	statCalls atomic.Int64
	statSize  int64
}

func (e *statterMockEngine) Stat(context.Context, NodeRef) (EngineAttr, error) {
	e.statCalls.Add(1)
	return EngineAttr{Ino: 713, Size: e.statSize, Mode: 0o644}, nil
}

// H2 regression: direct Engine.Prefetch must NOT feed ObserveThroughput or
// promote Medium->Fast on fast warm replies, and fileSize==0 stats once and
// stops cleanly at EOF.
func TestReadaheadDirectPrefetchDoesNotContaminateBandwidthAndStatsZeroSize(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassMedium)

	base := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	base.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	base.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
		time.Sleep(8 * time.Millisecond) // 4 MiB / 8 ms = 500 MiB/s if fed to ObserveThroughput!
		return nil
	}
	eng := &statterMockEngine{prefetchMockEngine: base, statSize: 10 << 20}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	prof := netprofile.New() // unforced ClassMedium
	rm := NewReadaheadManager(t.TempDir(), nil, prof)
	defer rm.Stop()
	rm.shareReads(pool)

	const inode = uint64(713)
	// Call OnRead without fileSize (fileSize == 0).
	for i := 0; i < 5; i++ {
		rm.OnRead(inode, int64(i)*1<<20, 1<<20, "warm.mov")
	}
	waitWindowIdle(t, rm, inode)

	if snap := prof.Snapshot(); snap.HaveBW || prof.Class() != netprofile.ClassMedium {
		t.Fatalf("direct Prefetch contaminated bandwidth: snap=%+v class=%v", snap, prof.Class())
	}
	if sc := eng.statCalls.Load(); sc != 1 {
		t.Fatalf("statCalls = %d, want 1", sc)
	}
	for _, call := range eng.snapshotCalls() {
		if call.off >= eng.statSize {
			t.Fatalf("prefetched past EOF (%d): %+v", eng.statSize, call)
		}
	}
}

// M1 regression: mid-round failover from direct-prefetch (ENOSYS) to a FUSE
// handle must acquire the FUSE data gate (shed when full, run when free).
func TestReadaheadDirectPrefetchFailoverAcquiresFUSEGate(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)
	if !fuseDataGateEnabled {
		t.Skip("FUSE data gate disabled")
	}
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)

	dir := t.TempDir()
	path := filepath.Join(dir, "failover.mov")
	if err := os.WriteFile(path, make([]byte, 8<<20), 0o644); err != nil {
		t.Fatal(err)
	}

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	eng.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
		return syscall.ENOSYS
	}
	eng.openFn = func(context.Context, NodeRef, int) (ReadHandle, EngineAttr, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, EngineAttr{}, err
		}
		return &fuseReadHandle{f: f, ino: 714, epoch: 1}, EngineAttr{Ino: 714, Size: 8 << 20, Mode: 0o644}, nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(dir, nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)

	// Fill the background FUSE gate so ENOSYS failover must shed rather than bypass.
	var releases []func()
	for {
		rel, ok := acquireWindowGate()
		if !ok {
			break
		}
		releases = append(releases, rel)
	}
	defer func() {
		for _, rel := range releases {
			rel()
		}
	}()

	gateSeen := false
	rm.prefetchReadAt = nil
	const inode = uint64(714)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "failover.mov", 8<<20)
	}
	waitWindowIdle(t, rm, inode)

	if _, pref := rm.Stats(); pref != 0 {
		t.Fatalf("failover bypassed full FUSE data gate: prefetched=%d, want 0", pref)
	}

	// Release gate slots and verify failover succeeds now.
	for _, rel := range releases {
		rel()
	}
	releases = nil
	rm.OnReadSized(inode, 3<<20, 1<<20, "failover.mov", 8<<20)
	waitWindowIdle(t, rm, inode)
	if _, pref := rm.Stats(); pref > 0 {
		gateSeen = true
	}
	if !gateSeen {
		t.Fatal("failover did not complete after FUSE data gate freed")
	}
}

// M2 regression: offsets near math.MaxInt64 must never overflow negative.
func TestReadaheadMaxInt64NoOverflow(t *testing.T) {
	if got := alignUpBlock(math.MaxInt64 - 1024); got != math.MaxInt64 || got < 0 {
		t.Fatalf("alignUpBlock(MaxInt64-1024) = %d, want MaxInt64", got)
	}
	if got := advanceBlock(math.MaxInt64 - 1024); got != math.MaxInt64 || got < 0 {
		t.Fatalf("advanceBlock(MaxInt64-1024) = %d, want MaxInt64", got)
	}

	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	rm := newReadaheadForTest(t.TempDir(), fastProfile(t))
	defer rm.Stop()

	rm.OnReadSized(715, math.MaxInt64-3*readaheadBlockSize, 1<<20, "huge.mov", math.MaxInt64)
	rm.OnReadSized(715, math.MaxInt64-2*readaheadBlockSize, 1<<20, "huge.mov", math.MaxInt64)
	rm.OnReadSized(715, math.MaxInt64-1024, 1024, "huge.mov", math.MaxInt64)
	waitWindowIdle(t, rm, 715)
}

// High #1 regression: Round 1 drain-before-release on shed + seekGen guard.
func TestReadaheadSeekGuardAndMultiShedDrain(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)

	t.Run("multi-shed-drains-to-lowest-offset", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		entered4M := make(chan struct{})
		release4M := make(chan struct{})
		shed8M := make(chan struct{})
		eng.prefetchFn = func(_ context.Context, _ NodeRef, off, _ int64) error {
			if off == 4<<20 {
				close(entered4M)
				<-release4M
				return syscall.EAGAIN
			}
			if off == 8<<20 {
				select {
				case <-shed8M:
				default:
					close(shed8M)
				}
				return syscall.EAGAIN
			}
			// Other blocks remain in flight until release4M so claimedTotal
			// does not reach maxBlocks (16) before 8M's fast EAGAIN is handled.
			<-release4M
			return nil
		}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()

		rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
		defer rm.Stop()
		rm.shareReads(pool)

		const inode = uint64(716)
		for i := 0; i < 3; i++ {
			rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "multished.mov", 128<<20)
		}
		<-entered4M
		<-shed8M
		// Give windowBlocks a moment to process 8M's shed while 4M is still draining.
		time.Sleep(20 * time.Millisecond)
		rm.mu.Lock()
		pumpingWhile4MHeld := rm.trackers[inode].pumping
		rm.mu.Unlock()
		if !pumpingWhile4MHeld {
			close(release4M)
			t.Fatal("tr.pumping was released before 4M finished draining")
		}
		close(release4M)
		waitWindowIdle(t, rm, inode)

		rm.mu.Lock()
		next := rm.trackers[inode].windowNext
		rm.mu.Unlock()
		if next != 4<<20 {
			t.Fatalf("tr.windowNext = %d after out-of-order sheds (8M then 4M), want 4MiB", next)
		}
	})

	t.Run("delayed-shed-never-rewinds-post-seek-round", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		entered4M := make(chan struct{})
		release4M := make(chan struct{})
		var round1Done atomic.Bool
		eng.prefetchFn = func(_ context.Context, _ NodeRef, off, _ int64) error {
			if off == 4<<20 && !round1Done.Swap(true) {
				close(entered4M)
				<-release4M
				return syscall.EAGAIN
			}
			return nil
		}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()

		rm := NewReadaheadManager(t.TempDir(), nil, fastProfile(t))
		defer rm.Stop()
		rm.shareReads(pool)

		const inode = uint64(717)
		for i := 0; i < 3; i++ {
			rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "seekguard.mov", 256<<20)
		}
		<-entered4M

		// Seek far forward to 100 MiB and clear pumping on the old round once it exits,
		// or trigger Round 2 at 100..103 MiB right after seek resets seekGen.
		rm.OnReadSized(inode, 100<<20, 1<<20, "seekguard.mov", 256<<20)
		rm.OnReadSized(inode, 101<<20, 1<<20, "seekguard.mov", 256<<20)
		rm.OnReadSized(inode, 102<<20, 1<<20, "seekguard.mov", 256<<20)

		// Now release Round 1's delayed 4 MiB EAGAIN shed.
		close(release4M)
		waitWindowIdle(t, rm, inode)

		rm.mu.Lock()
		next := rm.trackers[inode].windowNext
		rm.mu.Unlock()
		if next < 104<<20 && next != 0 {
			t.Fatalf("delayed Round 1 shed rewound post-seek windowNext to %d", next)
		}
	})
}

// High #2 regression: failover returning epochHandle{ReadHandle: *fuseReadHandle}
// (HybridEngine.OpenRead wrapper) must still enforce the FUSE data gate.
func TestReadaheadFailoverEpochHandleAcquiresFUSEGate(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassFast)
	if !fuseDataGateEnabled {
		t.Skip("FUSE data gate disabled")
	}
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)

	dir := t.TempDir()
	path := filepath.Join(dir, "epoch_failover.mov")
	if err := os.WriteFile(path, make([]byte, 8<<20), 0o644); err != nil {
		t.Fatal(err)
	}

	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	eng.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
		return syscall.ENOSYS
	}
	eng.openFn = func(context.Context, NodeRef, int) (ReadHandle, EngineAttr, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, EngineAttr{}, err
		}
		return epochHandle{ReadHandle: &fuseReadHandle{f: f, ino: 718, epoch: 1}, epoch: 1}, EngineAttr{Ino: 718, Size: 8 << 20, Mode: 0o644}, nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()

	rm := NewReadaheadManager(dir, nil, fastProfile(t))
	defer rm.Stop()
	rm.shareReads(pool)

	var releases []func()
	for {
		rel, ok := acquireWindowGate()
		if !ok {
			break
		}
		releases = append(releases, rel)
	}
	defer func() {
		for _, rel := range releases {
			rel()
		}
	}()

	const inode = uint64(718)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "epoch_failover.mov", 8<<20)
	}
	waitWindowIdle(t, rm, inode)

	if _, pref := rm.Stats(); pref != 0 {
		t.Fatalf("epochHandle failover bypassed saturated FUSE gate: prefetched=%d, want 0", pref)
	}
}

// Medium #3 regression: panics inside windowBlock / serialBlocks must not leak
// FUSE background data gate slots.
func TestReadaheadGatePanicSafety(t *testing.T) {
	if !fuseDataGateEnabled {
		t.Skip("FUSE data gate disabled")
	}
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)

	dir := t.TempDir()
	path := filepath.Join(dir, "panic.mov")
	if err := os.WriteFile(path, make([]byte, 8<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	rm := newReadaheadForTest(dir, fastProfile(t))
	defer rm.Stop()
	rm.prefetchReadAt = func(*os.File, []byte, int64) (int, error) {
		panic("boom")
	}
	rh := &roundHandle{rm: rm, inode: 719, filePath: "panic.mov", h: &fuseReadHandle{f: f, ino: 719, epoch: 1}}

	// windowBlock panic recovery
	gateRelease, ok := acquireWindowGate()
	if !ok {
		t.Fatal("acquireWindowGate failed")
	}
	done := make(chan windowResult, 1)
	func() {
		defer func() { _ = recover() }()
		rm.windowBlock(rh, 4<<20, 8<<20, makeBlockInflightKey(719, "panic.mov", 4<<20), true, gateRelease, nil, done, nil)
	}()
	if total, bg := fuseGateCounts(); total != 0 || bg != 0 {
		t.Fatalf("after windowBlock panic: fuseGateCounts = (%d, %d), want (0, 0)", total, bg)
	}

	// serialBlocks panic recovery
	func() {
		defer func() { _ = recover() }()
		rm.serialBlocks(rh, nil, 4<<20, 8<<20, 8<<20)
	}()
	if total, bg := fuseGateCounts(); total != 0 || bg != 0 {
		t.Fatalf("after serialBlocks panic: fuseGateCounts = (%d, %d), want (0, 0)", total, bg)
	}
}

func TestReadaheadOneMiBSubreadsAlignment(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	resetPrefetchOfflineState(t)

	// ClassFast triggers on 1 MiB sequential reads at SeqThreshold=2.
	rmFast := newReadaheadForTest(t.TempDir(), fastProfile(t))
	defer rmFast.Stop()
	for i := 0; i < 3; i++ {
		rmFast.OnRead(706, int64(i)*1<<20, 1<<20, "fast.mov")
	}
	if trig, _ := rmFast.Stats(); trig != 1 {
		t.Fatalf("ClassFast 1 MiB run triggered=%d, want 1", trig)
	}

	// Single 1 MiB read on ClassMetered must NOT misfire strongWANRun.
	metered := netprofile.New()
	c := netprofile.ClassMetered
	metered.ForceClass(&c)
	rmMetered := newReadaheadForTest(t.TempDir(), metered)
	defer rmMetered.Stop()
	rmMetered.OnRead(707, 0, 1<<20, "probe.mov")
	if trig, _ := rmMetered.Stats(); trig != 0 {
		t.Fatalf("ClassMetered single 1 MiB probe triggered=%d, want 0", trig)
	}
}
