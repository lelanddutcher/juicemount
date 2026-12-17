package nfs

import (
	"context"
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

	// UsesFUSE=false lifts windowBlockCap up to policy.Blocks (16 on ClassFast).
	eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
	eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	var inflight, peak atomic.Int32
	gate := make(chan struct{})
	allSixteen := make(chan struct{})
	eng.prefetchFn = func(context.Context, NodeRef, int64, int64) error {
		cur := inflight.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		if cur == 16 {
			select {
			case <-allSixteen:
			default:
				close(allSixteen)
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
	if got := rm.windowBlockCap(fastPol); got != 16 {
		t.Fatalf("UsesFUSE=false windowBlockCap = %d, want 16", got)
	}

	const inode = uint64(704)
	for i := 0; i < 3; i++ {
		rm.OnReadSized(inode, int64(i)*1<<20, 1<<20, "big.mov", 128<<20)
	}
	select {
	case <-allSixteen:
	case <-time.After(3 * time.Second):
		close(gate)
		t.Fatalf("peak concurrent prefetch blocks = %d, want 16", peak.Load())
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

	// Wait until round 1 finishes claiming its remaining blocks so round 2 can start
	// while block 4 MiB is still blocked inside prefetchFn.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rm.mu.Lock()
		pumping := rm.trackers[inode].pumping
		rm.mu.Unlock()
		if !pumping {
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

	if maxConc4M.Load() > 1 {
		t.Fatalf("block 4 MiB peak concurrency = %d, want 1", maxConc4M.Load())
	}
	if got8M < 2 || got4M != 1 {
		t.Fatalf("while 4 MiB was in flight: counts[4MiB]=%d (want 1) counts[8MiB]=%d (want >=2)", got4M, got8M)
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
