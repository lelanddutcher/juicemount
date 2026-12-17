package chunk

// JuiceMount patch 0027: the link policy switches while the store is open.

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// A store opened without --demand-first (a lan mount) reads a cold block
// whole; after the policy turns demand-first on it reads demand spans; after
// it turns off again it reads whole blocks once more. Every read returns the
// right bytes.
func TestJMLinkPolicySwitchesDemandFirstBothWays(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	data := writeBlocks(t, mem, 301, 3)
	d := &demandStorage{ObjectStorage: mem}
	store := NewCachedStore(d, demandConf(t, false), nil).(*cachedStore)
	r := store.NewReader(301, len(data))
	bs := store.conf.BlockSize
	const n = 128 << 10

	read := func(block int) {
		t.Helper()
		off := block*bs + bs/2
		if got := readAt(t, r, off, n); !bytes.Equal(got, data[off:off+n]) {
			t.Fatalf("block %d: wrong bytes", block)
		}
	}
	slow := JMLinkPolicy{DemandFirst: true, GetTimeout: 2 * time.Minute, PutTimeout: 3 * time.Minute, MaxRetries: 3}
	fast := JMLinkPolicy{DemandFirst: false, GetTimeout: time.Minute, PutTimeout: time.Minute, MaxRetries: 10}

	conf := store.conf
	if got, want := store.JMLinkPolicy(), (JMLinkPolicy{GetTimeout: conf.GetTimeout, PutTimeout: conf.PutTimeout, MaxRetries: conf.MaxRetries}); got != want {
		t.Fatalf("mount policy %+v, want the mount flags %+v", got, want)
	}
	if store.spansOn() {
		t.Fatal("spans on without --demand-first")
	}

	// Lan mount, upstream path: a read in the middle of a block is a
	// ranged GET that also queues the whole block for the prefetcher.
	read(0)
	waitCached(t, store, sliceForRead(301, len(data), store).key(0))
	full0, ranged0 := d.full.Load(), d.ranged.Load()
	if full0 != 1 {
		t.Fatalf("lan mount: whole-block GETs %d, want 1", full0)
	}

	// The link turns slow.
	if got, ok := store.JMSetLinkPolicy(slow); !ok || got != slow {
		t.Fatalf("set slow: %+v %v", got, ok)
	}
	if !store.spansOn() || store.getTimeout() != 2*time.Minute || store.putTimeout() != 3*time.Minute || store.maxRetries() != 3 {
		t.Fatalf("slow policy not in force: spans %v get %s put %s retries %d",
			store.spansOn(), store.getTimeout(), store.putTimeout(), store.maxRetries())
	}
	read(1)
	time.Sleep(100 * time.Millisecond) // a prefetch would have started by now
	if f := d.full.Load(); f != full0 {
		t.Fatalf("slow policy: whole-block GETs %d, want %d (spans queue no prefetch)", f, full0)
	}
	if rg := d.ranged.Load() - ranged0; rg < 2 {
		t.Fatalf("slow policy: span GETs %d, want at least the 256 KiB parts of a 1 MiB span", rg)
	}

	// And fast again.
	if got, ok := store.JMSetLinkPolicy(fast); !ok || got != fast {
		t.Fatalf("set fast: %+v %v", got, ok)
	}
	if store.spansOn() {
		t.Fatal("spans still on after the fast policy")
	}
	read(2)
	waitCached(t, store, sliceForRead(301, len(data), store).key(2))
	if f := d.full.Load(); f != full0+1 {
		t.Fatalf("fast again: whole-block GETs %d, want %d", f, full0+1)
	}
}

func TestJMLinkPolicyRefusesOutOfBounds(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	store := NewCachedStore(mem, demandConf(t, true), nil).(*cachedStore)
	before := store.JMLinkPolicy()
	for _, p := range []JMLinkPolicy{
		{GetTimeout: 0, PutTimeout: time.Minute},
		{GetTimeout: time.Minute, PutTimeout: 31 * time.Minute},
		{GetTimeout: time.Minute, PutTimeout: time.Minute, MaxRetries: 51},
		{GetTimeout: time.Minute, PutTimeout: time.Minute, MaxRetries: -1},
	} {
		if got, ok := store.JMSetLinkPolicy(p); ok || got != before {
			t.Fatalf("%+v: accepted (%v) or changed the policy to %+v", p, ok, got)
		}
	}
	if !before.DemandFirst {
		t.Fatal("--demand-first mount reports demand-first off")
	}
}

func waitLivePrefetchWorkers(t *testing.T, p *prefetcher, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		p.Lock()
		live := p.liveWorkers
		p.Unlock()
		if live == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("liveWorkers=%d, want %d", live, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestJMPrefetchWorkersLiveScaling(t *testing.T) {
	var inFlight, maxInFlight, total atomic.Int32
	gate := make(chan struct{})
	started := make(chan string, 64)
	var mu sync.Mutex
	allowGate := false

	p := newPrefetcher(1, func(key string) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		started <- key
		mu.Lock()
		wait := allowGate
		mu.Unlock()
		if wait {
			<-gate
		}
		inFlight.Add(-1)
		total.Add(1)
	})
	defer func() {
		p.setWorkers(0)
		waitLivePrefetchWorkers(t, p, 0)
	}()

	waitLivePrefetchWorkers(t, p, 1)
	if got := p.workers.Load(); got != 1 {
		t.Fatalf("initial workers=%d, want 1", got)
	}

	// Scale up 1 -> 12 and verify 12 run concurrently.
	mu.Lock()
	allowGate = true
	mu.Unlock()
	p.setWorkers(12)
	waitLivePrefetchWorkers(t, p, 12)
	for i := 0; i < 12; i++ {
		p.fetch(string(rune('a' + i)))
	}
	for i := 0; i < 12; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of 12 workers started concurrently", i)
		}
	}
	if got := maxInFlight.Load(); got != 12 {
		t.Fatalf("maxInFlight=%d, want 12", got)
	}
	close(gate)
	deadline := time.Now().Add(2 * time.Second)
	for total.Load() < 12 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if total.Load() != 12 {
		t.Fatalf("total=%d, want 12", total.Load())
	}

	// Scale down 12 -> 4 and verify concurrency is capped at 4 with 0 leaks.
	p.setWorkers(4)
	waitLivePrefetchWorkers(t, p, 4)
	maxInFlight.Store(0)
	gate = make(chan struct{})
	for i := 0; i < 8; i++ {
		p.fetch(string(rune('m' + i)))
	}
	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of 4 workers started", i)
		}
	}
	time.Sleep(25 * time.Millisecond)
	if got := maxInFlight.Load(); got != 4 {
		t.Fatalf("after scale-down to 4: maxInFlight=%d, want 4", got)
	}
	close(gate)
	deadline = time.Now().Add(2 * time.Second)
	for total.Load() < 20 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if total.Load() != 20 {
		t.Fatalf("total after 4-worker batch=%d, want 20", total.Load())
	}

	// Scale down 4 -> 0: all workers exit and fetch is a no-op.
	p.setWorkers(0)
	waitLivePrefetchWorkers(t, p, 0)
	p.fetch("ignored-at-zero")
	time.Sleep(20 * time.Millisecond)
	if total.Load() != 20 {
		t.Fatalf("fetch at 0 workers ran: total=%d", total.Load())
	}
	p.Lock()
	busyLen := len(p.busy)
	p.Unlock()
	if busyLen != 0 {
		t.Fatalf("busy not empty at 0 workers: %d", busyLen)
	}

	// Scale up 0 -> 8 and clamp out-of-range values.
	p.setWorkers(8)
	waitLivePrefetchWorkers(t, p, 8)
	p.fetch("ok-at-8")
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start after 0 -> 8")
	}

	p.setWorkers(-5)
	if got := p.workers.Load(); got != 0 {
		t.Fatalf("negative clamp=%d, want 0", got)
	}
	waitLivePrefetchWorkers(t, p, 0)

	p.setWorkers(99)
	if got := p.workers.Load(); got != jmMaxPrefetchWorkers {
		t.Fatalf("upper clamp=%d, want %d", got, jmMaxPrefetchWorkers)
	}
	waitLivePrefetchWorkers(t, p, jmMaxPrefetchWorkers)
}

func TestJMLinkPolicyPrefetchWorkers(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	data := writeBlocks(t, mem, 401, 2)
	d := &demandStorage{ObjectStorage: mem}
	store := NewCachedStore(d, demandConf(t, false), nil).(*cachedStore)
	defer func() { store.fetcher.setWorkers(0) }()

	// HasPrefetchWorkers=false leaves mount prefetch workers unchanged (1).
	pNoPrefetch := JMLinkPolicy{
		DemandFirst: false,
		GetTimeout:  time.Minute,
		PutTimeout:  time.Minute,
		MaxRetries:  5,
	}
	if got, ok := store.JMSetLinkPolicy(pNoPrefetch); !ok || got.HasPrefetchWorkers || store.JMPrefetchWorkers() != 1 {
		t.Fatalf("unexpected change without HasPrefetchWorkers: got=%+v ok=%v workers=%d", got, ok, store.JMPrefetchWorkers())
	}

	// Out-of-bounds PrefetchWorkers are refused without changing policy.
	before := store.JMLinkPolicy()
	for _, bad := range []int{-1, 33} {
		pBad := pNoPrefetch
		pBad.HasPrefetchWorkers = true
		pBad.PrefetchWorkers = bad
		if got, ok := store.JMSetLinkPolicy(pBad); ok || got != before || store.JMPrefetchWorkers() != 1 {
			t.Fatalf("bad PrefetchWorkers=%d accepted: ok=%v got=%+v workers=%d", bad, ok, got, store.JMPrefetchWorkers())
		}
	}

	// Scale to 12 and verify HasPrefetchWorkers=false keeps 12 unchanged.
	p12 := pNoPrefetch
	p12.HasPrefetchWorkers = true
	p12.PrefetchWorkers = 12
	if got, ok := store.JMSetLinkPolicy(p12); !ok || !got.HasPrefetchWorkers || got.PrefetchWorkers != 12 {
		t.Fatalf("set 12 failed: ok=%v got=%+v", ok, got)
	}
	if got, ok := store.JMSetLinkPolicy(pNoPrefetch); !ok || got.HasPrefetchWorkers || store.JMPrefetchWorkers() != 12 {
		t.Fatalf("legacy policy reset prefetch workers: ok=%v got=%+v workers=%d", ok, got, store.JMPrefetchWorkers())
	}

	// Concurrent reads + policy toggles (0 <-> 12) must be race-free.
	r := store.NewReader(401, len(data))
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			p := p12
			if i%2 == 0 {
				p.PrefetchWorkers = 0
			}
			store.JMSetLinkPolicy(p)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 16; i++ {
			got := readAt(t, r, 0, 128<<10)
			if !bytes.Equal(got, data[:128<<10]) {
				t.Errorf("read %d mismatch", i)
			}
		}
	}()
	wg.Wait()
}
