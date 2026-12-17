package nfs

import (
	"context"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

func overlapClass(t *testing.T, c netprofile.LinkClass) {
	t.Helper()
	p := netprofile.Default()
	p.ResetForTransportChange()
	p.ForceClass(&c)
	t.Cleanup(func() { p.ForceClass(nil); p.ResetForTransportChange() })
}

func overlapMapping(t *testing.T, inRAM bool) {
	t.Helper()
	prev := chunkMappingInRAM
	chunkMappingInRAM = func(*cache.Reader, uint64, int64) bool { return inRAM }
	t.Cleanup(func() { chunkMappingInRAM = prev })
}

// overlapEngine is a pool engine whose opens wait for release.
func overlapEngine(release chan struct{}) *poolMockEngine {
	eng := newPoolMockEngine()
	eng.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
		<-release
		h := &poolMockHandle{ino: 7}
		eng.mu.Lock()
		eng.handles = append(eng.handles, h)
		eng.mu.Unlock()
		return h, EngineAttr{Ino: 7}, nil
	}
	return eng
}

func overlapFile(t *testing.T, reads *readHandlePool) *cachedFile {
	t.Helper()
	return &cachedFile{
		name: "clip.mov", reads: reads, handler: &JuiceMountHandler{},
		cacheReader: cache.NewReader(t.TempDir(), 4<<20, nil), inode: 7, fileSize: 4,
	}
}

func waitOpens(t *testing.T, eng *poolMockEngine, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for int(eng.opens.Load()) < n {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d open(s), have %d", n, eng.opens.Load())
		}
		time.Sleep(200 * time.Microsecond)
	}
}

// On a far link, a cold file's FUSE open starts beside the SSD reader's
// proof; the read's own descriptor acquisition joins it: one open in all.
func TestOverlappedOpenIsJoinedByTheRead(t *testing.T) {
	overlapClass(t, netprofile.ClassSlow)
	testOverlappedOpenJoined(t)
}

// Far by class (metered) or by round-trip time alone (a medium class link
// with a 300 ms RTT) both overlap.
func TestOverlappedOpenOtherFarLinks(t *testing.T) {
	t.Run("metered", func(t *testing.T) {
		overlapClass(t, netprofile.ClassMetered)
		testOverlappedOpenJoined(t)
	})
	t.Run("high latency", func(t *testing.T) {
		overlapClass(t, netprofile.ClassMedium)
		for i := 0; i < 6; i++ {
			netprofile.Default().ObserveRTT(300 * time.Millisecond)
		}
		if !netprofile.Default().HighLatency() {
			t.Fatal("profile is not high latency")
		}
		testOverlappedOpenJoined(t)
	})
}

func testOverlappedOpenJoined(t *testing.T) {
	release := make(chan struct{})
	eng := overlapEngine(release)
	reads := newReadHandlePool(eng, 0, 0)
	defer reads.Stop()
	f := overlapFile(t, reads)

	f.startOverlappedOpen(0)
	waitOpens(t, eng, 1)
	f.startOverlappedOpen(1 << 20) // once per file
	done := make(chan error, 1)
	go func() { done <- f.ensureFuseFD() }()
	waitPoolJoiners(t, reads, flightKey{ino: 7}, 1)
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("ensureFuseFD: %v", err)
	}
	if eng.opens.Load() != 1 {
		t.Fatalf("%d opens, want 1 shared open", eng.opens.Load())
	}
	if f.lease.Handle() != ReadHandle(eng.handles[0]) {
		t.Fatal("the read did not get the overlapped open's handle")
	}
	// The overlapped open's lease is released; the read holds one.
	deadline := time.Now().Add(5 * time.Second)
	for entryRefs(reads, 7) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("entry holds %d leases, want 1 (the read's)", entryRefs(reads, 7))
		}
		time.Sleep(200 * time.Microsecond)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if st := reads.Stats(); entryRefs(reads, 7) != 0 || st.cached != 1 {
		t.Fatalf("after close the pool = %+v, want one idle pooled handle", st)
	}
}

// entryRefs is the number of leases held on the pooled handle of ino.
func entryRefs(p *readHandlePool, ino uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.entries[ino]; e != nil {
		return e.refs
	}
	return -1
}

// No overlapped open where it cannot help or is not allowed.
func TestOverlappedOpenSkips(t *testing.T) {
	for _, tc := range []struct {
		name  string
		class netprofile.LinkClass
		setup func(t *testing.T, f *cachedFile)
	}{
		{name: "near link", class: netprofile.ClassFast},
		{name: "medium link", class: netprofile.ClassMedium},
		{name: "offline", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			was := pin.IsOffline()
			pin.SetOffline(true)
			t.Cleanup(func() { pin.SetOffline(was) })
		}},
		{name: "FUSE content reads refused", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			f.handler.testRefuseFUSEContentReads = true
		}},
		{name: "no SSD reader", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			f.cacheReader = nil
		}},
		{name: "no read pool", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			f.reads = nil
		}},
		{name: "mapping in RAM", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			overlapMapping(t, true)
		}},
		{name: "switched off", class: netprofile.ClassSlow, setup: func(t *testing.T, f *cachedFile) {
			openOverlapOff = true
			t.Cleanup(func() { openOverlapOff = false })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			overlapClass(t, tc.class)
			release := make(chan struct{})
			close(release)
			eng := overlapEngine(release)
			reads := newReadHandlePool(eng, 0, 0)
			defer reads.Stop()
			f := overlapFile(t, reads)
			if tc.setup != nil {
				tc.setup(t, f)
			}
			before := overlapOpenStarted.Load()
			f.startOverlappedOpen(0)
			time.Sleep(20 * time.Millisecond)
			if eng.opens.Load() != 0 || overlapOpenStarted.Load() != before {
				t.Fatalf("an overlapped open ran (%d opens)", eng.opens.Load())
			}
		})
	}
}

// The mapping job beside the proof is binding work: a closed binding starts
// none, and an open binding's stop waits for it.
func TestPrepareMappingBesideProofIsBindingWork(t *testing.T) {
	overlapClass(t, netprofile.ClassSlow)
	r := cache.NewReader(t.TempDir(), 4<<20, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &cacheBinding{workCtx: ctx, workCancel: cancel, workDone: make(chan struct{})}

	b.prepareMappingBesideProof(r, 7, 0, time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.workMu.Lock()
		active := b.workActive
		b.workMu.Unlock()
		if active == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("mapping job still active: %d", active)
		}
		time.Sleep(time.Millisecond)
	}

	b.workMu.Lock()
	b.workClosed = true
	b.workMu.Unlock()
	b.prepareMappingBesideProof(r, 7, 0, time.Second)
	b.workMu.Lock()
	active := b.workActive
	b.workMu.Unlock()
	if active != 0 {
		t.Fatalf("a closed binding started a mapping job (%d active)", active)
	}
}

// A stop of the binding waits for a mapping job that is still blocked, and
// the job's context ends with the stop. A mapping already in RAM starts none.
func TestPrepareMappingBesideProofStopWaits(t *testing.T) {
	overlapClass(t, netprofile.ClassSlow)
	r := cache.NewReader(t.TempDir(), 4<<20, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	prev := prepareChunkMapping
	prepareChunkMapping = func(_ *cache.Reader, ctx context.Context, _ uint64, _ int64) error {
		close(entered)
		<-release
		return ctx.Err()
	}
	t.Cleanup(func() { prepareChunkMapping = prev })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &cacheBinding{workCtx: ctx, workCancel: cancel, workDone: make(chan struct{})}

	overlapMapping(t, true)
	b.prepareMappingBesideProof(r, 7, 0, time.Minute)
	b.workMu.Lock()
	if b.workActive != 0 {
		b.workMu.Unlock()
		t.Fatal("a mapping job started for a mapping in RAM")
	}
	b.workMu.Unlock()

	overlapMapping(t, false)
	b.prepareMappingBesideProof(r, 7, 0, time.Minute)
	<-entered
	h := &JuiceMountHandler{}
	h.cacheBinding.Store(b)
	done := h.beginBoundCacheStop()
	select {
	case <-done:
		t.Fatal("the stop did not wait for the blocked mapping job")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the stop did not finish after the mapping job ended")
	}
}
