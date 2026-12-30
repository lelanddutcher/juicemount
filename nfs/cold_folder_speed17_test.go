package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// readOnce issues a single NFSv3 READ RPC without client-side JUKEBOX retries,
// so tests observe the exact status (including NFS3ERR_JUKEBOX) immediately.
func readOnce(t *testing.T, c *macClient, fh []byte, count uint32) (st uint32, body []byte) {
	t.Helper()
	r, err := c.v.Call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(nfsc.NFSProc3Read), fh, 0, count})
	if err != nil {
		return 1 << 31, nil
	}
	st, err = xdr.ReadUint32(r)
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	if st != stOK {
		return st, nil
	}
	var attr nfsc.PostOpAttr
	var countAndEOF [2]uint32
	if err := errors.Join(xdr.Read(r, &attr), xdr.Read(r, &countAndEOF)); err != nil {
		t.Fatalf("read reply header: %v", err)
	}
	body, err = xdr.ReadOpaque(r)
	if err != nil {
		t.Fatalf("read reply body: %v", err)
	}
	return st, body
}

// coldConnPool models an object-store HTTP connection pool that starts cold
// (after startup or after >300s idle when IdleConnTimeout closes idle conns).
// The first use of each connection slot pays coldHandshake (TCP+TLS/HTTP setup);
// subsequent uses of a warm slot pay warmRead.
type coldConnPool struct {
	coldHandshake time.Duration
	warmRead      time.Duration

	mu       sync.Mutex
	warmIdle int
	inUse    int
	peak     int
	coldOps  int
	warmOps  int
}

func (p *coldConnPool) resetIdle() {
	p.mu.Lock()
	p.warmIdle = 0
	p.mu.Unlock()
}

func (p *coldConnPool) doRead() {
	p.mu.Lock()
	warm := false
	if p.warmIdle > 0 {
		p.warmIdle--
		warm = true
		p.warmOps++
	} else {
		p.coldOps++
	}
	p.inUse++
	if p.inUse > p.peak {
		p.peak = p.inUse
	}
	p.mu.Unlock()

	if warm {
		time.Sleep(p.warmRead)
	} else {
		time.Sleep(p.coldHandshake)
	}

	p.mu.Lock()
	p.inUse--
	p.warmIdle++
	p.mu.Unlock()
}

// Reproduces SPEED-17 on DirectEngine: on a fast link right after startup or
// idle, opening a folder of 500 uncached small files (128 concurrent NFS READs)
// must finish in <= 1 s with 0 JUKEBOX replies (5 of 5 cold rounds), instead of
// shedding 8-19 reads into macOS's 4 s JUKEBOX retry backoff (~4.5 s total).
func TestSpeed17ColdFolderDirectEngine(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)

	a, c := startQuietApp(t)
	h := a.srv.Handler()
	h.memBuf = nil // exercise the uncached engine read path

	const numFiles = 500
	const concurrency = 128
	sizes := []int{6000, 40000, 150000} // letter 85 more/peak-*.pek size mix
	fhs := make([][]byte, numFiles)
	wants := make([][]byte, numFiles)

	// Populate 500 uncached files on the backend and mirror (as after READDIR).
	rootDir := filepath.Join(a.dir, "nas", "cold")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dirInfo, err := os.Lstat(rootDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.store.Insert(metadata.MakeEntry("cold", true, 0, dirInfo.ModTime(), inodeOf(dirInfo))); err != nil {
		t.Fatal(err)
	}
	for i := range numFiles {
		sz := sizes[i%len(sizes)]
		body := bytes.Repeat([]byte{byte('a' + i%26)}, sz)
		body[0] = byte(i & 0xff)
		body[len(body)-1] = byte((i >> 8) & 0xff)
		name := fmt.Sprintf("peak-%04d.pek", i+1)
		full := filepath.Join(rootDir, name)
		if err := os.WriteFile(full, body, 0o644); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(full)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.store.Insert(metadata.MakeEntry("cold/"+name, false, int64(sz), fi.ModTime(), inodeOf(fi))); err != nil {
			t.Fatal(err)
		}
		st, fh := c.lookup("/cold/" + name)
		if st != stOK {
			t.Fatalf("lookup /cold/%s: status=%d", name, st)
		}
		fhs[i] = fh
		wants[i] = body
	}

	// Simulate cold object-store connections: first fetch per connection pays
	// 110 ms (TCP+TLS/HTTP setup + GET); warm fetches pay 6 ms (fast link).
	pool := &coldConnPool{
		coldHandshake: 110 * time.Millisecond,
		warmRead:      6 * time.Millisecond,
	}
	hp := helperOf(h)
	onCall := func(op string) error {
		if op == "read" {
			pool.doRead()
		}
		return nil
	}
	hp.onCall.Store(&onCall)
	defer hp.onCall.Store(nil)

	clients := make([]*macClient, concurrency)
	for i := range concurrency {
		clients[i] = a.dial()
	}

	maxElapsed := time.Second
	if raceEnabled {
		maxElapsed = 3 * time.Second
	}
	const rounds = 5
	for round := 1; round <= rounds; round++ {
		pool.resetIdle() // each round starts cold (after boot or >300s idle)
		h.reads.invalidatePath("cold", true)

		jobs := make(chan int, numFiles)
		for i := range numFiles {
			jobs <- i
		}
		close(jobs)

		var jukeboxes, errs, maxReadNS atomic.Int64
		start := time.Now()
		var wg sync.WaitGroup
		for w := range concurrency {
			wg.Add(1)
			go func(cl *macClient) {
				defer wg.Done()
				for idx := range jobs {
					t0 := time.Now()
					st, data := readOnce(t, cl, fhs[idx], 256<<10)
					dur := time.Since(t0).Nanoseconds()
					for {
						prev := maxReadNS.Load()
						if dur <= prev || maxReadNS.CompareAndSwap(prev, dur) {
							break
						}
					}
					if st == stJukebox {
						jukeboxes.Add(1)
						continue
					}
					if st != stOK || !bytes.Equal(data, wants[idx]) {
						errs.Add(1)
					}
				}
			}(clients[w])
		}
		wg.Wait()
		elapsed := time.Since(start)
		macEquivalent := elapsed
		if jukeboxes.Load() > 0 {
			macEquivalent += 4 * time.Second
		}
		pool.mu.Lock()
		peak, coldOps, warmOps := pool.peak, pool.coldOps, pool.warmOps
		pool.mu.Unlock()

		t.Logf("SPEED-17 direct cold round %d/%d (500 files): elapsed=%v, mac_equiv=%v, jukeboxes=%d, errs=%d, peak_conns=%d, cold_conns=%d, warm_ops=%d, max_read=%v",
			round, rounds, elapsed.Round(time.Millisecond), macEquivalent.Round(time.Millisecond),
			jukeboxes.Load(), errs.Load(), peak, coldOps, warmOps, time.Duration(maxReadNS.Load()).Round(time.Millisecond))

		if errs.Load() != 0 {
			t.Fatalf("round %d: %d read errors/mismatches", round, errs.Load())
		}
		if jukeboxes.Load() != 0 {
			t.Errorf("round %d: got %d JUKEBOX replies on cold fast-link folder (mac equivalent %v), want 0 (<= 1s)",
				round, jukeboxes.Load(), macEquivalent.Round(time.Millisecond))
		}
		if elapsed > maxElapsed {
			t.Errorf("round %d: cold 500-file folder took %v, want <= %v", round, elapsed, maxElapsed)
		}
	}
}

// Reproduces SPEED-17 on FUSEEngine (where the 16-slot macFUSE ceiling MUST
// still hold): 128 concurrent cold reads competing for 16 actively-draining
// FUSE slots must be served in FIFO order with 0 refusals instead of starving
// unlucky waiters past the 250 ms stall bound.
func TestSpeed17ColdFolderFUSEGateDrainsWithoutStarvation(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	const numFiles = 500
	const concurrency = 128
	width := int(effectiveFUSEDataWidth())
	// Realistic fast-link cold burst across 16 FUSE slots: first 16 cold
	// handshakes take 110 ms, warm reads take 8 ms (~350 ms total for 500 files).
	pool := &coldConnPool{
		coldHandshake: 110 * time.Millisecond,
		warmRead:      8 * time.Millisecond,
	}

	jobs := make(chan int, numFiles)
	for i := range numFiles {
		jobs <- i
	}
	close(jobs)

	var refusals, inFlight, peak atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				rel, ok := acquireFUSEData()
				if !ok {
					refusals.Add(1)
					continue
				}
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				pool.doRead()
				inFlight.Add(-1)
				rel()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	macEquivalent := elapsed
	if refusals.Load() > 0 {
		macEquivalent += 4 * time.Second
	}
	t.Logf("SPEED-17 FUSE-gate cold 500 files (width=%d): elapsed=%v, mac_equiv=%v, refusals=%d, peak=%d",
		width, elapsed.Round(time.Millisecond), macEquivalent.Round(time.Millisecond), refusals.Load(), peak.Load())

	if peak.Load() > int64(width) {
		t.Fatalf("FUSE data gate peak %d exceeded macFUSE ceiling %d", peak.Load(), width)
	}
	if refusals.Load() != 0 {
		t.Errorf("got %d FUSE data gate refusals on healthy cold burst (mac equiv %v), want 0",
			refusals.Load(), macEquivalent.Round(time.Millisecond))
	}
	maxElapsed := time.Second
	if raceEnabled {
		maxElapsed = 3 * time.Second
	}
	if elapsed > maxElapsed {
		t.Errorf("healthy cold FUSE-gated burst took %v, want <= %v", elapsed, maxElapsed)
	}
}

// DirectEngine (no macFUSE) must not be blocked or shed by a saturated macFUSE
// data gate, while FUSE-backed reads remain gated.
func TestSpeed17DirectEngineBypassesFUSEDataGate(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)

	a, c := startQuietApp(t)
	want := bytes.Repeat([]byte("direct-ok-"), 100)
	fh := a.onVolume(c, "/direct.bin", want)
	a.srv.Handler().memBuf = nil

	// Completely saturate the macFUSE data gate (simulating wedged FUSE slots).
	drain := fillFUSEDataGate(t)
	defer drain()

	_, _, refusalsBefore := FUSEDataGateStats()
	st, got := readOnce(t, c, fh, 256<<10)
	if st != stOK || !bytes.Equal(got, want) {
		t.Fatalf("direct-engine read with full macFUSE data gate: status=%d len=%d, want OK len=%d", st, len(got), len(want))
	}
	if _, _, after := FUSEDataGateStats(); after != refusalsBefore {
		t.Errorf("direct-engine read incremented FUSE data gate refusals: %d -> %d", refusalsBefore, after)
	}
}

// Safety: SPEED-17 must NEVER mask real wedged, offline, or dead-server failures.
func TestSpeed17DeadOrWedgedFailuresStayFast(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	t.Run("wedged FUSE gate sheds at fuseDataGateWait", func(t *testing.T) {
		drain := fillFUSEDataGate(t)
		defer drain()

		start := time.Now()
		rel, ok := acquireFUSEData()
		elapsed := time.Since(start)
		if ok {
			rel()
			t.Fatal("admitted past a wedged FUSE gate")
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("wedged FUSE gate took %v to shed (want ~%v, never waiting progress ceiling)", elapsed, fuseDataGateWait)
		}
	})

	t.Run("offline uncached direct read refuses fast", func(t *testing.T) {
		onFolderHelper.Store(true)
		defer onFolderHelper.Store(false)

		a, c := startQuietApp(t)
		fh := a.onVolume(c, "/off.bin", bytes.Repeat([]byte("z"), 4096))
		h := a.srv.Handler()
		h.memBuf = nil

		// Simulate an uncached remote fetch that blocks while offline.
		unblock := make(chan struct{})
		defer close(unblock)
		hp := helperOf(h)
		onCall := func(op string) error {
			if op == "read" {
				<-unblock
			}
			return nil
		}
		hp.onCall.Store(&onCall)
		defer hp.onCall.Store(nil)

		pin.SetOffline(true)
		defer pin.SetOffline(false)

		start := time.Now()
		st, _ := readOnce(t, c, fh, 256<<10)
		elapsed := time.Since(start)
		if st == stOK {
			t.Fatal("uncached offline read unexpectedly succeeded")
		}
		if elapsed > offlineLocalReadTimeout+500*time.Millisecond {
			t.Fatalf("offline refusal took %v, want refusal near offlineLocalReadTimeout (%v)", elapsed, offlineLocalReadTimeout)
		}
	})

	t.Run("hung direct helper times out at fuseReadTimeout", func(t *testing.T) {
		t.Setenv("JM_FUSE_READ_TIMEOUT_MS", "80")
		h := newBlockHandle(false)
		eng := &stubReadEngine{}
		eng.caps.UsesFUSE = false
		f := &cachedFile{
			name:    "hung.bin",
			inode:   3,
			lease:   newUnpooledLease(h),
			handler: &JuiceMountHandler{engine: eng},
		}
		start := time.Now()
		_, err := f.boundedFUSEReadAt(make([]byte, 16), 0)
		elapsed := time.Since(start)
		close(h.release)
		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("hung direct read = %v, want errFUSETimeout", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("hung direct read took %v, want ~80ms", elapsed)
		}
	})
}

// Review finding 2A: queued waiters must be admitted in strict FIFO order;
// tail newcomers arriving as slots free must never barge ahead of older waiters.
func TestSpeed17FUSEGateStrictFIFONoBarging(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	width := int(effectiveFUSEDataWidth())
	held := make([]func(), 0, width)
	for i := range width {
		rel, ok := acquireFUSEData()
		if !ok {
			for _, r := range held {
				r()
			}
			t.Fatalf("could not fill slot %d/%d", i, width)
		}
		held = append(held, rel)
	}
	released := 0
	defer func() {
		for i := released; i < len(held); i++ {
			held[i]()
		}
	}()

	const initialWaiters = 6
	const newcomers = 24
	admittedCh := make(chan string, initialWaiters+newcomers)
	releaseWaiters := make(chan struct{})
	var allWG sync.WaitGroup

	// Enqueue initialWaiters sequentially so their exact FIFO order is known.
	for i := range initialWaiters {
		prevWaiting := fuseGateWaiting.Load()
		id := fmt.Sprintf("init-%d", i)
		allWG.Add(1)
		go func() {
			defer allWG.Done()
			rel, ok := acquireFUSEData()
			if !ok {
				t.Errorf("%s refused unexpectedly", id)
				return
			}
			admittedCh <- id
			<-releaseWaiters
			rel()
		}()
		deadline := time.Now().Add(time.Second)
		for fuseGateWaiting.Load() < prevWaiting+1 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
	if got := fuseGateWaiting.Load(); got != initialWaiters {
		close(releaseWaiters)
		t.Fatalf("queued waiters = %d, want %d", got, initialWaiters)
	}

	// Flood with newcomers concurrently as slots open one by one.
	newStart := make(chan struct{})
	for i := range newcomers {
		allWG.Add(1)
		id := fmt.Sprintf("new-%d", i)
		go func() {
			defer allWG.Done()
			<-newStart
			rel, ok := acquireFUSEData()
			if !ok {
				return
			}
			admittedCh <- id
			<-releaseWaiters
			rel()
		}()
	}
	close(newStart)
	// Let newcomers queue up behind the initial waiters and arrive right as slots open.
	time.Sleep(3 * time.Millisecond)

	// Release one slot at a time: because each admitted waiter keeps its slot
	// until releaseWaiters closes, exactly one waiter can be admitted per
	// release and it MUST be the exact FIFO head (init-0..init-5).
	for i := range initialWaiters {
		held[released]()
		released++
		want := fmt.Sprintf("init-%d", i)
		select {
		case got := <-admittedCh:
			if got != want {
				close(releaseWaiters)
				for released < len(held) {
					held[released]()
					released++
				}
				allWG.Wait()
				t.Fatalf("FIFO violation at release %d: got %q, want %q", i, got, want)
			}
		case <-time.After(time.Second):
			close(releaseWaiters)
			for released < len(held) {
				held[released]()
				released++
			}
			allWG.Wait()
			t.Fatalf("timed out waiting for %s to be admitted", want)
		}
	}

	close(releaseWaiters)
	for released < len(held) {
		held[released]()
		released++
	}
	allWG.Wait()
}

// Review finding 2B: boundedReadCall must clamp FUSE data-gate waits to the
// caller's bound (even on a trickling partially-wedged mount) and subtract gate
// wait time from the remaining read deadline.
func TestSpeed17FUSEGateRespectsShortReadBoundUnderTrickle(t *testing.T) {
	restoreClass := forceNetClassForTest(t, netprofile.ClassFast)
	defer restoreClass()
	waitFUSEDataGateIdle(t)

	t.Run("short bound does not wait 1500ms on trickling mount", func(t *testing.T) {
		width := int(effectiveFUSEDataWidth())
		// Wedge width-1 slots permanently and trickle 1 slot every 120 ms so
		// fuseDataCompleted advances within every 250 ms stall window.
		held := make([]func(), 0, width-1)
		for i := range width - 1 {
			rel, ok := acquireFUSEData()
			if !ok {
				t.Fatalf("fill slot %d", i)
			}
			held = append(held, rel)
		}
		defer func() {
			for _, r := range held {
				r()
			}
		}()

		stopTrickle := make(chan struct{})
		trickleDone := make(chan struct{})
		trickleActive := make(chan struct{}, 1)
		go func() {
			defer close(trickleDone)
			first := true
			for {
				rel, ok := acquireFUSEData()
				if ok {
					if first {
						trickleActive <- struct{}{}
						first = false
					}
					select {
					case <-time.After(120 * time.Millisecond):
						rel()
					case <-stopTrickle:
						rel()
						return
					}
				}
				select {
				case <-stopTrickle:
					return
				default:
				}
			}
		}()
		<-trickleActive

		// Put a blocker waiter ahead so our short-bounded read waits in the queue.
		blockerStop := make(chan struct{})
		blockerDone := make(chan struct{})
		go func() {
			defer close(blockerDone)
			rel, ok := acquireFUSEDataBounded(400 * time.Millisecond)
			if ok {
				<-blockerStop
				rel()
			}
		}()
		cleanup := sync.OnceFunc(func() {
			close(blockerStop)
			close(stopTrickle)
			for _, r := range held {
				r()
			}
			held = nil
			<-trickleDone
			<-blockerDone
		})
		defer cleanup()

		deadline := time.Now().Add(time.Second)
		for fuseGateWaiting.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}

		const shortBound = 80 * time.Millisecond
		start := time.Now()
		_, err, refused := boundedFUSEReadCall(func(p []byte, _ int64) (int, error) {
			return len(p), nil
		}, make([]byte, 16), 0, shortBound, nil, nil)
		elapsed := time.Since(start)

		cleanup()
		waitFUSEDataGateIdle(t)

		if !errors.Is(err, errFUSETimeout) || !refused {
			t.Fatalf("short-bounded read on trickling gate: err=%v refused=%v, want errFUSETimeout refused=true", err, refused)
		}
		if elapsed > 400*time.Millisecond {
			t.Fatalf("short-bounded (%v) read waited %v on trickling gate (must clamp to bound, not 1500ms)", shortBound, elapsed)
		}
	})

	t.Run("gate wait is subtracted from read deadline", func(t *testing.T) {
		waitFUSEDataGateIdle(t)
		drain := fillFUSEDataGate(t)
		// Release one slot after 100 ms so the read enters the syscall with ~100 ms left.
		go func() {
			time.Sleep(100 * time.Millisecond)
			drain()
		}()

		const totalBound = 200 * time.Millisecond
		unblockRead := make(chan struct{})
		readDone := make(chan struct{})
		defer func() {
			close(unblockRead)
			<-readDone
			waitFUSEDataGateIdle(t)
		}()

		start := time.Now()
		_, err, _ := boundedFUSEReadCall(func(_ []byte, _ int64) (int, error) {
			defer close(readDone)
			<-unblockRead
			return 0, nil
		}, make([]byte, 16), 0, totalBound, nil, nil)
		elapsed := time.Since(start)

		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("read = %v, want errFUSETimeout", err)
		}
		// Without subtracting gate wait (~100ms), total time would be ~300ms+.
		maxAllowed := 280 * time.Millisecond
		if raceEnabled {
			maxAllowed = 450 * time.Millisecond
		}
		if elapsed > maxAllowed {
			t.Fatalf("total elapsed %v exceeded bound %v (gate wait was not subtracted from read deadline)", elapsed, totalBound)
		}
	})
}

type stubReadEngine struct {
	caps EngineCaps
}

func (s *stubReadEngine) Caps() EngineCaps           { return s.caps }
func (s *stubReadEngine) Epoch() uint64              { return 1 }
func (s *stubReadEngine) OnEpochChange(func(uint64)) {}
func (s *stubReadEngine) Identity(context.Context) (EngineIdentity, error) {
	return EngineIdentity{}, nil
}
func (s *stubReadEngine) OpenRead(context.Context, NodeRef) (ReadHandle, EngineAttr, error) {
	return nil, EngineAttr{}, os.ErrNotExist
}
func (s *stubReadEngine) Prefetch(context.Context, NodeRef, int64, int64) error { return nil }
func (s *stubReadEngine) Control(context.Context, ControlClass, []byte, int, func([]byte) int) ([]byte, error) {
	return nil, os.ErrInvalid
}
func (s *stubReadEngine) Close() error { return nil }
