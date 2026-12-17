package nfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type poolMockHandle struct {
	ino     uint64
	epoch   uint64
	closes  atomic.Int64
	onClose func(*poolMockHandle)
}

func (h *poolMockHandle) Ino() uint64   { return h.ino }
func (h *poolMockHandle) Epoch() uint64 { return h.epoch }
func (h *poolMockHandle) ReadAt(context.Context, []byte, int64) (int, error) {
	return 0, nil
}
func (h *poolMockHandle) Stat(context.Context) (EngineAttr, error) {
	return EngineAttr{Ino: h.ino}, nil
}
func (h *poolMockHandle) Close() error {
	h.closes.Add(1)
	if h.onClose != nil {
		h.onClose(h)
	}
	return nil
}

type poolMockEngine struct {
	mu        sync.Mutex
	caps      EngineCaps
	epoch     uint64
	listeners []func(uint64)
	openFn    func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error)
	byPath    map[string]uint64
	opens     atomic.Int64
	handles   []*poolMockHandle
	onClose   func(*poolMockHandle)
}

func newPoolMockEngine() *poolMockEngine {
	return &poolMockEngine{
		caps:   EngineCaps{UsesFUSE: true, ReadLaneWidth: 4},
		byPath: make(map[string]uint64),
	}
}

func (e *poolMockEngine) Caps() EngineCaps { return e.caps }
func (e *poolMockEngine) Identity(context.Context) (EngineIdentity, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return EngineIdentity{MountGen: e.epoch}, nil
}
func (e *poolMockEngine) Prefetch(context.Context, NodeRef, int64, int64) error { return nil }
func (e *poolMockEngine) Control(context.Context, ControlClass, []byte, int, func([]byte) int) ([]byte, error) {
	return nil, nil
}
func (e *poolMockEngine) OnEpochChange(fn func(uint64)) {
	e.mu.Lock()
	e.listeners = append(e.listeners, fn)
	e.mu.Unlock()
}
func (e *poolMockEngine) Close() error { return nil }

func (e *poolMockEngine) setEpoch(epoch uint64, notify bool) {
	e.mu.Lock()
	e.epoch = epoch
	fns := append([]func(uint64){}, e.listeners...)
	e.mu.Unlock()
	if notify {
		for _, fn := range fns {
			fn(epoch)
		}
	}
}

func (e *poolMockEngine) setPath(rel string, ino uint64) {
	e.mu.Lock()
	e.byPath[rel] = ino
	e.mu.Unlock()
}

func (e *poolMockEngine) OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error) {
	seq := int(e.opens.Add(1))
	if e.openFn != nil {
		return e.openFn(ctx, ref, seq)
	}
	if err := ctx.Err(); err != nil {
		return nil, EngineAttr{}, err
	}
	e.mu.Lock()
	epoch := e.epoch
	ino := ref.Ino
	if mapped, ok := e.byPath[ref.RelPath]; ok {
		if ino != 0 && ino != mapped {
			e.mu.Unlock()
			return nil, EngineAttr{}, syscall.ESTALE
		}
		ino = mapped
	}
	if ino == 0 {
		e.mu.Unlock()
		return nil, EngineAttr{}, os.ErrNotExist
	}
	h := &poolMockHandle{ino: ino, epoch: epoch, onClose: e.onClose}
	e.handles = append(e.handles, h)
	e.mu.Unlock()
	return h, EngineAttr{Ino: ino}, nil
}

func waitPoolFlights(t *testing.T, p *readHandlePool, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if p.Stats().inFlight == want {
			return
		}
		time.Sleep(200 * time.Microsecond)
	}
	t.Fatalf("timed out waiting for inFlight=%d, got %d", want, p.Stats().inFlight)
}

func waitPoolJoiners(t *testing.T, p *readHandlePool, fk flightKey, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		fl := p.flights[fk]
		got := 0
		if fl != nil {
			got = fl.joiners
		}
		p.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(200 * time.Microsecond)
	}
	t.Fatalf("timed out waiting for joiners=%d on %+v", want, fk)
}

type fakePoolClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakePoolClock() *fakePoolClock {
	return &fakePoolClock{t: time.Date(2026, 12, 17, 1, 0, 0, 0, time.UTC)}
}
func (c *fakePoolClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakePoolClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// Invariant A: ReadHandle.Close() must NEVER run under p.mu.
func TestReadPoolOffLockCloseUnderContention(t *testing.T) {
	eng := newPoolMockEngine()
	closeStarted := make(chan uint64, 8)
	closeGate := make(chan struct{})
	var closeOnce sync.Once
	unblockClose := func() { closeOnce.Do(func() { close(closeGate) }) }
	t.Cleanup(unblockClose)

	eng.onClose = func(h *poolMockHandle) {
		if h.ino == 10 {
			closeStarted <- h.ino
			<-closeGate
		}
	}
	eng.setPath("victim.mov", 10)
	eng.setPath("hot.mov", 20)
	eng.setPath("fresh.mov", 30)

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	lVictim, err := p.acquire(NodeRef{Ino: 10, RelPath: "victim.mov"})
	if err != nil {
		t.Fatal(err)
	}
	lVictim.Release()

	lHot, err := p.acquire(NodeRef{Ino: 20, RelPath: "hot.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer lHot.Release()

	// Trigger Close on victim.mov in background; it blocks inside Close().
	invDone := make(chan struct{})
	go func() {
		defer close(invDone)
		c, m := p.invalidatePath("victim.mov", false)
		if c != 1 || m != 0 {
			t.Errorf("invalidatePath = (%d,%d), want (1,0)", c, m)
		}
	}()

	select {
	case ino := <-closeStarted:
		if ino != 10 {
			t.Fatalf("unexpected closed ino %d", ino)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close never started")
	}

	// While victim.mov's Close is blocked, pool ops on unrelated entries must complete immediately.
	opsDone := make(chan struct{})
	go func() {
		defer close(opsDone)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				l, err := p.acquire(NodeRef{Ino: 20, RelPath: "hot.mov"})
				if err != nil {
					t.Errorf("acquire hot: %v", err)
					return
				}
				l.Release()
				_ = p.HasOpenRefs("hot.mov")
				_ = p.HasOpenInode(20)
				_ = p.RecentlyOpened(20, time.Minute)
				_ = p.Stats()
			}()
		}
		wg.Wait()
		lf, err := p.acquire(NodeRef{Ino: 0, RelPath: "fresh.mov"})
		if err != nil {
			t.Errorf("acquire fresh: %v", err)
			return
		}
		lf.Release()
	}()

	select {
	case <-opsDone:
	case <-time.After(2 * time.Second):
		unblockClose()
		t.Fatal("pool operations blocked while ReadHandle.Close was stuck (Close ran under p.mu)")
	}
	unblockClose()
	<-invDone
}

// Invariant B: A late pre-rename RPC with (Ino:100, "old.mov") hits p.entries[100]
// and MUST NOT overwrite byRel["old.mov"] which now belongs to Ino:200.
func TestReadPoolLatePreRenameInodeHitDoesNotCorruptByRel(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("old.mov", 100)
	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	// 1. Open old.mov (ino=100).
	l1, err := p.acquire(NodeRef{Ino: 100, RelPath: "old.mov"})
	if err != nil {
		t.Fatal(err)
	}
	l1.Release()

	// 2. Rename old.mov -> moved.mov and recreate old.mov as ino=200.
	p.renamePath("old.mov", "moved.mov")
	eng.setPath("moved.mov", 100)
	eng.setPath("old.mov", 200)

	l2, err := p.acquire(NodeRef{Ino: 0, RelPath: "old.mov"})
	if err != nil {
		t.Fatal(err)
	}
	if l2.Ino() != 200 {
		t.Fatalf("new old.mov ino = %d, want 200", l2.Ino())
	}
	l2.Release()

	// 3. Late pre-rename RPC carries stale RelPath="old.mov" with Ino=100.
	lLate, err := p.acquire(NodeRef{Ino: 100, RelPath: "old.mov"})
	if err != nil {
		t.Fatal(err)
	}
	if lLate.Ino() != 100 {
		t.Fatalf("late ino = %d, want 100", lLate.Ino())
	}
	lLate.Release()

	// 4. Ino=0 lookup for "old.mov" MUST still return 200, and "moved.mov" MUST return 100.
	lCheckNew, err := p.acquire(NodeRef{Ino: 0, RelPath: "old.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer lCheckNew.Release()
	if lCheckNew.Ino() != 200 {
		t.Fatalf("byRel[old.mov] corrupted to ino=%d, want 200", lCheckNew.Ino())
	}

	lCheckMoved, err := p.acquire(NodeRef{Ino: 0, RelPath: "moved.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer lCheckMoved.Release()
	if lCheckMoved.Ino() != 100 {
		t.Fatalf("byRel[moved.mov] = %d, want 100", lCheckMoved.Ino())
	}
}

// Invariant C: A superseded in-flight open (aged past joinMax and replaced in p.flights[k])
// remains in p.activeFlights and IS poisoned by invalidatePath, invalidateInode, renamePath, and FlushStale.
func TestReadPoolSupersededFlightPoisonedByAllInvalidators(t *testing.T) {
	for _, tc := range []struct {
		name string
		ref  NodeRef
		act  func(p *readHandlePool)
	}{
		{"invalidatePath", NodeRef{Ino: 0, RelPath: "dir/clip.mov"}, func(p *readHandlePool) { p.invalidatePath("dir", true) }},
		{"invalidateInode", NodeRef{Ino: 10, RelPath: "dir/clip.mov"}, func(p *readHandlePool) { p.invalidateInode(10) }},
		{"renamePath", NodeRef{Ino: 0, RelPath: "dir/clip.mov"}, func(p *readHandlePool) { p.renamePath("dir", "dir2") }},
		{"FlushStale", NodeRef{Ino: 10, RelPath: "dir/clip.mov"}, func(p *readHandlePool) { p.FlushStale() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakePoolClock()
			eng := newPoolMockEngine()
			eng.setPath("dir/clip.mov", 10)

			rel1 := make(chan struct{})
			rel2 := make(chan struct{})
			var h1, h2 *poolMockHandle
			eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
				switch seq {
				case 1:
					<-rel1
					h1 = &poolMockHandle{ino: 10, epoch: 0}
					return h1, EngineAttr{Ino: 10}, nil
				case 2:
					<-rel2
					h2 = &poolMockHandle{ino: 10, epoch: 0}
					return h2, EngineAttr{Ino: 10}, nil
				default:
					h := &poolMockHandle{ino: 20, epoch: 0}
					return h, EngineAttr{Ino: 20}, nil
				}
			}

			p := newReadHandlePool(eng, 16, time.Minute)
			p.nowFn = clk.now
			p.joinMax = 10 * time.Millisecond
			defer p.Stop()

			res1 := make(chan *readHandleLease, 1)
			go func() {
				l, err := p.acquire(tc.ref)
				if err != nil {
					t.Errorf("acquire 1: %v", err)
				}
				res1 <- l
			}()
			waitPoolFlights(t, p, 1)

			// Age flight 1 past joinMax so flight 2 supersedes it in p.flights[k].
			clk.advance(20 * time.Millisecond)

			res2 := make(chan *readHandleLease, 1)
			go func() {
				l, err := p.acquire(tc.ref)
				if err != nil {
					t.Errorf("acquire 2: %v", err)
				}
				res2 <- l
			}()
			waitPoolFlights(t, p, 2)

			// Run invalidation while BOTH flights are in flight.
			tc.act(p)

			close(rel1)
			close(rel2)
			l1 := <-res1
			l2 := <-res2

			if s := p.Stats(); s.cached != 0 || s.inFlight != 0 {
				t.Fatalf("poisoned flights entered pool: stats=%+v", s)
			}
			l1.Release()
			l2.Release()
			if h1.closes.Load() != 1 || h2.closes.Load() != 1 {
				t.Fatalf("poisoned unpooled handles not closed on Release: h1=%d h2=%d", h1.closes.Load(), h2.closes.Load())
			}

			// Subsequent acquire opens fresh handle and caches it.
			l3, err := p.acquire(NodeRef{Ino: 20, RelPath: "dir/clip.mov"})
			if err != nil {
				t.Fatal(err)
			}
			if l3.Ino() != 20 || p.Stats().cached != 1 {
				t.Fatalf("fresh acquire ino=%d stats=%+v", l3.Ino(), p.Stats())
			}
			l3.Release()
		})
	}
}

// Invariant B: Replacement inode (ino=10 -> ino=20 on "a.mov") followed by renamePath("a.mov", "b.mov")
// must ALWAYS resolve Ino==0 lookup on "b.mov" to ino=20 (50 iterations).
func TestReadPoolReplacementInodeRenameDeterministic(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		eng := newPoolMockEngine()
		eng.setPath("a.mov", 10)
		p := newReadHandlePool(eng, 16, time.Minute)

		l10, err := p.acquire(NodeRef{Ino: 10, RelPath: "a.mov"})
		if err != nil {
			t.Fatalf("iter %d acquire 10: %v", iter, err)
		}
		if iter%2 == 0 {
			l10.Release()
		}

		// Replace a.mov with ino=20 while ino=10 remains in p.entries[10].
		eng.setPath("a.mov", 20)
		l20, err := p.acquire(NodeRef{Ino: 20, RelPath: "a.mov"})
		if err != nil {
			t.Fatalf("iter %d acquire 20: %v", iter, err)
		}
		l20.Release()

		p.renamePath("a.mov", "b.mov")
		eng.setPath("b.mov", 20)

		lCheck, err := p.acquire(NodeRef{Ino: 0, RelPath: "b.mov"})
		if err != nil {
			t.Fatalf("iter %d acquire b.mov: %v", iter, err)
		}
		if lCheck.Ino() != 20 {
			t.Fatalf("iter %d: b.mov resolved to ino=%d, want 20", iter, lCheck.Ino())
		}
		lCheck.Release()
		if iter%2 != 0 {
			l10.Release()
		}
		p.Stop()
	}
}

// Ino==0 single-flight & cache hit: 8 concurrent goroutines trigger exactly 1 OpenRead.
func TestReadPoolInoZeroSingleFlightAndCacheHit(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("clip.mov", 42)
	gate := make(chan struct{})
	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		<-gate
		return &poolMockHandle{ino: 42, epoch: 1}, EngineAttr{Ino: 42}, nil
	}

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	const callers = 8
	leases := make(chan *readHandleLease, callers)
	for i := 0; i < callers; i++ {
		go func() {
			l, err := p.acquire(NodeRef{Ino: 0, RelPath: "/clip.mov"})
			if err != nil {
				t.Errorf("acquire: %v", err)
			}
			leases <- l
		}()
	}

	waitPoolFlights(t, p, 1)
	waitPoolJoiners(t, p, flightKey{rel: "clip.mov"}, callers-1)
	close(gate)

	got := make([]*readHandleLease, 0, callers)
	for i := 0; i < callers; i++ {
		l := <-leases
		if l == nil || l.Ino() != 42 {
			t.Fatalf("lease %d = %v, want ino=42", i, l)
		}
		got = append(got, l)
	}
	if n := eng.opens.Load(); n != 1 {
		t.Fatalf("OpenRead calls = %d, want 1", n)
	}
	if !p.HasOpenRefs("clip.mov") || !p.HasOpenInode(42) {
		t.Fatalf("expected open refs on clip.mov and inode 42")
	}
	for i := 0; i < callers-1; i++ {
		got[i].Release()
	}
	if !p.HasOpenRefs("clip.mov") || !p.HasOpenInode(42) {
		t.Fatalf("expected open refs while 1 caller still holds lease")
	}
	got[callers-1].Release()
	if p.HasOpenRefs("clip.mov") || p.HasOpenInode(42) {
		t.Fatalf("expected zero open refs after all Releases")
	}

	// Subsequent acquire hits cache without calling OpenRead.
	lHit, err := p.acquire(NodeRef{Ino: 0, RelPath: "clip.mov"})
	if err != nil {
		t.Fatal(err)
	}
	lHit.Release()
	if n := eng.opens.Load(); n != 1 {
		t.Fatalf("cache hit caused extra OpenRead (%d)", n)
	}
}

// FlushStaleBefore(beforeEpoch) poisons older flights, evicts older entries,
// preserves newer-epoch flights/entries, and returns exact (closed, marked).
func TestReadPoolFlushStaleBeforeEpochs(t *testing.T) {
	eng := newPoolMockEngine()
	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	// Seed idle epoch=1 (ino=10), held epoch=2 (ino=20), idle epoch=5 (ino=30).
	eng.setEpoch(1, false)
	eng.setPath("e1.mov", 10)
	l10, _ := p.acquire(NodeRef{Ino: 10, RelPath: "e1.mov"})
	l10.Release()

	eng.setEpoch(2, false)
	eng.setPath("e2.mov", 20)
	l20, _ := p.acquire(NodeRef{Ino: 20, RelPath: "e2.mov"})

	eng.setEpoch(5, false)
	eng.setPath("e5.mov", 30)
	l30, _ := p.acquire(NodeRef{Ino: 30, RelPath: "e5.mov"})
	l30.Release()

	// Launch an older-epoch flight (before FlushStaleBefore, suppose lastEpoch was 2 via direct mock)
	// and a newer-epoch flight (started at p.lastEpoch == 5).
	oldStarted := make(chan struct{})
	oldGate := make(chan struct{})
	newStarted := make(chan struct{})
	newGate := make(chan struct{})
	var hOld, hNew *poolMockHandle

	p.mu.Lock()
	p.lastEpoch = 2 // simulate an earlier epoch before the newer flight raises it
	p.mu.Unlock()

	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		if ref.Ino == 40 {
			close(oldStarted)
			<-oldGate
			hOld = &poolMockHandle{ino: 40, epoch: 2}
			return hOld, EngineAttr{Ino: 40}, nil
		}
		close(newStarted)
		<-newGate
		hNew = &poolMockHandle{ino: 50, epoch: 5}
		return hNew, EngineAttr{Ino: 50}, nil
	}

	oldRes := make(chan *readHandleLease, 1)
	go func() {
		l, err := p.acquire(NodeRef{Ino: 40, RelPath: "oldflight.mov"})
		if err != nil {
			t.Errorf("oldflight: %v", err)
		}
		oldRes <- l
	}()
	<-oldStarted

	p.mu.Lock()
	p.lastEpoch = 5
	p.mu.Unlock()

	newRes := make(chan *readHandleLease, 1)
	go func() {
		l, err := p.acquire(NodeRef{Ino: 50, RelPath: "newflight.mov"})
		if err != nil {
			t.Errorf("newflight: %v", err)
		}
		newRes <- l
	}()
	<-newStarted

	closed, marked := p.FlushStaleBefore(5)
	if closed != 1 || marked != 1 {
		t.Fatalf("FlushStaleBefore(5) = (%d,%d), want (1,1)", closed, marked)
	}
	if s := p.Stats(); s.cached != 1 || s.unmapped != 1 || s.inFlight != 2 {
		t.Fatalf("stats after flush = %+v", s)
	}

	close(oldGate)
	close(newGate)
	l40 := <-oldRes
	l50 := <-newRes

	// Old flight must be unpooled and closed on Release; new flight must be cached; ino=30 preserved.
	l40.Release()
	if hOld.closes.Load() != 1 {
		t.Fatalf("old poisoned flight not closed on Release: %d", hOld.closes.Load())
	}
	l50.Release()
	if hNew.closes.Load() != 0 {
		t.Fatalf("new-epoch flight unexpectedly closed: %d", hNew.closes.Load())
	}
	l20.Release()
	if s := p.Stats(); s.cached != 2 || s.unmapped != 0 || s.inUse != 0 {
		t.Fatalf("final stats = %+v, want cached=2 (ino 30 & 50), unmapped=0, inUse=0", s)
	}
}

// Newer-epoch displacement in openLocked closes displaced handles off-lock
// (both idle immediately and held via p.unmapped upon Release).
func TestReadPoolNewerEpochDisplacement(t *testing.T) {
	for _, held := range []bool{false, true} {
		name := "idle"
		if held {
			name = "held"
		}
		t.Run(name, func(t *testing.T) {
			eng := newPoolMockEngine()
			closeCh := make(chan uint64, 4)
			eng.onClose = func(h *poolMockHandle) { closeCh <- h.epoch }
			eng.setPath("clip.mov", 10)
			eng.setEpoch(1, false)

			p := newReadHandlePool(eng, 16, time.Minute)
			defer p.Stop()

			// Open by Ino only so byRel["clip.mov"] stays unbound, allowing openLocked on Ino:0, "clip.mov".
			l1, err := p.acquire(NodeRef{Ino: 10})
			if err != nil {
				t.Fatal(err)
			}
			if !held {
				l1.Release()
			}

			eng.setEpoch(2, false)
			l2, err := p.acquire(NodeRef{Ino: 0, RelPath: "clip.mov"})
			if err != nil {
				t.Fatal(err)
			}
			if l2.Epoch() != 2 {
				t.Fatalf("new lease epoch = %d, want 2", l2.Epoch())
			}

			if !held {
				select {
				case ep := <-closeCh:
					if ep != 1 {
						t.Fatalf("closed epoch %d, want 1", ep)
					}
				case <-time.After(time.Second):
					t.Fatal("idle displaced handle not closed")
				}
			} else {
				if s := p.Stats(); s.unmapped != 1 || s.cached != 1 {
					t.Fatalf("held displaced stats = %+v, want unmapped=1 cached=1", s)
				}
				select {
				case ep := <-closeCh:
					t.Fatalf("held handle closed prematurely (epoch %d)", ep)
				default:
				}
				l1.Release()
				select {
				case ep := <-closeCh:
					if ep != 1 {
						t.Fatalf("closed epoch %d, want 1", ep)
					}
				case <-time.After(time.Second):
					t.Fatal("unmapped handle not closed on Release")
				}
			}
			l2.Release()
		})
	}
}

func TestOwnedFileLeaseAndFileLease(t *testing.T) {
	if fileLease(nil) != nil || ownedFileLease(nil) != nil {
		t.Fatal("nil *os.File must return nil lease")
	}
	var nilLease *readHandleLease
	if nilLease.Handle() != nil || nilLease.Ino() != 0 || nilLease.Epoch() != 0 || nilLease.Retain() != nil {
		t.Fatal("nil lease accessors failed")
	}
	nilLease.Release()

	dir := t.TempDir()
	// Non-owning fileLease: Release must not close f.
	p1 := filepath.Join(dir, "nonowned.bin")
	if err := os.WriteFile(p1, []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	f1, err := os.Open(p1)
	if err != nil {
		t.Fatal(err)
	}
	defer f1.Close()

	fl := fileLease(f1)
	fl2 := fl.Retain()
	fl.Release()
	fl.Release()
	fl2.Release()
	if _, err := f1.Stat(); err != nil {
		t.Fatalf("non-owning fileLease closed underlying file: %v", err)
	}

	// Owning ownedFileLease: Retain shares refcount; double-Release is idempotent; closes once at 0.
	p2 := filepath.Join(dir, "owned.bin")
	if err := os.WriteFile(p2, []byte("xyz"), 0o644); err != nil {
		t.Fatal(err)
	}
	f2, err := os.Open(p2)
	if err != nil {
		t.Fatal(err)
	}
	ol1 := ownedFileLease(f2)
	ol2 := ol1.Retain()
	ol1.Release()
	ol1.Release() // idempotent!
	if ol1.Retain() != nil {
		t.Fatal("Retain after Release should return nil")
	}
	if _, err := f2.Stat(); err != nil {
		t.Fatalf("ownedFileLease closed while ol2 still held (double-Release bug?): %v", err)
	}
	ol2.Release()
	ol2.Release()
	if _, err := f2.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected os.ErrClosed after final Release, got %v", err)
	}
}

func TestReadPoolPooledLeaseDoubleReleaseAndRetain(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("a.mov", 11)
	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	l1, err := p.acquire(NodeRef{Ino: 11, RelPath: "a.mov"})
	if err != nil {
		t.Fatal(err)
	}
	l2 := l1.Retain()
	l1.Release()
	l1.Release()
	if !p.HasOpenInode(11) || !p.HasOpenRefs("a.mov") {
		t.Fatal("double-Release on l1 dropped l2's ref")
	}
	if l1.Retain() != nil {
		t.Fatal("Retain after Release must return nil")
	}
	l2.Release()
	l2.Release()
	if p.HasOpenInode(11) || p.HasOpenRefs("a.mov") {
		t.Fatal("expected 0 refs after final Release")
	}
}

// Invariant D: Canceled joiner exits immediately without spawning an extra OpenRead.
func TestReadPoolAcquireCtxCanceledJoiner(t *testing.T) {
	eng := newPoolMockEngine()
	gate := make(chan struct{})
	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		<-gate
		return &poolMockHandle{ino: 77, epoch: 0}, EngineAttr{Ino: 77}, nil
	}
	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	leadDone := make(chan *readHandleLease, 1)
	go func() {
		l, err := p.acquireCtx(context.Background(), NodeRef{Ino: 77, RelPath: "x.mov"})
		if err != nil {
			t.Errorf("leader: %v", err)
		}
		leadDone <- l
	}()
	waitPoolFlights(t, p, 1)

	ctx, cancel := context.WithCancel(context.Background())
	joinErr := make(chan error, 1)
	go func() {
		l, err := p.acquireCtx(ctx, NodeRef{Ino: 77, RelPath: "x.mov"})
		if l != nil {
			l.Release()
		}
		joinErr <- err
	}()
	waitPoolJoiners(t, p, flightKey{ino: 77}, 1)

	cancel()
	select {
	case err := <-joinErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("joiner err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled joiner did not exit promptly")
	}
	if n := eng.opens.Load(); n != 1 {
		t.Fatalf("OpenRead calls = %d, want 1", n)
	}

	close(gate)
	l := <-leadDone
	l.Release()
	if s := p.Stats(); s.inUse != 0 || s.inFlight != 0 || s.cached != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestReadPoolLRUEvictionIdleTTLAndStopIdempotence(t *testing.T) {
	eng := newPoolMockEngine()
	for i := uint64(1); i <= 4; i++ {
		eng.setPath(fmt.Sprintf("f%d.mov", i), i)
	}
	// 1. LRU eviction skips held entries and evicts oldest idle entry.
	p := newReadHandlePool(eng, 2, time.Minute)
	l1, _ := p.acquire(NodeRef{Ino: 1, RelPath: "f1.mov"})
	l2, _ := p.acquire(NodeRef{Ino: 2, RelPath: "f2.mov"})
	l2.Release() // 1 is held, 2 is idle
	l3, _ := p.acquire(NodeRef{Ino: 3, RelPath: "f3.mov"})
	l3.Release()
	if s := p.Stats(); s.cached != 2 || !p.HasOpenInode(1) {
		t.Fatalf("LRU evicted held entry or failed cap: stats=%+v", s)
	}
	l1.Release()

	// 2. Idle TTL expiry via background sweeper + RecentlyOpened window.
	clk := newFakePoolClock()
	eng2 := newPoolMockEngine()
	eng2.setPath("ttl.mov", 99)
	p2 := newReadHandlePool(eng2, 8, 25*time.Millisecond)
	p2.nowFn = clk.now
	lt, _ := p2.acquire(NodeRef{Ino: 99, RelPath: "ttl.mov"})
	lt.Release()
	if !p2.RecentlyOpened(99, time.Second) {
		t.Fatal("RecentlyOpened should be true right after acquire")
	}
	clk.advance(30 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && p2.Stats().cached != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if p2.Stats().cached != 0 {
		t.Fatalf("idle TTL did not sweep entry: %+v", p2.Stats())
	}
	if !p2.RecentlyOpened(99, time.Minute) || p2.RecentlyOpened(99, 5*time.Millisecond) {
		t.Fatal("RecentlyOpened within duration mismatch")
	}
	p2.Stop()

	// 3. Stop() idempotence + zero p.unmapped leaks for held/idle/in-flight entries.
	gate := make(chan struct{})
	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		<-gate
		return &poolMockHandle{ino: 4, epoch: 0}, EngineAttr{Ino: 4}, nil
	}
	lHeld, _ := p.acquire(NodeRef{Ino: 1, RelPath: "f1.mov"})
	flightErr := make(chan error, 1)
	go func() {
		_, err := p.acquire(NodeRef{Ino: 4, RelPath: "f4.mov"})
		flightErr <- err
	}()
	waitPoolFlights(t, p, 1)

	p.Stop()
	p.Stop() // idempotent!
	close(gate)
	if err := <-flightErr; !errors.Is(err, os.ErrClosed) {
		t.Fatalf("in-flight after Stop err = %v, want os.ErrClosed", err)
	}
	if _, err := p.acquire(NodeRef{Ino: 1}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("post-Stop acquire = %v, want os.ErrClosed", err)
	}
	if s := p.Stats(); s.cached != 0 || s.unmapped != 1 || s.inUse != 1 {
		t.Fatalf("during Stop with held lease stats = %+v", s)
	}
	lHeld.Release()
	if s := p.Stats(); s.cached != 0 || s.unmapped != 0 || s.inUse != 0 || s.inFlight != 0 {
		t.Fatalf("p.unmapped leaked after Release: %+v", s)
	}
	if _, err := p.acquire(NodeRef{Ino: syntheticInodeBit | 1}); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("synthetic inode err = %v, want EINVAL", err)
	}
}

func TestReadPoolDirectoryRenameSubtreeAndOverwrite(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("dir/sub/a.mov", 1)
	eng.setPath("dir/b.mov", 2)
	eng.setPath("other/c.mov", 3)
	eng.setPath("dst/b.mov", 4)

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	for _, rel := range []string{"dir/sub/a.mov", "dir/b.mov", "other/c.mov", "dst/b.mov"} {
		l, err := p.acquire(NodeRef{Ino: 0, RelPath: rel})
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}

	p.renamePath("dir", "dst")
	eng.setPath("dst/sub/a.mov", 1)
	eng.setPath("dst/b.mov", 2)
	delete(eng.byPath, "dir/b.mov")

	la, err := p.acquire(NodeRef{Ino: 0, RelPath: "dst/sub/a.mov"})
	if err != nil || la.Ino() != 1 {
		t.Fatalf("dst/sub/a.mov = (%v, %v), want ino=1", la, err)
	}
	la.Release()

	lb, err := p.acquire(NodeRef{Ino: 0, RelPath: "dst/b.mov"})
	if err != nil || lb.Ino() != 2 {
		t.Fatalf("dst/b.mov = (%v, %v), want ino=2 (overwrote ino=4)", lb, err)
	}
	lb.Release()

	if _, err := p.acquire(NodeRef{Ino: 0, RelPath: "dir/b.mov"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old dir/b.mov err = %v, want ErrNotExist", err)
	}

	// Non-subtree invalidatePath("dst", false) must not drop dst/b.mov.
	if c, m := p.invalidatePath("dst", false); c != 0 || m != 0 {
		t.Fatalf("non-subtree invalidatePath(dst) = (%d,%d), want (0,0)", c, m)
	}
	if c, m := p.invalidatePath("dst", true); c != 2 || m != 0 {
		t.Fatalf("subtree invalidatePath(dst) = (%d,%d), want (2,0)", c, m)
	}
}

func TestReadPoolDuplicateLowerEpochOpenClosesLoserOffLock(t *testing.T) {
	eng := newPoolMockEngine()
	closeCh := make(chan uint64, 4)
	eng.onClose = func(h *poolMockHandle) { closeCh <- h.epoch }
	eng.setPath("clip.mov", 10)
	eng.setEpoch(2, false)

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	l2, err := p.acquire(NodeRef{Ino: 10})
	if err != nil || l2.Epoch() != 2 {
		t.Fatalf("acquire epoch 2: %v", err)
	}

	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		return &poolMockHandle{ino: 10, epoch: 1, onClose: eng.onClose}, EngineAttr{Ino: 10}, nil
	}
	lDup, err := p.acquire(NodeRef{Ino: 0, RelPath: "clip.mov"})
	if err != nil || lDup.Epoch() != 2 {
		t.Fatalf("duplicate lower-epoch open returned epoch %d, want existing 2 (err=%v)", lDup.Epoch(), err)
	}
	select {
	case ep := <-closeCh:
		if ep != 1 {
			t.Fatalf("closed loser epoch = %d, want 1", ep)
		}
	case <-time.After(time.Second):
		t.Fatal("loser lower-epoch handle not closed")
	}
	lDup.Release()
	l2.Release()
}

func TestReadPoolConcurrentStressRace(t *testing.T) {
	eng := newPoolMockEngine()
	for i := uint64(1); i <= 6; i++ {
		eng.setPath(fmt.Sprintf("dir/f%d.mov", i), i)
	}
	p := newReadHandlePool(eng, 4, 20*time.Millisecond)
	defer p.Stop()

	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := 0; step < 30; step++ {
				ino := uint64((id+step)%6 + 1)
				rel := fmt.Sprintf("dir/f%d.mov", ino)
				ref := NodeRef{Ino: ino, RelPath: rel}
				if step%3 == 0 {
					ref.Ino = 0
				}
				l, err := p.acquire(ref)
				if err == nil && l != nil {
					if step%4 == 0 {
						r := l.Retain()
						r.Release()
						r.Release()
					}
					l.Release()
				}
				switch step % 7 {
				case 0:
					p.invalidatePath(rel, false)
				case 1:
					p.invalidateInode(ino)
				case 2:
					p.renamePath("dir/f1.mov", "dir/f1_alt.mov")
					p.renamePath("dir/f1_alt.mov", "dir/f1.mov")
				case 3:
					p.FlushStale()
				default:
					_ = p.HasOpenRefs(rel)
					_ = p.HasOpenInode(ino)
					_ = p.RecentlyOpened(ino, time.Second)
					_ = p.Stats()
				}
			}
		}(g)
	}
	wg.Wait()
	p.Stop()
	if s := p.Stats(); s.cached != 0 || s.unmapped != 0 || s.inUse != 0 || s.inFlight != 0 {
		t.Fatalf("leaks after stress+Stop: %+v", s)
	}
}

// H1: invalidateInode(ino) must poison in-flight path-only (fl.ino == 0) opens even when uncached.
func TestReadPoolInvalidateInodePoisonsInFlightPathOnlyOpen(t *testing.T) {
	eng := newPoolMockEngine()
	gate := make(chan struct{})
	hPre := &poolMockHandle{ino: 5, epoch: 0}
	hFresh := &poolMockHandle{ino: 5, epoch: 0}

	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		if seq == 1 {
			<-gate
			return hPre, EngineAttr{Ino: 5}, nil
		}
		return hFresh, EngineAttr{Ino: 5}, nil
	}

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	res1 := make(chan *readHandleLease, 1)
	go func() {
		l, err := p.acquire(NodeRef{RelPath: "a"})
		if err != nil {
			t.Errorf("acquire(a): %v", err)
		}
		res1 <- l
	}()
	waitPoolFlights(t, p, 1)

	// Inode 5 is not cached yet, so invalidateInode(5) must still poison the fl.ino==0 flight.
	if c, m := p.invalidateInode(5); c != 0 || m != 0 {
		t.Fatalf("invalidateInode(5) = (%d,%d), want (0,0)", c, m)
	}

	close(gate)
	l1 := <-res1
	if s := p.Stats(); s.cached != 0 {
		t.Fatalf("poisoned fl.ino==0 flight entered pool: stats=%+v", s)
	}
	l1.Release()
	if hPre.closes.Load() != 1 {
		t.Fatalf("poisoned unpooled handle closes = %d, want 1", hPre.closes.Load())
	}

	l2, err := p.acquire(NodeRef{Ino: 5})
	if err != nil {
		t.Fatal(err)
	}
	if l2.Handle() != hFresh || eng.opens.Load() != 2 {
		t.Fatalf("expected fresh open hFresh (opens=%d)", eng.opens.Load())
	}
	l2.Release()
}

// M1: Joiner with a different rel must retry on its own instead of inheriting leader's ESTALE/EINVAL.
func TestReadPoolJoinerDifferentRelDoesNotInheritESTALE(t *testing.T) {
	t.Run("different_rel_retries_and_succeeds", func(t *testing.T) {
		eng := newPoolMockEngine()
		gate := make(chan struct{})
		eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
			if ref.RelPath == "old" {
				<-gate
				return nil, EngineAttr{}, syscall.ESTALE
			}
			return &poolMockHandle{ino: 5, epoch: 0}, EngineAttr{Ino: 5}, nil
		}

		p := newReadHandlePool(eng, 16, time.Minute)
		defer p.Stop()

		leadErr := make(chan error, 1)
		go func() {
			_, err := p.acquire(NodeRef{Ino: 5, RelPath: "old"})
			leadErr <- err
		}()
		waitPoolFlights(t, p, 1)

		type joinRes struct {
			l   *readHandleLease
			err error
		}
		joinCh := make(chan joinRes, 1)
		go func() {
			l, err := p.acquire(NodeRef{Ino: 5, RelPath: "new"})
			joinCh <- joinRes{l, err}
		}()
		waitPoolJoiners(t, p, flightKey{ino: 5}, 1)

		close(gate)
		if err := <-leadErr; !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("leader err = %v, want ESTALE", err)
		}
		jr := <-joinCh
		if jr.err != nil || jr.l == nil || jr.l.Ino() != 5 {
			t.Fatalf("joiner with different rel failed: (%v, %v)", jr.l, jr.err)
		}
		jr.l.Release()
		if eng.opens.Load() != 2 {
			t.Fatalf("OpenRead calls = %d, want 2", eng.opens.Load())
		}
	})

	t.Run("same_rel_inherits_ESTALE", func(t *testing.T) {
		eng := newPoolMockEngine()
		gate := make(chan struct{})
		eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
			<-gate
			return nil, EngineAttr{}, syscall.ESTALE
		}

		p := newReadHandlePool(eng, 16, time.Minute)
		defer p.Stop()

		errs := make(chan error, 2)
		go func() {
			_, err := p.acquire(NodeRef{Ino: 5, RelPath: "old"})
			errs <- err
		}()
		waitPoolFlights(t, p, 1)
		go func() {
			_, err := p.acquire(NodeRef{Ino: 5, RelPath: "old"})
			errs <- err
		}()
		waitPoolJoiners(t, p, flightKey{ino: 5}, 1)

		close(gate)
		for i := 0; i < 2; i++ {
			if err := <-errs; !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("caller %d err = %v, want ESTALE", i, err)
			}
		}
		if eng.opens.Load() != 1 {
			t.Fatalf("OpenRead calls = %d, want 1", eng.opens.Load())
		}
	})
}

// L1: Never cache ino == 0 in p.entries[0]; return an unpooled owning lease.
func TestReadPoolNeverCachesInoZero(t *testing.T) {
	eng := newPoolMockEngine()
	var handles []*poolMockHandle
	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		h := &poolMockHandle{ino: 0, epoch: 0}
		handles = append(handles, h)
		return h, EngineAttr{Ino: 0}, nil
	}

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	l1, err := p.acquire(NodeRef{RelPath: ""})
	if err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.cached != 0 {
		t.Fatalf("ino==0 cached in pool: stats=%+v", s)
	}
	p.mu.Lock()
	hasZero := p.entries[0] != nil
	p.mu.Unlock()
	if hasZero {
		t.Fatal("p.entries[0] must never be populated")
	}
	l1.Release()
	if handles[0].closes.Load() != 1 {
		t.Fatalf("unpooled ino==0 handle not closed on Release: %d", handles[0].closes.Load())
	}

	l2, err := p.acquire(NodeRef{RelPath: ""})
	if err != nil {
		t.Fatal(err)
	}
	l2.Release()
	if eng.opens.Load() != 2 || handles[1].closes.Load() != 1 {
		t.Fatalf("second acquire({RelPath:\"\"}) reused cached entry[0]: opens=%d closes=%d", eng.opens.Load(), handles[1].closes.Load())
	}
}

// L2: Non-FUSE engines (Caps().UsesFUSE == false) must not bind p.byRel on ref.Ino != 0 misses.
func TestReadPoolNonFUSEEngineDoesNotBindByRelOnInodeMiss(t *testing.T) {
	eng := newPoolMockEngine()
	eng.caps.UsesFUSE = false
	eng.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		if ref.Ino != 0 {
			return &poolMockHandle{ino: ref.Ino, epoch: 0}, EngineAttr{Ino: ref.Ino}, nil
		}
		return &poolMockHandle{ino: 20, epoch: 0}, EngineAttr{Ino: 20}, nil
	}

	p := newReadHandlePool(eng, 16, time.Minute)
	defer p.Stop()

	l1, err := p.acquire(NodeRef{Ino: 10, RelPath: "old"})
	if err != nil || l1.Ino() != 10 {
		t.Fatalf("acquire(10, old) = (%v, %v)", l1, err)
	}
	l1.Release()

	p.mu.Lock()
	bound := p.byRel["old"]
	p.mu.Unlock()
	if bound != nil || p.HasOpenRefs("old") {
		t.Fatalf("non-FUSE engine bound byRel[old] = %+v on Ino!=0 miss", bound)
	}

	// An Ino == 0 open STILL binds byRel["old"] to the resolved inode (20).
	l2, err := p.acquire(NodeRef{Ino: 0, RelPath: "old"})
	if err != nil || l2.Ino() != 20 {
		t.Fatalf("acquire(0, old) = (%v, %v), want ino=20", l2, err)
	}
	l2.Release()

	p.mu.Lock()
	boundAfter := p.byRel["old"]
	p.mu.Unlock()
	if boundAfter == nil || boundAfter.ino != 20 {
		t.Fatalf("Ino==0 open did not bind byRel[old] -> 20: %+v", boundAfter)
	}
}

// L3: Nil *readHandlePool receivers must be safe across all methods.
func TestReadPoolNilSafety(t *testing.T) {
	var nilPool *readHandlePool
	if l, err := nilPool.acquire(NodeRef{Ino: 1}); l != nil || !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("nil.acquire = (%v, %v)", l, err)
	}
	if l, err := nilPool.acquireCtx(context.Background(), NodeRef{Ino: 1}); l != nil || !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("nil.acquireCtx = (%v, %v)", l, err)
	}
	if c, m := nilPool.invalidatePath("a", true); c != 0 || m != 0 {
		t.Fatalf("nil.invalidatePath = (%d,%d)", c, m)
	}
	if c, m := nilPool.invalidateInode(1); c != 0 || m != 0 {
		t.Fatalf("nil.invalidateInode = (%d,%d)", c, m)
	}
	nilPool.renamePath("a", "b")
	if c, m := nilPool.FlushStale(); c != 0 || m != 0 {
		t.Fatalf("nil.FlushStale = (%d,%d)", c, m)
	}
	if c, m := nilPool.FlushStaleBefore(1); c != 0 || m != 0 {
		t.Fatalf("nil.FlushStaleBefore = (%d,%d)", c, m)
	}
	if nilPool.HasOpenRefs("a") || nilPool.HasOpenInode(1) || nilPool.RecentlyOpened(1, time.Second) {
		t.Fatal("nil pool reported open/recent state")
	}
	if s := nilPool.Stats(); s != (readPoolStats{}) {
		t.Fatalf("nil.Stats = %+v", s)
	}
	nilPool.Stop()
}
