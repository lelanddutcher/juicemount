package nfs

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// dataHandle is a pool mock handle that serves bytes and counts its reads.
type dataHandle struct {
	poolMockHandle
	data  []byte
	reads atomic.Int64
}

func (h *dataHandle) ReadAt(_ context.Context, p []byte, off int64) (int, error) {
	h.reads.Add(1)
	if off >= int64(len(h.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *dataHandle) Stat(context.Context) (EngineAttr, error) {
	return EngineAttr{Ino: h.ino, Mode: 0o644, Size: int64(len(h.data))}, nil
}

// dataEngine opens the same dataHandle for every path of one inode.
func dataEngine(ino uint64, data []byte) (*poolMockEngine, *dataHandle) {
	eng := newPoolMockEngine()
	h := &dataHandle{poolMockHandle: poolMockHandle{ino: ino}, data: data}
	eng.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
		if ref.Ino != 0 && ref.Ino != ino {
			return nil, EngineAttr{}, syscall.ESTALE
		}
		return h, EngineAttr{Ino: ino, Size: int64(len(data))}, nil
	}
	return eng, h
}

func engineHandler(t *testing.T, eng Engine, fuseRoot string) (*JuiceMountHandler, *metadata.Store) {
	t.Helper()
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(store, fuseRoot, WithEngine(eng))
	t.Cleanup(func() { h.StopHandler(); _ = store.Close() })
	return h, store
}

// A read of a mirrored file goes through the engine's handle: OpenRead and
// ReadAt are called, and the empty FUSE root is never read.
func TestHandlerReadsThroughTheEngine(t *testing.T) {
	body := []byte("engine bytes")
	eng, handle := dataEngine(77, body)
	h, store := engineHandler(t, eng, t.TempDir())
	if err := store.Insert(metadata.MakeEntry("clip.mov", false, int64(len(body)), time.Now(), 77)); err != nil {
		t.Fatal(err)
	}
	f, err := (&juiceFS{handler: h}).OpenFile("clip.mov", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(body))
	n, err := f.ReadAt(got, 0)
	if (err != nil && !errors.Is(err, io.EOF)) || n != len(body) || string(got) != string(body) {
		t.Fatalf("ReadAt = %d %v %q", n, err, got)
	}
	if eng.opens.Load() != 1 || handle.reads.Load() == 0 {
		t.Fatalf("engine opens=%d handle reads=%d, want a pooled open and a ReadAt", eng.opens.Load(), handle.reads.Load())
	}
	if st := h.reads.Stats(); st.inUse != 1 {
		t.Fatalf("pool = %+v, want the open file's lease held", st)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if st := h.reads.Stats(); st.inUse != 0 || st.cached != 1 {
		t.Fatalf("after Close the pool = %+v, want one idle handle", st)
	}
	// A second open joins the pooled handle: no new engine open.
	f2, err := (&juiceFS{handler: h}).OpenFile("clip.mov", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	if _, err := f2.ReadAt(got, 0); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if eng.opens.Load() != 1 {
		t.Fatalf("second open called the engine again (%d opens)", eng.opens.Load())
	}
}

// FlushStaleFDs reports what it dropped from the read pool: an idle handle
// closes, a leased one is marked.
func TestFlushStaleFDsCountsReadPool(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("a.mov", 1)
	eng.setPath("b.mov", 2)
	h, _ := engineHandler(t, eng, t.TempDir())
	idle, err := h.reads.acquire(NodeRef{Ino: 1, RelPath: "a.mov"})
	if err != nil {
		t.Fatal(err)
	}
	idle.Release()
	held, err := h.reads.acquire(NodeRef{Ino: 2, RelPath: "b.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if closed, marked := h.FlushStaleFDs(); closed != 1 || marked != 1 {
		t.Fatalf("FlushStaleFDs = (%d, %d), want (1, 1)", closed, marked)
	}
	if st := h.reads.Stats(); st.cached != 0 || st.unmapped != 1 {
		t.Fatalf("pool after flush = %+v, want only the leased handle, unmapped", st)
	}
}

// A remount (the FUSE engine's epoch moves) drops the pool's handles and the
// handler still reports them.
func TestFlushStaleFDsAdvancesTheFUSEEpoch(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	h, _ := engineHandler(t, nil, root)
	l, err := h.reads.acquire(NodeRef{RelPath: "a.mov"})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if closed, marked := h.FlushStaleFDs(); closed != 1 || marked != 0 {
		t.Fatalf("FlushStaleFDs = (%d, %d), want (1, 0)", closed, marked)
	}
	l2, err := h.reads.acquire(NodeRef{RelPath: "a.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Release()
	if l2.Epoch() != 1 {
		t.Fatalf("handle epoch after a remount = %d, want 1", l2.Epoch())
	}
}

// Without a pool the lease owns the descriptor: the last Release closes it.
func TestOpenReadLeaseUnpooledOwnsTheDescriptor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := openReadLease(nil, NodeRef{}, path)
	if err != nil {
		t.Fatal(err)
	}
	fd := handleFile(l.Handle())
	if fd == nil {
		t.Fatalf("handle %T is not a FUSE handle", l.Handle())
	}
	second := l.Retain()
	l.Release()
	if _, err := fd.Stat(); err != nil {
		t.Fatalf("descriptor closed while a retained lease holds it: %v", err)
	}
	second.Release()
	if _, err := fd.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("descriptor after the last Release: %v, want closed", err)
	}
}

// A blocked unpooled open times out, and the descriptor that arrives late is
// closed, not leaked.
func TestOpenReadLeaseUnpooledTimeoutClosesLateDescriptor(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "40")
	fifo := mkfifoT(t, t.TempDir(), "late")
	if _, err := openReadLease(nil, NodeRef{}, fifo); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("blocked open = %v, want the bounded timeout", err)
	}
	partner, err := os.OpenFile(fifo, os.O_RDWR|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer partner.Close()
	waitReadOpenCondition(t, "late open retirement", func() bool { return len(nfsLstatGate) == 0 })
}

// readHandleOpenWithTimeout: an open that ends in the bound's own context
// error is a timeout, not an error; a lease that arrives late is released.
func TestReadHandleOpenWithTimeout(t *testing.T) {
	t.Run("context error is a timeout", func(t *testing.T) {
		eng := newPoolMockEngine()
		eng.openFn = func(ctx context.Context, _ NodeRef, _ int) (ReadHandle, EngineAttr, error) {
			<-ctx.Done()
			return nil, EngineAttr{}, ctx.Err()
		}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()
		l, err, ok := readHandleOpenWithTimeout(pool, NodeRef{Ino: 5, RelPath: "a"}, 30*time.Millisecond)
		if l != nil || err != nil || ok {
			t.Fatalf("got (%v, %v, %v), want (nil, nil, false)", l, err, ok)
		}
	})
	t.Run("late lease is released", func(t *testing.T) {
		release := make(chan struct{})
		eng := newPoolMockEngine()
		eng.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
			<-release
			return &poolMockHandle{ino: 5}, EngineAttr{Ino: 5}, nil
		}
		pool := newReadHandlePool(eng, 0, 0)
		defer pool.Stop()
		if _, _, ok := readHandleOpenWithTimeout(pool, NodeRef{Ino: 5, RelPath: "a"}, 30*time.Millisecond); ok {
			t.Fatal("a blocked open did not time out")
		}
		close(release)
		waitReadOpenCondition(t, "late lease release", func() bool {
			st := pool.Stats()
			return st.cached == 1 && st.inUse == 0 && st.inFlight == 0
		})
	})
}

// cachedFile.Seek refuses an unknown whence before it moves the position.
func TestCachedFileSeekValidatesWhence(t *testing.T) {
	eng, _ := dataEngine(9, []byte("0123456789"))
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()
	l, err := pool.acquire(NodeRef{Ino: 9, RelPath: "f"})
	if err != nil {
		t.Fatal(err)
	}
	f := &cachedFile{name: "f", inode: 9, reads: pool, lease: l, handler: &JuiceMountHandler{}}
	defer f.Close()
	if pos, err := f.Seek(4, io.SeekStart); pos != 4 || err != nil {
		t.Fatalf("SeekStart = %d %v", pos, err)
	}
	for _, whence := range []int{-1, 3, 99} {
		if pos, err := f.Seek(1, whence); pos != 0 || !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("whence %d = %d %v, want EINVAL", whence, pos, err)
		}
	}
	if pos, err := f.Seek(1, io.SeekCurrent); pos != 5 || err != nil {
		t.Fatalf("SeekCurrent after refused seeks = %d %v, want 5 (position untouched)", pos, err)
	}
	if pos, err := f.Seek(-2, io.SeekEnd); pos != 8 || err != nil {
		t.Fatalf("SeekEnd = %d %v", pos, err)
	}
	if _, err := f.Seek(-1, io.SeekStart); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("negative position = %v, want EINVAL", err)
	}
}

// acquireRead races Stop: nothing leases after Stop returns, and the pool
// the manager made is stopped, not leaked.
func TestReadaheadAcquireReadRacesStop(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		rm := NewReadaheadManager(root, nil, nil)
		var wg sync.WaitGroup
		var leases sync.Map
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					if l, err := rm.acquireRead(NodeRef{RelPath: "a.mov"}); err == nil {
						leases.Store(l, struct{}{})
					}
				}
			}()
		}
		rm.Stop()
		wg.Wait()
		leases.Range(func(k, _ any) bool { k.(*readHandleLease).Release(); return true })
		rm.mu.Lock()
		pool := rm.reads
		rm.mu.Unlock()
		if pool != nil {
			if _, err := pool.acquire(NodeRef{RelPath: "a.mov"}); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("round %d: the pool the manager made outlived Stop (%v)", i, err)
			}
		}
		if _, err := rm.acquireRead(NodeRef{RelPath: "a.mov"}); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("round %d: acquireRead after Stop = %v, want ErrClosed", i, err)
		}
	}
}

// A shared pool is the handler's: the manager's Stop leaves it running.
func TestReadaheadStopLeavesASharedPool(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("a", 1)
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()
	rm := NewReadaheadManager(t.TempDir(), nil, nil)
	rm.shareReads(pool)
	rm.Stop()
	l, err := pool.acquire(NodeRef{Ino: 1, RelPath: "a"})
	if err != nil {
		t.Fatalf("the shared pool stopped with the manager: %v", err)
	}
	l.Release()
}

// LiveFDStats and the metrics snapshot report the read pool when no write
// pool is published.
func TestLiveFDStatsWithOnlyReadPool(t *testing.T) {
	saved := currentFDStats.Load()
	defer currentFDStats.Store(saved)
	eng := newPoolMockEngine()
	eng.setPath("a", 1)
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()
	l, err := pool.acquire(NodeRef{Ino: 1, RelPath: "a"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	publishFDStatsSource(nil, pool, nil)
	open, active, _, _, ok := LiveFDStats()
	if !ok || open != 1 || active != 1 {
		t.Fatalf("LiveFDStats = open %d active %d ok %v, want 1/1/true", open, active, ok)
	}
	publishFDStatsSource(nil, nil, nil)
	if _, _, _, _, ok := LiveFDStats(); ok {
		t.Fatal("LiveFDStats reported a mount with no pool at all")
	}
}
