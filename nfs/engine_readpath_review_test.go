package nfs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/slicegraph"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/redis/go-redis/v9"
)

// blockHandle is a handle whose ReadAt waits for release (or Stat for ctx).
type blockHandle struct {
	ino      uint64
	release  chan struct{}
	entered  chan struct{}
	closes   atomic.Int64
	reading  atomic.Bool
	statWait bool
}

func (h *blockHandle) Ino() uint64   { return h.ino }
func (h *blockHandle) Epoch() uint64 { return 0 }
func (h *blockHandle) ReadAt(_ context.Context, p []byte, _ int64) (int, error) {
	h.reading.Store(true)
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	h.reading.Store(false)
	return 0, io.EOF
}
func (h *blockHandle) Stat(ctx context.Context) (EngineAttr, error) {
	if h.statWait {
		select {
		case h.entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return EngineAttr{}, ctx.Err()
	}
	return EngineAttr{Ino: h.ino, Mode: 0o644, Size: 10}, nil
}
func (h *blockHandle) Close() error {
	if h.reading.Load() {
		panic("handle closed under an in-flight ReadAt")
	}
	h.closes.Add(1)
	return nil
}

func newBlockHandle(statWait bool) *blockHandle {
	return &blockHandle{ino: 3, release: make(chan struct{}), entered: make(chan struct{}, 4), statWait: statWait}
}

// A pread that timed out keeps running; Close must not close its handle
// until the pread returns.
func TestTimedOutReadKeepsItsHandleOpenPastClose(t *testing.T) {
	t.Setenv("JM_FUSE_READ_TIMEOUT_MS", "40")
	h := newBlockHandle(false)
	f := &cachedFile{name: "f", inode: 3, lease: newUnpooledLease(h), handler: &JuiceMountHandler{}}
	_, err := f.boundedFUSEReadAt(make([]byte, 16), 0)
	if !errors.Is(err, errFUSETimeout) {
		t.Fatalf("blocked read = %v, want the bounded timeout", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if h.closes.Load() != 0 {
		t.Fatal("Close closed the handle under the timed-out pread")
	}
	close(h.release)
	waitReadOpenCondition(t, "handle close after the pread returned", func() bool { return h.closes.Load() == 1 })
}

// A read that never starts (data gate full) gives its reference back.
func TestRefusedReadReleasesItsReference(t *testing.T) {
	h := newBlockHandle(false)
	l := newUnpooledLease(h)
	read, unused := leasedRead(l.Retain())
	unused()
	if _, err := read(make([]byte, 1), 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after the call gave up = %v", err)
	}
	l.Release()
	if h.closes.Load() != 1 {
		t.Fatalf("handle closes = %d, want 1: the unused reference leaked", h.closes.Load())
	}
}

func TestHandleReadAtNilHandle(t *testing.T) {
	if _, err := handleReadAt(nil, make([]byte, 1), 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("handleReadAt(nil) = %v", err)
	}
}

// Seek, reads and Close race: no data race, no panic, no use of a closed lease.
func TestCachedFileSeekReadCloseRace(t *testing.T) {
	eng, _ := dataEngine(9, []byte("0123456789"))
	for round := 0; round < 30; round++ {
		pool := newReadHandlePool(eng, 0, 0)
		l, err := pool.acquire(NodeRef{Ino: 9, RelPath: "f"})
		if err != nil {
			t.Fatal(err)
		}
		f := &cachedFile{name: "f", inode: 9, reads: pool, lease: l, handler: &JuiceMountHandler{}}
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				buf := make([]byte, 4)
				for i := 0; i < 20; i++ {
					_, _ = f.Seek(0, io.SeekEnd)
					_, _ = f.Seek(1, io.SeekCurrent)
					_, _ = f.boundedFUSEReadAt(buf, 0)
				}
			}()
		}
		wg.Add(1)
		go func() { defer wg.Done(); time.Sleep(time.Duration(round%5) * 100 * time.Microsecond); _ = f.Close() }()
		wg.Wait()
		if _, err := f.Seek(0, io.SeekStart); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("Seek after Close = %v", err)
		}
		pool.Stop()
	}
}

// boundedDescriptorStatRelease runs its release once the fstat returned.
func TestBoundedDescriptorStatReleases(t *testing.T) {
	fd, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	var n atomic.Int32
	if _, err := boundedDescriptorStatRelease(metrics.FUSESrcForeground, fd, time.Second, func() { n.Add(1) }); err != nil {
		t.Fatal(err)
	}
	waitReadOpenCondition(t, "stat release", func() bool { return n.Load() == 1 })
}

// The handler's content hooks unmap the stale handle before they return, and
// the deferred close never touches a handle opened afterwards.
func TestContentInvalidationUnmapsBeforeReturn(t *testing.T) {
	for _, scan := range []bool{false, true} {
		name := "event"
		if scan {
			name = "scan"
		}
		t.Run(name, func(t *testing.T) {
			eng := newPoolMockEngine()
			eng.setPath("a.mov", 5)
			h, store := engineHandler(t, eng, t.TempDir())
			if err := store.Insert(metadata.MakeEntry("a.mov", false, 4, time.Now(), 5)); err != nil {
				t.Fatal(err)
			}
			l, err := h.reads.acquire(NodeRef{Ino: 5, RelPath: "a.mov"})
			if err != nil {
				t.Fatal(err)
			}
			l.Release()
			if scan {
				h.onScanContentInvalidated("a.mov", 5)
			} else {
				h.onContentInvalidated("a.mov", false)
			}
			if st := h.reads.Stats(); st.cached != 0 {
				t.Fatalf("stale handle still mapped on return: %+v", st)
			}
			l2, err := h.reads.acquire(NodeRef{Ino: 5, RelPath: "a.mov"})
			if err != nil {
				t.Fatal(err)
			}
			if eng.opens.Load() != 2 {
				t.Fatalf("opens = %d, want a fresh open after the invalidation", eng.opens.Load())
			}
			l2.Release()
			first := eng.handles[0]
			waitReadOpenCondition(t, "deferred close of the stale handle", func() bool { return first.closes.Load() == 1 })
			time.Sleep(20 * time.Millisecond)
			if st := h.reads.Stats(); st.cached != 1 || eng.handles[1].closes.Load() != 0 {
				t.Fatalf("the new handle was evicted by the deferred close: %+v", st)
			}
		})
	}
}

// hasOpenReadHandle sees readers the path index misses.
func TestHasOpenReadHandleByInode(t *testing.T) {
	t.Run("engine without FUSE", func(t *testing.T) {
		eng := newPoolMockEngine()
		eng.caps.UsesFUSE = false
		eng.setPath("a.mov", 7)
		h, store := engineHandler(t, eng, t.TempDir())
		if err := store.Insert(metadata.MakeEntry("a.mov", false, 4, time.Now(), 7)); err != nil {
			t.Fatal(err)
		}
		l, err := h.reads.acquire(NodeRef{Ino: 7, RelPath: "a.mov"})
		if err != nil {
			t.Fatal(err)
		}
		if h.reads.HasOpenRefs("a.mov") || !h.hasOpenReadHandle("a.mov", 0) || !h.hasOpenReadHandle("other", 7) {
			t.Fatal("a held handle bound by inode alone was not found")
		}
		l.Release()
		if h.hasOpenReadHandle("a.mov", 0) {
			t.Fatal("a released handle still counts as open")
		}
	})
	t.Run("invalidated while held", func(t *testing.T) {
		eng := newPoolMockEngine()
		eng.setPath("a.mov", 7)
		h, store := engineHandler(t, eng, t.TempDir())
		if err := store.Insert(metadata.MakeEntry("a.mov", false, 4, time.Now(), 7)); err != nil {
			t.Fatal(err)
		}
		l, err := h.reads.acquire(NodeRef{Ino: 7, RelPath: "a.mov"})
		if err != nil {
			t.Fatal(err)
		}
		h.reads.invalidatePath("a.mov", false)
		if h.reads.HasOpenRefs("a.mov") || !h.hasOpenReadHandle("a.mov", 0) {
			t.Fatal("an unmapped handle a reader still holds was not found")
		}
		l.Release()
		if h.hasOpenReadHandle("a.mov", 0) {
			t.Fatal("released unmapped handle still counts as open")
		}
	})
}

// A stat that ends in the bound's own context error is a retryable timeout.
func TestLeaseStatTimeoutIsJukebox(t *testing.T) {
	h := newBlockHandle(true)
	l := newUnpooledLease(h)
	defer l.Release()
	if _, err := leaseStat(metrics.FUSESrcForeground, l, 30*time.Millisecond); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("leaseStat = %v, want errFUSETimeout", err)
	}
}

// With an engine that does not read the mount, an unmirrored file opens
// through the engine and never through the host path.
func TestOpenFileUnmirroredNonFUSEEngine(t *testing.T) {
	host := t.TempDir()
	if err := os.WriteFile(filepath.Join(host, "host-only.bin"), []byte("host"), 0o644); err != nil {
		t.Fatal(err)
	}
	eng, _ := dataEngine(0, []byte("engine bytes"))
	eng.caps.UsesFUSE = false
	eng.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
		if ref.RelPath != "engine.bin" {
			return nil, EngineAttr{}, os.ErrNotExist
		}
		return &dataHandle{poolMockHandle: poolMockHandle{ino: 21}, data: []byte("engine bytes")}, EngineAttr{Ino: 21, Size: 12}, nil
	}
	h, _ := engineHandler(t, eng, host)
	jfs := &juiceFS{handler: h}
	if _, err := jfs.OpenFile("host-only.bin", os.O_RDONLY, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a host-only file opened through a non-FUSE engine: %v", err)
	}
	f, err := jfs.OpenFile("engine.bin", os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("engine file: %v", err)
	}
	defer f.Close()
	buf := make([]byte, 12)
	if n, err := f.(io.ReaderAt).ReadAt(buf, 0); n != 12 || (err != nil && !errors.Is(err, io.EOF)) || string(buf) != "engine bytes" {
		t.Fatalf("ReadAt = %d %v %q", n, err, buf)
	}
}

// Readahead of a synthetic inode opens by path.
func TestReadaheadSyntheticInodeOpensByPath(t *testing.T) {
	resetPrefetchOfflineState(t)
	eng := newPoolMockEngine()
	eng.setPath("a", 9)
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()
	rm := NewReadaheadManager(t.TempDir(), nil, nil)
	defer rm.Stop()
	rm.shareReads(pool)
	ran := rm.runRound(syntheticInodeBit|5, "a", 1, func(h ReadHandle, _ *readaheadMappingJob) {
		if h.Ino() != 9 {
			t.Errorf("handle ino %d, want 9", h.Ino())
		}
	})
	if !ran {
		t.Fatal("a synthetic inode round was refused (EINVAL)")
	}
}

// Stop ends a window round's size probe of a handle that never answers.
func TestReadaheadStopCancelsWindowStat(t *testing.T) {
	t.Setenv("JM_SERVER_READAHEAD", "")
	t.Setenv("JM_DEMAND_FIRST", "")
	resetPrefetchOfflineState(t)
	forceDefaultClass(t, netprofile.ClassSlow)
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)
	h := newBlockHandle(true)
	eng := newPoolMockEngine()
	eng.openFn = func(context.Context, NodeRef, int) (ReadHandle, EngineAttr, error) {
		return h, EngineAttr{Ino: 3}, nil
	}
	pool := newReadHandlePool(eng, 0, 0)
	defer pool.Stop()
	rm := NewReadaheadManager(t.TempDir(), nil, slowProfile(t))
	rm.shareReads(pool)
	readSequential(rm, 601, "reel.mov", 0, readaheadBlockSize)
	select {
	case <-h.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the window round never probed the size")
	}
	start := time.Now()
	rm.Stop()
	if d := time.Since(start); d > fuseStatTimeout()/2 {
		t.Fatalf("Stop waited %v on the hung stat", d)
	}
}

// shareReads stops a pool the manager made itself and stops owning.
func TestShareReadsReplacesOwnedPool(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	rm := NewReadaheadManager(root, nil, nil)
	l, err := rm.acquireRead(NodeRef{RelPath: "a.mov"})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	own := rm.reads
	shared := newReadHandlePool(newPoolMockEngine(), 0, 0)
	defer shared.Stop()
	rm.shareReads(shared)
	if rm.ownsReads {
		t.Fatal("manager still claims the shared pool")
	}
	if _, err := own.acquire(NodeRef{RelPath: "a.mov"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the replaced owned pool was not stopped: %v", err)
	}
	rm.Stop()
	if _, err := shared.acquire(NodeRef{Ino: 1, RelPath: "x"}); errors.Is(err, os.ErrClosed) {
		t.Fatal("Stop stopped the shared pool")
	}
}

// A file only the write pool opened still counts as recently opened.
func TestRecentlyOpenedCoversTheWritePool(t *testing.T) {
	h := &JuiceMountHandler{fusePath: "/fuse/root/", fdPool: NewFDPool()}
	defer h.fdPool.Stop()
	h.fdPool.mu.Lock()
	if h.fdPool.touched == nil {
		h.fdPool.touched = make(map[string]time.Time)
	}
	h.fdPool.touched["/fuse/root/dir/clip.mov"] = time.Now()
	h.fdPool.mu.Unlock()
	for p, want := range map[string]bool{
		"/fuse/root/dir/clip.mov":         true,
		"/fuse/root//dir/./x/../clip.mov": true,
		"/fuse/root/other.mov":            false,
		"/elsewhere/dir/clip.mov":         false,
	} {
		if got := h.recentlyOpened(77, p); got != want {
			t.Errorf("recentlyOpened(%q) = %v, want %v", p, got, want)
		}
	}
}

// A rename overwrites an unmirrored destination whose handle the pool holds:
// that handle goes. A rename onto itself keeps its handle.
func TestRenameDropsOverwrittenUnmirroredDestinationHandle(t *testing.T) {
	jfs, _, root := newIntegrityHarness(t)
	h := jfs.handler
	seedFile(t, jfs, h.store, root, "src.mov", []byte("source"))
	if err := os.WriteFile(filepath.Join(root, "dst.mov"), []byte("destination"), 0o644); err != nil {
		t.Fatal(err)
	}
	dl, err := h.reads.acquire(NodeRef{RelPath: "dst.mov"})
	if err != nil {
		t.Fatal(err)
	}
	oldDst := dl.Ino()
	dl.Release()
	srcIno := inodeOfPath(t, filepath.Join(root, "src.mov"))
	if err := jfs.Rename("src.mov", "dst.mov"); err != nil {
		t.Fatal(err)
	}
	h.reads.mu.Lock()
	_, stale := h.reads.entries[oldDst]
	h.reads.mu.Unlock()
	if stale && oldDst != srcIno {
		t.Fatal("the overwritten destination's handle stayed in the pool")
	}
	nl, err := h.reads.acquire(NodeRef{RelPath: "dst.mov"})
	if err != nil {
		t.Fatal(err)
	}
	defer nl.Release()
	if nl.Ino() != srcIno {
		t.Fatalf("dst.mov leases inode %d, want the moved file's %d", nl.Ino(), srcIno)
	}

	// Onto itself.
	seedFile(t, jfs, h.store, root, "same.mov", []byte("same"))
	sl, err := h.reads.acquire(NodeRef{RelPath: "same.mov"})
	if err != nil {
		t.Fatal(err)
	}
	sl.Release()
	_ = jfs.Rename("same.mov", "same.mov")
	if st := h.reads.Stats(); st.cached < 2 {
		t.Fatalf("a rename onto itself dropped a handle: %+v", st)
	}
}

// warmSidecar on an engine that does not read the mount leases the engine's
// handle; the host path is never opened.
func TestWarmSidecarThroughNonFUSEEngine(t *testing.T) {
	body := []byte("appledouble-body")
	eng, handle := dataEngine(31, body)
	eng.caps.UsesFUSE = false
	h, store := engineHandler(t, eng, t.TempDir())
	if err := store.Insert(metadata.MakeEntry("._clip", false, int64(len(body)), time.Now().Add(-time.Minute), 31)); err != nil {
		t.Fatal(err)
	}
	h.sidecar.enabled = true
	if !h.warmSidecar("._clip", filepath.Join(t.TempDir(), "no-such-host-file")) {
		t.Fatal("warm through the engine failed")
	}
	if handle.reads.Load() == 0 || eng.opens.Load() != 1 {
		t.Fatalf("engine opens=%d reads=%d", eng.opens.Load(), handle.reads.Load())
	}
	if st := h.reads.Stats(); st.inUse != 0 {
		t.Fatalf("warm left a lease held: %+v", st)
	}
}

// FlushStaleFDs on an engine without FUSE: concurrent flushes each report
// only their own drops, and an epoch change forgets pending preads.
func TestFlushStaleFDsConcurrentNonFUSE(t *testing.T) {
	eng := newPoolMockEngine()
	eng.caps.UsesFUSE = false
	h, _ := engineHandler(t, eng, t.TempDir())
	const k = 24
	for i := 1; i <= k; i++ {
		l, err := h.reads.acquire(NodeRef{Ino: uint64(i), RelPath: ""})
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	var total atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, m := h.FlushStaleFDs()
			total.Add(int64(c + m))
		}()
	}
	wg.Wait()
	if total.Load() != k {
		t.Fatalf("flushes reported %d drops in all, want %d", total.Load(), k)
	}
}

func TestEpochChangeForgetsPendingPreadsNonFUSE(t *testing.T) {
	resetPendingReads(t)
	eng := newPoolMockEngine()
	eng.caps.UsesFUSE = false
	engineHandler(t, eng, t.TempDir())
	late := make(chan readResult)
	defer close(late)
	if !pendingFUSEReadResults.adopt(*readKey("a", 4, 1, 0, 8), make([]byte, 8), late, pendingFUSEReadResults.epoch(4, "a")) {
		t.Fatal("pread not adopted")
	}
	eng.setEpoch(2, true)
	if n := pendingFUSEReadResults.len(); n != 0 {
		t.Fatalf("%d pending preads survived an epoch change", n)
	}
}

// asyncConfirmPhantomPurge must not Lstat the host path or purge mirrored
// entries when the engine does not read FUSE.
func TestAsyncConfirmPhantomPurgeSkippedNonFUSE(t *testing.T) {
	eng := newPoolMockEngine()
	eng.caps.UsesFUSE = false
	h, store := engineHandler(t, eng, t.TempDir())
	if err := store.Insert(metadata.MakeEntry("clip.mov", false, 64, time.Now(), 41)); err != nil {
		t.Fatal(err)
	}
	prevMode := phantomConfirmMode
	phantomConfirmMode = "1"
	defer func() { phantomConfirmMode = prevMode }()

	h.asyncConfirmPhantomPurge("clip.mov", filepath.Join(h.fusePath, "clip.mov"))
	time.Sleep(30 * time.Millisecond)
	if store.LookupByPath("clip.mov") == nil {
		t.Fatal("asyncConfirmPhantomPurge purged a valid entry on a non-FUSE engine")
	}
}

// acceptOfflineReplacement on a non-FUSE engine must evict any pooled read
// handle at the pre-mutation destination inode (even though Store already
// rewrote destination.Path before cache/handle invalidation runs).
func TestOfflineReplacementEvictsDestinationHandleNonFUSE(t *testing.T) {
	oldOffline := pin.IsOffline()
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(oldOffline) })

	eng := newPoolMockEngine()
	eng.caps.UsesFUSE = false
	h, store := engineHandler(t, eng, t.TempDir())
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spoolMeta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(spoolMeta)
	spool, err := NewSpoolStore(t.TempDir(), 0, spoolMeta)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { spool.Stop() })
	if _, err := NewDrainer(spool, DrainerConfig{FuseRoot: h.fusePath}); err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, nil)

	const logicalURL = "redis://127.0.0.1:6379/1"
	backendDigest, err := cache.BackendIdentity(logicalURL)
	if err != nil {
		t.Fatal(err)
	}
	binding := cache.VolumeBinding{
		Version:   1,
		Backend:   backendDigest,
		UUID:      "format-one",
		BlockSize: cache.DefaultBlockSize,
	}
	if err := cache.SaveVolumeBinding(store, binding); err != nil {
		t.Fatal(err)
	}
	sess, err := cache.NewSession(cache.SessionConfig{
		Store:        store,
		LogicalURL:   logicalURL,
		StateDir:     t.TempDir(),
		Options:      &redis.Options{Addr: "127.0.0.1:6379"},
		VerifyReader: func(*cache.Reader) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Stop() })
	gate, err := metadata.OpenCachePathEligibility(store)
	if err != nil {
		t.Fatal(err)
	}
	h.SetBoundCacheSession(sess, nil, gate)

	const destIno = uint64(42)
	origDest := metadata.MakeEntry("clip.mov", false, 12, time.Unix(1700000001, 0), 41)
	origDest.MtimeNsecKnown = true
	if err := store.Insert(origDest); err != nil {
		t.Fatal(err)
	}

	obs, err := gate.CaptureCachePath("clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	pathBinding := metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}
	proof := metadata.RedisPathProof{
		FormatUUID: binding.UUID,
		Path:       obs.Path,
		Root:       metadata.RedisPathNode{Path: ".", Inode: 1, ParentInode: 1, Type: 2},
		Nodes: []metadata.RedisPathNode{{
			Path: "clip.mov", Inode: 41, ParentInode: 1, Size: 12, Type: 1, MtimeSec: 1700000001,
		}},
	}
	if err := gate.ConfirmCachePath(pathBinding, obs, proof); err != nil {
		t.Fatal(err)
	}
	id, ok := store.LookupCachedFileIdentity("clip.mov")
	if !ok {
		t.Fatal("missing cached destination identity")
	}
	destRef, ok := gate.SnapshotEligibleCachePath(pathBinding, id)
	if !ok {
		t.Fatal("destination not snapshot-eligible")
	}
	priorSpool, err := spool.OpenWrite("prior.mov")
	if err != nil {
		t.Fatal(err)
	}
	priorSrc := metadata.MakeEntry("prior.mov", false, 5, time.Unix(1700000002, 0), destIno)
	priorSrc.LocalOnly = true
	priorSrc.MtimeNsecKnown = true
	if err := store.Insert(priorSrc); err != nil {
		t.Fatal(err)
	}
	priorParents, err := store.CaptureSpoolRenameParents("prior.mov")
	if err != nil {
		t.Fatal(err)
	}
	priorTok, err := store.CaptureMirror("prior.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := priorSpool.WriteAt([]byte("prior"), 0); err != nil {
		t.Fatal(err)
	}
	priorSpool.ReleaseHandle()
	priorImg, err := spool.openReplacementImage(priorSpool.spoolFile, priorSpool.file)
	if err != nil {
		t.Fatal(err)
	}
	priorMeta, err := priorImg.Seal()
	if err != nil {
		priorImg.Close()
		t.Fatal(err)
	}
	_ = priorSpool.file.Close()
	priorSpool.file = nil
	priorSpool.closed = true
	priorSpool.writing.Store(false)
	priorSpool.writtenEnd, priorSpool.contiguousEnd = priorMeta.Size, priorMeta.Size

	graph := slicegraph.Graph{
		Version: slicegraph.Version,
		Length:  12,
		Chunks:  []slicegraph.Chunk{{Index: 0, Extents: []slicegraph.Extent{{Pos: 0, SliceID: 101, Size: 12, Len: 12}}}},
	}
	encodedGraph, err := graph.Canonical()
	if err != nil {
		priorImg.Close()
		t.Fatal(err)
	}
	digest := sha256.Sum256(encodedGraph)
	op1, err := metadata.NewSpoolCustodyID()
	if err != nil {
		priorImg.Close()
		t.Fatal(err)
	}
	_, priorSourceEpoch, err := spoolMeta.DrainBase(priorSpool.id)
	if err != nil {
		priorImg.Close()
		t.Fatal(err)
	}
	priorW := metadata.SpoolReplacementWitness{
		Version:            1,
		OperationID:        op1,
		SourceRowID:        priorSpool.id,
		SourceFile:         priorSpool.spoolFile,
		SourceIdentity:     priorImg.identity,
		Source:             priorTok,
		SourceParents:      priorParents,
		Image:              priorMeta,
		CurrentDestination: destRef.Chain[len(destRef.Chain)-1].Token,
		Destination:        destRef,
		Binding:            pathBinding,
		Graph:              encodedGraph,
		GraphDigest:        hex.EncodeToString(digest[:]),
		SourceEpoch:        priorSourceEpoch,
		AcceptedEpoch:      priorSourceEpoch,
	}
	if _, err := store.AcceptSpoolReplacement(priorW, func() error { return nil }); err != nil {
		priorImg.Close()
		t.Fatal(err)
	}
	priorImg.Close()
	priorSpool.replacement = &priorW
	priorSpool.nfsPath = "clip.mov"
	if !spool.index.Move("prior.mov", "clip.mov", priorSpool) {
		t.Fatal("failed to move prior replacement in spool index")
	}

	// Cache a pooled read handle at the pre-mutation destination inode.
	eng.setPath("clip.mov", destIno)
	lease, err := h.reads.acquire(NodeRef{Ino: destIno, RelPath: "clip.mov"})
	if err != nil {
		t.Fatal(err)
	}
	lease.Release()
	h.reads.mu.Lock()
	_, cachedBefore := h.reads.entries[destIno]
	h.reads.mu.Unlock()
	if !cachedBefore {
		t.Fatal("expected pooled read handle at destination inode before replacement")
	}

	destEntry := store.LookupByPath("clip.mov")
	if destEntry == nil || destEntry.Inode != destIno || !destEntry.LocalOnly {
		t.Fatalf("unexpected pre-replacement destination entry: %+v", destEntry)
	}
	srcSpool, err := spool.OpenWrite("src.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srcSpool.WriteAt([]byte("new-edit"), 0); err != nil {
		t.Fatal(err)
	}
	srcSpool.ReleaseHandle()
	srcEntry := metadata.MakeEntry("src.mov", false, 8, time.Unix(1700000003, 0), h.nextSyntheticInode())
	srcEntry.LocalOnly = true
	srcEntry.MtimeNsecKnown = true
	if err := store.Insert(srcEntry); err != nil {
		t.Fatal(err)
	}
	srcEntry = store.LookupByPath("src.mov")

	jfs := &juiceFS{handler: h}
	handled, err := jfs.acceptOfflineReplacement(srcEntry, destEntry, &namespaceOperation{})
	if !handled || err != nil {
		t.Fatalf("acceptOfflineReplacement handled=%v err=%v", handled, err)
	}

	h.reads.mu.Lock()
	_, cachedAfter := h.reads.entries[destIno]
	h.reads.mu.Unlock()
	if cachedAfter {
		t.Fatalf("pooled read handle at destination inode %d remained cached after offline replacement", destIno)
	}
	if eng.handles[0].closes.Load() != 1 {
		t.Fatalf("destination handle closes = %d, want 1", eng.handles[0].closes.Load())
	}
}

var _ = syscall.EINVAL
