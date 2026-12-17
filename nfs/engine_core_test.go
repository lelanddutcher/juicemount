package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// mockEngine records control messages and answers them with reply.
type mockEngine struct {
	mu     sync.Mutex
	calls  []mockControlCall
	reply  func(class ControlClass, msg []byte) ([]byte, error)
	closed bool
}

type mockControlCall struct {
	class    ControlClass
	cmd      uint32
	deadline time.Duration
}

func (m *mockEngine) Caps() EngineCaps { return EngineCaps{} }
func (m *mockEngine) Identity(context.Context) (EngineIdentity, error) {
	return EngineIdentity{}, nil
}
func (m *mockEngine) OpenRead(context.Context, NodeRef) (ReadHandle, EngineAttr, error) {
	return nil, EngineAttr{}, syscall.ENOSYS
}
func (m *mockEngine) Prefetch(context.Context, NodeRef, int64, int64) error { return nil }
func (m *mockEngine) OnEpochChange(func(uint64))                            {}
func (m *mockEngine) Close() error                                          { m.closed = true; return nil }

func (m *mockEngine) Control(ctx context.Context, class ControlClass, msg []byte, maxReply int, want func([]byte) int) ([]byte, error) {
	d, _ := ctx.Deadline()
	m.mu.Lock()
	m.calls = append(m.calls, mockControlCall{class: class, cmd: binary.BigEndian.Uint32(msg[0:4]), deadline: time.Until(d)})
	m.mu.Unlock()
	r, err := m.reply(class, msg)
	if err != nil {
		return nil, err
	}
	if n := want(r); len(r) > n {
		r = r[:n]
	}
	return r, nil
}

func (m *mockEngine) lastCall(t *testing.T) mockControlCall {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.calls) == 0 {
		t.Fatal("no control message reached the engine")
	}
	return m.calls[len(m.calls)-1]
}

func writeEngineFile(t *testing.T, root, rel string, data []byte) uint64 {
	t.Helper()
	full := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, data, 0o644); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(full, &st); err != nil {
		t.Fatal(err)
	}
	return uint64(st.Ino) //nolint:unconvert
}

func TestFUSEEngineOpenReadConformance(t *testing.T) {
	root := t.TempDir()
	data := []byte("hello engine")
	ino := writeEngineFile(t, root, "dir/clip.mov", data)
	e := NewFUSEEngine(root)
	for _, ref := range []NodeRef{{Ino: ino, RelPath: "dir/clip.mov"}, {RelPath: "/dir/clip.mov"}, {Ino: ino, RelPath: "dir/./x/../clip.mov"}} {
		h, attr, err := e.OpenRead(context.Background(), ref)
		if err != nil {
			t.Fatalf("OpenRead(%+v): %v", ref, err)
		}
		if attr.Ino != ino || h.Ino() != ino || attr.Size != int64(len(data)) || attr.Dev == 0 || attr.Mode.IsDir() || attr.Mtime.IsZero() {
			t.Fatalf("attr %+v, handle ino %d; want ino %d size %d", attr, h.Ino(), ino, len(data))
		}
		p := make([]byte, 6)
		if n, err := h.ReadAt(context.Background(), p, 6); err != nil || string(p[:n]) != "engine" {
			t.Fatalf("ReadAt = %q, %v", p[:n], err)
		}
		if st, err := h.Stat(context.Background()); err != nil || st.Ino != ino {
			t.Fatalf("Stat = %+v, %v", st, err)
		}
		if h.Epoch() != 0 {
			t.Fatalf("epoch %d, want 0", h.Epoch())
		}
		_ = h.Close()
	}
	if c := e.Caps(); !c.UsesFUSE || c.ReadLaneWidth <= 0 {
		t.Fatalf("caps %+v", c)
	}
	id, err := e.Identity(context.Background())
	if err != nil || id.Dev == 0 || id.MountGen != 0 {
		t.Fatalf("Identity = %+v, %v", id, err)
	}
}

// A path that now names another inode must never be returned under ref.Ino.
func TestFUSEEngineOpenReadInodeMismatchIsESTALE(t *testing.T) {
	root := t.TempDir()
	ino := writeEngineFile(t, root, "a", []byte("a"))
	e := NewFUSEEngine(root)
	_, _, err := e.OpenRead(context.Background(), NodeRef{Ino: ino + 1000, RelPath: "a"})
	if !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("err %v, want ESTALE", err)
	}
}

func TestFUSEEngineRefusesTraversalAndSyntheticInodes(t *testing.T) {
	root := t.TempDir()
	writeEngineFile(t, root, "a", []byte("a"))
	e := NewFUSEEngine(root)
	ctx := context.Background()
	for _, rel := range []string{"..", "../a", "x/../../a", "/../a", "a\x00b"} {
		if _, _, err := e.OpenRead(ctx, NodeRef{RelPath: rel}); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("OpenRead(%q) err %v, want EINVAL", rel, err)
		}
		if err := e.Prefetch(ctx, NodeRef{RelPath: rel}, 0, 1); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("Prefetch(%q) err %v, want EINVAL", rel, err)
		}
	}
	syn := NodeRef{Ino: syntheticInodeBit | 5, RelPath: "a"}
	if _, _, err := e.OpenRead(ctx, syn); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("OpenRead(synthetic) err %v, want EINVAL", err)
	}
	if err := e.Prefetch(ctx, syn, 0, 1); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("Prefetch(synthetic) err %v, want EINVAL", err)
	}
	if checkEngineRef(NodeRef{Ino: 5}) != nil {
		t.Fatal("a real inode was refused")
	}
}

// An open that races a remount keeps the epoch sampled before it opened.
func TestFUSEEngineOpenReadSamplesEpochBeforeOpen(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "5000")
	root := t.TempDir()
	fifo := filepath.Join(root, "pipe")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	e := NewFUSEEngine(root)
	var seen []uint64
	e.OnEpochChange(func(n uint64) { seen = append(seen, n) })
	type res struct {
		h   ReadHandle
		err error
	}
	got := make(chan res, 1)
	go func() {
		h, _, err := e.OpenRead(context.Background(), NodeRef{RelPath: "pipe"})
		got <- res{h, err}
	}()
	time.Sleep(50 * time.Millisecond) // the open blocks until a writer opens
	if n := e.advanceEpoch(); n != 1 {
		t.Fatalf("epoch %d, want 1", n)
	}
	w, err := os.OpenFile(fifo, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	r := <-got
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer r.h.Close()
	if r.h.Epoch() != 0 {
		t.Fatalf("a handle opened across the remount carries epoch %d, want the old 0", r.h.Epoch())
	}
	if len(seen) != 1 || seen[0] != 1 {
		t.Fatalf("listener saw %v", seen)
	}
	writeEngineFile(t, root, "b", []byte("b"))
	h, _, err := e.OpenRead(context.Background(), NodeRef{RelPath: "b"})
	if err != nil || h.Epoch() != 1 {
		t.Fatalf("new open: epoch %v, err %v", h, err)
	}
	_ = h.Close()
}

func TestFUSEEngineAfterClose(t *testing.T) {
	root := t.TempDir()
	writeEngineFile(t, root, "a", []byte("a"))
	e := NewFUSEEngine(root)
	_ = e.Close()
	ctx := context.Background()
	if _, _, err := e.OpenRead(ctx, NodeRef{RelPath: "a"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("OpenRead err %v", err)
	}
	if err := e.Prefetch(ctx, NodeRef{RelPath: "a"}, 0, 1); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Prefetch err %v", err)
	}
	if _, err := e.Control(ctx, ControlMeta, controlHeader(jfsMsgPinCache, 0), 1, func([]byte) int { return 1 }); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Control err %v", err)
	}
	if _, err := e.Identity(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Identity err %v", err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	e2 := NewFUSEEngine(root)
	if _, _, err := e2.OpenRead(cancelled, NodeRef{RelPath: "a"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenRead on a cancelled context: %v", err)
	}
}

func TestFUSEEnginePrefetchBounds(t *testing.T) {
	root := t.TempDir()
	ino := writeEngineFile(t, root, "a", bytes.Repeat([]byte{1}, 3<<20))
	e := NewFUSEEngine(root)
	ctx := context.Background()
	if err := e.Prefetch(ctx, NodeRef{RelPath: "a"}, -1, 10); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("off < 0: %v", err)
	}
	for _, n := range []int64{0, -5} {
		if err := e.Prefetch(ctx, NodeRef{RelPath: "missing"}, 0, n); err != nil {
			t.Fatalf("length %d: %v", n, err)
		}
	}
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)
	if err := e.Prefetch(ctx, NodeRef{Ino: ino, RelPath: "a"}, 1<<20, 8<<20); err != nil {
		t.Fatalf("prefetch past EOF: %v", err)
	}
	if inUse, _ := fuseDataGateDepth(); inUse != 0 {
		t.Fatalf("prefetch leaked %d data slots", inUse)
	}
}

// FUSEEngine.Control picks the shared channel for ControlMeta and the lane
// for ControlQuick.
func TestFUSEEngineControlRoutesByClass(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsControls, root)
		delete(jfsLanes, root)
		jfsControlsMu.Unlock()
	})
	var got []string
	lane, shared := refreshJFSControl(root), sharedJFSControl(root)
	shared.testExchange = func([]byte, int) ([]byte, error) { got = append(got, "shared"); return []byte{0}, nil }
	lane.testExchange = func([]byte, int) ([]byte, error) { got = append(got, "lane"); return []byte{0}, nil }
	e := NewFUSEEngine(root)
	one := func([]byte) int { return 1 }
	if _, err := e.Control(context.Background(), ControlMeta, controlHeader(jfsMsgPinCache, 0), 1, one); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Control(context.Background(), ControlQuick, controlHeader(jfsMsgRefreshInode, 0), 1, one); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "shared" || got[1] != "lane" {
		t.Fatalf("channels %v, want [shared lane]", got)
	}
}

// 1105 and 1106 go through Engine.Control on the meta channel with their
// own timeouts; 1107 on the quick channel.
func TestControlMessagesRouteThroughEngine(t *testing.T) {
	m := &mockEngine{reply: func(_ ControlClass, msg []byte) ([]byte, error) {
		switch binary.BigEndian.Uint32(msg[0:4]) {
		case jfsMsgLinkPolicy:
			return append([]byte{0}, encodeLinkPolicy(jfsLinkUpstream)...), nil
		case jfsMsgRefreshInode:
			r := make([]byte, jfsRefreshReplyLen)
			r[1] = jfsRefreshKernelAccepted
			return r, nil
		}
		return []byte{0}, nil
	}}
	if err := NewJFSBlockPinnerOn(m).Start(42, 2); err != nil {
		t.Fatal(err)
	}
	if c := m.lastCall(t); c.class != ControlMeta || c.cmd != jfsMsgPinCache || c.deadline > jfsPinTimeout || c.deadline < jfsPinTimeout-time.Second {
		t.Fatalf("pin: %+v", c)
	}
	f := newLinkFollower(engineControl{m, ControlMeta})
	if p, err := f.exchange(nil); err != nil || p != jfsLinkUpstream {
		t.Fatalf("link policy = %+v, %v", p, err)
	}
	if c := m.lastCall(t); c.class != ControlMeta || c.cmd != jfsMsgLinkPolicy || c.deadline > jfsLinkTimeout {
		t.Fatalf("link policy: %+v", c)
	}
	h := &JuiceMountHandler{fusePath: t.TempDir(), engine: m}
	if err := h.refreshContentNow(5, filepath.Join(h.fusePath, "missing")); err != nil {
		t.Fatal(err)
	}
	if c := m.lastCall(t); c.class != ControlQuick || c.cmd != jfsMsgRefreshInode || c.deadline > contentRefreshTimeout {
		t.Fatalf("refresh: %+v", c)
	}
	m.reply = func(ControlClass, []byte) ([]byte, error) { return nil, errors.New("boom") }
	if err := NewJFSBlockPinnerOn(m).Cancel(1); err == nil || err.Error() != "boom" {
		t.Fatalf("pin error lost: %v", err)
	}
}

// A handler without an engine refreshes through the mount's lane directly.
func TestRefreshContentNowWithoutEngineUsesLane(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsControls, root)
		delete(jfsLanes, root)
		jfsControlsMu.Unlock()
	})
	var sent int
	refreshJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		sent++
		if binary.BigEndian.Uint32(msg[0:4]) != jfsMsgRefreshInode {
			t.Errorf("cmd %d", binary.BigEndian.Uint32(msg[0:4]))
		}
		r := make([]byte, jfsRefreshReplyLen)
		r[1] = jfsRefreshKernelAccepted
		return r, nil
	}
	h := &JuiceMountHandler{fusePath: root}
	if err := h.refreshContentNow(5, filepath.Join(root, "missing")); err != nil || sent != 1 {
		t.Fatalf("err %v, sent %d", err, sent)
	}
	if NewHandler(nil, "").Engine() != nil {
		t.Fatal("a handler without a FUSE path got an engine")
	}
	if _, ok := NewHandler(nil, root).Engine().(*FUSEEngine); !ok {
		t.Fatal("the default engine is not a FUSEEngine")
	}
	m := &mockEngine{}
	if NewHandler(nil, root, WithEngine(m)).Engine() != m {
		t.Fatal("WithEngine ignored")
	}
}

// A teammate's edit of a file renamed while it runs: the refresh state
// stays with the inode, and a READ under the new name waits for it. A new
// file at the old path starts clean; synthetic inodes are never refreshed.
func TestContentRefreshFollowsInodeAcrossRename(t *testing.T) {
	release, started := make(chan struct{}), make(chan string, 4)
	c := newContentRefresher(func(_ uint64, p string) error { started <- p; <-release; return nil })
	c.begin("a.mov", 9, "/fuse/a.mov")
	<-started
	c.begin("b.mov", 9, "/fuse/b.mov") // renamed during the edit
	if !c.pending(9) {
		t.Fatal("the renamed file lost its refresh state")
	}
	c.mu.Lock()
	n, st := len(c.byInode), c.byInode[9]
	c.mu.Unlock()
	if n != 1 || st.name != "b.mov" || st.fusePath != "/fuse/b.mov" {
		t.Fatalf("%d states, state %+v", n, st)
	}
	if !errors.Is(c.wait(9, 20*time.Millisecond), errRefreshPending) {
		t.Fatal("a READ under the new name did not wait for the refresh")
	}
	if c.pending(10) || c.wait(10, time.Millisecond) != nil {
		t.Fatal("a new file at the old path inherited the state")
	}
	close(release)
	if p := <-started; p != "/fuse/b.mov" {
		t.Fatalf("the coalesced rerun refreshed %q, want the new path", p)
	}
	if err := c.wait(9, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	waitRefreshIdle(t, c)
	c.begin("spool.mov", syntheticInodeBit|3, "/fuse/spool.mov")
	if c.waiting.Load() != 0 || c.pending(syntheticInodeBit|3) {
		t.Fatal("a synthetic inode started a refresh")
	}
}

func TestRecentlyOpenedCleansPaths(t *testing.T) {
	h := &JuiceMountHandler{fusePath: "/fuse/root/", fdPool: NewFDPool()}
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
		"/fuse/rootdir/clip.mov":          false,
		"/elsewhere/dir/clip.mov":         false,
	} {
		if got := h.recentlyOpened(p); got != want {
			t.Errorf("recentlyOpened(%q) = %v, want %v", p, got, want)
		}
	}
}

// Preads of one inode coalesce under any name (a rename keeps the inode).
func TestJUKEBOXJoinFollowsInodeAcrossRename(t *testing.T) {
	resetPendingReads(t)
	fp := newFakePread('R')
	p := make([]byte, 4)
	joinOrReadFUSE(fp.read, readKey("a.mov", 7, 1, 0, 4), "a.mov", p, 0, 10*time.Millisecond)
	joinOrReadFUSE(fp.read, readKey("b.mov", 7, 1, 0, 4), "b.mov", p, 0, 10*time.Millisecond)
	if c := fp.calls.Load(); c != 1 {
		t.Fatalf("preads %d, want 1: the renamed file's retry must join", c)
	}
	pendingFUSEReadResults.forgetIno(syntheticInodeBit | 7) // never a FUSE inode
	if pendingFUSEReadResults.len() != 1 {
		t.Fatal("a synthetic forget dropped a real inode's pread")
	}
	if (&cachedFile{name: "s", inode: syntheticInodeBit | 1, fuseFD: testFD, cachedInfo: &snapshotFileInfo{}}).pendingReadKey(0, 1) != nil {
		t.Fatal("a synthetic inode got a join key")
	}
	fp.unblock()
	waitPreadsDone(t)
}

// startPendingPread leaves one timed-out pread of key registered.
func startPendingPread(t *testing.T, key *pendingReadKey) *fakePread {
	t.Helper()
	fp := newFakePread('O')
	joinOrReadFUSE(fp.read, key, key.name, make([]byte, key.n), key.off, 10*time.Millisecond)
	if pendingFUSEReadResults.len() != 1 {
		t.Fatal("the pread was not registered")
	}
	return fp
}

// The content hooks drop an inode's preads with no SSD cache reader too.
func TestContentHooksForgetInodeWithoutCacheReader(t *testing.T) {
	resetPendingReads(t)
	jfs, store, fuseRoot := newIntegrityHarness(t)
	seedFile(t, jfs, store, fuseRoot, "dir/clip.mov", []byte("data"))
	h := jfs.handler
	if h.cacheReader.Load() != nil {
		t.Fatal("the harness has a cache reader")
	}
	ino := store.LookupByPath("dir/clip.mov").Inode

	fp := startPendingPread(t, readKey("old/name.mov", ino, 1, 0, 4))
	h.invalidateReadCaches("dir/clip.mov")
	if pendingFUSEReadResults.len() != 0 {
		t.Fatal("invalidateReadCaches kept the inode's pread")
	}
	fp.unblock()
	waitPreadsDone(t)

	fp = startPendingPread(t, readKey("old/name.mov", 77, 1, 0, 4))
	before := pendingFUSEReadResults.epoch(77)
	h.onScanContentInvalidated("dir/other.mov", 77)
	if pendingFUSEReadResults.len() != 0 || pendingFUSEReadResults.epoch(77) == before {
		t.Fatal("onScanContentInvalidated kept the inode's pread or epoch")
	}
	fp.unblock()
	waitPreadsDone(t)

	// An unknown path moves every epoch: no pread may register after it.
	before = pendingFUSEReadResults.epoch(5)
	h.invalidateReadCaches("not/mirrored.mov")
	if pendingFUSEReadResults.epoch(5) == before {
		t.Fatal("an unresolved invalidation left the epochs")
	}
}

// A remount: FlushStaleFDs drops every registered pread and moves the
// engine's epoch.
func TestFlushStaleFDsForgetsPreadsAndAdvancesEpoch(t *testing.T) {
	resetPendingReads(t)
	h := NewHandler(nil, t.TempDir())
	t.Cleanup(func() { h.StopHandler() })
	fe := h.Engine().(*FUSEEngine)
	var seen uint64
	fe.OnEpochChange(func(n uint64) { seen = n })
	fp := startPendingPread(t, readKey("a.mov", 7, 1, 0, 4))
	before := pendingFUSEReadResults.epoch(7)
	h.FlushStaleFDs()
	if pendingFUSEReadResults.len() != 0 || pendingFUSEReadResults.epoch(7) == before {
		t.Fatal("FlushStaleFDs kept a pread of the old mount")
	}
	if seen != 1 || fe.epoch.Load() != 1 {
		t.Fatalf("epoch listener saw %d, engine epoch %d; want 1", seen, fe.epoch.Load())
	}
	fp.unblock()
	waitPreadsDone(t)
}

// The epochs map is bounded, and an inode's epoch never goes back.
func TestPendingEpochsBounded(t *testing.T) {
	r := newPendingFUSEReads(4)
	r.forgetIno(1)
	e1 := r.epoch(1)
	for i := uint64(2); i < pendingEpochsMax+10; i++ {
		r.forgetIno(i)
	}
	if len(r.epochs) > pendingEpochsMax {
		t.Fatalf("epochs map grew to %d", len(r.epochs))
	}
	if r.epoch(1) < e1 {
		t.Fatal("an epoch went back")
	}
}
