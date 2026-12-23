package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"golang.org/x/sys/unix"
)

const syntheticInodeBit = 1 << 63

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
	waitForParked(t, "select", "(*FUSEEngine).OpenRead(") // until a writer opens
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

func TestRecentlyOpenedFollowsTheReadPool(t *testing.T) {
	eng := newPoolMockEngine()
	eng.setPath("dir/clip.mov", 5)
	h := &JuiceMountHandler{reads: newReadHandlePool(eng, 0, 0)}
	defer h.reads.Stop()
	if h.recentlyOpened(5, "") {
		t.Fatal("an inode never opened counts as recently opened")
	}
	l, err := h.reads.acquire(NodeRef{Ino: 5, RelPath: "dir/clip.mov"})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if !h.recentlyOpened(5, "") || h.recentlyOpened(6, "") {
		t.Fatal("recentlyOpened does not follow the inode the pool opened")
	}
	if (&JuiceMountHandler{}).recentlyOpened(5, "") {
		t.Fatal("a handler without a pool holds nothing open")
	}
}

// Preads of one inode coalesce under any name (a rename keeps the inode).
func TestJUKEBOXJoinFollowsInodeAcrossRename(t *testing.T) {
	resetPendingReads(t)
	fp := newFakePread('R')
	p := make([]byte, 4)
	joinOrReadFUSE(fp.read, readKey("a.mov", 7, 1, 0, 4), "a.mov", p, 0, 10*time.Millisecond)
	joinOrReadFUSE(fp.read, readKey("b.mov", 7, 1, 0, 4), "b.mov", p, 0, 10*time.Millisecond)
	// A second pread would count as a second demand read. The first one's
	// goroutine may start after the bound ended.
	if n := foregroundDemand.inflight(); n != 1 {
		t.Fatalf("preads %d, want 1: the renamed file's retry must join", n)
	}
	waitUntil(t, "the pread to start", func() bool { return fp.calls.Load() == 1 })
	pendingFUSEReadResults.forgetIno(syntheticInodeBit | 7) // never a FUSE inode
	if pendingFUSEReadResults.len() != 1 {
		t.Fatal("a synthetic forget dropped a real inode's pread")
	}
	if (&cachedFile{name: "s", inode: syntheticInodeBit | 1, cachedInfo: &snapshotFileInfo{}}).pendingReadKey(testLease, 0, 1) != nil {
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
	before := pendingFUSEReadResults.epoch(77, "")
	h.onScanContentInvalidated("dir/other.mov", 77)
	if pendingFUSEReadResults.len() != 0 || pendingFUSEReadResults.epoch(77, "") == before {
		t.Fatal("onScanContentInvalidated kept the inode's pread or epoch")
	}
	fp.unblock()
	waitPreadsDone(t)

	// An unknown path moves every epoch: no pread may register after it.
	before = pendingFUSEReadResults.epoch(5, "")
	h.invalidateReadCaches("not/mirrored.mov")
	if pendingFUSEReadResults.epoch(5, "") == before {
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
	before := pendingFUSEReadResults.epoch(7, "")
	h.FlushStaleFDs()
	if pendingFUSEReadResults.len() != 0 || pendingFUSEReadResults.epoch(7, "") == before {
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
	e1 := r.epoch(1, "")
	for i := uint64(2); i < pendingEpochsMax+10; i++ {
		r.forgetIno(i)
	}
	if len(r.epochs) > pendingEpochsMax {
		t.Fatalf("epochs map grew to %d", len(r.epochs))
	}
	if r.epoch(1, "") < e1 {
		t.Fatal("an epoch went back")
	}
}

// forgetIno(0) forgets every entry: a pread adopted under its old name
// survives a rename's invalidation of the new name otherwise.
func TestForgetInoZeroDropsRenamedEntries(t *testing.T) {
	resetPendingReads(t)
	fp := startPendingPread(t, readKey("a.mov", 7, 1, 0, 4))
	got := make(chan error, 1)
	go func() {
		_, err := joinOrReadFUSE(fp.read, readKey("a.mov", 7, 1, 0, 4), "a.mov", make([]byte, 4), 0, 5*time.Second)
		got <- err
	}()
	waitForParked(t, "select", "(*pendingFUSEReads).join(")
	before := pendingFUSEReadResults.epoch(7, "a.mov")
	pendingFUSEReadResults.forgetIno(0)
	if pendingFUSEReadResults.len() != 0 || pendingFUSEReadResults.epoch(7, "a.mov") == before {
		t.Fatal("forgetIno(0) kept an entry or an epoch")
	}
	fp.unblock()
	if err := <-got; !errors.Is(err, errFUSETimeout) {
		t.Fatalf("waiting retry err %v, want JUKEBOX", err)
	}
	waitPreadsDone(t)
}

// The renamed file's name misses the store: the hooks must not leave the
// entry adopted under the old name joinable by its inode.
func TestInvalidationOfUnresolvedNameDropsRenamedEntry(t *testing.T) {
	jfs, _, _ := newIntegrityHarness(t)
	h := jfs.handler
	for name, call := range map[string]func(){
		"invalidateReadCaches":      func() { h.invalidateReadCaches("b.mov") },
		"onScanContentInvalidated0": func() { h.onScanContentInvalidated("b.mov", 0) },
	} {
		t.Run(name, func(t *testing.T) {
			resetPendingReads(t)
			fp := startPendingPread(t, readKey("a.mov", 7, 1, 0, 4))
			call()
			if pendingFUSEReadResults.len() != 0 {
				t.Fatal("a pre-rename entry stayed joinable")
			}
			if _, _, ok := pendingFUSEReadResults.join(*readKey("b.mov", 7, 1, 0, 4), make([]byte, 4), time.Millisecond); ok {
				t.Fatal("the renamed file's retry joined the pre-rename pread")
			}
			fp.unblock()
			waitPreadsDone(t)
		})
	}
}

// A path-only invalidation moves that name's epoch (and no other's), so a
// pread that has not registered yet is refused.
func TestUnpairedPathForgetRefusesPreAdoptPread(t *testing.T) {
	resetPendingReads(t)
	reg := pendingFUSEReadResults
	mine, other := reg.epoch(7, "a.mov"), reg.epoch(8, "other.mov")
	reg.forget("a.mov", false)
	late := func() <-chan readResult { c := make(chan readResult); return c }
	if reg.adopt(*readKey("a.mov", 7, 1, 0, 4), make([]byte, 4), late(), mine) {
		t.Fatal("a pread started before the invalidation was adopted")
	}
	if !reg.adopt(*readKey("other.mov", 8, 1, 0, 4), make([]byte, 4), late(), other) {
		t.Fatal("an unrelated name's pread was refused")
	}
	if reg.epoch(7, "a.mov") <= mine {
		t.Fatal("the name's epoch did not advance")
	}
}

// The handler's path-only hooks each advance the epoch of the name.
func TestPathOnlyHooksAdvanceNameEpoch(t *testing.T) {
	jfs, _, _ := newIntegrityHarness(t)
	h := jfs.handler
	for name, call := range map[string]func(){
		"invalidatePooledFDs":        func() { h.invalidatePooledFDs("a.mov") },
		"invalidatePooledReadFDs":    func() { h.invalidatePooledReadFDs("a.mov") },
		"onRemotePathInvalidated(f)": func() { h.onRemotePathInvalidated("a.mov", false) },
	} {
		t.Run(name, func(t *testing.T) {
			resetPendingReads(t)
			before := pendingFUSEReadResults.epoch(7, "a.mov")
			call()
			if pendingFUSEReadResults.epoch(7, "a.mov") == before {
				t.Fatal("the epoch did not move")
			}
		})
	}
}

// Prefetch counts remaining bytes: off+length may exceed MaxInt64.
func TestFUSEEnginePrefetchNoOverflowSkip(t *testing.T) {
	root := t.TempDir()
	writeEngineFile(t, root, "a", bytes.Repeat([]byte{1}, 1<<20))
	e := NewFUSEEngine(root)
	ctx := context.Background()
	resetFUSEDataGateCounts()
	t.Cleanup(resetFUSEDataGateCounts)
	// With every background slot taken, a loop that runs reports EAGAIN; the
	// old wrapped end skipped it and returned nil.
	var releases []func()
	for {
		rel, ok := tryAcquireFUSEDataBackground()
		if !ok {
			break
		}
		releases = append(releases, rel)
	}
	err := e.Prefetch(ctx, NodeRef{RelPath: "a"}, 4096, math.MaxInt64)
	for _, rel := range releases {
		rel()
	}
	if !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("Prefetch(4096, MaxInt64) with a full gate = %v, want EAGAIN (the loop ran)", err)
	}
	if err := e.Prefetch(ctx, NodeRef{RelPath: "a"}, 4096, math.MaxInt64); err != nil {
		t.Fatalf("Prefetch to EOF: %v", err)
	}
	if err := e.Prefetch(ctx, NodeRef{RelPath: "a"}, math.MaxInt64-1<<20, math.MaxInt64); err != nil {
		t.Fatalf("Prefetch at the end of the offset space: %v", err)
	}
	if inUse, _ := fuseDataGateDepth(); inUse != 0 {
		t.Fatalf("prefetch leaked %d data slots", inUse)
	}
}

func TestFUSEEnginePrefetchValidatesPathBeforeLength(t *testing.T) {
	e := NewFUSEEngine(t.TempDir())
	for _, n := range []int64{0, -1} {
		if err := e.Prefetch(context.Background(), NodeRef{RelPath: "../a"}, 0, n); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("length %d: %v, want EINVAL", n, err)
		}
	}
}

// OpenRead, like Prefetch, reports a closed engine before a bad ref.
func TestFUSEEngineOpenReadChecksLivenessFirst(t *testing.T) {
	e := NewFUSEEngine(t.TempDir())
	_ = e.Close()
	if _, _, err := e.OpenRead(context.Background(), NodeRef{Ino: syntheticInodeBit | 1, RelPath: "a"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("err %v, want ErrClosed", err)
	}
}

// Every POSIX type maps to its fs.FileMode bit, never IsRegular.
func TestFUSEFileModeMapsAllTypes(t *testing.T) {
	for _, tc := range []struct {
		m    uint32
		want fs.FileMode
	}{
		{unix.S_IFREG | 0o644, 0o644},
		{unix.S_IFDIR | 0o755, fs.ModeDir | 0o755},
		{unix.S_IFLNK | 0o777, fs.ModeSymlink | 0o777},
		{unix.S_IFIFO | 0o600, fs.ModeNamedPipe | 0o600},
		{unix.S_IFSOCK | 0o600, fs.ModeSocket | 0o600},
		{unix.S_IFCHR | 0o600, fs.ModeDevice | fs.ModeCharDevice | 0o600},
		{unix.S_IFBLK | 0o600, fs.ModeDevice | 0o600},
		{unix.S_IFREG | unix.S_ISUID | unix.S_ISGID | unix.S_ISVTX | 0o755, fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky | 0o755},
	} {
		if got := fuseFileMode(tc.m); got != tc.want {
			t.Errorf("fuseFileMode(%#o) = %v, want %v", tc.m, got, tc.want)
		}
	}
}

func TestFUSEReadHandleStatFIFONotRegular(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	f, err := os.OpenFile(fifo, os.O_RDWR, 0) // RDWR never blocks on a FIFO
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	attr, err := (&fuseReadHandle{f: f}).Stat(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if attr.Mode.IsRegular() || attr.Mode&fs.ModeNamedPipe == 0 {
		t.Fatalf("FIFO mode %v: want ModeNamedPipe and not regular", attr.Mode)
	}
}

// A wedged fstat fails Stat on the context or the stat bound, and the
// descriptor stays usable until the syscall returns.
func TestFUSEReadHandleStatBounded(t *testing.T) {
	f, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	old := fuseFstat
	finished := make(chan struct{}, 3)
	fuseFstat = func(fd int, st *unix.Stat_t) error {
		defer func() { finished <- struct{}{} }()
		<-release
		return old(fd, st)
	}
	defer func() { fuseFstat = old }()
	defer setFUSEStatTimeoutForTest(50 * time.Millisecond)()
	h := &fuseReadHandle{f: f}

	start := time.Now()
	if _, err := h.Stat(context.Background()); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("wedged Stat = %v, want errFUSETimeout", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := h.Stat(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stat with a deadline = %v", err)
	}
	cctx, ccancel := context.WithCancel(context.Background())
	go func() { time.Sleep(10 * time.Millisecond); ccancel() }()
	t0 := time.Now()
	if _, err := h.Stat(cctx); !errors.Is(err, context.Canceled) && !errors.Is(err, errFUSETimeout) {
		t.Fatalf("cancelled Stat = %v", err)
	}
	if time.Since(start) > 2*time.Second || time.Since(t0) > time.Second {
		t.Fatal("Stat did not return promptly")
	}
	_ = f.Close() // closes behind the in-flight fstat without a race
	close(release)
	for range 3 { // no fstat goroutine outlives the test
		<-finished
	}
}

// lateCtx reports a deadline already past while Err is still nil: the
// window between live() and the dispatch.
type lateCtx struct{ context.Context }

func (lateCtx) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }

// An expired deadline never reaches the .control channel.
func TestFUSEEngineControlTimedExpiredDeadline(t *testing.T) {
	root := t.TempDir()
	e := NewFUSEEngine(root)
	dl, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	for _, class := range []ControlClass{ControlMeta, ControlQuick} {
		// ctx.Err() would also catch this; the guard covers a deadline that
		// passes between live() and the dispatch, so test it directly.
		if _, _, _, err := e.controlTimed(dl, class, controlHeader(jfsMsgPinCache, 0), 1, func([]byte) int { return 1 }); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("controlTimed class %v = %v", class, err)
		}
	}
	for _, class := range []ControlClass{ControlMeta, ControlQuick} {
		if _, _, _, err := e.controlTimed(lateCtx{context.Background()}, class, controlHeader(jfsMsgPinCache, 0), 1, func([]byte) int { return 1 }); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("controlTimed with a late deadline, class %v = %v", class, err)
		}
	}
	// exchangeUntilTimed with a spent timeout builds an already-expired ctx.
	ec := engineControl{e, ControlMeta}
	if _, _, _, err := ec.exchangeUntilTimed(controlHeader(jfsMsgPinCache, 0), 1, func([]byte) int { return 1 }, -time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("exchangeUntilTimed with a spent timeout = %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".control")); err == nil {
		t.Fatal("a message was dispatched to .control")
	}
}

// StopHandler closes the engine it made, never a caller's WithEngine.
func TestStopHandlerClosesOnlyOwnedEngine(t *testing.T) {
	h := NewHandler(nil, t.TempDir())
	own := h.Engine().(*FUSEEngine)
	if !h.StopHandler() {
		t.Fatal("StopHandler failed")
	}
	if !own.closed.Load() {
		t.Fatal("the handler-owned engine stayed open")
	}
	m := &mockEngine{}
	h2 := NewHandler(nil, t.TempDir(), WithEngine(m))
	if !h2.StopHandler() {
		t.Fatal("StopHandler failed")
	}
	if m.closed {
		t.Fatal("StopHandler closed the caller's engine")
	}
}

func TestNewJFSBlockPinnerOnNilIsSafe(t *testing.T) {
	var fe *FUSEEngine
	for _, e := range []Engine{nil, fe} {
		b := NewJFSBlockPinnerOn(e)
		if b == nil {
			t.Fatal("nil pinner")
		}
		if err := b.Start(1, 1); !errors.Is(err, pin.ErrBlockPinUnsupported) {
			t.Fatalf("Start on a nil engine = %v, want unsupported", err)
		}
	}
	var nilPinner *JFSBlockPinner
	if _, err := nilPinner.Status(1); !errors.Is(err, pin.ErrBlockPinUnsupported) {
		t.Fatalf("nil pinner Status = %v", err)
	}
}
