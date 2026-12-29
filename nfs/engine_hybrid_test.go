package nfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// ---- fakes -------------------------------------------------------------

type hReadCall struct {
	off uint64
	n   int
}

type hPrefetchCall struct {
	ino, off uint64
	length   uint32
}

type hControlCall struct {
	cmd     uint32
	payload []byte
}

// hClient is a fake door client over one in-memory file.
type hClient struct {
	mu                                                    sync.Mutex
	unsupported, controlUnsupported                       bool
	data                                                  []byte
	attr                                                  wire.Attr
	openErr, readErr, releaseErr, prefetchErr, controlErr error
	attrErr                                               error
	openHook                                              func(ctx context.Context) error
	readHook, prefetchHook                                func(ctx context.Context, call int) error // call: 1-based
	attrHook                                              func(timeout time.Duration) (wire.Attr, error)
	controlHook                                           func(ctx context.Context, cmd uint32, payload []byte) ([]byte, error)
	opens, releases                                       int
	reads                                                 []hReadCall
	prefetches                                            []hPrefetchCall
	controls                                              []hControlCall
	attrTimeouts                                          []time.Duration
}

func (c *hClient) SupportsReads() bool   { return !c.unsupported }
func (c *hClient) SupportsControl() bool { return !c.controlUnsupported }

// The meta ops: this fake speaks none (mClient in engine_meta_test.go does).
func (c *hClient) SupportsMeta() bool { return false }
func (c *hClient) Lookup(context.Context, uint64, string) (wire.Attr, error) {
	return wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) ReadDir(context.Context, uint64, bool, uint64, uint32, uint64, []byte) (wire.ReadDirReply, error) {
	return wire.ReadDirReply{}, syscall.ENOSYS
}
func (c *hClient) Readlink(context.Context, uint64) (string, error) { return "", syscall.ENOSYS }
func (c *hClient) StatFS(context.Context) (wire.StatFSReply, error) {
	return wire.StatFSReply{}, syscall.ENOSYS
}

// Step-5 write ops: this fake has none (engine_write_test.go's wClient has them).
func (c *hClient) SupportsWrites() bool { return false }
func (c *hClient) Mkdir(context.Context, uint64, string, uint16, uint16) (wire.Attr, error) {
	return wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) Unlink(context.Context, uint64, string) error { return syscall.ENOSYS }
func (c *hClient) Rmdir(context.Context, uint64, string) error  { return syscall.ENOSYS }
func (c *hClient) Rename(context.Context, uint64, string, uint64, string, uint32) error {
	return syscall.ENOSYS
}
func (c *hClient) SetAttr(context.Context, wire.SetAttrRequest) (wire.Attr, error) {
	return wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) Symlink(context.Context, uint64, string, string) (wire.Attr, error) {
	return wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) Link(context.Context, uint64, uint64, string) (wire.Attr, error) {
	return wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) Create(context.Context, uint64, string, uint16, uint16, uint32) (uint64, wire.Attr, error) {
	return 0, wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) OpenWrite(context.Context, uint64, uint32) (uint64, wire.Attr, error) {
	return 0, wire.Attr{}, syscall.ENOSYS
}
func (c *hClient) Write(context.Context, uint64, uint64, []byte) (uint32, error) {
	return 0, syscall.ENOSYS
}
func (c *hClient) Fsync(context.Context, uint64, uint64, bool) error { return syscall.ENOSYS }
func (c *hClient) ControlBulk(context.Context, uint32, []byte) ([]byte, error) {
	return nil, syscall.ENOSYS
}

func (c *hClient) Open(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	c.mu.Lock()
	c.opens++
	hook, err, a := c.openHook, c.openErr, c.attr
	c.mu.Unlock()
	if hook != nil {
		if err = hook(ctx); err != nil {
			return 0, wire.Attr{}, err
		}
	}
	if err != nil {
		return 0, wire.Attr{}, err
	}
	return 7, a, nil
}

func (c *hClient) ReadInto(ctx context.Context, ino, fh, off uint64, dst []byte) (int, error) {
	c.mu.Lock()
	c.reads = append(c.reads, hReadCall{off, len(dst)})
	hook, call := c.readHook, len(c.reads)
	c.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, call); err != nil {
			return 0, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readErr != nil {
		return 0, c.readErr
	}
	if off >= uint64(len(c.data)) {
		return 0, nil
	}
	return copy(dst, c.data[off:]), nil
}

func (c *hClient) Release(ctx context.Context, ino, fh uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releases++
	return c.releaseErr
}

func (c *hClient) Prefetch(ctx context.Context, ino, off uint64, length uint32) error {
	c.mu.Lock()
	c.prefetches = append(c.prefetches, hPrefetchCall{ino, off, length})
	hook, call, err := c.prefetchHook, len(c.prefetches), c.prefetchErr
	c.mu.Unlock()
	if hook != nil {
		if herr := hook(ctx, call); herr != nil {
			return herr
		}
	}
	return err
}

func (c *hClient) GetAttr(ino uint64, timeout time.Duration) (wire.Attr, error) {
	c.mu.Lock()
	c.attrTimeouts = append(c.attrTimeouts, timeout)
	hook, a, err := c.attrHook, c.attr, c.attrErr
	c.mu.Unlock()
	if hook != nil {
		return hook(timeout)
	}
	return a, err
}

func (c *hClient) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, error) {
	c.mu.Lock()
	c.controls = append(c.controls, hControlCall{cmd: cmd, payload: append([]byte(nil), payload...)})
	hook, err := c.controlHook, c.controlErr
	c.mu.Unlock()
	if hook != nil {
		return hook(ctx, cmd, payload)
	}
	if err != nil {
		return nil, err
	}
	return []byte{0}, nil
}

func (c *hClient) snapshot() (opens, releases int, reads []hReadCall, pf []hPrefetchCall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens, c.releases, append([]hReadCall(nil), c.reads...), append([]hPrefetchCall(nil), c.prefetches...)
}

func (c *hClient) controlCalls() []hControlCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]hControlCall(nil), c.controls...)
}

// hDoor is a fake door: like the real one it calls its watchers in order.
type hDoor struct {
	mu  sync.Mutex
	cl  hybridClient
	fns []func(uint64)
}

func (d *hDoor) Client() hybridClient {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cl
}

func (d *hDoor) OnEpochChange(fn func(uint64)) {
	d.mu.Lock()
	d.fns = append(d.fns, fn)
	d.mu.Unlock()
}

func (d *hDoor) setClient(cl hybridClient) {
	d.mu.Lock()
	d.cl = cl
	d.mu.Unlock()
}

func (d *hDoor) fire(epoch uint64) {
	d.mu.Lock()
	fns := append([]func(uint64){}, d.fns...)
	d.mu.Unlock()
	for _, fn := range fns {
		fn(epoch)
	}
}

func hPattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i>>12)
	}
	return b
}

var hFuseData = []byte("bytes that only the FUSE file holds")

type hFixture struct {
	e    *HybridEngine
	fuse *FUSEEngine
	door *hDoor
	cl   *hClient
	ref  NodeRef // the FUSE file
}

func newHFixture(t *testing.T) *hFixture {
	t.Helper()
	root := t.TempDir()
	ino := writeEngineFile(t, root, "a.bin", hFuseData)
	f := &hFixture{fuse: NewFUSEEngine(root), door: &hDoor{}, ref: NodeRef{Ino: ino, RelPath: "a.bin"}}
	f.cl = &hClient{data: hPattern(2*wire.MaxReadLength + 100), attr: wire.Attr{Inode: ino, Type: 1, Mode: 0o644, Size: 2*wire.MaxReadLength + 100, Mtime: 1_700_000_000_123456789}}
	f.door.setClient(f.cl)
	f.e = newHybridEngine(f.fuse, f.door)
	t.Cleanup(func() { _ = f.e.Close() })
	return f
}

func readAllFrom(t *testing.T, h ReadHandle) []byte {
	t.Helper()
	b := make([]byte, 4096)
	n, err := h.ReadAt(context.Background(), b, 0)
	if err != nil && err != io.EOF {
		t.Fatalf("ReadAt: %v", err)
	}
	return b[:n]
}

// ---- tests -------------------------------------------------------------

func TestHybridEngineCapsFollowTheDoor(t *testing.T) {
	f := newHFixture(t)
	want := EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
	if got := f.e.Caps(); got != want {
		t.Fatalf("door ready: %+v, want %+v", got, want)
	}
	f.cl.unsupported = true // a peer without protocol 1.1
	if got := f.e.Caps(); got != f.fuse.Caps() || !got.UsesFUSE {
		t.Fatalf("peer without reads: %+v, want FUSE caps", got)
	}
	f.cl.unsupported = false
	f.door.setClient(nil)
	if got := f.e.Caps(); got != f.fuse.Caps() {
		t.Fatalf("door down: %+v, want FUSE caps", got)
	}
	f.door.setClient(f.cl)
	if got := f.e.Caps(); got != want {
		t.Fatalf("door back: %+v, want %+v", got, want)
	}
	if got := newHybridEngine(f.fuse, nil).Caps(); got != f.fuse.Caps() {
		t.Fatalf("no door: %+v", got)
	}
}

func TestHybridEngineNeedsFUSE(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewHybridEngine(nil, nil) did not panic")
		}
	}()
	NewHybridEngine(nil, nil)
}

func TestHybridEngineOpenReadAndZeroCopyReadAt(t *testing.T) {
	f := newHFixture(t)
	ctx := context.Background()
	h, attr, err := f.e.OpenRead(ctx, NodeRef{Ino: f.ref.Ino})
	if err != nil {
		t.Fatalf("OpenRead: %v", err)
	}
	if _, ok := h.(*doorReadHandle); !ok {
		t.Fatalf("handle is %T, want the door handle", h)
	}
	if h.Ino() != f.ref.Ino || h.Epoch() != 1 || attr.Ino != f.ref.Ino || attr.Size != int64(len(f.cl.data)) ||
		attr.Mode != 0o644 || !attr.Mtime.Equal(time.Unix(0, 1_700_000_000_123456789)) {
		t.Fatalf("handle %d epoch %d attr %+v", h.Ino(), h.Epoch(), attr)
	}
	size := len(f.cl.data)

	// A normal read.
	p := make([]byte, 5000)
	if n, err := h.ReadAt(ctx, p, 100); n != 5000 || err != nil || !bytes.Equal(p, f.cl.data[100:5100]) {
		t.Fatalf("read = %d, %v", n, err)
	}
	// Past one wire read: three calls, the last one short, EOF with the count.
	f.cl.mu.Lock()
	f.cl.reads = nil
	f.cl.mu.Unlock()
	big := make([]byte, size+wire.MaxReadLength) // 3 pieces: 4 MiB, 4 MiB, 4 MiB asked
	n, err := h.ReadAt(ctx, big, 0)
	if n != size || err != io.EOF || !bytes.Equal(big[:n], f.cl.data) {
		t.Fatalf("big read = %d, %v; want %d, EOF", n, err, size)
	}
	_, _, reads, _ := f.cl.snapshot()
	if len(reads) != 3 || reads[0] != (hReadCall{0, wire.MaxReadLength}) || reads[1] != (hReadCall{wire.MaxReadLength, wire.MaxReadLength}) ||
		reads[2].off != 2*wire.MaxReadLength {
		t.Fatalf("calls %+v", reads)
	}
	// A read ending exactly at the end of the file is not an error; one at it is EOF.
	tail := make([]byte, 100)
	if n, err := h.ReadAt(ctx, tail, int64(size-100)); n != 100 || err != nil {
		t.Fatalf("tail read = %d, %v", n, err)
	}
	if n, err := h.ReadAt(ctx, tail, int64(size)); n != 0 || err != io.EOF {
		t.Fatalf("read at EOF = %d, %v", n, err)
	}
	if n, err := h.ReadAt(ctx, tail, int64(size-30)); n != 30 || err != io.EOF {
		t.Fatalf("short read = %d, %v", n, err)
	}
	// Edges.
	if n, err := h.ReadAt(ctx, tail, -1); n != 0 || err != syscall.EINVAL {
		t.Fatalf("negative offset = %d, %v", n, err)
	}
	f.cl.mu.Lock()
	f.cl.reads = nil
	f.cl.mu.Unlock()
	if n, err := h.ReadAt(ctx, nil, 5); n != 0 || err != nil {
		t.Fatalf("empty read = %d, %v", n, err)
	}
	if _, _, reads, _ = f.cl.snapshot(); len(reads) != 0 {
		t.Fatalf("empty read made calls: %+v", reads)
	}
	if n, err := h.ReadAt(ctx, tail, math.MaxInt64-10); n != 0 || err != io.EOF {
		t.Fatalf("read at the end of the offset space = %d, %v", n, err)
	}
	if _, _, reads, _ = f.cl.snapshot(); len(reads) != 1 || reads[0] != (hReadCall{math.MaxInt64 - 10, 10}) {
		t.Fatalf("calls near MaxInt64: %+v (the ask must stop at the offset space)", reads)
	}
	if n, err := h.ReadAt(ctx, tail, math.MaxInt64); n != 0 || err != io.EOF {
		t.Fatalf("read at MaxInt64 = %d, %v", n, err)
	}
	// A cancelled ctx wins; an error from the helper is its errno.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := h.ReadAt(cctx, tail, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled read: %v", err)
	}
	f.cl.readErr = syscall.EIO
	if n, err := h.ReadAt(ctx, tail, 0); n != 0 || err != syscall.EIO {
		t.Fatalf("EIO read = %d, %v", n, err)
	}
	f.cl.readErr = &enginehost.StatusError{Op: wire.OpRead, Status: syscall.ESTALE}
	if _, err := h.ReadAt(ctx, tail, 0); err != syscall.ESTALE {
		t.Fatalf("status read: %v, want ESTALE", err)
	}
	f.cl.readErr = nil
}

func TestHybridEngineStatMapsModeAndBoundsTime(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		typ  uint8
		mode uint16
		want fs.FileMode
	}{
		{"file", 1, 0o644, 0o644},
		{"dir", 2, 0o755, fs.ModeDir | 0o755},
		{"symlink", 3, 0o777, fs.ModeSymlink | 0o777},
		{"fifo", 4, 0o600, fs.ModeNamedPipe | 0o600},
		{"blockdev", 5, 0o660, fs.ModeDevice | 0o660},
		{"chardev", 6, 0o660, fs.ModeDevice | fs.ModeCharDevice | 0o660},
		{"socket", 7, 0o600, fs.ModeSocket | 0o600},
		{"setuid", 1, 0o4755, fs.ModeSetuid | 0o755},
		{"setgid", 1, 0o2755, fs.ModeSetgid | 0o755},
		{"sticky dir", 2, 0o1777, fs.ModeDir | fs.ModeSticky | 0o777},
		{"all bits", 1, 0o7777, fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky | 0o777},
	}
	for _, c := range cases {
		f.cl.mu.Lock()
		f.cl.attr = wire.Attr{Inode: f.ref.Ino, Type: c.typ, Mode: c.mode, Size: 12, Mtime: 5_000_000_001}
		f.cl.mu.Unlock()
		a, err := h.Stat(context.Background())
		if err != nil || a.Mode != c.want || a.Size != 12 || a.Ino != f.ref.Ino || !a.Mtime.Equal(time.Unix(5, 1)) {
			t.Fatalf("%s: %+v, %v; want mode %v", c.name, a, err, c.want)
		}
		// The same bits as the FUSE rules give.
		if a.Mode != fuseFileMode(uint32(c.mode)|wireTypes[c.typ]) {
			t.Fatalf("%s: differs from fuseFileMode", c.name)
		}
	}
	if a := wireAttrToEngineAttr(wire.Attr{Size: math.MaxUint64}); a.Size != math.MaxInt64 {
		t.Fatalf("huge size = %d", a.Size)
	}
	// No deadline: 2 s. A deadline: no more than what is left.
	f.cl.mu.Lock()
	f.cl.attrTimeouts = nil
	f.cl.mu.Unlock()
	_, _ = h.Stat(context.Background())
	dctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	_, _ = h.Stat(dctx)
	f.cl.mu.Lock()
	to := append([]time.Duration(nil), f.cl.attrTimeouts...)
	f.cl.mu.Unlock()
	if len(to) != 2 || to[0] != 2*time.Second || to[1] <= 0 || to[1] > 700*time.Millisecond {
		t.Fatalf("stat timeouts %v", to)
	}
	// An expired deadline never reaches the helper.
	if _, err := h.Stat(lateCtx{context.Background()}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired deadline: %v", err)
	}
	f.cl.mu.Lock()
	n := len(f.cl.attrTimeouts)
	f.cl.attrErr = &enginehost.StatusError{Op: wire.OpGetAttr, Status: syscall.ENOENT}
	f.cl.mu.Unlock()
	if n != 2 {
		t.Fatalf("expired deadline made a call (%d)", n)
	}
	if _, err := h.Stat(context.Background()); err != syscall.ENOENT {
		t.Fatalf("status error: %v, want ENOENT", err)
	}
}

func TestHybridEngineHandleCloseIsIdempotent(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	f.cl.releaseErr = enginehost.ErrClosed // the door is gone
	if err := h.Close(); err != nil {
		t.Fatalf("Close with the door closed: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, releases, _, _ := f.cl.snapshot(); releases != 1 {
		t.Fatalf("Release called %d times, want 1", releases)
	}
	if _, err := h.ReadAt(context.Background(), make([]byte, 4), 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ReadAt after Close: %v", err)
	}
	if _, err := h.Stat(context.Background()); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Stat after Close: %v", err)
	}
	// A helper error on release is the caller's to see.
	f.cl.releaseErr = &enginehost.StatusError{Op: wire.OpRelease, Status: syscall.EBADF}
	h2, _, _ := f.e.OpenRead(context.Background(), f.ref)
	if err := h2.Close(); err != syscall.EBADF {
		t.Fatalf("Close = %v, want EBADF", err)
	}
}

func TestHybridEngineHelperAnswersNeverFallBack(t *testing.T) {
	// The FUSE file exists and would open fine: an error here proves no fallback.
	for name, oerr := range map[string]error{
		"ENOENT status": &enginehost.StatusError{Op: wire.OpOpen, Status: syscall.ENOENT},
		"ESTALE status": &enginehost.StatusError{Op: wire.OpOpen, Status: syscall.ESTALE},
		"EACCES bare":   syscall.EACCES,
		"EISDIR bare":   syscall.EISDIR,
		"EINVAL bare":   syscall.EINVAL,
		"EBUSY bare":    syscall.EBUSY,
	} {
		f := newHFixture(t)
		f.cl.openErr = oerr
		_, _, err := f.e.OpenRead(context.Background(), f.ref)
		var want syscall.Errno
		if se, ok := oerr.(*enginehost.StatusError); ok {
			want = se.Status
		} else {
			want = oerr.(syscall.Errno)
		}
		if err != want {
			t.Fatalf("%s: err %v, want %v", name, err, want)
		}
	}
	for name, mk := range map[string]func(*hFixture) (context.Context, context.CancelFunc, error){
		"canceled": func(f *hFixture) (context.Context, context.CancelFunc, error) {
			ctx, cancel := context.WithCancel(context.Background())
			f.cl.openHook = func(context.Context) error { cancel(); return context.Canceled }
			return ctx, cancel, context.Canceled
		},
		"deadline": func(f *hFixture) (context.Context, context.CancelFunc, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			f.cl.openHook = func(ctx context.Context) error {
				<-ctx.Done()
				return &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}
			}
			return ctx, cancel, context.DeadlineExceeded
		},
	} {
		f := newHFixture(t)
		ctx, cancel, want := mk(f)
		_, _, err := f.e.OpenRead(ctx, f.ref)
		cancel()
		if !errors.Is(err, want) {
			t.Fatalf("%s: err %v, want %v", name, err, want)
		}
	}
}

func TestHybridEngineTransportFailureFallsBackToFUSE(t *testing.T) {
	for name, oerr := range map[string]error{
		"ErrClosed":     enginehost.ErrClosed,
		"EOF":           io.EOF,
		"unexpected":    io.ErrUnexpectedEOF,
		"net error":     &net.OpError{Op: "dial", Net: "unix", Err: os.ErrNotExist},
		"wrapped errno": &net.OpError{Op: "write", Err: syscall.EPIPE},
		"ENOSYS":        syscall.ENOSYS,
		"ENOSYS status": &enginehost.StatusError{Op: wire.OpOpen, Status: syscall.ENOSYS},
	} {
		f := newHFixture(t)
		f.door.fire(99) // epoch 2
		f.cl.openErr = oerr
		h, attr, err := f.e.OpenRead(context.Background(), f.ref)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if h.Epoch() != 2 || attr.Ino != f.ref.Ino || !bytes.Equal(readAllFrom(t, h), hFuseData) {
			t.Fatalf("%s: epoch %d attr %+v content %q", name, h.Epoch(), attr, readAllFrom(t, h))
		}
		_ = h.Close()
	}
	// ino 0 and a door that is down go to FUSE without a call.
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), NodeRef{RelPath: "a.bin"})
	if err != nil || !bytes.Equal(readAllFrom(t, h), hFuseData) || h.Epoch() != 1 {
		t.Fatalf("ino 0: %v", err)
	}
	f.door.setClient(nil)
	h2, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil || !bytes.Equal(readAllFrom(t, h2), hFuseData) {
		t.Fatalf("door down: %v", err)
	}
	if opens, _, _, _ := f.cl.snapshot(); opens != 0 {
		t.Fatalf("the helper was called %d times", opens)
	}
	// A path that is not there stays the FUSE answer.
	if _, _, err := f.e.OpenRead(context.Background(), NodeRef{RelPath: "nope"}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	// A synthetic inode is refused before anything else.
	syn := NodeRef{Ino: syntheticInodeBit | 3, RelPath: "a.bin"}
	if _, _, err := f.e.OpenRead(context.Background(), syn); err != syscall.EINVAL {
		t.Fatalf("synthetic OpenRead: %v", err)
	}
	if err := f.e.Prefetch(context.Background(), syn, 0, 10); err != syscall.EINVAL {
		t.Fatalf("synthetic Prefetch: %v", err)
	}
}

func TestHybridEnginePrefetchSendsOverflowSafeChunks(t *testing.T) {
	f := newHFixture(t)
	ctx := context.Background()
	ino := f.ref.Ino
	f.cl.attr.Size = 64 << 20 // the file is longer than the range
	if err := f.e.Prefetch(ctx, f.ref, 1000, 40<<20); err != nil {
		t.Fatal(err)
	}
	_, _, _, pf := f.cl.snapshot()
	if len(pf) != 3 || pf[0] != (hPrefetchCall{ino, 1000, 16 << 20}) || pf[1] != (hPrefetchCall{ino, 1000 + 16<<20, 16 << 20}) ||
		pf[2] != (hPrefetchCall{ino, 1000 + 32<<20, 8 << 20}) {
		t.Fatalf("chunks %+v", pf)
	}
	// off+length overflows int64: the last chunk stops at the offset space.
	f.cl.mu.Lock()
	f.cl.prefetches = nil
	f.cl.attr.Size = math.MaxInt64
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, f.ref, math.MaxInt64-5, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if _, _, _, pf = f.cl.snapshot(); len(pf) != 1 || pf[0] != (hPrefetchCall{ino, math.MaxInt64 - 5, 5}) {
		t.Fatalf("overflow chunks %+v", pf)
	}
	f.cl.mu.Lock()
	f.cl.prefetches = nil
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, f.ref, math.MaxInt64-5, 1000); err != nil { // no size query needed
		t.Fatal(err)
	}
	if _, _, _, pf = f.cl.snapshot(); len(pf) != 1 || pf[0] != (hPrefetchCall{ino, math.MaxInt64 - 5, 5}) {
		t.Fatalf("overflow chunks (short length) %+v", pf)
	}
	// No bytes cross: zero length, negative values.
	f.cl.mu.Lock()
	f.cl.prefetches = nil
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, f.ref, 5, 0); err != nil {
		t.Fatalf("zero length: %v", err)
	}
	for _, c := range [][2]int64{{-1, 10}, {0, -1}} {
		if err := f.e.Prefetch(ctx, f.ref, c[0], c[1]); err != syscall.EINVAL {
			t.Fatalf("Prefetch(%d,%d) = %v", c[0], c[1], err)
		}
	}
	if _, _, _, pf = f.cl.snapshot(); len(pf) != 0 {
		t.Fatalf("calls for refused input: %+v", pf)
	}
}

func TestHybridEnginePrefetchErrorPolicy(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		err  error
		want error
	}{
		"ENOENT status": {&enginehost.StatusError{Op: wire.OpPrefetch, Status: syscall.ENOENT}, syscall.ENOENT},
		"EACCES bare":   {syscall.EACCES, syscall.EACCES},
		"full lane":     {syscall.EBUSY, syscall.EAGAIN},
	} {
		f := newHFixture(t) // the FUSE file exists: a fallback would answer nil
		f.cl.prefetchErr = c.err
		if err := f.e.Prefetch(ctx, f.ref, 0, 100); err != c.want {
			t.Fatalf("%s: %v, want %v", name, err, c.want)
		}
	}
	f := newHFixture(t)
	f.cl.prefetchErr = context.Canceled
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := f.e.Prefetch(cctx, f.ref, 0, 100); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 0 {
		t.Fatalf("a cancelled ctx reached the helper")
	}
	// Transport failure: FUSE answers. A missing path proves it was asked.
	f = newHFixture(t)
	f.cl.prefetchErr = enginehost.ErrClosed
	if err := f.e.Prefetch(ctx, f.ref, 0, 100); err != nil {
		t.Fatalf("fallback to a real file: %v", err)
	}
	if err := f.e.Prefetch(ctx, NodeRef{Ino: 5, RelPath: "missing"}, 0, 100); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("fallback must reach FUSE, got %v", err)
	}
	// ino 0 and a down door: FUSE, no helper call.
	f.cl.mu.Lock()
	f.cl.prefetches = nil
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, NodeRef{RelPath: "missing"}, 0, 100); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ino 0: %v", err)
	}
	f.door.setClient(nil)
	if err := f.e.Prefetch(ctx, f.ref, 0, 100); err != nil {
		t.Fatalf("door down: %v", err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 0 {
		t.Fatalf("helper called: %+v", pf)
	}
}

func TestHybridEngineEpochsOnlyGrow(t *testing.T) {
	f := newHFixture(t)
	var mu sync.Mutex
	var seen []uint64
	f.e.OnEpochChange(func(n uint64) { mu.Lock(); seen = append(seen, n); mu.Unlock() })
	f.e.OnEpochChange(nil) // ignored

	open := func() (ReadHandle, ReadHandle) {
		h1, _, err := f.e.OpenRead(context.Background(), f.ref)
		if err != nil {
			t.Fatal(err)
		}
		f.door.setClient(nil)
		h2, _, err := f.e.OpenRead(context.Background(), f.ref)
		f.door.setClient(f.cl)
		if err != nil {
			t.Fatal(err)
		}
		return h1, h2
	}
	var hs []ReadHandle
	step := func(fn func()) {
		fn()
		a, b := open()
		hs = append(hs, a, b)
	}
	step(func() {})
	var rb [8]byte
	_, _ = rand.Read(rb[:])
	step(func() { f.door.fire(binary.BigEndian.Uint64(rb[:]) | 1<<63) }) // ready: a random high epoch
	step(func() { f.door.fire(0) })                                      // the mount exited
	step(func() { f.door.fire(3) })                                      // remount: a lower random epoch
	step(func() { f.fuse.advanceEpoch() })                               // FUSE remount
	step(func() { f.door.fire(0) })

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 5 {
		t.Fatalf("listener saw %v", seen)
	}
	for i, n := range seen {
		if n != uint64(i+2) {
			t.Fatalf("listener saw %v, want 2..6", seen)
		}
	}
	// Every handle, door or FUSE, carries the epoch current when it opened.
	for i, h := range hs {
		if want := uint64(i/2 + 1); h.Epoch() != want {
			t.Fatalf("handle %d: epoch %d, want %d", i, h.Epoch(), want)
		}
	}
	id, err := f.e.Identity(context.Background())
	if err != nil || id.MountGen != 6 {
		t.Fatalf("Identity = %+v, %v; want MountGen 6", id, err)
	}
}

func TestHybridEngineEpochCallbacksAreOrderedUnderRaces(t *testing.T) {
	f := newHFixture(t)
	var prev uint64 = 1
	var bad error
	count := 0
	f.e.OnEpochChange(func(n uint64) { // serialized: no lock here on purpose
		if n != prev+1 {
			bad = errors.New("epoch out of order")
		}
		prev = n
		count++
	})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if (g+i)%2 == 0 {
					f.door.fire(uint64(i))
				} else {
					f.fuse.advanceEpoch()
				}
			}
		}(g)
	}
	wg.Wait()
	if bad != nil || count != 400 || prev != 401 {
		t.Fatalf("%v: %d callbacks, last epoch %d", bad, count, prev)
	}
}

func TestHybridEngineOpenReadKeepsTheEpochOfBeforeTheOpen(t *testing.T) {
	f := newHFixture(t)
	f.cl.openHook = func(context.Context) error { f.door.fire(1 << 60); return nil } // a remount mid-open
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil || h.Epoch() != 1 {
		t.Fatalf("epoch %d, %v; want 1", h.Epoch(), err)
	}
	if id, _ := f.e.Identity(context.Background()); id.MountGen != 2 {
		t.Fatalf("MountGen %d, want 2", id.MountGen)
	}
}

func TestHybridEngineIdentityAndControlUseFUSE(t *testing.T) {
	f := newHFixture(t)
	if _, err := f.e.Identity(context.Background()); err != nil {
		t.Fatalf("Identity: %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.e.Identity(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Identity cancelled: %v", err)
	}
	if _, err := f.e.Control(cctx, ControlMeta, []byte("x"), 8, func(b []byte) int { return len(b) }); !errors.Is(err, context.Canceled) {
		t.Fatalf("Control cancelled: %v", err)
	}
	// Control with an expired deadline is the FUSE engine's answer.
	if _, err := f.e.Control(lateCtx{context.Background()}, ControlMeta, []byte("x"), 8, func(b []byte) int { return len(b) }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Control expired: %v", err)
	}
}

func TestHybridEngineCloseIsIdempotentAndRefusesEverything(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.e.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	ctx := context.Background()
	if _, _, err := f.e.OpenRead(ctx, f.ref); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("OpenRead: %v", err)
	}
	if err := f.e.Prefetch(ctx, f.ref, 0, 10); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Prefetch: %v", err)
	}
	if _, err := f.e.Identity(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Identity: %v", err)
	}
	if _, err := f.e.Control(ctx, ControlMeta, nil, 0, nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Control: %v", err)
	}
	if opens, _, _, pf := f.cl.snapshot(); opens != 1 || len(pf) != 0 {
		t.Fatalf("the helper was used after Close")
	}
	// A handle opened before Close stays usable until it is closed.
	if n, err := h.ReadAt(ctx, make([]byte, 8), 0); n != 8 || err != nil {
		t.Fatalf("handle after engine Close: %d, %v", n, err)
	}
	_ = h.Close()
}

// ---- live: a real enginehost.Door over a real jmengine.Server -------------

const hLiveSize = 2<<20 + 77

func hLiveByte(ino, off uint64) byte { return byte(ino*13 + off*5 + off>>11) }

// hLiveEngine plays the engine of the mount child: any inode is a file of
// hLiveSize bytes, except 403 (EACCES) and 404 (ENOENT).
type hLiveEngine struct{}

const hLiveBigIno = 500 // a file of 9 MiB: three wire reads

var hLiveReads atomic.Int64 // reads served; the child exits on read hLiveCut
var hLiveCut int64

func hLiveSizeOf(ino uint64) uint64 {
	if ino == hLiveBigIno {
		return 9 << 20
	}
	return hLiveSize
}

func (hLiveEngine) VolumeID() string   { return "vol-uuid" }
func (hLiveEngine) VolumeName() string { return "vol" }
func (hLiveEngine) SessionID() uint64  { return 0 }
func (hLiveEngine) ReadOnly() bool     { return true }
func (hLiveEngine) Metrics() string    { return "" }
func (hLiveEngine) GetAttr(_ context.Context, ino uint64) (wire.Attr, syscall.Errno) {
	if ino == 404 {
		return wire.Attr{}, syscall.ENOENT
	}
	return wire.Attr{Inode: ino, Type: 1, Mode: 0o4640, Size: hLiveSizeOf(ino), Mtime: 9_000_000_042}, 0
}
func (e hLiveEngine) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	switch ino {
	case 403:
		return 0, wire.Attr{}, syscall.EACCES
	case 404:
		return 0, wire.Attr{}, syscall.ENOENT
	}
	a, _ := e.GetAttr(ctx, ino)
	return 1, a, 0
}
func (hLiveEngine) Read(_ context.Context, ino, _ uint64, buf []byte, off uint64) (int, syscall.Errno) {
	if hLiveCut > 0 && hLiveReads.Add(1) == hLiveCut {
		os.Exit(9) // the helper dies before it answers
	}
	if off >= hLiveSizeOf(ino) {
		return 0, 0
	}
	n := int(min(uint64(len(buf)), hLiveSizeOf(ino)-off))
	for i := 0; i < n; i++ {
		buf[i] = hLiveByte(ino, off+uint64(i))
	}
	return n, 0
}
func (hLiveEngine) Release(_, _ uint64) {}
func (hLiveEngine) Prefetch(_ context.Context, ino, _ uint64, _ uint32) syscall.Errno {
	if ino == 403 {
		return syscall.EACCES
	}
	return 0
}

// A test binary run with JM_NFS_HYBRID_MOUNT=1 is the `juicefs mount` child
// of TestHybridEngineLiveDoor: it serves hLiveEngine on the door descriptors.
func init() {
	if os.Getenv("JM_NFS_HYBRID_MOUNT") == "1" {
		os.Exit(hLiveMount())
	}
}

type hLiveControlEngine struct {
	hLiveEngine
	ctlBlock chan struct{}
}

// hSlowControlEnv names the two files of the slow 1105: the mount process
// creates the first when it holds the call, the test creates the second to
// end it.
const hSlowControlEnv = "JM_TEST_SLOW_CONTROL"

func (e *hLiveControlEngine) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	if cmd == jfsMsgPinCache && len(payload) > 0 && payload[0] == 0xff {
		dir := os.Getenv(hSlowControlEnv)
		if err := os.WriteFile(filepath.Join(dir, "held"), nil, 0o600); err != nil {
			return nil, syscall.EIO
		}
		for {
			if _, err := os.Stat(filepath.Join(dir, "release")); err == nil {
				return []byte{0}, 0
			}
			select {
			case <-time.After(time.Millisecond):
			case <-ctx.Done():
				return nil, syscall.ETIMEDOUT
			}
		}
	}
	switch cmd {
	case jfsMsgPinCache:
		return []byte{0}, 0
	case jfsMsgLinkPolicy:
		return append([]byte{0}, encodeLinkPolicy(jfsLinkUpstream)...), 0
	case jfsMsgRefreshInode:
		r := make([]byte, jfsRefreshReplyLen)
		r[1] = jfsRefreshKernelNone
		binary.BigEndian.PutUint64(r[2:10], 4096)
		binary.BigEndian.PutUint64(r[10:18], 9_000_000_042)
		return r, 0
	}
	return nil, syscall.EPERM
}

func hLiveMount() int {
	_, _ = fmt.Sscan(os.Getenv("JM_NFS_HYBRID_CUT"), &hLiveCut)
	var sfd, lfd int
	for _, a := range os.Args[1:] {
		_, _ = fmt.Sscanf(a, "--jm-door-start-fd=%d", &sfd)
		_, _ = fmt.Sscanf(a, "--jm-door-listen-fd=%d", &lfd)
	}
	if sfd < 3 || lfd < 3 {
		return 3
	}
	start := os.NewFile(uintptr(sfd), "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(uintptr(lfd), "listen"))
	if err != nil {
		return 6
	}
	ul := ln.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	var eb [8]byte
	_, _ = rand.Read(eb[:])
	var eng jmengine.Engine = hLiveEngine{}
	if os.Getenv("JM_NFS_HYBRID_CONTROL") == "1" {
		eng = &hLiveControlEngine{}
	}
	if os.Getenv("JM_NFS_HYBRID_META") == "1" {
		eng = hLiveMetaEngine{}
	}
	srv := jmengine.New(jmengine.Config{Listener: ul, Token: token, Engine: eng, Version: "test-door",
		Epoch: binary.BigEndian.Uint64(eb[:]) | 1})
	go func() { _ = srv.Serve() }()
	appGone := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
	select {
	case <-appGone:
	case <-srv.ShutdownRequested():
	}
	srv.Close(time.Second)
	return 0
}

// hSocketBase is a folder whose socket paths stay under 103 bytes: the test
// temp folder, or a short one under /tmp when TMPDIR is long (macOS).
func hSocketBase(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	if len(base)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
		return base
	}
	d, err := os.MkdirTemp("/tmp", "jmh-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	if len(d)+enginehost.SocketLeafMaxLen > enginehost.MaxSocketPath {
		t.Fatalf("socket folder %q is too long", d)
	}
	return d
}

// hStartLiveMount starts the mount child (this binary) on door and waits
// until the door is ready. env adds to the child's environment.
func hStartLiveMount(t *testing.T, door *enginehost.Door, env ...string) (*exec.Cmd, chan struct{}) {
	t.Helper()
	l, err := door.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "mount")
	cmd.Env = append([]string{"JM_NFS_HYBRID_MOUNT=1", "PATH=" + os.Getenv("PATH")}, env...)
	if err := l.Start(cmd); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); l.MountExited(); close(exited) }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-exited })
	wctx, wcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer wcancel()
	if err := door.WaitReady(wctx); err != nil {
		t.Fatalf("door not ready: %v", err)
	}
	return cmd, exited
}

func TestHybridEngineLiveDoor(t *testing.T) {
	// A socket path must stay under 103 bytes.
	base := hSocketBase(t)
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: base, ExpectVersion: "test-door", ConnectTimeout: 20 * time.Second,
		OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)

	root := t.TempDir()
	realIno := writeEngineFile(t, root, "a.bin", hFuseData)
	fuse := NewFUSEEngine(root)
	e := NewHybridEngine(fuse, door)
	var mu sync.Mutex
	var epochs []uint64
	e.OnEpochChange(func(n uint64) { mu.Lock(); epochs = append(epochs, n); mu.Unlock() })
	if got := e.Caps(); !got.UsesFUSE {
		t.Fatalf("before the mount: %+v", got)
	}

	cmd, exited := hStartLiveMount(t, door)
	if got := e.Caps(); got.UsesFUSE || !got.SupportsDirectPrefetch || got.ReadLaneWidth != 32 {
		t.Fatalf("door ready: %+v", got)
	}

	ctx := context.Background()
	ref := NodeRef{Ino: realIno, RelPath: "a.bin"}
	h, attr, err := e.OpenRead(ctx, ref)
	if err != nil {
		t.Fatalf("OpenRead: %v", err)
	}
	if _, ok := h.(*doorReadHandle); !ok || attr.Size != hLiveSize || attr.Ino != realIno || attr.Mode != 0o640|fs.ModeSetuid {
		t.Fatalf("handle %T attr %+v", h, attr)
	}
	p := make([]byte, 100<<10)
	if n, err := h.ReadAt(ctx, p, 1<<20); n != len(p) || err != nil || p[0] != hLiveByte(realIno, 1<<20) || p[len(p)-1] != hLiveByte(realIno, 1<<20+uint64(len(p))-1) {
		t.Fatalf("read = %d, %v", n, err)
	}
	if n, err := h.ReadAt(ctx, p, hLiveSize-10); n != 10 || err != io.EOF {
		t.Fatalf("read at the end = %d, %v", n, err)
	}
	if a, err := h.Stat(ctx); err != nil || a.Size != hLiveSize || !a.Mtime.Equal(time.Unix(9, 42)) {
		t.Fatalf("Stat = %+v, %v", a, err)
	}
	if err := e.Prefetch(ctx, ref, 0, 40<<20); err != nil {
		t.Fatalf("Prefetch: %v", err)
	}
	if err := e.Prefetch(ctx, NodeRef{Ino: 403, RelPath: "a.bin"}, 0, 100); err != syscall.EACCES {
		t.Fatalf("Prefetch EACCES = %v", err)
	}
	if _, _, err := e.OpenRead(ctx, NodeRef{Ino: 404, RelPath: "a.bin"}); err != syscall.ENOENT {
		t.Fatalf("OpenRead of a missing inode = %v, want ENOENT with no fallback", err)
	}
	if _, _, err := e.OpenRead(ctx, NodeRef{Ino: 403, RelPath: "a.bin"}); err != syscall.EACCES {
		t.Fatalf("OpenRead EACCES = %v", err)
	}
	if id, err := e.Identity(ctx); err != nil || id.Dev == 0 {
		t.Fatalf("Identity = %+v, %v", id, err)
	}
	// Closing another engine over the same door leaves the door up: the
	// caller owns it.
	other := NewHybridEngine(NewFUSEEngine(root), door)
	_ = other.Close()
	if !door.Ready() || !e.Caps().SupportsDirectPrefetch {
		t.Fatal("closing an engine closed the door")
	}

	// The mount dies: the door's epoch change reaches the listener, reads go
	// to FUSE, and the old handle closes without an error.
	_ = cmd.Process.Kill()
	<-exited
	deadline := time.Now().Add(10 * time.Second)
	for door.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := e.Caps(); !got.UsesFUSE {
		t.Fatalf("after the exit: %+v", got)
	}
	var last uint64
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) { // the door tells its watchers after it changes state
		mu.Lock()
		n := len(epochs)
		if n >= 2 {
			last = epochs[n-1]
		}
		ok := n >= 2 && epochs[0] == 2 && last == uint64(n+1)
		got := append([]uint64(nil), epochs...)
		mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("epochs %v, want 2, 3, ...", got)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close after the exit: %v", err)
	}
	h2, _, err := e.OpenRead(ctx, ref)
	if err != nil || h2.Epoch() != last || !bytes.Equal(readAllFrom(t, h2), hFuseData) {
		t.Fatalf("fallback after the exit: epoch %d (want %d), %v", h2.Epoch(), last, err)
	}
	_ = h2.Close()

	// Closing the engine leaves the door to its owner.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.OpenRead(ctx, ref); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("OpenRead after Close: %v", err)
	}
}

// A helper that dies before it answers cuts the connection: ReadInto gets a
// bare io.EOF, which is never the end of the file.
func TestHybridEngineLiveCutConnectionIsNeverFileEOF(t *testing.T) {
	for _, cut := range []int{1, 2} {
		door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: hSocketBase(t), ExpectVersion: "test-door",
			ConnectTimeout: 20 * time.Second, OnEvent: func(enginehost.Event) {}})
		t.Cleanup(door.Close)
		root := t.TempDir()
		e := NewHybridEngine(NewFUSEEngine(root), door)
		hStartLiveMount(t, door, "JM_NFS_HYBRID_CUT="+string(rune('0'+cut)))
		ref := NodeRef{Ino: hLiveBigIno, RelPath: "x"}
		h, _, err := e.OpenRead(context.Background(), ref)
		if err != nil {
			t.Fatalf("cut %d: OpenRead: %v", cut, err)
		}
		n, err := h.ReadAt(context.Background(), make([]byte, 9<<20), 0)
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("cut %d: ReadAt = %d, %v; a cut connection must not look like the end of the file", cut, n, err)
		}
		if want := (cut - 1) * wire.MaxReadLength; n != want {
			t.Fatalf("cut %d: n = %d, want %d", cut, n, want)
		}
		if cut == 1 && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("cut %d: err = %v, want ErrUnexpectedEOF", cut, err)
		}
		_ = h.Close()
		_ = e.Close()
	}
}

func TestHybridEngineCutConnectionIsNeverFileEOF(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	for name, cut := range map[string]error{"bare": io.EOF, "wrapped": fmt.Errorf("read reply: %w", io.EOF), "unexpected": io.ErrUnexpectedEOF} {
		f.cl.readErr, f.cl.attrErr = cut, cut
		if n, err := h.ReadAt(context.Background(), make([]byte, 100), 0); n != 0 || err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("%s: ReadAt = %d, %v", name, n, err)
		}
		if _, err := h.Stat(context.Background()); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("%s: Stat = %v", name, err)
		}
	}
	// A real end of file is still io.EOF.
	f.cl.readErr, f.cl.attrErr = nil, nil
	if n, err := h.ReadAt(context.Background(), make([]byte, 100), int64(len(f.cl.data))-5); n != 5 || err != io.EOF {
		t.Fatalf("real EOF = %d, %v", n, err)
	}
}

func TestHybridEnginePrefetchToTheEndAsksTheSize(t *testing.T) {
	ctx := context.Background()
	f := newHFixture(t)
	size := uint64(len(f.cl.data)) // 8 MiB + 100
	if err := f.e.Prefetch(ctx, f.ref, 4096, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 1 || pf[0] != (hPrefetchCall{f.ref.Ino, 4096, uint32(size - 4096)}) {
		t.Fatalf("calls %+v, want one chunk to the end of the file", pf)
	}
	f.cl.mu.Lock()
	f.cl.prefetches = nil
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, f.ref, int64(size), math.MaxInt64); err != nil { // at or past the end: nothing
		t.Fatal(err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 0 {
		t.Fatalf("past the end: %+v", pf)
	}
	// A file longer than a step is cut into steps.
	f.cl.mu.Lock()
	f.cl.attr.Size = 40 << 20
	f.cl.mu.Unlock()
	if err := f.e.Prefetch(ctx, f.ref, 0, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 3 || pf[2].length != 8<<20 {
		t.Fatalf("40 MiB: %+v", pf)
	}
	// The size call's errors: an answer is returned, a broken transport is FUSE's.
	for name, c := range map[string]struct{ err, want error }{
		"ENOENT": {&enginehost.StatusError{Op: wire.OpGetAttr, Status: syscall.ENOENT}, syscall.ENOENT},
		"EBUSY":  {syscall.EBUSY, syscall.EAGAIN},
	} {
		f := newHFixture(t)
		f.cl.attrErr = c.err
		if err := f.e.Prefetch(ctx, f.ref, 0, math.MaxInt64); err != c.want {
			t.Fatalf("%s: %v, want %v", name, err, c.want)
		}
	}
	f = newHFixture(t)
	f.cl.attrErr = enginehost.ErrClosed
	if err := f.e.Prefetch(ctx, NodeRef{Ino: 5, RelPath: "missing"}, 0, math.MaxInt64); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("transport failure must reach FUSE: %v", err)
	}
	if err := f.e.Prefetch(ctx, f.ref, 0, math.MaxInt64); err != nil {
		t.Fatalf("FUSE prefetch of the real file: %v", err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 0 {
		t.Fatalf("helper prefetch calls: %+v", pf)
	}
}

func TestHybridEnginePrefetchStopsWhenTheEngineCloses(t *testing.T) {
	f := newHFixture(t)
	f.cl.attr.Size = 64 << 20
	f.cl.prefetchHook = func(_ context.Context, call int) error {
		if call == 1 {
			_ = f.e.Close()
		}
		return nil
	}
	if err := f.e.Prefetch(context.Background(), f.ref, 0, 48<<20); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("err %v, want ErrClosed", err)
	}
	if _, _, _, pf := f.cl.snapshot(); len(pf) != 1 {
		t.Fatalf("%d prefetch calls after Close, want 1", len(pf))
	}
}

func TestHybridEngineStatHonoursCtx(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	setHook := func(fn func(time.Duration) (wire.Attr, error)) {
		f.cl.mu.Lock()
		f.cl.attrHook = fn
		f.cl.mu.Unlock()
	}
	setHook(func(time.Duration) (wire.Attr, error) { <-release; return wire.Attr{}, syscall.ETIMEDOUT })

	// Cancel in the middle of the call.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	start := time.Now()
	if _, err := h.Stat(ctx); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("mid-call cancel: %v after %v", err, time.Since(start))
	}
	// A short deadline: context.DeadlineExceeded, not the helper's ETIMEDOUT.
	dctx, dcancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer dcancel()
	if _, err := h.Stat(dctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("short deadline: %v", err)
	}
	// The helper's timeout reply at the deadline is the ctx's error too.
	setHook(func(time.Duration) (wire.Attr, error) {
		time.Sleep(60 * time.Millisecond)
		return wire.Attr{}, &enginehost.StatusError{Op: wire.OpGetAttr, Status: syscall.ETIMEDOUT}
	})
	dctx2, dcancel2 := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer dcancel2()
	if _, err := h.Stat(dctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ETIMEDOUT at the deadline: %v", err)
	}
	// The call's own limit, a deadline on the socket, can end a moment before
	// ctx. It is a deadline too ("come again"), not an input/output error.
	setHook(func(time.Duration) (wire.Attr, error) {
		return wire.Attr{}, &net.OpError{Op: "read", Net: "unix", Err: os.ErrDeadlineExceeded}
	})
	if _, err := h.Stat(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a deadline on the socket: %v", err)
	}
	// A long deadline is capped at the 2 s bound.
	f.cl.mu.Lock()
	f.cl.attrTimeouts = nil
	f.cl.mu.Unlock()
	time.Sleep(100 * time.Millisecond) // the sleeping call of the last case ends
	setHook(nil)
	f.cl.mu.Lock()
	f.cl.attrTimeouts = nil
	f.cl.mu.Unlock()
	lctx, lcancel := context.WithTimeout(context.Background(), time.Minute)
	defer lcancel()
	if _, err := h.Stat(lctx); err != nil {
		t.Fatal(err)
	}
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	if len(f.cl.attrTimeouts) != 1 || f.cl.attrTimeouts[0] != doorStatTimeout {
		t.Fatalf("timeouts %v, want [%v]", f.cl.attrTimeouts, doorStatTimeout)
	}
}

func TestHybridEngineHelloRefusalIsTransport(t *testing.T) {
	f := newHFixture(t)
	f.cl.openErr = &enginehost.StatusError{Op: wire.OpHello, Status: syscall.EACCES}
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil || !bytes.Equal(readAllFrom(t, h), hFuseData) {
		t.Fatalf("a refused dial must fall back to FUSE: %v", err)
	}
	if out, posix := hybridErr(f.cl.openErr); posix || out == nil {
		t.Fatalf("hybridErr = %v, %v", out, posix)
	}
	// The same status on a real op is the file's.
	if out, posix := hybridErr(&enginehost.StatusError{Op: wire.OpOpen, Status: syscall.EACCES}); !posix || out != syscall.EACCES {
		t.Fatalf("hybridErr(open) = %v, %v", out, posix)
	}
}

func TestHybridEngineIdentityErrorIsZero(t *testing.T) {
	f := newHFixture(t)
	f.door.fire(5)
	if id, err := f.e.Identity(context.Background()); err != nil || id.MountGen != 2 {
		t.Fatalf("Identity = %+v, %v", id, err)
	}
	bad := newHybridEngine(NewFUSEEngine(filepath.Join(t.TempDir(), "missing")), nil)
	bad.epoch.Store(9)
	if id, err := bad.Identity(context.Background()); err == nil || id != (EngineIdentity{}) {
		t.Fatalf("Identity of a missing mount = %+v, %v; want the zero value and an error", id, err)
	}
}

func TestHybridEngineCloseStopsEpochNotifications(t *testing.T) {
	f := newHFixture(t)
	calls := 0
	f.e.OnEpochChange(func(uint64) { calls++ })
	f.door.fire(5)
	if calls != 1 {
		t.Fatalf("calls %d before Close", calls)
	}
	_ = f.e.Close()
	f.e.mu.Lock()
	held := len(f.e.fns)
	f.e.mu.Unlock()
	if held != 0 {
		t.Fatalf("%d listeners held after Close", held)
	}
	f.e.OnEpochChange(func(uint64) { calls++ }) // ignored
	f.door.fire(6)
	f.fuse.advanceEpoch()
	if calls != 1 || f.e.epoch.Load() != 2 {
		t.Fatalf("after Close: %d calls, epoch %d", calls, f.e.epoch.Load())
	}
}

func TestHybridEngineCtxEndBeatsHelperTimeout(t *testing.T) {
	f := newHFixture(t)
	waitThenETIMEDOUT := func(ctx context.Context, _ int) error {
		<-ctx.Done()
		return syscall.ETIMEDOUT
	}
	timeout := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 30*time.Millisecond)
	}
	f.cl.openHook = func(ctx context.Context) error { return waitThenETIMEDOUT(ctx, 0) }
	ctx, cancel := timeout()
	if _, _, err := f.e.OpenRead(ctx, f.ref); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("OpenRead: %v", err)
	}
	cancel()
	f.cl.openHook = nil
	h, _, _ := f.e.OpenRead(context.Background(), f.ref)
	f.cl.readHook, f.cl.prefetchHook = waitThenETIMEDOUT, waitThenETIMEDOUT
	ctx, cancel = timeout()
	if _, err := h.ReadAt(ctx, make([]byte, 10), 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReadAt: %v", err)
	}
	cancel()
	ctx, cancel = timeout()
	if err := f.e.Prefetch(ctx, f.ref, 0, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Prefetch: %v", err)
	}
	cancel()
}

func TestHybridEngineReadAtStopsWhenTheHandleCloses(t *testing.T) {
	f := newHFixture(t)
	h, _, err := f.e.OpenRead(context.Background(), f.ref)
	if err != nil {
		t.Fatal(err)
	}
	f.cl.readHook = func(_ context.Context, call int) error {
		if call == 1 {
			_ = h.Close() // between the first and the second chunk
		}
		return nil
	}
	n, err := h.ReadAt(context.Background(), make([]byte, 2*wire.MaxReadLength), 0)
	if n != wire.MaxReadLength || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ReadAt = %d, %v; want one chunk and ErrClosed", n, err)
	}
	if _, _, reads, _ := f.cl.snapshot(); len(reads) != 1 {
		t.Fatalf("%d wire reads", len(reads))
	}
}

func TestHybridEngineUnknownTypeIsNeverRegular(t *testing.T) {
	for _, typ := range []uint8{0, 8, 200} {
		a := wireAttrToEngineAttr(wire.Attr{Type: typ, Mode: 0o644})
		if a.Mode.IsRegular() || a.Mode&fs.ModeIrregular == 0 || a.Mode.Perm() != 0o644 {
			t.Fatalf("type %d: mode %v", typ, a.Mode)
		}
	}
	if a := wireAttrToEngineAttr(wire.Attr{Type: 1, Mode: 0o644}); !a.Mode.IsRegular() {
		t.Fatalf("a file is regular: %v", a.Mode)
	}
}

func TestHybridEngineCloseSuppressesGoneSocket(t *testing.T) {
	for name, rerr := range map[string]error{
		"EOF": io.EOF, "unexpected EOF": io.ErrUnexpectedEOF, "EPIPE": syscall.EPIPE, "ECONNRESET": syscall.ECONNRESET,
		"net closed": net.ErrClosed, "wrapped": &net.OpError{Op: "write", Err: syscall.EPIPE}, "client closed": enginehost.ErrClosed,
	} {
		f := newHFixture(t)
		h, _, _ := f.e.OpenRead(context.Background(), f.ref)
		f.cl.releaseErr = rerr
		if err := h.Close(); err != nil {
			t.Fatalf("%s: Close = %v", name, err)
		}
		if _, releases, _, _ := f.cl.snapshot(); releases != 1 {
			t.Fatalf("%s: %d releases", name, releases)
		}
	}
	// Anything else is still the caller's to see.
	f := newHFixture(t)
	h, _, _ := f.e.OpenRead(context.Background(), f.ref)
	f.cl.releaseErr = syscall.EIO
	if err := h.Close(); err != syscall.EIO {
		t.Fatalf("Close = %v, want EIO", err)
	}
}

func TestHybridEngineControlRoutingAndFallback(t *testing.T) {
	ctx := context.Background()
	setupFUSEControls := func(t *testing.T, root string) (*atomic.Int32, *atomic.Int32) {
		t.Helper()
		var sharedCalls, quickCalls atomic.Int32
		t.Cleanup(func() {
			jfsControlsMu.Lock()
			delete(jfsControls, root)
			delete(jfsLanes, root)
			jfsControlsMu.Unlock()
		})
		sharedJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
			sharedCalls.Add(1)
			return []byte{0, 0xaa}, nil
		}
		refreshJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
			quickCalls.Add(1)
			return []byte{0, 0xbb}, nil
		}
		return &sharedCalls, &quickCalls
	}
	mkMsg := func(cmd uint32, payload []byte) []byte {
		return append(controlHeader(cmd, len(payload)), payload...)
	}
	one := func(b []byte) int { return len(b) }

	// When WithControlOverDoor is false, 1105/1106/1107 go to FUSE, not door.
	fOff := newHFixture(t)
	sharedOff, quickOff := setupFUSEControls(t, fOff.fuse.root)
	if fOff.e.Caps().SupportsControlRPC {
		t.Fatal("SupportsControlRPC true when controlOverDoor is false")
	}
	for _, tc := range []struct {
		cmd   uint32
		class ControlClass
	}{{jfsMsgPinCache, ControlMeta}, {jfsMsgLinkPolicy, ControlMeta}, {jfsMsgRefreshInode, ControlQuick}} {
		if _, err := fOff.e.Control(ctx, tc.class, mkMsg(tc.cmd, []byte{1}), 8, one); err != nil {
			t.Fatalf("cmd %d off: %v", tc.cmd, err)
		}
	}
	if len(fOff.cl.controlCalls()) != 0 || sharedOff.Load() != 2 || quickOff.Load() != 1 {
		t.Fatalf("controlOverDoor=false: door=%d shared=%d quick=%d", len(fOff.cl.controlCalls()), sharedOff.Load(), quickOff.Load())
	}

	// WithControlOverDoor(true): 1105/1106/1107 go over door; 1101..1103 stay on FUSE.
	root := t.TempDir()
	shared, quick := setupFUSEControls(t, root)
	door := &hDoor{}
	cl := &hClient{data: hPattern(64), attr: wire.Attr{Inode: 1, Type: 1, Mode: 0o644, Size: 64}}
	cl.controlHook = func(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
		return append([]byte{0, byte(cmd & 0xff)}, payload...), nil
	}
	door.setClient(cl)
	e := newHybridEngine(NewFUSEEngine(root), door, WithControlOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })
	if !e.Caps().SupportsControlRPC {
		t.Fatal("expected SupportsControlRPC=true when controlOverDoor=true and peer supports control")
	}

	for _, tc := range []struct {
		cmd     uint32
		class   ControlClass
		payload []byte
	}{
		{jfsMsgPinCache, ControlMeta, []byte{jfsPinOpCheck, 1, 2}},
		{jfsMsgLinkPolicy, ControlMeta, []byte{jfsLinkPolicyVersion}},
		{jfsMsgRefreshInode, ControlQuick, []byte{jfsRefreshAsync, 0, 0, 0, 0, 0, 0, 0, 5}},
	} {
		got, err := e.Control(ctx, tc.class, mkMsg(tc.cmd, tc.payload), 32, one)
		if err != nil {
			t.Fatalf("door cmd %d: %v", tc.cmd, err)
		}
		want := append([]byte{0, byte(tc.cmd & 0xff)}, tc.payload...)
		if !bytes.Equal(got, want) {
			t.Fatalf("door cmd %d reply = %x, want %x", tc.cmd, got, want)
		}
	}
	if shared.Load() != 0 || quick.Load() != 0 || len(cl.controlCalls()) != 3 {
		t.Fatalf("door routing: shared=%d quick=%d door=%d", shared.Load(), quick.Load(), len(cl.controlCalls()))
	}

	// Commands outside 1105-1107 delegate straight to FUSE.
	if got, err := e.Control(ctx, ControlMeta, mkMsg(jfsMsgReserveInodes, []byte{0, 0, 0, 1}), 16, one); err != nil || !bytes.Equal(got, []byte{0, 0xaa}) {
		t.Fatalf("1101 on FUSE: got %x, %v", got, err)
	}
	if shared.Load() != 1 || len(cl.controlCalls()) != 3 {
		t.Fatalf("1101 should not reach door: shared=%d door=%d", shared.Load(), len(cl.controlCalls()))
	}

	// Transient/transport failures, unsupported control, and down door fall back to FUSE.
	cl.controlHook = nil
	for name, cerr := range map[string]error{
		"ENOSYS":         syscall.ENOSYS,
		"EBUSY":          syscall.EBUSY,
		"Status EBUSY":   &enginehost.StatusError{Op: wire.OpControl, Status: syscall.EBUSY},
		"ECONNRESET":     syscall.ECONNRESET,
		"EPIPE":          syscall.EPIPE,
		"EOF":            io.EOF,
		"UnexpectedEOF":  io.ErrUnexpectedEOF,
		"net.ErrClosed":  net.ErrClosed,
		"ErrClosed":      enginehost.ErrClosed,
		"net.OpError":    &net.OpError{Op: "write", Err: syscall.EPIPE},
		"Status OpHello": &enginehost.StatusError{Op: wire.OpHello, Status: syscall.EACCES},
	} {
		before := quick.Load()
		cl.controlErr = cerr
		got, err := e.Control(ctx, ControlQuick, mkMsg(jfsMsgRefreshInode, []byte{2, 0, 0, 0, 0, 0, 0, 0, 5}), 16, one)
		if err != nil || !bytes.Equal(got, []byte{0, 0xbb}) || quick.Load() != before+1 {
			t.Fatalf("%s: got %x, %v (quick %d->%d), want FUSE fallback", name, got, err, before, quick.Load())
		}
	}
	cl.controlErr = nil
	cl.controlUnsupported = true
	if e.Caps().SupportsControlRPC {
		t.Fatal("expected SupportsControlRPC=false when peer lacks control")
	}
	before := shared.Load()
	if got, err := e.Control(ctx, ControlMeta, mkMsg(jfsMsgLinkPolicy, []byte{1}), 16, one); err != nil || !bytes.Equal(got, []byte{0, 0xaa}) || shared.Load() != before+1 {
		t.Fatalf("!SupportsControl fallback: got %x, %v", got, err)
	}
	cl.controlUnsupported = false
	door.setClient(nil)
	before = shared.Load()
	if got, err := e.Control(ctx, ControlMeta, mkMsg(jfsMsgPinCache, []byte{3}), 16, one); err != nil || !bytes.Equal(got, []byte{0, 0xaa}) || shared.Load() != before+1 {
		t.Fatalf("door nil fallback: got %x, %v", got, err)
	}
	door.setClient(cl)

	// Semantic POSIX errors and context cancellation/deadline do NOT fall back.
	for name, cerr := range map[string]syscall.Errno{
		"EINVAL":  syscall.EINVAL,
		"EPERM":   syscall.EPERM,
		"ENOENT":  syscall.ENOENT,
		"ENOTSUP": syscall.ENOTSUP,
	} {
		before = shared.Load()
		cl.controlErr = cerr
		if _, err := e.Control(ctx, ControlMeta, mkMsg(jfsMsgPinCache, []byte{3}), 16, one); !errors.Is(err, cerr) || shared.Load() != before {
			t.Fatalf("semantic %s: err=%v shared=%d->%d (must not fall back)", name, err, before, shared.Load())
		}
	}
	cl.controlErr = nil
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	before = shared.Load()
	if _, err := e.Control(cctx, ControlMeta, mkMsg(jfsMsgPinCache, []byte{3}), 16, one); !errors.Is(err, context.Canceled) || shared.Load() != before {
		t.Fatalf("canceled ctx: err=%v shared=%d->%d", err, before, shared.Load())
	}
	cl.controlHook = func(ctx context.Context, _ uint32, _ []byte) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	dctx, dcancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer dcancel()
	if _, err := e.Control(dctx, ControlMeta, mkMsg(jfsMsgPinCache, []byte{3}), 16, one); !errors.Is(err, context.DeadlineExceeded) || shared.Load() != before {
		t.Fatalf("deadline ctx: err=%v shared=%d->%d", err, before, shared.Load())
	}
}

func TestHybridEngineLiveControlDoorAndFallback(t *testing.T) {
	base := hSocketBase(t)
	door := enginehost.NewDoor(enginehost.DoorConfig{
		SocketBase:     base,
		ExpectVersion:  "test-door",
		ConnectTimeout: 20 * time.Second,
		ClassLimits:    map[wire.Class]int{wire.ClassCtl: 1},
		OnEvent:        func(enginehost.Event) {},
	})
	t.Cleanup(door.Close)

	root := t.TempDir()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsControls, root)
		delete(jfsLanes, root)
		jfsControlsMu.Unlock()
	})
	var fuseCalls atomic.Int32
	sharedJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		fuseCalls.Add(1)
		return []byte{0, 0xee}, nil
	}
	refreshJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		fuseCalls.Add(1)
		r := make([]byte, jfsRefreshReplyLen)
		r[1] = jfsRefreshKernelAccepted
		return r, nil
	}

	e := NewHybridEngine(NewFUSEEngine(root), door, WithControlOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })

	slow := t.TempDir()
	cmd, exited := hStartLiveMount(t, door, "JM_NFS_HYBRID_CONTROL=1", hSlowControlEnv+"="+slow)
	if !e.Caps().SupportsControlRPC {
		t.Fatal("expected SupportsControlRPC=true on live control door")
	}

	ctx := context.Background()
	one := func(b []byte) int { return len(b) }

	// 1105 over live door.
	if got, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgPinCache, 1), jfsPinOpCheck), 8, one); err != nil || !bytes.Equal(got, []byte{0}) {
		t.Fatalf("live 1105 = %x, %v", got, err)
	}
	// 1106 over live door via linkFollower.
	f := newLinkFollower(engineControl{e, ControlMeta})
	if p, err := f.exchange(nil); err != nil || p != jfsLinkUpstream {
		t.Fatalf("live 1106 = %+v, %v", p, err)
	}
	// 1107 via refreshContentNow with JMRefreshKernelNone (flags == 2) completes immediately as success.
	h := &JuiceMountHandler{fusePath: filepath.Join(root, "missing"), engine: e}
	start := time.Now()
	if err := h.refreshContentNow(5, filepath.Join(root, "missing")); err != nil {
		t.Fatalf("live 1107 JMRefreshKernelNone failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("1107 JMRefreshKernelNone took %v (entered poll loop?)", elapsed)
	}
	if fuseCalls.Load() != 0 {
		t.Fatalf("expected 0 FUSE fallback calls while door handled 1105/1106/1107, got %d", fuseCalls.Load())
	}

	// EBUSY on saturated ClassCtl=1 lane falls back cleanly to FUSE.
	slowDone := make(chan error, 1)
	go func() {
		_, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgPinCache, 1), 0xff), 8, one)
		slowDone <- err
	}()
	// Once the slow 1105 holds the sole ClassCtl slot, 1106 hits EBUSY -> FUSE.
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(filepath.Join(slow, "held")); err == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the slow 1105 did not reach the mount")
		}
	}
	got, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgLinkPolicy, 1), jfsLinkPolicyVersion), 16, one)
	if err != nil || !bytes.Equal(got, []byte{0, 0xee}) || fuseCalls.Load() == 0 {
		t.Fatalf("EBUSY fallback: got %x, %v, fuseCalls=%d", got, err, fuseCalls.Load())
	}
	if err := os.WriteFile(filepath.Join(slow, "release"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-slowDone; err != nil {
		t.Fatalf("slow 1105: %v", err)
	}

	// Door down falls back cleanly to FUSE.
	_ = cmd.Process.Kill()
	<-exited
	deadline := time.Now().Add(10 * time.Second)
	for door.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	before := fuseCalls.Load()
	if got, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgPinCache, 1), jfsPinOpCheck), 8, one); err != nil || !bytes.Equal(got, []byte{0, 0xee}) || fuseCalls.Load() != before+1 {
		t.Fatalf("door-down fallback: got %x, %v, fuseCalls=%d->%d", got, err, before, fuseCalls.Load())
	}
}

func TestJFSBlockPinnerOnHybridEngineRoutes1105(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsControls, root)
		jfsControlsMu.Unlock()
	})
	var fuseCalls atomic.Int32
	sharedJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		fuseCalls.Add(1)
		return []byte{0}, nil
	}
	door := &hDoor{}
	cl := &hClient{}
	cl.controlHook = func(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
		if cmd != jfsMsgPinCache || len(payload) == 0 || payload[0] != jfsPinOpStart {
			return nil, syscall.EINVAL
		}
		return []byte{0}, nil
	}
	door.setClient(cl)
	e := newHybridEngine(NewFUSEEngine(root), door, WithControlOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })

	if err := NewJFSBlockPinnerOn(e).Start(42, 2); err != nil {
		t.Fatalf("NewJFSBlockPinnerOn(HybridEngine).Start: %v", err)
	}
	if calls := cl.controlCalls(); len(calls) != 1 || calls[0].cmd != jfsMsgPinCache {
		t.Fatalf("door calls = %+v, want 1 call for 1105", calls)
	}
	if fuseCalls.Load() != 0 {
		t.Fatalf("expected 0 FUSE calls, got %d", fuseCalls.Load())
	}
}

func TestHybridEngineControlOversizedPayloadFallsBackToFUSE(t *testing.T) {
	root := t.TempDir()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsControls, root)
		jfsControlsMu.Unlock()
	})
	var fuseBytes atomic.Int64
	sharedJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		fuseBytes.Store(int64(len(msg)))
		return []byte{0}, nil
	}
	door := &hDoor{}
	cl := &hClient{}
	door.setClient(cl)
	e := newHybridEngine(NewFUSEEngine(root), door, WithControlOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })

	// > wire.MaxRequestBody - wire.ControlHeaderLen (65,532 B), e.g. large 1105 Verify batch.
	oversizedPayload := make([]byte, 98_310)
	oversizedPayload[0] = jfsPinOpVerify
	msg := append(controlHeader(jfsMsgPinCache, len(oversizedPayload)), oversizedPayload...)
	got, err := e.Control(context.Background(), ControlMeta, msg, 16, func(b []byte) int { return len(b) })
	if err != nil || !bytes.Equal(got, []byte{0}) {
		t.Fatalf("oversized Control = %x, %v; want FUSE fallback [0]", got, err)
	}
	if len(cl.controlCalls()) != 0 {
		t.Fatalf("oversized payload reached door %d times, want 0", len(cl.controlCalls()))
	}
	if fuseBytes.Load() != int64(len(msg)) {
		t.Fatalf("FUSE received %d bytes, want %d", fuseBytes.Load(), len(msg))
	}
}

func TestHybridEngineCloseCancelsDoorWatcher(t *testing.T) {
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: hSocketBase(t), OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)

	root := t.TempDir()
	var bumps atomic.Int32
	for i := 0; i < 5; i++ {
		e := NewHybridEngine(NewFUSEEngine(root), door)
		e.OnEpochChange(func(uint64) { bumps.Add(1) })
		_ = e.Close()
	}

	// Trigger a live mount ready event on door: none of the closed engines should bump.
	hStartLiveMount(t, door)
	if bumps.Load() != 0 {
		t.Fatalf("closed engines received %d door epoch callbacks, want 0", bumps.Load())
	}
}
