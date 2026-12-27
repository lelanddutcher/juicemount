package nfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// ---- fake directSource & client -------------------------------------------

type dSource struct {
	mu          sync.Mutex
	cl          hybridClient
	status      enginehost.Status
	clientCalls int
	statusCalls int
	nextID      uint64
	watchers    map[uint64]func(uint64)
	cancelCount int
}

func newDSource(cl hybridClient, st enginehost.Status) *dSource {
	return &dSource{cl: cl, status: st, watchers: map[uint64]func(uint64){}}
}

func (s *dSource) Client() hybridClient {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clientCalls++
	return s.cl
}

func (s *dSource) Status() enginehost.Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statusCalls++
	return s.status
}

func (s *dSource) OnEpochChangeCancel(fn func(uint64)) func() {
	s.mu.Lock()
	s.nextID++
	id := s.nextID
	s.watchers[id] = fn
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.watchers, id)
			s.cancelCount++
			s.mu.Unlock()
		})
	}
}

func (s *dSource) fire(ep uint64) {
	s.mu.Lock()
	fns := make([]func(uint64), 0, len(s.watchers))
	for _, fn := range s.watchers {
		fns = append(fns, fn)
	}
	s.mu.Unlock()
	for _, fn := range fns {
		fn(ep)
	}
}

func (s *dSource) setState(cl hybridClient, st enginehost.Status) {
	s.mu.Lock()
	s.cl = cl
	s.status = st
	s.mu.Unlock()
}

type dLookupCall struct {
	parent uint64
	name   string
}

type dClient struct {
	mu       sync.Mutex
	reads    bool
	control  bool
	meta     bool
	writes   bool
	data     map[uint64][]byte
	attrs    map[uint64]wire.Attr
	children map[uint64]map[string]uint64
	links    map[uint64]string
	dirReply *wire.ReadDirReply
	statfs   wire.StatFSReply

	openErr     error
	prefetchErr error
	attrErr     error
	controlErr  error
	bulkErr     error
	lookupErr   error
	readdirErr  error
	readlinkErr error
	statfsErr   error
	writeErr    error

	lookupHook func(parent uint64, name string) (wire.Attr, error)

	rpcCount       atomic.Int64
	lookups        []dLookupCall
	prefetches     []hPrefetchCall
	controls       []hControlCall
	bulks          []hControlCall
	lastSetAttr    wire.SetAttrRequest
	lastMkdirMode  uint16
	lastCreateMode uint16
	lastRename     struct {
		parent, newParent uint64
		name, newName     string
		flags             uint32
	}
	lastLink struct {
		ino, newParent uint64
		newName        string
	}
	openWriteZeroIno bool
}

func newDClient() *dClient {
	return &dClient{
		reads: true, control: true, meta: true, writes: true,
		data: map[uint64][]byte{
			20: []byte("hello direct world"),
		},
		attrs: map[uint64]wire.Attr{
			1:  {Inode: 1, Type: 2, Mode: 0o755, Nlink: 2},
			10: {Inode: 10, Type: 2, Mode: 0o755, Nlink: 2},
			11: {Inode: 11, Type: 2, Mode: 0o755, Nlink: 2},
			20: {Inode: 20, Type: 1, Mode: 0o644, Nlink: 1, Size: 18},
			30: {Inode: 30, Type: 3, Mode: 0o777, Nlink: 1, Size: 6},
		},
		children: map[uint64]map[string]uint64{
			1:  {"a": 10, "file": 20, "sym": 30},
			10: {"b": 11},
			11: {"c": 20},
		},
		links:  map[uint64]string{30: "target"},
		statfs: wire.StatFSReply{Total: 1000, Avail: 800, IUsed: 12, IAvail: 988},
	}
}

func (c *dClient) SupportsReads() bool   { return c.reads }
func (c *dClient) SupportsControl() bool { return c.control }
func (c *dClient) SupportsMeta() bool    { return c.meta }
func (c *dClient) SupportsWrites() bool  { return c.writes }

func (c *dClient) Open(_ context.Context, ino uint64, _ uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.openErr != nil {
		return 0, wire.Attr{}, c.openErr
	}
	a, ok := c.attrs[ino]
	if !ok {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	return 100 + ino, a, nil
}
func (c *dClient) ReadInto(_ context.Context, ino, _, off uint64, dst []byte) (int, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.data[ino]
	if off >= uint64(len(b)) {
		return 0, nil
	}
	return copy(dst, b[off:]), nil
}
func (c *dClient) Release(_ context.Context, _, _ uint64) error {
	c.rpcCount.Add(1)
	return nil
}
func (c *dClient) Prefetch(_ context.Context, ino, off uint64, length uint32) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	c.prefetches = append(c.prefetches, hPrefetchCall{ino: ino, off: off, length: length})
	err := c.prefetchErr
	c.mu.Unlock()
	return err
}
func (c *dClient) GetAttr(ino uint64, _ time.Duration) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.attrErr != nil {
		return wire.Attr{}, c.attrErr
	}
	a, ok := c.attrs[ino]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	return a, nil
}
func (c *dClient) Control(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	c.controls = append(c.controls, hControlCall{cmd: cmd, payload: append([]byte(nil), payload...)})
	err := c.controlErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []byte{0, byte(cmd & 0xff)}, nil
}
func (c *dClient) ControlBulk(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	c.bulks = append(c.bulks, hControlCall{cmd: cmd, payload: append([]byte(nil), payload...)})
	err := c.bulkErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []byte{0, 0x44}, nil
}
func (c *dClient) Lookup(_ context.Context, parent uint64, name string) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	c.lookups = append(c.lookups, dLookupCall{parent: parent, name: name})
	hook, err := c.lookupHook, c.lookupErr
	c.mu.Unlock()
	if hook != nil {
		return hook(parent, name)
	}
	if err != nil {
		return wire.Attr{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ino, ok := c.children[parent][name]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	return c.attrs[ino], nil
}
func (c *dClient) ReadDir(_ context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readdirErr != nil {
		return wire.ReadDirReply{}, c.readdirErr
	}
	if c.dirReply != nil {
		return *c.dirReply, nil
	}
	return wire.ReadDirReply{EOF: true}, nil
}
func (c *dClient) Readlink(_ context.Context, ino uint64) (string, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readlinkErr != nil {
		return "", c.readlinkErr
	}
	t, ok := c.links[ino]
	if !ok {
		return "", syscall.EINVAL
	}
	return t, nil
}
func (c *dClient) StatFS(_ context.Context) (wire.StatFSReply, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.statfsErr != nil {
		return wire.StatFSReply{}, c.statfsErr
	}
	return c.statfs, nil
}
func (c *dClient) Mkdir(_ context.Context, parent uint64, name string, mode, _ uint16) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastMkdirMode = mode
	if c.writeErr != nil {
		return wire.Attr{}, c.writeErr
	}
	return wire.Attr{Inode: 50, Type: 2, Mode: mode, Nlink: 2}, nil
}
func (c *dClient) Unlink(_ context.Context, _ uint64, _ string) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeErr
}
func (c *dClient) Rmdir(_ context.Context, _ uint64, _ string) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeErr
}
func (c *dClient) Rename(_ context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastRename.parent, c.lastRename.name = parent, name
	c.lastRename.newParent, c.lastRename.newName = newParent, newName
	c.lastRename.flags = flags
	return c.writeErr
}
func (c *dClient) SetAttr(_ context.Context, req wire.SetAttrRequest) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastSetAttr = req
	if c.writeErr != nil {
		return wire.Attr{}, c.writeErr
	}
	return wire.Attr{Inode: req.Ino, Type: 1, Mode: req.Mode, Size: req.Size, Mtime: req.Mtime*1e9 + int64(req.Mtimensec)}, nil
}
func (c *dClient) Symlink(_ context.Context, _ uint64, _, target string) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writeErr != nil {
		return wire.Attr{}, c.writeErr
	}
	return wire.Attr{Inode: 51, Type: 3, Mode: 0o777, Size: uint64(len(target))}, nil
}
func (c *dClient) Link(_ context.Context, ino, newParent uint64, newName string) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastLink.ino, c.lastLink.newParent, c.lastLink.newName = ino, newParent, newName
	if c.writeErr != nil {
		return wire.Attr{}, c.writeErr
	}
	return wire.Attr{Inode: ino, Type: 1, Mode: 0o644, Nlink: 2}, nil
}
func (c *dClient) Create(_ context.Context, _ uint64, _ string, mode, _ uint16, _ uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastCreateMode = mode
	if c.writeErr != nil {
		return 0, wire.Attr{}, c.writeErr
	}
	return 77, wire.Attr{Inode: 52, Type: 1, Mode: mode, Nlink: 1}, nil
}
func (c *dClient) OpenWrite(_ context.Context, ino uint64, _ uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writeErr != nil {
		return 0, wire.Attr{}, c.writeErr
	}
	a := wire.Attr{Inode: ino, Type: 1, Mode: 0o644, Nlink: 1}
	if c.openWriteZeroIno {
		a.Inode = 0
	}
	return 88, a, nil
}
func (c *dClient) Write(_ context.Context, _, _ uint64, data []byte) (uint32, error) {
	c.rpcCount.Add(1)
	return uint32(len(data)), c.writeErr
}
func (c *dClient) Fsync(_ context.Context, _, _ uint64, _ bool) error {
	c.rpcCount.Add(1)
	return c.writeErr
}

// ---- Unit tests ------------------------------------------------------------

func TestDirectEngineNewPanicsOnNil(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("NewDirectEngine(nil) did not panic")
		}
	}()
	_ = NewDirectEngine(nil)
}

func TestDirectEngineCapsSingleReadAndNeverUsesFUSE(t *testing.T) {
	cases := []struct {
		name string
		cl   *dClient
		want EngineCaps
	}{
		{
			name: "down",
			cl:   nil,
			want: EngineCaps{UsesFUSE: false},
		},
		{
			name: "reads-only",
			cl:   &dClient{reads: true},
			want: EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32},
		},
		{
			name: "no-reads-meta-only",
			cl:   &dClient{meta: true, control: true, writes: true},
			want: EngineCaps{UsesFUSE: false, SupportsControlRPC: true, SupportsMetaRPC: true, SupportsWriteRPC: true, ReadLaneWidth: 0},
		},
		{
			name: "full-direct",
			cl:   newDClient(),
			want: EngineCaps{
				UsesFUSE:               false,
				SupportsDirectPrefetch: true,
				SupportsControlRPC:     true,
				SupportsMetaRPC:        true,
				SupportsWriteRPC:       true,
				ReadLaneWidth:          32,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hc hybridClient
			if tc.cl != nil {
				hc = tc.cl
			}
			src := newDSource(hc, enginehost.Status{State: enginehost.StateReady})
			e := newDirectEngine(src)
			defer e.Close()
			got := e.Caps()
			if got != tc.want {
				t.Fatalf("Caps() = %+v, want %+v", got, tc.want)
			}
			if got.UsesFUSE {
				t.Fatal("UsesFUSE must always be false")
			}
			if src.clientCalls != 1 {
				t.Fatalf("Caps() called Client() %d times, want 1", src.clientCalls)
			}
		})
	}
}

func TestDirectEngineIdentityAndEpochs(t *testing.T) {
	cl := newDClient()
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady, VolumeID: "vol-123", SessionID: 99})
	e := newDirectEngine(src)

	var gotEpochs []uint64
	e.OnEpochChange(func(ep uint64) { gotEpochs = append(gotEpochs, ep) })

	ctx := context.Background()
	id1, err := e.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity: %v", err)
	}
	if id1 != (EngineIdentity{VolumeID: "vol-123", SessionID: 99, MountGen: 1, Dev: 0}) {
		t.Fatalf("Identity = %+v", id1)
	}

	// Supervisor retires -> epoch bumps to 2, helper down -> EIO.
	src.setState(nil, enginehost.Status{State: enginehost.StateIdle})
	src.fire(0)
	if _, err := e.Identity(ctx); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Identity while down = %v, want EIO", err)
	}

	// StateReady but nil client -> still EIO.
	src.setState(nil, enginehost.Status{State: enginehost.StateReady, VolumeID: "vol-123"})
	if _, err := e.Identity(ctx); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Identity with nil client = %v, want EIO", err)
	}

	// Non-ready state with non-nil client -> still EIO.
	src.setState(cl, enginehost.Status{State: enginehost.StateBackoff, VolumeID: "vol-123"})
	if _, err := e.Identity(ctx); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Identity with non-ready state = %v, want EIO", err)
	}

	// Supervisor restarts -> epoch bumps to 3.
	src.setState(cl, enginehost.Status{State: enginehost.StateReady, VolumeID: "vol-123", SessionID: 101})
	src.fire(42)
	id2, err := e.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity after restart: %v", err)
	}
	if id2 != (EngineIdentity{VolumeID: "vol-123", SessionID: 101, MountGen: 3, Dev: 0}) {
		t.Fatalf("Identity after restart = %+v", id2)
	}
	if !slices.Equal(gotEpochs, []uint64{2, 3}) {
		t.Fatalf("OnEpochChange got %v, want [2 3]", gotEpochs)
	}

	// Expired deadline context returns DeadlineExceeded with 0 status/client calls.
	beforeStatus, beforeClient := src.statusCalls, src.clientCalls
	if _, err := e.Identity(lateCtx{ctx}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Identity(lateCtx) = %v, want DeadlineExceeded", err)
	}
	if src.statusCalls != beforeStatus || src.clientCalls != beforeClient {
		t.Fatal("Identity(lateCtx) touched source")
	}

	// Close is idempotent, unregisters watcher once, stops future callbacks, and returns ErrClosed.
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if src.cancelCount != 1 {
		t.Fatalf("cancelWatch called %d times, want 1", src.cancelCount)
	}
	src.fire(99)
	if len(gotEpochs) != 2 {
		t.Fatalf("callback fired after Close: %v", gotEpochs)
	}
	if _, err := e.Identity(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Identity after Close = %v, want ErrClosed", err)
	}
}

func TestDirectEngineResolveIno(t *testing.T) {
	cl := newDClient()
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady})
	e := newDirectEngine(src)
	defer e.Close()
	ctx := context.Background()

	// Non-zero Ino fast path skips Lookup completely even with strange RelPath.
	ino, err := e.resolveIno(ctx, cl, NodeRef{Ino: 77, RelPath: "../ignored"})
	if err != nil || ino != 77 || cl.rpcCount.Load() != 0 {
		t.Fatalf("fast path = %d, %v, rpcs=%d", ino, err, cl.rpcCount.Load())
	}

	// Root forms resolve to inode 1 with 0 RPCs, even without SupportsMeta.
	cl.meta = false
	for _, p := range []string{"", ".", "/", "./", "///", "./."} {
		ino, err := e.resolveIno(ctx, cl, NodeRef{RelPath: p})
		if err != nil || ino != 1 {
			t.Fatalf("resolveIno(%q) = %d, %v; want 1, nil", p, ino, err)
		}
	}
	// Non-root path without SupportsMeta -> ENOSYS.
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "a/b"}); !errors.Is(err, syscall.ENOSYS) {
		t.Fatalf("resolveIno without meta = %v, want ENOSYS", err)
	}
	if cl.rpcCount.Load() != 0 {
		t.Fatalf("unexpected RPCs: %d", cl.rpcCount.Load())
	}

	// Bad paths rejected with EINVAL and 0 RPCs.
	cl.meta = true
	for _, bad := range []string{"..", "a/../b", "a/b/..", "../a", "a\x00b", "a/b\x00"} {
		if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: bad}); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("resolveIno(%q) = %v, want EINVAL", bad, err)
		}
	}
	if cl.rpcCount.Load() != 0 {
		t.Fatalf("bad paths issued %d RPCs, want 0", cl.rpcCount.Load())
	}

	// Multi-hop walk "a/b/c" and "/a/./b//c/" -> 20.
	ino, err = e.resolveIno(ctx, cl, NodeRef{RelPath: "/a/./b//c/"})
	if err != nil || ino != 20 {
		t.Fatalf("multi-hop = %d, %v; want 20, nil", ino, err)
	}
	wantLookups := []dLookupCall{{1, "a"}, {10, "b"}, {11, "c"}}
	if !slices.Equal(cl.lookups, wantLookups) {
		t.Fatalf("lookups = %+v, want %+v", cl.lookups, wantLookups)
	}

	// Intermediate symlink or regular file -> ENOTDIR without descending.
	cl.lookups = nil
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "sym/child"}); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("intermediate symlink = %v, want ENOTDIR", err)
	}
	if len(cl.lookups) != 1 {
		t.Fatalf("symlink descended: %+v", cl.lookups)
	}
	cl.lookups = nil
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "file/child"}); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("intermediate file = %v, want ENOTDIR", err)
	}
	if len(cl.lookups) != 1 {
		t.Fatalf("file descended: %+v", cl.lookups)
	}

	// Missing component -> ENOENT.
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "missing/x"}); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("missing = %v, want ENOENT", err)
	}

	// Wire EOF mapped to ErrUnexpectedEOF; zero inode -> EIO.
	cl.lookupErr = io.EOF
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "a"}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("EOF lookup = %v, want ErrUnexpectedEOF", err)
	}
	cl.lookupErr = nil
	cl.lookupHook = func(uint64, string) (wire.Attr, error) { return wire.Attr{Inode: 0, Type: 2}, nil }
	if _, err := e.resolveIno(ctx, cl, NodeRef{RelPath: "a"}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("zero inode lookup = %v, want EIO", err)
	}
	cl.lookupHook = nil
}

func TestDirectEngineReadsPrefetchAndControl(t *testing.T) {
	cl := newDClient()
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady})
	e := newDirectEngine(src)
	defer e.Close()
	ctx := context.Background()

	// OpenRead via RelPath (Ino==0) + ReadAt + Stat + Close.
	h, a, err := e.OpenRead(ctx, NodeRef{RelPath: "a/b/c"})
	if err != nil || h.Ino() != 20 || h.Epoch() != 1 || a.Size != 18 {
		t.Fatalf("OpenRead = %v, %+v, %v", h, a, err)
	}
	buf := make([]byte, 32)
	n, err := h.ReadAt(ctx, buf, 0)
	if !errors.Is(err, io.EOF) || string(buf[:n]) != "hello direct world" {
		t.Fatalf("ReadAt = %d, %q, %v", n, buf[:n], err)
	}
	if st, err := h.Stat(ctx); err != nil || st.Size != 18 {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// OpenRead wire EOF -> ErrUnexpectedEOF.
	cl.openErr = io.EOF
	if _, _, err := e.OpenRead(ctx, NodeRef{Ino: 20}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("OpenRead EOF = %v, want ErrUnexpectedEOF", err)
	}
	cl.openErr = nil

	// Prefetch validation & zero-length no-op.
	wantErr(t, "Prefetch neg off", e.Prefetch(ctx, NodeRef{Ino: 20}, -1, 10), syscall.EINVAL)
	wantErr(t, "Prefetch neg len", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, -1), syscall.EINVAL)
	before := cl.rpcCount.Load()
	if err := e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 0); err != nil || cl.rpcCount.Load() != before {
		t.Fatalf("Prefetch len=0: err=%v rpcs=%d", err, cl.rpcCount.Load()-before)
	}

	// Prefetch multi-chunk clamped to file size.
	cl.attrs[20] = wire.Attr{Inode: 20, Type: 1, Mode: 0o644, Size: 20 << 20}
	cl.prefetches = nil
	if err := e.Prefetch(ctx, NodeRef{Ino: 20}, 0, math.MaxInt64); err != nil {
		t.Fatalf("Prefetch large: %v", err)
	}
	wantPF := []hPrefetchCall{{20, 0, prefetchStep}, {20, prefetchStep, 4 << 20}}
	if !slices.Equal(cl.prefetches, wantPF) {
		t.Fatalf("prefetches = %+v, want %+v", cl.prefetches, wantPF)
	}
	// Off >= size skips Prefetch RPC.
	cl.prefetches = nil
	if err := e.Prefetch(ctx, NodeRef{Ino: 20}, 20<<20, math.MaxInt64); err != nil || len(cl.prefetches) != 0 {
		t.Fatalf("Prefetch past EOF = %v, calls=%+v", err, cl.prefetches)
	}
	// EBUSY (bare and StatusError) -> EAGAIN.
	for _, berr := range []error{syscall.EBUSY, &enginehost.StatusError{Op: wire.OpPrefetch, Status: syscall.EBUSY}} {
		cl.prefetchErr = berr
		wantErr(t, "Prefetch EBUSY", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 4096), syscall.EAGAIN)
	}
	cl.prefetchErr = io.EOF
	wantErr(t, "Prefetch EOF", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 4096), io.ErrUnexpectedEOF)
	cl.prefetchErr = nil

	// Control routing: 1105..1107, 1110 -> Control, 1101..1103 -> Control, 1104 -> ControlBulk.
	mkMsg := func(cmd uint32, body []byte) []byte { return append(controlHeader(cmd, len(body)), body...) }
	for _, cmd := range []uint32{jfsMsgPinCache, jfsMsgLinkPolicy, jfsMsgRefreshInode, jfsMsgReserveInodes, jfsMsgMkdirInode, jfsMsgReleaseInodes, jfsMsgOwnChanges} {
		rep, err := e.Control(ctx, ControlMeta, mkMsg(cmd, []byte{1, 2}), 8, nil)
		if err != nil || len(rep) != 2 || rep[1] != byte(cmd&0xff) {
			t.Fatalf("Control(%d) = %v, %v", cmd, rep, err)
		}
	}
	if len(cl.controls) != 7 || len(cl.bulks) != 0 {
		t.Fatalf("controls=%d bulks=%d, want 7, 0", len(cl.controls), len(cl.bulks))
	}
	big := make([]byte, wire.MaxRequestBody) // > 64 KiB, within bulk limit
	rep, err := e.Control(ctx, ControlMeta, mkMsg(jfsMsgCreateFiles, big), 8, nil)
	if err != nil || len(rep) != 2 || rep[1] != 0x44 || len(cl.bulks) != 1 {
		t.Fatalf("Control(1104 bulk) = %v, %v, bulks=%d", rep, err, len(cl.bulks))
	}

	// Control framing / unknown cmd / oversized payload (0 RPCs sent!).
	before = cl.rpcCount.Load()
	_, err = e.Control(ctx, ControlMeta, []byte{1, 2, 3}, 8, nil)
	wantErr(t, "short control frame", err, syscall.EINVAL)
	_, err = e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgPinCache, 5), 1, 2), 8, nil)
	wantErr(t, "mismatched control len", err, syscall.EINVAL)
	_, err = e.Control(ctx, ControlMeta, mkMsg(9999, []byte{1}), 8, nil)
	wantErr(t, "unknown control cmd", err, syscall.ENOSYS)
	tooBigCtl := make([]byte, wire.MaxRequestBody-wire.ControlHeaderLen+1)
	_, err = e.Control(ctx, ControlMeta, mkMsg(jfsMsgPinCache, tooBigCtl), 8, nil)
	wantErr(t, "oversized 1105", err, syscall.EINVAL)
	_, err = e.Control(ctx, ControlMeta, mkMsg(jfsMsgReserveInodes, tooBigCtl), 8, nil)
	wantErr(t, "oversized 1101", err, syscall.EINVAL)
	tooBigBulk := make([]byte, wire.MaxBulkControlBody-wire.ControlHeaderLen+1)
	_, err = e.Control(ctx, ControlMeta, mkMsg(jfsMsgCreateFiles, tooBigBulk), 8, nil)
	wantErr(t, "oversized 1104", err, syscall.EINVAL)
	if cl.rpcCount.Load() != before {
		t.Fatalf("invalid control sent %d doomed RPCs", cl.rpcCount.Load()-before)
	}

	// Mutating control without SupportsWrites -> ENOSYS; read-only control still works.
	cl.writes = false
	for _, cmd := range []uint32{jfsMsgReserveInodes, jfsMsgCreateFiles} {
		_, err = e.Control(ctx, ControlMeta, mkMsg(cmd, []byte{1}), 8, nil)
		wantErr(t, "mutating control RO", err, syscall.ENOSYS)
	}
	if _, err = e.Control(ctx, ControlQuick, mkMsg(jfsMsgRefreshInode, []byte{1}), 8, nil); err != nil {
		t.Fatalf("1107 while RO = %v", err)
	}
	cl.writes = true
	cl.controlErr = io.EOF
	_, err = e.Control(ctx, ControlMeta, mkMsg(jfsMsgPinCache, []byte{1}), 8, nil)
	wantErr(t, "Control EOF", err, io.ErrUnexpectedEOF)
	cl.controlErr = nil
}

func TestDirectEngineMetaAndWriteOpsFake(t *testing.T) {
	cl := newDClient()
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady})
	e := newDirectEngine(src)
	defer e.Close()
	ctx := context.Background()

	// Meta: Stat, Lookup("." on dir vs non-dir), ReadDir (plus=true with zero Inode fallback, plus=false attr strip), Readlink, StatFS.
	st, err := e.Stat(ctx, NodeRef{RelPath: "a/b/c"})
	if err != nil || st.Ino != 20 || st.Size != 18 {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	dotDir, err := e.Lookup(ctx, NodeRef{Ino: 10}, ".")
	if err != nil || dotDir.Ino != 10 || !dotDir.Mode.IsDir() {
		t.Fatalf("Lookup('.') on dir = %+v, %v", dotDir, err)
	}
	_, err = e.Lookup(ctx, NodeRef{Ino: 20}, ".")
	wantErr(t, "Lookup('.') on file", err, syscall.ENOTDIR)
	_, err = e.Lookup(ctx, NodeRef{RelPath: "sym"}, ".")
	wantErr(t, "Lookup('.') on symlink", err, syscall.ENOTDIR)
	for _, bad := range []string{"", "..", "a/b", "a\x00b"} {
		_, err = e.Lookup(ctx, NodeRef{Ino: 1}, bad)
		wantErr(t, "Lookup bad name", err, syscall.EINVAL)
	}

	// ReadDir: plus=true fills zero Attr.Inode from ent.Ino; plus=false strips Attr even if server populated it.
	entAttr := &wire.Attr{Inode: 0, Type: 1, Mode: 0o640, Size: 9}
	cl.dirReply = &wire.ReadDirReply{
		Entries:    []wire.ReadDirEntry{{Name: []byte("f"), Ino: 99, Type: 1, Attr: entAttr}},
		NextOffset: 1, CookieVerf: 7, EOF: true,
	}
	pPlus, err := e.ReadDir(ctx, NodeRef{Ino: 1}, true, 0, 10, 0, "")
	if err != nil || len(pPlus.Entries) != 1 || pPlus.Entries[0].Attr == nil || pPlus.Entries[0].Attr.Ino != 99 || pPlus.Entries[0].Mode.Perm() != 0o640 {
		t.Fatalf("ReadDir plus = %+v, %v", pPlus, err)
	}
	pNoPlus, err := e.ReadDir(ctx, NodeRef{Ino: 1}, false, 0, 10, 0, "")
	if err != nil || len(pNoPlus.Entries) != 1 || pNoPlus.Entries[0].Attr != nil || pNoPlus.Entries[0].Ino != 99 {
		t.Fatalf("ReadDir no-plus = %+v, %v", pNoPlus, err)
	}

	if tgt, err := e.Readlink(ctx, NodeRef{RelPath: "sym"}); err != nil || tgt != "target" {
		t.Fatalf("Readlink = %q, %v", tgt, err)
	}
	sfs, err := e.StatFS(ctx)
	if err != nil || sfs != (EngineStatFS{Total: 1000, Avail: 800, IUsed: 12, IAvail: 988}) {
		t.Fatalf("StatFS = %+v, %v", sfs, err)
	}

	// Write ops: Mkdir, Unlink, Rmdir, Rename, SetAttr (mode mask & *Now), Symlink, Link, Create, OpenWrite.
	if d, err := e.Mkdir(ctx, NodeRef{RelPath: "a"}, "sub", 0o17755); err != nil || !d.Mode.IsDir() || cl.lastMkdirMode != 0o7755 {
		t.Fatalf("Mkdir = %+v, %v, mode=%o", d, err, cl.lastMkdirMode)
	}
	if err := e.Unlink(ctx, NodeRef{RelPath: "a/b"}, "c"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if err := e.Rmdir(ctx, NodeRef{RelPath: "a"}, "b"); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}
	if err := e.Rename(ctx, NodeRef{RelPath: "a"}, "x", NodeRef{RelPath: "a/b"}, "y", wire.RenameFlagNoReplace); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if cl.lastRename.parent != 10 || cl.lastRename.newParent != 11 || cl.lastRename.flags != wire.RenameFlagNoReplace {
		t.Fatalf("Rename args = %+v", cl.lastRename)
	}
	if _, err := e.SetAttr(ctx, NodeRef{Ino: 20}, EngineSetAttr{
		Set:   wire.SetAttrMode | wire.SetAttrAtime | wire.SetAttrAtimeNow | wire.SetAttrMtime | wire.SetAttrMtimeNow,
		Mode:  0o100640,
		Atime: time.Unix(100, 5),
		Mtime: time.Unix(200, 6),
	}); err != nil {
		t.Fatalf("SetAttr: %v", err)
	}
	if cl.lastSetAttr.Mode != 0o640 || cl.lastSetAttr.Set&(wire.SetAttrAtime|wire.SetAttrMtime) != 0 || cl.lastSetAttr.Set&(wire.SetAttrAtimeNow|wire.SetAttrMtimeNow) != wire.SetAttrAtimeNow|wire.SetAttrMtimeNow {
		t.Fatalf("SetAttr wire req = %+v", cl.lastSetAttr)
	}
	if _, err := e.Symlink(ctx, NodeRef{Ino: 10}, "ln", "/dst"); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := e.Link(ctx, NodeRef{RelPath: "a/b/c"}, NodeRef{RelPath: "a"}, "hl"); err != nil || cl.lastLink.ino != 20 || cl.lastLink.newParent != 10 {
		t.Fatalf("Link = %+v, %v", cl.lastLink, err)
	}
	wh, wa, err := e.Create(ctx, NodeRef{Ino: 10}, "new", 0o100600, wire.CreateFlagExcl)
	if err != nil || wh.Ino() != 52 || wh.Epoch() != 1 || wa.Ino != 52 || cl.lastCreateMode != 0o600 {
		t.Fatalf("Create = %v, %+v, %v, mode=%o", wh, wa, err, cl.lastCreateMode)
	}
	_ = wh.Close()
	cl.openWriteZeroIno = true
	wh2, _, err := e.OpenWrite(ctx, NodeRef{Ino: 20}, wire.OpenFlagWrite)
	if err != nil || wh2.Ino() != 20 || wh2.Epoch() != 1 {
		t.Fatalf("OpenWrite zero-ino fallback = %v, %v", wh2, err)
	}
	_ = wh2.Close()

	// Validation errors, io.EOF -> ErrUnexpectedEOF, lateCtx -> DeadlineExceeded (0 RPCs), helper down -> EIO, !cap -> ENOSYS, Close -> ErrClosed.
	before := cl.rpcCount.Load()
	wantErr(t, "SetAttr bad bit", func() error { _, err := e.SetAttr(ctx, NodeRef{Ino: 20}, EngineSetAttr{Set: 1 << 20}); return err }(), syscall.EINVAL)
	wantErr(t, "SetAttr EFBIG", func() error {
		_, err := e.SetAttr(ctx, NodeRef{Ino: 20}, EngineSetAttr{Set: wire.SetAttrSize, Size: 1 << 63})
		return err
	}(), syscall.EFBIG)
	wantErr(t, "Rename bad flags", e.Rename(ctx, NodeRef{Ino: 1}, "a", NodeRef{Ino: 1}, "b", wire.RenameFlagNoReplace|wire.RenameFlagExchange), syscall.EINVAL)
	wantErr(t, "Create bad flags", func() error { _, _, err := e.Create(ctx, NodeRef{Ino: 1}, "a", 0o644, 1<<9); return err }(), syscall.EINVAL)
	wantErr(t, "OpenWrite bad flags", func() error { _, _, err := e.OpenWrite(ctx, NodeRef{Ino: 20}, 1<<9); return err }(), syscall.EINVAL)
	wantErr(t, "Symlink empty target", func() error { _, err := e.Symlink(ctx, NodeRef{Ino: 1}, "l", ""); return err }(), syscall.EINVAL)
	wantErr(t, "Mkdir synthetic", func() error { _, err := e.Mkdir(ctx, NodeRef{Ino: 1 << 63}, "d", 0o755); return err }(), syscall.EINVAL)
	wantErr(t, "Stat lateCtx", func() error { _, err := e.Stat(lateCtx{ctx}, NodeRef{Ino: 1}); return err }(), context.DeadlineExceeded)
	wantErr(t, "Mkdir lateCtx", func() error { _, err := e.Mkdir(lateCtx{ctx}, NodeRef{Ino: 1}, "d", 0o755); return err }(), context.DeadlineExceeded)
	if cl.rpcCount.Load() != before {
		t.Fatalf("validation/lateCtx sent %d RPCs, want 0", cl.rpcCount.Load()-before)
	}

	// Wire io.EOF -> ErrUnexpectedEOF across meta & write.
	cl.attrErr, cl.writeErr = io.EOF, io.EOF
	_, err = e.Stat(ctx, NodeRef{Ino: 20})
	wantErr(t, "Stat EOF", err, io.ErrUnexpectedEOF)
	wantErr(t, "Unlink EOF", e.Unlink(ctx, NodeRef{Ino: 1}, "x"), io.ErrUnexpectedEOF)
	cl.attrErr, cl.writeErr = nil, nil

	// Capability off -> ENOSYS.
	cl.reads, cl.control, cl.meta, cl.writes = false, false, false, false
	_, _, err = e.OpenRead(ctx, NodeRef{Ino: 20})
	wantErr(t, "OpenRead ENOSYS", err, syscall.ENOSYS)
	wantErr(t, "Prefetch ENOSYS", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 10), syscall.ENOSYS)
	_, err = e.Control(ctx, ControlMeta, controlHeader(jfsMsgPinCache, 0), 8, nil)
	wantErr(t, "Control ENOSYS", err, syscall.ENOSYS)
	_, err = e.Stat(ctx, NodeRef{Ino: 1})
	wantErr(t, "Stat ENOSYS", err, syscall.ENOSYS)
	_, err = e.StatFS(ctx)
	wantErr(t, "StatFS ENOSYS", err, syscall.ENOSYS)
	wantErr(t, "Unlink ENOSYS", e.Unlink(ctx, NodeRef{Ino: 1}, "x"), syscall.ENOSYS)

	// Helper down (nil client) -> EIO across all interfaces.
	src.setState(nil, enginehost.Status{State: enginehost.StateBackoff})
	_, _, err = e.OpenRead(ctx, NodeRef{Ino: 20})
	wantErr(t, "OpenRead down", err, syscall.EIO)
	wantErr(t, "Prefetch down", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 10), syscall.EIO)
	_, err = e.Control(ctx, ControlMeta, controlHeader(jfsMsgPinCache, 0), 8, nil)
	wantErr(t, "Control down", err, syscall.EIO)
	_, err = e.Stat(ctx, NodeRef{Ino: 1})
	wantErr(t, "Stat down", err, syscall.EIO)
	_, err = e.ReadDir(ctx, NodeRef{Ino: 1}, false, 0, 10, 0, "")
	wantErr(t, "ReadDir down", err, syscall.EIO)
	_, err = e.Readlink(ctx, NodeRef{Ino: 30})
	wantErr(t, "Readlink down", err, syscall.EIO)
	_, err = e.StatFS(ctx)
	wantErr(t, "StatFS down", err, syscall.EIO)
	wantErr(t, "Unlink down", e.Unlink(ctx, NodeRef{Ino: 1}, "x"), syscall.EIO)

	// Closed -> os.ErrClosed across all interfaces.
	_ = e.Close()
	_, _, err = e.OpenRead(ctx, NodeRef{Ino: 20})
	wantErr(t, "OpenRead closed", err, os.ErrClosed)
	wantErr(t, "Prefetch closed", e.Prefetch(ctx, NodeRef{Ino: 20}, 0, 10), os.ErrClosed)
	_, err = e.Control(ctx, ControlMeta, controlHeader(jfsMsgPinCache, 0), 8, nil)
	wantErr(t, "Control closed", err, os.ErrClosed)
	_, err = e.Stat(ctx, NodeRef{Ino: 1})
	wantErr(t, "Stat closed", err, os.ErrClosed)
	_, err = e.Lookup(ctx, NodeRef{Ino: 1}, ".")
	wantErr(t, "Lookup('.') closed", err, os.ErrClosed)
	_, err = e.StatFS(ctx)
	wantErr(t, "StatFS closed", err, os.ErrClosed)
	_, err = e.Mkdir(ctx, NodeRef{Ino: 1}, "d", 0o755)
	wantErr(t, "Mkdir closed", err, os.ErrClosed)
}

// ---- Live jmengine.Server helper + end-to-end test -------------------------

type dLiveEngine struct {
	*wLiveEngine
}

func newDLiveEngine() *dLiveEngine { return &dLiveEngine{wLiveEngine: newWLiveEngine()} }

func (e *dLiveEngine) VolumeID() string  { return "direct-vol-uuid" }
func (e *dLiveEngine) SessionID() uint64 { return 4242 }

func (e *dLiveEngine) Lookup(_ context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.nodes[parent]
	if p == nil {
		return wire.Attr{}, syscall.ENOENT
	}
	if p.attr.Type != 2 {
		return wire.Attr{}, syscall.ENOTDIR
	}
	ino, ok := p.children[string(name)]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	return e.attrOf(e.nodes[ino]), 0
}

func (e *dLiveEngine) ReadDir(_ context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, _ uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.nodes[ino]
	if p == nil {
		return wire.ReadDirReply{}, syscall.ENOENT
	}
	if p.attr.Type != 2 {
		return wire.ReadDirReply{}, syscall.ENOTDIR
	}
	names := make([]string, 0, len(p.children))
	for k := range p.children {
		names = append(names, k)
	}
	sort.Strings(names)
	start := len(names)
	if len(afterName) > 0 {
		start = sort.Search(len(names), func(i int) bool { return names[i] > string(afterName) })
	} else if offset < uint64(len(names)) {
		start = int(offset)
	}
	limit := int(maxEntries)
	if limit <= 0 {
		limit = len(names)
	}
	end := min(len(names), start+limit)
	out := make([]wire.ReadDirEntry, 0, end-start)
	for _, nm := range names[start:end] {
		n := e.nodes[p.children[nm]]
		ent := wire.ReadDirEntry{Name: []byte(nm), Ino: n.attr.Inode, Type: n.attr.Type}
		if plus {
			a := e.attrOf(n)
			ent.Attr = &a
		}
		out = append(out, ent)
	}
	return wire.ReadDirReply{Entries: out, NextOffset: uint64(end), CookieVerf: 0, EOF: end >= len(names)}, 0
}

func (e *dLiveEngine) Readlink(_ context.Context, ino uint64) ([]byte, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[ino]
	if n == nil {
		return nil, syscall.ENOENT
	}
	if n.attr.Type != 3 {
		return nil, syscall.EINVAL
	}
	return []byte(n.target), 0
}

func (e *dLiveEngine) StatFS(_ context.Context) (wire.StatFSReply, syscall.Errno) {
	return wire.StatFSReply{Total: 1 << 30, Avail: 512 << 20, IUsed: 7, IAvail: 99993}, 0
}

func init() {
	if os.Getenv("JM_NFS_DIRECT_HELPER") == "1" {
		os.Exit(dLiveHelper())
	}
}

func dLiveHelper() int {
	start := os.NewFile(3, "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(4, "listen"))
	if err != nil {
		return 6
	}
	ul := ln.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	var eb [8]byte
	_, _ = rand.Read(eb[:])
	srv := jmengine.New(jmengine.Config{
		Listener: ul, Token: token, Engine: newDLiveEngine(), Version: "test-direct",
		Epoch: binary.BigEndian.Uint64(eb[:]) | 1,
	})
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

func TestDirectEngineLiveServer(t *testing.T) {
	sockBase, err := os.MkdirTemp("/tmp", "jmh-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockBase) })

	sup, err := enginehost.StartDirect(enginehost.Config{
		Bin:           os.Args[0],
		Args:          []string{"jm-engine", "redis://fake/1"},
		Env:           []string{"JM_NFS_DIRECT_HELPER=1", "PATH=" + os.Getenv("PATH")},
		SocketBase:    sockBase,
		ExpectVersion: "test-direct",
		StartTimeout:  15 * time.Second,
		PingInterval:  100 * time.Millisecond,
		PingTimeout:   500 * time.Millisecond,
		Backoff:       []time.Duration{50 * time.Millisecond, 100 * time.Millisecond},
		StopBound:     2 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartDirect: %v", err)
	}
	t.Cleanup(func() { sup.Stop() })

	e := NewDirectEngine(sup)
	t.Cleanup(func() { _ = e.Close() })

	epochCh := make(chan uint64, 16)
	e.OnEpochChange(func(ep uint64) { epochCh <- ep })

	wctx, wcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer wcancel()
	st1, err := sup.WaitReady(wctx)
	if err != nil {
		t.Fatalf("WaitReady: %v", err)
	}

	ctx := context.Background()
	caps := e.Caps()
	if caps.UsesFUSE || !caps.SupportsDirectPrefetch || !caps.SupportsControlRPC || !caps.SupportsMetaRPC || !caps.SupportsWriteRPC || caps.ReadLaneWidth != 32 {
		t.Fatalf("Caps = %+v", caps)
	}
	id1, err := e.Identity(ctx)
	if err != nil || id1.VolumeID != "direct-vol-uuid" || id1.SessionID != 4242 || id1.Dev != 0 || id1.MountGen < 1 {
		t.Fatalf("Identity = %+v, %v", id1, err)
	}

	// Root Stat & Mkdir (using RelPath with Ino==0 -> zero FUSE).
	rootAttr, err := e.Stat(ctx, NodeRef{RelPath: ""})
	if err != nil || rootAttr.Ino != 1 || !rootAttr.Mode.IsDir() {
		t.Fatalf("Stat root = %+v, %v", rootAttr, err)
	}
	dirAttr, err := e.Mkdir(ctx, NodeRef{}, "proj", 0o755)
	if err != nil || !dirAttr.Mode.IsDir() || dirAttr.Ino == 0 {
		t.Fatalf("Mkdir = %+v, %v", dirAttr, err)
	}
	if lu, err := e.Lookup(ctx, NodeRef{Ino: 1}, "proj"); err != nil || lu.Ino != dirAttr.Ino {
		t.Fatalf("Lookup proj = %+v, %v", lu, err)
	}
	if dot, err := e.Lookup(ctx, NodeRef{RelPath: "proj"}, "."); err != nil || dot.Ino != dirAttr.Ino {
		t.Fatalf("Lookup('.') = %+v, %v", dot, err)
	}

	// Create, multi-chunk WriteAt, Sync, Stat, Close.
	wh, fa, err := e.Create(ctx, NodeRef{RelPath: "proj"}, "alpha", 0o644, wire.CreateFlagExcl)
	if err != nil || wh.Ino() != fa.Ino || wh.Epoch() != id1.MountGen {
		t.Fatalf("Create = %v, %+v, %v", wh, fa, err)
	}
	payload := make([]byte, wire.MaxWriteChunk+4097)
	for i := range payload {
		payload[i] = byte(i*13 + i>>9)
	}
	if n, err := wh.WriteAt(ctx, payload, 0); n != len(payload) || err != nil {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if err := wh.Sync(ctx, true); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := wh.Close(); err != nil {
		t.Fatalf("WriteHandle.Close: %v", err)
	}

	// OpenRead by RelPath (Ino==0) + ReadAt + Prefetch.
	rh, ra, err := e.OpenRead(ctx, NodeRef{RelPath: "proj/alpha"})
	if err != nil || ra.Size != int64(len(payload)) || rh.Epoch() != id1.MountGen {
		t.Fatalf("OpenRead = %v, %+v, %v", rh, ra, err)
	}
	got := make([]byte, len(payload))
	if n, err := rh.ReadAt(ctx, got, 0); n != len(payload) || (err != nil && !errors.Is(err, io.EOF)) || !bytes.Equal(got, payload) {
		t.Fatalf("ReadAt = %d, %v", n, err)
	}
	if err := rh.Close(); err != nil {
		t.Fatalf("ReadHandle.Close: %v", err)
	}
	if err := e.Prefetch(ctx, NodeRef{RelPath: "proj/alpha"}, 0, int64(len(payload))); err != nil {
		t.Fatalf("Prefetch: %v", err)
	}

	// Create second file, Symlink, Readlink, Link, ReadDir (plus=true & AfterName).
	wh2, _, err := e.Create(ctx, NodeRef{Ino: dirAttr.Ino}, "beta", 0o644, 0)
	if err != nil {
		t.Fatalf("Create beta: %v", err)
	}
	_ = wh2.Close()
	sl, err := e.Symlink(ctx, NodeRef{Ino: dirAttr.Ino}, "sym", "alpha")
	if err != nil || sl.Mode&fs.ModeSymlink == 0 {
		t.Fatalf("Symlink = %+v, %v", sl, err)
	}
	if tgt, err := e.Readlink(ctx, NodeRef{RelPath: "proj/sym"}); err != nil || tgt != "alpha" {
		t.Fatalf("Readlink = %q, %v", tgt, err)
	}
	if _, err := e.Lookup(ctx, NodeRef{RelPath: "proj/sym"}, "."); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("Lookup('.') on symlink = %v, want ENOTDIR", err)
	}
	hl, err := e.Link(ctx, NodeRef{Ino: fa.Ino}, NodeRef{Ino: dirAttr.Ino}, "gamma")
	if err != nil || hl.Ino != fa.Ino || hl.Nlink != 2 {
		t.Fatalf("Link = %+v, %v", hl, err)
	}

	page1, err := e.ReadDir(ctx, NodeRef{RelPath: "proj"}, true, 0, 2, 0, "")
	if err != nil || len(page1.Entries) != 2 || page1.EOF || page1.Entries[0].Name != "alpha" || page1.Entries[0].Attr == nil || page1.Entries[1].Name != "beta" {
		t.Fatalf("ReadDir page1 = %+v, %v", page1, err)
	}
	page2, err := e.ReadDir(ctx, NodeRef{Ino: dirAttr.Ino}, true, 0, 10, 0, page1.Entries[1].Name)
	if err != nil || !page2.EOF || len(page2.Entries) != 2 || page2.Entries[0].Name != "gamma" || page2.Entries[1].Name != "sym" {
		t.Fatalf("ReadDir page2 = %+v, %v", page2, err)
	}

	// SetAttr, Rename, Unlink, Rmdir, StatFS, Control (1104 bulk & 1106).
	mt := time.Unix(1_700_000_000, 123)
	sa, err := e.SetAttr(ctx, NodeRef{Ino: fa.Ino}, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize | wire.SetAttrMtime, Mode: 0o100600, Size: 5, Mtime: mt})
	if err != nil || sa.Mode.Perm() != 0o600 || sa.Size != 5 || !sa.Mtime.Equal(mt) {
		t.Fatalf("SetAttr = %+v, %v", sa, err)
	}
	if err := e.Rename(ctx, NodeRef{Ino: dirAttr.Ino}, "gamma", NodeRef{Ino: 1}, "moved", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := e.Rename(ctx, NodeRef{Ino: dirAttr.Ino}, "beta", NodeRef{Ino: 1}, "moved", wire.RenameFlagNoReplace); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("Rename NOREPLACE = %v, want EEXIST", err)
	}
	if err := e.Rmdir(ctx, NodeRef{Ino: 1}, "proj"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir non-empty = %v, want ENOTEMPTY", err)
	}
	for _, nm := range []string{"alpha", "beta", "sym"} {
		if err := e.Unlink(ctx, NodeRef{Ino: dirAttr.Ino}, nm); err != nil {
			t.Fatalf("Unlink %s: %v", nm, err)
		}
	}
	if err := e.Rmdir(ctx, NodeRef{Ino: 1}, "proj"); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}
	if err := e.Unlink(ctx, NodeRef{Ino: 1}, "moved"); err != nil {
		t.Fatalf("Unlink moved: %v", err)
	}
	sfs, err := e.StatFS(ctx)
	if err != nil || sfs.Total != 1<<30 || sfs.Avail != 512<<20 {
		t.Fatalf("StatFS = %+v, %v", sfs, err)
	}
	// Control 1106 (control lane) and 1104 (bulk lane > 64 KiB, valid JMCreateFiles framing).
	if rep, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgLinkPolicy, 4), 1, 2, 3, 4), 8, nil); err != nil || len(rep) == 0 {
		t.Fatalf("Control 1106 = %v, %v", rep, err)
	}
	bName, bData := "bulk", bytes.Repeat([]byte{9}, 80<<10)
	bulkBody := binary.BigEndian.AppendUint16(nil, 1)
	bulkBody = binary.BigEndian.AppendUint64(bulkBody, 1)     // parent
	bulkBody = binary.BigEndian.AppendUint64(bulkBody, 0)     // no reserved inode
	bulkBody = binary.BigEndian.AppendUint16(bulkBody, 0o644) // mode
	bulkBody = binary.BigEndian.AppendUint16(bulkBody, 0)     // umask
	bulkBody = binary.BigEndian.AppendUint64(bulkBody, 1_700_000_000)
	bulkBody = binary.BigEndian.AppendUint32(bulkBody, 0)
	bulkBody = append(append(bulkBody, byte(len(bName))), bName...)
	bulkBody = binary.BigEndian.AppendUint32(bulkBody, uint32(len(bData)))
	bulkBody = append(bulkBody, bData...)
	if rep, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgCreateFiles, len(bulkBody)), bulkBody...), 8, nil); err != nil || len(rep) != 2 || rep[1] != 1 {
		t.Fatalf("Control 1104 = %v, %v", rep, err)
	}

	// Kill helper -> supervisor retires (epoch bump) and restarts (second epoch bump).
	// Drain any initial epoch notifications first.
	for len(epochCh) > 0 {
		<-epochCh
	}
	_ = syscall.Kill(st1.PID, syscall.SIGKILL)
	var bumps []uint64
	deadline := time.After(15 * time.Second)
	for len(bumps) < 2 {
		select {
		case ep := <-epochCh:
			bumps = append(bumps, ep)
		case <-deadline:
			t.Fatalf("timed out waiting for retire+restart epoch bumps; got %v", bumps)
		}
	}
	if bumps[1] <= bumps[0] || bumps[0] <= id1.MountGen {
		t.Fatalf("non-monotonic bumps %v after MountGen=%d", bumps, id1.MountGen)
	}
	wctx2, wcancel2 := context.WithTimeout(context.Background(), 15*time.Second)
	defer wcancel2()
	st2, err := sup.WaitReady(wctx2)
	if err != nil || st2.PID == st1.PID {
		t.Fatalf("restarted helper: st2=%+v err=%v (st1=%+v)", st2, err, st1)
	}
	id2, err := e.Identity(ctx)
	if err != nil || id2.MountGen <= id1.MountGen {
		t.Fatalf("Identity after restart = %+v, %v (before %+v)", id2, err, id1)
	}
	if _, err := e.StatFS(ctx); err != nil {
		t.Fatalf("StatFS after restart: %v", err)
	}

	// Close DirectEngine does NOT stop the caller-owned Supervisor.
	if err := e.Close(); err != nil {
		t.Fatalf("DirectEngine.Close: %v", err)
	}
	if _, err := e.StatFS(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("StatFS after Close = %v, want ErrClosed", err)
	}
	if sup.Status().State != enginehost.StateReady {
		t.Fatalf("Supervisor stopped by DirectEngine.Close: %+v", sup.Status())
	}
}
