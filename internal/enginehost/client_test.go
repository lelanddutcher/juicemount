package enginehost

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

const readFileSize = 3<<20 + 4097

// fileByte is the content of the fake files: it depends on the inode and the
// offset, so a misplaced or reused buffer shows.
func fileByte(ino, off uint64) byte { return byte(ino*31 + off*7 + off>>13) }

// readEngine is a fake engine with the step-2 read backend.
type readEngine struct {
	fakeEngine
	mu          sync.Mutex
	next        uint64
	handles     map[uint64]uint64 // handle -> inode
	blockIno    uint64            // reads of it wait for ctx to end
	eioIno      uint64            // reads past 1 MiB fail with EIO
	entered     chan struct{}     // a blocking read began
	cancelled   chan struct{}     // a blocked read saw its ctx end
	prefetchGo  chan struct{}     // non-nil: prefetch waits for it to close
	prefetchLog []wire.PrefetchArgs
}

func newReadEngine() *readEngine {
	return &readEngine{handles: map[uint64]uint64{}, entered: make(chan struct{}, 16), cancelled: make(chan struct{}, 16)}
}

func (e *readEngine) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	if ino == 404 {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.next++
	e.handles[e.next] = ino
	return e.next, wire.Attr{Inode: ino, Size: readFileSize, Mode: 0o444}, 0
}

func (e *readEngine) Read(ctx context.Context, ino, fh uint64, buf []byte, off uint64) (int, syscall.Errno) {
	if ino == e.blockIno {
		e.entered <- struct{}{}
		<-ctx.Done()
		e.cancelled <- struct{}{}
		return 0, syscall.ETIMEDOUT
	}
	if ino == e.eioIno && off+uint64(len(buf)) > 1<<20 {
		return 0, syscall.EIO
	}
	if off >= readFileSize {
		return 0, 0
	}
	n := min(uint64(len(buf)), readFileSize-off)
	for i := uint64(0); i < n; i++ {
		buf[i] = fileByte(ino, off+i)
	}
	return int(n), 0
}

func (e *readEngine) Release(ino, fh uint64) {
	e.mu.Lock()
	delete(e.handles, fh)
	e.mu.Unlock()
}

func (e *readEngine) Prefetch(ctx context.Context, ino, off uint64, length uint32) syscall.Errno {
	e.mu.Lock()
	e.prefetchLog = append(e.prefetchLog, wire.PrefetchArgs{Inode: ino, Offset: off, Length: length})
	gate := e.prefetchGo
	e.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return syscall.ETIMEDOUT
		}
	}
	return 0
}

// primeClient makes a client of a server at sock the way the supervisor and
// the door do: a hello first, whose protocol version the client records.
func primeClient(t *testing.T, sock string, token []byte, limits map[wire.Class]int) *Client {
	t.Helper()
	conn, h, err := dialHello(sock, token, wire.ProtoMajor, time.Now().Add(5*time.Second))
	if err != nil {
		t.Fatalf("hello: %v", err)
	}
	cl := newClientWithLimits(sock, token, limits)
	cl.noteHello(h)
	cl.put(wire.ClassCtl, conn)
	t.Cleanup(cl.Close)
	return cl
}

// startReadServer serves eng in this process with a real jmengine.Server.
// minor < 0 is the build's own protocol version.
func startReadServer(t *testing.T, eng jmengine.Engine, minor int, limits map[wire.Class]int) (*Client, *jmengine.Server) {
	t.Helper()
	sock := filepath.Join(shortTestSocketBase(t), "s")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	token := make([]byte, 32)
	_, _ = rand.Read(token)
	cfg := jmengine.Config{Listener: ln, Token: token, Engine: eng, Version: "test", Epoch: 5,
		AllowPeer: func(uid, pid int) bool { return uid == os.Getuid() }}
	if minor >= 0 {
		cfg.ProtoMajor, cfg.ProtoMinor = wire.ProtoMajor, minor
	}
	srv := jmengine.New(cfg)
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() { srv.Close(2 * time.Second) })
	return primeClient(t, sock, token, limits), srv
}

// spy is a bare server that records every request and answers by handle.
type spy struct {
	mu     sync.Mutex
	reqs   []wire.Request
	handle func(wire.Request) wire.Reply
}

func (s *spy) requests() []wire.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]wire.Request(nil), s.reqs...)
}

var writeOps = func() (names []string) {
	for _, op := range jmengine.WriteOps {
		names = append(names, op.String())
	}
	return names
}()

func startSpy(t *testing.T, handle func(wire.Request) wire.Reply) (*Client, *spy) {
	t.Helper()
	sock := filepath.Join(shortTestSocketBase(t), "s")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	s := &spy{handle: handle}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if _, err := wire.ReadRequest(c); err != nil {
					return
				}
				hello, _ := json.Marshal(wire.HelloReply{ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor, Epoch: 1, Ops: writeOps})
				if wire.WriteReply(c, wire.Reply{Body: hello}) != nil {
					return
				}
				for {
					req, err := wire.ReadRequest(c)
					if err != nil {
						return
					}
					s.mu.Lock()
					s.reqs = append(s.reqs, req)
					s.mu.Unlock()
					if wire.WriteReply(c, s.handle(req)) != nil {
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return primeClient(t, sock, []byte("unchecked"), nil), s
}

func serverRequests(t *testing.T, cl *Client, op wire.Op) uint64 {
	t.Helper()
	st, err := cl.Stats(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return st.Requests[op.String()]
}

func TestClientOpenReadReleaseRoundTrip(t *testing.T) {
	cl, _ := startReadServer(t, newReadEngine(), -1, nil)
	ctx := context.Background()
	fh, attr, err := cl.Open(ctx, 7, syscall.O_RDONLY)
	if err != nil || fh == 0 || attr.Inode != 7 || attr.Size != readFileSize {
		t.Fatalf("Open = %d, %+v, %v", fh, attr, err)
	}
	// Exact bytes at an unaligned offset, straight into dst.
	dst := make([]byte, 1<<20)
	n, err := cl.ReadInto(ctx, 7, fh, 12345, dst)
	if err != nil || n != len(dst) {
		t.Fatalf("ReadInto = %d, %v", n, err)
	}
	for i := range dst {
		if dst[i] != fileByte(7, 12345+uint64(i)) {
			t.Fatalf("byte %d = %d, want %d", i, dst[i], fileByte(7, 12345+uint64(i)))
		}
	}
	// A short read is the end of the file, not an error.
	n, err = cl.ReadInto(ctx, 7, fh, readFileSize-100, make([]byte, 4096))
	if err != nil || n != 100 {
		t.Fatalf("short read = %d, %v; want 100, nil", n, err)
	}
	if n, err = cl.ReadInto(ctx, 7, fh, readFileSize+10, make([]byte, 64)); err != nil || n != 0 {
		t.Fatalf("read past the end = %d, %v; want 0, nil", n, err)
	}
	if err := cl.Release(ctx, 7, fh); err != nil {
		t.Fatalf("Release: %v", err)
	}
	// A released handle is refused, exactly as the errno the helper sent.
	if err := cl.Release(ctx, 7, fh); err != syscall.EBADF {
		t.Fatalf("second Release = %v, want EBADF", err)
	}
	if _, err := cl.ReadInto(ctx, 7, fh, 0, make([]byte, 8)); err != syscall.EBADF {
		t.Fatalf("read of a released handle = %v, want EBADF", err)
	}
	if _, _, err := cl.Open(ctx, 404, syscall.O_RDONLY); err != syscall.ENOENT {
		t.Fatalf("Open of a missing inode = %v, want ENOENT", err)
	}
	if _, _, err := cl.Open(ctx, 7, wire.OpenFlagWrite); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("write open = %v, want EROFS", err)
	}
	if _, _, err := cl.Open(ctx, 7, syscall.O_RDWR); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("OS O_RDWR open = %v, want EINVAL", err)
	}
}

func TestClientReadIntoBounds(t *testing.T) {
	cl, _ := startReadServer(t, newReadEngine(), -1, nil)
	ctx := context.Background()
	fh, _, err := cl.Open(ctx, 7, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	before := serverRequests(t, cl, wire.OpRead)
	if n, err := cl.ReadInto(ctx, 7, fh, 0, nil); n != 0 || err != nil {
		t.Fatalf("empty dst = %d, %v; want 0, nil", n, err)
	}
	if n, err := cl.ReadInto(ctx, 7, fh, 0, make([]byte, wire.MaxReadLength+1)); n != 0 || err != syscall.EINVAL {
		t.Fatalf("dst over MaxReadLength = %d, %v; want 0, EINVAL", n, err)
	}
	if _, err := cl.ReadInto(ctx, 7, fh, math.MaxUint64-5, make([]byte, 10)); err != syscall.EINVAL {
		t.Fatalf("offset overflow = %v, want EINVAL", err)
	}
	if got := serverRequests(t, cl, wire.OpRead); got != before {
		t.Fatalf("those calls made %d read requests, want none", got-before)
	}
	// Exactly MaxReadLength is allowed.
	if n, err := cl.ReadInto(ctx, 7, fh, 0, make([]byte, wire.MaxReadLength)); err != nil || n != readFileSize {
		t.Fatalf("MaxReadLength read = %d, %v; want %d, nil", n, err, readFileSize)
	}
}

func TestClientReadIntoMidReadEIO(t *testing.T) {
	eng := newReadEngine()
	eng.eioIno = 9
	cl, _ := startReadServer(t, eng, -1, nil)
	ctx := context.Background()
	fh, _, err := cl.Open(ctx, 9, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := cl.ReadInto(ctx, 9, fh, 0, make([]byte, 512<<10)); err != nil || n != 512<<10 {
		t.Fatalf("early read = %d, %v", n, err)
	}
	// An error is never a short success: the caller would take it for the EOF.
	if n, err := cl.ReadInto(ctx, 9, fh, 768<<10, make([]byte, 512<<10)); n != 0 || err != syscall.EIO {
		t.Fatalf("read across the bad range = %d, %v; want 0, EIO", n, err)
	}
	if n, err := cl.ReadInto(ctx, 9, fh, 0, make([]byte, 4096)); err != nil || n != 4096 {
		t.Fatalf("the lane is unusable after an errno: %d, %v", n, err)
	}
}

func TestClientReadIntoCancelClosesSocket(t *testing.T) {
	eng := newReadEngine()
	eng.blockIno = 11
	cl, _ := startReadServer(t, eng, -1, nil)
	bg := context.Background()
	fh, _, err := cl.Open(bg, 11, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	good, _, err := cl.Open(bg, 7, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	res := make(chan error, 1)
	go func() {
		n, err := cl.ReadInto(ctx, 11, fh, 0, make([]byte, 4096))
		if n != 0 && err != nil {
			err = errors.New("bytes with an error")
		}
		res <- err
	}()
	select {
	case <-eng.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the read never reached the engine")
	}
	cancel()
	select {
	case err := <-res:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled read = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ReadInto did not return after cancel")
	}
	// The socket was closed, so the helper cancelled its blocked call.
	select {
	case <-eng.cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("the helper's read was not cancelled by the closed socket")
	}
	if n, err := cl.ReadInto(bg, 7, good, 0, make([]byte, 4096)); err != nil || n != 4096 {
		t.Fatalf("read after a cancel = %d, %v", n, err)
	}
	// A deadline is the same cancel: the client's own timer or the helper's
	// answer to the deadline it was sent, whichever comes first.
	dctx, dcancel := context.WithTimeout(bg, 150*time.Millisecond)
	defer dcancel()
	start := time.Now()
	if _, err := cl.ReadInto(dctx, 11, fh, 0, make([]byte, 4096)); !(errors.Is(err, context.DeadlineExceeded) || err == syscall.ETIMEDOUT) || time.Since(start) > 3*time.Second {
		t.Fatalf("read past its deadline = %v after %s", err, time.Since(start))
	}
	// A ctx already over makes no request at all.
	before := serverRequests(t, cl, wire.OpRead)
	if _, err := cl.ReadInto(ctx, 7, good, 0, make([]byte, 8)); !errors.Is(err, context.Canceled) {
		t.Fatalf("read with a cancelled ctx = %v", err)
	}
	if serverRequests(t, cl, wire.OpRead) != before {
		t.Fatal("a cancelled ctx still sent a request")
	}
}

func TestClientReadLaneFullIsEBUSY(t *testing.T) {
	eng := newReadEngine()
	eng.blockIno = 11
	cl, _ := startReadServer(t, eng, -1, map[wire.Class]int{wire.ClassRead: 1})
	bg := context.Background()
	fh, _, _ := cl.Open(bg, 11, syscall.O_RDONLY)
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { _, _ = cl.ReadInto(ctx, 11, fh, 0, make([]byte, 64)); close(done) }()
	<-eng.entered
	if _, err := cl.ReadInto(bg, 11, fh, 0, make([]byte, 64)); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("second read on a full lane = %v, want EBUSY", err)
	}
	cancel()
	<-done
}

// EBUSY of a rename has two meanings: another file has the name, or there was no place for
// the call. Only the second one may be sent again.
func TestClientTellsTheTwoKindsOfBusyApart(t *testing.T) {
	var flags uint16
	cl, _ := startSpy(t, func(wire.Request) wire.Reply { return wire.Reply{Status: uint32(syscall.EBUSY), Flags: flags} })
	rename := func() error { return cl.Rename(context.Background(), 1, "a", 1, "b", 0) }
	if err := rename(); !errors.Is(err, syscall.EBUSY) || errors.Is(err, ErrNoPlace) {
		t.Errorf("another file has the name: %v", err)
	}
	flags = wire.ReplyFlagNoPlace
	if err := rename(); !errors.Is(err, ErrNoPlace) {
		t.Errorf("no place in the helper: %v", err)
	}
}

func TestClientPrefetchWireAndBounds(t *testing.T) {
	cl, sp := startSpy(t, func(wire.Request) wire.Reply { return wire.Reply{} })
	ctx := context.Background()
	if err := cl.Prefetch(ctx, 7, 1<<20, 8<<20); err != nil {
		t.Fatalf("Prefetch: %v", err)
	}
	reqs := sp.requests()
	if len(reqs) != 1 || reqs[0].Op != wire.OpPrefetch || reqs[0].Class != wire.ClassBulk || len(reqs[0].Body) != wire.PrefetchArgsLen {
		t.Fatalf("prefetch request = %+v", reqs)
	}
	got, err := wire.DecodePrefetchArgs(reqs[0].Body)
	if err != nil || got != (wire.PrefetchArgs{Inode: 7, Offset: 1 << 20, Length: 8 << 20, Reserved: 0}) {
		t.Fatalf("prefetch args = %+v, %v", got, err)
	}
	// Zero length: nothing to warm, nothing sent. Bad ranges: EINVAL, nothing sent.
	if err := cl.Prefetch(ctx, 7, 0, 0); err != nil {
		t.Fatalf("zero length = %v", err)
	}
	if err := cl.Prefetch(ctx, 7, 0, wire.MaxPrefetchLength+1); err != syscall.EINVAL {
		t.Fatalf("over MaxPrefetchLength = %v, want EINVAL", err)
	}
	if err := cl.Prefetch(ctx, 7, math.MaxUint64-10, 100); err != syscall.EINVAL {
		t.Fatalf("offset overflow = %v, want EINVAL", err)
	}
	if err := cl.Prefetch(ctx, 7, math.MaxUint64-100, 100); err != nil {
		t.Fatalf("a range ending exactly at 2^64 is fine: %v", err)
	}
	if n := len(sp.requests()); n != 2 {
		t.Fatalf("%d requests reached the server, want 2", n)
	}
}

func TestClientReadWireAndOversizeReply(t *testing.T) {
	var oversize bool
	cl, sp := startSpy(t, func(req wire.Request) wire.Reply {
		if req.Op != wire.OpRead {
			return wire.Reply{Status: uint32(syscall.ENOSYS)}
		}
		a, _ := wire.DecodeReadArgs(req.Body)
		n := int(a.Length)
		if oversize {
			n++
		}
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(a.Offset) + byte(i)
		}
		return wire.Reply{Body: b}
	})
	ctx := context.Background()
	dst := make([]byte, 100)
	if n, err := cl.ReadInto(ctx, 3, 4, 5, dst); err != nil || n != 100 || dst[0] != 5 || dst[99] != 104 {
		t.Fatalf("ReadInto = %d, %v, %v", n, err, dst[:2])
	}
	r := sp.requests()[0]
	args, err := wire.DecodeReadArgs(r.Body)
	if r.Class != wire.ClassRead || len(r.Body) != wire.ReadArgsLen || err != nil || args != (wire.ReadArgs{Inode: 3, Handle: 4, Offset: 5, Length: 100}) {
		t.Fatalf("read request = %+v (%+v, %v)", r, args, err)
	}
	// A body longer than dst is a protocol error that costs the connection.
	oversize = true
	if _, err := cl.ReadInto(ctx, 3, 4, 5, dst); !errors.Is(err, wire.ErrTooLarge) {
		t.Fatalf("oversize reply = %v, want ErrTooLarge", err)
	}
	oversize = false
	if n, err := cl.ReadInto(ctx, 3, 4, 5, dst); err != nil || n != 100 {
		t.Fatalf("read after an oversize reply = %d, %v", n, err)
	}
}

func TestClientPrefetchDoesNotStarveReads(t *testing.T) {
	eng := newReadEngine()
	eng.prefetchGo = make(chan struct{})
	cl, _ := startReadServer(t, eng, -1, nil)
	bg := context.Background()
	fh, _, err := cl.Open(bg, 7, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	lim := DefaultClassLimits()[wire.ClassBulk]
	var wg sync.WaitGroup
	errs := make(chan error, lim)
	for i := 0; i < lim; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- cl.Prefetch(bg, 7, uint64(i)<<22, 4<<20) }()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		eng.mu.Lock()
		n := len(eng.prefetchLog)
		eng.mu.Unlock()
		if n == lim {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d prefetches reached the engine", n, lim)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The bulk lane is full: one more fails at once, and demand reads are not slowed.
	if err := cl.Prefetch(bg, 7, 1<<30, 4<<20); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("prefetch on a full bulk lane = %v, want EBUSY", err)
	}
	start := time.Now()
	for i := 0; i < 20; i++ {
		if n, err := cl.ReadInto(bg, 7, fh, uint64(i)*4096, make([]byte, 4096)); err != nil || n != 4096 {
			t.Fatalf("read %d beside saturated prefetch = %d, %v", i, n, err)
		}
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("20 reads took %s beside saturated prefetch", d)
	}
	close(eng.prefetchGo)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("prefetch: %v", err)
		}
	}
	if got := serverRequests(t, cl, wire.OpPrefetch); got != uint64(lim) {
		t.Fatalf("server saw %d prefetches, want %d", got, lim)
	}
}

func TestClientProtoMinorZeroHasNoReads(t *testing.T) {
	cl, _ := startReadServer(t, newReadEngine(), 0, nil)
	if cl.SupportsReads() {
		t.Fatal("a 1.0 peer reported as supporting reads")
	}
	ctx := context.Background()
	if _, _, err := cl.Open(ctx, 7, syscall.O_RDONLY); err != syscall.ENOSYS {
		t.Fatalf("Open on 1.0 = %v, want ENOSYS", err)
	}
	if _, err := cl.ReadInto(ctx, 7, 1, 0, make([]byte, 8)); err != syscall.ENOSYS {
		t.Fatalf("ReadInto on 1.0 = %v, want ENOSYS", err)
	}
	if err := cl.Release(ctx, 7, 1); err != syscall.ENOSYS {
		t.Fatalf("Release on 1.0 = %v, want ENOSYS", err)
	}
	if err := cl.Prefetch(ctx, 7, 0, 4096); err != syscall.ENOSYS {
		t.Fatalf("Prefetch on 1.0 = %v, want ENOSYS", err)
	}
	if _, err := cl.Ping(time.Second); err != nil {
		t.Fatalf("health still works on 1.0: %v", err)
	}
	cur, _ := startReadServer(t, newReadEngine(), -1, nil)
	if !cur.SupportsReads() {
		t.Fatal("a 1.1 peer reported as not supporting reads")
	}
	if (&Client{}).SupportsReads() {
		t.Fatal("a client that has seen no hello supports reads")
	}
}

func TestClientEpochHandleRefusedAfterRestart(t *testing.T) {
	// A handle names one helper; another helper (a remount) refuses it.
	a, _ := startReadServer(t, newReadEngine(), -1, nil)
	b, _ := startReadServer(t, newReadEngine(), -1, nil)
	fh, _, err := a.Open(context.Background(), 7, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.ReadInto(context.Background(), 7, fh, 0, make([]byte, 8)); err != syscall.EBADF {
		t.Fatalf("handle of another epoch = %v, want EBADF", err)
	}
}

type controlEngine struct {
	*readEngine
	blockCtl  bool
	ctlEnter  chan struct{}
	ctlCancel chan struct{}
}

func (e *controlEngine) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	if e.blockCtl {
		select {
		case e.ctlEnter <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case e.ctlCancel <- struct{}{}:
		default:
		}
		return nil, syscall.ETIMEDOUT
	}
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out, cmd)
	copy(out[4:], payload)
	return out, 0
}

func TestClientControlRoundTripAndCapabilities(t *testing.T) {
	ctx := context.Background()

	// ProtoMinor 1 or ProtoMinor 2 without ControlBackend -> SupportsControl is false, Control returns ENOSYS.
	for _, minor := range []int{0, 1, -1} {
		cl, _ := startReadServer(t, newReadEngine(), minor, nil)
		if cl.SupportsControl() {
			t.Fatalf("minor %d without ControlBackend reported SupportsControl=true", minor)
		}
		if _, err := cl.Control(ctx, 1106, []byte{1}); err != syscall.ENOSYS {
			t.Fatalf("minor %d Control = %v, want ENOSYS", minor, err)
		}
	}

	eng := &controlEngine{
		readEngine: newReadEngine(),
		ctlEnter:   make(chan struct{}, 4),
		ctlCancel:  make(chan struct{}, 4),
	}
	// Even if a server sets ProtoMinor=1 with ControlBackend, SupportsControl requires ProtoMinor>=2.
	cl1, _ := startReadServer(t, eng, 1, nil)
	if cl1.SupportsControl() {
		t.Fatal("minor 1 server reported SupportsControl=true")
	}
	if _, err := cl1.Control(ctx, 1106, []byte{1}); err != syscall.ENOSYS {
		t.Fatalf("minor 1 Control = %v, want ENOSYS", err)
	}

	cl, _ := startReadServer(t, eng, -1, map[wire.Class]int{wire.ClassCtl: 1})
	if !cl.SupportsControl() {
		t.Fatal("expected SupportsControl=true for 1.2 ControlBackend")
	}
	for _, tc := range []struct {
		cmd     uint32
		payload []byte
	}{
		{1105, []byte{3, 0, 0, 0, 0, 0, 0, 0, 7}},
		{1106, []byte{1}},
		{1107, binary.BigEndian.AppendUint64([]byte{2}, 7)},
	} {
		got, err := cl.Control(ctx, tc.cmd, tc.payload)
		if err != nil {
			t.Fatalf("Control(%d): %v", tc.cmd, err)
		}
		want := wire.EncodeControl(tc.cmd, tc.payload)
		if !bytes.Equal(got, want) {
			t.Fatalf("Control(%d) = %x, want %x", tc.cmd, got, want)
		}
	}
	if _, err := cl.Control(ctx, 1104, []byte{1}); err != syscall.EPERM {
		t.Fatalf("disallowed Control = %v, want EPERM", err)
	}
	if _, err := cl.Control(ctx, 1106, make([]byte, wire.MaxRequestBody-3)); err != syscall.EINVAL {
		t.Fatalf("oversized Control = %v, want EINVAL", err)
	}

	// Context cancellation closes the socket, cancels the server call, and full lane returns EBUSY.
	eng.mu.Lock()
	eng.blockCtl = true
	eng.mu.Unlock()
	cctx, cancel := context.WithCancel(ctx)
	res := make(chan error, 1)
	go func() {
		_, err := cl.Control(cctx, 1106, []byte{1})
		res <- err
	}()
	<-eng.ctlEnter
	if _, err := cl.Control(ctx, 1106, []byte{1}); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("second Control on full ClassCtl lane = %v, want EBUSY", err)
	}
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Control = %v, want context.Canceled", err)
	}
	select {
	case <-eng.ctlCancel:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not see Control cancellation")
	}
}

func TestLevelControl(t *testing.T) {
	if LevelControl.String() != "control" {
		t.Fatalf("LevelControl.String() = %q", LevelControl.String())
	}
	if !(LevelFUSE < LevelShadow && LevelShadow < LevelReads && LevelReads < LevelControl) {
		t.Fatalf("unexpected level ordering: %d %d %d %d", LevelFUSE, LevelShadow, LevelReads, LevelControl)
	}
	if got, err := ParseLevelWithReads("control"); err == nil || got != LevelFUSE {
		t.Fatalf("ParseLevelWithReads accepted control: %v, %v", got, err)
	}
	for in, want := range map[string]Level{
		"":          LevelFUSE,
		"fuse":      LevelFUSE,
		"shadow":    LevelShadow,
		"reads":     LevelReads,
		" CONTROL ": LevelControl,
	} {
		if got, err := ParseLevelWithControl(in); err != nil || got != want {
			t.Fatalf("ParseLevelWithControl(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"meta", "writes", "direct", "bogus"} {
		got, err := ParseLevelWithControl(in)
		if err == nil || got != LevelFUSE || !strings.Contains(err.Error(), "control") {
			t.Fatalf("ParseLevelWithControl(%q) = %v, %v", in, got, err)
		}
	}
}

type metaEngine struct {
	*controlEngine
	blockMeta  bool
	metaEnter  chan struct{}
	metaCancel chan struct{}
}

func (e *metaEngine) waitMeta(ctx context.Context) syscall.Errno {
	if !e.blockMeta {
		return 0
	}
	select {
	case e.metaEnter <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case e.metaCancel <- struct{}{}:
	default:
	}
	return syscall.ETIMEDOUT
}

func (e *metaEngine) Lookup(ctx context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno) {
	if st := e.waitMeta(ctx); st != 0 {
		return wire.Attr{}, st
	}
	if string(name) == "missing" {
		return wire.Attr{}, syscall.ENOENT
	}
	return wire.Attr{Inode: parent + 100, Type: 1, Mode: 0o644, Size: 512}, 0
}

func (e *metaEngine) ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	if st := e.waitMeta(ctx); st != 0 {
		return wire.ReadDirReply{}, st
	}
	all := []wire.ReadDirEntry{
		{Name: []byte("a"), Ino: 10, Type: 1, Attr: &wire.Attr{Inode: 10, Size: 1}},
		{Name: []byte("caf\xe9"), Ino: 11, Type: 2, Attr: &wire.Attr{Inode: 11}},
	}
	if int(offset) >= len(all) {
		return wire.ReadDirReply{Entries: []wire.ReadDirEntry{}, NextOffset: offset, EOF: true}, 0
	}
	end := min(int(offset)+int(maxEntries), len(all))
	out := make([]wire.ReadDirEntry, 0, end-int(offset))
	for _, ent := range all[offset:end] {
		if !plus {
			ent.Attr = nil
		}
		out = append(out, ent)
	}
	return wire.ReadDirReply{Entries: out, NextOffset: uint64(end), CookieVerf: 1, EOF: end == len(all)}, 0
}

func (e *metaEngine) Readlink(ctx context.Context, ino uint64) ([]byte, syscall.Errno) {
	if st := e.waitMeta(ctx); st != 0 {
		return nil, st
	}
	if ino == 77 {
		return []byte("/target\xff"), 0
	}
	return nil, syscall.EINVAL
}

func (e *metaEngine) StatFS(ctx context.Context) (wire.StatFSReply, syscall.Errno) {
	if st := e.waitMeta(ctx); st != 0 {
		return wire.StatFSReply{}, st
	}
	return wire.StatFSReply{Total: 1 << 30, Avail: 1 << 29, IUsed: 10, IAvail: 1000}, 0
}

func TestClientMetaRoundTripAndCapabilities(t *testing.T) {
	// The app sends the helper as many reads as the helper works on at once: a
	// folder of small files on a far link needs them (nfs/far_line.go).
	if got, helper := DefaultClassLimits()[wire.ClassRead], jmengine.DefaultClassCaps()[wire.ClassRead]; got != helper || got != 96 {
		t.Fatalf("DefaultClassLimits()[ClassRead] = %d, want the helper's %d (96)", got, helper)
	}
	if got := DefaultClassLimits()[wire.ClassCtl]; got != 16 {
		t.Fatalf("DefaultClassLimits()[ClassCtl] = %d, want 16", got)
	}
	if got, helper := DefaultClassLimits()[wire.ClassRead], jmengine.DefaultClassCaps()[wire.ClassRead]; got != helper || got != 96 {
		t.Fatalf("DefaultClassLimits()[ClassRead] = %d, want the helper's %d (96)", got, helper)
	}
	if got, helper := DefaultClassLimits()[wire.ClassMeta], jmengine.DefaultClassCaps()[wire.ClassMeta]; got != helper || got != 64 {
		t.Fatalf("DefaultClassLimits()[ClassMeta] = %d, want the helper's %d (64)", got, helper)
	}
	if got := DefaultClassLimits()[wire.ClassBulk]; got != 12 {
		t.Fatalf("DefaultClassLimits()[ClassBulk] = %d, want 12", got)
	}
	ctx := context.Background()

	// Server without MetaBackend -> SupportsMeta is false and ops return ENOSYS.
	for _, minor := range []int{0, 1, 2, -1} {
		cl, _ := startReadServer(t, newReadEngine(), minor, nil)
		if cl.SupportsMeta() {
			t.Fatalf("minor %d without MetaBackend reported SupportsMeta=true", minor)
		}
		if _, err := cl.Lookup(ctx, 1, "a"); err != syscall.ENOSYS {
			t.Fatalf("minor %d Lookup = %v, want ENOSYS", minor, err)
		}
		if _, err := cl.ReadDir(ctx, 1, false, 0, 10, 0, nil); err != syscall.ENOSYS {
			t.Fatalf("minor %d ReadDir = %v, want ENOSYS", minor, err)
		}
		if _, err := cl.Readlink(ctx, 2); err != syscall.ENOSYS {
			t.Fatalf("minor %d Readlink = %v, want ENOSYS", minor, err)
		}
		if _, err := cl.StatFS(ctx); err != syscall.ENOSYS {
			t.Fatalf("minor %d StatFS = %v, want ENOSYS", minor, err)
		}
	}

	eng := &metaEngine{
		controlEngine: &controlEngine{readEngine: newReadEngine()},
		metaEnter:     make(chan struct{}, 4),
		metaCancel:    make(chan struct{}, 4),
	}
	// ProtoMinor=1 or ProtoMinor=2 with MetaBackend -> SupportsMeta must be false.
	for _, minor := range []int{1, 2} {
		clOld, _ := startReadServer(t, eng, minor, nil)
		if clOld.SupportsMeta() {
			t.Fatalf("minor %d server reported SupportsMeta=true", minor)
		}
		if _, err := clOld.Lookup(ctx, 1, "a"); err != syscall.ENOSYS {
			t.Fatalf("minor %d Lookup = %v, want ENOSYS", minor, err)
		}
	}

	cl, _ := startReadServer(t, eng, -1, map[wire.Class]int{wire.ClassMeta: 1})
	if !cl.SupportsMeta() {
		t.Fatal("expected SupportsMeta=true for 1.3 MetaBackend")
	}

	attr, err := cl.Lookup(ctx, 1, "caf\xe9.mov")
	if err != nil || attr.Inode != 101 || attr.Size != 512 {
		t.Fatalf("Lookup = %+v, %v", attr, err)
	}
	if _, err := cl.Lookup(ctx, 1, "missing"); err != syscall.ENOENT {
		t.Fatalf("Lookup(missing) = %v, want ENOENT", err)
	}
	if _, err := cl.Lookup(ctx, 1, ".control"); err != syscall.ENOENT {
		t.Fatalf("Lookup(.control) = %v, want ENOENT", err)
	}
	if _, err := cl.Lookup(ctx, 1, "../x"); err != syscall.EINVAL {
		t.Fatalf("Lookup(../x) = %v, want EINVAL", err)
	}
	if _, err := cl.Lookup(ctx, 1, strings.Repeat("x", 256)); err != syscall.ENAMETOOLONG {
		t.Fatalf("Lookup(256B) = %v, want ENAMETOOLONG", err)
	}

	p1, err := cl.ReadDir(ctx, 1, false, 0, 1, 0, nil)
	if err != nil || len(p1.Entries) != 1 || p1.EOF || p1.NextOffset != 1 || p1.CookieVerf != 1 || p1.Entries[0].Attr != nil {
		t.Fatalf("ReadDir p1 = %+v, %v", p1, err)
	}
	p2, err := cl.ReadDir(ctx, 1, true, p1.NextOffset, 10, p1.CookieVerf, p1.Entries[0].Name)
	if err != nil || len(p2.Entries) != 1 || !p2.EOF || p2.Entries[0].Attr == nil || !bytes.Equal(p2.Entries[0].Name, []byte("caf\xe9")) {
		t.Fatalf("ReadDir p2 = %+v, %v", p2, err)
	}

	if tgt, err := cl.Readlink(ctx, 77); err != nil || tgt != "/target\xff" {
		t.Fatalf("Readlink = %x, %v", []byte(tgt), err)
	}
	if sf, err := cl.StatFS(ctx); err != nil || sf.Total != 1<<30 || sf.IUsed != 10 {
		t.Fatalf("StatFS = %+v, %v", sf, err)
	}

	// Context cancellation closes the socket, cancels server call, and full ClassMeta lane returns EBUSY.
	eng.blockMeta = true
	cctx, cancel := context.WithCancel(ctx)
	res := make(chan error, 1)
	go func() {
		_, err := cl.Lookup(cctx, 1, "slow")
		res <- err
	}()
	<-eng.metaEnter
	if _, err := cl.StatFS(ctx); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("StatFS on full ClassMeta lane = %v, want EBUSY", err)
	}
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Lookup = %v, want context.Canceled", err)
	}
	select {
	case <-eng.metaCancel:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not see Lookup cancellation")
	}
}

type stalledMetaEngine struct {
	*metaEngine
	reply wire.ReadDirReply
}

func (e *stalledMetaEngine) ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	return e.reply, 0
}

func TestClientReadDirProgressInvariant(t *testing.T) {
	ctx := context.Background()
	eng := &stalledMetaEngine{metaEngine: &metaEngine{controlEngine: &controlEngine{readEngine: newReadEngine()}}}
	cl, _ := startReadServer(t, eng, -1, nil)

	// Same CookieVerf with NextOffset <= offset and !EOF -> EIO.
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{{Name: []byte("a"), Ino: 10}}, NextOffset: 3, CookieVerf: 1, EOF: false,
	}
	if _, err := cl.ReadDir(ctx, 1, false, 3, 10, 1, []byte("a")); err != syscall.EIO {
		t.Fatalf("stalled same-cookie ReadDir = %v, want EIO", err)
	}
	// Empty entries with !EOF (even with new CookieVerf) -> EIO.
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{}, NextOffset: 4, CookieVerf: 2, EOF: false,
	}
	if _, err := cl.ReadDir(ctx, 1, false, 3, 10, 1, []byte("a")); err != syscall.EIO {
		t.Fatalf("empty non-EOF ReadDir = %v, want EIO", err)
	}
	// New snapshot CookieVerf (rebuilt shorter dir) with NextOffset <= old offset and non-empty entries -> succeeds!
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{{Name: []byte("b"), Ino: 11}}, NextOffset: 2, CookieVerf: 2, EOF: false,
	}
	if rep, err := cl.ReadDir(ctx, 1, false, 3, 10, 1, []byte("a")); err != nil || rep.CookieVerf != 2 || rep.NextOffset != 2 {
		t.Fatalf("rebuilt-snapshot ReadDir = %+v, %v", rep, err)
	}
	// Cookie-less (CookieVerf == 0) with AfterName="f0004", NextOffset <= offset, returning ["f0005"] -> succeeds!
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{{Name: []byte("f0005"), Ino: 15}}, NextOffset: 5, CookieVerf: 0, EOF: false,
	}
	if rep, err := cl.ReadDir(ctx, 1, false, 5, 10, 0, []byte("f0004")); err != nil || rep.NextOffset != 5 {
		t.Fatalf("cookie-less AfterName ReadDir = %+v, %v", rep, err)
	}
	// Cookie-less (CookieVerf == 0) with AfterName="f0004" returning ["f0004"] (not strictly greater) -> EIO!
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{{Name: []byte("f0004"), Ino: 14}}, NextOffset: 6, CookieVerf: 0, EOF: false,
	}
	if _, err := cl.ReadDir(ctx, 1, false, 5, 10, 0, []byte("f0004")); err != syscall.EIO {
		t.Fatalf("stalled cookie-less AfterName ReadDir = %v, want EIO", err)
	}
	// Cookie-less (CookieVerf == 0) without AfterName and NextOffset <= offset -> EIO!
	eng.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{{Name: []byte("f0005"), Ino: 15}}, NextOffset: 5, CookieVerf: 0, EOF: false,
	}
	if _, err := cl.ReadDir(ctx, 1, false, 5, 10, 0, nil); err != syscall.EIO {
		t.Fatalf("stalled cookie-less offset ReadDir = %v, want EIO", err)
	}
}

func TestLevelMeta(t *testing.T) {
	if LevelMeta.String() != "meta" {
		t.Fatalf("LevelMeta.String() = %q", LevelMeta.String())
	}
	if !(LevelControl < LevelMeta) {
		t.Fatalf("unexpected level ordering: %d %d", LevelControl, LevelMeta)
	}
	if got, err := ParseLevel("meta"); err != nil || got != LevelMeta {
		t.Fatalf("ParseLevel(meta) = %v, %v; want LevelMeta", got, err)
	}
	for _, fn := range []func(string) (Level, error){ParseLevelWithReads, ParseLevelWithControl} {
		if got, err := fn("meta"); err == nil || got != LevelFUSE {
			t.Fatalf("unwired parser accepted meta: %v, %v", got, err)
		}
	}
	for in, want := range map[string]Level{
		"":        LevelFUSE,
		"fuse":    LevelFUSE,
		"shadow":  LevelShadow,
		"reads":   LevelReads,
		"control": LevelControl,
		" META ":  LevelMeta,
	} {
		if got, err := ParseLevelWithMeta(in); err != nil || got != want {
			t.Fatalf("ParseLevelWithMeta(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"writes", "direct", "bogus"} {
		got, err := ParseLevelWithMeta(in)
		if err == nil || got != LevelFUSE || !strings.Contains(err.Error(), "meta") {
			t.Fatalf("ParseLevelWithMeta(%q) = %v, %v", in, got, err)
		}
	}
}

type writeEngine struct {
	*metaEngine
	nextIno     uint64
	attrs       map[uint64]wire.Attr
	files       map[uint64][]byte
	symlinks    map[uint64][]byte
	blockWrite  bool
	writeEnter  chan struct{}
	writeCancel chan struct{}
}

func newWriteEngine() *writeEngine {
	return &writeEngine{
		metaEngine: &metaEngine{
			controlEngine: &controlEngine{readEngine: newReadEngine()},
			metaEnter:     make(chan struct{}, 4),
			metaCancel:    make(chan struct{}, 4),
		},
		nextIno:     200,
		attrs:       map[uint64]wire.Attr{1: {Inode: 1, Type: 2, Mode: 0o755, Nlink: 2}, 7: {Inode: 7, Type: 1, Mode: 0o644, Nlink: 1}},
		files:       map[uint64][]byte{},
		symlinks:    map[uint64][]byte{},
		writeEnter:  make(chan struct{}, 4),
		writeCancel: make(chan struct{}, 4),
	}
}

func (e *writeEngine) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	e.mu.Lock()
	data, ok := e.files[ino]
	if ok {
		e.next++
		fh := e.next
		e.handles[fh] = ino
		a := e.attrs[ino]
		a.Size = uint64(len(data))
		e.mu.Unlock()
		return fh, a, 0
	}
	e.mu.Unlock()
	return e.readEngine.Open(ctx, ino)
}

func (e *writeEngine) Read(ctx context.Context, ino, fh uint64, buf []byte, off uint64) (int, syscall.Errno) {
	e.mu.Lock()
	data, ok := e.files[ino]
	e.mu.Unlock()
	if ok {
		if off >= uint64(len(data)) {
			return 0, 0
		}
		return copy(buf, data[off:]), 0
	}
	return e.readEngine.Read(ctx, ino, fh, buf, off)
}

func (e *writeEngine) ReadOnly() bool { return false }

func (e *writeEngine) waitWrite(ctx context.Context) syscall.Errno {
	if !e.blockWrite {
		return 0
	}
	select {
	case e.writeEnter <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case e.writeCancel <- struct{}{}:
	default:
	}
	return syscall.ETIMEDOUT
}

func (e *writeEngine) Mkdir(ctx context.Context, parent uint64, name []byte, mode, umask uint16) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextIno++
	a := wire.Attr{Inode: e.nextIno, Type: 2, Mode: mode &^ umask, Nlink: 2}
	e.attrs[a.Inode] = a
	return a, 0
}

func (e *writeEngine) Unlink(ctx context.Context, parent uint64, name []byte) syscall.Errno { return 0 }
func (e *writeEngine) Rmdir(ctx context.Context, parent uint64, name []byte) syscall.Errno  { return 0 }
func (e *writeEngine) Rename(ctx context.Context, parent uint64, name []byte, newParent uint64, newName []byte, flags uint32) syscall.Errno {
	return 0
}
func (e *writeEngine) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.attrs[req.Ino]
	if req.Set&wire.SetAttrMode != 0 {
		a.Mode = req.Mode
	}
	e.attrs[req.Ino] = a
	return a, 0
}
func (e *writeEngine) Symlink(ctx context.Context, parent uint64, name, target []byte) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextIno++
	a := wire.Attr{Inode: e.nextIno, Type: 3, Mode: 0o777, Nlink: 1}
	e.attrs[a.Inode] = a
	e.symlinks[a.Inode] = append([]byte(nil), target...)
	return a, 0
}
func (e *writeEngine) Link(ctx context.Context, ino, newParent uint64, newName []byte) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.attrs[ino]
	a.Nlink++
	e.attrs[ino] = a
	return a, 0
}
func (e *writeEngine) Create(ctx context.Context, parent uint64, name []byte, mode, umask uint16, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextIno++
	ino := e.nextIno
	e.next++
	fh := e.next
	e.files[ino] = nil
	e.handles[fh] = ino
	a := wire.Attr{Inode: ino, Type: 1, Mode: mode &^ umask, Nlink: 1}
	e.attrs[ino] = a
	return fh, a, 0
}
func (e *writeEngine) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if flags&wire.OpenFlagTrunc != 0 {
		e.files[ino] = nil
	}
	e.next++
	fh := e.next
	e.handles[fh] = ino
	a := e.attrs[ino]
	a.Inode = ino
	a.Size = uint64(len(e.files[ino]))
	return fh, a, 0
}
func (e *writeEngine) Write(ctx context.Context, ino, fh uint64, data []byte, off uint64) (uint32, syscall.Errno) {
	if st := e.waitWrite(ctx); st != 0 {
		return 0, st
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	cur := e.files[ino]
	end := int(off) + len(data)
	if end > len(cur) {
		g := make([]byte, end)
		copy(g, cur)
		cur = g
	}
	copy(cur[off:], data)
	e.files[ino] = cur
	return uint32(len(data)), 0
}
func (e *writeEngine) Fsync(ctx context.Context, ino, fh uint64, flush bool) syscall.Errno { return 0 }
func (e *writeEngine) Flush(ctx context.Context, ino, fh uint64) syscall.Errno              { return 0 }

func TestClientWritesRoundTripAndCapabilities(t *testing.T) {
	ctx := context.Background()

	// Against -jm26 (ProtoMinor=3) or without WriteBackend -> SupportsWrites is false, all write calls return ENOSYS.
	for _, minor := range []int{0, 1, 2, 3, -1} {
		cl, _ := startReadServer(t, &metaEngine{controlEngine: &controlEngine{readEngine: newReadEngine()}}, minor, nil)
		if cl.SupportsWrites() {
			t.Fatalf("minor %d without WriteBackend reported SupportsWrites=true", minor)
		}
		if _, err := cl.Mkdir(ctx, 1, "d", 0o755, 0); err != syscall.ENOSYS {
			t.Fatalf("minor %d Mkdir = %v, want ENOSYS", minor, err)
		}
		if _, _, err := cl.Create(ctx, 1, "f", 0o644, 0, 0); err != syscall.ENOSYS {
			t.Fatalf("minor %d Create = %v, want ENOSYS", minor, err)
		}
		if _, _, err := cl.OpenWrite(ctx, 7, wire.OpenFlagWrite); err != syscall.ENOSYS {
			t.Fatalf("minor %d OpenWrite = %v, want ENOSYS", minor, err)
		}
		if _, err := cl.Write(ctx, 1, 0, []byte("x")); err != syscall.ENOSYS {
			t.Fatalf("minor %d Write = %v, want ENOSYS", minor, err)
		}
		if err := cl.Fsync(ctx, 1, 7, false); err != syscall.ENOSYS {
			t.Fatalf("minor %d Fsync = %v, want ENOSYS", minor, err)
		}
		if _, err := cl.ControlBulk(ctx, 1104, []byte{1}); err != syscall.ENOSYS {
			t.Fatalf("minor %d ControlBulk = %v, want ENOSYS", minor, err)
		}
	}

	eng := newWriteEngine()
	// ProtoMinor=3 even with WriteBackend -> SupportsWrites is false.
	clOld, _ := startReadServer(t, eng, 3, nil)
	if clOld.SupportsWrites() {
		t.Fatal("minor 3 server reported SupportsWrites=true")
	}

	cl, _ := startReadServer(t, eng, -1, map[wire.Class]int{wire.ClassWrite: 1, wire.ClassBulk: 1})
	if !cl.SupportsWrites() {
		t.Fatal("expected SupportsWrites=true for 1.4 WriteBackend")
	}

	dir, err := cl.Mkdir(ctx, 1, "sub", 0o755, 0)
	if err != nil || dir.Inode == 0 {
		t.Fatalf("Mkdir = %+v, %v", dir, err)
	}
	fh, f, err := cl.Create(ctx, dir.Inode, "f.bin", 0o644, 0, wire.CreateFlagExcl)
	if err != nil || fh == 0 || f.Inode == 0 {
		t.Fatalf("Create = %d, %+v, %v", fh, f, err)
	}
	payload := bytes.Repeat([]byte("AB"), 1000)
	if n, err := cl.Write(ctx, fh, 0, payload); err != nil || n != uint32(len(payload)) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if err := cl.Fsync(ctx, fh, f.Inode, true); err != nil {
		t.Fatalf("Fsync = %v", err)
	}
	if err := cl.Release(ctx, f.Inode, fh); err != nil {
		t.Fatalf("Release = %v", err)
	}

	fh2, _, err := cl.OpenWrite(ctx, f.Inode, wire.OpenFlagTrunc)
	if err != nil {
		t.Fatalf("OpenWrite = %v", err)
	}
	if n, err := cl.Write(ctx, fh2, 0, []byte("new")); err != nil || n != 3 {
		t.Fatalf("Write after OpenWrite = %d, %v", n, err)
	}
	_ = cl.Release(ctx, f.Inode, fh2)

	rofh, _, err := cl.Open(ctx, f.Inode, syscall.O_RDONLY)
	if err != nil {
		t.Fatalf("Open RO = %v", err)
	}
	dst := make([]byte, 16)
	if n, err := cl.ReadInto(ctx, f.Inode, rofh, 0, dst); err != nil || n != 3 || string(dst[:n]) != "new" {
		t.Fatalf("ReadInto = %d, %q, %v", n, dst[:n], err)
	}
	_ = cl.Release(ctx, f.Inode, rofh)

	if sa, err := cl.SetAttr(ctx, wire.SetAttrRequest{Ino: f.Inode, Set: wire.SetAttrMode, Mode: 0o600}); err != nil || sa.Mode != 0o600 {
		t.Fatalf("SetAttr = %+v, %v", sa, err)
	}
	if _, err := cl.Symlink(ctx, dir.Inode, "sym", "/tgt\xff"); err != nil {
		t.Fatalf("Symlink = %v", err)
	}
	if la, err := cl.Link(ctx, f.Inode, dir.Inode, "hard"); err != nil || la.Nlink != 2 {
		t.Fatalf("Link = %+v, %v", la, err)
	}
	if err := cl.Rename(ctx, dir.Inode, "hard", dir.Inode, "hard2", wire.RenameFlagNoReplace); err != nil {
		t.Fatalf("Rename = %v", err)
	}
	if err := cl.Unlink(ctx, dir.Inode, "hard2"); err != nil {
		t.Fatalf("Unlink = %v", err)
	}
	if err := cl.Rmdir(ctx, 1, "sub"); err != nil {
		t.Fatalf("Rmdir = %v", err)
	}
	big1104 := binary.BigEndian.AppendUint16(nil, 1)
	big1104 = binary.BigEndian.AppendUint64(big1104, 1)
	big1104 = binary.BigEndian.AppendUint64(big1104, 0)
	big1104 = binary.BigEndian.AppendUint16(big1104, 0o644)
	big1104 = binary.BigEndian.AppendUint16(big1104, 0)
	big1104 = binary.BigEndian.AppendUint64(big1104, 1700000000)
	big1104 = binary.BigEndian.AppendUint32(big1104, 0)
	big1104 = append(big1104, 3)
	big1104 = append(big1104, "b10"...)
	big1104 = binary.BigEndian.AppendUint32(big1104, 100<<10)
	big1104 = append(big1104, make([]byte, 100<<10)...)
	if rep, err := cl.ControlBulk(ctx, 1104, big1104); err != nil || !bytes.Equal(rep, wire.EncodeControl(1104, big1104)) {
		t.Fatalf("ControlBulk(100KiB) = len=%d, %v", len(rep), err)
	}
	if _, err := cl.Control(ctx, 1105, make([]byte, 100<<10)); err != syscall.EINVAL {
		t.Fatalf("oversized ClassCtl Control = %v, want EINVAL", err)
	}

	// Context cancellation + full ClassWrite lane EBUSY.
	fh3, _, err := cl.OpenWrite(ctx, f.Inode, 0)
	if err != nil {
		t.Fatal(err)
	}
	eng.mu.Lock()
	eng.blockWrite = true
	eng.mu.Unlock()
	cctx, cancel := context.WithCancel(ctx)
	res := make(chan error, 1)
	go func() {
		_, err := cl.Write(cctx, fh3, 0, []byte("slow"))
		res <- err
	}()
	<-eng.writeEnter
	if _, err := cl.Write(ctx, fh3, 0, []byte("busy")); !errors.Is(err, ErrNoPlace) {
		t.Fatalf("Write on full ClassWrite lane = %v, want EBUSY", err)
	}
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Write = %v, want context.Canceled", err)
	}
	select {
	case <-eng.writeCancel:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not see Write cancellation")
	}
}

func TestLevelWrites(t *testing.T) {
	if LevelWrites.String() != "writes" {
		t.Fatalf("LevelWrites.String() = %q", LevelWrites.String())
	}
	if !(LevelMeta < LevelWrites) {
		t.Fatalf("unexpected level ordering: %d %d", LevelMeta, LevelWrites)
	}
	for _, fn := range []func(string) (Level, error){ParseLevelWithReads, ParseLevelWithControl, ParseLevelWithMeta} {
		if got, err := fn("writes"); err == nil || got != LevelFUSE {
			t.Fatalf("unwired parser accepted writes: %v, %v", got, err)
		}
	}
	for in, want := range map[string]Level{
		"":         LevelFUSE,
		"fuse":     LevelFUSE,
		"shadow":   LevelShadow,
		"reads":    LevelReads,
		"control":  LevelControl,
		"meta":     LevelMeta,
		" WRITES ": LevelWrites,
	} {
		if got, err := ParseLevel(in); err != nil || got != want {
			t.Fatalf("ParseLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
		if got, err := ParseLevelWithWrites(in); err != nil || got != want {
			t.Fatalf("ParseLevelWithWrites(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"direct", "bogus"} {
		got, err := ParseLevelWithWrites(in)
		if err == nil || got != LevelFUSE || !strings.Contains(err.Error(), "writes") {
			t.Fatalf("ParseLevelWithWrites(%q) = %v, %v", in, got, err)
		}
	}
}

func TestClientWriteReplyValidation(t *testing.T) {
	// L-1: Client.Write rejects written > len(data) (EIO) and written == 0 for non-empty write (io.ErrShortWrite).
	var replyCount uint32
	cl, _ := startSpy(t, func(req wire.Request) wire.Reply {
		if req.Op == wire.OpWrite {
			return wire.Reply{Body: wire.EncodeWriteReply(replyCount)}
		}
		return wire.Reply{Status: uint32(syscall.ENOSYS)}
	})
	// Prime a ClassWrite idle connection first so getCtx reuses it after noteHello.
	c, _, err := dialHello(cl.path, cl.token, wire.ProtoMajor, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	cl.put(wire.ClassWrite, c)
	cl.noteHello(wire.HelloReply{
		ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor, ReadOnly: false,
		Ops: []string{"create", "write", "fsync", "mkdir", "unlink", "rmdir", "rename", "setattr", "symlink", "link"},
	})
	ctx := context.Background()
	replyCount = 100
	if _, err := cl.Write(ctx, 1, 0, []byte("abc")); err != syscall.EIO {
		t.Fatalf("Write(written > len) = %v, want EIO", err)
	}
	replyCount = 0
	if _, err := cl.Write(ctx, 1, 0, []byte("abc")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("Write(written == 0) = %v, want io.ErrShortWrite", err)
	}
}

// A delete or rename waits past its deadline for the helper's answer: it says that
// the call is over. Without an answer the helper can still be at work on it.
func TestClientChangePastItsDeadline(t *testing.T) {
	was := answerWait
	answerWait = 600 * time.Millisecond
	defer func() { answerWait = was }()
	for _, tc := range []struct {
		name   string
		after  time.Duration
		status syscall.Errno
		ended  bool
	}{
		{"it ends a little later", 300 * time.Millisecond, syscall.ETIMEDOUT, true},
		{"the helper's timer is first", 0, syscall.ETIMEDOUT, true},
		{"it does not end", 5 * time.Second, syscall.ETIMEDOUT, false},
	} {
		cl, _ := startSpy(t, func(wire.Request) wire.Reply {
			time.Sleep(tc.after)
			return wire.Reply{Status: uint32(tc.status)}
		})
		for what, call := range map[string]func(context.Context) error{
			"rename": func(ctx context.Context) error { return cl.Rename(ctx, 1, "a", 1, "b", 0) },
			"unlink": func(ctx context.Context) error { return cl.Unlink(ctx, 1, "a") },
			"rmdir":  func(ctx context.Context) error { return cl.Rmdir(ctx, 1, "a") },
		} {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			start := time.Now()
			err := call(ctx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCallEnded) != tc.ended || time.Since(start) > 3*time.Second {
				t.Errorf("%s, %s: %v after %v", tc.name, what, err, time.Since(start))
			}
		}
	}
	// Late, but done.
	cl, _ := startSpy(t, func(wire.Request) wire.Reply { time.Sleep(300 * time.Millisecond); return wire.Reply{} })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := cl.Rename(ctx, 1, "a", 1, "b", 0); err != nil {
		t.Errorf("a rename that is done late: %v", err)
	}
	// A cancel does not wait.
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	if err := cl.Rename(ctx, 1, "a", 1, "b", 0); !errors.Is(err, context.Canceled) || time.Since(start) > 250*time.Millisecond {
		t.Errorf("a cancelled rename: %v after %v", err, time.Since(start))
	}
}
