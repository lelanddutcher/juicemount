package jmengine

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// fakeReader is a ReadBackend over in-memory files.
type fakeReader struct {
	fakeEngine
	mu        sync.Mutex
	files     map[uint64][]byte
	next      uint64
	open      map[uint64]uint64 // handle -> inode
	released  int
	prefetch  []wire.PrefetchArgs
	readBlock chan struct{} // non-nil: Read waits for it or ctx
	readStart chan struct{}
	cancelled chan struct{}
	// stale counts reads and releases of a handle the engine no longer has
	// open: the engine would reopen it (the real VFS resurrects odd handles)
	// or close it twice.
	stale, doubleRel int
	readDelay        time.Duration // Read takes this long before touching the file
	readIgnoreCtx    bool          // a blocked Read waits for readBlock only
	openUntilCancel  bool          // Open waits for its ctx to end, then succeeds anyway
	openStart        chan struct{}
}

func newFakeReader() *fakeReader {
	return &fakeReader{
		files: map[uint64][]byte{10: bytes.Repeat([]byte("0123456789"), 300000)}, // 3,000,000 bytes
		next:  100, open: map[uint64]uint64{},
	}
}

func (f *fakeReader) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	if f.openUntilCancel {
		f.openStart <- struct{}{}
		<-ctx.Done()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.files[ino]
	if !ok {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	f.next++
	f.open[f.next] = ino
	return f.next, wire.Attr{Inode: ino, Size: uint64(len(data))}, 0
}

func (f *fakeReader) Read(ctx context.Context, ino, fh uint64, buf []byte, off uint64) (int, syscall.Errno) {
	if f.readBlock != nil {
		f.readStart <- struct{}{}
		var done <-chan struct{}
		if !f.readIgnoreCtx {
			done = ctx.Done()
		}
		select {
		case <-f.readBlock:
		case <-done:
			close(f.cancelled)
			return 0, syscall.ETIMEDOUT
		}
	}
	time.Sleep(f.readDelay)
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.open[fh]; !ok {
		f.stale++
	}
	if f.open[fh] != ino {
		return 0, syscall.EBADF
	}
	data := f.files[ino]
	if off >= uint64(len(data)) {
		return 0, 0
	}
	return copy(buf, data[off:]), 0
}

func (f *fakeReader) Release(ino, fh uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.open[fh]; !ok {
		f.doubleRel++
	}
	delete(f.open, fh)
	f.released++
}

func (f *fakeReader) Prefetch(ctx context.Context, ino, off uint64, length uint32) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.files[ino]; !ok {
		return syscall.ENOENT
	}
	f.prefetch = append(f.prefetch, wire.PrefetchArgs{Inode: ino, Offset: off, Length: length})
	return 0
}

// locked runs fn under the fake's lock (the server reads it on its goroutines).
func (f *fakeReader) locked(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func rawCall(t *testing.T, c net.Conn, op wire.Op, class wire.Class, body []byte) wire.Reply {
	t.Helper()
	if err := wire.WriteRequest(c, wire.Request{Op: op, Class: class, Body: body}); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	r, err := wire.ReadReply(c)
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	return r
}

func openFile(t *testing.T, c net.Conn, ino uint64, flags uint32) (wire.OpenReply, uint32) {
	t.Helper()
	r := callClass(t, c, wire.ClassRead, wire.OpOpen, wire.OpenRequest{Inode: ino, Flags: flags})
	var o wire.OpenReply
	if r.Status == 0 && json.Unmarshal(r.Body, &o) != nil {
		t.Fatalf("open reply %s", r.Body)
	}
	return o, r.Status
}

func readAt(t *testing.T, c net.Conn, a wire.ReadArgs) wire.Reply {
	t.Helper()
	return rawCall(t, c, wire.OpRead, wire.ClassRead, a.Encode())
}

func TestJMReadOpenReadRelease(t *testing.T) {
	fr := newFakeReader()
	s, path := serve(t, Config{Engine: fr})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil || hello.ProtoMinor != wire.ProtoMinor || len(hello.Ops) != len(Ops)+len(ReadOps) {
		t.Fatalf("hello %+v %v", hello, err)
	}
	o, st := openFile(t, c, 10, syscall.O_RDONLY)
	if st != 0 || o.Attr.Size != 3000000 || s.OpenHandles() != 1 {
		t.Fatalf("open %+v status %d handles %d", o, st, s.OpenHandles())
	}
	want := fr.files[10]
	for _, tc := range []struct{ off, n, got uint64 }{
		{0, 1 << 20, 1 << 20},               // pooled buffer
		{5, 100, 100},                       // small pooled read, odd offset
		{1 << 20, 4 << 20, 3000000 - 1<<20}, // over 1 MiB: unpooled, short at the end
		{2999990, 1 << 20, 10},              // across the end
		{3000000, 4096, 0},                  // at the end
	} {
		r := readAt(t, c, wire.ReadArgs{Inode: 10, Handle: o.Handle, Offset: tc.off, Length: uint32(tc.n)})
		if r.Status != 0 || uint64(len(r.Body)) != tc.got || !bytes.Equal(r.Body, want[tc.off:tc.off+tc.got]) {
			t.Fatalf("read %+v: status %d len %d", tc, r.Status, len(r.Body))
		}
	}
	rel, _ := json.Marshal(wire.ReleaseRequest{Inode: 10, Handle: o.Handle})
	if r := rawCall(t, c, wire.OpRelease, wire.ClassRead, rel); r.Status != 0 || s.OpenHandles() != 0 {
		t.Fatalf("release status %d handles %d", r.Status, s.OpenHandles())
	}
	if r := rawCall(t, c, wire.OpRelease, wire.ClassRead, rel); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("second release status %d", r.Status)
	}
	if r := readAt(t, c, wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 10}); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("read after release status %d", r.Status)
	}
}

func TestJMReadPooledBufferNotShared(t *testing.T) {
	// Two connections read different offsets in turn; each reply must hold
	// its own bytes even though the buffers come from one pool.
	fr := newFakeReader()
	_, path := serve(t, Config{Engine: fr})
	c1, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	c2, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	o, _ := openFile(t, c1, 10, syscall.O_RDONLY)
	want := fr.files[10]
	var wg sync.WaitGroup
	for i, c := range []net.Conn{c1, c2} {
		wg.Add(1)
		go func(i int, c net.Conn) {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				off := uint64((i*50+k)*7919) % 2000000
				if err := wire.WriteRequest(c, wire.Request{Op: wire.OpRead, Class: wire.ClassRead,
					Body: wire.ReadArgs{Inode: 10, Handle: o.Handle, Offset: off, Length: 65536}.Encode()}); err != nil {
					t.Error(err)
					return
				}
				r, err := wire.ReadReply(c)
				if err != nil || r.Status != 0 || !bytes.Equal(r.Body, want[off:off+65536]) {
					t.Errorf("conn %d read %d: err %v status %d", i, k, err, r.Status)
					return
				}
			}
		}(i, c)
	}
	wg.Wait()
}

func TestJMReadRefusals(t *testing.T) {
	fr := newFakeReader()
	_, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	for _, tc := range []struct {
		ino   uint64
		flags uint32
		want  syscall.Errno
	}{
		{0, syscall.O_RDONLY, syscall.EINVAL},
		{1 << 63, syscall.O_RDONLY, syscall.EINVAL},
		{^uint64(0), syscall.O_RDONLY, syscall.EINVAL},
		{10, wire.OpenFlagWrite, syscall.EROFS},
		{10, wire.OpenFlagWrite | wire.OpenFlagTrunc, syscall.EROFS},
		{10, wire.OpenFlagTrunc, syscall.EINVAL},
		{10, 1 << 8, syscall.EINVAL},
		{10, syscall.O_RDONLY | syscall.O_CREAT, syscall.EINVAL},
		{10, syscall.O_RDONLY | syscall.O_TRUNC, syscall.EINVAL},
		{10, syscall.O_RDONLY | syscall.O_APPEND, syscall.EINVAL},
		{404, syscall.O_RDONLY, syscall.ENOENT},
	} {
		if _, st := openFile(t, c, tc.ino, tc.flags); st != uint32(tc.want) {
			t.Fatalf("open ino %d flags %#x: status %d want %d", tc.ino, tc.flags, st, tc.want)
		}
	}
	fr.locked(func() {
		if len(fr.open) != 0 {
			t.Fatalf("a refused open reached the engine: %v", fr.open)
		}
		fr.files[11] = []byte("other")
	})
	o, _ := openFile(t, c, 10, syscall.O_RDONLY)
	other, _ := openFile(t, c, 11, syscall.O_RDONLY)
	for name, body := range map[string][]byte{
		"short body":   wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 1}.Encode()[:27],
		"long body":    append(wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 1}.Encode(), 0),
		"zero length":  wire.ReadArgs{Inode: 10, Handle: o.Handle}.Encode(),
		"over 4 MiB":   wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: wire.MaxReadLength + 1}.Encode(),
		"offset wraps": wire.ReadArgs{Inode: 10, Handle: o.Handle, Offset: ^uint64(0) - 2, Length: 10}.Encode(),
	} {
		if r := rawCall(t, c, wire.OpRead, wire.ClassRead, body); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("%s: status %d", name, r.Status)
		}
	}
	// A handle names one inode: reading inode 10 through inode 11's handle,
	// or an unknown handle, is EBADF and never reaches the engine.
	for _, a := range []wire.ReadArgs{
		{Inode: 10, Handle: other.Handle, Length: 5},
		{Inode: 10, Handle: 9999, Length: 5},
		{Inode: 1 << 63, Handle: o.Handle, Length: 5},
	} {
		if r := readAt(t, c, a); r.Status != uint32(syscall.EBADF) {
			t.Fatalf("read %+v: status %d", a, r.Status)
		}
	}
	rel, _ := json.Marshal(wire.ReleaseRequest{Inode: 10, Handle: other.Handle})
	if r := rawCall(t, c, wire.OpRelease, wire.ClassRead, rel); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("release with the wrong inode: status %d", r.Status)
	}
	if r := rawCall(t, c, wire.OpRelease, wire.ClassRead, []byte("{")); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("release bad json: status %d", r.Status)
	}
}

func TestJMReadNoBackendIsENOSYS(t *testing.T) {
	_, path := serve(t, Config{})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if json.Unmarshal(h.Body, &hello) != nil || len(hello.Ops) != len(Ops) {
		t.Fatalf("hello lists read ops without a backend: %s", h.Body)
	}
	if _, st := openFile(t, c, 10, syscall.O_RDONLY); st != uint32(syscall.ENOSYS) {
		t.Fatalf("open status %d", st)
	}
	if r := rawCall(t, c, wire.OpPrefetch, wire.ClassBulk, wire.PrefetchArgs{Inode: 10, Length: 1}.Encode()); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("prefetch status %d", r.Status)
	}
}

func TestJMReadHandlesBoundedAndReleasedOnClose(t *testing.T) {
	fr := newFakeReader()
	s, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	for i := 0; i < MaxHandles; i++ {
		if _, st := openFile(t, c, 10, syscall.O_RDONLY); st != 0 {
			t.Fatalf("open %d: status %d", i, st)
		}
	}
	if _, st := openFile(t, c, 10, syscall.O_RDONLY); st != uint32(syscall.EMFILE) {
		t.Fatalf("open over the bound: status %d", st)
	}
	s.Close(time.Second)
	fr.mu.Lock()
	defer fr.mu.Unlock()
	if s.OpenHandles() != 0 || len(fr.open) != 0 || fr.released != MaxHandles {
		t.Fatalf("after close: server %d engine %d released %d", s.OpenHandles(), len(fr.open), fr.released)
	}
}

func TestJMReadClientCloseCancels(t *testing.T) {
	fr := newFakeReader()
	fr.readBlock, fr.readStart, fr.cancelled = make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
	defer close(fr.readBlock)
	_, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	o, _ := openFile(t, c, 10, syscall.O_RDONLY)
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpRead, Class: wire.ClassRead,
		Body: wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 10}.Encode()}); err != nil {
		t.Fatal(err)
	}
	<-fr.readStart
	c.Close()
	select {
	case <-fr.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("closing the connection did not cancel the read")
	}
}

func TestJMPrefetchZeroPayload(t *testing.T) {
	fr := newFakeReader()
	_, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	// Declared class is ignored: prefetch always counts in the bulk lane.
	r := rawCall(t, c, wire.OpPrefetch, wire.ClassRead, wire.PrefetchArgs{Inode: 10, Offset: 4 << 20, Length: 64 << 20}.Encode())
	if r.Status != 0 || len(r.Body) != 0 {
		t.Fatalf("prefetch status %d body %d bytes", r.Status, len(r.Body))
	}
	fr.locked(func() {
		if len(fr.prefetch) != 1 || fr.prefetch[0] != (wire.PrefetchArgs{Inode: 10, Offset: 4 << 20, Length: 64 << 20}) {
			t.Fatalf("engine saw %+v", fr.prefetch)
		}
	})
	for name, body := range map[string][]byte{
		"short body":   wire.PrefetchArgs{Inode: 10, Length: 1}.Encode()[:20],
		"long body":    append(wire.PrefetchArgs{Inode: 10, Length: 1}.Encode(), 0),
		"reserved set": wire.PrefetchArgs{Inode: 10, Length: 1, Reserved: 1}.Encode(),
		"zero length":  wire.PrefetchArgs{Inode: 10}.Encode(),
		"over 64 MiB":  wire.PrefetchArgs{Inode: 10, Length: wire.MaxPrefetchLength + 1}.Encode(),
		"inode 0":      wire.PrefetchArgs{Length: 1}.Encode(),
		"high bit":     wire.PrefetchArgs{Inode: 1 << 63, Length: 1}.Encode(),
		"offset wraps": wire.PrefetchArgs{Inode: 10, Offset: ^uint64(0), Length: 2}.Encode(),
	} {
		if r := rawCall(t, c, wire.OpPrefetch, wire.ClassBulk, body); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("%s: status %d", name, r.Status)
		}
	}
	if r := rawCall(t, c, wire.OpPrefetch, wire.ClassBulk, wire.PrefetchArgs{Inode: 404, Length: 1}.Encode()); r.Status != uint32(syscall.ENOENT) {
		t.Fatalf("missing inode: status %d", r.Status)
	}
	fr.locked(func() {
		if len(fr.prefetch) != 1 {
			t.Fatalf("a refused prefetch reached the engine: %+v", fr.prefetch)
		}
	})
}

func TestJMPrefetchCannotTakeReadSlots(t *testing.T) {
	if opClass(wire.Request{Op: wire.OpPrefetch, Class: wire.ClassRead}) != wire.ClassBulk {
		t.Fatal("prefetch counted outside the bulk lane")
	}
	for _, op := range []wire.Op{wire.OpOpen, wire.OpRead, wire.OpRelease} {
		if opClass(wire.Request{Op: op, Class: wire.ClassBulk}) != wire.ClassRead {
			t.Fatalf("%s counted outside the read lane", op)
		}
	}
	if opClass(wire.Request{Op: wire.OpGetAttr, Class: wire.ClassMeta}) != wire.ClassMeta {
		t.Fatal("step-1 ops must keep their declared lane")
	}
}

// noLeaks asserts every handle the server opened is closed in the engine
// exactly once and never used after its close.
func (f *fakeReader) noLeaks(t *testing.T, s *Server, released int) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if s.OpenHandles() != 0 || len(f.open) != 0 || f.stale != 0 || f.doubleRel != 0 || f.released != released {
		t.Fatalf("server %d, engine %d open, %d stale uses, %d double releases, released %d (want %d)",
			s.OpenHandles(), len(f.open), f.stale, f.doubleRel, f.released, released)
	}
}

// rpc is a request/reply round trip that is safe off the test goroutine.
func rpc(c net.Conn, op wire.Op, body []byte) (wire.Reply, error) {
	if err := wire.WriteRequest(c, wire.Request{Op: op, Class: wire.ClassRead, Body: body}); err != nil {
		return wire.Reply{}, err
	}
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	return wire.ReadReply(c)
}

func TestJMReadReleaseRace(t *testing.T) {
	fr := newFakeReader()
	fr.readDelay = time.Millisecond // the release lands while the read is in the engine
	s, path := serve(t, Config{Engine: fr})
	c0, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	c1, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	c2, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	const rounds = 200
	for i := 0; i < rounds; i++ {
		o, st := openFile(t, c0, 10, syscall.O_RDONLY)
		if st != 0 {
			t.Fatalf("open: %d", st)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			r, err := rpc(c1, wire.OpRead, wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 100}.Encode())
			if err != nil || (r.Status != 0 && r.Status != uint32(syscall.EBADF)) || (r.Status == 0 && len(r.Body) != 100) {
				t.Errorf("read: %v status %d", err, r.Status)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			rel, _ := json.Marshal(wire.ReleaseRequest{Inode: 10, Handle: o.Handle})
			if r, err := rpc(c2, wire.OpRelease, rel); err != nil || r.Status != 0 {
				t.Errorf("release: %v status %d", err, r.Status)
			}
		}()
		close(start)
		wg.Wait()
	}
	fr.noLeaks(t, s, rounds)
}

func TestJMReadCloseDuringRead(t *testing.T) {
	fr := newFakeReader()
	fr.readBlock, fr.readStart, fr.cancelled = make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
	fr.readIgnoreCtx = true // an engine read that outlives the server's Close
	s, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	o, _ := openFile(t, c, 10, syscall.O_RDONLY)
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpRead, Class: wire.ClassRead,
		Body: wire.ReadArgs{Inode: 10, Handle: o.Handle, Length: 10}.Encode()}); err != nil {
		t.Fatal(err)
	}
	<-fr.readStart
	s.Close(20 * time.Millisecond) // gives up waiting for the read
	fr.locked(func() {
		if fr.released != 0 || s.OpenHandles() != 0 {
			t.Fatalf("the engine handle was closed under a running read: released %d", fr.released)
		}
	})
	close(fr.readBlock)
	deadline := time.Now().Add(5 * time.Second)
	for {
		fr.mu.Lock()
		n := fr.released
		fr.mu.Unlock()
		if n == 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	fr.noLeaks(t, s, 1)
}

func TestJMOpenClientGoneReleases(t *testing.T) {
	fr := newFakeReader()
	fr.openUntilCancel, fr.openStart = true, make(chan struct{}, 1)
	s, path := serve(t, Config{Engine: fr})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	body, _ := json.Marshal(wire.OpenRequest{Inode: 10})
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpOpen, Class: wire.ClassRead, Body: body}); err != nil {
		t.Fatal(err)
	}
	<-fr.openStart
	c.Close() // the engine opens the file after the client left
	deadline := time.Now().Add(5 * time.Second)
	for {
		fr.mu.Lock()
		n := fr.released
		fr.mu.Unlock()
		if n == 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	fr.noLeaks(t, s, 1)
}

func TestJMOpenReplyNotDeliveredReleases(t *testing.T) {
	fr := newFakeReader()
	s, _ := serve(t, Config{Engine: fr})
	body, _ := json.Marshal(wire.OpenRequest{Inode: 10})
	for _, delivered := range []bool{false, true} {
		rep, _, done := s.handle(context.Background(), wire.Request{Op: wire.OpOpen, Body: body})
		if rep.Status != 0 || done == nil || s.OpenHandles() != 1 {
			t.Fatalf("open: status %d handles %d", rep.Status, s.OpenHandles())
		}
		done(delivered)
		if want := map[bool]int{true: 1, false: 0}[delivered]; s.OpenHandles() != want {
			t.Fatalf("delivered %v: %d handles", delivered, s.OpenHandles())
		}
	}
	s.Close(time.Second) // gives the delivered one back
	fr.noLeaks(t, s, 2)
}
