package jmengine

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

type fakeEngine struct {
	block       chan struct{}
	blockInode  uint64 // if non-zero, only block this inode
	onStart     func(ino uint64)
	onCancel    func(ino uint64)
}

func (fakeEngine) VolumeID() string   { return "vol-uuid" }
func (fakeEngine) VolumeName() string { return "vol" }
func (fakeEngine) SessionID() uint64  { return 0 }
func (fakeEngine) ReadOnly() bool     { return true }
func (fakeEngine) Metrics() string    { return "m 1\n" }
func (f fakeEngine) GetAttr(ctx context.Context, ino uint64) (wire.Attr, syscall.Errno) {
	if f.block != nil && (f.blockInode == 0 || f.blockInode == ino) {
		if f.onStart != nil {
			f.onStart(ino)
		}
		select {
		case <-f.block:
		case <-ctx.Done():
			if f.onCancel != nil {
				f.onCancel(ino)
			}
			return wire.Attr{}, syscall.ETIMEDOUT
		}
	}
	if ino == 404 {
		return wire.Attr{}, syscall.ENOENT
	}
	return wire.Attr{Inode: ino, Size: 7}, 0
}

var testToken = bytes.Repeat([]byte{7}, 32)

func shortSocketPath(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s")
	if len(path) <= 100 {
		return path
	}
	dir, err := os.MkdirTemp("/tmp", "jme-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s")
}

func serve(t *testing.T, cfg Config) (*Server, string) {
	t.Helper()
	path := shortSocketPath(t)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Listener = l
	if cfg.Token == nil {
		cfg.Token = testToken
	}
	if cfg.Engine == nil {
		cfg.Engine = fakeEngine{}
	}
	if cfg.AllowPeer == nil {
		cfg.AllowPeer = func(int, int) bool { return true }
	}
	cfg.Version = "test-jm0"
	cfg.Epoch = 42
	s := New(cfg)
	go s.Serve()
	t.Cleanup(func() { s.Close(time.Second) })
	return s, path
}

func callClass(t *testing.T, c net.Conn, class wire.Class, op wire.Op, body interface{}) wire.Reply {
	t.Helper()
	var b []byte
	if body != nil {
		b, _ = json.Marshal(body)
	}
	if err := wire.WriteRequest(c, wire.Request{Op: op, Class: class, Body: b}); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	r, err := wire.ReadReply(c)
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	return r
}

func call(t *testing.T, c net.Conn, op wire.Op, body interface{}) wire.Reply {
	t.Helper()
	return callClass(t, c, wire.ClassCtl, op, body)
}

func dialHello(t *testing.T, path string, token []byte, major int) (net.Conn, wire.Reply) {
	t.Helper()
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, call(t, c, wire.OpHello, wire.HelloRequest{ProtoMajor: major, Token: hex.EncodeToString(token)})
}

func TestHelloPingGetAttrShutdown(t *testing.T) {
	s, path := serve(t, Config{})
	c, r := dialHello(t, path, testToken, wire.ProtoMajor)
	if r.Status != 0 {
		t.Fatalf("hello status %d", r.Status)
	}
	var h wire.HelloReply
	if err := json.Unmarshal(r.Body, &h); err != nil || h.Epoch != 42 || h.VolumeID != "vol-uuid" || h.JuiceFSVersion != "test-jm0" {
		t.Fatalf("hello %+v %v", h, err)
	}
	var p wire.PingReply
	if err := json.Unmarshal(call(t, c, wire.OpPing, nil).Body, &p); err != nil || p.Epoch != 42 || p.ObjectOKAgeMs != -1 {
		t.Fatalf("ping %+v %v", p, err)
	}
	var a wire.Attr
	if r := call(t, c, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != 0 || json.Unmarshal(r.Body, &a) != nil || a.Size != 7 {
		t.Fatalf("getattr %+v", r)
	}
	if r := call(t, c, wire.OpGetAttr, wire.GetAttrRequest{Inode: 404}); r.Status != uint32(syscall.ENOENT) {
		t.Fatalf("getattr missing: %d", r.Status)
	}
	var st wire.StatsReply
	if err := json.Unmarshal(call(t, c, wire.OpStats, nil).Body, &st); err != nil || st.Requests["getattr"] != 2 || st.Metrics == "" {
		t.Fatalf("stats %+v %v", st, err)
	}
	if r := call(t, c, wire.OpShutdown, nil); r.Status != 0 {
		t.Fatalf("shutdown status %d", r.Status)
	}
	select {
	case <-s.ShutdownRequested():
	case <-time.After(time.Second):
		t.Fatal("shutdown not signalled")
	}
}

func TestRefusals(t *testing.T) {
	_, path := serve(t, Config{})
	if _, r := dialHello(t, path, bytes.Repeat([]byte{8}, 32), wire.ProtoMajor); r.Status != uint32(syscall.EACCES) {
		t.Fatalf("wrong token: status %d", r.Status)
	}
	if _, r := dialHello(t, path, nil, wire.ProtoMajor); r.Status != uint32(syscall.EACCES) {
		t.Fatalf("no token: status %d", r.Status)
	}
	_, r := dialHello(t, path, testToken, wire.ProtoMajor+1)
	var h wire.HelloReply
	if r.Status != uint32(syscall.EPROTONOSUPPORT) || json.Unmarshal(r.Body, &h) != nil || h.ProtoMajor != wire.ProtoMajor {
		t.Fatalf("other major: status %d body %s", r.Status, r.Body)
	}
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if r := call(t, c, wire.OpPing, nil); r.Status != uint32(syscall.EACCES) {
		t.Fatalf("ping before hello: status %d", r.Status)
	}
}

// refusedPeerErr reports a socket error a client may see when the server
// refuses its peer and closes the connection before the hello is written or
// read back.
func refusedPeerErr(err error) bool {
	return errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, io.EOF)
}

func TestPeerRefused(t *testing.T) {
	s, path := serve(t, Config{AllowPeer: func(uid, pid int) bool { return false }})
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	b, _ := json.Marshal(wire.HelloRequest{ProtoMajor: wire.ProtoMajor, Token: hex.EncodeToString(testToken)})
	// The server may refuse and close before this write finishes: the client
	// then sees EPIPE or ECONNRESET on either side, or the EACCES reply.
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpHello, Body: b}); err != nil && !refusedPeerErr(err) {
		t.Fatalf("write hello: %v", err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if r, err := wire.ReadReply(c); err == nil && r.Status != uint32(syscall.EACCES) {
		t.Fatalf("peer: status %d", r.Status)
	} else if err != nil && !refusedPeerErr(err) {
		t.Fatalf("read reply: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for snapshot(&s.refused)["peer is not the app"] == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("refusal not counted: %v", snapshot(&s.refused))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDefaultPeerIsParentOnly(t *testing.T) {
	def := New(Config{}).cfg.AllowPeer
	if def(syscall.Getuid(), syscall.Getpid()) {
		t.Fatal("default peer check accepted a process that is not the parent")
	}
	if !def(syscall.Getuid(), syscall.Getppid()) {
		t.Fatal("default peer check refused the parent")
	}
	if def(syscall.Getuid()+1, syscall.Getppid()) {
		t.Fatal("default peer check accepted another user")
	}
}

func TestPeerCredIsTheDialer(t *testing.T) {
	var got [2]int
	done := make(chan struct{})
	_, path := serve(t, Config{AllowPeer: func(uid, pid int) bool { got = [2]int{uid, pid}; close(done); return true }})
	dialHello(t, path, testToken, wire.ProtoMajor)
	<-done
	if got != [2]int{syscall.Getuid(), syscall.Getpid()} {
		t.Fatalf("peer credentials %v, want this process", got)
	}
}

func TestDeadlineAndBusy(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	started := make(chan struct{}, 1)
	_, path := serve(t, Config{
		Engine: fakeEngine{
			block:   block,
			onStart: func(uint64) { select { case started <- struct{}{}: default: } },
		},
		MaxInFlight: 1,
	})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	b, _ := json.Marshal(wire.GetAttrRequest{Inode: 1})
	start := time.Now()
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassMeta, DeadlineMs: 300, Body: b}); err != nil {
		t.Fatal(err)
	}
	<-started
	// While that call blocks at MaxInFlight=1, OpPing is exempt and succeeds immediately,
	// whereas a second OpGetAttr gets EBUSY.
	c2, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	if r := call(t, c2, wire.OpPing, nil); r.Status != 0 {
		t.Fatalf("ping during a blocked call: status %d, want 0 (exempt)", r.Status)
	}
	if r := callClass(t, c2, wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != uint32(syscall.EBUSY) || r.Flags != wire.ReplyFlagNoPlace {
		t.Fatalf("second getattr at cap: status %d flags %d, want EBUSY for want of a place", r.Status, r.Flags)
	}
	r, err := wire.ReadReply(c)
	if err != nil || r.Status != uint32(syscall.ETIMEDOUT) || time.Since(start) > 2*time.Second {
		t.Fatalf("deadline: %+v %v after %s", r, err, time.Since(start))
	}
}

func TestPingExemptWith256PlusBulkInFlight(t *testing.T) {
	const bulkCap = 260
	block := make(chan struct{})
	started := make(chan struct{}, bulkCap)
	srv, path := serve(t, Config{
		Engine: fakeEngine{
			block:      block,
			blockInode: 999,
			onStart:    func(uint64) { started <- struct{}{} },
		},
		ClassCaps: map[wire.Class]int{wire.ClassBulk: bulkCap},
	})
	body, _ := json.Marshal(wire.GetAttrRequest{Inode: 999})
	conns := make([]net.Conn, bulkCap)
	for i := 0; i < bulkCap; i++ {
		c, r := dialHello(t, path, testToken, wire.ProtoMajor)
		if r.Status != 0 {
			t.Fatalf("hello %d: status %d", i, r.Status)
		}
		conns[i] = c
		if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassBulk, DeadlineMs: 10000, Body: body}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	for i := 0; i < bulkCap; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d/%d bulk requests entered handler", i, bulkCap)
		}
	}

	// 261st bulk request fails fast with EBUSY.
	extra, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	if r := callClass(t, extra, wire.ClassBulk, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != uint32(syscall.EBUSY) {
		t.Fatalf("bulk over cap: status %d, want EBUSY", r.Status)
	}

	// Ping succeeds immediately and reports all 260 in-flight requests.
	pingConn, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	t0 := time.Now()
	r := callClass(t, pingConn, wire.ClassCtl, wire.OpPing, nil)
	if r.Status != 0 || time.Since(t0) > 100*time.Millisecond {
		t.Fatalf("ping during 260 bulk in-flight: status %d elapsed %s", r.Status, time.Since(t0))
	}
	var p wire.PingReply
	if err := json.Unmarshal(r.Body, &p); err != nil || p.InFlight != bulkCap {
		t.Fatalf("ping reply %+v err=%v, want InFlight=%d", p, err, bulkCap)
	}

	// Control/meta request also completes in < 100ms despite 260 blocked bulk requests.
	t1 := time.Now()
	mr := callClass(t, pingConn, wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1})
	if mr.Status != 0 || time.Since(t1) > 100*time.Millisecond {
		t.Fatalf("meta getattr during 260 bulk in-flight: status %d elapsed %s", mr.Status, time.Since(t1))
	}

	// Shutdown is also exempt.
	if sr := callClass(t, pingConn, wire.ClassCtl, wire.OpShutdown, nil); sr.Status != 0 {
		t.Fatalf("shutdown status %d", sr.Status)
	}
	select {
	case <-srv.ShutdownRequested():
	case <-time.After(time.Second):
		t.Fatal("shutdown not signalled")
	}

	close(block)
	for _, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = wire.ReadReply(c)
	}
}

func TestPerClassIsolationBulkSaturatedControlFast(t *testing.T) {
	bulkCap := DefaultClassCaps()[wire.ClassBulk]
	block := make(chan struct{})
	started := make(chan struct{}, bulkCap)
	_, path := serve(t, Config{
		Engine: fakeEngine{
			block:      block,
			blockInode: 999,
			onStart:    func(uint64) { started <- struct{}{} },
		},
	})
	body, _ := json.Marshal(wire.GetAttrRequest{Inode: 999})
	conns := make([]net.Conn, bulkCap)
	for i := 0; i < bulkCap; i++ {
		c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
		conns[i] = c
		if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassBulk, DeadlineMs: 10000, Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < bulkCap; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d/%d bulk requests started", i, bulkCap)
		}
	}

	ctl, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	// Overflowing bulk fails fast with EBUSY.
	t0 := time.Now()
	if r := callClass(t, ctl, wire.ClassBulk, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != uint32(syscall.EBUSY) || time.Since(t0) > 100*time.Millisecond {
		t.Fatalf("bulk overflow: status %d elapsed %s", r.Status, time.Since(t0))
	}
	// Control and meta classes are completely unaffected and finish in < 100 ms.
	t1 := time.Now()
	if r := callClass(t, ctl, wire.ClassCtl, wire.OpStats, nil); r.Status != 0 || time.Since(t1) > 100*time.Millisecond {
		t.Fatalf("ctl stats under saturated bulk: status %d elapsed %s", r.Status, time.Since(t1))
	}
	t2 := time.Now()
	if r := callClass(t, ctl, wire.ClassCtl, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != 0 || time.Since(t2) > 100*time.Millisecond {
		t.Fatalf("ctl getattr under saturated bulk: status %d elapsed %s", r.Status, time.Since(t2))
	}
	t3 := time.Now()
	if r := callClass(t, ctl, wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}); r.Status != 0 || time.Since(t3) > 100*time.Millisecond {
		t.Fatalf("meta getattr under saturated bulk: status %d elapsed %s", r.Status, time.Since(t3))
	}

	close(block)
	for _, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = wire.ReadReply(c)
	}
}

func TestClientDisconnectCancelsHandler(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	started := make(chan struct{}, 1)
	canceled := make(chan time.Time, 1)
	_, path := serve(t, Config{
		Engine: fakeEngine{
			block:    block,
			onStart:  func(uint64) { started <- struct{}{} },
			onCancel: func(uint64) { canceled <- time.Now() },
		},
	})
	c, r := dialHello(t, path, testToken, wire.ProtoMajor)
	if r.Status != 0 {
		t.Fatalf("hello status %d", r.Status)
	}
	b, _ := json.Marshal(wire.GetAttrRequest{Inode: 1})
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassMeta, DeadlineMs: 30000, Body: b}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	closedAt := time.Now()
	_ = c.Close()
	select {
	case at := <-canceled:
		if dt := at.Sub(closedAt); dt > 200*time.Millisecond {
			t.Fatalf("handler ctx canceled after %s, want < 200ms", dt)
		}
	case <-time.After(time.Second):
		t.Fatal("handler ctx was not canceled after client disconnect")
	}
}

func TestKeepAliveAndPipelinedRequestsUnscathed(t *testing.T) {
	_, path := serve(t, Config{})
	c, r := dialHello(t, path, testToken, wire.ProtoMajor)
	if r.Status != 0 {
		t.Fatalf("hello status %d", r.Status)
	}
	// Sequential keep-alive calls.
	for i := uint64(1); i <= 5; i++ {
		rep := callClass(t, c, wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: i})
		var a wire.Attr
		if rep.Status != 0 || json.Unmarshal(rep.Body, &a) != nil || a.Inode != i {
			t.Fatalf("seq %d: status=%d attr=%+v", i, rep.Status, a)
		}
	}
	// Back-to-back pipelined requests on the same connection must not corrupt framing.
	b1, _ := json.Marshal(wire.GetAttrRequest{Inode: 10})
	b2, _ := json.Marshal(wire.GetAttrRequest{Inode: 20})
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassMeta, Body: b1}); err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassMeta, Body: b2}); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	for _, want := range []uint64{10, 20} {
		rep, err := wire.ReadReply(c)
		var a wire.Attr
		if err != nil || rep.Status != 0 || json.Unmarshal(rep.Body, &a) != nil || a.Inode != want {
			t.Fatalf("pipelined %d: err=%v status=%d attr=%+v", want, err, rep.Status, a)
		}
	}
	// Concurrent readers/writers stress across connections under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			cc, _ := dialHello(t, path, testToken, wire.ProtoMajor)
			for k := uint64(1); k <= 5; k++ {
				rep := callClass(t, cc, wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: id*10 + k})
				if rep.Status != 0 {
					t.Errorf("concurrent %d/%d: status %d", id, k, rep.Status)
				}
			}
		}(uint64(g + 1))
	}
	wg.Wait()
}
