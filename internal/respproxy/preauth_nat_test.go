package respproxy

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitPreAuthZero(t *testing.T, p *Proxy) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		tot := p.preAuthTotal
		nIP := len(p.preAuth)
		p.mu.Unlock()
		if tot == 0 && nIP == 0 && p.Stats.conns.Load() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.mu.Lock()
	tot, nIP := p.preAuthTotal, len(p.preAuth)
	p.mu.Unlock()
	t.Fatalf("pre-auth / conn counters did not return to 0: preAuthTotal=%d preAuthIPs=%d conns=%d",
		tot, nIP, p.Stats.conns.Load())
}

// TestPreAuthSilentSocketsDoNotStarveNATLogin verifies LINK-3: when one client
// behind a shared NAT leaves 16+ dead/silent TCP connections (or partial
// Slowloris frames) that never send AUTH/HELLO, another client from the same IP
// still connects and authenticates in well under 1 s, and all counters return
// to exact 0 on disconnect.
func TestPreAuthSilentSocketsDoNotStarveNATLogin(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxPreAuthPerIP = 16
		c.PreAuthTimeout = 10 * time.Second
	})

	// Simulate Mac 1 dying mid-connect: 24 silent half-open TCP sockets + 4
	// partial Slowloris frames from the same IP, exceeding MaxPreAuthPerIP (16).
	var dead []net.Conn
	defer func() {
		for _, c := range dead {
			c.Close()
		}
	}()
	for i := 0; i < 24; i++ {
		c, err := net.Dial("tcp", tp.addr)
		if err != nil {
			t.Fatalf("dial silent %d: %v", i, err)
		}
		dead = append(dead, c)
	}
	for i := 0; i < 4; i++ {
		c, err := net.Dial("tcp", tp.addr)
		if err != nil {
			t.Fatalf("dial partial %d: %v", i, err)
		}
		if _, err := c.Write([]byte("*3\r\n$4\r\nAU")); err != nil {
			t.Fatalf("write partial %d: %v", i, err)
		}
		dead = append(dead, c)
	}
	// Wait until the proxy has accepted all 28 dead/silent sockets.
	for end := time.Now().Add(3 * time.Second); tp.Stats.conns.Load() < 28; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("proxy accepted only %d/28 silent sockets", tp.Stats.conns.Load())
		}
	}

	// Healthy Mac 2 connects from the same IP using AUTH and must finish < 1 s.
	t0 := time.Now()
	macAuth := tp.raw(t)
	v := macAuth.do("AUTH", "mac1", passOf("mac1"))
	if string(v.Str) != "OK" {
		t.Fatalf("healthy AUTH behind dead NAT sockets: %s", show(v))
	}
	if v := macAuth.do("PING"); string(v.Str) != "PONG" {
		t.Fatalf("healthy PING: %s", show(v))
	}
	if d := time.Since(t0); d >= time.Second {
		t.Fatalf("healthy Mac AUTH took %v with silent sockets open, want < 1s", d)
	}

	// Healthy Mac 3 connects from the same IP using HELLO 3 AUTH and must finish < 1 s.
	t1 := time.Now()
	macHello := tp.raw(t)
	hv := macHello.do("HELLO", "3", "AUTH", "mac2", passOf("mac2"))
	if hv.Type != '%' && hv.Type != '*' {
		t.Fatalf("healthy HELLO 3 AUTH behind dead NAT sockets: %s", show(hv))
	}
	if v := macHello.do("PING"); string(v.Str) != "PONG" {
		t.Fatalf("healthy HELLO PING: %s", show(v))
	}
	if d := time.Since(t1); d >= time.Second {
		t.Fatalf("healthy Mac HELLO 3 AUTH took %v with silent sockets open, want < 1s", d)
	}

	// Also verify HELLO 3 without AUTH replies AUTH_REQUIRED without starving slots.
	probe := tp.raw(t)
	if pv := probe.do("HELLO", "3"); !isDeny(pv, ReasonAuthRequired) {
		t.Fatalf("HELLO 3 without AUTH: got %s, want AUTH_REQUIRED", show(pv))
	}

	// Close everything and confirm exact zero counters.
	macAuth.c.Close()
	macHello.c.Close()
	probe.c.Close()
	for _, c := range dead {
		c.Close()
	}
	dead = nil
	waitPreAuthZero(t, tp.Proxy)
}

// TestPreAuthFailedThenSilentDoesNotHoldSlot verifies that a connection whose
// AUTH failed and then went silent releases its per-IP auth slot immediately.
func TestPreAuthFailedThenSilentDoesNotHoldSlot(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxPreAuthPerIP = 2
		c.PreAuthTimeout = 10 * time.Second
	})

	var failed []*rawConn
	for i := 0; i < 4; i++ {
		rc := tp.raw(t)
		v := rc.do("AUTH", "mac2", fmt.Sprintf("wrong-%d", i))
		if v.Type != '-' || !strings.Contains(string(v.Str), "WRONGPASS") {
			t.Fatalf("expected WRONGPASS, got %s", show(v))
		}
		failed = append(failed, rc) // keep TCP socket open and silent
	}

	t0 := time.Now()
	ok := tp.raw(t)
	if v := ok.do("AUTH", "mac1", passOf("mac1")); string(v.Str) != "OK" {
		t.Fatalf("healthy AUTH after failed-then-silent peers: %s", show(v))
	}
	if d := time.Since(t0); d >= time.Second {
		t.Fatalf("healthy AUTH took %v, want < 1s", d)
	}

	ok.c.Close()
	for _, rc := range failed {
		rc.c.Close()
	}
	waitPreAuthZero(t, tp.Proxy)
}

// TestPreAuthActiveAuthFloodStillCappedAndThrottled verifies the LINK-3
// security invariants: active AUTH/HELLO attempts remain strictly capped at
// MaxPreAuthPerIP, excess connections beyond MaxPreAuthQueuePerIP are refused,
// bogus AUTH floods remain Argon2-bounded and throttled, and counters return to
// exact 0 on disconnect.
func TestPreAuthActiveAuthFloodStillCappedAndThrottled(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxPreAuthPerIP = 2
		c.MaxPreAuthQueuePerIP = 4
		c.PreAuthTimeout = 3 * time.Second
	})

	// Hold 2 active AUTH attempts inside beforeCommit to occupy both slots of MaxPreAuthPerIP=2.
	var active atomic.Int32
	var maxObserved atomic.Int32
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	tp.Auth.beforeCommit = func() {
		cur := active.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		active.Add(-1)
	}

	c1 := tp.raw(t)
	c2 := tp.raw(t)
	c3 := tp.raw(t)
	c4 := tp.raw(t)
	// 5th connection exceeds MaxPreAuthQueuePerIP (4) and must be closed immediately.
	c5, err := net.Dial("tcp", tp.addr)
	if err != nil {
		t.Fatalf("dial c5: %v", err)
	}
	defer c5.Close()
	c5.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := c5.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("5th connection beyond MaxPreAuthQueuePerIP not refused: err=%v", err)
	}

	var wg sync.WaitGroup
	results := make([]Value, 4)
	conns := []*rawConn{c1, c2, c3, c4}
	users := []string{"mac1", "mac2", "farm1", "mgr1"}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = conns[idx].do("AUTH", users[idx], passOf(users[idx]))
		}(i)
	}

	// Exactly 2 active AUTHs enter; the other 2 must wait while slots are full.
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatalf("active AUTH %d never entered authenticator", i)
		}
	}
	select {
	case <-entered:
		t.Fatal("more than MaxPreAuthPerIP (2) concurrent AUTHs entered authenticator")
	case <-time.After(250 * time.Millisecond):
	}
	if m := maxObserved.Load(); m != 2 {
		t.Fatalf("max concurrent AUTHs = %d, want 2", m)
	}

	// Release all; remaining 2 queued AUTHs must now complete cleanly.
	close(release)
	wg.Wait()
	for i, v := range results {
		if string(v.Str) != "OK" {
			t.Fatalf("conn %d AUTH failed: %s", i, show(v))
		}
	}
	for _, rc := range conns {
		rc.c.Close()
	}
	tp.Auth.beforeCommit = nil
	waitPreAuthZero(t, tp.Proxy)

	// Bogus AUTH flood must still be throttled after throttleFree failures
	// without burning unbounded Argon2 verifications.
	beforeVerify := tp.Auth.verifications.Load()
	flood := tp.raw(t)
	for i := 0; i < throttleFree+5; i++ {
		v := flood.do("AUTH", "mac1", fmt.Sprintf("bogus-%d", i))
		if v.Type != '-' || !strings.Contains(string(v.Str), "WRONGPASS") {
			t.Fatalf("flood attempt %d: got %s, want WRONGPASS", i, show(v))
		}
	}
	flood.c.Close()
	if got := tp.Stats.authThrottled.Load(); got < 5 {
		t.Fatalf("authThrottled = %d, want >= 5 (brute-force throttle broken)", got)
	}
	if delta := tp.Auth.verifications.Load() - beforeVerify; delta > throttleFree {
		t.Fatalf("argon2 verifications during flood = %d, want <= %d", delta, throttleFree)
	}
	waitPreAuthZero(t, tp.Proxy)
}

// TestPreAuthDefaultPerIPCapStrictlyBelowTotal verifies Finding 3.1:
// default MaxPreAuthQueuePerIP is strictly less than default MaxPreAuthTotal
// (so one attacker IP cannot exhaust all global pre-auth slots and starve
// other IPs), while still giving a single IP generous burst headroom above
// MaxPreAuthPerIP.
func TestPreAuthDefaultPerIPCapStrictlyBelowTotal(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	def := startProxy(t, addr, ModeEnforce)
	if def.cfg.MaxPreAuthQueuePerIP >= def.cfg.MaxPreAuthTotal {
		t.Fatalf("default MaxPreAuthQueuePerIP (%d) must be strictly < MaxPreAuthTotal (%d)",
			def.cfg.MaxPreAuthQueuePerIP, def.cfg.MaxPreAuthTotal)
	}
	if def.cfg.MaxPreAuthQueuePerIP <= def.cfg.MaxPreAuthPerIP {
		t.Fatalf("default MaxPreAuthQueuePerIP (%d) must exceed MaxPreAuthPerIP (%d)",
			def.cfg.MaxPreAuthQueuePerIP, def.cfg.MaxPreAuthPerIP)
	}

	// Cross-IP isolation: IP A saturating MaxPreAuthQueuePerIP must NOT block
	// IP B from connecting and authenticating. Use pipeListener with distinct
	// remote IPs so the test works on macOS (where 127.0.0.2 is not bound on lo0).
	ps := principalsForTest(t)
	p, err := New(Config{
		Upstream:             addr,
		Principals:           ps,
		Mode:                 ModeEnforce,
		VolumeDB:             testDB,
		AllowedDBs:           []int{testDB},
		MaxPreAuthPerIP:      2,
		MaxPreAuthQueuePerIP: 4,
		MaxPreAuthTotal:      8,
		PreAuthTimeout:       5 * time.Second,
		Logf:                 func(string, ...any) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	ln := newPipeListener()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = p.Serve(ln)
	}()
	t.Cleanup(func() {
		p.Close()
		<-serveDone
	})
	dialFrom := func(ip net.IP, port int) net.Conn {
		srv, cli := net.Pipe()
		ln.ch <- &addrPipeConn{Conn: srv, remote: &net.TCPAddr{IP: ip, Port: port}}
		return cli
	}
	ipAAddr := net.IPv4(198, 51, 100, 1)
	ipBAddr := net.IPv4(198, 51, 100, 2)
	var ipA []net.Conn
	defer func() {
		for _, c := range ipA {
			c.Close()
		}
	}()
	for i := 0; i < 4; i++ {
		ipA = append(ipA, dialFrom(ipAAddr, 41000+i))
	}
	for end := time.Now().Add(3 * time.Second); p.Stats.conns.Load() < 4; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("proxy accepted only %d/4 IP A sockets", p.Stats.conns.Load())
		}
	}
	// 5th socket from IP A must be refused by MaxPreAuthQueuePerIP.
	extraA := dialFrom(ipAAddr, 41004)
	defer extraA.Close()
	extraA.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := extraA.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("5th connection from IP A beyond MaxPreAuthQueuePerIP not refused: err=%v", err)
	}

	// IP B connects and authenticates cleanly because IP A cannot consume
	// MaxPreAuthTotal.
	cB := dialFrom(ipBAddr, 42001)
	rcB := &rawConn{t: t, c: cB, r: bufio.NewReader(cB), w: bufio.NewWriter(cB)}
	if v := rcB.do("AUTH", "mac1", passOf("mac1")); string(v.Str) != "OK" {
		t.Fatalf("IP B AUTH while IP A saturated per-IP queue: %s", show(v))
	}
	if v := rcB.do("PING"); string(v.Str) != "PONG" {
		t.Fatalf("IP B PING: %s", show(v))
	}
	cB.Close()
	for _, c := range ipA {
		c.Close()
	}
	ipA = nil
	waitPreAuthZero(t, p)
}

type pipeListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{ch: make(chan net.Conn, 16), closed: make(chan struct{})}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }

type addrPipeConn struct {
	net.Conn
	remote net.Addr
}

func (a *addrPipeConn) RemoteAddr() net.Addr { return a.remote }

// TestPreAuthWriteDeadlineClosesStalledNonReader verifies Finding 3.2: a
// pre-auth client that sends AUTH (wrong password) or PING and refuses to read
// its reply cannot block cw.Flush() past PreAuthTimeout or keep holding
// preAuthSlot / preAuthTotal.
func TestPreAuthWriteDeadlineClosesStalledNonReader(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	ps := principalsForTest(t)
	p, err := New(Config{
		Upstream:        addr,
		Principals:      ps,
		Mode:            ModeEnforce,
		VolumeDB:        testDB,
		AllowedDBs:      []int{testDB},
		PreAuthTimeout:  300 * time.Millisecond,
		MaxPreAuthPerIP: 1,
		Logf:            func(string, ...any) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	ln := newPipeListener()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = p.Serve(ln)
	}()
	t.Cleanup(func() {
		p.Close()
		<-serveDone
	})

	// Feed a synchronous net.Pipe connection that writes a bad AUTH and NEVER
	// reads the WRONGPASS reply: server's cw.Flush() blocks until WriteDeadline
	// expires. Without SetDeadline(deadline), this hangs forever holding the
	// sole MaxPreAuthPerIP=1 slot and preAuthTotal.
	srv, cli := net.Pipe()
	defer cli.Close()
	ln.ch <- &addrPipeConn{Conn: srv, remote: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40001}}

	w := bufio.NewWriter(cli)
	WriteCommand(w, strArgs("AUTH", "mac1", "wrong-pass"))
	if err := w.Flush(); err != nil {
		t.Fatalf("client write bad AUTH: %v", err)
	}

	// The stalled non-reader must be torn down shortly after PreAuthTimeout (300ms)
	// and release both preAuthSlot and preAuthTotal (exact 0 counters).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		tot := p.preAuthTotal
		p.mu.Unlock()
		if tot == 0 && p.Stats.conns.Load() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	p.mu.Lock()
	tot, nIP := p.preAuthTotal, len(p.preAuth)
	p.mu.Unlock()
	if tot != 0 || nIP != 0 || p.Stats.conns.Load() != 0 {
		t.Fatalf("stalled non-reader held pre-auth past deadline: preAuthTotal=%d preAuthIPs=%d conns=%d",
			tot, nIP, p.Stats.conns.Load())
	}

	// A subsequent healthy client on the same IP authenticates immediately
	// (proving the sole preAuthSlot was released).
	srv2, cli2 := net.Pipe()
	defer cli2.Close()
	ln.ch <- &addrPipeConn{Conn: srv2, remote: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40002}}
	rc2 := &rawConn{t: t, c: cli2, r: bufio.NewReader(cli2), w: bufio.NewWriter(cli2)}
	if v := rc2.do("AUTH", "mac1", passOf("mac1")); string(v.Str) != "OK" {
		t.Fatalf("healthy AUTH after stalled non-reader timed out: %s", show(v))
	}
	if v := rc2.do("PING"); string(v.Str) != "PONG" {
		t.Fatalf("healthy PING: %s", show(v))
	}
	cli2.Close()
	waitPreAuthZero(t, p)
}
