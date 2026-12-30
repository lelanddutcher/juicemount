package respproxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// D-M8 Form A (slow Redis ~10 s singleton renewal stability)

// TestDM8SlowRedisSingletonRenewalSurvives10sStall proves that under default
// singleton settings, a ~10 s slow Redis turn delays renewal without tripping
// the 5 s sideTimeout or falsely declaring ownership loss and shutting down
// the proxy for everybody.
func TestDM8SlowRedisSingletonRenewalSurvives10sStall(t *testing.T) {
	if testing.Short() {
		t.Skip("10 s slow-Redis stall test skipped in -short mode")
	}
	var renewals atomic.Int32
	var stallDone atomic.Bool
	p := singletonScripted(t, 0, 0, func(a [][]byte) string {
		if string(a[0]) == "SET" {
			return "+OK\r\n"
		}
		if len(a) > 1 && string(a[1]) == renewLua {
			if renewals.Add(1) == 1 {
				// Simulate a 10 s slow Redis turn (exceeds old 5 s sideTimeout
				// and old 8 s fence window on 10 s TTL).
				time.Sleep(10 * time.Second)
				stallDone.Store(true)
			}
			return ":1\r\n"
		}
		return ":1\r\n"
	})
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	// Wait until the 10 s stall completes and a fast follow-up renewal succeeds.
	deadline := time.Now().Add(18 * time.Second)
	for renewals.Load() < 2 {
		if p.closed.Load() || p.fenced() {
			t.Fatalf("proxy closed/fenced during 10 s slow Redis stall (closed=%v fenced=%v renewals=%d)",
				p.closed.Load(), p.fenced(), renewals.Load())
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for renewal recovery after 10 s stall (renewals=%d stallDone=%v)",
				renewals.Load(), stallDone.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if p.fenced() || p.closed.Load() {
		t.Fatalf("proxy did not remain healthy after 10 s stall (closed=%v fenced=%v)", p.closed.Load(), p.fenced())
	}
}

// TestDM8SingletonCloseDoesNotHangDuringSlowRenewal proves Close() cancels an
// in-flight slow renewal RPC immediately instead of blocking for the full
// adaptive renewal deadline.
func TestDM8SingletonCloseDoesNotHangDuringSlowRenewal(t *testing.T) {
	renewStarted := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var once sync.Once
	p := singletonScripted(t, 30*time.Second, 50*time.Millisecond, func(a [][]byte) string {
		if string(a[0]) == "SET" {
			return "+OK\r\n"
		}
		if len(a) > 1 && string(a[1]) == renewLua {
			once.Do(func() { close(renewStarted) })
			<-release
			return ":1\r\n"
		}
		return ":1\r\n"
	})
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-renewStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("renewal did not start")
	}
	start := time.Now()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	<-p.Done()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Close blocked for %v while renewal was stalled", d)
	}
}

// TestDM8SlowRedisTransientFailureRetriesPromptly proves a transient renewal
// error retries quickly (minRenewRetry) instead of sleeping a full
// SingletonRenew interval and letting the ownership proof expire.
func TestDM8SlowRedisTransientFailureRetriesPromptly(t *testing.T) {
	var renewals atomic.Int32
	p := singletonScripted(t, 2*time.Second, 900*time.Millisecond, func(a [][]byte) string {
		if string(a[0]) == "SET" {
			return "+OK\r\n"
		}
		if len(a) > 1 && string(a[1]) == renewLua {
			if renewals.Add(1) == 1 {
				// Fails at ~900 ms; waiting another full 900 ms SingletonRenew
				// would exceed the 1.6 s proof window (2 s - 0.4 s) and close.
				return ""
			}
			return ":1\r\n"
		}
		return ":1\r\n"
	})
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for renewals.Load() < 2 {
		if p.closed.Load() || p.fenced() {
			t.Fatalf("transient renewal failure killed proxy instead of retrying promptly (renewals=%d)", renewals.Load())
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for prompt retry (renewals=%d)", renewals.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if p.fenced() || p.closed.Load() {
		t.Fatalf("proxy closed/fenced after prompt retry (closed=%v fenced=%v)", p.closed.Load(), p.fenced())
	}
}

// ---------------------------------------------------------------------------
// D-M8 Form A1 (reads/scans queued inside MULTI + costly reads)

func TestDM8FormA1ReadsInTransactionAndCostlyReads(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	rdb.Set(ctx, "i1", "ok", 0)
	rdb.HSet(ctx, "d3", "f1", "123456789")
	rdb.HSet(ctx, "dirQuota", "3", "0123456789abcdef")

	tp := startProxy(t, addr, ModeEnforce, func(c *Config) { c.Singleton = true })

	t.Run("scan_in_multi_refused", func(t *testing.T) {
		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("MULTI")
		for i := 0; i < 20; i++ {
			rc.send("SCAN", "0", "MATCH", "zz*nomatch", "COUNT", "10000")
		}
		rc.send("EXEC")
		rc.flush()
		mustOK(t, rc.read(), "MULTI")
		first := rc.read()
		if first.Type != '-' || !strings.Contains(string(first.Str), "not allowed inside MULTI") {
			t.Fatalf("first SCAN in MULTI: got %c %q, want refusal", first.Type, first.Str)
		}
		for i := 1; i < 20; i++ {
			rc.read() // poisoned +QUEUED placeholders
		}
		mustDeny(t, rc.read(), ReasonAdminOnly, "EXEC after SCAN in MULTI")
	})

	t.Run("heavy_reads_in_multi_capped", func(t *testing.T) {
		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("MULTI")
		for i := 0; i < defaultMaxTxnHeavyReads+2; i++ {
			rc.send("HGETALL", "d3")
		}
		rc.send("EXEC")
		rc.flush()
		mustOK(t, rc.read(), "MULTI")
		var refused bool
		for i := 0; i < defaultMaxTxnHeavyReads+2; i++ {
			v := rc.read()
			if i == defaultMaxTxnHeavyReads && v.Type == '-' && strings.Contains(string(v.Str), "too many heavy reads") {
				refused = true
			}
		}
		if !refused {
			t.Fatal("excess HGETALL inside MULTI was not refused at cap")
		}
		mustDeny(t, rc.read(), ReasonAdminOnly, "EXEC after excess heavy reads")
	})

	t.Run("point_reads_in_multi_capped", func(t *testing.T) {
		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("MULTI")
		for i := 0; i < defaultMaxTxnReads+2; i++ {
			rc.send("GET", "i1")
		}
		rc.send("EXEC")
		rc.flush()
		mustOK(t, rc.read(), "MULTI")
		var refused bool
		for i := 0; i < defaultMaxTxnReads+2; i++ {
			v := rc.read()
			if i == defaultMaxTxnReads && v.Type == '-' && strings.Contains(string(v.Str), "too many reads") {
				refused = true
			}
		}
		if !refused {
			t.Fatal("excess GET inside MULTI was not refused at cap")
		}
		mustDeny(t, rc.read(), ReasonAdminOnly, "EXEC after excess reads")
	})

	t.Run("legitimate_small_reads_in_multi_allowed", func(t *testing.T) {
		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("MULTI")
		rc.send("HGET", "dirQuota", "3")
		rc.send("HGET", "dirQuotaUsedSpace", "3")
		rc.send("HGET", "dirQuotaUsedInodes", "3")
		rc.send("EXEC")
		rc.flush()
		mustOK(t, rc.read(), "MULTI")
		for i := 0; i < 3; i++ {
			mustOK(t, rc.read(), "QUEUED")
		}
		v := rc.read()
		if v.Type != '*' || len(v.Elems) != 3 {
			t.Fatalf("doGetQuota MULTI reply: %+v", v)
		}
	})

	t.Run("costly_reads_admin_only", func(t *testing.T) {
		mac := tp.raw(t)
		mac.login("mac1")
		dav := tp.raw(t)
		dav.login("dav1")
		adm := tp.raw(t)
		adm.login("admin1")

		bad := [][]string{
			{"KEYS", "*"},
			{"RANDOMKEY"},
			{"COMMAND"},
			{"SCAN", "0", "COUNT", "10001"},
			{"HSCAN", "d3", "0", "COUNT", "10001"},
			{"HGETALL", "sliceRef"},
			{"HKEYS", "delSlices"},
		}
		for _, cmd := range bad {
			mustDeny(t, mac.do(cmd...), ReasonAdminOnly, "mac "+strings.Join(cmd, " "))
			mustDeny(t, dav.do(cmd...), ReasonAdminOnly, "dav "+strings.Join(cmd, " "))
			mustOK(t, adm.do(cmd...), "admin "+strings.Join(cmd, " "))
		}
		// Allowed client reads still work.
		mustOK(t, mac.do("SCAN", "0", "COUNT", "10000"), "mac SCAN 10000")
		mustOK(t, dav.do("HSCAN", "d3", "0", "COUNT", "10000"), "dav HSCAN 10000")
		mustOK(t, dav.do("HGETALL", "d3"), "dav HGETALL d3")
	})

	// Admin may still run SCAN inside MULTI.
	t.Run("admin_scan_in_multi_allowed", func(t *testing.T) {
		adm := tp.raw(t)
		adm.login("admin1")
		adm.send("MULTI")
		adm.send("SCAN", "0", "COUNT", "10")
		adm.send("EXEC")
		adm.flush()
		mustOK(t, adm.read(), "MULTI")
		mustOK(t, adm.read(), "QUEUED")
		v := adm.read()
		if v.Type != '*' || len(v.Elems) != 1 {
			t.Fatalf("admin SCAN in MULTI reply: %+v", v)
		}
	})
}

// ---------------------------------------------------------------------------
// D-M8 Forms A2 & A3 (per-principal heavy-read pacing + pipeline safety)

// startSlowReadMockRedis serves minimal RESP on TCP, sleeping slowDelay on
// SCAN/HGETALL while tracking peak concurrent heavy reads in flight.
func startSlowReadMockRedis(t *testing.T, slowDelay time.Duration) (addr string, peakHeavy *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var cur, peak atomic.Int32
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := map[net.Conn]struct{}{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns[c] = struct{}{}
			mu.Unlock()
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				r := bufio.NewReader(c)
				w := bufio.NewWriter(c)
				for {
					args, err := ReadCommand(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					cmd := strings.ToUpper(string(args[0]))
					var reply string
					switch cmd {
					case "PING":
						reply = "+PONG\r\n"
					case "CLIENT":
						if len(args) >= 2 && strings.EqualFold(string(args[1]), "ID") {
							reply = ":1\r\n"
						} else {
							reply = "+OK\r\n"
						}
					case "SELECT", "SET":
						reply = "+OK\r\n"
					case "HGET":
						reply = "$-1\r\n"
					case "INFO":
						reply = "$32\r\nrun_id:mockrunid12345678901234\r\n\r\n"
					case "GET":
						reply = "$2\r\nok\r\n"
					case "EVAL":
						reply = ":1\r\n"
					case "SCAN":
						n := cur.Add(1)
						for {
							p := peak.Load()
							if n <= p || peak.CompareAndSwap(p, n) {
								break
							}
						}
						time.Sleep(slowDelay)
						cur.Add(-1)
						reply = "*2\r\n$1\r\n0\r\n*0\r\n"
					case "HGETALL":
						n := cur.Add(1)
						for {
							p := peak.Load()
							if n <= p || peak.CompareAndSwap(p, n) {
								break
							}
						}
						time.Sleep(slowDelay)
						cur.Add(-1)
						reply = "*2\r\n$2\r\nf1\r\n$1\r\n1\r\n"
					default:
						reply = "+OK\r\n"
					}
					if _, err := w.WriteString(reply); err != nil {
						return
					}
					if r.Buffered() == 0 {
						if err := w.Flush(); err != nil {
							return
						}
					}
				}
			}(c)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().String(), &peak
}

func TestDM8FormA2A3HeavyReadPacingBoundsConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name  string
		conns int
		cmd   []string
	}{
		{"A2_scan_burst", 12, []string{"SCAN", "0", "MATCH", "zz*nomatch", "COUNT", "10000"}},
		{"A3_hgetall_burst", 24, []string{"HGETALL", "d3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upAddr, peak := startSlowReadMockRedis(t, 35*time.Millisecond)
			tp := startProxy(t, upAddr, ModeEnforce, func(c *Config) {
				c.Singleton = true
				c.MaxHeavyReadsPerPrincipal = 4
			})
			victim := tp.raw(t)
			victim.login("mac1")

			var wg sync.WaitGroup
			for i := 0; i < tc.conns; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rc := tp.raw(t)
					rc.login("dav1")
					for j := 0; j < 3; j++ {
						rc.send(tc.cmd...)
					}
					rc.flush()
					for j := 0; j < 3; j++ {
						mustOK(t, rc.read(), tc.name)
					}
				}()
			}
			// While dav1 floods heavy reads, mac1's point reads keep working
			// and the singleton proxy stays up.
			for i := 0; i < 10; i++ {
				v := victim.do("GET", "i1")
				if string(v.Str) != "ok" {
					t.Fatalf("victim GET during %s: %+v", tc.name, v)
				}
				time.Sleep(15 * time.Millisecond)
			}
			wg.Wait()
			if got := peak.Load(); got > 4 {
				t.Fatalf("%s: peak concurrent heavy reads at Redis = %d, want <= 4", tc.name, got)
			}
			if tp.closed.Load() || tp.fenced() {
				t.Fatalf("%s: proxy closed/fenced during burst", tc.name)
			}
		})
	}
}

func TestDM8HeavyReadPipelineAndWedgedClientRecovery(t *testing.T) {
	upAddr, _ := startSlowReadMockRedis(t, 5*time.Millisecond)
	tp := startProxy(t, upAddr, ModeEnforce, func(c *Config) {
		c.MaxHeavyReadsPerPrincipal = 4
		c.HeavyReadWaitTimeout = 200 * time.Millisecond
	})

	// 1. A normal client pipelining 20 heavy reads on one connection completes
	// cleanly in exact order (no deadlock).
	rc := tp.raw(t)
	rc.login("mac1")
	for i := 0; i < 20; i++ {
		rc.send("HGETALL", "d3")
	}
	rc.flush()
	for i := 0; i < 20; i++ {
		v := rc.read()
		if v.Type != '*' || len(v.Elems) != 2 {
			t.Fatalf("pipelined HGETALL #%d: %+v", i, v)
		}
	}

	// 2. A wedged client that holds heavy-read slots and stops reading is
	// disconnected after HeavyReadWaitTimeout and returns all slots cleanly.
	slowAddr, _ := startSlowReadMockRedis(t, 500*time.Millisecond)
	tp2 := startProxy(t, slowAddr, ModeEnforce, func(c *Config) {
		c.MaxHeavyReadsPerPrincipal = 2
		c.HeavyReadWaitTimeout = 150 * time.Millisecond
	})
	stalled := tp2.raw(t)
	stalled.login("dav1")
	// Queue more heavy reads than perConn cap (1) without reading replies:
	// the second heavy read waits > 150 ms and disconnects the stalled conn.
	stalled.send("HGETALL", "d3")
	stalled.send("HGETALL", "d3")
	stalled.flush()

	// Wait for stalled connection to be disconnected and release its gate.
	deadline := time.Now().Add(2 * time.Second)
	for {
		tp2.heavyMu.Lock()
		n := len(tp2.heavyReads)
		tp2.heavyMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("heavy-read gate leaked after wedged connection timeout (gates=%d)", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Another connection of the same login still works cleanly.
	fresh := tp2.raw(t)
	fresh.login("dav1")
	mustOK(t, fresh.do("GET", "i1"), "dav1 GET after stalled conn closed")
}

// TestDM8FormA1A2A3LiveRedis runs A1, A2, and A3 shapes against a real Redis
// server with singleton enabled and verifies the proxy stays up and serves
// other clients.
func TestDM8FormA1A2A3LiveRedis(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	// Seed a 2,000-entry directory hash and 5,000 keys so SCAN and HGETALL
	// perform real work in Redis without making the suite slow.
	if err := rdb.Eval(ctx,
		`for i=1,5000 do redis.call('SET','i'..i,'v') end
		 for i=1,2000 do redis.call('HSET','d3','file'..i,'123456789') end
		 return 1`, nil).Err(); err != nil {
		t.Fatal(err)
	}
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.Singleton = true
		c.SingletonTTL = 4 * time.Second
		c.SingletonRenew = 500 * time.Millisecond
	})
	victim := tp.raw(t)
	victim.login("mac2")

	// A1: 1,500 SCANs in one MULTI refused immediately.
	a1 := tp.raw(t)
	a1.login("mac1")
	a1.send("MULTI")
	for i := 0; i < 1500; i++ {
		a1.send("SCAN", "0", "MATCH", "zz*nomatch", "COUNT", "10000")
	}
	a1.send("EXEC")
	a1.flush()
	mustOK(t, a1.read(), "A1 MULTI")
	if v := a1.read(); v.Type != '-' {
		t.Fatalf("A1 first SCAN in MULTI was not refused: %+v", v)
	}
	for i := 1; i < 1500; i++ {
		a1.read()
	}
	mustDeny(t, a1.read(), ReasonAdminOnly, "A1 EXEC")

	// A2 + A3: parallel SCANs and HGETALLs from dav1 while victim probes GET.
	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		cmd := []string{"SCAN", "0", "MATCH", "zz*nomatch", "COUNT", "10000"}
		if i >= 6 {
			cmd = []string{"HGETALL", "d3"}
		}
		wg.Add(1)
		go func(cmd []string) {
			defer wg.Done()
			c, err := net.Dial("tcp", tp.addr)
			if err != nil {
				return
			}
			defer c.Close()
			r, w := bufio.NewReader(c), bufio.NewWriter(c)
			WriteCommand(w, strArgs("AUTH", "dav1", passOf("dav1")))
			WriteCommand(w, strArgs("SELECT", strconv.Itoa(testDB)))
			w.Flush()
			ReadValue(r)
			ReadValue(r)
			for !stop.Load() {
				for j := 0; j < 8; j++ {
					WriteCommand(w, strArgs(cmd...))
				}
				if w.Flush() != nil {
					return
				}
				for j := 0; j < 8; j++ {
					c.SetReadDeadline(time.Now().Add(5 * time.Second))
					if _, err := ReadValue(r); err != nil {
						return
					}
				}
			}
		}(cmd)
	}
	end := time.Now().Add(2 * time.Second)
	for time.Now().Before(end) {
		v := victim.do("GET", "i1")
		if string(v.Str) != "v" {
			t.Fatalf("victim GET during live A2/A3: %+v", v)
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
	if tp.closed.Load() || tp.fenced() {
		t.Fatalf("proxy closed/fenced under live A1/A2/A3 (closed=%v fenced=%v)", tp.closed.Load(), tp.fenced())
	}
}

// ---------------------------------------------------------------------------
// D-M8 Form B (per-login transaction budget + leak-proof return)

func TestDM8FormBOneLoginCannotHoldWholeBudget(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)
	const (
		perTxn   = 256 << 10
		perLogin = 256 << 10
		totalCap = 512 << 10
	)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxTxnBytes = perTxn
		c.MaxTxnPerPrincipal = perLogin
		c.MaxTxnTotal = totalCap
	})

	chunk := strings.Repeat("v", 32<<10)

	// mac1 opens connection 1 and holds ~192 KiB (under 256 KiB per-login cap).
	c1 := tp.raw(t)
	c1.login("mac1")
	mustOK(t, c1.do("MULTI"), "mac1 c1 MULTI")
	for i := 0; i < 6; i++ {
		mustOK(t, c1.do("SET", "x10", chunk), fmt.Sprintf("mac1 c1 SET %d", i))
	}
	heldAfterC1 := tp.TxnHeldByPrincipal("mac1")
	if heldAfterC1 <= 0 || heldAfterC1 > perLogin {
		t.Fatalf("mac1 held after c1 = %d, want in (0, %d]", heldAfterC1, perLogin)
	}

	// mac1 opens connection 2 and tries to grab another 192 KiB -> must fail
	// at per-login cap (256 KiB) rather than taking the 512 KiB global budget.
	c2 := tp.raw(t)
	c2.login("mac1")
	mustOK(t, c2.do("MULTI"), "mac1 c2 MULTI")
	var c2Refused string
	for i := 0; i < 6; i++ {
		v := c2.do("SET", "x10", chunk)
		if v.Type == '-' {
			c2Refused = string(v.Str)
			break
		}
	}
	if !strings.Contains(c2Refused, "too many large transactions are open for this login") {
		t.Fatalf("mac1 c2 refusal = %q, want per-login budget refusal", c2Refused)
	}
	if got := tp.TxnHeldByPrincipal("mac1"); got > perLogin {
		t.Fatalf("mac1 exceeded per-login budget: held=%d cap=%d", got, perLogin)
	}
	if got := tp.TxnHeld(); got > perLogin {
		t.Fatalf("single login consumed > perLogin of global budget: global=%d perLogin=%d", got, perLogin)
	}

	// Meanwhile mac2 runs a 160 KiB transaction (> txnFree) -> MUST SUCCEED.
	mac2 := tp.raw(t)
	mac2.login("mac2")
	mac2.send("MULTI")
	for i := 0; i < 5; i++ {
		mac2.send("SET", "i10", chunk)
	}
	mac2.send("EXEC")
	mac2.flush()
	mustOK(t, mac2.read(), "mac2 MULTI")
	for i := 0; i < 5; i++ {
		mustOK(t, mac2.read(), fmt.Sprintf("mac2 QUEUED %d", i))
	}
	if v := mac2.read(); v.Type != '*' || len(v.Elems) != 5 {
		t.Fatalf("mac2 large transaction blocked by mac1: %+v", v)
	}

	// Now mac2 holds ~224 KiB open too so mac1+mac2 fill nearly all of totalCap.
	mac2Hold := tp.raw(t)
	mac2Hold.login("mac2")
	mustOK(t, mac2Hold.do("MULTI"), "mac2Hold MULTI")
	for i := 0; i < 7; i++ {
		mustOK(t, mac2Hold.do("SET", "x11", chunk), fmt.Sprintf("mac2Hold SET %d", i))
	}
	// A 3rd login (mgr1) can still run small transactions (<= 32 KiB txnFree).
	mgr := tp.raw(t)
	mgr.login("mgr1")
	mgr.send("MULTI")
	mgr.send("SET", "i11", strings.Repeat("s", 8<<10))
	mgr.send("EXEC")
	mgr.flush()
	mustOK(t, mgr.read(), "mgr small MULTI")
	mustOK(t, mgr.read(), "mgr small QUEUED")
	if v := mgr.read(); v.Type != '*' || len(v.Elems) != 1 {
		t.Fatalf("mgr small txn refused while global budget nearly full: %+v", v)
	}
	// A large transaction from mgr1 hits global MaxTxnTotal cleanly.
	mustOK(t, mgr.do("MULTI"), "mgr large MULTI")
	var globalRefused string
	for i := 0; i < 6; i++ {
		v := mgr.do("SET", "x12", chunk)
		if v.Type == '-' {
			globalRefused = string(v.Str)
			break
		}
	}
	if !strings.Contains(globalRefused, "too many large transactions are open") {
		t.Fatalf("mgr large refusal = %q, want global budget refusal", globalRefused)
	}
	mustDeny(t, mgr.do("EXEC"), ReasonUnknownKey, "mgr refused EXEC")

	// Read-only login (dav1) is capped at txnFree (32 KiB).
	dav := tp.raw(t)
	dav.login("dav1")
	mustOK(t, dav.do("MULTI"), "dav MULTI")
	if v := dav.do("SET", "x13", strings.Repeat("d", 36<<10)); v.Type != '-' || !strings.Contains(string(v.Str), "transaction is too large") {
		t.Fatalf("dav1 over txnFree: %+v", v)
	}
	mustDeny(t, dav.do("EXEC"), ReasonUnknownKey, "dav refused EXEC")

	// Close holding connections -> budget returns to exact 0.
	c1.c.Close()
	c2.c.Close()
	mac2Hold.c.Close()
	deadline := time.Now().Add(5 * time.Second)
	for tp.TxnHeld() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := tp.TxnHeld(); got != 0 {
		t.Fatalf("global txnHeld not returned to 0: %d", got)
	}
	if got := tp.TxnHeldByPrincipal("mac1"); got != 0 {
		t.Fatalf("mac1 txnHeld not returned to 0: %d", got)
	}
	if got := tp.TxnHeldByPrincipal("mac2"); got != 0 {
		t.Fatalf("mac2 txnHeld not returned to 0: %d", got)
	}
}

func TestDM8FormBTransactionBudgetReturnedAllExitPaths(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxTxnBytes = 256 << 10
		c.MaxTxnPerPrincipal = 256 << 10
		c.MaxTxnTotal = 512 << 10
	})
	payload := strings.Repeat("p", 48<<10) // > txnFree (32 KiB), charges budget

	waitZero := func(what string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for tp.TxnHeld() != 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if tp.TxnHeld() != 0 || tp.TxnHeldByPrincipal("mac1") != 0 {
			t.Fatalf("%s: budget leaked: total=%d mac1=%d", what, tp.TxnHeld(), tp.TxnHeldByPrincipal("mac1"))
		}
	}

	rc := tp.raw(t)
	rc.login("mac1")

	// 1. Committed EXEC.
	mustOK(t, rc.do("MULTI"), "commit MULTI")
	mustOK(t, rc.do("SET", "i20", payload), "commit SET")
	if v := rc.do("EXEC"); v.Type != '*' {
		t.Fatalf("commit EXEC: %+v", v)
	}
	waitZero("committed EXEC")

	// 2. WATCH-aborted EXEC.
	mustOK(t, rc.do("WATCH", "i20"), "WATCH")
	rdb.Set(ctx5(t), "i20", "changed", 0)
	mustOK(t, rc.do("MULTI"), "abort MULTI")
	mustOK(t, rc.do("SET", "i20", payload), "abort SET")
	if v := rc.do("EXEC"); !v.Null {
		t.Fatalf("WATCH-aborted EXEC: %+v", v)
	}
	waitZero("WATCH-aborted EXEC")

	// 3. Guard-refused EXEC.
	mustOK(t, rc.do("MULTI"), "deny MULTI")
	mustOK(t, rc.do("SET", "setting", payload), "deny SET")
	mustDeny(t, rc.do("EXEC"), ReasonAdminOnly, "guard-refused EXEC")
	waitZero("guard-refused EXEC")

	// 4. DISCARD.
	mustOK(t, rc.do("MULTI"), "discard MULTI")
	mustOK(t, rc.do("SET", "i20", payload), "discard SET")
	mustOK(t, rc.do("DISCARD"), "DISCARD")
	waitZero("DISCARD")

	// 5. Poisoned inside MULTI.
	mustOK(t, rc.do("MULTI"), "poison MULTI")
	mustOK(t, rc.do("SET", "i20", payload), "poison SET")
	if v := rc.do("SELECT", strconv.Itoa(testDB)); v.Type != '-' {
		t.Fatalf("SELECT in MULTI: %+v", v)
	}
	waitZero("poison dropHeld before EXEC")
	mustDeny(t, rc.do("EXEC"), ReasonUnknownKey, "poison EXEC")
	waitZero("poison EXEC")

	// 6. Oversize refusal inside MULTI.
	mustOK(t, rc.do("MULTI"), "oversize MULTI")
	mustOK(t, rc.do("SET", "i20", payload), "oversize SET 1")
	if v := rc.do("SET", "i20", strings.Repeat("x", 240<<10)); v.Type != '-' {
		t.Fatalf("oversize SET 2: %+v", v)
	}
	waitZero("oversize dropHeld before EXEC")
	mustDeny(t, rc.do("EXEC"), ReasonUnknownKey, "oversize EXEC")
	waitZero("oversize EXEC")

	// 7. Disconnect with open MULTI.
	dc := tp.raw(t)
	dc.login("mac1")
	mustOK(t, dc.do("MULTI"), "dc MULTI")
	mustOK(t, dc.do("SET", "i20", payload), "dc SET")
	if tp.TxnHeld() == 0 {
		t.Fatal("expected non-zero held budget before disconnect")
	}
	dc.c.Close()
	waitZero("disconnect with open MULTI")
}

// ---------------------------------------------------------------------------
// D-M8 Form D (panic exit armed BEFORE logging)

type panicPolicy struct{ msg string }

func (p panicPolicy) Decide(_ Principal, _ *Unit) Verdict { panic(p.msg) }

func TestDM8FormDPanicExitArmedBeforeLog(t *testing.T) {
	addr := redisAddr(t, false)
	direct(t, addr)

	t.Run("blocked_log_still_exits", func(t *testing.T) {
		logEntered := make(chan struct{})
		unblockLog := make(chan struct{})
		var logOnce, unblockOnce sync.Once
		unblock := func() { unblockOnce.Do(func() { close(unblockLog) }) }
		var exitCount atomic.Int32
		exitFired := make(chan struct{}, 1)
		var fencedAtLog atomic.Bool
		var tp *testProxy

		tp = startProxy(t, addr, ModeEnforce, func(c *Config) {
			c.Policy = panicPolicy{msg: "secret-client-data-must-not-appear"}
			c.panicExitGrace = 60 * time.Millisecond
			c.exit = func() {
				if exitCount.Add(1) == 1 {
					close(exitFired)
				}
			}
			c.Logf = func(format string, args ...any) {
				msg := fmt.Sprintf(format, args...)
				if strings.Contains(msg, "internal error with shared state") {
					if strings.Contains(msg, "secret-client-data-must-not-appear") {
						t.Errorf("panic log leaked panic value: %q", msg)
					}
					fencedAtLog.Store(tp.fenced())
					logOnce.Do(func() { close(logEntered) })
					<-unblockLog
				}
			}
		})
		defer unblock()

		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("SET", "i1", "trigger-panic")
		rc.flush()

		select {
		case <-logEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("shared-state panic did not reach Logf")
		}
		if !fencedAtLog.Load() {
			t.Fatal("proxy was not fenced before Logf")
		}
		select {
		case <-exitFired:
		case <-time.After(2 * time.Second):
			t.Fatal("exit was NOT called while Logf was blocked (Form D regression)")
		}
		// Unblocking Logf afterwards must not invoke exit a second time.
		unblock()
		time.Sleep(50 * time.Millisecond)
		if got := exitCount.Load(); got != 1 {
			t.Fatalf("exit called %d times, want 1", got)
		}
	})

	t.Run("fast_log_exits_immediately_without_waiting_grace", func(t *testing.T) {
		var exitCount atomic.Int32
		exitFired := make(chan struct{}, 1)
		tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
			c.Policy = panicPolicy{msg: "boom"}
			c.panicExitGrace = 5 * time.Second
			c.exit = func() {
				if exitCount.Add(1) == 1 {
					close(exitFired)
				}
			}
		})
		start := time.Now()
		rc := tp.raw(t)
		rc.login("mac1")
		rc.send("SET", "i1", "trigger-panic")
		rc.flush()

		select {
		case <-exitFired:
		case <-time.After(2 * time.Second):
			t.Fatal("exit did not fire promptly with non-blocking log")
		}
		if d := time.Since(start); d > 1500*time.Millisecond {
			t.Fatalf("fast log waited %v (should not wait panicExitGrace)", d)
		}
		if !tp.fenced() {
			t.Fatal("proxy not fenced after shared-state panic")
		}
		if got := exitCount.Load(); got != 1 {
			t.Fatalf("exit called %d times, want 1", got)
		}
	})

	t.Run("parser_only_panic_closes_only_that_connection", func(t *testing.T) {
		var exitCount atomic.Int32
		tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
			c.exit = func() { exitCount.Add(1) }
			c.onClassify = func(name string) {
				if name == "ECHO" {
					panic("parser-boom")
				}
			}
		})
		bad := tp.raw(t)
		bad.login("mac1")
		bad.send("ECHO", "trip")
		bad.flush()
		bad.c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := ReadValue(bad.r); err == nil {
			t.Fatal("expected panicking connection to close")
		}

		// Another connection keeps serving; exit was NOT invoked.
		good := tp.raw(t)
		good.login("mac2")
		if v := good.do("PING"); string(v.Str) != "PONG" {
			t.Fatalf("other connection after parser-only panic: %+v", v)
		}
		if exitCount.Load() != 0 || tp.fenced() {
			t.Fatalf("parser-only panic killed proxy (exit=%d fenced=%v)", exitCount.Load(), tp.fenced())
		}
		if tp.Stats.Snapshot().InternalErrors < 1 {
			t.Fatal("InternalErrors counter not incremented")
		}
	})

	t.Run("child_process_blocked_log_exits_with_code_2", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDM8FormDPanicChildHelper$")
		cmd.Env = append(os.Environ(), "JM_DM8_PANIC_CHILD=1", "JM_RESPPROXY_TEST_REDIS="+addr)
		start := time.Now()
		err := cmd.Run()
		if ctx.Err() != nil {
			t.Fatalf("child hung under blocked Logf until timeout (%v)", time.Since(start))
		}
		if err == nil {
			t.Fatal("child process exited 0; want exit code 2")
		}
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 2 {
			t.Fatalf("child exit = %v (code %d), want exit code 2", err, ee.ExitCode())
		}
	})
}

func TestDM8FormDPanicChildHelper(t *testing.T) {
	if os.Getenv("JM_DM8_PANIC_CHILD") != "1" {
		t.Skip("helper subprocess for TestDM8FormDPanicExitArmedBeforeLog")
	}
	addr := redisAddr(t, true)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.Policy = panicPolicy{msg: "child-boom"}
		c.panicExitGrace = 100 * time.Millisecond
		c.Logf = func(format string, args ...any) {
			if strings.Contains(format, "internal error with shared state") {
				select {} // permanently stalled container log pipe
			}
		}
	})
	rc := tp.raw(t)
	rc.login("mac1")
	rc.send("SET", "i1", "x")
	rc.flush()
	time.Sleep(10 * time.Second)
	t.Fatal("process did not exit on shared-state panic with blocked Logf")
}

// ---------------------------------------------------------------------------
// Adversarial review regression tests (HIGH-1, HIGH-2, MEDIUM-1, MEDIUM-2, MEDIUM-3)

// startSlowExecMockRedis tracks peak concurrent EXEC executions containing
// queued commands (HIGH-1 regression).
func startSlowExecMockRedis(t *testing.T, slowDelay time.Duration) (addr string, peakExec *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var cur, peak atomic.Int32
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := map[net.Conn]struct{}{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns[c] = struct{}{}
			mu.Unlock()
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				r := bufio.NewReader(c)
				w := bufio.NewWriter(c)
				inMulti := false
				queued := 0
				for {
					args, err := ReadCommand(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					cmd := strings.ToUpper(string(args[0]))
					var reply string
					switch {
					case cmd == "MULTI":
						inMulti = true
						queued = 0
						reply = "+OK\r\n"
					case cmd == "DISCARD":
						inMulti = false
						queued = 0
						reply = "+OK\r\n"
					case cmd == "EXEC":
						n := cur.Add(1)
						for {
							p := peak.Load()
							if n <= p || peak.CompareAndSwap(p, n) {
								break
							}
						}
						time.Sleep(slowDelay)
						cur.Add(-1)
						var b strings.Builder
						fmt.Fprintf(&b, "*%d\r\n", queued)
						for i := 0; i < queued; i++ {
							b.WriteString("*2\r\n$2\r\nf1\r\n$1\r\n1\r\n")
						}
						inMulti = false
						queued = 0
						reply = b.String()
					case inMulti:
						queued++
						reply = "+QUEUED\r\n"
					case cmd == "PING":
						reply = "+PONG\r\n"
					case cmd == "CLIENT":
						if len(args) >= 2 && strings.EqualFold(string(args[1]), "ID") {
							reply = ":1\r\n"
						} else {
							reply = "+OK\r\n"
						}
					case cmd == "SELECT", cmd == "SET":
						reply = "+OK\r\n"
					case cmd == "HGET":
						reply = "$-1\r\n"
					case cmd == "INFO":
						reply = "$32\r\nrun_id:mockrunid12345678901234\r\n\r\n"
					case cmd == "EVAL":
						reply = ":1\r\n"
					default:
						reply = "+OK\r\n"
					}
					if _, err := w.WriteString(reply); err != nil {
						return
					}
					if r.Buffered() == 0 {
						if err := w.Flush(); err != nil {
							return
						}
					}
				}
			}(c)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().String(), &peak
}

// TestDM8High1ExecWithHeavyReadsIsPaced proves MULTI + heavy reads + EXEC
// cannot bypass MaxHeavyReadsPerPrincipal, and that denied EXECs release their
// heavy-read gate cleanly.
func TestDM8High1ExecWithHeavyReadsIsPaced(t *testing.T) {
	upAddr, peak := startSlowExecMockRedis(t, 40*time.Millisecond)
	tp := startProxy(t, upAddr, ModeEnforce, func(c *Config) {
		c.Singleton = true
		c.MaxHeavyReadsPerPrincipal = 4
	})

	const conns = 16
	var wg sync.WaitGroup
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rc := tp.raw(t)
			rc.login("dav1")
			rc.send("MULTI")
			for j := 0; j < 4; j++ {
				rc.send("HGETALL", "d3")
			}
			rc.send("EXEC")
			rc.flush()
			mustOK(t, rc.read(), "MULTI")
			for j := 0; j < 4; j++ {
				mustOK(t, rc.read(), "QUEUED")
			}
			v := rc.read()
			if v.Type != '*' || len(v.Elems) != 4 {
				t.Errorf("MULTI+HGETALL EXEC reply: %+v", v)
			}
		}()
	}
	wg.Wait()
	if got := peak.Load(); got > 4 {
		t.Fatalf("HIGH-1 bypass: peak concurrent heavy-read EXECs = %d, want <= 4", got)
	}

	// Denied EXEC containing a heavy read must release its heavy-read gate.
	rc := tp.raw(t)
	rc.login("mac1")
	rc.send("MULTI")
	rc.send("HGETALL", "d3")
	rc.send("SET", "setting", "nope")
	rc.send("EXEC")
	rc.flush()
	mustOK(t, rc.read(), "MULTI")
	mustOK(t, rc.read(), "QUEUED HGETALL")
	mustOK(t, rc.read(), "QUEUED SET")
	mustDeny(t, rc.read(), ReasonAdminOnly, "denied EXEC with heavy read")

	tp.heavyMu.Lock()
	remaining := len(tp.heavyReads)
	tp.heavyMu.Unlock()
	if remaining != 0 {
		t.Fatalf("heavy-read gate leaked after EXECs: %d", remaining)
	}
}

func redisUsedMemory(t *testing.T, addr string) int64 {
	t.Helper()
	rdb := direct2(addr)
	defer rdb.Close()
	info, err := rdb.Info(ctx5(t), "memory").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(line, "used_memory:"); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				t.Fatalf("parse used_memory %q: %v", v, err)
			}
			return n
		}
	}
	t.Fatal("used_memory not found in INFO memory")
	return 0
}

// TestDM8High2PoisonedMultiImmediatelyDiscardsInRedis proves poisoning a MULTI
// immediately sends DISCARD upstream so Redis frees its client->mstate in
// lockstep with dropHeld(), and that synthetic DISCARD/MULTI/WATCH/EXEC replies
// remain protocol-aligned.
func TestDM8High2PoisonedMultiImmediatelyDiscardsInRedis(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) {
		c.MaxTxnBytes = 256 << 10
		c.MaxTxnPerPrincipal = 256 << 10
		c.MaxTxnTotal = 512 << 10
	})

	// Warm up one connection so baseline includes normal connection overhead.
	chunk := strings.Repeat("m", 32<<10)
	const nConns = 20
	conns := make([]*rawConn, 0, nConns)
	for i := 0; i < nConns; i++ {
		rc := tp.raw(t)
		rc.login("mac1")
		conns = append(conns, rc)
	}
	memBefore := redisUsedMemory(t, addr)

	// Queue ~192 KiB on each connection and poison with SELECT without sending
	// EXEC or DISCARD, keeping all 20 connections open.
	for i, rc := range conns {
		mustOK(t, rc.do("MULTI"), fmt.Sprintf("c%d MULTI", i))
		for j := 0; j < 6; j++ {
			mustOK(t, rc.do("SET", "x10", chunk), fmt.Sprintf("c%d SET %d", i, j))
		}
		if v := rc.do("SELECT", strconv.Itoa(testDB)); v.Type != '-' {
			t.Fatalf("c%d SELECT poison: %+v", i, v)
		}
	}
	if tp.TxnHeld() != 0 || tp.TxnHeldByPrincipal("mac1") != 0 {
		t.Fatalf("proxy held budget not 0 after poison: total=%d mac1=%d", tp.TxnHeld(), tp.TxnHeldByPrincipal("mac1"))
	}
	// Because DISCARD is sent immediately on poison, Redis must NOT retain
	// ~20 * 192 KiB (~3.8+ MiB) of queued mstate across the open connections.
	memAfter := redisUsedMemory(t, addr)
	delta := memAfter - memBefore
	if delta > 1<<20 {
		t.Fatalf("HIGH-2 bypass: Redis used_memory grew by %d bytes (%0.2f MiB) across %d open poisoned MULTIs",
			delta, float64(delta)/(1<<20), nConns)
	}

	// Verify synthetic replies on already-discarded poisoned transactions keep
	// upstream out of MULTI/WATCH and leave the connection usable afterwards.
	c0 := conns[0]
	if v := c0.do("MULTI"); v.Type != '-' || !strings.Contains(string(v.Str), "nested") {
		t.Fatalf("nested MULTI in poisoned txn: %+v", v)
	}
	if v := c0.do("WATCH", "i1"); v.Type != '-' || !strings.Contains(string(v.Str), "WATCH inside MULTI") {
		t.Fatalf("WATCH in poisoned txn: %+v", v)
	}
	if v := c0.do("SET", "i1", "must-not-land"); v.Type != '+' || string(v.Str) != "QUEUED" {
		t.Fatalf("queued cmd after poison: %+v", v)
	}
	if v := c0.do("DISCARD"); v.Type != '+' || string(v.Str) != "OK" {
		t.Fatalf("synthetic DISCARD after poison: %+v", v)
	}
	if rdb.Exists(ctx5(t), "i1").Val() != 0 {
		t.Fatal("poisoned SET landed in Redis")
	}
	mustOK(t, c0.do("SET", "i1", "after-discard"), "normal SET after synthetic DISCARD")
	if got := rdb.Get(ctx5(t), "i1").Val(); got != "after-discard" {
		t.Fatalf("i1 after discard = %q, want after-discard", got)
	}

	// Verify EXEC on a poisoned-and-discarded transaction also leaves conn clean.
	c1 := conns[1]
	mustDeny(t, c1.do("EXEC"), ReasonUnknownKey, "EXEC after poison+discard")
	mustOK(t, c1.do("SET", "i2", "after-exec"), "normal SET after poisoned EXEC")
	if got := rdb.Get(ctx5(t), "i2").Val(); got != "after-exec" {
		t.Fatalf("i2 after exec = %q, want after-exec", got)
	}
}

// TestDM8Medium1CloseDoesNotHangDuringFreshDialOrSetname proves Proxy.Close()
// cancels fresh side-pool dials stalled in CLIENT SETNAME or upstream AUTH.
func TestDM8Medium1CloseDoesNotHangDuringFreshDialOrSetname(t *testing.T) {
	t.Run("stalled_client_setname_on_retry_dial", func(t *testing.T) {
		setnameStalled := make(chan struct{})
		release := make(chan struct{})
		var dialN atomic.Int32
		var once sync.Once

		p, err := New(Config{
			Upstream: "unused", Singleton: true, SingletonTTL: 30 * time.Second,
			SingletonRenew: 50 * time.Millisecond, ModePoll: time.Hour, Logf: t.Logf,
		})
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var servers []net.Conn
		var wg sync.WaitGroup
		p.side.dial = func() (net.Conn, *bufio.Reader, error) {
			n := dialN.Add(1)
			client, server := net.Pipe()
			mu.Lock()
			servers = append(servers, server)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer server.Close()
				r := bufio.NewReader(server)
				for {
					args, err := ReadCommand(r)
					if err != nil {
						return
					}
					cmd := strings.ToUpper(string(args[0]))
					if cmd == "CLIENT" && n == 2 {
						once.Do(func() { close(setnameStalled) })
						<-release
						return
					}
					var frame string
					switch cmd {
					case "CLIENT", "SELECT", "SET":
						frame = "+OK\r\n"
					case "HGET", "GET":
						frame = "$-1\r\n"
					case "EVAL":
						if len(args) > 1 && string(args[1]) == renewLua && n == 1 {
							return // drop idle socket so DoTimeoutCancel retries via dialFreshCtx
						}
						frame = ":1\r\n"
					default:
						frame = "+OK\r\n"
					}
					if _, err := server.Write([]byte(frame)); err != nil {
						return
					}
				}
			}()
			return client, bufio.NewReader(client), nil
		}
		defer func() {
			close(release)
			p.Close()
			<-p.Done()
			mu.Lock()
			for _, s := range servers {
				s.Close()
			}
			mu.Unlock()
			wg.Wait()
		}()

		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-setnameStalled:
		case <-time.After(3 * time.Second):
			t.Fatal("retry dial did not reach CLIENT SETNAME")
		}
		start := time.Now()
		_ = p.Close()
		<-p.Done()
		if d := time.Since(start); d > 1500*time.Millisecond {
			t.Fatalf("MEDIUM-1: Close blocked for %v while dialFreshCtx stalled in CLIENT SETNAME", d)
		}
	})

	t.Run("stalled_upstream_auth_on_retry_dial", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		authStalled := make(chan struct{})
		release := make(chan struct{})
		var acceptN atomic.Int32
		var once sync.Once
		var wg sync.WaitGroup
		var mu sync.Mutex
		var srvConns []net.Conn
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				n := acceptN.Add(1)
				mu.Lock()
				srvConns = append(srvConns, c)
				mu.Unlock()
				wg.Add(1)
				go func(c net.Conn, n int32) {
					defer wg.Done()
					defer c.Close()
					r := bufio.NewReader(c)
					for {
						args, err := ReadCommand(r)
						if err != nil {
							return
						}
						cmd := strings.ToUpper(string(args[0]))
						if cmd == "AUTH" && n == 2 {
							once.Do(func() { close(authStalled) })
							<-release
							return
						}
						var frame string
						switch cmd {
						case "AUTH", "CLIENT", "SELECT", "SET":
							frame = "+OK\r\n"
						case "HGET", "GET":
							frame = "$-1\r\n"
						case "INFO":
							frame = "$32\r\nrun_id:mockrunid12345678901234\r\n\r\n"
						case "EVAL":
							if len(args) > 1 && string(args[1]) == renewLua && n == 1 {
								return // drop idle socket so retry dials TCP and stalls on AUTH
							}
							frame = ":1\r\n"
						default:
							frame = "+OK\r\n"
						}
						if _, err := c.Write([]byte(frame)); err != nil {
							return
						}
					}
				}(c, n)
			}
		}()
		defer func() {
			close(release)
			ln.Close()
			mu.Lock()
			for _, c := range srvConns {
				c.Close()
			}
			mu.Unlock()
			wg.Wait()
		}()

		p, err := New(Config{
			Upstream: ln.Addr().String(), UpstreamPassword: "secret",
			Singleton: true, SingletonTTL: 30 * time.Second,
			SingletonRenew: 50 * time.Millisecond, ModePoll: time.Hour, Logf: t.Logf,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-authStalled:
		case <-time.After(3 * time.Second):
			t.Fatal("retry dial did not reach upstream AUTH")
		}
		start := time.Now()
		_ = p.Close()
		<-p.Done()
		if d := time.Since(start); d > 1500*time.Millisecond {
			t.Fatalf("MEDIUM-1: Close blocked for %v while dialUpstreamContext stalled in AUTH", d)
		}
	})
}

// TestDM8Medium2ShortSingletonTTLAndConfigNormalization proves renewLoop bounds
// attemptTimeout to remaining proof time (retrying before proofWindow expiry
// and closing on time without waiting 5 s sideTimeout), and New() normalizes
// non-positive config durations/budgets cleanly.
func TestDM8Medium2ShortSingletonTTLAndConfigNormalization(t *testing.T) {
	t.Run("short_ttl_retries_and_closes_on_time", func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		defer close(release)
		p := singletonScripted(t, 1200*time.Millisecond, 200*time.Millisecond, func(a [][]byte) string {
			if string(a[0]) == "SET" {
				return "+OK\r\n"
			}
			if len(a) > 1 && string(a[1]) == renewLua {
				calls.Add(1)
				<-release // stalled Redis
				return ":1\r\n"
			}
			return ":1\r\n"
		})
		start := time.Now()
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(1700 * time.Millisecond)
		for !p.closed.Load() {
			if time.Now().After(deadline) {
				t.Fatalf("MEDIUM-2: proxy did not close promptly at proofWindow (elapsed=%v fenced=%v calls=%d)",
					time.Since(start), p.fenced(), calls.Load())
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !p.fenced() {
			t.Fatal("proxy closed without fencing")
		}
		if calls.Load() < 2 {
			t.Fatalf("expected fresh-socket retry before proofWindow expiry, got calls=%d", calls.Load())
		}
	})

	t.Run("short_ttl_recovers_on_retry_after_stalled_socket", func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		defer close(release)
		p := singletonScripted(t, 1200*time.Millisecond, 150*time.Millisecond, func(a [][]byte) string {
			if string(a[0]) == "SET" {
				return "+OK\r\n"
			}
			if len(a) > 1 && string(a[1]) == renewLua {
				if calls.Add(1) == 1 {
					<-release // first socket half-open / hung
				}
				return ":1\r\n"
			}
			return ":1\r\n"
		})
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for calls.Load() < 2 {
			if p.closed.Load() || p.fenced() {
				t.Fatalf("MEDIUM-2: proxy failed to recover on retry before proofWindow (calls=%d)", calls.Load())
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for recovery retry (calls=%d)", calls.Load())
			}
			time.Sleep(15 * time.Millisecond)
		}
		if p.closed.Load() || p.fenced() {
			t.Fatalf("proxy closed/fenced after successful retry")
		}
	})

	t.Run("negative_config_values_normalized", func(t *testing.T) {
		p, err := New(Config{
			Upstream:                  "127.0.0.1:1",
			ModePoll:                  -1,
			SingletonTTL:              -1,
			SingletonRenew:            -1,
			PreAuthTimeout:            -1,
			MaxTxnBytes:               -1,
			MaxTxnPerPrincipal:        -1,
			MaxTxnTotal:               -1,
			MaxTxnReads:               -1,
			MaxTxnHeavyReads:          -1,
			MaxHeavyReadsPerPrincipal: -1, // explicit disable must be preserved
			HeavyReadWaitTimeout:      -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if p.cfg.SingletonTTL != singletonTTL || p.cfg.SingletonRenew != singletonRenew ||
			p.cfg.HeavyReadWaitTimeout != defaultHeavyReadWaitTimeout ||
			p.cfg.MaxTxnBytes != defaultMaxTxnBytes || p.cfg.MaxTxnPerPrincipal != defaultMaxTxnBytes ||
			p.cfg.MaxTxnTotal != defaultMaxTxnTotal || p.cfg.MaxTxnReads != defaultMaxTxnReads ||
			p.cfg.MaxTxnHeavyReads != defaultMaxTxnHeavyReads || p.cfg.ModePoll <= 0 || p.cfg.PreAuthTimeout <= 0 {
			t.Fatalf("negative config not normalized: %+v", p.cfg)
		}
		if p.cfg.MaxHeavyReadsPerPrincipal != -1 {
			t.Fatalf("explicit MaxHeavyReadsPerPrincipal=-1 overwritten: %d", p.cfg.MaxHeavyReadsPerPrincipal)
		}
	})
}

// TestDM8Medium3BoundMappingScriptsClassifiedAsHeavyReads proves the pinned
// LRANGE 0 -1 scripts (boundMappingLua and boundMappingAttrLua) are classified
// as heavy reads, capped inside MULTI, and paced when run bare.
func TestDM8Medium3BoundMappingScriptsClassifiedAsHeavyReads(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	rdb.Set(ctx, "setting", `{"UUID":"u1","BlockSize":4096}`, 0)
	rdb.RPush(ctx, "c1_0", "slice-bytes")
	rdb.Set(ctx, "i1", strings.Repeat("a", 72), 0)

	// Load both scripts in Redis so EVALSHA works cleanly.
	const bodyBoundMapping = `
if redis.call('TYPE', KEYS[1]).ok ~= 'string' then return redis.error_reply('JM_CACHE_FORMAT_INVALID') end
local n = redis.call('STRLEN', KEYS[1])
if n == 0 or n > 65536 then return redis.error_reply('JM_CACHE_FORMAT_INVALID') end
local ok, f = pcall(cjson.decode, redis.call('GET', KEYS[1]))
if not ok or type(f) ~= 'table' or f.UUID ~= ARGV[1] or tonumber(f.BlockSize) ~= tonumber(ARGV[2]) then
  return redis.error_reply('JM_CACHE_VOLUME_MISMATCH')
end
if #KEYS == 1 then return 1 end
return redis.call('LRANGE', KEYS[2], 0, -1)
`
	const bodyBoundMappingAttr = `
if redis.call('TYPE', KEYS[1]).ok ~= 'string' then return redis.error_reply('JM_CACHE_FORMAT_INVALID') end
local n = redis.call('STRLEN', KEYS[1])
if n == 0 or n > 65536 then return redis.error_reply('JM_CACHE_FORMAT_INVALID') end
local ok, f = pcall(cjson.decode, redis.call('GET', KEYS[1]))
if not ok or type(f) ~= 'table' or f.UUID ~= ARGV[1] or tonumber(f.BlockSize) ~= tonumber(ARGV[2]) then
  return redis.error_reply('JM_CACHE_VOLUME_MISMATCH')
end
local a = ''
if redis.call('TYPE', KEYS[3]).ok == 'string' then
  local an = redis.call('STRLEN', KEYS[3])
  if an == 72 or an == 80 then a = redis.call('GET', KEYS[3]) end
end
local s = redis.call('LRANGE', KEYS[2], 0, -1)
table.insert(s, 1, a)
return s
`
	if got := ScriptSHA([]byte(bodyBoundMapping)); got != shaBoundMapping {
		t.Fatalf("shaBoundMapping mismatch: got %s want %s", got, shaBoundMapping)
	}
	if got := ScriptSHA([]byte(bodyBoundMappingAttr)); got != shaBoundMappingAttr {
		t.Fatalf("shaBoundMappingAttr mismatch: got %s want %s", got, shaBoundMappingAttr)
	}
	if _, err := rdb.ScriptLoad(ctx, bodyBoundMapping).Result(); err != nil {
		t.Fatal(err)
	}
	if _, err := rdb.ScriptLoad(ctx, bodyBoundMappingAttr).Result(); err != nil {
		t.Fatal(err)
	}

	tp := startProxy(t, addr, ModeEnforce)
	for _, tc := range []struct {
		name string
		sha  string
		args []string
	}{
		{"boundMappingLua", shaBoundMapping, []string{"EVALSHA", shaBoundMapping, "2", "setting", "c1_0", "u1", "4096"}},
		{"boundMappingAttrLua", shaBoundMappingAttr, []string{"EVALSHA", shaBoundMappingAttr, "3", "setting", "c1_0", "i1", "u1", "4096"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !isHeavyRead("EVALSHA", tc.sha) {
				t.Fatalf("MEDIUM-3: %s not classified as heavy read", tc.name)
			}
			rc := tp.raw(t)
			rc.login("mac1")
			// Bare legitimate call still works.
			mustOK(t, rc.do(tc.args...), "bare "+tc.name)

			// More than MaxTxnHeavyReads inside MULTI must be refused.
			rc.send("MULTI")
			for i := 0; i < defaultMaxTxnHeavyReads+2; i++ {
				rc.send(tc.args...)
			}
			rc.send("EXEC")
			rc.flush()
			mustOK(t, rc.read(), "MULTI")
			var refused bool
			for i := 0; i < defaultMaxTxnHeavyReads+2; i++ {
				v := rc.read()
				if i == defaultMaxTxnHeavyReads && v.Type == '-' && strings.Contains(string(v.Str), "too many heavy reads") {
					refused = true
				}
			}
			if !refused {
				t.Fatalf("MEDIUM-3: excess %s inside MULTI was not refused at MaxTxnHeavyReads", tc.name)
			}
			mustDeny(t, rc.read(), ReasonAdminOnly, "EXEC after excess "+tc.name)
		})
	}
}
