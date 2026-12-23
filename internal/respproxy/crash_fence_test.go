package respproxy

import (
	"bufio"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseInfoRunID(t *testing.T) {
	info := "# Server\r\nredis_version:7.4.12\r\nrun_id:cf62af482b026e5ca5a8a15c42dfdf1fbaef3939\r\ntcp_port:6379\r\n"
	if got := parseInfoRunID(info); got != "cf62af482b026e5ca5a8a15c42dfdf1fbaef3939" {
		t.Fatalf("parseInfoRunID = %q", got)
	}
	if got := parseInfoRunID("redis_version:7.4\nrun_id:abc123\n"); got != "abc123" {
		t.Fatalf("parseInfoRunID LF = %q", got)
	}
	if got := parseInfoRunID("# Server\r\nredis_version:7.4\r\n"); got != "" {
		t.Fatalf("parseInfoRunID missing = %q", got)
	}
}

// fakeCrashFenceRedis runs a minimal RESP server in-process so crash-fence
// edge cases (read-only replica, missing run_id, run_id transitions) can be
// verified deterministically even without an external Redis process.
type fakeCrashFenceRedis struct {
	t        testing.TB
	ln       net.Listener
	mu       sync.Mutex
	runID    string
	readOnly bool
	noRunID  bool
	failEval string // if non-empty, EVAL returns this raw RESP error reply
	evals    int
	lastKey  string
	counters map[string]int64
	conns    map[net.Conn]struct{}
}

func startFakeCrashFenceRedis(t testing.TB, runID string) *fakeCrashFenceRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeCrashFenceRedis{
		t:        t,
		ln:       ln,
		runID:    runID,
		counters: map[string]int64{},
		conns:    map[net.Conn]struct{}{},
	}
	t.Cleanup(func() {
		_ = ln.Close()
		f.closeAllConns()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns[c] = struct{}{}
			f.mu.Unlock()
			go f.serve(c)
		}
	}()
	return f
}

func (f *fakeCrashFenceRedis) closeAllConns() {
	f.mu.Lock()
	conns := make([]net.Conn, 0, len(f.conns))
	for c := range f.conns {
		conns = append(conns, c)
	}
	f.conns = map[net.Conn]struct{}{}
	f.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (f *fakeCrashFenceRedis) serve(c net.Conn) {
	defer func() {
		f.mu.Lock()
		delete(f.conns, c)
		f.mu.Unlock()
		_ = c.Close()
	}()
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	for {
		args, err := ReadCommand(r)
		if err != nil || len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(string(args[0]))
		var reply string
		f.mu.Lock()
		switch cmd {
		case "PING":
			reply = "+PONG\r\n"
		case "SELECT":
			reply = "+OK\r\n"
		case "CLIENT":
			if len(args) >= 2 && strings.EqualFold(string(args[1]), "ID") {
				reply = ":1\r\n"
			} else {
				reply = "+OK\r\n"
			}
		case "HGET":
			reply = "$-1\r\n"
		case "INCR":
			if len(args) >= 2 {
				k := string(args[1])
				f.counters[k]++
				reply = fmt.Sprintf(":%d\r\n", f.counters[k])
			} else {
				reply = "-ERR wrong args\r\n"
			}
		case "INCRBY":
			if len(args) >= 3 {
				k := string(args[1])
				d, err := strconv.ParseInt(string(args[2]), 10, 64)
				if err != nil {
					reply = "-ERR bad int\r\n"
				} else {
					f.counters[k] += d
					reply = fmt.Sprintf(":%d\r\n", f.counters[k])
				}
			} else {
				reply = "-ERR wrong args\r\n"
			}
		case "INFO":
			if f.noRunID {
				body := "# Server\r\nredis_version:7.4.0\r\n"
				reply = fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
			} else {
				body := fmt.Sprintf("# Server\r\nrun_id:%s\r\n", f.runID)
				reply = fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
			}
		case "EVAL":
			f.evals++
			if f.failEval != "" {
				reply = f.failEval
			} else if f.readOnly {
				reply = "-READONLY You can't write against a read only replica.\r\n"
			} else if len(args) >= 16 && string(args[1]) == crashFenceLua {
				curr := string(args[9])
				if f.lastKey == curr {
					reply = "*2\r\n$5\r\nmatch\r\n:0\r\n"
				} else if f.lastKey == "" && len(f.counters) == 0 {
					reply = "*2\r\n$11\r\nunformatted\r\n:0\r\n"
				} else if f.lastKey == "" {
					f.lastKey = curr
					reply = "*2\r\n$4\r\ninit\r\n:0\r\n"
				} else {
					var bumped int64
					for _, k := range []string{"nextchunk", "nextinode", "nextsession"} {
						if _, ok := f.counters[k]; ok {
							f.counters[k] += CrashFenceIDMargin
							bumped++
						}
					}
					f.lastKey = curr
					reply = fmt.Sprintf("*2\r\n$6\r\nfenced\r\n:%d\r\n", bumped)
				}
			} else if len(args) >= 7 && string(args[1]) == inodeAllocLua {
				d, _ := strconv.ParseInt(string(args[6]), 10, 64)
				f.counters["nextinode"] += d
				reply = fmt.Sprintf(":%d\r\n", f.counters["nextinode"])
			} else {
				reply = ":1\r\n"
			}
		default:
			reply = "+OK\r\n"
		}
		f.mu.Unlock()
		if _, err := w.WriteString(reply); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func TestCrashFenceSafeOnReadOnlyAndMissingRunID(t *testing.T) {
	t.Run("missing run_id", func(t *testing.T) {
		f := startFakeCrashFenceRedis(t, "")
		f.noRunID = true
		p, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(); err != nil {
			t.Fatalf("Start failed when INFO lacks run_id: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		f.mu.Lock()
		evals := f.evals
		f.mu.Unlock()
		if evals != 0 {
			t.Fatalf("expected 0 EVALs when run_id is absent, got %d", evals)
		}
	})

	t.Run("read-only replica", func(t *testing.T) {
		f := startFakeCrashFenceRedis(t, "run-ro-1")
		f.readOnly = true
		p, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(); err != nil {
			t.Fatalf("Start failed on read-only replica: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		p.crashFenceMu.Lock()
		cached := p.fencedRunID
		p.crashFenceMu.Unlock()
		if cached != "" {
			t.Fatalf("fencedRunID cached despite READONLY failure: %q", cached)
		}
	})

	t.Run("simulated run_id transitions", func(t *testing.T) {
		f := startFakeCrashFenceRedis(t, "run-1")
		// Unformatted DB: no counters, no last_run_id created.
		p1, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p1.Start(); err != nil {
			t.Fatal(err)
		}
		_ = p1.Close()
		f.mu.Lock()
		if f.lastKey != "" || len(f.counters) != 0 {
			f.mu.Unlock()
			t.Fatalf("unformatted DB mutated: lastKey=%q counters=%v", f.lastKey, f.counters)
		}
		// Format DB with nextchunk and nextinode (leave nextsession absent).
		f.counters["nextchunk"] = 4096
		f.counters["nextinode"] = 1024
		f.mu.Unlock()

		// First boot on formatted DB: records run-1 without bumping.
		p2, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p2.Start(); err != nil {
			t.Fatal(err)
		}
		_ = p2.Close()
		f.mu.Lock()
		if f.lastKey != "run-1" || f.counters["nextchunk"] != 4096 || f.counters["nextinode"] != 1024 {
			f.mu.Unlock()
			t.Fatalf("first boot state = (%q, %v)", f.lastKey, f.counters)
		}
		f.mu.Unlock()

		// Proxy-only restart against same run-1: does NOT bump.
		p3, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p3.Start(); err != nil {
			t.Fatal(err)
		}
		_ = p3.Close()
		f.mu.Lock()
		if f.counters["nextchunk"] != 4096 || f.counters["nextinode"] != 1024 {
			f.mu.Unlock()
			t.Fatalf("same-run restart bumped counters: %v", f.counters)
		}
		// Redis restarts with new run-2.
		f.runID = "run-2"
		f.mu.Unlock()

		p4, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		if err := p4.Start(); err != nil {
			t.Fatal(err)
		}
		_ = p4.Close()
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.lastKey != "run-2" {
			t.Fatalf("lastKey = %q, want run-2", f.lastKey)
		}
		if f.counters["nextchunk"] != 4096+CrashFenceIDMargin || f.counters["nextinode"] != 1024+CrashFenceIDMargin {
			t.Fatalf("counters after Redis restart = %v", f.counters)
		}
		if _, ok := f.counters["nextsession"]; ok {
			t.Fatalf("absent nextsession was created: %v", f.counters)
		}
	})
}

func TestCrashFenceLive(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)

	info, err := rdb.Info(ctx, "server").Result()
	if err != nil {
		t.Fatal(err)
	}
	liveRunID := parseInfoRunID(info)
	if liveRunID == "" {
		t.Fatalf("live Redis INFO server missing run_id: %q", info)
	}

	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	// (c) Unformatted DB: keys absent -> proxy does NOT create bogus counter keys or last_run_id.
	tpUnfmt := startProxy(t, addr, ModeEnforce)
	if n := rdb.Exists(ctx, "nextchunk", "nextinode", "nextsession", LastRunIDKey).Val(); n != 0 {
		t.Fatalf("unformatted DB created %d unexpected key(s)", n)
	}
	_ = tpUnfmt.Close()

	// Also if LastRunIDKey had a stale value on an unformatted DB, starting the proxy
	// updates LastRunIDKey without creating bogus next* counter keys.
	if err := rdb.Set(ctx, LastRunIDKey, "stale-empty-run", 0).Err(); err != nil {
		t.Fatal(err)
	}
	tpUnfmtStale := startProxy(t, addr, ModeEnforce)
	if n := rdb.Exists(ctx, "nextchunk", "nextinode", "nextsession").Val(); n != 0 {
		t.Fatalf("unformatted DB with stale run_id created %d bogus counter key(s)", n)
	}
	if got := rdb.Get(ctx, LastRunIDKey).Val(); got != liveRunID {
		t.Fatalf("LastRunIDKey = %q, want %q", got, liveRunID)
	}
	_ = tpUnfmtStale.Close()
	if err := rdb.Del(ctx, LastRunIDKey).Err(); err != nil {
		t.Fatal(err)
	}

	// (a) Formatted DB first boot + proxy restart against same Redis run_id does NOT bump.
	if err := rdb.Set(ctx, "setting", `{"Name":"zpool"}`, 0).Err(); err != nil { // `juicefs format`: no counters yet
		t.Fatal(err)
	}
	tp1 := startProxy(t, addr, ModeEnforce)
	if err := rdb.MSet(ctx, "nextchunk", 4096, "nextinode", 2048, "nextsession", 9).Err(); err != nil {
		t.Fatal(err)
	}
	if got := rdb.Get(ctx, LastRunIDKey).Val(); got != liveRunID {
		t.Fatalf("first boot LastRunIDKey = %q, want %q", got, liveRunID)
	}
	for k, want := range map[string]int64{"nextchunk": 4096, "nextinode": 2048, "nextsession": 9} {
		if got, err := rdb.Get(ctx, k).Int64(); err != nil || got != want {
			t.Fatalf("first boot %s = %d (%v), want %d", k, got, err, want)
		}
	}
	_ = tp1.Close()

	// Proxy-only restart against same Redis run_id: counters must NOT bump.
	tp2 := startProxy(t, addr, ModeEnforce)
	for k, want := range map[string]int64{"nextchunk": 4096, "nextinode": 2048, "nextsession": 9} {
		if got, err := rdb.Get(ctx, k).Int64(); err != nil || got != want {
			t.Fatalf("same-run proxy restart %s = %d (%v), want %d", k, got, err, want)
		}
	}
	_ = tp2.Close()

	// (b) Redis restart with a new run_id (simulated by setting LastRunIDKey to an earlier run_id):
	// existing counters bump atomically by +1,000,000; absent counters stay absent.
	if err := rdb.Del(ctx, "nextsession").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, LastRunIDKey, "prior-redis-run-before-crash", 0).Err(); err != nil {
		t.Fatal(err)
	}
	tp3 := startProxy(t, addr, ModeEnforce)
	if got := rdb.Get(ctx, LastRunIDKey).Val(); got != liveRunID {
		t.Fatalf("post-fence LastRunIDKey = %q, want %q", got, liveRunID)
	}
	if got, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || got != 4096+CrashFenceIDMargin {
		t.Fatalf("post-fence nextchunk = %d (%v), want %d", got, err, 4096+CrashFenceIDMargin)
	}
	if got, err := rdb.Get(ctx, "nextinode").Int64(); err != nil || got != 2048+CrashFenceIDMargin {
		t.Fatalf("post-fence nextinode = %d (%v), want %d", got, err, 2048+CrashFenceIDMargin)
	}
	if n := rdb.Exists(ctx, "nextsession").Val(); n != 0 {
		t.Fatalf("post-fence created absent nextsession (exists=%d)", n)
	}
	_ = tp3.Close()

	// Now with all three counters present and another simulated Redis restart.
	if err := rdb.Set(ctx, "nextsession", 17, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, LastRunIDKey, "second-prior-redis-run", 0).Err(); err != nil {
		t.Fatal(err)
	}
	tp4 := startProxy(t, addr, ModeEnforce)
	for k, want := range map[string]int64{
		"nextchunk":   4096 + 2*CrashFenceIDMargin,
		"nextinode":   2048 + 2*CrashFenceIDMargin,
		"nextsession": 17 + CrashFenceIDMargin,
	} {
		if got, err := rdb.Get(ctx, k).Int64(); err != nil || got != want {
			t.Fatalf("second fence %s = %d (%v), want %d", k, got, err, want)
		}
	}
	// Non-admin principals cannot forge or delete LastRunIDKey.
	for _, who := range []string{"mac1", "farm1", "mgr1"} {
		cli := tp4.client(t, who)
		if err := cli.Set(ctx, LastRunIDKey, "spoofed", 0).Err(); err == nil || !strings.HasPrefix(err.Error(), "JMDENY ADMIN_ONLY ") {
			t.Fatalf("%s SET %s: got %v, want JMDENY ADMIN_ONLY", who, LastRunIDKey, err)
		}
	}
	_ = tp4.Close()

	// (d) F4 regression: corrupt non-integer nextinode must NOT partially bump
	// nextchunk/nextsession; allocations fail closed until admin repairs it.
	if err := rdb.MSet(ctx,
		"nextchunk", 4096,
		"nextinode", "not-an-integer",
		"nextsession", 9,
		LastRunIDKey, "prior-before-corrupt",
	).Err(); err != nil {
		t.Fatal(err)
	}
	tpCorrupt := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if got, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || got != 4096 {
		t.Fatalf("corrupt nextinode caused partial bump of nextchunk: got %d (%v), want 4096", got, err)
	}
	if got, err := rdb.Get(ctx, "nextsession").Int64(); err != nil || got != 9 {
		t.Fatalf("corrupt nextinode caused partial bump of nextsession: got %d (%v), want 9", got, err)
	}
	if got := rdb.Get(ctx, LastRunIDKey).Val(); got != "prior-before-corrupt" {
		t.Fatalf("corrupt nextinode updated LastRunIDKey prematurely: %q", got)
	}
	// While corrupt/blocked, Mac ID allocation fails closed with PROXY_FENCED
	// for both INCRBY and negative-delta DECRBY (H1), and bg MULTI/EXEC
	// allocations on nextinode also fail closed (L1).
	macCorrupt := tpCorrupt.raw(t)
	macCorrupt.login("mac1")
	mustDeny(t, macCorrupt.do("INCRBY", "nextchunk", "4096"), ReasonProxyFenced, "INCRBY nextchunk while crash fence blocked")
	mustDeny(t, macCorrupt.do("DECRBY", "nextchunk", "-4096"), ReasonProxyFenced, "DECRBY nextchunk -4096 while crash fence blocked")
	mustDeny(t, macCorrupt.do("DECRBY", "nextinode", "-1024"), ReasonProxyFenced, "DECRBY nextinode -1024 while crash fence blocked")
	mustDeny(t, macCorrupt.do("DECRBY", "nextsession", "-1"), ReasonProxyFenced, "DECRBY nextsession -1 while crash fence blocked")

	bgCorrupt := tpCorrupt.raw(t)
	bgCorrupt.login("bg1")
	mustOK(t, bgCorrupt.do("MULTI"), "bg MULTI")
	mustOK(t, bgCorrupt.do("INCRBY", "nextinode", "1024"), "bg queued INCRBY nextinode")
	mustDeny(t, bgCorrupt.do("EXEC"), ReasonProxyFenced, "bg MULTI/EXEC INCRBY nextinode while crash fence blocked")
	mustOK(t, bgCorrupt.do("MULTI"), "bg MULTI decrby")
	mustOK(t, bgCorrupt.do("DECRBY", "nextinode", "-1"), "bg queued DECRBY nextinode")
	mustDeny(t, bgCorrupt.do("EXEC"), ReasonProxyFenced, "bg MULTI/EXEC DECRBY nextinode while crash fence blocked")

	if got, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || got != 4096 {
		t.Fatalf("blocked DECRBY mutated nextchunk: got %d (%v), want 4096", got, err)
	}
	if got, err := rdb.Get(ctx, "nextsession").Int64(); err != nil || got != 9 {
		t.Fatalf("blocked DECRBY mutated nextsession: got %d (%v), want 9", got, err)
	}
	// Admin can repair the corrupt counter via SET, after which allocation fences cleanly.
	adminCorrupt := tpCorrupt.raw(t)
	adminCorrupt.login("admin1")
	mustOK(t, adminCorrupt.do("SET", "nextinode", "2048"), "admin repair nextinode")
	gotAlloc := macCorrupt.do("INCRBY", "nextchunk", "4096")
	if gotAlloc.Type != ':' || gotAlloc.Int != 4096+CrashFenceIDMargin+4096 {
		t.Fatalf("post-repair INCRBY nextchunk 4096 = %+v, want %d", gotAlloc, 4096+CrashFenceIDMargin+4096)
	}
	_ = tpCorrupt.Close()

	// Non-string type at nextinode must also leave nextchunk untouched.
	if err := rdb.Del(ctx, "nextinode").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(ctx, "nextinode", "f", "v").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.MSet(ctx, "nextchunk", 4096, LastRunIDKey, "prior-non-string").Err(); err != nil {
		t.Fatal(err)
	}
	tpType := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if got, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || got != 4096 {
		t.Fatalf("hash nextinode partially bumped nextchunk: got %d (%v), want 4096", got, err)
	}
	_ = tpType.Close()
	_ = rdb.Del(ctx, "nextinode").Err()

	// Near-overflow nextinode (would reach TrashInode) must refuse without partial bump.
	if err := rdb.MSet(ctx,
		"nextchunk", 4096,
		"nextinode", strconv.FormatUint(TrashInode-uint64(CrashFenceIDMargin), 10),
		"nextsession", 9,
		LastRunIDKey, "prior-trash-overflow",
	).Err(); err != nil {
		t.Fatal(err)
	}
	tpTrash := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if got, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || got != 4096 {
		t.Fatalf("TrashInode ceiling overflow partially bumped nextchunk: got %d (%v), want 4096", got, err)
	}
	_ = tpTrash.Close()

	// Exactly TrashInode - CrashFenceIDMargin - 1 succeeds and stays strictly below TrashInode.
	if err := rdb.Set(ctx, "nextinode", strconv.FormatUint(TrashInode-uint64(CrashFenceIDMargin)-1, 10), 0).Err(); err != nil {
		t.Fatal(err)
	}
	tpTrashOK := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if got, err := rdb.Get(ctx, "nextinode").Uint64(); err != nil || got != TrashInode-1 {
		t.Fatalf("max safe nextinode = %d (%v), want %d", got, err, TrashInode-1)
	}
	_ = tpTrashOK.Close()

	// Near-overflow nextchunk (> MaxInt64 - margin) must refuse without bumping nextinode/nextsession.
	if err := rdb.MSet(ctx,
		"nextchunk", strconv.FormatInt(math.MaxInt64-CrashFenceIDMargin+1, 10),
		"nextinode", 2048,
		"nextsession", 9,
		LastRunIDKey, "prior-int64-overflow",
	).Err(); err != nil {
		t.Fatal(err)
	}
	tpMax := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if got, err := rdb.Get(ctx, "nextinode").Int64(); err != nil || got != 2048 {
		t.Fatalf("int64 overflow partially bumped nextinode: got %d (%v), want 2048", got, err)
	}
	if got, err := rdb.Get(ctx, "nextsession").Int64(); err != nil || got != 9 {
		t.Fatalf("int64 overflow partially bumped nextsession: got %d (%v), want 9", got, err)
	}
	_ = tpMax.Close()
}

// Regression test for F3 (part 1): SidePool.Do must discard a dead idle socket
// from before a Redis restart and transparently retry once on a fresh dial.
func TestSidePoolStaleIdleSocketRecovery(t *testing.T) {
	f := startFakeCrashFenceRedis(t, "run-side-1")
	p, err := New(Config{Upstream: f.ln.Addr().String(), Principals: principalsForTest(t), VolumeDB: testDB, ModePoll: time.Hour, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// First call populates the idle pool.
	v, err := p.Side().Do(testDB, strArgs("PING")...)
	if err != nil || string(v.Str) != "PONG" {
		t.Fatalf("initial PING: v=%+v err=%v", v, err)
	}
	// Abruptly kill all server-side sockets (simulating Redis crash/restart).
	f.closeAllConns()
	// Wait briefly for kernel FIN/RST delivery to the idle client socket.
	time.Sleep(20 * time.Millisecond)

	// Next SidePool.Do must recover on a fresh dial without surfacing EOF.
	v, err = p.Side().Do(testDB, strArgs("PING")...)
	if err != nil || string(v.Str) != "PONG" {
		t.Fatalf("post-reset PING failed: v=%+v err=%v", v, err)
	}
}

// Regression test for F3 (parts 2 & 3):
//   - A mid-run Redis restart (with ModePoll disabled / 1h) must fence
//     immediately when a client dials and runs INCRBY nextchunk 4096, without
//     waiting for the 2s ModePoll tick.
//   - If crashFenceLua fails with -LOADING/-BUSY after observing a new run_id,
//     ID allocator commands fail closed with -JMDENY PROXY_FENCED until fencing
//     succeeds.
func TestCrashFenceMidRunRestartImmediateAllocFenced(t *testing.T) {
	f := startFakeCrashFenceRedis(t, "run-mid-1")
	f.counters["nextchunk"] = 4096
	f.counters["nextinode"] = 2048
	f.counters["nextsession"] = 7

	// ModePoll=1h ensures the background ticker cannot mask a missing dial/alloc fence.
	tp := startProxy(t, f.ln.Addr().String(), ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	f.mu.Lock()
	if f.lastKey != "run-mid-1" || f.counters["nextchunk"] != 4096 {
		f.mu.Unlock()
		t.Fatalf("unexpected initial state: lastKey=%q counters=%v", f.lastKey, f.counters)
	}
	// Simulate Redis crash + restart: new run_id and all pre-crash sockets
	// (including SidePool idle sockets) are severed.
	f.runID = "run-mid-2"
	f.mu.Unlock()
	f.closeAllConns()

	// Immediately dial a client (no waiting for ModePoll) and allocate nextchunk.
	rc := tp.raw(t)
	rc.login("mac1")
	v := rc.do("INCRBY", "nextchunk", "4096")
	want := int64(4096 + CrashFenceIDMargin + 4096)
	if v.Type != ':' || v.Int != want {
		t.Fatalf("immediate post-restart INCRBY nextchunk 4096 = %+v, want :%d", v, want)
	}

	// Now simulate a second Redis restart where Redis initially replies -LOADING
	// to crashFenceLua: ID allocations must fail closed until fencing succeeds.
	f.mu.Lock()
	f.runID = "run-mid-3"
	f.failEval = "-LOADING Redis is loading the dataset in memory\r\n"
	f.mu.Unlock()
	f.closeAllConns()

	rc2 := tp.raw(t)
	rc2.login("mac1")
	mustDeny(t, rc2.do("INCRBY", "nextchunk", "4096"), ReasonProxyFenced, "nextchunk while -LOADING")
	mustDeny(t, rc2.do("INCRBY", "nextinode", "1024"), ReasonProxyFenced, "nextinode while -LOADING")
	mustDeny(t, rc2.do("INCRBY", "nextsession", "1"), ReasonProxyFenced, "nextsession while -LOADING")

	// Once Redis finishes loading, the next allocation fences synchronously and succeeds.
	f.mu.Lock()
	f.failEval = ""
	f.mu.Unlock()
	v2 := rc2.do("INCRBY", "nextchunk", "4096")
	want2 := want + CrashFenceIDMargin + 4096
	if v2.Type != ':' || v2.Int != want2 {
		t.Fatalf("post-recovery INCRBY nextchunk 4096 = %+v, want :%d", v2, want2)
	}
}

// A volume emptied and loaded from a dump under a running proxy, without a
// Redis restart: the wrong way to do the steps of server/RESTORE.md. No number
// that was handed out before the loss is handed out again.
func TestCrashFenceLoadUnderRunningProxy(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	volume := func(next int) {
		t.Helper()
		if err := rdb.MSet(ctx, "setting", `{"Name":"zpool"}`, "nextchunk", next, "nextinode", next, "nextsession", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	volume(900000)
	knownVolume(t, rdb)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour }) // no poll helps
	mac := tp.raw(t)
	mac.login("mac1")
	if v := mac.do("INCRBY", "nextchunk", "4096"); v.Type != ':' || v.Int != 904096 {
		t.Fatalf("before the loss: %+v", v)
	}

	// FLUSHDB, then the load at once: the next number is above every lost one.
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	volume(10)
	last := int64(904096)
	alloc := func(what string) {
		t.Helper()
		v := mac.do("INCRBY", "nextchunk", "4096")
		if v.Type != ':' || v.Int < last+4096 || v.Int < restoreFenceBase {
			t.Fatalf("%s: %+v, want a number above %d and %d", what, v, last, restoreFenceBase)
		}
		last = v.Int
	}
	alloc("after FLUSHDB and a load")
	if got := last; got > restoreFenceMargin(time.Now())+4096+10 {
		t.Fatalf("the counters moved more than once: %d", got)
	}
	before := last
	alloc("the next one")
	if last != before+4096 {
		t.Fatalf("the counters moved again: %d after %d", last, before)
	}

	// A connected Mac asks while the load still writes the entries: it gets no
	// number, and the proxy does not take the volume for a known one.
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, "i1", "x", 0).Err(); err != nil {
		t.Fatal(err)
	}
	mustDeny(t, mac.do("INCRBY", "nextchunk", "4096"), ReasonProxyFenced, "INCRBY nextchunk during a load")
	mustDeny(t, mac.do("INCRBY", "nextinode", "1024"), ReasonProxyFenced, "INCRBY nextinode during a load")
	if n := rdb.Exists(ctx, LastRunIDKey, "nextchunk", "nextinode").Val(); n != 0 {
		t.Fatalf("%d keys were written during the load", n)
	}
	// Counters alone are no volume either: they do not make it a known one.
	if err := rdb.Set(ctx, "nextchunk", 5, 0).Err(); err != nil {
		t.Fatal(err)
	}
	mustDeny(t, mac.do("INCRBY", "nextchunk", "4096"), ReasonProxyFenced, "INCRBY nextchunk without a format record")
	if rdb.Exists(ctx, LastRunIDKey).Val() != 0 {
		t.Fatal("counters without a format record were recorded as a known volume")
	}
	volume(500000)
	alloc("after the load ended")
	_ = tp.Close()

	// The poll sees it too, so the log says so before a Mac writes.
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	volume(500000)
	knownVolume(t, rdb)
	tp = startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = 50 * time.Millisecond })
	if err := rdb.Del(ctx, LastRunIDKey).Err(); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if n, _ := rdb.Get(ctx, "nextchunk").Int64(); n >= restoreFenceBase {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no poll saw the loaded volume")
		}
	}
	_ = tp.Close()
}

// 15 Macs that reconnect after a restore take 61,440 slice numbers within
// seconds. A second restore of the same dump 30 s later must land above them.
func TestRestoreFenceMarginOutrunsManyMacs(t *testing.T) {
	now := time.Now()
	if d := restoreFenceMargin(now.Add(30*time.Second)) - restoreFenceMargin(now); d < 15*4096 {
		t.Fatalf("30 s add %d numbers, want at least %d", d, 15*4096)
	}
	if restores := (int64(1) << 53) / restoreFenceMargin(now); restores < 300 {
		t.Fatalf("only %d restores fit below 2^53", restores)
	}
}

// `juicefs load` sets the counters just above the highest number in the dump
// and never writes LastRunIDKey: a number that was handed out after the dump
// must not be handed out again, whenever the proxy meets the loaded volume.
func TestCrashFenceAfterMetadataRestore(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	get := func(key string) int64 {
		t.Helper()
		n, err := rdb.Get(ctx, key).Int64()
		if err != nil {
			t.Fatalf("GET %s: %v", key, err)
		}
		return n
	}
	load := func() { // what `juicefs load` leaves behind
		t.Helper()
		if err := rdb.FlushDB(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		if err := rdb.MSet(ctx, "setting", `{"Name":"zpool"}`, "nextchunk", 10, "nextinode", 12, "nextsession", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	noPoll := func(c *Config) { c.ModePoll = time.Hour }

	// Loaded while the proxy was stopped.
	load()
	tp := startProxy(t, addr, ModeEnforce, noPoll)
	for _, k := range []string{"nextchunk", "nextinode", "nextsession"} {
		if n := get(k); n < restoreFenceBase {
			t.Fatalf("%s = %d after a restore, want at least %d", k, n, restoreFenceBase)
		}
	}
	if rdb.Exists(ctx, LastRunIDKey).Val() != 1 {
		t.Fatal("the restore fence did not record the run")
	}
	if n := get(InodeMarkKey); n != 12 {
		t.Fatalf("the inode mark is %d, want 12: no skipped number was handed out", n)
	}
	_ = tp.Close()
	before := get("nextchunk")
	tp = startProxy(t, addr, ModeEnforce, noPoll)
	if n := get("nextchunk"); n != before {
		t.Fatalf("a proxy restart after the restore moved nextchunk from %d to %d", before, n)
	}
	_ = tp.Close()

	// The same dump again, a second later: above what the first restore used.
	used := before + 500
	time.Sleep(time.Second)
	load()
	tp = startProxy(t, addr, ModeEnforce, noPoll)
	if n := get("nextchunk"); n <= used {
		t.Fatalf("second restore: nextchunk = %d, not above %d, which the first restore handed out", n, used)
	}
	_ = tp.Close()

	// Loaded while the proxy runs, seen by no poll: the first allocation waits for the fence.
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	tp = startProxy(t, addr, ModeEnforce, noPoll)
	mac := tp.raw(t)
	mac.login("mac1")
	load()
	if v := mac.do("INCRBY", "nextchunk", "4096"); v.Type != ':' || v.Int < restoreFenceBase {
		t.Fatalf("first allocation after a load under a running proxy = %+v, want at least %d", v, restoreFenceBase)
	}
	_ = tp.Close()

	// A counter near its limit: nothing moves, and nothing is handed out.
	load()
	if err := rdb.Set(ctx, "nextinode", strconv.FormatUint(TrashInode-uint64(restoreFenceBase), 10), 0).Err(); err != nil {
		t.Fatal(err)
	}
	tp = startProxy(t, addr, ModeEnforce, noPoll)
	if n := get("nextchunk"); n != 10 {
		t.Fatalf("nextinode at its limit: nextchunk = %d, want 10", n)
	}
	mac = tp.raw(t)
	mac.login("mac1")
	mustDeny(t, mac.do("INCRBY", "nextchunk", "4096"), ReasonProxyFenced, "allocation while the restore fence is blocked")
}

// A volume that was just formatted has handed out no number: it starts low.
func TestCrashFenceFreshFormatStartsLow(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)
	tp := startProxy(t, addr, ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })
	if err := rdb.Set(ctx, "setting", `{"Name":"zpool"}`, 0).Err(); err != nil { // juicefs format
		t.Fatal(err)
	}
	mac := tp.raw(t)
	mac.login("mac1")
	if v := mac.do("INCRBY", "nextchunk", "4096"); v.Type != ':' || v.Int != 4096 {
		t.Fatalf("first allocation on a new volume = %+v, want 4096", v)
	}
	_ = tp.Close()
	startProxy(t, addr, ModeEnforce)
	if n, err := rdb.Get(ctx, "nextchunk").Int64(); err != nil || n != 4096 {
		t.Fatalf("nextchunk after a proxy restart = %d (%v), want 4096", n, err)
	}
}
