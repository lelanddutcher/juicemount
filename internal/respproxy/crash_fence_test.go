package respproxy

import (
	"bufio"
	"fmt"
	"net"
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
	evals    int
	lastKey  string
	counters map[string]int64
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
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

func (f *fakeCrashFenceRedis) serve(c net.Conn) {
	defer c.Close()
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
		case "SELECT", "CLIENT":
			reply = "+OK\r\n"
		case "HGET":
			reply = "$-1\r\n"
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
			if f.readOnly {
				reply = "-READONLY You can't write against a read only replica.\r\n"
			} else if len(args) >= 9 && string(args[1]) == crashFenceLua {
				curr := string(args[7])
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
			} else {
				reply = "-ERR unexpected eval\r\n"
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
	if err := rdb.MSet(ctx, "nextchunk", 4096, "nextinode", 2048, "nextsession", 9).Err(); err != nil {
		t.Fatal(err)
	}
	tp1 := startProxy(t, addr, ModeEnforce)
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
}
