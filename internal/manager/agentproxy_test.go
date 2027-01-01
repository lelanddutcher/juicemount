package manager

import (
	"bufio"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
)

func TestAgentProxyLifecycle(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("JM_AUDIT_DIR", dir)
	f := newHistoryFixture(t)
	e := newAgentEnv(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ok := func(st syscall.Errno) {
		t.Helper()
		if st != 0 {
			t.Fatal(st)
		}
	}
	var other, outside meta.Ino
	f.dir(f.data, "other", &other)
	f.dir(f.data, "outside", &outside)
	old := f.save("Cut.prproj")
	var before uint64
	ok(f.m.NewSlice(f.ctx, &before))
	ok(f.m.Write(f.ctx, old, 0, 0, meta.Slice{Id: before, Size: 123, Len: 123}, time.Now()))
	f.on()
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	mint := func() mintReply {
		return e.mint("Al", map[string]any{"name": "Render", "projects": []string{"/data/film", "/data/other"}, "write_budget_bytes": 4096, "expires_at": expires})
	}
	path := filepath.Join(e.people.opts.ProxyDir, proxyPrincipalsName)
	ps, err := respproxy.LoadPrincipals(path)
	must(err)
	opts, err := redisurl.Parse(f.url)
	must(err)
	log, err := auditlog.Open(dir, auditlog.Options{})
	must(err)
	defer log.Close()
	proxy, err := respproxy.New(respproxy.Config{Upstream: opts.Addr, Principals: ps, Mode: respproxy.ModeEnforce, VolumeDB: opts.DB, Logf: t.Logf, ModePoll: time.Hour, Audit: log, AuditWindow: 20 * time.Millisecond})
	must(err)
	var clock atomic.Int64
	clock.Store(time.Now().UnixMilli())
	proxy.Auth.Now = func() time.Time { return time.UnixMilli(clock.Load()) }
	e.stopReload()
	defer startProxyReloadLoop(t, e.people.opts.ProxyDir, proxy.Auth)()
	eng := respproxy.NewLeaseEngine(respproxy.LeaseConfig{Side: proxy.Side(), VolumeDB: opts.DB, Logf: t.Logf, SweepEvery: time.Hour, FlushEvery: 50 * time.Millisecond})
	must(eng.Start())
	defer eng.Close()
	proxy.SetPolicy(eng)
	must(proxy.Start())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	go proxy.Serve(ln)
	defer proxy.Close()
	connect := func(name, secret string) meta.Meta {
		conf := meta.DefaultConf()
		conf.NoBGJob = true
		client := meta.NewClient(fmt.Sprintf("redis://%s@%s/%d", url.UserPassword(name, secret), ln.Addr(), opts.DB), conf)
		_, err := client.Load(true)
		must(err)
		return client
	}
	// Undo requires a continuous audit log dating back to token creation.
	// Start it with a real Mac write before the agent is provisioned.
	mac := connect(macPrincipalName(e.macs["Al"][0]), testMacSecret)
	var prior meta.Ino
	ok(mac.Create(f.ctx, outside, "prior", 0644, 0, 0, &prior, nil))
	mac.Shutdown()
	must(log.Sync())
	m := mint()
	id := m.AgentToken.ID
	for _, p := range []string{path, e.people.opts.StatePath} {
		b, err := os.ReadFile(p)
		must(err)
		if strings.Contains(string(b), m.Token) {
			t.Fatal("plaintext token persisted")
		}
	}

	// Raw sockets cannot silently reconnect after a reload.
	login := func(token mintReply, allow bool) func() bool {
		t.Helper()
		c, err := net.Dial("tcp", ln.Addr().String())
		must(err)
		t.Cleanup(func() { c.Close() })
		r := bufio.NewReader(c)
		command := func(args ...string) string {
			must(c.SetDeadline(time.Now().Add(3 * time.Second)))
			w := bufio.NewWriter(c)
			var data [][]byte
			for _, arg := range args {
				data = append(data, []byte(arg))
			}
			if respproxy.WriteCommand(w, data) != nil || w.Flush() != nil {
				return ""
			}
			line, _ := r.ReadString('\n')
			return line
		}
		reply := command("AUTH", token.AgentToken.ProxyLogin, token.Token)
		if allow && reply != "+OK\r\n" || !allow && !strings.Contains(reply, "WRONGPASS") {
			t.Fatalf("AUTH allow=%v got %q", allow, reply)
		}
		return func() bool { return command("PING") == "+PONG\r\n" }
	}
	ping := login(m, true)
	client := connect(m.AgentToken.ProxyLogin, m.Token)
	defer client.Shutdown()
	create := func(parent meta.Ino, name string) (meta.Ino, syscall.Errno) {
		var ino meta.Ino
		st := client.Create(f.ctx, parent, name, 0644, 0, 0, &ino, nil)
		return ino, st
	}
	if _, st := create(outside, "bad"); st == 0 {
		t.Fatal("outside write allowed")
	}
	_, st := create(other, "allowed")
	ok(st)
	tmp, st := create(f.film, "save.tmp")
	ok(st)
	write := func(n uint32) syscall.Errno {
		var slice uint64
		ok(client.NewSlice(f.ctx, &slice))
		return client.Write(f.ctx, tmp, 0, 0, meta.Slice{Id: slice, Size: n, Len: n}, time.Now())
	}
	ok(write(4096))
	if write(1) == 0 {
		t.Fatal("over budget")
	}
	ok(client.Rename(f.ctx, f.film, "save.tmp", f.film, "Cut.prproj", 0, nil, nil))
	api := "/api/agent-tokens/" + id
	if rec := e.do("Al", "PATCH", api+"/scope", map[string]any{"projects": []string{"/data/film"}}); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	if _, st := create(other, "removed"); st == 0 {
		t.Fatal("removed project still writable")
	}
	denials := map[respproxy.Reason]int{}
	for _, d := range proxy.Stats.Snapshot().Recent {
		if d.Principal == m.AgentToken.ProxyLogin && d.Outcome == respproxy.DecDeny {
			denials[d.Reason]++
		}
	}
	if denials[respproxy.ReasonNotGranted] < 2 || denials[respproxy.ReasonWriteBudget] < 1 {
		t.Fatalf("unexpected denials: %v", denials)
	}
	if !ping() {
		t.Fatal("lost session before revoke")
	}
	if rec := e.do("Al", "DELETE", api, nil); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	if ping() {
		t.Fatal("revoked session survived")
	}
	login(m, false)
	second := mint()
	ping = login(second, true)
	if !ping() {
		t.Fatal("expired early")
	}
	clock.Store(expires.UnixMilli())
	if ping() {
		t.Fatal("expired session survived")
	}
	login(second, false)
	proxy.Close()
	must(log.Sync())
	page, err := auditlog.Query(dir, auditlog.Filter{}, 0, 1000)
	must(err)
	found := false
	for _, r := range page.Records {
		if r.Agent == id && r.AgentName == "Render" && r.Type == auditlog.TypeIntent {
			found = true
		}
	}
	if !found {
		t.Fatal("missing attributed intent")
	}
	f.do("POST", "/api/history/run", nil, 200)
	// Serve activity and undo from the same API and principal store as mint.
	e.a.history = f.keeper(time.Now)
	e.a.volTrash = e.a.history.trash
	e.a.destMount = "/jfs"
	view, err := e.a.volTrash.reader()
	must(err)
	defer view.Close()
	e.a.registerAgentActivity(e.mux, "/manager", e.people, dir, nil)
	activity := &trashFixture{t: t, mux: e.mux}
	url := "/manager/api/agent-activity/" + id
	if plan := activity.do("GET", url, nil, 200, "X-JuiceMount-Admin-Key", collectionsAdminKey); plan["undoable"] != 1.0 || plan["token"] == nil || plan["file_records"] == 0.0 {
		t.Fatalf("plan %v", plan)
	}
	run := activity.do("POST", url+"/undo", nil, 200, "X-JuiceMount-Admin-Key", collectionsAdminKey)
	if run["done"] != 1.0 || run["failed"] != 0.0 {
		t.Fatal(run)
	}
	restored := run["restored"].([]any)[0].(map[string]any)["restored_at"].(string)
	var ino meta.Ino
	ok(f.m.Lookup(f.ctx, f.film, filepath.Base(restored), &ino, &meta.Attr{}, false))
	var slices []meta.Slice
	ok(f.m.Read(f.ctx, ino, 0, &slices))
	if len(slices) != 1 || slices[0].Id != before {
		t.Fatal("wrong restored content")
	}
	t.Log("4096 bytes accepted, 1 excess byte denied, 2 project denials, 0 surviving expired/revoked sessions, 1 original restored")
}

func TestAgentProxyRestartAndExpirySync(t *testing.T) {
	e := newAgentEnv(t)
	for _, expiry := range []any{nil, "bad", time.Now().Add(-time.Hour), time.Now().Add(91 * 24 * time.Hour)} {
		if rec := e.do("Al", "POST", "/api/agent-tokens", map[string]any{"name": "bad", "expires_at": expiry}); rec.Code != 400 {
			t.Fatalf("expiry %v: HTTP %d", expiry, rec.Code)
		}
	}
	m := e.mint("Al", map[string]any{"name": "agent"})
	if m.AgentToken.ProxyLogin != "" {
		t.Fatal("unscoped login")
	}
	if rec := e.do("Al", "PATCH", "/api/agent-tokens/"+m.AgentToken.ID+"/scope", map[string]any{"projects": []string{"/data/film"}}); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	opts := e.people.opts
	now := time.Now()
	opts.Now = func() time.Time { return now }
	path := filepath.Join(opts.ProxyDir, proxyPrincipalsName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	s, err := NewPrincipalStore(opts)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		ps, err := respproxy.LoadPrincipals(path)
		if err != nil {
			t.Fatal(err)
		}
		_, result := respproxy.NewAuthenticator(ps).Authenticate("localhost", "agent-"+m.AgentToken.ID, m.Token)
		if (result == respproxy.AuthOK) != want {
			t.Fatalf("proxy login %v, want enabled %v", result, want)
		}
	}
	check(true)
	now = time.UnixMilli(m.AgentToken.ExpiresAt)
	s.mu.Lock()
	err = s.syncPeopleLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	check(false)
}
