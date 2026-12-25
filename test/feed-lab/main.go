//go:build linux

// Command feed-lab measures how long this client needs to see a teammate's
// change that was made while its Redis event feed was cut. See README.md.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	redisPort = "7001"
	mate      = "/mnt/mate" // the teammate's mount of the volume
	mac       = "/mnt/mac"  // this client's own juicefs mount
)

var (
	work    = flag.String("work", "/work", "data folder")
	cause   = flag.String("cause", "", "run this one cause (internal)")
	only    = flag.String("only", "", "comma list of causes; empty means all")
	limit   = flag.Duration("limit", 180*time.Second, "give up on a change after this long")
	entries = flag.Int("entries", 0, "extra files in the volume (a longer scan)")
	delay   = flag.Duration("delay", 0, "one-way delay of every client's link, on top of the cause's own")
	server  = flag.String("server", "127.0.0.1:"+redisPort, "what the clients connect to (internal: the server's proxy)")
	user    = flag.String("user", "", "name:password of the clients there (internal)")
	resp    = flag.String("respproxy", "", "put this jm-respproxy binary between the clients and Redis")
	jobs    = flag.Int("jobs", 30, "causes at once")
	rounds  = flag.Int("rounds", 0, "run the repeated cuts of the whole link (rounds.go), this many for each arm")
	copies  = flag.Int("copies", 1, "with -rounds: clients for each arm")
	arm     = flag.String("arm", "", "run this one arm (internal)")
	volume  = flag.Int("db", 0, "Redis database of the arm's volume (internal)")
)

// env is one client with its own link.
type env struct {
	p     *proxy
	rc    *metadata.RedisClient
	store *metadata.Store
	dir   string       // the cause's folder inside the volume
	have  atomic.Int64 // runBurst: files seen
}

// A cause cuts the link, lets change run in the gap, and returns the moment
// the link was whole again (zero: it never fails or heals by itself).
type cut func(e *env, change func()) time.Time

type causeSpec struct {
	name  string
	what  string
	delay time.Duration
	alone bool // touches the shared server
	reach bool // with the app's reachability monitor
	high  bool // a far link: the catch-up scan runs in the background
	run   cut
}

func gapReset(s scope, hold time.Duration) cut {
	return func(e *env, change func()) time.Time {
		done := make(chan struct{})
		go func() { e.p.reset(s, hold); close(done) }()
		time.Sleep(min(hold/4, time.Second))
		change()
		<-done
		return time.Now()
	}
}

func gapSilent(s scope, d time.Duration, thenReset bool) cut {
	return func(e *env, change func()) time.Time {
		done := make(chan struct{})
		go func() { e.p.silence(s, d, thenReset); close(done) }()
		time.Sleep(time.Second)
		change()
		<-done
		return time.Now()
	}
}

func gapKill(e *env, change func()) time.Time {
	// The teammate's changes start the moment the feed ends.
	ran := make(chan struct{})
	var once sync.Once
	e.p.mu.Lock()
	e.p.onFeedClose = func() { once.Do(func() { change(); close(ran) }) }
	e.p.mu.Unlock()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:" + redisPort})
	defer rdb.Close()
	for _, a := range e.p.feedAddrs() {
		if err := rdb.ClientKillByFilter(context.Background(), "ADDR", a).Err(); err != nil {
			log.Printf("client kill %s: %v", a, err)
		}
	}
	at := time.Now()
	<-ran
	return at
}

func gapForget(e *env, change func()) time.Time {
	e.p.forget()
	time.Sleep(time.Second)
	change()
	return time.Now()
}

func gapRestart(unset bool) cut {
	return func(e *env, change func()) time.Time {
		if unset {
			// A server that got the flag at run time loses it here.
			if err := startRedis(""); err != nil {
				log.Fatal(err)
			}
		} else if err := startRedis("KEA"); err != nil {
			log.Fatal(err)
		}
		at := time.Now()
		change()
		return at
	}
}

var causes = []causeSpec{
	{name: "none", what: "no cut (control)", run: func(e *env, change func()) time.Time { change(); return time.Now() }},
	{name: "kill", what: "CLIENT KILL of the feed, near link", run: gapKill},
	{name: "kill-far", what: "CLIENT KILL of the feed, 160 ms round trip", delay: 80 * time.Millisecond, run: gapKill},
	{name: "reset-5", what: "feed reset, link back after 5 s", run: gapReset(feedOnly, 5*time.Second)},
	{name: "reset-5-far", what: "the same, 160 ms round trip, background scan", delay: 80 * time.Millisecond, high: true, run: gapReset(feedOnly, 5*time.Second)},
	{name: "silent-5", what: "feed silent 5 s, then goes on", run: gapSilent(feedOnly, 5*time.Second, false)},
	{name: "silent-20", what: "feed silent 20 s, then goes on", run: gapSilent(feedOnly, 20*time.Second, false)},
	{name: "silent-120", what: "feed silent 120 s, then goes on", run: gapSilent(feedOnly, 120*time.Second, false)},
	{name: "silent-5-reset", what: "feed silent 5 s, then reset", run: gapSilent(feedOnly, 5*time.Second, true)},
	{name: "silent-20-reset", what: "feed silent 20 s, then reset", run: gapSilent(feedOnly, 20*time.Second, true)},
	{name: "silent-120-reset", what: "feed silent 120 s, then reset", run: gapSilent(feedOnly, 120*time.Second, true)},
	{name: "forgotten", what: "feed's server side gone, socket stays open", run: gapForget},
	{name: "all-reset-5", what: "all connections reset, link back after 5 s", reach: true, run: gapReset(all, 5*time.Second)},
	{name: "all-reset-20", what: "all connections reset, link back after 20 s", reach: true, run: gapReset(all, 20*time.Second)},
	{name: "all-silent-20", what: "all connections silent 20 s, then reset", reach: true, run: gapSilent(all, 20*time.Second, true)},
	{name: "restart", what: "Redis restarted", alone: true, run: gapRestart(false)},
	{name: "restart-unset", what: "Redis restarted, the notify setting was not in its file", alone: true, run: gapRestart(true)},
	{name: "flap", what: "feed cut every 3 s for 2 min", run: runFlap},
	{name: "flap-far", what: "the same with a slow scan", delay: 80 * time.Millisecond, high: true, run: runFlap},
	{name: "busy", what: "feed reset 5 s while a teammate saves 5 files a second elsewhere", run: runBusy},
	{name: "looked", what: "no cut, this Mac listed the folder just before", run: runLooked},
	{name: "looked-reset-5", what: "feed reset 5 s, this Mac listed the folder just before", run: func(e *env, change func()) time.Time {
		look(e)
		return gapReset(feedOnly, 5*time.Second)(e, change)
	}},
	{name: "burst", what: "no cut, a teammate makes 600 folders at once", alone: true, run: runBurst},
	{name: "quiet", what: "no cut for 3 min: the cost of a healthy feed", run: runQuiet},
}

func runFlap(e *env, change func()) time.Time {
	stop := time.Now().Add(2 * time.Minute)
	changed := make(chan struct{})
	go func() { time.Sleep(60 * time.Second); change(); close(changed) }()
	for time.Now().Before(stop) {
		e.p.reset(feedOnly, 200*time.Millisecond)
		time.Sleep(3 * time.Second)
	}
	<-changed
	return time.Now()
}

func runBusy(e *env, change func()) time.Time {
	other := filepath.Join(mate, e.dir+"-other")
	must(os.MkdirAll(other, 0o755))
	go func() {
		for i := 0; ; i++ {
			_ = os.WriteFile(filepath.Join(other, fmt.Sprint(i%50)), []byte(fmt.Sprint(i)), 0o644)
			time.Sleep(200 * time.Millisecond)
		}
	}()
	time.Sleep(5 * time.Second)
	return gapReset(feedOnly, 5*time.Second)(e, change)
}

func look(e *env) {
	_ = filepath.WalkDir(filepath.Join(mac, e.dir), func(p string, d os.DirEntry, err error) error {
		_, _ = os.Stat(p)
		return nil
	})
}

func runLooked(e *env, change func()) time.Time {
	look(e)
	change()
	return time.Now()
}

// runBurst: more folders change at once than the feed follows one by one.
func runBurst(e *env, change func()) time.Time {
	top := filepath.Join(mate, e.dir+"-many")
	must(os.MkdirAll(top, 0o755))
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < 600; i += 8 {
				d := filepath.Join(top, fmt.Sprintf("%04d", i))
				must(os.Mkdir(d, 0o755))
				must(os.WriteFile(filepath.Join(d, "file"), []byte("x"), 0o644))
			}
		}()
	}
	change()
	wg.Wait()
	at := time.Now()
	go func() {
		n := 0
		for ; n < 600; time.Sleep(100 * time.Millisecond) {
			n = 0
			for i := 0; i < 600; i++ {
				if e.store.LookupByPath(fmt.Sprintf("%s-many/%04d/file", e.dir, i)) != nil {
					n++
				}
			}
			e.have.Store(int64(n))
		}
	}()
	return at
}

func runQuiet(e *env, change func()) time.Time {
	time.Sleep(3 * time.Minute)
	change()
	return time.Now()
}

// ---- the server and the two mounts ----

func startRedis(notify string) error {
	pidfile := filepath.Join(*work, "redis.pid")
	if b, err := os.ReadFile(pidfile); err == nil {
		_ = exec.Command("kill", strings.TrimSpace(string(b))).Run()
		for i := 0; i < 200; i++ {
			c, err := net.DialTimeout("tcp", "127.0.0.1:"+redisPort, 100*time.Millisecond)
			if err != nil {
				break
			}
			_ = c.Close()
			time.Sleep(10 * time.Millisecond)
		}
	}
	args := []string{"--port", redisPort, "--dir", *work, "--pidfile", pidfile, "--daemonize", "yes",
		"--appendonly", "yes", "--save", "", "--logfile", filepath.Join(*work, "redis.log")}
	if notify != "" {
		args = append(args, "--notify-keyspace-events", notify)
	}
	if out, err := exec.Command("redis-server", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("redis-server: %v: %s", err, out)
	}
	for i := 0; i < 500; i++ {
		if out, _ := exec.Command("redis-cli", "-p", redisPort, "ping").Output(); strings.HasPrefix(string(out), "PONG") {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("redis does not answer")
}

func setup() {
	must(os.MkdirAll(filepath.Join(*work, "objects"), 0o755))
	must(startRedis("KEA"))
	url := "redis://127.0.0.1:" + redisPort + "/1"
	run("juicefs", "format", "--storage", "file", "--bucket", filepath.Join(*work, "objects")+"/", "--trash-days", "0", url, "lab")
	for _, m := range []string{mate, mac} {
		must(os.MkdirAll(m, 0o755))
		// This Mac's mount remembers names as the app's does (health/fuse.go).
		ttl := "1"
		if m == mac {
			ttl = "60"
		}
		run("juicefs", "mount", "-d", "--no-usage-report", "--attr-cache", "1", "--entry-cache", ttl, "--dir-entry-cache", ttl, "--cache-dir", filepath.Join(*work, "cache", filepath.Base(m)),
			"--log", filepath.Join(*work, filepath.Base(m)+".log"), url, m)
	}
	if *resp != "" {
		startRespproxy()
	}
	for i := 0; i < *entries; i++ {
		d := filepath.Join(mate, "bulk", fmt.Sprintf("d%04d", i/500))
		if i%500 == 0 {
			must(os.MkdirAll(d, 0o755))
		}
		must(os.WriteFile(filepath.Join(d, fmt.Sprintf("f%06d", i)), nil, 0o644))
	}
}

// startRespproxy runs the server's real proxy, with one enrolled Mac.
func startRespproxy() {
	const pw = "feed-lab-password-of-one-mac"
	hash := exec.Command(*resp, "hash")
	hash.Stdin = strings.NewReader(pw + "\n")
	phc, err := hash.Output()
	must(err)
	dir := filepath.Join(*work, "respproxy")
	must(os.MkdirAll(dir, 0o700))
	write := func(name string, v any) string {
		b, err := json.Marshal(v)
		must(err)
		p := filepath.Join(dir, name)
		must(os.WriteFile(p, b, 0o600))
		return p
	}
	principals := write("principals.json", map[string]any{"principals": []map[string]string{
		{"name": "mac1", "kind": "mac", "host": "mac1", "argon2id": strings.TrimSpace(string(phc))}}})
	*server, *user = "127.0.0.1:7002", "mac1:"+pw
	cmd := exec.Command(*resp, "-config", write("config.json", map[string]any{
		"listen": *server, "upstream": "127.0.0.1:" + redisPort, "principals": principals,
		"mode": "enforce", "volume_db": 1, "singleton": false}))
	lf, err := os.Create(filepath.Join(*work, "respproxy.log"))
	must(err)
	cmd.Stdout, cmd.Stderr = lf, lf
	must(cmd.Start())
	for i := 0; i < 250; i++ {
		if c, err := net.Dial("tcp", *server); err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	log.Fatal("the proxy does not listen; see respproxy.log")
}

func run(name string, args ...string) {
	if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
		log.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// ---- one client ----

type result struct {
	Cause    string             `json:"cause"`
	What     string             `json:"what"`
	SeenSec  map[string]float64 `json:"seen_sec"` // from "link whole again"; -1: not seen
	AfterChg map[string]float64 `json:"after_change_sec"`
	GapMs    int64              `json:"feed_gap_ms"` // first feed end to last PSUBSCRIBE; -1: none
	Subs     int                `json:"subscribes"`
	ScansGap int                `json:"scans_during"`
	Scans    int                `json:"scans_after"`
	ScanMs   int64              `json:"last_scan_ms"`
	BytesKB  int64              `json:"bytes_down_kb"`
	Events   []string           `json:"events"` // engagement and reachability changes
}

func client(spec causeSpec) {
	base := filepath.Join(*work, "run", spec.name)
	must(os.MkdirAll(base, 0o755))
	lf, err := os.Create(filepath.Join(base, "client.log"))
	must(err)
	must(jmlog.Init(jmlog.Config{Stderr: lf}))
	log.SetOutput(lf)

	folder := filepath.Join(mate, spec.name)
	must(os.MkdirAll(filepath.Join(folder, "old-name"), 0o755))
	for f, body := range map[string]string{"replaced": "one", "written": "one", "deleted": "one", "old-name/child": "one"} {
		must(os.WriteFile(filepath.Join(folder, f), []byte(body), 0o644))
	}

	p, err := newProxy(*server, spec.delay+*delay)
	must(err)
	store, err := metadata.Open(filepath.Join(base, "mirror.db"))
	must(err)
	if spec.high {
		netprofile.Default().ObserveRTT(2 * (spec.delay + *delay))
	}
	pin.SetFUSEIdentityPath(mac)
	login := ""
	if *user != "" {
		login = *user + "@"
	}
	rc, err := metadata.NewRedisClient("redis://"+login+p.addr()+"/1", store)
	must(err)
	rc.SetPathConfig("/Volumes/lab", mac)
	e := &env{p: p, rc: rc, store: store, dir: spec.name}

	res := result{Cause: spec.name, What: spec.what, SeenSec: map[string]float64{}, AfterChg: map[string]float64{}, GapMs: -1}
	var evMu sync.Mutex
	begin := time.Now()
	note := func(s string) {
		evMu.Lock()
		res.Events = append(res.Events, fmt.Sprintf("%.1f %s", time.Since(begin).Seconds(), s))
		evMu.Unlock()
	}
	if spec.reach {
		// The app's wiring (internal/serve/cache_owner.go), without the
		// cache session: a lost backend is unqualified until it is back.
		reach := health.NewReachability(p.addr())
		rc.SetBackendQualified(true)
		reach.OnChange(func(up bool, reason string) {
			note(fmt.Sprintf("reachable=%v", up))
			rc.SetBackendQualified(up)
			if up {
				rc.TriggerSync()
			}
		})
		metadata.SetClassSignals(nil, reach.Reachable)
		reach.Start()
	}
	must(rc.SyncOnce())
	rc.Start()
	waitEnabled(rc)
	time.Sleep(3 * time.Second)

	// Watch the state without a command on the link: it is in the log.
	mark := time.Now()
	subs0, bytes0 := p.watch()
	note("cut")
	var changed time.Time
	change := func() {
		must(os.WriteFile(filepath.Join(folder, "created"), []byte("new"), 0o644))
		must(os.WriteFile(filepath.Join(mate, "."+spec.name+".tmp"), []byte("replacement"), 0o644))
		must(os.Rename(filepath.Join(mate, "."+spec.name+".tmp"), filepath.Join(folder, "replaced")))
		f, err := os.OpenFile(filepath.Join(folder, "written"), os.O_APPEND|os.O_WRONLY, 0)
		must(err)
		_, err = f.WriteString("-more")
		must(err)
		must(f.Close())
		must(os.Rename(filepath.Join(folder, "old-name"), filepath.Join(folder, "new-name")))
		must(os.Remove(filepath.Join(folder, "deleted")))
		changed = time.Now()
		note("changed")
	}
	whole := spec.run(e, change)
	note("link whole")
	res.ScansGap = p.scansSince(mark)

	size := func(name string, want int64) func() bool {
		return func() bool {
			en := store.LookupByPath(spec.name + "/" + name)
			return en != nil && en.Size == want
		}
	}
	gone := func(name string) func() bool {
		return func() bool { return store.LookupByPath(spec.name+"/"+name) == nil }
	}
	checks := map[string]func() bool{
		"create": size("created", 3), "replace": size("replaced", 11), "write": size("written", 8),
		"rename-new": size("new-name/child", 3), "rename-old": gone("old-name/child"), "delete": gone("deleted"),
	}
	if spec.name == "burst" {
		checks["burst"] = func() bool { return e.have.Load() == 600 }
	}
	for name := range checks {
		res.SeenSec[name], res.AfterChg[name] = -1, -1
	}
	for end := time.Now().Add(*limit); time.Now().Before(end) && len(checks) > 0; time.Sleep(50 * time.Millisecond) {
		for name, ok := range checks {
			if ok() {
				res.SeenSec[name] = max(0, time.Since(whole).Seconds())
				res.AfterChg[name] = time.Since(changed).Seconds()
				delete(checks, name)
			}
		}
	}
	if spec.name == "burst" {
		note(fmt.Sprintf("files of the burst seen: %d of 600", e.have.Load()))
	}
	time.Sleep(3 * time.Second)
	res.Scans = p.scansSince(whole)
	last, n := p.lastSubscribe()
	res.Subs = n - subs0
	if n > subs0 && !p.feedClosed.IsZero() {
		res.GapMs = last.Sub(p.feedClosed).Milliseconds()
	}
	res.ScanMs = rc.LastSyncDuration().Milliseconds()
	res.BytesKB = (p.bytesDown - bytes0) >> 10
	b, err := json.MarshalIndent(res, "", " ")
	must(err)
	must(os.WriteFile(filepath.Join(base, "result.json"), b, 0o644))
	os.Exit(0) // the process is the client; nothing to save
}

func waitEnabled(rc *metadata.RedisClient) {
	for end := time.Now().Add(90 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if rc.KeyspaceStatus(context.Background()).Engagement == "ENABLED" {
			return
		}
	}
	log.Fatal("the feed never became ENABLED")
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if *arm != "" {
		for _, s := range roundsSpecs {
			if s.name == *arm {
				roundsClient(s, *volume)
			}
		}
		log.Fatalf("no arm %q", *arm)
	}
	if *rounds > 0 {
		runRounds()
		return
	}
	if *cause != "" {
		for _, c := range causes {
			if c.name == *cause {
				client(c)
			}
		}
		log.Fatalf("no cause %q", *cause)
	}
	setup()
	want := map[string]bool{}
	for _, n := range strings.Split(*only, ",") {
		if n != "" {
			want[n] = true
		}
	}
	var together, alone []causeSpec
	for _, c := range causes {
		switch {
		case len(want) > 0 && !want[c.name]:
		case *resp != "" && strings.HasPrefix(c.name, "kill"): // Redis does not see the clients' addresses
		case c.alone:
			alone = append(alone, c)
		default:
			together = append(together, c)
		}
	}
	sem := make(chan struct{}, *jobs)
	var wg sync.WaitGroup
	for _, c := range together {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			spawn(c)
		}()
	}
	wg.Wait()
	for _, c := range alone {
		spawn(c)
	}
	report()
}

func spawn(c causeSpec) {
	log.Printf("start %s", c.name)
	args := []string{"-cause", c.name, "-work", *work, "-limit", limit.String(), "-delay", delay.String(), "-server", *server, "-user", *user}
	cmd := exec.Command("/proc/self/exe", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Printf("%s: %v %s (see run/%s/client.log)", c.name, err, out, c.name)
	}
	log.Printf("done %s", c.name)
}

func report() {
	files, _ := filepath.Glob(filepath.Join(*work, "run", "*", "result.json"))
	byName := map[string]result{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		must(err)
		var r result
		must(json.Unmarshal(b, &r))
		byName[r.Cause] = r
	}
	cols := []string{"create", "replace", "write", "rename-new", "rename-old", "delete"}
	if r, ok := byName["burst"]; ok {
		fmt.Printf("burst: %.1f s, %v\n", r.SeenSec["burst"], r.Events)
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "| Cause | %s | feed gap | scans in the gap | scans after | one scan |\n|%s\n", strings.Join(cols, " | "), strings.Repeat(" --- |", len(cols)+5))
	for _, c := range causes {
		r, ok := byName[c.name]
		if !ok {
			continue
		}
		fmt.Fprintf(&sb, "| %s |", r.What)
		for _, k := range cols {
			if v := r.SeenSec[k]; v < 0 {
				fmt.Fprintf(&sb, " not seen |")
			} else {
				fmt.Fprintf(&sb, " %.1f |", v)
			}
		}
		fmt.Fprintf(&sb, " %d ms | %d | %d | %d ms |\n", r.GapMs, r.ScansGap, r.Scans, r.ScanMs)
	}
	fmt.Print(sb.String())
	must(os.WriteFile(filepath.Join(*work, "table.md"), []byte(sb.String()), 0o644))
}
