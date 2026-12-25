//go:build linux

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// ROUNDS: one Mac loses its WHOLE link again and again. The other causes cut
// one client once, in one folder, and leave this Mac's own mount connected.
// Here the mount goes through the same link, the client process stays the same
// for all rounds, and the changes are in the top folder and in ten deep ones.
// Every client has a volume of its own: an event in a shared top folder would
// have it read again and hide a forgotten deletion.

const roundFolders = 10

type roundsSpec struct {
	name   string
	what   string
	delay  time.Duration // one way
	hold   time.Duration // how long the link is away
	reset  bool          // connections end; else their bytes are held and go on
	double bool          // the changes come in a second cut, 20 s after the first
	looked bool          // this Mac lists the folders and asks about each name
	busy   bool          // a teammate saves all the time in another folder
	trash  int           // days
}

var roundsSpecs = []roundsSpec{
	{name: "near", what: "near, silent 5 s", hold: 5 * time.Second, looked: true, trash: 1},
	{name: "near-reset", what: "near, reset, away 5 s", hold: 5 * time.Second, reset: true, looked: true, trash: 1},
	{name: "near-short", what: "near, reset, away 1 s", hold: time.Second, reset: true, looked: true, trash: 1},
	{name: "near-second", what: "near, second cut in a minute", hold: 5 * time.Second, reset: true, double: true, looked: true, trash: 1},
	{name: "near-unseen", what: "near, nobody looked, no trash", hold: 5 * time.Second, reset: true},
	{name: "near-busy", what: "near, a teammate saves all the time", hold: 5 * time.Second, reset: true, looked: true, busy: true, trash: 1},
	{name: "far", what: "160 ms, silent 5 s", delay: 80 * time.Millisecond, hold: 5 * time.Second, looked: true, trash: 1},
	{name: "far-reset", what: "160 ms, reset, away 5 s", delay: 80 * time.Millisecond, hold: 5 * time.Second, reset: true, looked: true, trash: 1},
	{name: "far-second", what: "160 ms, second cut in a minute", delay: 80 * time.Millisecond, hold: 5 * time.Second, reset: true, double: true, looked: true, trash: 1},
	{name: "far-unseen", what: "160 ms, nobody looked, no trash", delay: 80 * time.Millisecond, hold: 5 * time.Second, reset: true},
	{name: "far-busy", what: "160 ms, a teammate saves all the time", delay: 80 * time.Millisecond, hold: 5 * time.Second, reset: true, looked: true, busy: true, trash: 1},
	{name: "near-trash", what: "near, nobody looked, with a trash", hold: 5 * time.Second, reset: true, trash: 1},
	{name: "far-trash", what: "160 ms, nobody looked, with a trash", delay: 80 * time.Millisecond, hold: 5 * time.Second, reset: true, trash: 1},
}

type roundResult struct {
	Arm     string    `json:"arm"`
	What    string    `json:"what"`
	News    []float64 `json:"news_sec"`    // each round: new, changed and renamed names right; -1: not within the limit
	Deleted []float64 `json:"deleted_sec"` // deleted names and folders gone
	Left    []string  `json:"left"`        // what was wrong at the limit
	Lost    []string  `json:"lost"`        // names that left the list and must not
	Scans   int       `json:"scans"`
	KB      int64     `json:"kb_down"`
}

// macList is a folder's list as macOS keeps it: it lists again only when the
// folder's date, as the app's NFS server reports it, has moved.
type macList struct {
	at    time.Time
	names map[string]bool
}

type macView struct {
	store *metadata.Store
	lists map[string]macList
}

func (v *macView) shows(p string) bool {
	dir := filepath.Dir(p)
	date := time.Unix(1, 0) // nfs rootFileInfo: the top folder has no date of its own
	if e := v.store.LookupByPath(dir); e != nil {
		date = e.Mtime
	}
	date = v.store.DirectoryVisibilityMtime(dir, date)
	l, ok := v.lists[dir]
	if !ok || !l.at.Equal(date) {
		rows, err := v.store.ListChildrenForReadDir(dir)
		must(err)
		l = macList{date, map[string]bool{}}
		for _, e := range rows {
			l.names[e.Name] = true
		}
		v.lists[dir] = l
	}
	return l.names[filepath.Base(p)]
}

func roundsClient(spec roundsSpec, db int) {
	spec.name += fmt.Sprintf("-%d", db)
	base := filepath.Join(*work, "run", spec.name)
	must(os.MkdirAll(base, 0o755))
	lf, err := os.Create(filepath.Join(base, "client.log"))
	must(err)
	must(jmlog.Init(jmlog.Config{Stderr: lf}))
	log.SetOutput(lf)

	url := fmt.Sprintf("redis://127.0.0.1:%s/%d", redisPort, db)
	run("juicefs", "format", "--storage", "file", "--bucket", filepath.Join(*work, "objects")+"/",
		"--trash-days", fmt.Sprint(spec.trash), url, "lab"+fmt.Sprint(db))
	p, err := newProxy("127.0.0.1:"+redisPort, spec.delay)
	must(err)
	mate, mac := "/mnt/mate-"+spec.name, "/mnt/mac-"+spec.name
	viaLink := fmt.Sprintf("redis://%s/%d", p.addr(), db)
	for m, u := range map[string]string{mate: url, mac: viaLink} {
		must(os.MkdirAll(m, 0o755))
		ttl := "1"
		if m == mac {
			ttl = "60" // health/fuse.go metaCacheTTLs
		}
		run("juicefs", "mount", "-d", "--no-usage-report", "--attr-cache", "1", "--entry-cache", ttl, "--dir-entry-cache", ttl,
			"--cache-dir", filepath.Join(*work, "cache", filepath.Base(m)), "--log", filepath.Join(base, filepath.Base(m)+".log"), u, m)
	}

	folders := []string{""}
	for i := range roundFolders {
		folders = append(folders, fmt.Sprintf("deep/f%d/", i))
	}
	write := func(rel, body string) { must(os.WriteFile(filepath.Join(mate, rel), []byte(body), 0o644)) }
	prepare := func(r int) {
		for _, f := range folders {
			must(os.MkdirAll(filepath.Join(mate, f, fmt.Sprintf("gone-dir%d", r), "sub"), 0o755))
			write(fmt.Sprintf("%sgone-dir%d/sub/child", f, r), "one")
			for _, n := range []string{"gone", "changed", "before"} {
				write(fmt.Sprintf("%s%s%d", f, n, r), "one")
			}
		}
	}
	for _, f := range folders {
		must(os.MkdirAll(filepath.Join(mate, f), 0o755))
		write(f+"stays", "one")
	}
	for r := range *rounds {
		prepare(r)
	}
	must(os.MkdirAll(filepath.Join(mate, "other"), 0o755))

	store, err := metadata.Open(filepath.Join(base, "mirror.db"))
	must(err)
	if spec.delay > 0 {
		netprofile.Default().ObserveRTT(2 * spec.delay)
	}
	pin.SetFUSEIdentityPath(mac)
	rc, err := metadata.NewRedisClient(viaLink, store)
	must(err)
	rc.SetPathConfig("/Volumes/lab", mac)
	unsent := "deep/f0/unsent" // a save of this Mac that waits for its upload
	rc.SetSpoolGuard(func(p string) bool { return p == unsent })
	reach := health.NewReachability(p.addr())
	rc.SetBackendQualified(true)
	reach.OnChange(func(up bool, reason string) {
		jmlog.Info("lab: reachability", "up", up, "reason", reason)
		rc.SetBackendQualified(up)
		if up {
			rc.TriggerSync()
		}
	})
	metadata.SetClassSignals(nil, reach.Reachable)
	reach.Start()
	must(rc.SyncOnce())
	must(store.Insert(metadata.MakeEntry(unsent, false, 1234, time.Now(), 1<<40|7)))
	rc.Start()
	waitEnabled(rc)
	if spec.busy {
		go func() {
			for i := 0; ; i++ {
				_ = os.WriteFile(filepath.Join(mate, "other", fmt.Sprint(i%50)), []byte(fmt.Sprint(i)), 0o644)
				time.Sleep(200 * time.Millisecond)
			}
		}()
	}

	res := roundResult{Arm: spec.name, What: spec.what}
	begin := time.Now()
	_, bytes0 := p.watch()
	link := func(change func()) time.Time {
		done := make(chan struct{})
		go func() {
			if spec.reset {
				p.reset(all, spec.hold)
			} else {
				p.silence(all, spec.hold, false)
			}
			close(done)
		}()
		time.Sleep(min(spec.hold/5, time.Second))
		if change != nil {
			change()
		}
		<-done
		return time.Now()
	}
	lost := map[string]bool{}
	view := &macView{store: store, lists: map[string]macList{}}
	for r := range *rounds {
		if spec.looked {
			for _, f := range folders {
				view.shows(f + "stays")
				for _, n := range []string{"gone", "gone-dir", "before", "changed"} {
					_, _ = os.Lstat(filepath.Join(mac, fmt.Sprintf("%s%s%d", f, n, r)))
				}
			}
		}
		if spec.double {
			link(nil)
			time.Sleep(20 * time.Second)
		}
		jmlog.Info("lab: cut", "round", r+1)
		whole := link(func() {
			for _, f := range folders {
				write(fmt.Sprintf("%snew%d", f, r), "new")
				write(fmt.Sprintf("%schanged%d", f, r), "longer")
				must(os.Rename(filepath.Join(mate, fmt.Sprintf("%sbefore%d", f, r)), filepath.Join(mate, fmt.Sprintf("%safter%d", f, r))))
				must(os.Remove(filepath.Join(mate, fmt.Sprintf("%sgone%d", f, r))))
				must(os.RemoveAll(filepath.Join(mate, fmt.Sprintf("%sgone-dir%d", f, r))))
			}
		})
		jmlog.Info("lab: link whole", "round", r+1)
		// Where nobody looks there is no macOS list to go stale.
		shows := func(p string) bool { return store.LookupByPath(p) != nil }
		if spec.looked {
			shows = view.shows
		}
		has := func(p string, size int64) bool {
			e := store.LookupByPath(p)
			return e != nil && e.Size == size && shows(p)
		}
		wrong := func() (news, gone []string) {
			for _, f := range folders {
				for n, size := range map[string]int64{"new": 3, "changed": 6, "after": 3} {
					if p := fmt.Sprintf("%s%s%d", f, n, r); !has(p, size) {
						news = append(news, p)
					}
				}
				for _, n := range []string{"gone%d", "before%d", "gone-dir%d"} {
					if p := f + fmt.Sprintf(n, r); shows(p) {
						gone = append(gone, p)
					}
				}
				if p := fmt.Sprintf("%sgone-dir%d/sub/child", f, r); store.LookupByPath(p) != nil {
					gone = append(gone, p)
				}
				if !has(f+"stays", 3) {
					lost[f+"stays"] = true
				}
			}
			if !has(unsent, 1234) {
				lost[unsent] = true
			}
			return news, gone
		}
		tNews, tGone := -1.0, -1.0
		for (tNews < 0 || tGone < 0) && time.Since(whole) < *limit {
			news, gone := wrong()
			if len(news) == 0 && tNews < 0 {
				tNews = time.Since(whole).Seconds()
			}
			if len(gone) == 0 && tGone < 0 {
				tGone = time.Since(whole).Seconds()
			}
			time.Sleep(50 * time.Millisecond)
		}
		if news, gone := wrong(); len(news)+len(gone) > 0 {
			left := append(news, gone...)
			sort.Strings(left)
			res.Left = append(res.Left, fmt.Sprintf("round %d: %d: %s", r+1, len(left), strings.Join(left[:min(4, len(left))], " ")))
		}
		res.News, res.Deleted = append(res.News, tNews), append(res.Deleted, tGone)
	}
	for n := range lost {
		res.Lost = append(res.Lost, n)
	}
	res.Scans, res.KB = p.scansSince(begin), (p.bytesDown-bytes0)>>10
	b, err := json.MarshalIndent(res, "", " ")
	must(err)
	must(os.WriteFile(filepath.Join(base, "result.json"), b, 0o644))
	_ = exec.Command("umount", "-l", mac, mate).Run()
	os.Exit(0)
}

// runRounds runs every arm of the list in a process of its own, side by side.
func runRounds() {
	must(os.MkdirAll(filepath.Join(*work, "objects"), 0o755))
	must(os.MkdirAll(filepath.Join(*work, "run"), 0o755))
	run("redis-server", "--port", redisPort, "--dir", *work, "--daemonize", "yes", "--databases", "64", "--save", "",
		"--logfile", filepath.Join(*work, "redis.log"), "--notify-keyspace-events", "KEA")
	time.Sleep(time.Second)
	want := map[string]bool{}
	for _, n := range strings.Split(*only, ",") {
		if n != "" {
			want[n] = true
		}
	}
	done := make(chan struct{})
	n := 0
	for i := range len(roundsSpecs) * *copies {
		s := roundsSpecs[i%len(roundsSpecs)]
		if len(want) > 0 && !want[s.name] {
			continue
		}
		n++
		go func() {
			defer func() { done <- struct{}{} }()
			cmd := exec.Command("/proc/self/exe", "-arm", s.name, "-db", fmt.Sprint(i+1), "-work", *work, "-limit", limit.String(), "-rounds", fmt.Sprint(*rounds))
			cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
			if out, err := cmd.CombinedOutput(); err != nil {
				log.Printf("%s: %v %s", s.name, err, out)
			}
		}()
	}
	for range n {
		<-done
	}
	var sb strings.Builder
	sb.WriteString("| Link | rounds | news within 30 s | slowest | deletions within 90 s | slowest | within 30 s | names lost | scans | MB down |\n|" + strings.Repeat(" --- |", 10) + "\n")
	for _, s := range roundsSpecs {
		var r roundResult
		files, _ := filepath.Glob(filepath.Join(*work, "run", s.name+"-[0-9]*", "result.json"))
		for _, f := range files {
			b, err := os.ReadFile(f)
			must(err)
			var one roundResult
			must(json.Unmarshal(b, &one))
			r.News, r.Deleted, r.Lost = append(r.News, one.News...), append(r.Deleted, one.Deleted...), append(r.Lost, one.Lost...)
			r.Scans, r.KB = r.Scans+one.Scans, r.KB+one.KB
		}
		if len(files) == 0 {
			continue
		}
		in := func(v []float64, lim float64) (n int) {
			for _, x := range v {
				if x >= 0 && x <= lim {
					n++
				}
			}
			return n
		}
		slow := func(v []float64) string {
			m := 0.0
			for _, x := range v {
				if x < 0 {
					return "never"
				}
				m = max(m, x)
			}
			return fmt.Sprintf("%.1f", m)
		}
		fmt.Fprintf(&sb, "| %s | %d | %d | %s | %d | %s | %d | %d | %d | %.1f |\n", s.what, len(r.News), in(r.News, 30), slow(r.News),
			in(r.Deleted, 90), slow(r.Deleted), in(r.Deleted, 30), len(r.Lost), r.Scans, float64(r.KB)/1024)
	}
	fmt.Print(sb.String())
	must(os.WriteFile(filepath.Join(*work, "table.md"), []byte(sb.String()), 0o644))
}
