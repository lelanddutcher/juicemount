//go:build linux

package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// pinChanges are what the teammate does while the folder is being pinned. Each
// one is in or on the pinned folder, beside the 20 files that nobody changes.
var pinChanges = []string{"none", "fresh", "replace", "add", "rename", "delete", "storm", "folder"}

const (
	pinFiles    = 20
	pinWait     = 100 * time.Second // as in the run on a Mac that found the fault
	pinReadySQL = 3                 // pin.StatusReady
)

// On abroad one stream carries about 5 Mbit/s and a new file takes a second:
// smaller files, so that the pins end in time, and a storm by many writers that
// lasts for the whole pin.
var (
	pinEach    = 8 * mib
	pinStorm   = 10 * time.Second
	pinWriters = 1
	stormFiles atomic.Int64
)

type pinRound struct {
	l      *lab
	dir    string
	seed   uint64
	beside string // what the changed file is called at the end ("" = gone)
	bytes  uint64 // the seed of its bytes at the end
}

func (p *pinRound) file(i int) string { return fmt.Sprintf("shot-%02d.mov", i) }

// casePinChange pins folders of 20 files and one more. Once some files are
// ready, the teammate changes the one more. The 20 must become ready as if
// nothing had happened, and every read must give the right bytes.
func casePinChange(l *lab, r *result) {
	change, rounds := l.change, l.rounds
	if !slices.Contains(pinChanges, change) {
		fail("-change is one of %s", strings.Join(pinChanges, ", "))
	}
	if l.profile != "lan" {
		pinEach, pinStorm, pinWriters = mib, time.Minute, 16
	}
	// On a Mac juicefs mounts with novncache: the kernel keeps no file names.
	// Linux would keep the old file under a replaced name for a minute.
	l.env = append(l.env, "JM_META_ENTRY_CACHE=0s", "JM_META_DIR_ENTRY_CACHE=0s")
	l.startApp(20000)
	var took, besideTook []float64
	allReady, wrong, wrongAfter, besideWrong, besideUnready, stillListed := 0, 0, 0, 0, 0, 0
	var reasons []string
	var localMiB, readMiB, midLocal, midRead float64
	for n := 0; n < rounds; n++ {
		p := &pinRound{l: l, dir: fmt.Sprintf("%s/%s-%02d", l.dir, change, n), seed: uint64(9000 + 100*n), beside: "beside.mov"}
		p.bytes = p.seed + 50
		must(os.MkdirAll(filepath.Join(mate, p.dir), 0o755), "folder to pin")
		parallel(4, pinFiles+1, func(i int) {
			name, seed := p.file(i), p.seed+uint64(i)
			if i == pinFiles {
				name, seed = p.beside, p.bytes
			}
			must(os.WriteFile(filepath.Join(mate, p.dir, name), content(seed, pinEach), 0o644), "file to pin")
		})
		l.visible(p.dir+"/"+p.beside, int64(pinEach))
		l.visible(p.dir+"/"+p.file(pinFiles-1), int64(pinEach))
		time.Sleep(2 * time.Second)
		if change != "fresh" {
			// The app reads a folder's own date again only when something changes
			// beside that folder. So make a change beside each folder of the path,
			// from the bottom up: the pin then starts with every date right.
			// "fresh" is a folder filled a moment ago; it gets no such help.
			for i, next := range []string{p.dir, l.dir, "runs"} {
				must(os.MkdirAll(fmt.Sprintf("%s/%s-next-%d-%d", mate, next, i, time.Now().UnixNano()), 0o755), "folder beside")
				time.Sleep(time.Second)
			}
		}

		root := appVolume + "/" + p.dir
		begin := time.Now()
		must(post("http://"+httpAddr+"/pin?path="+url.QueryEscape(root)), "pin")
		// The change comes when 1, 5, 9, 13 or 17 of the 21 files are ready.
		at := []int{1, 5, 9, 13, 17}[n%5]
		for p.ready() < at && time.Since(begin) < pinWait {
			time.Sleep(5 * time.Millisecond)
		}
		changedAt := time.Since(begin)
		localBefore, _ := l.localBytes()
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var midBytes int64
		if change != "folder" {
			wg.Add(1)
			go func() { defer wg.Done(); midBytes, wrong = p.readReady(stop, wrong) }()
		}
		p.change(change)
		ready, need := 0, pinFiles
		var done time.Duration
		for time.Since(begin) < pinWait {
			if ready = p.unchangedReady(); ready >= need {
				done = time.Since(begin)
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if change == "folder" {
			done = 0
		}
		time.Sleep(time.Second)
		close(stop)
		wg.Wait()
		localAfter, _ := l.localBytes()
		midLocal += (localAfter - localBefore) / mib
		midRead += float64(midBytes) / mib
		if done > 0 {
			allReady++
			took = append(took, done.Seconds())
		}
		why := p.why()
		logf("%s round %d: changed at %.1f s (%d ready), %d of %d ready after %.1f s, app says %d ready: %s",
			change, n, changedAt.Seconds(), at, ready, need, time.Since(begin).Seconds(), l.readyFiles(), why)
		if why != "" && len(reasons) < 5 {
			reasons = append(reasons, why)
		}

		// Read every file as an application does, and compare all its bytes.
		dir := p.dir
		if change == "folder" {
			dir += "-moved"
			l.visible(dir+"/"+p.file(0), int64(pinEach))
		}
		before, _ := l.localBytes()
		for i := 0; i < pinFiles; i++ {
			got, err := readUncached(filepath.Join(vol, dir, p.file(i)))
			if err != nil || sum(got) != sum(content(p.seed+uint64(i), pinEach)) {
				wrongAfter++
				logf("%s holds other bytes, or: %v", p.file(i), err)
			}
		}
		after, _ := l.localBytes()
		localMiB += (after - before) / mib
		readMiB += float64(pinFiles * pinEach / mib)
		if change != "folder" {
			if p.beside != "" {
				got, err := readUncached(filepath.Join(vol, dir, p.beside))
				if err != nil || sum(got) != sum(content(p.bytes, pinEach)) {
					besideWrong++
				}
			} else if _, err := os.Stat(filepath.Join(vol, dir, "beside.mov")); !errors.Is(err, fs.ErrNotExist) {
				stillListed++ // the app never drops the name of a pinned file by itself
			}
			if change == "replace" && done > 0 {
				if p.waitReady("beside.mov", begin.Add(2*pinWait)) {
					besideTook = append(besideTook, time.Since(begin).Seconds())
				} else {
					besideUnready++
				}
			}
		}
		if n == rounds-1 && allReady == rounds {
			p.offline(r, dir)
		}
		must(post("http://"+httpAddr+"/unpin?path="+url.QueryEscape(root)), "unpin")
	}
	slices.Sort(took)
	r.set("change", change)
	r.set("rounds", rounds)
	r.set("rounds_all_ready", allReady)
	if change == "storm" {
		r.set("storm_files_per_round", stormFiles.Load()/int64(rounds))
	}
	if len(took) > 0 {
		r.set("ready_median_s", round(took[len(took)/2]))
		r.set("ready_max_s", round(took[len(took)-1]))
	}
	r.set("local_mib_of_read_mib_after", []float64{round(localMiB), round(readMiB)})
	r.set("local_mib_of_read_mib_during", []float64{round(midLocal), round(midRead)})
	r.set("reasons", reasons)
	if change == "folder" {
		r.check("no file is ready under a name that is gone", allReady == 0, "%d rounds", allReady)
	} else {
		r.check("20 of 20 ready in every round", allReady == rounds, "%d of %d rounds", allReady, rounds)
		r.check("reads during the change gave the right bytes", wrong == 0, "%d wrong", wrong)
		r.check("the changed file reads as the teammate left it", besideWrong == 0, "%d of %d rounds wrong", besideWrong, rounds)
	}
	if change == "delete" {
		r.set("rounds_deleted_file_still_listed", stillListed)
	}
	if change == "replace" {
		slices.Sort(besideTook)
		if len(besideTook) > 0 {
			r.set("replaced_file_ready_median_s", round(besideTook[len(besideTook)/2]))
			r.set("replaced_file_ready_max_s", round(besideTook[len(besideTook)-1]))
		}
		r.check("the replaced file got ready too", besideUnready == 0, "%d of %d rounds not", besideUnready, rounds)
	}
	r.check("the 20 files read right", wrongAfter == 0, "%d of %d wrong", wrongAfter, rounds*pinFiles)
	l.rec.report(r)
}

// startApp runs the app's own library (jmapp), because cmd/jm5 has no pins.
func (l *lab) startApp(cacheMiB int) {
	cfg, _ := json.Marshal(map[string]any{
		"redis_url":   "redis://" + os.Getenv("ED_PRINCIPAL") + ":" + secret("mac.pass") + "@" + proxyAddr(),
		"fuse_path":   state + "/fuse",
		"mount_point": appVolume, "volume_name": "lab", "listen_addr": fmt.Sprintf("127.0.0.1:%d", nfsPort),
		"db_path": state + "/metadata.db", "cache_size": fmt.Sprint(cacheMiB), "metrics_addr": httpAddr,
		"spool_enable": true, "spool_dir": state + "/spool", "engine_level": l.arm,
	})
	must(os.MkdirAll(state, 0o700), "state folder")
	must(os.WriteFile(state+"/app.json", cfg, 0o600), "app configuration")
	class := []string{"JM_NET_FORCE_CLASS=" + l.class()}
	if l.moved {
		class = nil // the app finds out by itself, as on a Mac
	}
	bin := binDir
	if l.bin != "" {
		bin += "/" + l.bin
	}
	l.run(bin+"/jmapp", nil, append([]string{"JM_LAB_APP_CONFIG=" + state + "/app.json", "JM_NFS_AUTOREMOUNT=0"}, class...))
	l.mount()
	// The app lists what it pins through its own mount path.
	must(os.MkdirAll(appVolume, 0o755), "mount folder")
	must(unix.Mount(vol, appVolume, "", unix.MS_BIND, ""), "second mount path")
}

// change does what the teammate does.
func (p *pinRound) change(kind string) {
	dir := filepath.Join(mate, p.dir)
	switch kind {
	case "none", "fresh":
	case "replace": // as an application saves: a new file beside it, then a rename
		p.bytes = p.seed + 60
		must(writeSynced(dir+"/.beside.tmp", content(p.bytes, pinEach)), "teammate's save")
		must(os.Rename(dir+"/.beside.tmp", dir+"/beside.mov"), "teammate's save")
	case "add":
		must(writeSynced(dir+"/new.mov", content(p.seed+70, pinEach)), "teammate's new file")
	case "rename":
		must(os.Rename(dir+"/beside.mov", dir+"/renamed.mov"), "teammate's rename")
		p.beside = "renamed.mov"
	case "delete":
		must(os.Remove(dir+"/beside.mov"), "teammate's delete")
		p.beside = ""
	case "storm": // small new files all the time, as a render writes them
		for w := range pinWriters {
			go func() {
				for n, end := 0, time.Now().Add(pinStorm); time.Now().Before(end); n++ {
					if os.WriteFile(fmt.Sprintf("%s/frame-%02d-%04d.exr", dir, w, n), []byte("frame"), 0o644) == nil {
						stormFiles.Add(1)
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()
		}
	case "folder":
		must(os.Rename(dir, dir+"-moved"), "teammate's rename of the folder")
	}
}

// rows reads the app's own list of this round's pins: name to status and reason.
func (p *pinRound) rows() map[string]pinRow {
	db, err := sql.Open("sqlite", "file:"+state+"/pin.db?mode=ro&_pragma=busy_timeout(2000)")
	if err != nil {
		return nil
	}
	defer db.Close()
	rows, err := db.Query(`SELECT path,status,coalesce(last_error,'') FROM pinned_files WHERE pin_root=?`, appVolume+"/"+p.dir)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := map[string]pinRow{}
	for rows.Next() {
		var name string
		var row pinRow
		if rows.Scan(&name, &row.status, &row.why) == nil {
			out[filepath.Base(name)] = row
		}
	}
	return out
}

type pinRow struct {
	status int
	why    string
}

func (p *pinRound) ready() (n int) {
	for _, row := range p.rows() {
		if row.status == pinReadySQL {
			n++
		}
	}
	return n
}

// unchangedReady counts the 20 files that are ready. The app must agree: its
// status report counts only the pins whose promise still holds.
func (p *pinRound) unchangedReady() (n int) {
	for name, row := range p.rows() {
		if strings.HasPrefix(name, "shot-") && row.status == pinReadySQL {
			n++
		}
	}
	return min(n, p.l.readyFiles())
}

func (p *pinRound) waitReady(name string, end time.Time) bool {
	for {
		if p.rows()[name].status == pinReadySQL && p.l.readyFiles() > pinFiles {
			return true
		}
		if time.Now().After(end) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (p *pinRound) why() string {
	count := map[string]int{}
	for _, row := range p.rows() {
		if row.status != pinReadySQL {
			count[fmt.Sprintf("status %d %s", row.status, row.why)]++
		}
	}
	var out []string
	for why, n := range count {
		out = append(out, fmt.Sprintf("%d files: %s", n, why))
	}
	slices.Sort(out)
	return strings.Join(out, "; ")
}

func (l *lab) readyFiles() int {
	var s struct {
		Aggregate struct {
			Ready int `json:"ready_files"`
		} `json:"aggregate"`
	}
	b, err := httpGet("http://" + httpAddr + "/cache-status")
	if err != nil || json.Unmarshal(b, &s) != nil {
		return 0
	}
	return s.Aggregate.Ready
}

// localBytes is how much the server has read straight from this machine's disk.
func (l *lab) localBytes() (float64, error) {
	b, err := httpGet("http://" + httpAddr + "/metrics")
	if err != nil {
		return 0, err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return 0, err
	}
	v, ok := findNumber(m, "direct_ssd_cache_hit_bytes")
	if !ok {
		return 0, errNoMetric
	}
	return v, nil
}

func findNumber(m map[string]any, key string) (float64, bool) {
	if v, ok := m[key].(float64); ok {
		return v, true
	}
	for _, v := range m {
		if sub, ok := v.(map[string]any); ok {
			if n, ok := findNumber(sub, key); ok {
				return n, true
			}
		}
	}
	return 0, false
}

// readReady reads the ready files that nobody changes, again and again.
func (p *pinRound) readReady(stop <-chan struct{}, wrong int) (int64, int) {
	var read int64
	for {
		for i := 0; i < pinFiles; i++ {
			select {
			case <-stop:
				return read, wrong
			default:
			}
			if p.rows()[p.file(i)].status != pinReadySQL {
				continue
			}
			var got []byte
			if p.l.rec.do("read a ready file", func() (err error) {
				got, err = readUncached(filepath.Join(vol, p.dir, p.file(i)))
				return
			}) != nil {
				continue
			}
			read += int64(len(got))
			if sum(got) != sum(content(p.seed+uint64(i), pinEach)) {
				wrong++
			}
		}
	}
}

// offline cuts the link and reads the pinned files: this is what "ready"
// promises.
func (p *pinRound) offline(r *result, dir string) {
	p.l.link(false)
	bad := 0
	for i := 0; i < pinFiles; i++ {
		got, err := readUncached(filepath.Join(vol, dir, p.file(i)))
		if err != nil || sum(got) != sum(content(p.seed+uint64(i), pinEach)) {
			bad++
		}
	}
	p.l.link(true)
	r.check("the 20 files read right with the link cut", bad == 0, "%d of %d wrong", bad, pinFiles)
}
