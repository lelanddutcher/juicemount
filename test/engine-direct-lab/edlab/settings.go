//go:build linux

package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

func newHash() hash.Hash        { return sha256.New() }
func hexSum(h hash.Hash) string { return hex.EncodeToString(h.Sum(nil)) }

// mountOnly are the mount's arguments that mean nothing to a helper: the
// lifetimes the kernel's FUSE client keeps names and attributes for, and the
// metrics port (the helper has none; the app asks it over the socket).
var mountOnly = map[string]bool{"--attr-cache": true, "--entry-cache": true, "--dir-entry-cache": true,
	"--negative-entry-cache": true, "--metrics": true}

// helperOnly are the arguments that make a process a helper.
var helperOnly = map[string]bool{"--jm-direct": true, "--no-agent": true, "--jm-start-fd": true, "--jm-listen-fd": true}

// parseFlags reads "--flag", "--flag value" and "--flag=value".
func parseFlags(args []string) map[string]string {
	out := map[string]string{}
	for i := 0; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "--") {
			continue
		}
		name, val, has := strings.Cut(args[i], "=")
		if !has && i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
			val = args[i+1]
			i++
		}
		if d, err := time.ParseDuration(val); err == nil && strings.HasSuffix(name, "-timeout") {
			val = d.String()
		}
		out[name] = val
	}
	return out
}

// diffFlags lists what differs, mount first. The free-space ratio follows the
// disk's free space at each start, so a hair of difference is none.
func diffFlags(mount, helper map[string]string) (diff []string) {
	names := map[string]bool{}
	for n := range mount {
		names[n] = !mountOnly[n]
	}
	for n := range helper {
		names[n] = !helperOnly[n]
	}
	for n, count := range names {
		m, inMount := mount[n]
		h, inHelper := helper[n]
		if !count || (inMount && inHelper && (m == h || (n == "--free-space-ratio" && near(m, h)))) {
			continue
		}
		show := func(v string, in bool) string {
			if !in {
				return "absent"
			}
			if v == "" {
				return "set"
			}
			return v
		}
		diff = append(diff, fmt.Sprintf("%s: mount %s, helper %s", n, show(m, inMount), show(h, inHelper)))
	}
	sort.Strings(diff)
	return diff
}

func near(a, b string) bool {
	x, err1 := strconv.ParseFloat(a, 64)
	y, err2 := strconv.ParseFloat(b, 64)
	return err1 == nil && err2 == nil && math.Abs(x-y) < 0.002
}

// caseFlags: for every link class, start the app's own FUSE mount and this
// arm's engine, and compare the arguments the two processes really got. (On the
// fuse arm the mount is compared with another start of itself: no difference.)
func caseFlags(l *lab, r *result) {
	_ = os.RemoveAll(argvDir) // the copies may be of an older build
	for _, class := range []string{"fast", "medium", "slow", "metered"} {
		mount := l.argvOf("fuse", class)
		c := class
		if l.broken && class == "fast" {
			c = "metered" // the planted fault
		}
		diff := diffFlags(mount, l.argvOf(l.arm, c))
		r.check("same arguments on a "+class+" link", len(diff) == 0, "%d differ: %s", len(diff), strings.Join(diff, "; "))
	}
}

// argvOf starts jm5 beside a juicefs that writes down its arguments and stops.
// (A running JuiceFS overwrites its own argument list, so /proc cannot tell.)
func (l *lab) argvOf(engine, class string) map[string]string {
	const dir = argvDir
	must(os.MkdirAll(dir, 0o755), "wrapper folder")
	for _, name := range []string{"jm5", "juicemount-mount-probe"} {
		if _, err := os.Stat(dir + "/" + name); err != nil {
			must(copyFile(binDir+"/"+name, dir+"/"+name), "copy "+name)
		}
	}
	script := "#!/bin/sh\ncase \"$1\" in mount|jm-engine) ;; *) exec " + binDir + "/juicefs \"$@\" ;; esac\n" +
		"printf '%s\\n' \"$@\" > " + dir + "/argv.new && mv " + dir + "/argv.new " + dir + "/argv\nexit 1\n"
	must(os.WriteFile(dir+"/juicefs", []byte(script), 0o755), "argument recorder")
	_ = os.Remove(dir + "/argv")
	l.launch(serverOpts{class: class, engine: engine, binDir: dir})
	var argv []byte
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end) && argv == nil; time.Sleep(20 * time.Millisecond) {
		argv, _ = os.ReadFile(dir + "/argv")
	}
	_ = l.server.Process.Kill()
	<-l.exited
	l.server = nil
	cleanProcesses()
	if argv == nil {
		log, _ := os.ReadFile(state + "/server.log")
		fail("jm5 started no JuiceFS at %s, class %s: %s", engine, class, lastLine(log))
	}
	_ = os.RemoveAll(state)
	args := strings.Split(strings.TrimSpace(string(argv)), "\n")
	logf("%s %s: %s", engine, class, strings.Join(args[2:], " "))
	return parseFlags(args)
}

func copyFile(from, to string) error {
	b, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	return os.WriteFile(to, b, 0o755)
}

// casePins runs the app's own library (jmapp), because cmd/jm5 has no pins.
// The cache is set to 250 MiB and 300 MiB are pinned: 20 % over. After other
// reads, and again after a restart, reading the pinned files must download
// nothing.
func casePins(l *lab, r *result) {
	const files, each, cacheMiB = 30, 10, 250
	dir := l.dir + "/pinned"
	must(os.MkdirAll(filepath.Join(mate, dir), 0o755), "pinned folder")
	parallel(8, files, func(i int) {
		must(os.WriteFile(fmt.Sprintf("%s/%s/shot-%02d.mov", mate, dir, i), content(uint64(700+i), each*mib), 0o644), "pinned file")
	})
	cfg, _ := json.Marshal(map[string]any{
		"redis_url":   "redis://" + os.Getenv("ED_PRINCIPAL") + ":" + secret("mac.pass") + "@" + proxyAddr(),
		"fuse_path":   state + "/fuse",
		"mount_point": appVolume, "volume_name": "lab", "listen_addr": fmt.Sprintf("127.0.0.1:%d", nfsPort),
		"db_path": state + "/metadata.db", "cache_size": strconv.Itoa(cacheMiB), "metrics_addr": httpAddr,
		"spool_enable": true, "spool_dir": state + "/spool", "engine_level": l.arm,
	})
	launch := func() {
		must(os.MkdirAll(state, 0o700), "state folder")
		must(os.WriteFile(state+"/app.json", cfg, 0o600), "app configuration")
		l.run(binDir+"/jmapp", nil, []string{"JM_LAB_APP_CONFIG=" + state + "/app.json", "JM_NET_FORCE_CLASS=" + l.class(), "JM_NFS_AUTOREMOUNT=0"})
		l.mount()
		// The app lists what it pins through its own mount path.
		must(os.MkdirAll(appVolume, 0o755), "mount folder")
		must(unix.Mount(vol, appVolume, "", unix.MS_BIND, ""), "second mount path")
	}
	launch()
	l.visible(fmt.Sprintf("%s/shot-%02d.mov", dir, files-1), each*mib)
	pinned := dir
	if l.broken {
		pinned = dir + "/shot-00.mov" // the planted fault: one file of 30
	}
	must(post("http://"+httpAddr+"/pin?path="+url.QueryEscape(appVolume+"/"+pinned)), "pin")
	want := files
	if l.broken {
		want = 1
	}
	l.pinsReady(want)
	lost := func(when string, fresh bool) {
		for n := 0; n < 400; n++ { // other work: more than the cache holds
			buf := make([]byte, mib)
			_ = l.rec.do("read the clip", func() error { return readAt(vol+"/fixture/clip.bin", buf, int64(n)*mib) })
		}
		time.Sleep(2 * time.Second)
		before := l.objectBytes(fresh)
		for i := 0; i < files; i++ {
			var got []byte
			err := l.rec.do("read a pinned file", func() (err error) {
				got, err = readUncached(fmt.Sprintf("%s/%s/shot-%02d.mov", vol, dir, i))
				return
			})
			if err == nil && sum(got) != sum(content(uint64(700+i), each*mib)) {
				r.check("pinned files read right "+when, false, "shot-%02d.mov", i)
			}
		}
		down := (l.objectBytes(fresh) - before) / mib
		r.set("downloaded_mib_"+strings.ReplaceAll(when, " ", "_"), round(down))
		r.check("the pinned set stayed cached "+when, down < 1, "%.0f of %d MiB downloaded again", down, files*each)
	}
	lost("in one session", false)
	unmountVol()
	clean := l.stop() // not a crash: the app can clear a lost FUSE mount only on macOS
	r.check("the app stopped by itself", clean, "within 60 s: %v", clean)
	cleanProcesses()
	launch()
	lost("after a restart", true)
	l.rec.noErrors(r)
	l.rec.report(r)
}

func readAt(path string, buf []byte, off int64) error {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.ReadAt(buf, off)
	return err
}

func post(u string) error {
	req, err := http.NewRequest(http.MethodPost, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-JM-Control", "1")
	c := controlport.Client(30 * time.Second)
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK || strings.Contains(string(body), "error") {
		return fmt.Errorf("%s: %s", res.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

// pinsReady waits for the downloads. The app grows its cache for a pinned set
// that does not fit on a pass that runs once a minute, so this takes a while.
func (l *lab) pinsReady(n int) {
	const limit = 110 * time.Second
	begin := time.Now()
	for time.Since(begin) < limit {
		b, err := httpGet("http://" + httpAddr + "/cache-status")
		var s struct {
			Aggregate struct {
				Ready int `json:"ready_files"`
			} `json:"aggregate"`
		}
		if err == nil && json.Unmarshal(b, &s) == nil && s.Aggregate.Ready >= n {
			logf("%d pins ready after %.0f s", s.Aggregate.Ready, time.Since(begin).Seconds())
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	fail("the pins were not ready after %.0f s: %s", limit.Seconds(), pinReasons())
}

// pinReasons is what the app says about its unfinished pins.
func pinReasons() string {
	db, err := sql.Open("sqlite", "file:"+state+"/pin.db?mode=ro")
	if err != nil {
		return err.Error()
	}
	defer db.Close()
	rows, err := db.Query(`SELECT count(*), coalesce(last_error,'') FROM pinned_files GROUP BY 2 ORDER BY 1 DESC LIMIT 3`)
	if err != nil {
		return err.Error()
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n int
		var why string
		if rows.Scan(&n, &why) == nil {
			out = append(out, fmt.Sprintf("%d files: %s", n, why))
		}
	}
	return strings.Join(out, "; ")
}
