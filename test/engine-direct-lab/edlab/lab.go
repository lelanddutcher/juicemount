//go:build linux

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	binDir    = "/lab/bin"
	secrets   = "/var/ed-secrets" // mac.pass, admin.pass (run.sh)
	state     = "/var/ed"         // the server's state, wiped for every case
	argvDir   = "/var/ed-argv"    // case flags
	vol       = "/vol"            // the kernel NFS mount: what applications use
	appVolume = "/Volumes/lab"    // where the app expects its mount (case pins)
	mate      = "/mate"           // the teammate: a second JuiceFS client
	nfsPort   = 21049
	httpAddr  = "127.0.0.1:21050"
	mib       = 1 << 20

	clipMiB   = 512
	bigFolder = 5000
)

// labFailure ends a case that could not be carried out.
type labFailure string

func fail(format string, args ...any) { panic(labFailure(fmt.Sprintf(format, args...))) }

func must(err error, what string) {
	if err != nil {
		fail("%s: %v", what, err)
	}
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05.0 ")+format+"\n", args...)
}

type lab struct {
	options
	rec       *recorder
	dir       string // this run's folder, relative to the volume root
	server    *exec.Cmd
	exited    chan struct{}
	cut       bool          // the link is cut
	away      bool          // the server starts without a link: no file has to read
	early     int           // reads that failed at the last start before one was good
	uploads   time.Duration // how long uploads may take after the case (0 = drainLimit decides)
	starter   *starter      // starts the server for the cases that kill it (cases_crash.go)
	pid       int           // the server that the starter started
	worstExit time.Duration // the longest that a killed server took to end
	export    string        // the name of the server's NFS export
	planted   string        // the file a planted fault changed or removed on the server
	outside   *outside      // cuts the link, when set (cutduringsave.go)
}

func newLab(o options, name string) *lab {
	return &lab{options: o, rec: &recorder{limit: o.hangLimit}, dir: fmt.Sprintf("runs/%s-%s-%s-%d", name, o.arm, o.profile, time.Now().UnixNano())}
}

func (l *lab) class() string {
	if l.profile == "lan" {
		return "fast"
	}
	return "slow"
}

func proxyAddr() string { return os.Getenv("ED_PROXY") + ":6379/1" }

func secret(name string) string {
	b, err := os.ReadFile(filepath.Join(secrets, name))
	must(err, "read the lab credential "+name)
	return strings.TrimSpace(string(b))
}

// serverOpts is what a case changes about the server.
type serverOpts struct {
	class   string
	engine  string
	spoolGB int
	binDir  string // where jm5 and its juicefs are ("" = the lab's)
}

// start starts jm5 and mounts it. It returns once a file reads through the
// mount, and notes how long that took and how many reads failed before it.
func (l *lab) start(o serverOpts) {
	l.launch(o)
	l.mount()
}

func (l *lab) launch(o serverOpts) {
	if o.class == "" {
		o.class = l.class()
	}
	if o.engine == "" {
		o.engine = l.arm
	}
	bin := binDir
	if o.binDir != "" {
		bin = o.binDir
	} else if l.bin != "" {
		bin = binDir + "/" + l.bin
	}
	login := os.Getenv("ED_PRINCIPAL")
	if !takesPasswordFromEnv(bin + "/jm5") {
		login += ":" + secret("mac.pass")
	}
	args := []string{"--redis", "redis://" + login + "@" + proxyAddr(),
		"--no-mount", "--listen", fmt.Sprintf("127.0.0.1:%d", nfsPort), "--metrics-addr", httpAddr,
		"--db", state + "/metadata.db", "--fuse-path", state + "/fuse", "--manager-minio-url", "http://" + os.Getenv("ED_SILO") + ":9000"}
	if contains(l.env, "ED_LOG=debug") { // -env ED_LOG=debug: the server's log with its debug lines
		args = append(args, "--log-level", "debug")
	}
	env := []string{"META_PASSWORD=" + secret("mac.pass"), "JM_ENGINE=" + o.engine, "JM_NET_FORCE_CLASS=" + o.class,
		"JM_SPOOL_ENABLE=1", "JM_SPOOL_DIR=" + state + "/spool"}
	if o.spoolGB > 0 {
		env = append(env, "JM_SPOOL_SIZE_GB="+strconv.Itoa(o.spoolGB))
	}
	l.run(bin+"/jm5", args, env)
}

// takesPasswordFromEnv: a build from before 2026-12-24 needs the password in its URL,
// where everybody on the machine can read it. Such builds are used to compare.
//
// It asks a program once, before its first start. At a start after a kill this program has
// files of the volume open, and a new process then waits for ever (starter): that hung
// every ps on the machine.
func takesPasswordFromEnv(jm5 string) bool {
	if known, ok := passwordFromEnv[jm5]; ok {
		return known
	}
	help, _ := exec.Command(jm5, "-h").CombinedOutput()
	passwordFromEnv[jm5] = bytes.Contains(help, []byte("META_PASSWORD"))
	return passwordFromEnv[jm5]
}

var passwordFromEnv = map[string]bool{}

func (l *lab) run(bin string, args, env []string) {
	// JuiceFS keeps its cache in /var/jfsCache for root on Linux, and in
	// ~/.juicefs/cache on a Mac. The app reads it there.
	must(os.MkdirAll(state+"/.juicefs/cache", 0o700), "state folder")
	if err := os.Symlink(state+"/.juicefs/cache", "/var/jfsCache"); err != nil && !errors.Is(err, os.ErrExist) {
		must(err, "cache folder")
	}
	_ = os.Rename(state+"/server-1.log", fmt.Sprintf("%s/server-old-%d.log", state, time.Now().UnixMilli()))
	_ = os.Rename(state+"/server.log", state+"/server-1.log") // an earlier start
	log, err := os.OpenFile(state+"/server.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	must(err, "server log")
	defer log.Close()
	self, err := os.Executable()
	must(err, "the lab's own program")
	cmd := exec.Command(self, append([]string{"noio", bin}, args...)...)
	cmd.Env = append(append([]string{"HOME=" + state, "PATH=/usr/sbin:/usr/bin:/sbin:/bin"}, env...), l.env...)
	cmd.Stdout, cmd.Stderr, cmd.Dir = log, log, state
	if l.starter != nil {
		l.pid = l.starter.start(cmd, state+"/server.log")
		done := make(chan struct{})
		l.server, l.exited = nil, done
		go func(pid int) {
			for alive(pid) {
				time.Sleep(20 * time.Millisecond)
			}
			close(done)
		}(l.pid)
		return
	}
	must(cmd.Start(), "start "+filepath.Base(bin))
	done := make(chan struct{})
	l.server, l.exited = cmd, done
	go func() { _ = cmd.Wait(); close(done) }()
}

var exportLine = regexp.MustCompile(`(?:"export":"|export[ =:]+)(/jm-[0-9a-f]+(?:/[^"\s]+)?)`)

// mount waits for the export and mounts it with the app's own mount options,
// as far as Linux has them (internal/serve/mount_opts.go).
func (l *lab) mount(extra ...string) {
	begin := time.Now()
	var export string
	for export == "" {
		log, _ := os.ReadFile(state + "/server.log")
		if m := exportLine.FindAllSubmatch(log, -1); m != nil {
			export = string(m[len(m)-1][1])
			break
		}
		select {
		case <-l.exited:
			log, _ = os.ReadFile(state + "/server.log") // with its last words
			fail("the server stopped at start: %s", lastLine(log))
		case <-time.After(50 * time.Millisecond):
		}
		if time.Since(begin) > 120*time.Second {
			fail("the server was not up after 120 s: %s", lastLine(log))
		}
	}
	l.export = export
	must(os.MkdirAll(vol, 0o755), "mount folder")
	opts := fmt.Sprintf("vers=3,addr=127.0.0.1,proto=tcp,port=%d,mountport=%d,mountproto=tcp,nolock,hard,timeo=400,retrans=2,"+
		"rsize=%d,wsize=%d,acregmin=1,acregmax=3,acdirmin=1,acdirmax=2", nfsPort, nfsPort, mib, mib)
	if len(extra) > 0 {
		opts += "," + strings.Join(extra, ",")
	}
	var err error
	for i := 0; i < 100; i++ {
		if err = unix.Mount("127.0.0.1:"+export, vol, "nfs", 0, opts); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	must(err, "NFS mount")
	// A direct helper may still be starting. Reads fail until it is ready.
	l.early = 0
	for {
		_, err := os.ReadFile(vol + "/fixture/ready.txt")
		if l.away {
			_, err = os.ReadDir(filepath.Join(vol, l.dir))
		}
		if err == nil {
			break
		}
		l.early++
		if time.Since(begin) > 120*time.Second {
			fail("no file reads through the mount after 120 s: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	logf("%s: serving after %.1f s (%d reads failed before the first good one)", l.arm, time.Since(begin).Seconds(), l.early)
}

func lastLine(log []byte) string {
	lines := strings.Split(strings.TrimSpace(string(log)), "\n")
	s := lines[len(lines)-1]
	return s[:min(len(s), 300)]
}

// stop ends the server as a quit does. It reports whether it stopped by itself.
func (l *lab) stop() bool {
	pid := l.serverPid()
	if pid == 0 {
		return true
	}
	_ = syscall.Kill(pid, syscall.SIGTERM)
	select {
	case <-l.exited:
		l.server, l.pid = nil, 0
		return true
	case <-time.After(60 * time.Second):
		_ = syscall.Kill(pid, syscall.SIGKILL)
		<-l.exited
		l.server, l.pid = nil, 0
		return false
	}
}

// serverPid is the process of the server, or 0.
func (l *lab) serverPid() int {
	if l.server != nil && l.server.Process != nil {
		return l.server.Process.Pid
	}
	return l.pid
}

func unmountVol() {
	for unix.Unmount(appVolume, unix.MNT_DETACH) == nil {
	}
	for i := 0; i < 5; i++ {
		if unix.Unmount(vol, 0) != nil {
			break
		}
	}
	for unix.Unmount(vol, unix.MNT_FORCE|unix.MNT_DETACH) == nil {
	}
}

func (l *lab) teardown() {
	l.link(true)
	if pid := l.engine(); pid != 0 {
		_ = syscall.Kill(pid, syscall.SIGCONT)
	}
	unmountVol()
	l.saveLogs()
	if pid := l.serverPid(); pid != 0 {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		<-l.exited
	}
	l.starter.close()
	cleanProcesses()
}

// saveLogs keeps the server's and the engine's logs of the last run where
// run.sh collects them.
func (l *lab) saveLogs() {
	_ = os.RemoveAll("/var/ed-logs")
	_ = os.MkdirAll("/var/ed-logs", 0o755)
	names := map[string]string{"server-1.log": "server-1.log", "server.log": "server.log", "juicefs-engine.log": "engine.log", ".juicefs/juicefs-engine.log": "engine.log", ".juicefs/juicefs.log": "mount.log"}
	if old, _ := filepath.Glob(state + "/server-old-*.log"); len(old) > 0 {
		for _, f := range old {
			names[filepath.Base(f)] = filepath.Base(f)
		}
	}
	for src, dst := range names {
		if b, err := os.ReadFile(filepath.Join(state, src)); err == nil {
			_ = os.WriteFile(filepath.Join("/var/ed-logs", dst), b, 0o644)
		}
	}
}

// cleanProcesses ends what an earlier server left: every process that runs one
// of the lab's binaries, except this one, and their mounts. The teammate runs the
// image's own juicefs, so it stays.
func cleanProcesses() {
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		left := 0
		eachProcess(func(pid, _ int, _, exe string) {
			if pid == os.Getpid() || !strings.HasPrefix(exe, binDir+"/") && !strings.HasPrefix(exe, argvDir+"/") {
				return
			}
			left++
			_ = syscall.Kill(pid, syscall.SIGKILL)
		})
		for _, m := range fuseMounts() {
			_ = unix.Unmount(m, unix.MNT_DETACH)
		}
		if left == 0 {
			return
		}
	}
	fail("processes of an earlier run would not end")
}

// fuseMounts are the mounts the server made.
func fuseMounts() (paths []string) {
	mounts, _ := os.ReadFile("/proc/mounts")
	for _, line := range strings.Split(string(mounts), "\n") {
		if f := strings.Fields(line); len(f) > 1 && strings.HasPrefix(f[1], state+"/") {
			paths = append(paths, f[1])
		}
	}
	return paths
}

func (l *lab) cleanSlate() {
	l.link(true)
	unmountVol()
	cleanProcesses()
	_ = os.RemoveAll(state)
	_ = os.RemoveAll("/var/jfsCache")
	mountMate()
	must(os.MkdirAll(filepath.Join(mate, l.dir), 0o755), "run folder")
}

// keptSlate is cleanSlate without the wipe: the server's state stays.
func (l *lab) keptSlate() {
	l.link(true)
	unmountVol()
	cleanProcesses()
	_ = os.RemoveAll("/var/jfsCache")
	mountMate()
}

func mountMate() {
	if _, err := os.Stat(mate + "/.config"); err == nil {
		return
	}
	_ = unix.Unmount(mate, unix.MNT_DETACH)
	must(os.MkdirAll(mate, 0o755), "teammate folder")
	cmd := exec.Command("juicefs", "mount", "-d", "redis://admin@"+proxyAddr(), mate, "--cache-dir", "/var/mate-cache",
		"--cache-size", "4096", "--free-space-ratio", "0.01", "--no-usage-report", "--no-bgjob", "--log", "/var/mate.log")
	cmd.Env = append(os.Environ(), "META_PASSWORD="+secret("admin.pass"))
	if out, err := cmd.CombinedOutput(); err != nil {
		fail("teammate mount: %v: %s", err, lastLine(out))
	}
}

// link cuts (false) or restores (true) this client's way to the NAS. Packets
// vanish, as on a dead Wi-Fi: no reset, no unreachable.
func (l *lab) link(up bool) {
	if up == !l.cut && l.serverPid() != 0 {
		return
	}
	op := "-I"
	if up {
		op = "-D"
	}
	if l.outside != nil {
		n := os.Getenv("ED_NAS_SUBNET")
		// Both directions in one step: on a busy computer a step can take seconds.
		if err := l.outside.run(fmt.Sprintf(`printf '*filter\n%s INPUT -s %s -j DROP\n%s OUTPUT -d %s -j DROP\nCOMMIT\n' | iptables-restore -n`, op, n, op, n)); err != nil && !up {
			fail("cut the link: %v", err)
		}
		l.cut = !up
		return
	}
	for _, rule := range [][]string{{"INPUT", "-s"}, {"OUTPUT", "-d"}} {
		cmd := exec.Command("iptables", op, rule[0], rule[1], os.Getenv("ED_NAS_SUBNET"), "-j", "DROP")
		if out, err := cmd.CombinedOutput(); err != nil && !up {
			fail("cut the link: %v: %s", err, out)
		}
	}
	l.cut = !up
}

// eachProcess must not run while the FUSE mount is frozen: see caseFreeze.
func eachProcess(f func(pid, ppid int, name, exe string)) {
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		stat, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		open, end := bytes.IndexByte(stat, '('), bytes.LastIndexByte(stat, ')')
		if err != nil || open < 0 || end < open {
			continue
		}
		after := strings.Fields(string(stat[end+1:]))
		if len(after) < 2 || after[0] == "Z" {
			continue
		}
		ppid, _ := strconv.Atoi(after[1])
		exe, _ := os.Readlink("/proc/" + e.Name() + "/exe")
		f(pid, ppid, string(stat[open+1:end]), exe)
	}
}

// engine is the process that does the JuiceFS work of this arm: the helper
// (direct) or the FUSE mount (fuse). 0: there is none now.
func (l *lab) engine() (found int) {
	server := l.serverPid()
	if server == 0 {
		return 0
	}
	eachProcess(func(pid, ppid int, name, _ string) {
		if ppid == server && name == "juicefs" {
			found = pid
		}
	})
	return found
}

// ---- applications ----------------------------------------------------------

// recorder times every call an application makes and keeps its errors.
type recorder struct {
	mu       sync.Mutex
	limit    time.Duration
	ops      int
	errs     int
	max      time.Duration
	maxWhat  string
	first    []string
	inFlight map[int]flying
	next     int
}

type flying struct {
	what  string
	since time.Time
}

func (r *recorder) do(what string, f func() error) error {
	r.mu.Lock()
	if r.inFlight == nil {
		r.inFlight = map[int]flying{}
	}
	id := r.next
	r.next++
	begin := time.Now()
	r.inFlight[id] = flying{what, begin}
	r.mu.Unlock()
	err := f()
	r.mu.Lock()
	defer r.mu.Unlock()
	took := time.Since(r.inFlight[id].since)
	delete(r.inFlight, id)
	r.ops++
	if took > r.max {
		r.max, r.maxWhat = took, what
	}
	if err != nil {
		r.errs++
		if len(r.first) < 8 {
			r.first = append(r.first, fmt.Sprintf("%s %s: %v", begin.Format("15:04:05"), what, err))
		}
	}
	return err
}

// longest is the longest call, also one that has not returned yet.
func (r *recorder) longest() (time.Duration, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, what := r.max, r.maxWhat
	for _, f := range r.inFlight {
		if s := time.Since(f.since); s > d {
			d, what = s, f.what+" (never returned)"
		}
	}
	return d, what
}

func (r *recorder) flying() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.inFlight)
}

func (r *recorder) report(res *result) {
	d, what := r.longest()
	r.mu.Lock()
	ops, errs := r.ops, r.errs
	r.mu.Unlock()
	res.set("ops", ops)
	res.set("errors", errs)
	res.set("longest_call_s", round(d.Seconds()))
	res.set("longest_call", what)
}

func (r *recorder) noErrors(res *result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res.check("no application errors", r.errs == 0, "%d of %d calls failed", r.errs, r.ops)
}

// noHang waits for a call that is still running, until it passes the limit.
func (r *recorder) noHang(res *result) {
	d, what := r.longest()
	for ; d <= r.limit && r.flying() > 0; d, what = r.longest() {
		time.Sleep(200 * time.Millisecond)
	}
	res.check("no hang", d <= r.limit, "longest call %.1f s (%s), limit %.0f s", d.Seconds(), what, r.limit.Seconds())
}

// waitFor waits for the applications, at most the hang limit past their end.
// A call still running then stays in the recorder as a hang.
func (l *lab) waitFor(wg *sync.WaitGroup, end time.Time) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(time.Until(end) + l.hangLimit + 2*time.Second):
		return false
	}
}

// fill writes the bytes of block n of file seed: the same for every process.
func fill(buf []byte, seed, n uint64) {
	var key [32]byte
	for i := 0; i < 8; i++ {
		key[i], key[8+i] = byte(seed>>(8*i)), byte(n>>(8*i))
	}
	_, _ = rand.NewChaCha8(key).Read(buf)
}

func content(seed uint64, size int) []byte {
	b := make([]byte, size)
	for off := 0; off < size; off += mib {
		fill(b[off:min(off+mib, size)], seed, uint64(off/mib))
	}
	return b
}

func sum(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

// readUncached reads a file from the server, never from the kernel's pages.
func readUncached(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func sumFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, struct{ io.Reader }{f}, make([]byte, mib))
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// save replaces path the way project files are saved: a new file beside it,
// fsync, rename over the old one.
func (l *lab) save(path string, body []byte) error {
	return l.rec.do("save "+strings.TrimPrefix(path, vol+"/"), func() error {
		tmp := path + ".saving"
		if err := writeSynced(tmp, body); err != nil {
			return err
		}
		return os.Rename(tmp, path)
	})
}

func writeSynced(path string, body []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err = f.Write(body); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// copyIn copies seed's content to path as a file manager does: large writes,
// then the date, then close.
func (l *lab) copyIn(path string, seed uint64, size int) error {
	name := strings.TrimPrefix(path, vol+"/")
	var f *os.File
	err := l.rec.do("copy: create "+name, func() (err error) { f, err = os.Create(path); return })
	if err != nil {
		return err
	}
	buf := make([]byte, mib)
	for off := 0; off < size && err == nil; off += mib {
		b := buf[:min(mib, size-off)]
		fill(b, seed, uint64(off/mib))
		err = l.rec.do("copy: write "+name, func() error { _, err := f.Write(b); return err })
	}
	cerr := l.rec.do("copy: close "+name, f.Close)
	if err = errors.Join(err, cerr); err != nil {
		return err
	}
	when := time.Now().Add(-24 * time.Hour)
	return l.rec.do("copy: set the date of "+name, func() error { return os.Chtimes(path, when, when) })
}

// play reads the clip in 1 MiB reads until end, and checks every byte.
// pause paces it; 0 reads as fast as it can.
func (l *lab) play(end time.Time, pause time.Duration) (read int64, wrong int) {
	buf, want := make([]byte, mib), make([]byte, mib)
	var f *os.File
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	for n := uint64(0); time.Now().Before(end); n = (n + 1) % clipMiB {
		if f == nil {
			if l.rec.do("read: open the clip", func() (err error) {
				f, err = os.OpenFile(vol+"/fixture/clip.bin", os.O_RDONLY|syscall.O_DIRECT, 0)
				return
			}) != nil {
				time.Sleep(200 * time.Millisecond)
				continue
			}
		}
		if l.rec.do("read the clip", func() error { _, err := f.ReadAt(buf, int64(n)*mib); return err }) != nil {
			_ = f.Close()
			f = nil
			time.Sleep(200 * time.Millisecond)
			continue
		}
		read += mib
		if fill(want, clipSeed, n); !bytes.Equal(buf, want) {
			wrong++
		}
		time.Sleep(pause)
	}
	return read, wrong
}

func (l *lab) list(dir string) (int, error) {
	n := 0
	err := l.rec.do("list "+strings.TrimPrefix(dir, vol+"/"), func() error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if _, err := e.Info(); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		n = len(entries)
		return nil
	})
	return n, err
}

// ---- what the server says --------------------------------------------------

func httpGet(url string) ([]byte, error) {
	c := http.Client{Timeout: 10 * time.Second}
	res, err := c.Get(url)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	return io.ReadAll(res.Body)
}

type spoolStatus struct {
	Files    int `json:"pending_files"`
	Folders  int `json:"pending_folders"`
	Links    int `json:"pending_symlinks"`
	Progress int `json:"in_progress"`
	Failed   int `json:"failed_files"`
}

func (l *lab) spoolStatus() (s spoolStatus) {
	s.Files = -1
	if b, err := httpGet("http://" + httpAddr + "/spool"); err == nil {
		_ = json.Unmarshal(b, &s)
	}
	return s
}

// drained waits until the server has uploaded everything it accepted.
func (l *lab) drained(limit time.Duration) error {
	var s spoolStatus
	quiet := 0
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		s = l.spoolStatus()
		if s.Files == 0 && s.Folders == 0 && s.Links == 0 && s.Progress == 0 {
			if quiet++; quiet >= 3 {
				return nil
			}
			continue
		}
		quiet = 0
	}
	return fmt.Errorf("not uploaded after %.0f s: %+v", limit.Seconds(), s)
}

// expected is the bytes a file may hold: the last save the application was told
// is done, or a later one that answered with an error and may have happened.
type expected map[string][]string

func (e expected) set(rel, sha string) { e[rel] = []string{sha} }
func (e expected) or(rel, sha string)  { e[rel] = append(e[rel], sha) }

// compare checks the files as the teammate sees them on the server.
func (l *lab) compare(res *result, name string, want expected) {
	drainErr := l.drained(l.drainLimit())
	if drainErr != nil {
		res.set("uploads_not_finished", l.spoolStatus().Files)
	}
	var bad []string
	caught := false
	for rel, ok := range want {
		before := len(bad)
		var got string
		var err error
		// The teammate's own caches hold names and attributes for a second.
		for try := 0; try < 4; try++ {
			if got, _, err = sumFile(filepath.Join(mate, rel)); err == nil && contains(ok, got) {
				break
			}
			time.Sleep(700 * time.Millisecond)
		}
		if err != nil {
			bad = append(bad, err.Error())
		} else if !contains(ok, got) {
			bad = append(bad, rel+" holds other bytes")
		}
		caught = caught || (rel == l.planted && len(bad) > before)
	}
	detail := fmt.Sprintf("%d files, %d wrong", len(want), len(bad))
	if len(bad) > 0 {
		detail += ": " + strings.Join(bad[:min(3, len(bad))], "; ")
	}
	// A save that the server puts beside the file, under another name, is not
	// lost. But the file itself keeps its old bytes, and nobody else changed it.
	entries, _ := os.ReadDir(filepath.Join(mate, l.dir))
	copies := 0
	for _, e := range entries {
		if strings.Contains(e.Name(), " (conflict ") {
			copies++
		}
	}
	if copies > 0 {
		res.set("conflict_copies", copies)
		detail += fmt.Sprintf("; %d saves became conflict copies", copies)
	}
	if drainErr != nil {
		detail += "; " + drainErr.Error()
	}
	res.check(name, len(bad) == 0, "%s", detail)
	if l.broken {
		res.set("planted_fault_caught", caught)
	}
}

func (l *lab) drainLimit() time.Duration {
	if l.uploads > 0 {
		return l.uploads
	}
	if l.profile == "lan" {
		return 60 * time.Second
	}
	return 180 * time.Second
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// spoil changes one byte of a file on the server: the planted fault of cases
// that compare bytes.
func (l *lab) spoil(rel string) {
	l.planted = rel
	_ = l.drained(l.drainLimit())
	f, err := os.OpenFile(filepath.Join(mate, rel), os.O_RDWR, 0)
	must(err, "plant a fault")
	b := make([]byte, 1)
	_, err = f.ReadAt(b, 0)
	must(err, "plant a fault")
	b[0] ^= 0xff
	_, err = f.WriteAt(b, 0)
	must(errors.Join(err, f.Close()), "plant a fault")
}

// visible waits until the server lists a file the teammate made.
func (l *lab) visible(rel string, size int64) {
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if st, err := os.Stat(filepath.Join(vol, rel)); err == nil && st.Size() == size {
			return
		}
	}
	fail("%s never showed through the server", rel)
}

// noIO becomes the program of args, marked as one that the kernel's own file
// systems wait for (PR_SET_IO_FLUSHER). The lab's NFS client is the kernel of
// the machine, and the server is a process on it. When the machine is short of
// memory, a process that asks for memory is made to wait until blocks of the
// volume are safe on the server. When that process is the server, it waits for
// itself, for ever, and with it every other process of the machine that asks
// for memory (seen on 2026-12-24 in a speed run of the build before this
// work: the whole machine stood still until the server was killed). With the
// mark the server's requests for memory never wait for the volume. Threads and
// child processes inherit it. A Mac has another NFS client; this is the lab's.
func noIO(args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: edlab noio PROGRAM [ARG...]")
		os.Exit(2)
	}
	runtime.LockOSThread()
	if err := unix.Prctl(unix.PR_SET_IO_FLUSHER, 1, 0, 0, 0); err != nil {
		fmt.Fprintln(os.Stderr, "edlab noio: the server runs without the mark:", err)
	}
	err := syscall.Exec(args[0], args, os.Environ())
	fmt.Fprintln(os.Stderr, "edlab noio:", err)
	os.Exit(1)
}
