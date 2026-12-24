package enginehost

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// The test binary doubles as a fake helper (JM_ENGINEHOST_FAKE=<mode>), as a
// second process of the same user dialing the socket
// (JM_ENGINEHOST_DIAL=<path>), and as an app that is killed
// (JM_ENGINEHOST_APP=1).
func TestMain(m *testing.M) {
	if mode := os.Getenv("JM_ENGINEHOST_FAKE"); mode != "" {
		os.Exit(fakeHelper(mode))
	}
	if mode := os.Getenv("JM_ENGINEHOST_DOORMOUNT"); mode != "" {
		os.Exit(fakeDoorMount(mode))
	}
	if path := os.Getenv("JM_ENGINEHOST_DIAL"); path != "" {
		os.Exit(dialAsOther(path, os.Getenv("JM_ENGINEHOST_TOKEN")))
	}
	if os.Getenv("JM_ENGINEHOST_APP") == "1" {
		os.Exit(fakeApp())
	}
	os.Exit(m.Run())
}

type fakeEngine struct {
	blockInode uint64
}

func (fakeEngine) VolumeID() string   { return "vol-uuid" }
func (fakeEngine) VolumeName() string { return "vol" }
func (fakeEngine) SessionID() uint64  { return 0 }
func (fakeEngine) ReadOnly() bool     { return true }
func (fakeEngine) Metrics() string    { return "" }
func (f fakeEngine) GetAttr(ctx context.Context, ino uint64) (wire.Attr, syscall.Errno) {
	if f.blockInode != 0 && ino == f.blockInode {
		<-ctx.Done()
		return wire.Attr{}, syscall.ETIMEDOUT
	}
	return wire.Attr{Inode: ino, Size: 11}, 0
}

type fakeDirectEngine struct {
	fakeEngine
	ro bool
}

func (e fakeDirectEngine) ReadOnly() bool { return e.ro }
func (fakeDirectEngine) Open(context.Context, uint64) (uint64, wire.Attr, syscall.Errno) {
	return 1, wire.Attr{Inode: 1, Type: 1}, 0
}
func (fakeDirectEngine) Read(context.Context, uint64, uint64, []byte, uint64) (int, syscall.Errno) {
	return 0, 0
}
func (fakeDirectEngine) Release(uint64, uint64) {}
func (fakeDirectEngine) Prefetch(context.Context, uint64, uint64, uint32) syscall.Errno {
	return 0
}
func (fakeDirectEngine) Control(context.Context, uint32, []byte) ([]byte, syscall.Errno) {
	return []byte{0}, 0
}
func (fakeDirectEngine) Lookup(context.Context, uint64, []byte) (wire.Attr, syscall.Errno) {
	return wire.Attr{Inode: 2, Type: 1}, 0
}
func (fakeDirectEngine) ReadDir(context.Context, uint64, bool, uint64, uint32, uint64, []byte) (wire.ReadDirReply, syscall.Errno) {
	return wire.ReadDirReply{EOF: true}, 0
}
func (fakeDirectEngine) Readlink(context.Context, uint64) ([]byte, syscall.Errno) {
	return []byte("/x"), 0
}
func (fakeDirectEngine) StatFS(context.Context) (wire.StatFSReply, syscall.Errno) {
	return wire.StatFSReply{Total: 100, Avail: 50}, 0
}
func (fakeDirectEngine) Mkdir(context.Context, uint64, []byte, uint16, uint16) (wire.Attr, syscall.Errno) {
	return wire.Attr{Inode: 3, Type: 2}, 0
}
func (fakeDirectEngine) Unlink(context.Context, uint64, []byte) syscall.Errno { return 0 }
func (fakeDirectEngine) Rmdir(context.Context, uint64, []byte) syscall.Errno  { return 0 }
func (fakeDirectEngine) Rename(context.Context, uint64, []byte, uint64, []byte, uint32) syscall.Errno {
	return 0
}
func (fakeDirectEngine) SetAttr(context.Context, wire.SetAttrRequest) (wire.Attr, syscall.Errno) {
	return wire.Attr{}, 0
}
func (fakeDirectEngine) Symlink(context.Context, uint64, []byte, []byte) (wire.Attr, syscall.Errno) {
	return wire.Attr{}, 0
}
func (fakeDirectEngine) Link(context.Context, uint64, uint64, []byte) (wire.Attr, syscall.Errno) {
	return wire.Attr{}, 0
}
func (fakeDirectEngine) Create(context.Context, uint64, []byte, uint16, uint16, uint32) (uint64, wire.Attr, syscall.Errno) {
	return 1, wire.Attr{Inode: 4, Type: 1}, 0
}
func (fakeDirectEngine) OpenWrite(context.Context, uint64, uint32) (uint64, wire.Attr, syscall.Errno) {
	return 1, wire.Attr{Inode: 4, Type: 1}, 0
}
func (fakeDirectEngine) Write(context.Context, uint64, uint64, []byte, uint64) (uint32, syscall.Errno) {
	return 0, 0
}
func (fakeDirectEngine) Fsync(context.Context, uint64, uint64, bool) syscall.Errno { return 0 }
func (fakeDirectEngine) Flush(context.Context, uint64, uint64) syscall.Errno       { return 0 }

func fakeHelperDirectSlowTerm(ul *net.UnixListener, start *os.File) int {
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGTERM)
	go func() { _, _ = io.Copy(io.Discard, start) }()
	allOps := make([]string, 0, 24)
	for _, op := range append(append(append(append([]wire.Op{}, jmengine.Ops...), jmengine.ReadOps...), wire.OpControl), append(jmengine.MetaOps, jmengine.WriteOps...)...) {
		allOps = append(allOps, op.String())
	}
	go func() {
		for {
			c, err := ul.AcceptUnix()
			if err != nil {
				return
			}
			go func(conn *net.UnixConn) {
				defer conn.Close()
				req, err := wire.ReadRequest(conn)
				if err != nil || req.Op != wire.OpHello {
					return
				}
				body, _ := json.Marshal(wire.HelloReply{
					ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor,
					JuiceFSVersion: "test-ok", VolumeID: "vol-uuid", VolumeName: "vol",
					Ops: allOps, Epoch: 88, PID: os.Getpid(), ReadOnly: false,
				})
				if wire.WriteReply(conn, wire.Reply{Body: body}) != nil {
					return
				}
				for {
					req, err := wire.ReadRequest(conn)
					if err != nil {
						return
					}
					switch req.Op {
					case wire.OpPing:
						_ = wire.WriteReply(conn, wire.Reply{Body: []byte("{}")})
					case wire.OpShutdown:
						// Refuse OpShutdown so Supervisor takes the !answered path.
						_ = wire.WriteReply(conn, wire.Reply{Status: uint32(syscall.EIO)})
					default:
						_ = wire.WriteReply(conn, wire.Reply{Status: uint32(syscall.ENOSYS)})
					}
				}
			}(c)
		}
	}()
	<-sigs
	// Sleep past failedShutdownGrace (2s) to prove direct RW honors StopBound instead of 2s SIGKILL.
	time.Sleep(2300 * time.Millisecond)
	_ = ul.Close()
	return 0
}

func fakeHelperPingEBUSY(ul *net.UnixListener, start *os.File) int {
	appGone := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
	go func() {
		<-appGone
		_ = ul.Close()
	}()
	for {
		c, err := ul.AcceptUnix()
		if err != nil {
			return 0
		}
		go func(conn *net.UnixConn) {
			defer conn.Close()
			req, err := wire.ReadRequest(conn)
			if err != nil || req.Op != wire.OpHello {
				return
			}
			body, _ := json.Marshal(wire.HelloReply{
				ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor,
				JuiceFSVersion: "test-ok", VolumeID: "vol-uuid", VolumeName: "vol",
				Epoch: 77, PID: os.Getpid(), ReadOnly: true,
			})
			if wire.WriteReply(conn, wire.Reply{Body: body}) != nil {
				return
			}
			for {
				req, err := wire.ReadRequest(conn)
				if err != nil {
					return
				}
				switch req.Op {
				case wire.OpPing:
					if wire.WriteReply(conn, wire.Reply{Status: uint32(syscall.EBUSY)}) != nil {
						return
					}
				case wire.OpShutdown:
					_ = wire.WriteReply(conn, wire.Reply{})
					_ = ul.Close()
					return
				default:
					if wire.WriteReply(conn, wire.Reply{Status: uint32(syscall.ENOSYS)}) != nil {
						return
					}
				}
			}
		}(c)
	}
}

func fakeHelper(mode string) int {
	if path := os.Getenv("JM_ENGINEHOST_ARGV"); path != "" { // one line per launch
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return 8
		}
		fmt.Fprintln(f, strings.Join(os.Args[1:], " "))
		_ = f.Close()
	}
	start := os.NewFile(3, "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	switch mode {
	case "crash-handshake":
		return 3
	case "check-secrets":
		// The secrets arrive by the pipe and are not in the environment.
		if msg.MetaPassword != "pw-secret" || msg.AccessKey != "ak" || msg.SecretKey != "sk" {
			return 4
		}
		for _, kv := range os.Environ() {
			if strings.Contains(kv, "pw-secret") || strings.Contains(kv, "=sk") {
				return 5
			}
		}
	case "direct-check-secrets":
		if msg.MetaPassword != "pw-secret" || msg.AccessKey != "ak-secret" || msg.SecretKey != "sk-secret" {
			return 4
		}
		for _, kv := range os.Environ() {
			if strings.Contains(kv, "pw-secret") || strings.Contains(kv, "ak-secret") || strings.Contains(kv, "sk-secret") {
				return 5
			}
		}
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(4, "listen"))
	if err != nil {
		return 6
	}
	ul := ln.(*net.UnixListener)
	if mode == "ping-ebusy" {
		return fakeHelperPingEBUSY(ul, start)
	}
	if mode == "direct-slow-term" {
		return fakeHelperDirectSlowTerm(ul, start)
	}
	var eng jmengine.Engine = fakeEngine{}
	cfg := jmengine.Config{Listener: ul, Token: token, Engine: eng, Version: "test-ok"}
	var eb [8]byte
	_, _ = rand.Read(eb[:])
	cfg.Epoch = binary.BigEndian.Uint64(eb[:]) | 1
	switch mode {
	case "wrong-version":
		cfg.Version = "test-bad"
	case "proto":
		cfg.ProtoMajor = wire.ProtoMajor + 1
	case "busy-bulk":
		cfg.Engine = fakeEngine{blockInode: 999}
		cfg.ClassCaps = map[wire.Class]int{wire.ClassBulk: 260}
	case "direct-rw", "direct-check-secrets", "direct-linger":
		cfg.Engine = fakeDirectEngine{ro: false}
	case "direct-ro":
		cfg.Engine = fakeDirectEngine{ro: true}
	case "spawn-grandchild":
		if gcFile := os.Getenv("JM_ENGINEHOST_GRANDCHILD_FILE"); gcFile != "" {
			gc := exec.Command("sleep", "60")
			if err := gc.Start(); err != nil {
				return 7
			}
			_ = os.WriteFile(gcFile, []byte(strconv.Itoa(gc.Process.Pid)), 0o600)
		}
	}
	srv := jmengine.New(cfg)
	go srv.Serve()
	appGone := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
	if mode == "ignore-shutdown" {
		signal.Ignore(syscall.SIGHUP)
		select {} // only a signal ends it
	}
	if mode == "spawn-grandchild" {
		signal.Ignore(syscall.SIGHUP, syscall.SIGTERM)
		select {} // only SIGKILL ends it
	}
	select {
	case <-srv.ShutdownRequested():
	case <-appGone:
		if mode == "direct-linger" { // it still sends the writes it holds
			time.Sleep(lingerFor)
		}
	}
	srv.Close(time.Second)
	return 0
}

const lingerFor = 1500 * time.Millisecond

func dialAsOther(path, token string) int {
	t, _ := hex.DecodeString(token)
	_, _, err := dialHello(path, t, wire.ProtoMajor, time.Now().Add(5*time.Second))
	var se *StatusError
	if errors.As(err, &se) && se.Status == syscall.EACCES {
		fmt.Println("refused")
		return 0
	}
	fmt.Println("accepted:", err)
	return 1
}

func fakeApp() int {
	cfg := fakeConfig("ok", nil)
	if base := os.Getenv("JM_ENGINEHOST_SOCKBASE"); base != "" {
		cfg.SocketBase = base
	}
	s := New(cfg)
	if os.Getenv("JM_ENGINEHOST_APPDIRECT") == "1" {
		cfg.Env = append(cfg.Env, "JM_ENGINEHOST_FAKE=direct-linger")
		var err error
		if s, err = StartDirect(cfg); err != nil {
			return 3
		}
	}
	s.Start()
	st, err := s.WaitReady(context.Background())
	if err != nil {
		return 2
	}
	fmt.Println(st.PID)
	select {}
}

func shortTestSocketBase(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if len(dir)+SocketLeafMaxLen <= MaxSocketPath {
		return dir
	}
	d, err := os.MkdirTemp("/tmp", "jme-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func fakeConfig(mode string, events func(Event)) Config {
	return Config{
		Bin:  os.Args[0],
		Args: []string{"jm-engine", "redis://fake/1"},
		Env:  []string{"JM_ENGINEHOST_FAKE=" + mode, "PATH=" + os.Getenv("PATH")},
		// Small values keep the tests short; the design's values are the defaults.
		StartTimeout: 10 * time.Second,
		PingInterval: 100 * time.Millisecond,
		PingTimeout:  200 * time.Millisecond,
		MissLimit:    3,
		Backoff:      []time.Duration{50 * time.Millisecond, 300 * time.Millisecond, time.Second},
		ResetAfter:   time.Minute,
		StopBound:    2 * time.Second,
		OnEvent:      events,
	}
}

type recorder struct {
	mu     sync.Mutex
	events []Event
}

func (r *recorder) add(e Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) count(kind string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

func (r *recorder) waitFor(t *testing.T, kind string, n int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for r.count(kind) < n {
		if time.Now().After(deadline) {
			t.Fatalf("no %d %q events within %s; have %d", n, kind, within, r.count(kind))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startSupervisor(t *testing.T, cfg Config) *Supervisor {
	t.Helper()
	if cfg.SocketBase == "" {
		cfg.SocketBase = shortTestSocketBase(t)
	}
	s := New(cfg)
	s.Start()
	t.Cleanup(func() { s.Stop() })
	return s
}

func waitReady(t *testing.T, s *Supervisor, within time.Duration) Status {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	st, err := s.WaitReady(ctx)
	if err != nil {
		t.Fatalf("not ready: %v (%+v)", err, s.Status())
	}
	return st
}

// alive is false for a process that has ended and waits for its parent (Linux).
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	return err != nil || !strings.Contains(string(stat), ") Z ")
}

func waitGone(t *testing.T, pid int, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for alive(pid) {
		if time.Since(start) > within {
			t.Fatalf("process %d still alive after %s", pid, within)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return time.Since(start)
}

func TestStartReadyAndStop(t *testing.T) {
	rec := &recorder{}
	s := startSupervisor(t, fakeConfig("ok", rec.add))
	st := waitReady(t, s, 10*time.Second)
	if st.PID == 0 || st.Epoch == 0 || st.Version != "test-ok" || st.VolumeID != "vol-uuid" {
		t.Fatalf("status %+v", st)
	}
	cl := s.Client()
	if cl == nil {
		t.Fatal("no client while ready")
	}
	if p, err := cl.Ping(time.Second); err != nil || p.Epoch != st.Epoch {
		t.Fatalf("ping %+v %v", p, err)
	}
	if a, err := cl.GetAttr(1, time.Second); err != nil || a.Size != 11 {
		t.Fatalf("getattr %+v %v", a, err)
	}
	if _, err := cl.Stats(time.Second); err != nil {
		t.Fatalf("stats: %v", err)
	}
	s.mu.Lock()
	dir := s.cur.dir
	s.mu.Unlock()
	how, took := s.Stop()
	if how != "shutdown" {
		t.Fatalf("stopped by %q, want shutdown", how)
	}
	waitGone(t, st.PID, 2*time.Second)
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("socket folder left behind: %v", err)
	}
	if s.Status().State != StateStopped || rec.count(EventStopped) != 1 {
		t.Fatalf("status %+v after stop", s.Status())
	}
	t.Logf("stop took %s", took)
}

func TestRestartWithBackoff(t *testing.T) {
	rec := &recorder{}
	s := startSupervisor(t, fakeConfig("ok", rec.add))
	first := waitReady(t, s, 10*time.Second)
	_ = syscall.Kill(first.PID, syscall.SIGKILL)
	rec.waitFor(t, EventReady, 2, 10*time.Second)
	second := s.Status()
	if second.PID == first.PID || second.Epoch == first.Epoch || second.Restarts != 1 {
		t.Fatalf("after a kill: %+v (first %+v)", second, first)
	}
	_ = syscall.Kill(second.PID, syscall.SIGKILL)
	rec.waitFor(t, EventReady, 3, 10*time.Second)
	// Ready for less than ResetAfter: the back-off grew (50 ms, then 300 ms).
	var delays []time.Duration
	rec.mu.Lock()
	for _, e := range rec.events {
		if e.Kind == EventBackoff {
			delays = append(delays, e.Elapsed)
		}
	}
	rec.mu.Unlock()
	if len(delays) != 2 || delays[0] != 50*time.Millisecond || delays[1] != 300*time.Millisecond {
		t.Fatalf("back-off %v, want [50ms 300ms]", delays)
	}
	if s.Status().Restarts != 2 {
		t.Fatalf("restarts %d", s.Status().Restarts)
	}
}

func TestBackoffResetsAfterReadyPeriod(t *testing.T) {
	rec := &recorder{}
	cfg := fakeConfig("ok", rec.add)
	cfg.ResetAfter = 200 * time.Millisecond
	s := startSupervisor(t, cfg)
	for i := 1; i <= 3; i++ {
		st := waitReady(t, s, 10*time.Second)
		time.Sleep(300 * time.Millisecond) // past ResetAfter
		_ = syscall.Kill(st.PID, syscall.SIGKILL)
		rec.waitFor(t, EventReady, i+1, 10*time.Second)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, e := range rec.events {
		if e.Kind == EventBackoff && e.Elapsed != 50*time.Millisecond {
			t.Fatalf("back-off %s after a long ready period, want the first step", e.Elapsed)
		}
	}
}

func TestVersionMismatchRefused(t *testing.T) {
	rec := &recorder{}
	cfg := fakeConfig("wrong-version", rec.add)
	cfg.ExpectVersion = "test-ok"
	s := startSupervisor(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := s.WaitReady(ctx)
	if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "test-bad") {
		t.Fatalf("WaitReady: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := rec.count(EventLaunch); n != 1 {
		t.Fatalf("%d launches after a refusal, want 1 (no restart loop)", n)
	}
	rec.mu.Lock()
	pid := rec.events[0].PID
	rec.mu.Unlock()
	waitGone(t, pid, 2*time.Second)
	if st := s.Status(); st.State != StateRefused || st.PID != 0 {
		t.Fatalf("status %+v", st)
	}
}

func TestProtocolMajorRefused(t *testing.T) {
	s := startSupervisor(t, fakeConfig("proto", nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := s.WaitReady(ctx); !errors.Is(err, ErrRefused) {
		t.Fatalf("WaitReady: %v", err)
	}
}

func TestCrashDuringHandshake(t *testing.T) {
	rec := &recorder{}
	cfg := fakeConfig("crash-handshake", rec.add)
	cfg.FailureReport = 3
	s := startSupervisor(t, cfg)
	rec.waitFor(t, EventPersistent, 1, 15*time.Second)
	if rec.count(EventReady) != 0 || rec.count(EventStartFailed) < 3 {
		t.Fatalf("events: ready %d, start-failed %d", rec.count(EventReady), rec.count(EventStartFailed))
	}
	st := s.Status()
	if st.State == StateReady || st.ConsecutiveFailures < 3 || !strings.Contains(st.LastError, "exited during start") {
		t.Fatalf("status %+v", st)
	}
	if how, _ := s.Stop(); how != "none" {
		t.Fatalf("stopped by %q with no ready helper", how)
	}
}

func TestUnresponsiveHelperReplaced(t *testing.T) {
	rec := &recorder{}
	s := startSupervisor(t, fakeConfig("ok", rec.add))
	first := waitReady(t, s, 10*time.Second)
	stopped := time.Now()
	_ = syscall.Kill(first.PID, syscall.SIGSTOP)
	rec.waitFor(t, EventReady, 2, 10*time.Second)
	took := time.Since(stopped)
	if rec.count(EventUnresponsive) != 1 || rec.count(EventPingMiss) < 3 {
		t.Fatalf("events: unresponsive %d, ping-miss %d", rec.count(EventUnresponsive), rec.count(EventPingMiss))
	}
	waitGone(t, first.PID, 2*time.Second)
	// interval + 3 × timeout + kill + back-off + start, with slack.
	if took > 3*time.Second {
		t.Fatalf("replacement took %s", took)
	}
}

func TestStopEscalatesToTerm(t *testing.T) {
	cfg := fakeConfig("ignore-shutdown", nil)
	cfg.StopBound = 300 * time.Millisecond
	s := startSupervisor(t, cfg)
	st := waitReady(t, s, 10*time.Second)
	how, took := s.Stop()
	if how != "term" {
		t.Fatalf("stopped by %q, want term", how)
	}
	waitGone(t, st.PID, 2*time.Second)
	if took > 3*time.Second {
		t.Fatalf("stop took %s", took)
	}
}

// The server does not answer. The helper has taken the shutdown request and tries
// to say goodbye until the end of its time.
func TestStopWithoutTheServerIsShort(t *testing.T) {
	never, always := func() bool { return false }, func() bool { return true }
	var once atomic.Int32
	for _, tc := range []struct {
		name string
		away func() bool
		how  string
	}{
		{"away", always, "away"},
		{"answers", never, "term"},
		{"nobody can say", nil, "term"},
		{"one silent look", func() bool { return once.Add(1)%2 == 1 }, "term"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := fakeConfig("ignore-shutdown", nil)
			cfg.StopBound, cfg.AwayStopBound, cfg.Away = 4*time.Second, time.Second, tc.away
			s := startSupervisor(t, cfg)
			st := waitReady(t, s, 10*time.Second)
			how, took := s.Stop()
			if how != tc.how || (took < 3*time.Second) != (tc.how == "away") || took < time.Second {
				t.Fatalf("stopped by %q after %s, want %q", how, took, tc.how)
			}
			waitGone(t, st.PID, 2*time.Second)
		})
	}
	t.Run("a helper that ends by itself", func(t *testing.T) {
		t.Parallel()
		cfg := fakeConfig("ok", nil)
		cfg.Away = always
		s := startSupervisor(t, cfg)
		waitReady(t, s, 10*time.Second)
		if how, took := s.Stop(); how != "shutdown" || took > 2*time.Second {
			t.Fatalf("stopped by %q after %s", how, took)
		}
	})
}

func isStoppedState(pid int) bool {
	if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil {
		if i := strings.LastIndexByte(string(b), ')'); i >= 0 {
			return strings.HasPrefix(strings.TrimSpace(string(b[i+1:])), "T")
		}
		return false
	}
	out, err := exec.Command("ps", "-o", "state=", "-p", strconv.Itoa(pid)).Output()
	return err == nil && strings.Contains(strings.TrimSpace(string(out)), "T")
}

func waitStopped(t *testing.T, pid int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if isStoppedState(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pid %d did not enter stopped state within %s", pid, within)
}

// A frozen helper that never answers the shutdown request is killed within
// the request timeout plus the grace, not after StopBound (review F3).
func TestStopKillsFrozenHelperPromptly(t *testing.T) {
	cfg := fakeConfig("ok", nil)
	cfg.PingInterval = time.Hour // the freeze stays undetected
	cfg.StopBound = 20 * time.Second
	s := startSupervisor(t, cfg)
	st := waitReady(t, s, 10*time.Second)
	if err := syscall.Kill(st.PID, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	waitStopped(t, st.PID, 5*time.Second)
	how, took := s.Stop()
	if how != "kill" && how != "pipe" {
		t.Fatalf("stopped by %q, want kill (or pipe after SIGCONT)", how)
	}
	waitGone(t, st.PID, 2*time.Second)
	// 5 s request timeout + 2 s grace; the old path waited 20 s + 2 s.
	if took > 9*time.Second {
		t.Fatalf("stop took %s", took)
	}
	t.Logf("frozen helper stopped by %s in %s", how, took)
}

func TestStopBeforeStart(t *testing.T) {
	s := New(fakeConfig("ok", nil))
	if how, _ := s.Stop(); how != "none" {
		t.Fatalf("how %q", how)
	}
	s.Start() // no-op after Stop
	if _, err := s.WaitReady(context.Background()); !errors.Is(err, ErrStopped) {
		t.Fatalf("WaitReady after Stop: %v", err)
	}
}

func TestSecretsOnlyByPipe(t *testing.T) {
	cfg := fakeConfig("check-secrets", nil)
	cfg.MetaPassword = "pw-secret"
	cfg.ObjectKey = ObjectKey{AccessKey: "ak", SecretKey: "sk"}
	s := startSupervisor(t, cfg)
	waitReady(t, s, 10*time.Second)
	for _, a := range cfg.Args {
		if strings.Contains(a, "pw-secret") {
			t.Fatal("password in argv")
		}
	}
}

func TestSocketPermissionsAndPeers(t *testing.T) {
	s := startSupervisor(t, fakeConfig("ok", nil))
	waitReady(t, s, 10*time.Second)
	s.mu.Lock()
	dir, sock, token := s.cur.dir, s.cur.sock, s.cur.client.token
	s.mu.Unlock()
	for path, want := range map[string]os.FileMode{dir: 0o700, sock: 0o600} {
		fi, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != want {
			t.Fatalf("%s mode %v, want %v", path, fi.Mode().Perm(), want)
		}
		if st := fi.Sys().(*syscall.Stat_t); int(st.Uid) != os.Getuid() {
			t.Fatalf("%s owned by %d", path, st.Uid)
		}
	}
	// The app with a wrong token: refused.
	if _, _, err := dialHello(sock, make([]byte, 32), wire.ProtoMajor, time.Now().Add(2*time.Second)); err == nil {
		t.Fatal("wrong token accepted")
	}
	// Another process of the same user with the right token: refused by the
	// peer check (it is not the helper's parent).
	out, err := runSelf(t, nil, "JM_ENGINEHOST_DIAL="+sock, "JM_ENGINEHOST_TOKEN="+hex.EncodeToString(token))
	if err != nil || strings.TrimSpace(out) != "refused" {
		t.Fatalf("same user, other process: %q %v", out, err)
	}
	// Another user: the folder (0700) stops it before the helper sees it.
	if os.Getuid() != 0 {
		t.Log("not root: the other-user case runs in the lab (engine-life-lab.sh E5)")
		return
	}
	out, err = runSelf(t, &syscall.Credential{Uid: 65534, Gid: 65534},
		"JM_ENGINEHOST_DIAL="+sock, "JM_ENGINEHOST_TOKEN="+hex.EncodeToString(token))
	if err == nil || !strings.Contains(out, "permission denied") {
		t.Fatalf("other user: %q %v", out, err)
	}
}

func runSelf(t *testing.T, cred *syscall.Credential, env ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, env...)
	if cred != nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: cred}
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// The app is killed: the pipe closes and the helper exits by itself.
func TestHelperExitsWhenAppKilled(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = []string{
		"JM_ENGINEHOST_APP=1",
		"JM_ENGINEHOST_SOCKBASE=" + shortTestSocketBase(t),
		"PATH=" + os.Getenv("PATH"),
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("app: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || !alive(pid) {
		_ = cmd.Process.Kill()
		t.Fatalf("helper pid %q", line)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	took := waitGone(t, pid, 5*time.Second)
	t.Logf("helper gone %s after the app was killed", took)
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]Level{"": LevelFUSE, "fuse": LevelFUSE, " Shadow ": LevelShadow} {
		if got, err := ParseLevel(in); err != nil || got != want {
			t.Fatalf("ParseLevel(%q) = %v, %v", in, got, err)
		}
	}
	// ParseLevel accepts fuse, shadow, reads, control, meta, writes and direct.
	for _, in := range []string{"bogus"} {
		got, err := ParseLevel(in)
		if err == nil || got != LevelFUSE {
			t.Fatalf("ParseLevel(%q) = %v, %v; want fuse and an error", in, got, err)
		}
		if !strings.Contains(err.Error(), "writes") {
			t.Fatalf("ParseLevel(%q) error %q should mention writes", in, err)
		}
	}
	for in, want := range map[string]Level{"": LevelFUSE, "fuse": LevelFUSE, "shadow": LevelShadow, " READS ": LevelReads} {
		if got, err := ParseLevelWithReads(in); err != nil || got != want {
			t.Fatalf("ParseLevelWithReads(%q) = %v, %v", in, got, err)
		}
	}
	for _, in := range []string{"direct", "writes", "bogus"} {
		got, err := ParseLevelWithReads(in)
		if err == nil || got != LevelFUSE {
			t.Fatalf("ParseLevelWithReads(%q) = %v, %v; want fuse and an error", in, got, err)
		}
		if !strings.Contains(err.Error(), "reads") {
			t.Fatalf("ParseLevelWithReads(%q) error %q should mention reads", in, err)
		}
	}
	for l, want := range map[Level]string{LevelFUSE: "fuse", LevelShadow: "shadow", LevelReads: "reads"} {
		if l.String() != want {
			t.Fatalf("Level(%d).String() = %q, want %q", l, l.String(), want)
		}
	}
}

func TestSocketPathBound(t *testing.T) {
	base := filepath.Join(t.TempDir(), strings.Repeat("d", 100))
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := fakeConfig("ok", nil)
	cfg.SocketBase = base
	s := New(cfg)
	if _, err := s.launch(); err == nil || !strings.Contains(err.Error(), "socket path") {
		t.Fatalf("long socket path: %v", err)
	}
}

func TestDefaultSocketBaseNotInTempDir(t *testing.T) {
	base, err := DefaultSocketBase()
	if err != nil {
		t.Fatalf("DefaultSocketBase: %v", err)
	}
	tmp := filepath.Clean(os.TempDir())
	rel, err := filepath.Rel(tmp, filepath.Clean(base))
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		t.Fatalf("DefaultSocketBase %q is inside os.TempDir() %q", base, tmp)
	}
	if len(base)+SocketLeafMaxLen > MaxSocketPath {
		t.Fatalf("DefaultSocketBase %q + leaf (%d) exceeds MaxSocketPath (%d)", base, len(base)+SocketLeafMaxLen, MaxSocketPath)
	}
}

func TestBusyHelper256PlusBulkPingNoRestart(t *testing.T) {
	const bulkInFlight = 260
	rec := &recorder{}
	cfg := fakeConfig("busy-bulk", rec.add)
	cfg.PingInterval = 50 * time.Millisecond
	cfg.PingTimeout = 500 * time.Millisecond
	s := startSupervisor(t, cfg)
	st := waitReady(t, s, 10*time.Second)

	s.mu.Lock()
	sock, token := s.cur.sock, append([]byte(nil), s.cur.client.token...)
	s.mu.Unlock()

	// Hold 260 blocked ClassBulk requests in flight on the helper simultaneously.
	body, _ := json.Marshal(wire.GetAttrRequest{Inode: 999})
	conns := make([]net.Conn, 0, bulkInFlight)
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	for i := 0; i < bulkInFlight; i++ {
		c, _, err := dialHello(sock, token, wire.ProtoMajor, time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		conns = append(conns, c)
		if err := wire.WriteRequest(c, wire.Request{Op: wire.OpGetAttr, Class: wire.ClassBulk, DeadlineMs: 30000, Body: body}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	cl := s.Client()
	deadline := time.Now().Add(5 * time.Second)
	for {
		p, err := cl.Ping(time.Second)
		if err != nil {
			t.Fatalf("ping while busy: %v", err)
		}
		if p.InFlight >= bulkInFlight {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d bulk requests in flight", p.InFlight, bulkInFlight)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Keep all 260 blocked across several supervisor ping intervals.
	time.Sleep(300 * time.Millisecond)

	// Control/meta requests do not wait for the blocked ones, which never
	// end: a request behind them times out.
	t0 := time.Now()
	if p, err := cl.Ping(10 * time.Second); err != nil || p.Epoch != st.Epoch {
		t.Fatalf("ping under 260 bulk in-flight: %+v err=%v elapsed=%s", p, err, time.Since(t0))
	}
	t1 := time.Now()
	if a, err := cl.GetAttr(1, 10*time.Second); err != nil || a.Size != 11 {
		t.Fatalf("getattr under 260 bulk in-flight: %+v err=%v elapsed=%s", a, err, time.Since(t1))
	}

	cur := s.Status()
	if cur.PID != st.PID || cur.Epoch != st.Epoch || cur.Restarts != 0 {
		t.Fatalf("busy helper restarted: %+v (was %+v)", cur, st)
	}
	if rec.count(EventPingMiss) != 0 || rec.count(EventUnresponsive) != 0 {
		t.Fatalf("unexpected ping misses (%d) or unresponsive (%d)", rec.count(EventPingMiss), rec.count(EventUnresponsive))
	}
}

func TestSupervisorTreatsPingEBUSYAsAlive(t *testing.T) {
	rec := &recorder{}
	cfg := fakeConfig("ping-ebusy", rec.add)
	cfg.PingInterval = 40 * time.Millisecond
	cfg.MissLimit = 3
	s := startSupervisor(t, cfg)
	st := waitReady(t, s, 10*time.Second)

	// Wait across > 6 ping intervals: EBUSY must not count as a miss or trigger tight retries.
	time.Sleep(300 * time.Millisecond)

	cur := s.Status()
	if cur.PID != st.PID || cur.Restarts != 0 {
		t.Fatalf("helper answering EBUSY to ping was restarted: %+v (was %+v)", cur, st)
	}
	if rec.count(EventPingMiss) != 0 || rec.count(EventUnresponsive) != 0 {
		t.Fatalf("EBUSY ping counted as miss (%d) or unresponsive (%d)", rec.count(EventPingMiss), rec.count(EventUnresponsive))
	}
}

func TestClientPerClassLanesBulkSaturatedControlFast(t *testing.T) {
	s := startSupervisor(t, fakeConfig("busy-bulk", nil))
	waitReady(t, s, 10*time.Second)
	cl := s.Client()

	bulkLimit := DefaultClassLimits()[wire.ClassBulk]
	errCh := make(chan error, bulkLimit)
	for i := 0; i < bulkLimit; i++ {
		go func() {
			_, err := cl.Call(wire.ClassBulk, wire.OpGetAttr, wire.GetAttrRequest{Inode: 999}, 5*time.Second)
			errCh <- err
		}()
	}
	// Wait until all ClassBulk slots are occupied on the helper.
	deadline := time.Now().Add(3 * time.Second)
	for {
		p, err := cl.Ping(time.Second)
		if err != nil {
			t.Fatalf("ping: %v", err)
		}
		if p.InFlight >= int64(bulkLimit) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("bulk calls did not occupy %d slots (in_flight=%d)", bulkLimit, p.InFlight)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Next bulk call must fail fast with EBUSY from the client semaphore.
	t0 := time.Now()
	_, err := cl.Call(wire.ClassBulk, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}, 30*time.Second)
	if !errors.Is(err, syscall.EBUSY) || time.Since(t0) > 10*time.Second {
		t.Fatalf("overflow bulk call: err=%v elapsed=%s, want fast EBUSY", err, time.Since(t0))
	}

	// Control, meta, and read lanes do not wait for the bulk ones: a call
	// behind them times out.
	t1 := time.Now()
	if _, err := cl.Stats(10 * time.Second); err != nil {
		t.Fatalf("ctl stats under saturated bulk: err=%v elapsed=%s", err, time.Since(t1))
	}
	t2 := time.Now()
	if a, err := cl.GetAttr(1, 10*time.Second); err != nil || a.Size != 11 {
		t.Fatalf("meta getattr under saturated bulk: attr=%+v err=%v elapsed=%s", a, err, time.Since(t2))
	}
	t3 := time.Now()
	if _, err := cl.Call(wire.ClassRead, wire.OpGetAttr, wire.GetAttrRequest{Inode: 1}, 10*time.Second); err != nil {
		t.Fatalf("read class under saturated bulk: err=%v elapsed=%s", err, time.Since(t3))
	}

	// Stop cancels the helper and unblocks the background bulk goroutines cleanly.
	s.Stop()
	for i := 0; i < bulkLimit; i++ {
		select {
		case <-errCh:
		case <-time.After(3 * time.Second):
			t.Fatal("blocked bulk goroutine did not exit after stop")
		}
	}
}

func TestAllowGatePausesAndNotifyResumes(t *testing.T) {
	var allowed atomic.Bool
	rec := &recorder{}
	cfg := fakeConfig("ok", rec.add)
	cfg.Allow = allowed.Load
	cfg.AllowPollInterval = 10 * time.Second // only NotifyAllowed can wake promptly
	cfg.Backoff = []time.Duration{20 * time.Millisecond}
	s := startSupervisor(t, cfg)

	// While disallowed, supervisor stays paused with zero launches.
	rec.waitFor(t, EventPaused, 1, 2*time.Second)
	time.Sleep(200 * time.Millisecond)
	if n := rec.count(EventLaunch); n != 0 {
		t.Fatalf("launched %d times while Allow()==false, want 0", n)
	}
	if st := s.Status(); st.State != StatePaused {
		t.Fatalf("state %q while disallowed, want paused", st.State)
	}

	// Flip to allowed and notify: must wake and become ready promptly.
	allowed.Store(true)
	t0 := time.Now()
	s.NotifyAllowed()
	first := waitReady(t, s, 3*time.Second)
	if time.Since(t0) > 3*time.Second {
		t.Fatalf("resume took %s", time.Since(t0))
	}

	// Disallow again and kill the helper: respawn loop must halt (0 respawns).
	allowed.Store(false)
	_ = syscall.Kill(first.PID, syscall.SIGKILL)
	rec.waitFor(t, EventPaused, 2, 3*time.Second)
	launchesBefore := rec.count(EventLaunch)
	time.Sleep(200 * time.Millisecond)
	if n := rec.count(EventLaunch); n != launchesBefore {
		t.Fatalf("respawned %d times while Allow()==false, want 0", n-launchesBefore)
	}

	// Flip back to allowed and notify: resumes promptly.
	allowed.Store(true)
	s.NotifyAllowed()
	rec.waitFor(t, EventReady, 2, 3*time.Second)
}

func TestProcessGroupTeardownKillsGrandchild(t *testing.T) {
	gcFile := filepath.Join(t.TempDir(), "gc.pid")
	cfg := fakeConfig("spawn-grandchild", nil)
	cfg.Env = append(cfg.Env, "JM_ENGINEHOST_GRANDCHILD_FILE="+gcFile)
	cfg.StopBound = 200 * time.Millisecond
	s := startSupervisor(t, cfg)
	st := waitReady(t, s, 10*time.Second)

	// Wait for grandchild PID file.
	var gcPID int
	deadline := time.Now().Add(2 * time.Second)
	for {
		if b, err := os.ReadFile(gcFile); err == nil {
			if p, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && p > 0 {
				gcPID = p
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("grandchild PID not recorded")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !alive(gcPID) {
		t.Fatalf("grandchild %d not alive before stop", gcPID)
	}

	how, _ := s.Stop()
	if how != "kill" {
		t.Fatalf("stopped by %q, want kill", how)
	}
	waitGone(t, st.PID, 2*time.Second)
	waitGone(t, gcPID, 2*time.Second)
}

func TestStartShadowForcesDirectOffAndBuildArgs(t *testing.T) {
	// StartShadow / New always force Direct=false and strip --jm-direct from Args.
	cfg := fakeConfig("ok", nil)
	cfg.SocketBase = shortTestSocketBase(t)
	cfg.Direct = true
	cfg.Args = append(cfg.Args, "--jm-direct", "-jm-direct=true")
	s := StartShadow(cfg)
	t.Cleanup(func() { s.Stop() })
	if s.cfg.Direct {
		t.Fatal("StartShadow left Direct=true")
	}
	for _, a := range s.cfg.Args {
		if isDirectFlag(a) {
			t.Fatalf("StartShadow retained direct flag %q in %v", a, s.cfg.Args)
		}
	}
	// Note: StartShadow sets ExpectVersion=ExpectedJuiceFSVersion when empty, so set it explicitly for fake helper New test too.
	s2 := New(cfg)
	if s2.cfg.Direct || slices.Contains(s2.cfg.Args, "--jm-direct") {
		t.Fatalf("New did not force direct off: direct=%v args=%v", s2.cfg.Direct, s2.cfg.Args)
	}

	// buildArgs for Direct=true emits --jm-direct, --no-agent, --no-usage-report, and typed flags with zero secret leakage.
	dirCfg := Config{
		Args:             []string{"jm-engine", "redis://mac-a@nas.local:6379/1"},
		Env:              []string{"PATH=/usr/bin"},
		MetaPassword:     "pw-secret",
		ObjectKey:        ObjectKey{AccessKey: "ak-secret", SecretKey: "sk-secret"},
		Direct:           true,
		ReadOnly:         true,
		CacheDir:         "/tmp/jm cache dir",
		CacheSizeMB:      1024,
		FreeSpaceRatio:   "0.15",
		BucketOverride:   "http://minio.local:9000/bucket",
		NoReadCompaction: true,
		ExtraFlags:       []string{"--demand-first", "--prefetch=8", "--cache-mode=0600", "--heartbeat=15s", "--buffer-size=512"},
	}
	args, err := buildArgs(dirCfg)
	if err != nil {
		t.Fatalf("buildArgs(direct) unexpected error: %v", err)
	}
	want := []string{
		"jm-engine", "redis://mac-a@nas.local:6379/1",
		"--jm-direct", "--no-agent", "--no-usage-report",
		"--cache-dir", "/tmp/jm cache dir", "--cache-size", "1024",
		"--free-space-ratio", "0.15", "--bucket", "http://minio.local:9000/bucket",
		"--no-read-compaction", "--read-only",
		"--demand-first", "--prefetch=8", "--cache-mode=0600", "--heartbeat=15s", "--buffer-size=512",
	}
	if !slices.Equal(args, want) {
		t.Fatalf("buildArgs(direct) = %v, want %v", args, want)
	}
	for _, a := range args {
		if strings.Contains(a, "pw-secret") || strings.Contains(a, "sk-secret") {
			t.Fatalf("secret leaked into argv: %q", a)
		}
	}

	// M-3: AccessKey is a username (e.g. "juicemount") and must be allowed in BucketOverride,
	// while SecretKey in BucketOverride or Args is still rejected.
	akCfg := dirCfg
	akCfg.ObjectKey = ObjectKey{AccessKey: "juicemount", SecretKey: "sk-secret"}
	akCfg.BucketOverride = "http://nas:9000/juicemount"
	if _, err := buildArgs(akCfg); err != nil {
		t.Fatalf("AccessKey in BucketOverride falsely rejected: %v", err)
	}
	akSecretCfg := akCfg
	akSecretCfg.BucketOverride = "http://nas:9000/sk-secret"
	if _, err := buildArgs(akSecretCfg); err == nil {
		t.Fatal("SecretKey in BucketOverride should be rejected")
	}

	// M-2: Bare-scheme META-URLs without password succeed; with password fail.
	for _, okBare := range []string{"nas:6379/1", "mac-a@nas:6379/1"} {
		bc := dirCfg
		bc.Args = []string{"jm-engine", okBare}
		if _, err := buildArgs(bc); err != nil {
			t.Fatalf("bare META-URL %q falsely rejected: %v", okBare, err)
		}
	}

	// Unsafe / malformed direct configs are rejected cleanly (H1, H2, H3, H6, L1).
	badCases := []struct {
		name string
		mod  func(*Config)
	}{
		{"wrong subcommand", func(c *Config) { c.Args = []string{"mount", "redis://nas/1"} }},
		{"missing meta url", func(c *Config) { c.Args = []string{"jm-engine"} }},
		{"flag as meta url", func(c *Config) { c.Args = []string{"jm-engine", "--evil"} }},
		{"dangling flag in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--cache-dir"} }},
		{"pyroscope in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--pyroscope=127.0.0.1:6060"} }},
		{"read-only in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--read-only"} }},
		{"no-agent=false in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--no-agent=false"} }},
		{"no-usage-report=false in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--no-usage-report=false"} }},
		{"jm-direct=false in Args", func(c *Config) { c.Args = append(slices.Clone(c.Args), "--jm-direct=false") }},
		{"jm-direct=0 in Args", func(c *Config) { c.Args = append(slices.Clone(c.Args), "--jm-direct=0") }},
		{"jm-direct=FALSE in Args", func(c *Config) { c.Args = append(slices.Clone(c.Args), "-jm-direct=FALSE") }},
		{"url password in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://:pw@nas/1"} }},
		{"bare url password in Args", func(c *Config) { c.Args = []string{"jm-engine", ":otherpw@nas:6379/1"} }},
		{"unparseable url in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://mac-a:p%ZZss@nas/1"} }},
		{"secret in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--subdir=pw-secret"} }},
		{"secret key in Args", func(c *Config) { c.Args = []string{"jm-engine", "redis://nas/1", "--subdir=sk-secret"} }},
		{"flag injection CacheDir", func(c *Config) { c.CacheDir = "--read-only" }},
		{"nul in CacheDir", func(c *Config) { c.CacheDir = "/tmp/a\x00b" }},
		{"tab control in CacheDir", func(c *Config) { c.CacheDir = "/tmp/a\tb" }},
		{"secret in CacheDir", func(c *Config) { c.CacheDir = "/tmp/sk-secret" }},
		{"negative CacheSizeMB", func(c *Config) { c.CacheSizeMB = -5 }},
		{"bad FreeSpaceRatio text", func(c *Config) { c.FreeSpaceRatio = "abc" }},
		{"bad FreeSpaceRatio >=1", func(c *Config) { c.FreeSpaceRatio = "1.0" }},
		{"bad FreeSpaceRatio hex", func(c *Config) { c.FreeSpaceRatio = "0x1p-2" }},
		{"flag injection Bucket", func(c *Config) { c.BucketOverride = "--evil" }},
		{"password in Bucket", func(c *Config) { c.BucketOverride = "http://admin:secret@host/b" }},
		{"userinfo in Bucket", func(c *Config) { c.BucketOverride = "http://admin@host/b" }},
		{"unparseable url in Bucket", func(c *Config) { c.BucketOverride = "http://host:bad%ZZport/b" }},
		{"unsupported ExtraFlag", func(c *Config) { c.ExtraFlags = []string{"--eval=bad"} }},
		{"ExtraFlag no-agent=false", func(c *Config) { c.ExtraFlags = []string{"--no-agent=false"} }},
		{"ExtraFlag writeback", func(c *Config) { c.ExtraFlags = []string{"--writeback"} }},
		{"ExtraFlag upload-delay", func(c *Config) { c.ExtraFlags = []string{"--upload-delay=1m"} }},
		{"ExtraFlag upload-hours", func(c *Config) { c.ExtraFlags = []string{"--upload-hours=0-6"} }},
		{"ExtraFlag backup-meta", func(c *Config) { c.ExtraFlags = []string{"--backup-meta=1m"} }},
		{"ExtraFlag cache-mode 0777", func(c *Config) { c.ExtraFlags = []string{"--cache-mode=0777"} }},
		{"ExtraFlag heartbeat 0s", func(c *Config) { c.ExtraFlags = []string{"--heartbeat=0s"} }},
		{"ExtraFlag negative prefetch", func(c *Config) { c.ExtraFlags = []string{"--prefetch=-1"} }},
		{"ExtraFlag non-int buffer-size", func(c *Config) { c.ExtraFlags = []string{"--buffer-size=300M"} }},
		{"ExtraFlag overriding jm-direct", func(c *Config) { c.ExtraFlags = []string{"--jm-direct=false"} }},
		{"ExtraFlag overriding read-only", func(c *Config) { c.ExtraFlags = []string{"--read-only"} }},
		{"ExtraFlag shell meta", func(c *Config) { c.ExtraFlags = []string{"--prefetch=8;rm"} }},
		{"ExtraFlag missing value", func(c *Config) { c.ExtraFlags = []string{"--prefetch"} }},
		{"ExtraFlag positional", func(c *Config) { c.ExtraFlags = []string{"positional"} }},
		{"ExtraFlag url password", func(c *Config) { c.ExtraFlags = []string{"--subdir=http://u:p@h/x"} }},
		{"ExtraFlag path-prefixed url password", func(c *Config) { c.ExtraFlags = []string{"--subdir=a/http://u:p@h"} }},
		{"ExtraFlag second url password", func(c *Config) { c.ExtraFlags = []string{"--subdir=http://a/http://u:p@h"} }},
	}
	for _, tc := range badCases {
		c := dirCfg
		c.Args = slices.Clone(dirCfg.Args)
		c.ExtraFlags = slices.Clone(dirCfg.ExtraFlags)
		tc.mod(&c)
		if _, err := buildArgs(c); err == nil {
			t.Errorf("%s: expected buildArgs error, got nil", tc.name)
		}
	}

	// StartDirect rejects missing Bin and secret env vars (H3), and appends AWS credential chain defaults (M2) + clones Env (L1).
	if _, err := StartDirect(dirCfg); err == nil {
		t.Fatal("StartDirect with empty Bin should fail")
	}
	for _, badEnv := range []string{
		"META_PASSWORD=pw-secret",
		"REDIS_PASSWORD=x",
		"AWS_SESSION_TOKEN=tok",
		"AWS_EC2_METADATA_DISABLED=false",
		"MY_URL=http://u:p%ZZ@h",
	} {
		envLeak := fakeConfig("direct-check-secrets", nil)
		envLeak.Env = append(slices.Clone(envLeak.Env), badEnv)
		if _, err := StartDirect(envLeak); err == nil {
			t.Fatalf("StartDirect with %q in Env should fail", badEnv)
		}
	}

	callerEnv := []string{"JM_ENGINEHOST_FAKE=direct-check-secrets", "PATH=" + os.Getenv("PATH")}
	liveCfg := fakeConfig("direct-check-secrets", nil)
	liveCfg.Args = []string{"jm-engine", "redis://nas.local:6379/1"}
	liveCfg.Env = callerEnv
	liveCfg.SocketBase = shortTestSocketBase(t)
	liveCfg.MetaPassword = "pw-secret"
	liveCfg.ObjectKey = ObjectKey{AccessKey: "ak-secret", SecretKey: "sk-secret"}
	liveCfg.CacheDir = t.TempDir()
	liveCfg.CacheSizeMB = 128
	liveCfg.BucketOverride = "http://minio.local:9000/b"
	liveCfg.NoReadCompaction = true
	ds, err := StartDirect(liveCfg)
	if err != nil {
		t.Fatalf("StartDirect: %v", err)
	}
	t.Cleanup(func() { ds.Stop() })
	callerEnv[0] = "JM_ENGINEHOST_FAKE=mutated"
	if ds.cfg.Env[0] != "JM_ENGINEHOST_FAKE=direct-check-secrets" {
		t.Fatalf("StartDirect did not clone Env: %v", ds.cfg.Env)
	}
	for _, wantEnv := range []string{"AWS_SHARED_CREDENTIALS_FILE=/dev/null", "AWS_CONFIG_FILE=/dev/null", "AWS_EC2_METADATA_DISABLED=true"} {
		if !slices.Contains(ds.cfg.Env, wantEnv) {
			t.Fatalf("StartDirect Env missing %q: %v", wantEnv, ds.cfg.Env)
		}
	}
	if !ds.cfg.Direct || !slices.Contains(ds.cfg.Args, "--jm-direct") {
		t.Fatalf("StartDirect cfg not direct: %+v", ds.cfg)
	}
	waitReady(t, ds, 10*time.Second)

	// M1: HelloReply.ReadOnly & direct ops mismatches must refuse with ErrRefused.
	for _, tc := range []struct {
		name     string
		mode     string
		readOnly bool
	}{
		{"RO expected but helper RW", "direct-rw", true},
		{"RW expected but helper RO", "direct-ro", false},
		{"RW expected but helper lacks write ops", "ok", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rcfg := fakeConfig(tc.mode, nil)
			rcfg.SocketBase = shortTestSocketBase(t)
			rcfg.ReadOnly = tc.readOnly
			rs, err := StartDirect(rcfg)
			if err != nil {
				t.Fatalf("StartDirect: %v", err)
			}
			defer rs.Stop()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := rs.WaitReady(ctx); !errors.Is(err, ErrRefused) {
				t.Fatalf("%s: WaitReady = %v, want ErrRefused", tc.name, err)
			}
		})
	}
}

func TestStartDirectRWSlowStopHonorsStopBound(t *testing.T) {
	// H4: writable direct helper whose OpShutdown fails must receive SIGTERM and
	// NOT be SIGKILLed at 2s (failedShutdownGrace).
	cfg := fakeConfig("direct-slow-term", nil)
	cfg.SocketBase = shortTestSocketBase(t)
	cfg.StopBound = 6 * time.Second
	cfg.PingInterval = time.Hour
	ds, err := StartDirect(cfg)
	if err != nil {
		t.Fatalf("StartDirect: %v", err)
	}
	st := waitReady(t, ds, 10*time.Second)
	how, took := ds.Stop()
	if how != "term" {
		t.Fatalf("stopped by %q (took %s), want term", how, took)
	}
	if took < 2100*time.Millisecond {
		t.Fatalf("direct RW helper was killed too early (%s < 2.1s); failedShutdownGrace leaked into RW path", took)
	}
	waitGone(t, st.PID, 2*time.Second)
}

func TestSupervisorOnEpochChangeCancel(t *testing.T) {
	rec := &recorder{}
	cfg := fakeConfig("ok", rec.add)
	cfg.SocketBase = shortTestSocketBase(t)
	s := New(cfg)
	t.Cleanup(func() { s.Stop() })

	// Nil callback returns an idempotent no-op cancel.
	nilCancel := s.OnEpochChangeCancel(nil)
	nilCancel()
	nilCancel()

	var mu sync.Mutex
	var gotAll, gotCancelled []uint64
	notifyCh := make(chan uint64, 16)

	cancelAll := s.OnEpochChangeCancel(func(ep uint64) {
		// Verify s.mu is NOT held during callbacks by calling Status and Client.
		st := s.Status()
		cl := s.Client()
		if ep != 0 && (st.State != StateReady || cl == nil || st.Epoch != ep) {
			t.Errorf("ready callback ep=%d saw state=%s epoch=%d clientNil=%v", ep, st.State, st.Epoch, cl == nil)
		}
		if ep == 0 && (st.State == StateReady || cl != nil) {
			t.Errorf("retire callback ep=0 saw state=%s clientNil=%v", st.State, cl == nil)
		}
		mu.Lock()
		gotAll = append(gotAll, ep)
		mu.Unlock()
		notifyCh <- ep
	})
	defer cancelAll()

	cancelEarly := s.OnEpochChangeCancel(func(ep uint64) {
		mu.Lock()
		gotCancelled = append(gotCancelled, ep)
		mu.Unlock()
	})

	s.Start()
	first := waitReady(t, s, 10*time.Second)

	waitEpoch := func(wantZero bool) uint64 {
		t.Helper()
		select {
		case ep := <-notifyCh:
			if wantZero && ep != 0 {
				t.Fatalf("got epoch %d, want 0", ep)
			}
			if !wantZero && ep == 0 {
				t.Fatalf("got epoch 0, want non-zero")
			}
			return ep
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for epoch (wantZero=%v)", wantZero)
			return 0
		}
	}

	ep1 := waitEpoch(false)
	if ep1 != first.Epoch {
		t.Fatalf("first callback epoch %d != status epoch %d", ep1, first.Epoch)
	}

	// Cancel second watcher before crash; calling twice must be idempotent.
	cancelEarly()
	cancelEarly()

	// Kill first helper -> expect 0 (retire), then new non-zero epoch (restart).
	_ = syscall.Kill(first.PID, syscall.SIGKILL)
	waitEpoch(true)
	ep2 := waitEpoch(false)
	if ep2 == ep1 {
		t.Fatalf("restarted epoch %d == first epoch %d", ep2, ep1)
	}

	// Stop supervisor -> expect 0 (shutdown).
	s.Stop()
	waitEpoch(true)

	mu.Lock()
	defer mu.Unlock()
	wantAll := []uint64{ep1, 0, ep2, 0}
	if !slices.Equal(gotAll, wantAll) {
		t.Fatalf("watcher got %v, want %v", gotAll, wantAll)
	}
	wantCancelled := []uint64{ep1}
	if !slices.Equal(gotCancelled, wantCancelled) {
		t.Fatalf("cancelled watcher got %v, want %v", gotCancelled, wantCancelled)
	}
}
