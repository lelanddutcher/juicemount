package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// fakeRESPServer is a minimal in-process RESP2 server for Start/Stop wiring
// tests with zero external binary dependencies.
type fakeRESPServer struct {
	ln    net.Listener
	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
	once  sync.Once
}

func startFakeRESP(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeRESPServer{ln: ln, conns: make(map[net.Conn]struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer func() {
					s.mu.Lock()
					delete(s.conns, c)
					s.mu.Unlock()
					_ = c.Close()
				}()
				serveFakeRESPConn(c)
			}(conn)
		}
	}()
	t.Cleanup(func() {
		s.once.Do(func() {
			_ = s.ln.Close()
			s.mu.Lock()
			for c := range s.conns {
				_ = c.Close()
			}
			s.mu.Unlock()
		})
		s.wg.Wait()
	})
	return "redis://" + ln.Addr().String() + "/1"
}

func serveFakeRESPConn(c net.Conn) {
	r := bufio.NewReader(c)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HELLO":
			_, _ = io.WriteString(c, "-ERR unknown command 'HELLO'\r\n")
		case "PING":
			_, _ = io.WriteString(c, "+PONG\r\n")
		case "SELECT", "CLIENT", "AUTH", "QUIT":
			_, _ = io.WriteString(c, "+OK\r\n")
			if cmd == "QUIT" {
				return
			}
		case "GET":
			if len(args) >= 2 && args[1] == "setting" {
				body := `{"UUID":"11111111-1111-4111-8111-111111111111","BlockSize":4096}`
				_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(body), body)
			} else {
				_, _ = io.WriteString(c, "$-1\r\n")
			}
		case "SCAN":
			_, _ = io.WriteString(c, "*2\r\n$1\r\n0\r\n*0\r\n")
		case "HGETALL", "LRANGE", "MGET":
			_, _ = io.WriteString(c, "*0\r\n")
		case "SUBSCRIBE", "PSUBSCRIBE":
			_, _ = io.WriteString(c, "-ERR pubsub disabled in fake server\r\n")
		default:
			_, _ = io.WriteString(c, "$-1\r\n")
		}
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("bad resp array len %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("bad resp bulk hdr %q", hdr)
		}
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil || sz < 0 {
			return nil, fmt.Errorf("bad resp bulk len %q", hdr)
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestConfigNormalizeEnforcesFreeSpaceRatio(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		RedisURL: "redis://127.0.0.1:6379/1",
		DataDir:  dir,
		FUSEPath: filepath.Join(dir, "fuse"),
	}
	if err := cfg.Normalize(); err != nil {
		t.Fatalf("Normalize failed: %v", err)
	}
	if cfg.FreeSpaceRatio != "0.01" {
		t.Fatalf("FreeSpaceRatio = %q, want %q", cfg.FreeSpaceRatio, "0.01")
	}
	if cfg.DBPath != filepath.Join(dir, "metadata.db") {
		t.Fatalf("DBPath = %q, want %q", cfg.DBPath, filepath.Join(dir, "metadata.db"))
	}
	if cfg.BootSyncTimeout != DefaultBootSyncTimeout {
		t.Fatalf("BootSyncTimeout = %v, want %v", cfg.BootSyncTimeout, DefaultBootSyncTimeout)
	}
	if cfg.NFSListenAddr == "" {
		t.Fatal("NFSListenAddr not defaulted")
	}

	for _, bad := range []string{"-0.1", "1.0", "1.5", "not-a-float"} {
		badCfg := cfg
		badCfg.FreeSpaceRatio = bad
		if err := badCfg.Normalize(); err == nil {
			t.Errorf("Normalize accepted invalid FreeSpaceRatio %q", bad)
		}
	}

	rrCfg := cfg
	rrCfg.ReplacementRecovery = true
	rrCfg.SpoolEnabled = false
	if err := rrCfg.Normalize(); err == nil {
		t.Fatal("Normalize accepted ReplacementRecovery without SpoolEnabled")
	}
}

func TestNFSMountOptsCanonicalAndOverrides(t *testing.T) {
	t.Setenv("JM_NFS_ACREG", "")
	t.Setenv("JM_NFS_ACDIR", "")
	t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")

	opts := NFSMountOpts("11049", netprofile.ClassMedium, false)
	for _, want := range []string{
		"port=11049,mountport=11049",
		"hard,intr,timeo=400,retrans=2",
		"mutejukebox",
		"nonegnamecache",
		"nolocks,locallocks",
		"rsize=1048576,wsize=1048576,dsize=1048576",
		"readahead=2",
		"acregmin=1,acregmax=3,acdirmin=1,acdirmax=2",
		"vers=3,tcp",
	} {
		if !strings.Contains(opts, want) {
			t.Errorf("NFSMountOpts missing %q: %s", want, opts)
		}
	}
	for _, forbid := range []string{"acregmin=3600", "acregmax=3600", "readahead=16"} {
		if strings.Contains(opts, forbid) {
			t.Errorf("NFSMountOpts must not emit legacy %q: %s", forbid, opts)
		}
	}

	// Verify safe override & injection rejection.
	t.Setenv("JM_NFS_ACREG", "2,5")
	t.Setenv("JM_NFS_ACDIR", "1,4")
	over := NFSMountOpts("12049", netprofile.ClassSlow, true)
	if !strings.Contains(over, "acregmin=2,acregmax=5,acdirmin=1,acdirmax=4") {
		t.Fatalf("overrides not applied: %s", over)
	}

	t.Setenv("JM_NFS_ACREG", "5,1")
	t.Setenv("JM_NFS_ACDIR", "1,2,evil=1")
	rejected := NFSMountOpts("12049", netprofile.ClassFast, false)
	if strings.Contains(rejected, "evil=") || !strings.Contains(rejected, "acregmin=1,acregmax=3,acdirmin=1,acdirmax=2") {
		t.Fatalf("invalid env overrides were not rejected: %s", rejected)
	}
}

func TestStartStopWiringParity(t *testing.T) {
	wasOffline := pin.IsAutoOffline()
	t.Cleanup(func() { pin.SetAutoOffline(wasOffline, "test cleanup") })

	redisURL := startFakeRESP(t)
	dir := t.TempDir()
	fuseDir := filepath.Join(dir, "fuse")
	spoolDir := filepath.Join(dir, "spool")
	if err := os.MkdirAll(fuseDir, 0755); err != nil {
		t.Fatal(err)
	}

	var customRouteHit atomic.Bool
	var beforeBackendStopCalled atomic.Bool

	cfg := Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          filepath.Join(dir, "metadata.db"),
		MountPoint:      filepath.Join(dir, "mnt"),
		FUSEPath:        fuseDir,
		NFSListenAddr:   "127.0.0.1:0",
		MetricsAddr:     "127.0.0.1:0",
		SpoolEnabled:    true,
		SpoolDir:        spoolDir,
		SpoolMaxBytes:   4 << 20,
		NoFUSE:          true,
		SkipNFSMount:    true,
		ReconcileEvery:  5 * time.Second,
		BootSyncTimeout: 2 * time.Second,
	}

	rt, err := Start(context.Background(), cfg, Hooks{
		RegisterHTTP: func(routes map[string]http.HandlerFunc, _ *Runtime) {
			routes["/parity-probe"] = func(w http.ResponseWriter, _ *http.Request) {
				customRouteHit.Store(true)
				w.WriteHeader(http.StatusOK)
			}
		},
		BeforeBackendStop: func() {
			beforeBackendStopCalled.Store(true)
		},
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		_ = rt.Stop(context.Background())
	}()

	if rt.Config().FreeSpaceRatio != "0.01" {
		t.Fatalf("runtime FreeSpaceRatio = %q, want 0.01", rt.Config().FreeSpaceRatio)
	}
	if rt.Reachability() == nil {
		t.Fatal("Reachability not wired")
	}
	if rt.NetWatcher() == nil {
		t.Fatal("NetWatcher not wired")
	}
	if rt.Monitor() == nil {
		t.Fatal("HealthMonitor not wired")
	}
	if rt.Redis() == nil {
		t.Fatal("Redis reconciler not wired")
	}
	if rt.CacheSession() == nil {
		t.Fatal("CacheSession not wired")
	}
	if rt.Spool() == nil || rt.Drainer() == nil {
		t.Fatal("Spool/Drainer not wired when SpoolEnabled=true")
	}
	if !rt.Server().IsRunning() || rt.Handler() == nil {
		t.Fatal("NFS server/handler not running")
	}

	// Verify HTTP /metrics, /health, /spool, and RegisterHTTP hook route.
	baseURL := "http://" + rt.MetricsAddr()
	resp, err := http.Get(baseURL + "/parity-probe")
	if err != nil {
		t.Fatalf("GET /parity-probe: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !customRouteHit.Load() {
		t.Fatalf("custom route status=%d hit=%v", resp.StatusCode, customRouteHit.Load())
	}

	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	var metricsBody map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&metricsBody); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode /metrics: %v", err)
	}
	_ = resp.Body.Close()
	if _, ok := metricsBody["network"]; !ok {
		t.Fatalf("/metrics missing network provider snapshot: %v", metricsBody)
	}

	resp, err = http.Get(baseURL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	var healthBody map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&healthBody); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode /health: %v", err)
	}
	_ = resp.Body.Close()
	if _, ok := healthBody["components"]; !ok {
		t.Fatalf("/health missing components snapshot: %v", healthBody)
	}

	// Clean ordered Stop + idempotent second Stop.
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if !beforeBackendStopCalled.Load() {
		t.Fatal("BeforeBackendStop hook was not invoked")
	}
	if rt.Server().IsRunning() {
		t.Fatal("NFS server still running after Stop")
	}
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop was not idempotent: %v", err)
	}
}

func TestStartFailureUnwindsCleanly(t *testing.T) {
	wasOffline := pin.IsAutoOffline()
	t.Cleanup(func() { pin.SetAutoOffline(wasOffline, "test cleanup") })

	redisURL := startFakeRESP(t)
	dir := t.TempDir()

	// 1. Missing external FUSE mount path fails prepareFUSE and unwinds spool + store.
	rt, err := Start(context.Background(), Config{
		RedisURL:      redisURL,
		DataDir:       dir,
		DBPath:        filepath.Join(dir, "fail-fuse.db"),
		FUSEPath:      filepath.Join(dir, "does-not-exist"),
		NFSListenAddr: "127.0.0.1:0",
		SpoolEnabled:  true,
		SpoolDir:      filepath.Join(dir, "spool-fuse"),
		SpoolMaxBytes: 4 << 20,
		NoFUSE:        true,
		SkipNFSMount:  true,
	}, Hooks{})
	if err == nil || rt != nil {
		t.Fatalf("expected failure for missing FUSE path, got rt=%v err=%v", rt, err)
	}
	// Store must have been closed cleanly so reopening works immediately.
	s, err := OpenCheckedStore(filepath.Join(dir, "fail-fuse.db"))
	if err != nil {
		t.Fatalf("reopen store after failed startup: %v", err)
	}
	_ = s.Close()

	// 2. Bad listener address fails startListener after bootSync and unwinds cleanly.
	fuseDir := filepath.Join(dir, "fuse-ok")
	if err := os.MkdirAll(fuseDir, 0755); err != nil {
		t.Fatal(err)
	}
	rt, err = Start(context.Background(), Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          filepath.Join(dir, "fail-listen.db"),
		FUSEPath:        fuseDir,
		NFSListenAddr:   "127.0.0.1:99999",
		SpoolEnabled:    true,
		SpoolDir:        filepath.Join(dir, "spool-listen"),
		SpoolMaxBytes:   4 << 20,
		NoFUSE:          true,
		SkipNFSMount:    true,
		BootSyncTimeout: 2 * time.Second,
	}, Hooks{})
	if err == nil || rt != nil {
		t.Fatalf("expected failure for invalid listen addr, got rt=%v err=%v", rt, err)
	}
	s, err = OpenCheckedStore(filepath.Join(dir, "fail-listen.db"))
	if err != nil {
		t.Fatalf("reopen store after listener failure: %v", err)
	}
	_ = s.Close()
}
