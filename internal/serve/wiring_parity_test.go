package serve

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/controlport"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/lelanddutcher/juicemount/nfs"
)

const fakeVolumeSettingJSON = `{"UUID":"11111111-1111-4111-8111-111111111111","BlockSize":4096}`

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
		case "EVAL":
			// cache.ReadVolumeBinding evaluates a bounded Lua script over KEYS[1]="setting".
			_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(fakeVolumeSettingJSON), fakeVolumeSettingJSON)
		case "GET":
			if len(args) >= 2 && args[1] == "setting" {
				_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(fakeVolumeSettingJSON), fakeVolumeSettingJSON)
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

func assertSingletonsClean(t *testing.T) {
	t.Helper()
	if pin.IsAutoOffline() {
		t.Fatal("pin.IsAutoOffline() remained true after teardown")
	}
	prevGate, hadGate := os.LookupEnv("JM_FUSE_IDENTITY_GATE")
	_ = os.Unsetenv("JM_FUSE_IDENTITY_GATE")
	ok, reason := pin.FUSEIdentityState()
	if hadGate {
		_ = os.Setenv("JM_FUSE_IDENTITY_GATE", prevGate)
	}
	if !ok || reason != "gate unconfigured" {
		t.Fatalf("FUSEIdentityState() = (%v, %q), want (true, %q)", ok, reason, "gate unconfigured")
	}
	if _, ok := pin.BlockCacheBytes(); ok {
		t.Fatal("pin.BlockCacheBytes() still had an active metrics addr after teardown")
	}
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

	for _, good := range []string{"0", "0.01", "0.05", "0.99"} {
		goodCfg := cfg
		goodCfg.FreeSpaceRatio = good
		if err := goodCfg.Normalize(); err != nil {
			t.Errorf("Normalize rejected valid FreeSpaceRatio %q: %v", good, err)
		}
	}

	for _, bad := range []string{
		"NaN", "-NaN", "Inf", "+Inf", "-0", "+0.01", "0.0_1", "0x1p-4",
		"1e-2", ".5", "0.", "1.0", "1.5", "-0.1", " 0.01", "not-a-float",
	} {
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

func TestFUSEConfigIgnoresJMCacheDir(t *testing.T) {
	t.Setenv("JM_CACHE_DIR", "/tmp/cache/11111111-1111-4111-8111-111111111111")
	cfg := Config{
		RedisURL:       "redis://127.0.0.1:6379/1",
		DataDir:        t.TempDir(),
		FUSEPath:       "/tmp/fuse",
		FreeSpaceRatio: DefaultFreeSpaceRatio,
	}
	fc := buildFUSEConfig(cfg, "/usr/local/bin/juicefs", "127.0.0.1:6379")
	if fc.CacheDir != "" {
		t.Fatalf("FUSEConfig.CacheDir = %q, must not inherit JM_CACHE_DIR per-UUID path", fc.CacheDir)
	}
	if fc.FreeSpaceRatio != "0.01" {
		t.Fatalf("FUSEConfig.FreeSpaceRatio = %q, want 0.01", fc.FreeSpaceRatio)
	}

	cfg.DBPath = "/data/metadata.db"
	if got := buildFUSEConfig(cfg, "/usr/local/bin/juicefs", "127.0.0.1:6379").ServerGone; got != "/data/server-gone" {
		t.Fatalf("the mount looks for %q when the server is gone", got)
	}

	cfg.FUSECacheDir = "/var/jfscache"
	fc = buildFUSEConfig(cfg, "/usr/local/bin/juicefs", "127.0.0.1:6379")
	if fc.CacheDir != "/var/jfscache" {
		t.Fatalf("explicit FUSECacheDir = %q, want /var/jfscache", fc.CacheDir)
	}
}

func TestNFSMountOptsCanonicalAndOverrides(t *testing.T) {
	t.Setenv("JM_NFS_ACREG", "")
	t.Setenv("JM_NFS_ACDIR", "")
	t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")

	opts := NFSMountOpts("11049")
	for _, want := range []string{
		"port=11049,mountport=11049",
		"hard,intr,timeo=400,retrans=2",
		"mutejukebox",
		"nonegnamecache",
		"nonegnamecache,nordirplus,locallocks",
		"rsize=1048576,wsize=", // write_size_test.go
		"dsize=1048576",
		"readahead=2",
		"acregmin=1,acregmax=3,acdirmin=1,acdirmax=2",
		"vers=3,tcp",
	} {
		if !strings.Contains(opts, want) {
			t.Errorf("NFSMountOpts missing %q: %s", want, opts)
		}
	}
	for _, forbid := range []string{"acregmin=3600", "acregmax=3600", "readahead=16", "nolocks"} {
		if strings.Contains(opts, forbid) {
			t.Errorf("NFSMountOpts must not emit legacy %q: %s", forbid, opts)
		}
	}

	t.Setenv("JM_NFS_ACREG", "2,5")
	t.Setenv("JM_NFS_ACDIR", "1,4")
	over := NFSMountOpts("12049")
	if !strings.Contains(over, "acregmin=2,acregmax=5,acdirmin=1,acdirmax=4") {
		t.Fatalf("overrides not applied: %s", over)
	}

	t.Setenv("JM_NFS_ACREG", "5,1")
	t.Setenv("JM_NFS_ACDIR", "1,2,evil=1")
	rejected := NFSMountOpts("12049")
	if strings.Contains(rejected, "evil=") || !strings.Contains(rejected, "acregmin=1,acregmax=3,acdirmin=1,acdirmax=2") {
		t.Fatalf("invalid env overrides were not rejected: %s", rejected)
	}
}

func TestStartStopWiringParity(t *testing.T) {
	// Temp dir is not a mounted FUSE filesystem; disable the statfs gate so
	// synchronous boot RecoverIfSafe can verify online recovery immediately.
	t.Setenv("JM_FUSE_IDENTITY_GATE", "0")
	t.Setenv("JM_CACHE_DIR", "")

	fuseMetricsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "juicefs_blockcache_bytes 4096\n")
	}))
	defer fuseMetricsSrv.Close()
	fuseMetricsAddr := strings.TrimPrefix(fuseMetricsSrv.URL, "http://")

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
		FUSEMetricsAddr: fuseMetricsAddr,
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
	if rt.CacheSession() == nil || !rt.CacheSession().Qualified() {
		t.Fatal("CacheSession not qualified on happy path")
	}
	// M1: synchronous RecoverIfSafe must clear autoOffline before Start returns.
	if pin.IsOffline() || pin.IsAutoOffline() {
		t.Fatalf("expected online immediately after Start (offline=%v autoOffline=%v)", pin.IsOffline(), pin.IsAutoOffline())
	}
	// M2: block cache metrics addr must be wired to pin scraper.
	if gotBytes, ok := pin.BlockCacheBytes(); !ok || gotBytes != 4096 {
		t.Fatalf("pin.BlockCacheBytes() = (%d, %v), want (4096, true)", gotBytes, ok)
	}
	if rt.Spool() == nil || rt.Drainer() == nil {
		t.Fatal("Spool/Drainer not wired when SpoolEnabled=true")
	}
	if !rt.Server().IsRunning() || rt.Handler() == nil {
		t.Fatal("NFS server/handler not running")
	}

	// Verify HTTP /metrics, /health, and RegisterHTTP hook route.
	baseURL := "http://" + rt.MetricsAddr()
	resp, err := http.Get(baseURL + "/parity-probe")
	if err != nil {
		t.Fatalf("GET /parity-probe: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || customRouteHit.Load() {
		t.Fatalf("a route nobody decided about answered %d without the token", resp.StatusCode)
	}
	resp, err = controlport.Client(2 * time.Second).Get(baseURL + "/parity-probe")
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
	assertSingletonsClean(t)
}

func TestStartAutoEnablesSpoolOnUnfinishedRows(t *testing.T) {
	t.Setenv("JM_FUSE_IDENTITY_GATE", "0")
	redisURL := startFakeRESP(t)

	for _, tc := range []struct {
		name string
		seed func(t *testing.T, store *metadata.Store, spoolDir string)
	}{
		{
			name: "unfinished_spool_entries",
			seed: func(t *testing.T, store *metadata.Store, spoolDir string) {
				file := filepath.Join(spoolDir, "undrained.bin")
				if err := os.WriteFile(file, []byte("payload"), 0600); err != nil {
					t.Fatal(err)
				}
				ms := metadata.NewSpoolStore(store.DB())
				id, err := ms.Insert("clip.mov", file)
				if err != nil {
					t.Fatal(err)
				}
				if err := ms.MarkReady(id, 7, nil); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "pending_symlinks",
			seed: func(t *testing.T, store *metadata.Store, _ string) {
				if _, err := store.DB().Exec(`INSERT INTO pending_symlinks(link_path, target, created_at) VALUES ('link.mov', 'clip.mov', 1)`); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "metadata.db")
			fuseDir := filepath.Join(dir, "fuse")
			spoolDir := filepath.Join(dir, "spool")
			if err := os.MkdirAll(fuseDir, 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(spoolDir, 0755); err != nil {
				t.Fatal(err)
			}
			store, err := OpenCheckedStore(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			tc.seed(t, store, spoolDir)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}

			t.Setenv("JM_SPOOL_DIR", spoolDir)
			rt, err := Start(context.Background(), Config{
				RedisURL:        redisURL,
				DataDir:         dir,
				DBPath:          dbPath,
				FUSEPath:        fuseDir,
				NFSListenAddr:   "127.0.0.1:0",
				SpoolEnabled:    false, // must auto-enable because unfinished rows exist
				SpoolMaxBytes:   4 << 20,
				NoFUSE:          true,
				SkipNFSMount:    true,
				BootSyncTimeout: 2 * time.Second,
			}, Hooks{})
			if err != nil {
				t.Fatalf("Start failed: %v", err)
			}
			if !rt.Config().SpoolEnabled || rt.Spool() == nil || rt.Drainer() == nil {
				_ = rt.Stop(context.Background())
				t.Fatalf("expected auto-enabled spool, got enabled=%v spool=%v drainer=%v",
					rt.Config().SpoolEnabled, rt.Spool() != nil, rt.Drainer() != nil)
			}
			if tc.name == "unfinished_spool_entries" {
				// The feed asks the spool before a teammate's rename takes a
				// name away. A save that still uploads keeps its name.
				writing, err := rt.Spool().OpenWrite("writing.mov")
				if err != nil {
					t.Fatal(err)
				}
				rename := func(from, to string, inode uint64) string {
					for _, name := range []string{from, to} {
						if _, err := rt.Store().InsertFromFeed(metadata.MakeEntry(name, false, 7, time.Now(), inode)); err != nil {
							t.Fatal(err)
						}
					}
					if e := rt.Store().LookupByInode(inode); e != nil {
						return e.Path
					}
					return ""
				}
				if at := rename("writing.mov", "other.mov", 12); at != "writing.mov" {
					t.Errorf("a save that uploads lost its name: the file is at %q", at)
				}
				_ = writing.Close()
				// The save without a checksum is set aside. Its name shows the
				// teammate's file and follows it. The save itself stays listed
				// under its own name, with its bytes.
				if at := rename("clip.mov", "renamed.mov", 11); at != "renamed.mov" {
					t.Errorf("the teammate's file is at %q", at)
				}
				saves, err := rt.Spool().FailedSaves()
				if err != nil || len(saves) != 1 || saves[0].Path != "clip.mov" || saves[0].Kind != nfs.FailedKept || saves[0].Size != 7 {
					t.Errorf("the set-aside save: %+v, %v", saves, err)
				}
				if b, err := os.ReadFile(filepath.Join(spoolDir, "undrained.bin")); err != nil || string(b) != "payload" {
					t.Errorf("its bytes: %q, %v", b, err)
				}
			}
			if err := rt.Stop(context.Background()); err != nil {
				t.Fatalf("Stop failed: %v", err)
			}
			assertSingletonsClean(t)
		})
	}
}

func TestStartFailureUnwindsCleanly(t *testing.T) {
	redisURL := startFakeRESP(t)
	dir := t.TempDir()

	// 1. Missing external FUSE mount path fails prepareFUSE and unwinds spool + store + singletons.
	rt, err := Start(context.Background(), Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          filepath.Join(dir, "fail-fuse.db"),
		FUSEPath:        filepath.Join(dir, "does-not-exist"),
		NFSListenAddr:   "127.0.0.1:0",
		FUSEMetricsAddr: "127.0.0.1:19568",
		SpoolEnabled:    true,
		SpoolDir:        filepath.Join(dir, "spool-fuse"),
		SpoolMaxBytes:   4 << 20,
		NoFUSE:          true,
		SkipNFSMount:    true,
	}, Hooks{})
	if err == nil || rt != nil {
		t.Fatalf("expected failure for missing FUSE path, got rt=%v err=%v", rt, err)
	}
	assertSingletonsClean(t)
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
	assertSingletonsClean(t)
	s, err = OpenCheckedStore(filepath.Join(dir, "fail-listen.db"))
	if err != nil {
		t.Fatalf("reopen store after listener failure: %v", err)
	}
	_ = s.Close()
}

func TestStartIncompleteCleanupRetainsRuntimeHandle(t *testing.T) {
	redisURL := startFakeRESP(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "retained.db")

	cfg := Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          dbPath,
		FUSEPath:        filepath.Join(dir, "missing-fuse"),
		NFSListenAddr:   "127.0.0.1:0",
		SpoolEnabled:    true,
		SpoolDir:        filepath.Join(dir, "spool"),
		SpoolMaxBytes:   4 << 20,
		NoFUSE:          true,
		SkipNFSMount:    true,
		BootSyncTimeout: 2 * time.Second,
	}
	if err := cfg.Normalize(); err != nil {
		t.Fatal(err)
	}

	var blockRollback atomic.Bool
	blockRollback.Store(true)
	r := &Runtime{
		cfg:        cfg,
		candidates: make(chan metadata.CacheCandidate, 16),
		rollbackFUSEHook: func() error {
			if blockRollback.Load() {
				return errors.New("FUSE child still mounted")
			}
			return nil
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	retained, err := startRuntime(ctx, r)
	if !errors.Is(err, ErrCleanupIncomplete) || retained == nil {
		t.Fatalf("expected (runtime, ErrCleanupIncomplete), got rt=%v err=%v", retained, err)
	}

	// While rollback is still blocked, retrying Stop keeps reporting ErrCleanupIncomplete.
	if err := retained.Stop(context.Background()); !errors.Is(err, ErrCleanupIncomplete) {
		t.Fatalf("expected ErrCleanupIncomplete while FUSE blocked, got %v", err)
	}

	// Once rollback clears, Stop completes and releases all retained dependencies.
	blockRollback.Store(false)
	if err := retained.Stop(context.Background()); err != nil {
		t.Fatalf("retained Stop failed after unblock: %v", err)
	}
	assertSingletonsClean(t)
	s, err := OpenCheckedStore(dbPath)
	if err != nil {
		t.Fatalf("reopen store after retained Stop: %v", err)
	}
	_ = s.Close()
}

func TestSequentialStartStopStartStop(t *testing.T) {
	t.Setenv("JM_FUSE_IDENTITY_GATE", "0")
	redisURL := startFakeRESP(t)
	dir := t.TempDir()
	fuseDir := filepath.Join(dir, "fuse")
	spoolDir := filepath.Join(dir, "spool")
	if err := os.MkdirAll(fuseDir, 0755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          filepath.Join(dir, "seq.db"),
		MountPoint:      filepath.Join(dir, "mnt"),
		FUSEPath:        fuseDir,
		NFSListenAddr:   "127.0.0.1:0",
		MetricsAddr:     "127.0.0.1:0",
		SpoolEnabled:    true,
		SpoolDir:        spoolDir,
		SpoolMaxBytes:   4 << 20,
		NoFUSE:          true,
		SkipNFSMount:    true,
		BootSyncTimeout: 2 * time.Second,
	}

	for cycle := 1; cycle <= 2; cycle++ {
		rt, err := Start(context.Background(), cfg, Hooks{})
		if err != nil {
			t.Fatalf("cycle %d Start failed: %v", cycle, err)
		}
		if !rt.CacheSession().Qualified() || pin.IsOffline() {
			_ = rt.Stop(context.Background())
			t.Fatalf("cycle %d not qualified/online after Start", cycle)
		}
		if err := rt.Stop(context.Background()); err != nil {
			t.Fatalf("cycle %d Stop failed: %v", cycle, err)
		}
		assertSingletonsClean(t)
	}
}
