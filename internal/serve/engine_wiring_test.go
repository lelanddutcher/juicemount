package serve

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestResolveEngineLevel(t *testing.T) {
	resolveEngineLevel := func(c Config) enginehost.Level {
		level, err := resolveEngineLevel(c)
		if err != nil {
			t.Fatalf("resolveEngineLevel(%q): %v", c.EngineLevel, err)
		}
		return level
	}
	t.Setenv("JM_ENGINE", "")
	if got := resolveEngineLevel(Config{}); got != enginehost.LevelFUSE {
		t.Fatalf("default = %v, want fuse", got)
	}
	if got := resolveEngineLevel(Config{EngineShadow: true}); got != enginehost.LevelShadow {
		t.Fatalf("EngineShadow=true = %v, want shadow", got)
	}
	t.Setenv("JM_ENGINE", "reads")
	if got := resolveEngineLevel(Config{}); got != enginehost.LevelReads {
		t.Fatalf("JM_ENGINE=reads = %v, want reads", got)
	}
	if got := resolveEngineLevel(Config{EngineLevel: "control"}); got != enginehost.LevelControl {
		t.Fatalf("Config.EngineLevel=control over env = %v, want control", got)
	}
	if got := resolveEngineLevel(Config{EngineLevel: "fuse"}); got != enginehost.LevelFUSE {
		t.Fatalf("Config.EngineLevel=fuse over env = %v, want fuse", got)
	}
	if got := resolveEngineLevel(Config{EngineLevel: "meta"}); got != enginehost.LevelMeta {
		t.Fatalf("Config.EngineLevel=meta = %v, want meta", got)
	}
	if got := resolveEngineLevel(Config{EngineLevel: "writes"}); got != enginehost.LevelWrites {
		t.Fatalf("Config.EngineLevel=writes = %v, want writes", got)
	}
	if got := resolveEngineLevel(Config{EngineLevel: "direct"}); got != enginehost.LevelDirect {
		t.Fatalf("Config.EngineLevel=direct = %v, want direct", got)
	}
	t.Setenv("JM_ENGINE", "direct")
	if got := resolveEngineLevel(Config{}); got != enginehost.LevelDirect {
		t.Fatalf("JM_ENGINE=direct = %v, want direct", got)
	}
	t.Setenv("JM_ENGINE", "")
}

// An unknown level stops the start with a reason. It never becomes fuse.
func TestUnknownEngineLevelRefusesStart(t *testing.T) {
	for _, env := range []bool{false, true} {
		t.Setenv("JM_ENGINE", "")
		cfg := Config{RedisURL: "redis://127.0.0.1:6379/1", DataDir: t.TempDir(), FUSEPath: "/x", EngineLevel: "bogus"}
		if env {
			t.Setenv("JM_ENGINE", "bogus")
			cfg.EngineLevel = ""
		}
		rt, err := Start(context.Background(), cfg, Hooks{})
		if err == nil || rt != nil || !strings.Contains(err.Error(), `unknown engine level "bogus"`) {
			t.Fatalf("env %v: Start = %v, %v; want a refusal that names the level", env, rt, err)
		}
	}
}

func TestEngineSocketBaseBounds(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	base, err := EngineSocketBase("", "")
	if err != nil {
		t.Fatalf("EngineSocketBase: %v", err)
	}
	if IsInTempDir(base) {
		t.Fatalf("EngineSocketBase %q is inside os.TempDir() %q", base, os.TempDir())
	}
	if got := len(base) + enginehost.SocketLeafMaxLen; got > enginehost.MaxSocketPath {
		t.Fatalf("socket path len %d exceeds %d (%q)", got, enginehost.MaxSocketPath, base)
	}

	// Long DBPath falls back to a compact non-temp dir within MaxSocketPath.
	longDB := filepath.Join("/", strings.Repeat("a", 95), "metadata.db")
	compact, err := EngineSocketBase(longDB, "")
	if err != nil {
		t.Fatalf("EngineSocketBase(long): %v", err)
	}
	if IsInTempDir(compact) || len(compact)+enginehost.SocketLeafMaxLen > enginehost.MaxSocketPath {
		t.Fatalf("invalid compact socket base %q", compact)
	}
}

// /health names the level beside the components, never as one of them: scripts
// accept a server only when every component says "ok".
func checkHealthNamesLevel(t *testing.T, level string) {
	t.Helper()
	srv := metrics.NewServer("127.0.0.1:0", metrics.Default())
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	res, err := http.Get("http://" + srv.Addr() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var h struct {
		EngineLevel string            `json:"engine_level"`
		Components  map[string]string `json:"components"`
	}
	if err := json.NewDecoder(res.Body).Decode(&h); err != nil {
		t.Fatal(err)
	}
	if level == "" {
		level = "fuse"
	}
	if _, bad := h.Components["engine_level"]; bad || h.EngineLevel != level || len(h.Components) == 0 {
		t.Fatalf("level %q: /health says level %q, components %v", level, h.EngineLevel, h.Components)
	}
}

func TestStartStopEngineWiringLevels(t *testing.T) {
	t.Setenv("JM_FUSE_IDENTITY_GATE", "0")
	t.Setenv("JM_CACHE_DIR", "")
	t.Setenv("JM_ENGINE", "")
	redisURL := startFakeRESP(t)

	for _, tc := range []struct {
		level      string
		wantHybrid bool
	}{
		{level: "", wantHybrid: false},
		{level: "fuse", wantHybrid: false},
		{level: "reads", wantHybrid: true},
		{level: "control", wantHybrid: true},
		{level: "meta", wantHybrid: true},
		{level: "writes", wantHybrid: true},
	} {
		t.Run("level_"+tc.level, func(t *testing.T) {
			dir := t.TempDir()
			fuseDir := filepath.Join(dir, "fuse")
			if err := os.MkdirAll(fuseDir, 0o755); err != nil {
				t.Fatal(err)
			}
			rt, err := Start(context.Background(), Config{
				RedisURL:        redisURL,
				DataDir:         dir,
				DBPath:          filepath.Join(dir, "metadata.db"),
				MountPoint:      filepath.Join(dir, "mnt"),
				FUSEPath:        fuseDir,
				NFSListenAddr:   "127.0.0.1:0",
				NoFUSE:          true,
				SkipNFSMount:    true,
				EngineLevel:     tc.level,
				BootSyncTimeout: 2 * time.Second,
			}, Hooks{})
			if err != nil {
				t.Fatalf("Start(%q): %v", tc.level, err)
			}
			checkHealthNamesLevel(t, tc.level)
			eng := rt.Handler().Engine()
			_, isHybrid := eng.(*jmnfs.HybridEngine)
			_, isFUSE := eng.(*jmnfs.FUSEEngine)
			if tc.wantHybrid && !isHybrid {
				t.Fatalf("level %q: engine = %T, want *nfs.HybridEngine", tc.level, eng)
			}
			if !tc.wantHybrid && !isFUSE {
				t.Fatalf("level %q: engine = %T, want *nfs.FUSEEngine", tc.level, eng)
			}
			if rt.engineShadow != nil {
				t.Fatalf("level %q unexpectedly started shadow supervisor", tc.level)
			}
			if err := rt.Stop(context.Background()); err != nil {
				t.Fatalf("Stop(%q): %v", tc.level, err)
			}
			assertSingletonsClean(t)
		})
	}
}

func TestStartShadowHelperAppIsolationFailClosed(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "1")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	r := &Runtime{
		cfg: Config{
			JuiceFSBin: "/nonexistent/juicefs",
			RedisURL:   "redis://127.0.0.1:6379/1",
			DataDir:    t.TempDir(),
		},
		engineLevel: enginehost.LevelShadow,
	}
	r.startShadowHelper()
	if r.engineShadow != nil {
		enginehost.StopShadow(r.engineShadow)
		t.Fatal("startShadowHelper bypassed AppIsolation check and started shadow supervisor")
	}
}

func TestNormalizeFUSEPathOnlyOptionalForDirect(t *testing.T) {
	t.Setenv("JM_ENGINE", "")
	base := Config{RedisURL: "redis://127.0.0.1:6379/1", DataDir: t.TempDir()}
	for _, level := range []string{"", "fuse", "writes"} {
		c := base
		c.EngineLevel = level
		if err := c.Normalize(); err == nil {
			t.Fatalf("level %q without FUSEPath normalized", level)
		}
	}
	c := base
	c.EngineLevel = "direct"
	if err := c.Normalize(); err != nil {
		t.Fatalf("direct without FUSEPath: %v", err)
	}
	t.Setenv("JM_ENGINE", "direct")
	c = base
	if err := c.Normalize(); err != nil {
		t.Fatalf("JM_ENGINE=direct without FUSEPath: %v", err)
	}
}

// fakeDirectBin is a stand-in juicefs that records its argv and stays alive.
func fakeDirectBin(t *testing.T) (bin, argsFile string) {
	t.Helper()
	dir := t.TempDir()
	bin, argsFile = filepath.Join(dir, "juicefs"), filepath.Join(dir, "args")
	// Only the helper launch (jm-engine) stays alive; other calls (--version) exit.
	script := "#!/bin/sh\n[ \"$1\" = jm-engine ] || exit 0\nprintf '%s\\n' \"$@\" > '" + argsFile + "'\nexec sleep 60\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin, argsFile
}

// LevelDirect starts the standalone helper, never a FUSE manager, serves the
// handler and drainer over a DirectEngine, and tears all of it down on Stop.
func TestStartStopDirectLevelWiring(t *testing.T) {
	t.Setenv("JM_FUSE_IDENTITY_GATE", "0")
	t.Setenv("JM_CACHE_DIR", "")
	t.Setenv("JM_ENGINE", "")
	t.Setenv("JM_APP_ISOLATION", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	redisURL := startFakeRESP(t)
	bin, argsFile := fakeDirectBin(t)
	dir := t.TempDir()
	rt, err := Start(context.Background(), Config{
		RedisURL:        redisURL,
		DataDir:         dir,
		DBPath:          filepath.Join(dir, "metadata.db"),
		MountPoint:      filepath.Join(dir, "mnt"),
		FUSEPath:        filepath.Join(dir, "must-not-touch", "fuse"),
		NFSListenAddr:   "127.0.0.1:0",
		JuiceFSBin:      bin,
		SkipNFSMount:    true,
		SpoolEnabled:    true,
		SpoolDir:        filepath.Join(dir, "spool"),
		EngineLevel:     "direct",
		BootSyncTimeout: 2 * time.Second,
	}, Hooks{})
	if err != nil {
		t.Fatalf("Start(direct): %v", err)
	}
	if rt.FUSEManager() != nil || rt.engineDoor != nil || rt.engineShadow != nil {
		t.Fatalf("direct level built FUSE-side parts: mgr=%v door=%v shadow=%v", rt.FUSEManager(), rt.engineDoor, rt.engineShadow)
	}
	if rt.directSup == nil || rt.directEng == nil {
		t.Fatal("direct level did not start the helper supervisor and DirectEngine")
	}
	if got := rt.Handler().Engine(); got != jmnfs.Engine(rt.directEng) {
		t.Fatalf("handler engine = %T, want the DirectEngine", got)
	}
	if rt.Config().FUSEPath != "" {
		t.Fatalf("FUSEPath = %q, want it cleared", rt.Config().FUSEPath)
	}
	if _, err := os.Stat(filepath.Join(dir, "must-not-touch")); !os.IsNotExist(err) {
		t.Fatalf("the FUSE path was touched: %v", err)
	}
	if rt.Drainer() == nil {
		t.Fatal("no drainer")
	}
	var args string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(argsFile); err == nil && len(b) > 0 {
			args = string(b)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(args, "--jm-direct") || strings.Contains(args, "--read-only") || !strings.Contains(args, "--no-bgjob") {
		t.Fatalf("helper argv is not the read-write direct launch with the mount's settings:\n%s", args)
	}
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if st := rt.directSup.Status().State; st != enginehost.StateStopped {
		t.Fatalf("helper state after Stop = %v, want stopped", st)
	}
	if _, err := rt.directEng.Identity(context.Background()); err == nil {
		t.Fatal("DirectEngine still answers after Stop")
	}
	assertSingletonsClean(t)
}

// A cache size of zero or less leaves juicefs its default, as a mount does; it
// never reaches the helper as a negative flag value.
func TestDirectHelperConfigCacheSize(t *testing.T) {
	for size, want := range map[string]string{"-100": "", "": "", "4096": "4096"} {
		v := health.FUSEConfig{JuiceFSBin: "/x/juicefs", RedisURL: "redis://mac:pw@127.0.0.1:6379/1",
			CacheDir: "/does-not-exist-" + strings.Repeat("x", 300), CacheSize: size, FreeSpaceRatio: "0.01"} // an unmeasurable disk: the size is used as it is
		cfg := DirectHelperConfig(func() health.FUSEConfig { return v }, t.TempDir(), "", nil)
		if cfg.MetaPassword != "pw" || strings.Contains(strings.Join(cfg.Args, " "), "pw") {
			t.Fatalf("the password is not in the start message only: %v", cfg.Args)
		}
		args, err := enginehost.DirectArgs(cfg)
		if err != nil {
			t.Fatalf("cache %q: %v", size, err)
		}
		got := ""
		if i := slices.Index(args, "--cache-size"); i >= 0 {
			got = args[i+1]
		}
		if got != want {
			t.Fatalf("cache %q reached the helper as %q, want %q", size, got, want)
		}
	}
}

func shortSocketBase(t *testing.T) string {
	t.Helper()
	base, err := os.MkdirTemp("/tmp", "jmh-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	return base
}

// A direct start clears whatever FUSE identity an earlier runtime in this
// process left (a plain directory now), instead of failing the gate on it.
func TestDirectStartClearsStaleFUSEIdentity(t *testing.T) {
	t.Setenv("JM_FUSE_IDENTITY_GATE", "")
	t.Setenv("JM_CACHE_DIR", "")
	t.Setenv("JM_ENGINE", "")
	t.Setenv("JM_APP_ISOLATION", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	pin.SetFUSEIdentityPath(t.TempDir()) // a plain directory, not a mount
	if pin.FUSEIdentityOK() {
		t.Skip("the identity gate is off in this environment")
	}
	redisURL := startFakeRESP(t)
	bin, _ := fakeDirectBin(t)
	dir := t.TempDir()
	rt, err := Start(context.Background(), Config{
		RedisURL: redisURL, DataDir: dir, DBPath: filepath.Join(dir, "metadata.db"),
		MountPoint: filepath.Join(dir, "mnt"), NFSListenAddr: "127.0.0.1:0", JuiceFSBin: bin,
		SkipNFSMount: true, EngineLevel: "direct", BootSyncTimeout: 2 * time.Second,
	}, Hooks{})
	if err != nil {
		t.Fatalf("Start(direct): %v", err)
	}
	defer func() { _ = rt.Stop(context.Background()) }()
	if ok, reason := pin.FUSEIdentityState(); !ok {
		t.Fatalf("a stale FUSE identity path poisons the direct runtime: %q", reason)
	}
}
