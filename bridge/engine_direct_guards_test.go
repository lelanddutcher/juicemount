//go:build !serviceclient

package main

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/juicefsbin"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

const volumeInUse = "error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted"

// testVolume is the volume description that Start gives the direct helper.
func testVolume(cfg ServerConfig, cacheDir string) func() health.FUSEConfig {
	return func() health.FUSEConfig {
		return volumeFUSEConfig(cfg, cacheDir, "", savedPinnedBytes(cfg.DBPath), nil)
	}
}

// idleDirectHelper publishes an (unlaunchable, so idle) direct helper and its
// config as a soft stop leaves them, and restores the globals afterwards.
func idleDirectHelper(t *testing.T, cfg ServerConfig) *enginehost.Supervisor {
	t.Helper()
	sup := enginehost.New(enginehost.Config{Bin: "/nonexistent/juicefs", SocketBase: t.TempDir()})
	sup.Start()
	_, reuse, _ := resolveStartEngineConfigs(cfg, enginehost.LevelDirect)
	globalMu.Lock()
	oldSup, oldCfg := globalDirectEngine, globalDirectConfig
	globalDirectEngine, globalDirectConfig = sup, &reuse
	globalMu.Unlock()
	t.Cleanup(func() {
		stopEngineShadow()
		sup.Stop() // also when the test itself dropped the published helper
		globalMu.Lock()
		globalDirectEngine, globalDirectConfig = oldSup, oldCfg
		globalMu.Unlock()
	})
	return sup
}

// Write verification for a mount, under direct, rests on the helper's
// readiness: there is no FUSE path or mount identity to ask.
func TestNFSWriteProbeAdmitsDirectHelperWithoutFUSE(t *testing.T) {
	generation := armedNFSProbeTestGeneration(t)
	session := &cache.Session{}
	owner := &bridgeCacheOwner{session: session}
	sup := idleDirectHelper(t, ServerConfig{RedisURL: "redis://127.0.0.1:6379/1"})
	globalMu.Lock()
	oldOwner, oldPath := globalCacheOwner, globalFUSEPath
	globalCacheOwner, globalFUSEPath = owner, ""
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalCacheOwner, globalFUSEPath = oldOwner, oldPath
		globalMu.Unlock()
	})
	deps := productionNFSWriteProbeAdmissionDeps()
	deps.offline = func() bool { return false }
	deps.remote = func(*cache.Session) (uint64, bool) { return 4, true }

	if st := sup.Status().State; st == enginehost.StateReady {
		t.Fatalf("fixture helper is ready (%v)", st)
	}
	if _, ok := deps.capture(generation); ok {
		t.Fatal("write verification admitted while the direct helper is not ready")
	}
	ready := false
	deps.direct = func(*enginehost.Supervisor) bool { return ready }
	if _, ok := deps.capture(generation); ok {
		t.Fatal("admitted on a helper that reports not ready")
	}
	ready = true
	adm, ok := deps.capture(generation)
	if !ok || adm.direct != sup || adm.fusePath != "" {
		t.Fatalf("a ready direct helper was not admitted: %+v ok=%v", adm, ok)
	}
	if !deps.stillCurrent(generation, adm) {
		t.Fatal("admission did not stay current while the helper stayed ready")
	}
	ready = false
	if deps.stillCurrent(generation, adm) {
		t.Fatal("admission stayed current after the helper stopped being ready")
	}
	// No helper and no FUSE path is still no backing at all.
	globalMu.Lock()
	globalDirectEngine = nil
	globalMu.Unlock()
	ready = true
	if _, ok := deps.capture(generation); ok {
		t.Fatal("admitted with neither a FUSE path nor a direct helper")
	}
}

// A direct helper kept by a soft stop is reused only by the same configuration
// at the same level. Anything else is refused before any FUSE mount could share
// its cache folder, or a second helper its sockets.
func TestEngineDirectRestartRefusedUnlessSameConfig(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Setenv("JM_ENGINE", "")
	base := ServerConfig{FUSEPath: "/retained", DBPath: filepath.Join(t.TempDir(), "metadata.db"), RedisURL: "redis://fixture.invalid:6379/1", CacheSize: "100", SpoolEnable: true}
	direct := base
	direct.EngineLevel = "direct"
	idleDirectHelper(t, direct)
	start := func(mutate func(*ServerConfig)) string {
		cfg := direct
		mutate(&cfg)
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "start", Strings: []string{string(raw)}}).Text
	}
	for name, mutate := range map[string]func(*ServerConfig){
		"changed RedisURL":  func(c *ServerConfig) { c.RedisURL = "redis://other.invalid:6379/1" },
		"changed CacheSize": func(c *ServerConfig) { c.CacheSize = "200" },
		"changed bucket":    func(c *ServerConfig) { c.BucketOverride = "http://other.invalid:9000/b" },
		"fuse level":        func(c *ServerConfig) { c.EngineLevel = "fuse" },
		"unset level":       func(c *ServerConfig) { c.EngineLevel = "" },
		"reads level":       func(c *ServerConfig) { c.EngineLevel = "reads" },
	} {
		if got := start(mutate); got != volumeInUse {
			t.Fatalf("%s: got %q, want the reuse refusal", name, got)
		}
	}
	// JM_ENGINE=fuse with no configured level reaches the same refusal.
	t.Setenv("JM_ENGINE", "fuse")
	if got := start(func(c *ServerConfig) { c.EngineLevel = "" }); got != volumeInUse {
		t.Fatalf("JM_ENGINE=fuse: got %q, want the reuse refusal", got)
	}
	globalMu.Lock()
	kept := globalDirectEngine != nil && globalDirectConfig != nil
	globalMu.Unlock()
	if !kept {
		t.Fatal("a refused restart dropped the retained helper")
	}
}

// A start that fails after it launched the direct helper keeps no helper: it
// would hold the Link proxy ports and cache folder the failed start releases.
func TestEngineDirectFailedStartStopsFreshHelper(t *testing.T) {
	realHome, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home directory")
	}
	home, err := os.MkdirTemp(realHome, "jm-")
	if err != nil {
		t.Skip("cannot make a home beside the real one")
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("JM_APP_ISOLATION", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Setenv("JM_ENGINE", "direct")
	t.Setenv("JM_DEBUG_META_ADDR", "")
	t.Setenv("JM_CACHE_DIR", filepath.Join(root, "cache"))
	t.Setenv("JM_QL_PREWARM", "0")
	pin.SetOffline(false)
	t.Cleanup(func() {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.SetOfflinePersistPath("")
		stopEngineShadow()
	})
	bin, _ := fakeDirectBin(t)
	t.Cleanup(juicefsbin.SetForTest(bin))
	// A spool folder that is a file: the start fails well after the helper runs.
	spoolPath := filepath.Join(root, "spool")
	if err := os.WriteFile(spoolPath, []byte("blocked"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JM_SPOOL_DIR", spoolPath)
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := free.Addr().String()
	_ = free.Close()
	raw, err := json.Marshal(ServerConfig{
		RedisURL: "redis://127.0.0.1:1/0", DBPath: filepath.Join(root, "metadata.db"), SpoolEnable: true,
		ListenAddr: listenAddr, MetricsAddr: "127.0.0.1:0", LogLevel: "error",
	})
	if err != nil {
		t.Fatal(err)
	}
	got := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "start", Strings: []string{string(raw)}}).Text
	if !strings.HasPrefix(got, "error: ") || !strings.Contains(got, "spool") {
		t.Fatalf("start = %q, want the spool failure", got)
	}
	globalMu.Lock()
	left, leftCfg := globalDirectEngine, globalDirectConfig
	globalMu.Unlock()
	if left != nil || leftCfg != nil {
		t.Fatalf("a failed start retained the direct helper: %v %v", left, leftCfg)
	}
}

// A negative cache size counts as none, as a FUSE mount treats it: the helper
// gets the default size, not a flag that it refuses.
func TestEngineDirectNegativeCacheSizeStartsWithDefault(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	wasUser, wasAuto := pin.IsUserOffline(), pin.IsAutoOffline()
	oldReach := engineReach.Swap(nil)
	t.Cleanup(func() {
		pin.SetOffline(wasUser)
		pin.SetAutoOffline(wasAuto, "")
		engineReach.Store(oldReach)
		stopEngineShadow()
	})
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	bin, argsFile := fakeDirectBin(t)
	cfg := ServerConfig{JuiceFSBin: bin, RedisURL: "redis://127.0.0.1:6379/1", CacheSize: "-100", DBPath: filepath.Join(t.TempDir(), "metadata.db")}
	globalMu.Lock()
	fresh, err := startEngineDirectLocked(cfg, "", testVolume(cfg, ""), cfg)
	globalMu.Unlock()
	if err != nil || !fresh {
		t.Fatalf("start with cache -100 = %v, %v", fresh, err)
	}
	var args string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if b, _ := os.ReadFile(argsFile); len(b) > 0 {
			args = string(b)
			break
		}
	}
	if !strings.Contains(args, "--jm-direct") || strings.Contains(args, "-100") {
		t.Fatalf("helper argv:\n%s", args)
	}
}

// Without a mount only the spool can make a new file: a start without it says so.
func TestDirectNeedsTheWriteSpool(t *testing.T) {
	t.Setenv("JM_SPOOL_ENABLE", "")
	cfg := ServerConfig{EngineLevel: "direct"}
	if _, err := admitEngineLevel(cfg, false); err == nil || !strings.Contains(err.Error(), "write spool") {
		t.Fatalf("direct without the spool = %v, want a refusal that names it", err)
	}
	cfg.SpoolEnable = true
	if _, err := admitEngineLevel(cfg, false); err != nil {
		t.Fatalf("direct with the spool = %v", err)
	}
}
