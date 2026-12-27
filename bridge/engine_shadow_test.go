//go:build !serviceclient

package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestEngineLevelConfigWinsOverEnvironment(t *testing.T) {
	engineLevel := func(cfg ServerConfig) enginehost.Level {
		t.Helper()
		level, err := engineLevel(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return level
	}
	t.Setenv("JM_ENGINE", "")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelFUSE {
		t.Fatalf("unset: %v", got)
	}
	t.Setenv("JM_ENGINE", "shadow")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelShadow {
		t.Fatalf("environment shadow: %v", got)
	}
	if got := engineLevel(ServerConfig{EngineLevel: "fuse"}); got != enginehost.LevelFUSE {
		t.Fatalf("config fuse over environment shadow: %v", got)
	}
	t.Setenv("JM_ENGINE", "reads")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelReads {
		t.Fatalf("environment reads: %v", got)
	}
	t.Setenv("JM_ENGINE", "control")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelControl {
		t.Fatalf("environment control: %v", got)
	}
	t.Setenv("JM_ENGINE", "meta")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelMeta {
		t.Fatalf("environment meta: %v", got)
	}
	t.Setenv("JM_ENGINE", "writes")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelWrites {
		t.Fatalf("environment writes: %v", got)
	}
	t.Setenv("JM_ENGINE", "direct")
	if got := engineLevel(ServerConfig{}); got != enginehost.LevelDirect {
		t.Fatalf("environment direct: %v", got)
	}
	if got := engineLevel(ServerConfig{EngineLevel: "direct"}); got != enginehost.LevelDirect {
		t.Fatalf("config direct: %v", got)
	}
	if got := engineLevel(ServerConfig{EngineLevel: "fuse"}); got != enginehost.LevelFUSE {
		t.Fatalf("config fuse over environment direct: %v", got)
	}
}

// Unset (and reads/control), the shadow supervisor starts nothing and the config encodes as before.
func TestEngineShadowOffByDefault(t *testing.T) {
	for _, lvl := range []string{"", "fuse", "reads", "control"} {
		t.Setenv("JM_ENGINE", lvl)
		globalMu.Lock()
		startEngineShadowLocked(ServerConfig{JuiceFSBin: "/nonexistent/juicefs"}, "")
		started := globalEngine != nil
		globalMu.Unlock()
		if started {
			stopEngineShadow()
			t.Fatalf("level %q started a separate shadow helper", lvl)
		}
	}
	t.Setenv("JM_ENGINE", "")
	b, err := json.Marshal(ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "engine_level") {
		t.Fatalf("an unset level changes the config encoding: %s", b)
	}
}

func TestPrepareEngineDoorClosesCleanly(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	door := prepareEngineDoor(ServerConfig{})
	if door == nil {
		t.Fatal("prepareEngineDoor returned nil")
	}
	door.Close()
}

func TestEngineSocketBaseOutsideTempDirAndWithinSunPath(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	base, err := engineSocketBase(ServerConfig{})
	if err != nil {
		t.Fatalf("engineSocketBase: %v", err)
	}
	if isInTempDir(base) {
		t.Fatalf("production socket base %q is inside os.TempDir() %q", base, os.TempDir())
	}
	if got := len(base) + enginehost.SocketLeafMaxLen; got > 103 {
		t.Fatalf("production socket path length %d exceeds Darwin 103-byte limit (%q)", got, base)
	}

	// Overly long DBPath falls back to a compact non-temp state directory <= 103 bytes.
	longDB := filepath.Join("/", strings.Repeat("a", 95), "metadata.db")
	compact, err := engineSocketBase(ServerConfig{DBPath: longDB})
	if err != nil {
		t.Fatalf("engineSocketBase(long DBPath): %v", err)
	}
	if isInTempDir(compact) {
		t.Fatalf("compact socket base %q is inside os.TempDir()", compact)
	}
	if got := len(compact) + enginehost.SocketLeafMaxLen; got > 103 {
		t.Fatalf("compact socket path length %d exceeds 103 bytes (%q)", got, compact)
	}
}

func TestEngineSocketBaseAppIsolation(t *testing.T) {
	root := controlIsolationFixture(t)
	base, err := engineSocketBase(ServerConfig{})
	if err != nil {
		t.Fatalf("engineSocketBase under AppIsolation: %v", err)
	}
	if !isWithinDir(base, root) {
		t.Fatalf("isolated socket base %q is outside isolation root %q", base, root)
	}
	if got := len(base) + enginehost.SocketLeafMaxLen; got > 103 {
		t.Fatalf("isolated socket path length %d exceeds 103 bytes (%q)", got, base)
	}

	// Malformed AppIsolation must fail closed rather than falling back to HOME or /tmp.
	t.Setenv("JM_APP_ISOLATION", "1")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	if got, err := engineSocketBase(ServerConfig{}); err == nil {
		t.Fatalf("malformed AppIsolation succeeded with %q, want error", got)
	}
}

func TestEngineHelperAllowedReflectsOfflineAndReachability(t *testing.T) {
	wasUser := pin.IsUserOffline()
	wasAuto := pin.IsAutoOffline()
	oldReach := engineReach.Swap(nil)
	t.Cleanup(func() {
		pin.SetOffline(wasUser)
		pin.SetAutoOffline(wasAuto, "")
		engineReach.Store(oldReach)
	})

	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	if !engineHelperAllowed() {
		t.Fatal("expected allowed when online with no reachability monitor")
	}

	pin.SetOffline(true)
	if engineHelperAllowed() {
		t.Fatal("expected disallowed when user-offline")
	}
	pin.SetOffline(false)

	pin.SetAutoOffline(true, "test unreachable")
	if engineHelperAllowed() {
		t.Fatal("expected disallowed when auto-offline")
	}
	pin.SetAutoOffline(false, "")

	r := health.NewReachability("127.0.0.1:1")
	r.SeedUnreachable()
	engineReach.Store(r)
	if engineHelperAllowed() {
		t.Fatal("expected disallowed when reachability monitor reports unreachable")
	}
}

func TestNewServerBlockPinnerRoutes1105ThroughHybridEngine(t *testing.T) {
	dir := t.TempDir()
	store, err := metadata.Open(filepath.Join(dir, "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	fuseDir := filepath.Join(dir, "fuse")
	if err := os.MkdirAll(fuseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hybrid := jmnfs.NewHybridEngine(jmnfs.NewFUSEEngine(fuseDir), nil, jmnfs.WithControlOverDoor(true))
	defer hybrid.Close()

	srv := jmnfs.NewServerWithOptions(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: fuseDir}, store, jmnfs.WithEngine(hybrid))
	if _, ok := srv.Handler().Engine().(*jmnfs.HybridEngine); !ok {
		t.Fatalf("server engine = %T, want *nfs.HybridEngine", srv.Handler().Engine())
	}
	pinner := newServerBlockPinner(srv)
	if pinner == nil {
		t.Fatal("newServerBlockPinner returned nil")
	}
	// With no mounted .control file and no live door, Start exercises HybridEngine -> FUSEEngine fallback
	// (distinct from ErrBlockPinUnsupported returned by a nil-engine pinner).
	if err := pinner.Start(42, 2); err == nil || errors.Is(err, pin.ErrBlockPinUnsupported) {
		t.Fatalf("pinner.Start(42, 2) = %v, want underlying FUSE control error (proving HybridEngine routing)", err)
	}
}

func TestBridgeReuseAndShadowDoorMutualExclusion(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Setenv("JM_ENGINE", "")

	base := ServerConfig{FUSEPath: "/retained", DBPath: filepath.Join(t.TempDir(), "metadata.db"), RedisURL: "redis://fixture.invalid:6379/1"}
	manager := health.NewFUSEManager(health.FUSEConfig{MountPoint: base.FUSEPath, RedisURL: base.RedisURL, JuiceFSBin: "/unused"})
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: t.TempDir()})
	defer door.Close()

	globalMu.Lock()
	oldManager, oldConfig, oldPath, oldDoor, oldEngine := globalFUSE, globalFUSEConfig, globalFUSEPath, globalEngineDoor, globalEngine
	globalFUSE, globalFUSEPath = manager, base.FUSEPath
	globalMu.Unlock()
	t.Cleanup(func() {
		stopEngineShadow()
		globalMu.Lock()
		globalFUSE, globalFUSEConfig, globalFUSEPath, globalEngineDoor, globalEngine = oldManager, oldConfig, oldPath, oldDoor, oldEngine
		globalMu.Unlock()
	})

	startReq := func(level string) string {
		cfg := base
		cfg.EngineLevel = level
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "start", Strings: []string{string(raw)}}).Text
	}

	// 1. Retained reads mount (Door active) refuses restart as shadow or fuse.
	readsCfg := base
	readsCfg.EngineLevel = "reads"
	globalMu.Lock()
	globalFUSEConfig = &readsCfg
	globalEngineDoor = door
	globalMu.Unlock()
	for _, next := range []string{"shadow", "fuse"} {
		if got := startReq(next); got != "error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted" {
			t.Fatalf("reads -> %s: got %q, want reuse refusal", next, got)
		}
	}
	// reads -> control passes the config/door check and proceeds to CanReuse (which rejects fake manager without receipt).
	if got := startReq("control"); got != "error: the current volume is not ready to restart; saved settings remain pending" {
		t.Fatalf("reads -> control: got %q, want CanReuse check (allowed reuse compatibility)", got)
	}

	// 2. Retained fuse/shadow mount (no Door) refuses restart as reads or control.
	fuseCfg := base
	fuseCfg.EngineLevel = ""
	globalMu.Lock()
	globalFUSEConfig = &fuseCfg
	globalEngineDoor = nil
	globalMu.Unlock()
	for _, next := range []string{"reads", "control"} {
		if got := startReq(next); got != "error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted" {
			t.Fatalf("fuse/shadow -> %s: got %q, want reuse refusal", next, got)
		}
	}

	// A retained FUSE-backed volume is never taken over by direct: a restart as
	// direct is refused (no stale mount is stopped), as is any other change.
	for _, retained := range []string{"", "reads", "writes"} {
		keep := base
		keep.EngineLevel = retained
		globalMu.Lock()
		globalFUSEConfig = &keep
		globalEngineDoor = nil
		if retained != "" {
			globalEngineDoor = door
		}
		globalMu.Unlock()
		if got := startReq("direct"); got != "error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted" {
			t.Fatalf("%q -> direct: got %q, want reuse refusal", retained, got)
		}
	}
	globalMu.Lock()
	globalFUSEConfig = &fuseCfg
	globalEngineDoor = nil
	globalMu.Unlock()

	// 3. startEngineShadowLocked refuses to run when Door is active and stops stale shadow off-lock on transition.
	sup := enginehost.New(enginehost.Config{Bin: "/nonexistent/juicefs", SocketBase: t.TempDir()})
	sup.Start()
	globalMu.Lock()
	globalEngine = sup
	globalEngineDoor = door
	startEngineShadowLocked(ServerConfig{EngineLevel: "shadow"}, "")
	stillRunning := globalEngine != nil
	globalMu.Unlock()
	if stillRunning {
		t.Fatal("startEngineShadowLocked kept shadow supervisor alive while Door was active")
	}

	sup2 := enginehost.New(enginehost.Config{Bin: "/nonexistent/juicefs", SocketBase: t.TempDir()})
	sup2.Start()
	globalMu.Lock()
	globalEngine = sup2
	globalEngineDoor = nil
	startEngineShadowLocked(ServerConfig{EngineLevel: "fuse"}, "")
	stillRunning = globalEngine != nil
	globalMu.Unlock()
	if stillRunning {
		t.Fatal("startEngineShadowLocked kept shadow supervisor alive when level switched to fuse")
	}
}

func TestPersistableAndRecoveryConfigInvariantUnderReadsAndControl(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")

	base := ServerConfig{
		FUSEPath:    "/tmp/jm-recovery-fuse",
		DBPath:      filepath.Join(t.TempDir(), "metadata.db"),
		RedisURL:    "redis://127.0.0.1:6379/1",
		MetricsAddr: "127.0.0.1:0",
		ListenAddr:  "127.0.0.1:0",
		LogFile:     filepath.Join(t.TempDir(), "missing", "dir", "recovery.log"),
		EngineLevel: "",
	}
	basePersist := persistableServerConfig(base)
	baseDigest, err := servingConfigDigest(base)
	if err != nil {
		t.Fatal(err)
	}
	levelOf := func(cfg ServerConfig) enginehost.Level {
		level, err := engineLevel(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return level
	}

	for _, tc := range []struct {
		level        string
		wantDoor     bool
		wantReuseLvl string
	}{
		{"", false, ""},
		{"fuse", false, ""},
		{"shadow", false, ""},
		{"reads", true, "reads"},
		{"control", true, "reads"},
		{"meta", true, "reads"},
		{"writes", true, "reads"},
		{"direct", false, "direct"}, // no Door; the reuse key still tells it apart
	} {
		cfg := base
		cfg.EngineLevel = tc.level
		reqCfg, reuseCfg, doorReq := resolveStartEngineConfigs(cfg, levelOf(cfg))
		if doorReq != tc.wantDoor || reuseCfg.EngineLevel != tc.wantReuseLvl {
			t.Fatalf("level %q: doorReq=%v reuseLvl=%q, want (%v, %q)", tc.level, doorReq, reuseCfg.EngineLevel, tc.wantDoor, tc.wantReuseLvl)
		}
		if tc.level == "direct" {
			// Recovery after a crash must come back at direct, and the owner
			// must know that it mounts nothing: the saved request says so.
			if digest, err := servingConfigDigest(reqCfg); reqCfg.EngineLevel != "direct" || err != nil || digest == baseDigest {
				t.Fatalf("direct is not in the saved request: %+v (err %v)", reqCfg, err)
			}
			continue
		}
		if reqCfg.EngineLevel != "" || persistableServerConfig(reqCfg) != basePersist {
			t.Fatalf("level %q shifted persistableServerConfig(requestedConfig): %+v", tc.level, reqCfg)
		}
		digest, err := servingConfigDigest(reqCfg)
		if err != nil || digest != baseDigest {
			t.Fatalf("level %q shifted servingConfigDigest: %q vs %q (err=%v)", tc.level, digest, baseDigest, err)
		}
	}

	// Verify launchd crash recovery under JM_ENGINE=reads/control does not reject
	// the saved servingDesiredRecord with "recovery requested configuration changed".
	for _, envLvl := range []string{"reads", "control", "meta", "writes", "direct"} {
		t.Setenv("JM_ENGINE", envLvl)
		reqCfg, _, _ := resolveStartEngineConfigs(base, levelOf(base))
		rec := servingDesiredRecord{
			Revision: 1,
			Config:   persistableServerConfig(reqCfg),
		}
		err := startServingRecoverySerialized(rec)
		if err == nil || strings.Contains(err.Error(), "recovery requested configuration changed") {
			t.Fatalf("JM_ENGINE=%s launchd recovery rejected saved record: %v", envLvl, err)
		}
	}
}

func TestEngineHybridOptionsPerLevel(t *testing.T) {
	// Each level up to writes hands the hybrid engine all three door options; the
	// app builds its engine from this list, so a level that dropped one would
	// silently keep that traffic on FUSE.
	for _, lvl := range []enginehost.Level{enginehost.LevelReads, enginehost.LevelControl, enginehost.LevelMeta, enginehost.LevelWrites} {
		if got := len(engineHybridOptions(lvl)); got != 3 {
			t.Fatalf("level %v: %d options, want 3", lvl, got)
		}
	}
	dir := t.TempDir()
	hybrid := jmnfs.NewHybridEngine(jmnfs.NewFUSEEngine(dir), nil, engineHybridOptions(enginehost.LevelMeta)...)
	defer hybrid.Close()
	if c := hybrid.Caps(); c.SupportsMetaRPC || !c.UsesFUSE {
		t.Fatalf("hybrid with no door: caps %+v, want FUSE and no meta RPC", c)
	}
}

// fakeDirectBin is a stand-in juicefs: a jm-engine launch records its argv and
// stays alive; any other call exits.
func fakeDirectBin(t *testing.T) (bin, argsFile string) {
	t.Helper()
	dir := t.TempDir()
	bin, argsFile = filepath.Join(dir, "juicefs"), filepath.Join(dir, "args")
	script := "#!/bin/sh\n[ \"$1\" = jm-engine ] || exit 0\nprintf '%s\\n' \"$@\" > '" + argsFile + ".part' && mv '" + argsFile + ".part' '" + argsFile + "'\nexec sleep 60\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin, argsFile
}

func TestEngineDirectHelperGlobalsLifecycle(t *testing.T) {
	t.Setenv("JM_APP_ISOLATION", "")
	t.Setenv("JM_APP_ISOLATION_ROOT", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Setenv("JM_ENGINE", "")
	wasUser, wasAuto := pin.IsUserOffline(), pin.IsAutoOffline()
	oldReach := engineReach.Swap(nil)
	t.Cleanup(func() {
		pin.SetOffline(wasUser)
		pin.SetAutoOffline(wasAuto, "")
		engineReach.Store(oldReach)
	})
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	bin, argsFile := fakeDirectBin(t)
	cfg := ServerConfig{JuiceFSBin: bin, RedisURL: "redis://127.0.0.1:6379/1", DBPath: filepath.Join(t.TempDir(), "metadata.db"), EngineLevel: "direct"}
	t.Cleanup(stopEngineShadow)

	globalMu.Lock()
	fresh, err := startEngineDirectLocked(cfg, "", testVolume(cfg, t.TempDir()), cfg)
	first := globalDirectEngine
	freshAgain, reused := startEngineDirectLocked(cfg, "", testVolume(cfg, ""), cfg)
	same := globalDirectEngine == first
	globalMu.Unlock()
	if err != nil || reused != nil || first == nil || !same || !fresh || freshAgain {
		t.Fatalf("start = %v, reuse = %v, supervisor %v (reused %v, fresh %v/%v)", err, reused, first, same, fresh, freshAgain)
	}
	if globalFUSE != nil || globalEngine != nil || globalEngineDoor != nil {
		t.Fatal("direct started FUSE-side parts")
	}
	var args string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if b, err := os.ReadFile(argsFile); err == nil && len(b) > 0 {
			args = string(b)
			break
		}
	}
	if !strings.Contains(args, "--jm-direct") || strings.Contains(args, "--read-only") || !strings.Contains(args, "--no-bgjob") || !strings.Contains(args, "--max-deletes=0") {
		t.Fatalf("helper argv is not the read-write direct launch with the mount's settings:\n%s", args)
	}

	// A start at any other level stops the stale helper and forgets it.
	globalMu.Lock()
	startEngineShadowWithLevelLocked(cfg, enginehost.LevelFUSE, "")
	left := globalDirectEngine
	globalMu.Unlock()
	if left != nil || first.Status().State != enginehost.StateStopped {
		t.Fatalf("stale direct helper kept: global=%v state=%v", left, first.Status().State)
	}

	// Shadow start with a direct helper left over: the helper goes, no shadow starts.
	globalMu.Lock()
	if _, err := startEngineDirectLocked(cfg, "", testVolume(cfg, ""), cfg); err != nil {
		globalMu.Unlock()
		t.Fatal(err)
	}
	second := globalDirectEngine
	startEngineShadowWithLevelLocked(cfg, enginehost.LevelShadow, "")
	gotDirect, gotShadow := globalDirectEngine, globalEngine
	globalMu.Unlock()
	if gotDirect != nil || second.Status().State != enginehost.StateStopped || gotShadow == nil {
		t.Fatalf("direct -> shadow: direct=%v (%v) shadow=%v", gotDirect, second.Status().State, gotShadow)
	}

	// Full shutdown stops whatever helpers run.
	globalMu.Lock()
	if _, err := startEngineDirectLocked(cfg, "", testVolume(cfg, ""), cfg); err != nil {
		globalMu.Unlock()
		t.Fatal(err)
	}
	third := globalDirectEngine
	globalMu.Unlock()
	stopEngineShadow()
	globalMu.Lock()
	gotDirect, gotShadow = globalDirectEngine, globalEngine
	globalMu.Unlock()
	if gotDirect != nil || gotShadow != nil || third.Status().State != enginehost.StateStopped {
		t.Fatalf("after stopEngineShadow: direct=%v shadow=%v state=%v", gotDirect, gotShadow, third.Status().State)
	}
}
