package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

func TestEngineLevelConfigWinsOverEnvironment(t *testing.T) {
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
	t.Setenv("JM_ENGINE", "")
	for _, bad := range []string{"meta", "writes", "direct", "nonsense"} {
		if got := engineLevel(ServerConfig{EngineLevel: bad}); got != enginehost.LevelFUSE {
			t.Fatalf("%q: %v, want fuse", bad, got)
		}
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
