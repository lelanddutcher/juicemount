package serve

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestResolveEngineLevel(t *testing.T) {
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
	for _, bad := range []string{"direct", "bogus"} {
		if got := resolveEngineLevel(Config{EngineLevel: bad}); got != enginehost.LevelFUSE {
			t.Fatalf("%q = %v, want fuse", bad, got)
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
