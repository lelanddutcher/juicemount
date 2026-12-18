package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/serve"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// globalEngine is the engine helper of level shadow (engine-direct step 1),
// guarded by globalMu. It lives until a full shutdown, like the FUSE
// manager; a soft stop and start keeps it. If the app process dies, the
// helper's start pipe closes and it exits by itself.
var globalEngine *enginehost.Supervisor

// globalDirectEngine is the standalone engine-direct helper (LevelDirect, no
// macFUSE mount), guarded by globalMu. It outlives a soft stop and start like
// globalEngine, and stops on a full shutdown or when the level leaves direct.
var globalDirectEngine *enginehost.Supervisor

// globalDirectConfig is the start configuration globalDirectEngine was launched
// for (guarded by globalMu), compared like globalFUSEConfig: a restart with any
// other configuration, or at another level, is refused until a full shutdown.
var globalDirectConfig *ServerConfig

// globalEngineDoor is the step-2/3 engine door inside `juicefs mount`
// (guarded by globalMu), sharing globalFUSE's lifetime across soft stops.
var globalEngineDoor *enginehost.Door

// engineReach holds the active reachability monitor for lock-free reads from
// the supervisor's Allow gate (avoids taking globalMu on the supervisor loop).
var engineReach atomic.Pointer[health.Reachability]

// engineHelperAllowed reports whether the engine helper should be allowed to
// launch or respawn. When offline or when the backend is unreachable, returning
// false pauses the supervisor instead of looping in 30s backoff indefinitely.
func engineHelperAllowed() bool {
	if pin.IsOffline() {
		return false
	}
	if r := engineReach.Load(); r != nil && !r.Reachable() {
		return false
	}
	return true
}

func isWithinDir(path, dir string) bool {
	if path == "" || dir == "" {
		return false
	}
	cleanPath := filepath.Clean(path)
	cleanDir := filepath.Clean(dir)
	rel, err := filepath.Rel(cleanDir, cleanPath)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func isInTempDir(path string) bool { return serve.IsInTempDir(path) }

func engineSocketBase(cfg ServerConfig) (string, error) {
	return serve.EngineSocketBase(cfg.DBPath, "")
}

// engineLevel resolves the switch: the config (the app's hidden
// preference) wins over the JM_ENGINE environment. Anything it cannot use
// is today's behaviour.
func engineLevel(cfg ServerConfig) enginehost.Level {
	raw := cfg.EngineLevel
	if raw == "" {
		raw = os.Getenv("JM_ENGINE")
	}
	level, err := enginehost.ParseLevel(raw)
	if err != nil {
		jmlog.Warn("engine level ignored; no engine helper", "error", err.Error())
		return enginehost.LevelFUSE
	}
	return level
}

// engineHelperLogPath puts the helper's log beside the FUSE log.
func engineHelperLogPath(fuseLog string) string {
	dir := ""
	if fuseLog != "" {
		dir = filepath.Dir(fuseLog)
	} else if home, err := os.UserHomeDir(); err == nil {
		dir = filepath.Join(home, ".juicefs")
	}
	if dir == "" || os.MkdirAll(dir, 0o700) != nil {
		return ""
	}
	return filepath.Join(dir, "juicefs-engine.log")
}

// engineHybridOptions routes control (level control), metadata (level meta) and
// writes (level writes) over the door; each level includes the ones below it.
func engineHybridOptions(level enginehost.Level) []jmnfs.HybridEngineOption {
	return []jmnfs.HybridEngineOption{
		jmnfs.WithControlOverDoor(level >= enginehost.LevelControl),
		jmnfs.WithMetaOverDoor(level >= enginehost.LevelMeta),
		jmnfs.WithWritesOverDoor(level >= enginehost.LevelWrites),
	}
}

func resolveStartEngineConfigs(cfg ServerConfig, level enginehost.Level) (requestedConfig, fuseReuseConfig ServerConfig, doorRequired bool) {
	requestedConfig = cfg
	requestedConfig.EngineLevel = ""
	fuseReuseConfig = requestedConfig
	doorRequired = level >= enginehost.LevelReads && level != enginehost.LevelDirect
	switch {
	case level == enginehost.LevelDirect:
		// Never reused by a FUSE-backed session, and the other way round.
		fuseReuseConfig.EngineLevel = "direct"
	case doorRequired:
		fuseReuseConfig.EngineLevel = "reads"
	}
	return requestedConfig, fuseReuseConfig, doorRequired
}

// startEngineShadowLocked starts the helper once per serving lifetime when
// the level is shadow and no Door is active. If an existing shadow supervisor is
// running while the level is no longer shadow or a Door is active, it stops it
// cleanly off-lock. Caller holds globalMu.
func startEngineShadowLocked(cfg ServerConfig, fuseLog string) {
	startEngineShadowWithLevelLocked(cfg, engineLevel(cfg), fuseLog)
}

func startEngineShadowWithLevelLocked(cfg ServerConfig, level enginehost.Level, fuseLog string) {
	if globalDirectEngine != nil && level != enginehost.LevelDirect {
		stale := globalDirectEngine
		globalDirectEngine, globalDirectConfig = nil, nil
		globalMu.Unlock()
		enginehost.StopShadow(stale)
		globalMu.Lock()
	}
	if globalEngine != nil && (level != enginehost.LevelShadow || globalEngineDoor != nil) {
		stale := globalEngine
		globalEngine = nil
		engineReach.Store(nil)
		globalMu.Unlock()
		enginehost.StopShadow(stale)
		globalMu.Lock()
	}
	if globalEngineDoor != nil || level != enginehost.LevelShadow {
		return
	}
	engineReach.Store(globalReach)
	if globalEngine != nil {
		if globalReach != nil {
			sup := globalEngine
			globalReach.OnChange(func(reachable bool, _ string) {
				if reachable {
					sup.NotifyAllowed()
				}
			})
		}
		if engineHelperAllowed() {
			globalEngine.NotifyAllowed()
		}
		return
	}
	socketBase, err := engineSocketBase(cfg)
	if err != nil {
		jmlog.Warn("engine helper not started; socket directory unavailable", "error", err.Error())
		return
	}
	bin := cfg.JuiceFSBin
	if bin == "" {
		bin = health.ResolveJuiceFSBinary()
	}
	args, metaPassword := health.EngineHelperArgs(cfg.RedisURL, cfg.BucketOverride)
	globalEngine = enginehost.StartShadow(enginehost.Config{
		Bin: bin, Args: args, Env: health.EngineHelperEnvironment(),
		MetaPassword: metaPassword,
		ObjectKey:    enginehost.ObjectKey{AccessKey: cfg.ObjectAccessKey, SecretKey: cfg.ObjectSecretKey},
		SocketBase:   socketBase,
		LogPath:      engineHelperLogPath(fuseLog),
		Allow:        engineHelperAllowed,
	})
	if globalReach != nil {
		sup := globalEngine
		globalReach.OnChange(func(reachable bool, _ string) {
			if reachable {
				sup.NotifyAllowed()
			}
		})
	}
}

// startEngineDirectLocked starts the standalone helper (no FUSE mount) unless
// one already runs from an earlier soft stop (the caller has checked reuse
// against globalDirectConfig). fresh reports a launch by this call. Caller
// holds globalMu.
func startEngineDirectLocked(cfg ServerConfig, fuseLog, cacheDir string, reuse ServerConfig) (fresh bool, err error) {
	if globalDirectEngine != nil {
		globalDirectEngine.NotifyAllowed()
		return false, nil
	}
	socketBase, err := engineSocketBase(cfg)
	if err != nil {
		return false, fmt.Errorf("engine direct: socket directory: %w", err)
	}
	bin := cfg.JuiceFSBin
	if bin == "" {
		bin = health.ResolveJuiceFSBinary()
	}
	cacheMB, _ := strconv.Atoi(cfg.CacheSize)
	sup, err := enginehost.StartDirect(serve.DirectHelperConfig(bin, cfg.RedisURL, cfg.BucketOverride, cacheDir,
		serve.DefaultFreeSpaceRatio, cacheMB, enginehost.ObjectKey{AccessKey: cfg.ObjectAccessKey, SecretKey: cfg.ObjectSecretKey},
		socketBase, engineHelperLogPath(fuseLog), engineHelperAllowed))
	if err != nil {
		return false, fmt.Errorf("engine direct: %w", err)
	}
	globalDirectEngine, globalDirectConfig = sup, &reuse
	return true, nil
}

// attachEngineDirectReach lets the helper pause while offline and wake the
// moment the backend returns. Caller holds globalMu; globalReach may be nil.
func attachEngineDirectReach() {
	sup := globalDirectEngine
	engineReach.Store(globalReach)
	if sup == nil || globalReach == nil {
		return
	}
	globalReach.OnChange(func(reachable bool, _ string) {
		if reachable {
			sup.NotifyAllowed()
		}
	})
}

// stopEngineShadow stops the helpers (each bounded by the supervisor's 30 s
// stop bound plus SIGTERM and SIGKILL) and forgets them.
func stopEngineShadow() {
	globalMu.Lock()
	s, d := globalEngine, globalDirectEngine
	globalEngine, globalDirectEngine, globalDirectConfig = nil, nil, nil
	globalMu.Unlock()
	engineReach.Store(nil)
	enginehost.StopShadow(s)
	enginehost.StopShadow(d)
}

func prepareEngineDoor(cfg ServerConfig) *enginehost.Door {
	socketBase, err := engineSocketBase(cfg)
	if err != nil {
		jmlog.Warn("engine socket not prepared; reads stay on FUSE", "error", err.Error())
		return nil
	}
	return enginehost.NewDoor(enginehost.DoorConfig{
		SocketBase:    socketBase,
		ExpectVersion: enginehost.ExpectedJuiceFSVersion,
	})
}

func newServerBlockPinner(srv *jmnfs.Server) *jmnfs.JFSBlockPinner {
	if srv == nil {
		return jmnfs.NewJFSBlockPinnerOn(nil)
	}
	return jmnfs.NewJFSBlockPinnerOn(srv.Handler().Engine())
}
