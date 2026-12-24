package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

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
// preference) wins over the JM_ENGINE environment. An unknown word is an
// error: the app refuses it and never picks another level by itself.
func engineLevel(cfg ServerConfig) (enginehost.Level, error) {
	raw := cfg.EngineLevel
	if raw == "" {
		raw = os.Getenv("JM_ENGINE")
	}
	return enginehost.ParseLevel(raw)
}

// admitEngineLevel is engineLevel plus what this process can run. The engine
// socket of reads to writes lives in a mount that the serving process starts
// itself. In the installed app another process, the volume owner, holds the
// mount, so there is no such socket.
func admitEngineLevel(cfg ServerConfig, ownerMode bool) (enginehost.Level, error) {
	// The user reads these messages in the menu, so they say how to go back.
	word, goBack := cfg.EngineLevel, "defaults delete com.juicemount.app engineLevel"
	if cfg.EngineLevel == "" {
		word, goBack = os.Getenv("JM_ENGINE"), "unset JM_ENGINE"
	}
	level, err := engineLevel(cfg)
	switch {
	case err != nil && ownerMode:
		return level, fmt.Errorf("unknown engine level %q (use fuse, shadow or direct); to go back: %s", word, goBack)
	case err != nil:
		return level, fmt.Errorf("%w; to go back: %s", err, goBack)
	case ownerMode && level.NeedsDoor():
		return level, fmt.Errorf("engine level %q does not work in the installed app (use fuse, shadow or direct); to go back: %s", level, goBack)
	}
	return level, nil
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
		// Never reused by a FUSE-backed session, and the other way round. The
		// saved request names the level too: recovery after a crash comes back
		// without a mount, and the volume owner mounts nothing. Every other
		// level stays out of it, so saved states from before this read the same.
		requestedConfig.EngineLevel = "direct"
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
	level, err := engineLevel(cfg)
	if err != nil {
		level = enginehost.LevelFUSE // Start refused it already
	}
	startEngineShadowWithLevelLocked(cfg, level, fuseLog)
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

// directHelperConfig is the launch config of the helper of the installed app.
func directHelperConfig(volume func() health.FUSEConfig, socketBase, fuseLog string) enginehost.Config {
	conf := serve.DirectHelperConfig(volume, socketBase, engineHelperLogPath(fuseLog), engineHelperAllowed)
	conf.Away = serverAway
	return conf
}

// startEngineDirectLocked starts the standalone helper (no FUSE mount) unless
// one already runs from an earlier soft stop (the caller has checked reuse
// against globalDirectConfig). fresh reports a launch by this call. Caller
// holds globalMu.
func startEngineDirectLocked(cfg ServerConfig, fuseLog string, volume func() health.FUSEConfig, reuse ServerConfig) (fresh bool, err error) {
	if globalDirectEngine != nil {
		pin.SetBlockCacheMetricsSource(serve.DirectHelperMetrics(globalDirectEngine))
		globalDirectEngine.NotifyAllowed()
		return false, nil
	}
	socketBase, err := engineSocketBase(cfg)
	if err != nil {
		return false, fmt.Errorf("engine direct: socket directory: %w", err)
	}
	sup, err := enginehost.StartDirect(directHelperConfig(volume, socketBase, fuseLog))
	if err != nil {
		return false, fmt.Errorf("engine direct: %w", err)
	}
	pin.SetBlockCacheMetricsSource(serve.DirectHelperMetrics(sup))
	globalDirectEngine, globalDirectConfig = sup, &reuse
	return true, nil
}

// juiceFSHealthProbe says who knows whether JuiceFS works; /health shows it as
// "fuse". At direct that is the engine helper, also in the installed app: the
// volume owner mounts nothing then and would report a missing mount for ever.
func juiceFSHealthProbe(direct *enginehost.Supervisor, owner *ownerFacade, fuse *health.FUSEManager) func() health.FUSESteadyEvidence {
	switch {
	case direct != nil:
		return serve.DirectHelperEvidence(direct)
	case owner != nil:
		// The serving process has no child or Link node. Query only its
		// selected owner for the original Wait and complete mount identity.
		return owner.fuseEvidence
	case fuse != nil:
		return fuse.SteadyEvidence
	}
	return nil
}

// volumeFUSEConfig is the one description of this volume's JuiceFS process: a
// mount started here, the mount of the volume owner, or the direct helper. cfg
// holds the endpoints in use (after Link); pinnedBytes is the pinned set now.
func volumeFUSEConfig(cfg ServerConfig, cacheBase, routePolicyURL string, pinnedBytes int64,
	linkRTT func(time.Duration) (time.Duration, error)) health.FUSEConfig {
	metricsAddr := cfg.FUSEMetricsAddr
	if metricsAddr == "" {
		metricsAddr = health.DefaultFUSEMetricsAddr
	}
	return health.FUSEConfig{
		JuiceFSBin:      cfg.JuiceFSBin,
		RedisURL:        cfg.RedisURL,
		MountPoint:      cfg.FUSEPath,
		CacheSize:       cfg.CacheSize,
		CacheDir:        cacheBase,
		FreeSpaceRatio:  serve.DefaultFreeSpaceRatio,
		BucketOverride:  cfg.BucketOverride,
		PinnedBytes:     pinnedBytes,
		FUSEMetricsAddr: metricsAddr,
		OpenCacheTTL:    cfg.OpenCacheTTL,
		ObjectKey:       health.ObjectKey{AccessKey: cfg.ObjectAccessKey, SecretKey: cfg.ObjectSecretKey},
		RouteTarget:     backendRouteTarget(routePolicyURL),
		LinkRTT:         linkRTT,
	}
}

// savedPinnedBytes reads the size of the pinned set from the pin store, which
// opens after the mount. 0 on any error just means "respect the configured
// cache size".
func savedPinnedBytes(dbPath string) (pinned int64) {
	if ps, err := pin.Open(pinStorePath(dbPath)); err == nil {
		if agg, err := ps.AggregateStats(); err == nil {
			pinned = agg.TotalBytes
		}
		_ = ps.Close()
	}
	return pinned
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

// serverAwayLook bounds one question to the metadata server and the store.
const serverAwayLook = 2 * time.Second

// serverAway reports whether the server cannot be reached now. Offline mode
// follows the metadata server only, and some seconds late, so ask both.
var serverAway = func() bool {
	if pin.IsOffline() {
		return true
	}
	globalMu.Lock()
	mon := globalMonitor
	globalMu.Unlock()
	return mon != nil && mon.ServerAway(serverAwayLook)
}

// endDirectHelperIfAway ends the direct helper before the uploads are joined. An
// upload that is under way waits for the helper, the helper waits for a server
// that does not answer, and the Quit would wait for both and be refused. The
// saves stay in the spool. The drainer must have stopped taking new work, or it
// would go on with a helper that is gone. Online nothing happens here.
func endDirectHelperIfAway() {
	globalMu.Lock()
	direct := globalDirectEngine != nil
	globalMu.Unlock()
	if direct && serverAway() && serverAway() {
		jmlog.Info("quit: the server does not answer; ending the engine helper before its uploads", "component", "EngineHelper.Stop")
		stopEngineShadow()
	}
}

// stopEngineShadow stops the helpers (each bounded by the supervisor's 30 s
// stop bound plus SIGTERM and SIGKILL, or 3 s without a server) and forgets them.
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
