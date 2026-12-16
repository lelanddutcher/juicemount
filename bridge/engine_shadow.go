package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// globalEngine is the engine helper of level shadow (engine-direct step 1),
// guarded by globalMu. It lives until a full shutdown, like the FUSE
// manager; a soft stop and start keeps it. If the app process dies, the
// helper's start pipe closes and it exits by itself.
var globalEngine *enginehost.Supervisor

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

func isInTempDir(path string) bool {
	tmp := os.TempDir()
	if isWithinDir(path, tmp) {
		return true
	}
	if resolvedTmp, err := filepath.EvalSymlinks(tmp); err == nil && resolvedTmp != tmp {
		if isWithinDir(path, resolvedTmp) {
			return true
		}
		if resolvedPath, err := filepath.EvalSymlinks(path); err == nil && isWithinDir(resolvedPath, resolvedTmp) {
			return true
		}
	}
	return false
}

// engineSocketBase returns the private run directory for the engine helper
// socket. It never places production sockets in os.TempDir() (which macOS temp
// cleaners can unlink), respects AppIsolation when active, and ensures the
// resulting socket path fits within Darwin's 103-byte sun_path limit.
func engineSocketBase(cfg ServerConfig) (string, error) {
	scope, isolated, err := appisolation.CurrentControl()
	if err != nil {
		return "", err
	}
	if isolated {
		runDir := filepath.Join(scope.Root, "run")
		if len(runDir)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			if err := scope.RequirePrivateChild(runDir, true); err != nil {
				return "", err
			}
			if err := os.MkdirAll(runDir, 0o700); err != nil {
				return "", err
			}
			return runDir, nil
		}
		if len(scope.Root)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			return scope.Root, nil
		}
		return "", fmt.Errorf("isolated engine socket base %s exceeds %d-byte Unix socket limit", scope.Root, enginehost.MaxSocketPath)
	}

	var candidates []string
	if cfg.DBPath != "" {
		if parent := filepath.Dir(cfg.DBPath); parent != "" && parent != "." && filepath.IsAbs(parent) && !isInTempDir(parent) {
			candidates = append(candidates, filepath.Join(parent, "run"))
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		if runtime.GOOS == "darwin" {
			candidates = append(candidates, filepath.Join(home, "Library", "Application Support", "JuiceMount", "run"))
		}
		candidates = append(candidates,
			filepath.Join(home, ".juicemount", "run"),
			filepath.Join(home, ".jm"),
		)
	}
	for _, cand := range candidates {
		if isInTempDir(cand) {
			continue
		}
		if len(cand)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			if err := os.MkdirAll(cand, 0o700); err != nil {
				return "", err
			}
			return cand, nil
		}
	}
	return "", fmt.Errorf("no private engine socket directory outside temp dir fits within %d bytes", enginehost.MaxSocketPath)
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

// startEngineShadowLocked starts the helper once per serving lifetime when
// the level is shadow. With the level unset it does nothing at all.
// Caller holds globalMu.
func startEngineShadowLocked(cfg ServerConfig, fuseLog string) {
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
	if engineLevel(cfg) != enginehost.LevelShadow {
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

// stopEngineShadow stops the helper (bounded by the supervisor's 30 s stop
// bound plus SIGTERM and SIGKILL) and forgets it.
func stopEngineShadow() {
	globalMu.Lock()
	s := globalEngine
	globalEngine = nil
	globalMu.Unlock()
	engineReach.Store(nil)
	enginehost.StopShadow(s)
}
