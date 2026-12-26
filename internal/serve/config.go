// Package serve assembles the canonical JuiceMount client stack: metadata
// mirror, Redis reconciler, cache session, FUSE manager, NFS server, spool and
// drainer, reachability, network watcher, health monitor, and metrics.
package serve

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// DefaultFreeSpaceRatio is the cache-volume reserve passed to juicefs.
// JuiceFS's own default (0.10) evicts cached blocks once a disk drops under
// 10% free, which caused 50% cache-eviction rates on CI/lab disks.
const DefaultFreeSpaceRatio = "0.01"

// DefaultBootSyncTimeout bounds boot-time cache-backend qualification.
const DefaultBootSyncTimeout = 20 * time.Second

// Config holds every knob required to assemble one JuiceMount client stack.
// Secrets stay in memory and reach helpers only through private health paths.
type Config struct {
	// Volume & credentials.
	VolumeName      string
	RedisURL        string
	BucketOverride  string
	ObjectAccessKey string
	ObjectSecretKey string

	// Paths & ports.
	DataDir         string // defaults to filepath.Dir(DBPath)
	DBPath          string // defaults to filepath.Join(DataDir, "metadata.db")
	MountPoint      string // user-visible NFS mount point
	FUSEPath        string // logical FUSE path (generation path replaces it)
	FUSECacheDir    string // JuiceFS --cache-dir base (NOT JM_CACHE_DIR per-UUID dir; "" = juicefs default)
	CacheSizeMB     int64  // 0 = juicefs default
	FreeSpaceRatio  string // "" becomes DefaultFreeSpaceRatio ("0.01")
	NFSListenAddr   string // defaults to "127.0.0.1:11049"
	MetricsAddr     string // "" disables the HTTP metrics/control listener
	FUSEMetricsAddr string
	JuiceFSBin      string
	LogDir          string // engine helper log dir; defaults to DataDir
	MinIOURL        string // object-store liveness URL for HealthMonitor

	// Policies.
	SpoolEnabled        bool
	SpoolDir            string // "" = platform default
	SpoolMaxBytes       int64  // 0 = auto-size to free disk
	ReplacementRecovery bool   // requires SpoolEnabled
	NoFUSE              bool   // serve an externally owned FUSE mount at FUSEPath
	ExternalBundled     bool   // with NoFUSE: external mount runs bundled juicefs
	EngineShadow        bool   // run idle read-only engine helper beside FUSE
	EngineLevel         string // engine-direct switch (JM_ENGINE): ""/"fuse", "shadow", "reads", "control", "meta", "writes", "direct" (no FUSE mount; FUSEPath unused)
	SkipNFSMount        bool   // server-only: skip client NFS mount & health probe
	AutoMountNFS        bool   // mount via Hooks.MountNFS on Start
	DisableNetWatcher   bool   // skip active-interface polling

	// Timeouts & intervals.
	BootSyncTimeout time.Duration // 0 = DefaultBootSyncTimeout
	ReconcileEvery  time.Duration // 0 = reconciler default
}

// Hooks carries optional host-specific integrations. Every field may be nil.
type Hooks struct {
	RegisterHTTP         func(routes map[string]http.HandlerFunc, rt *Runtime)
	SelfAuthRoutes       map[string]bool // RegisterHTTP routes with their own sign-in
	HealthSnapshot       func(st health.HealthStatus, serverRunning bool) metrics.HealthSnapshot
	OnReachabilityChange func(online bool)
	OnMountReady         func(mountPoint string)
	OnRemountRecovery    func()
	MountNFS             func(addr, exportPath string, interactive bool) error
	BeforeBackendStop    func()
}

// ValidateReplacementRecovery refuses replacement recovery without an active spool.
func ValidateReplacementRecovery(enabled, spoolConfigured bool) error {
	if enabled && !spoolConfigured {
		return errors.New("replacement recovery requires JM_SPOOL_ENABLE=1")
	}
	return nil
}

// validFreeSpaceRatio accepts only plain non-negative ASCII decimals in [0, 1),
// rejecting NaN, Inf, signs ("-0"), underscores ("0.0_1"), hex ("0x1p-4"), and
// scientific notation before forwarding to juicefs --free-space-ratio.
func validFreeSpaceRatio(s string) bool {
	if s == "" {
		return false
	}
	dotSeen := false
	digitsBefore := 0
	digitsAfter := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			if dotSeen {
				digitsAfter++
			} else {
				digitsBefore++
			}
		} else if c == '.' && !dotSeen {
			dotSeen = true
		} else {
			return false
		}
	}
	if digitsBefore == 0 || (dotSeen && digitsAfter == 0) {
		return false
	}
	v, err := strconv.ParseFloat(s, 64)
	return err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v < 1
}

// Normalize applies canonical defaults and rejects unusable configurations.
// FreeSpaceRatio is always populated with "0.01" when blank so no host inherits
// JuiceFS's 0.10 eviction floor.
func (c *Config) Normalize() error {
	if c.FreeSpaceRatio == "" {
		c.FreeSpaceRatio = DefaultFreeSpaceRatio
	}
	if !validFreeSpaceRatio(c.FreeSpaceRatio) {
		return fmt.Errorf("serve: invalid free space ratio %q (want plain decimal 0 <= ratio < 1)", c.FreeSpaceRatio)
	}
	if c.BootSyncTimeout <= 0 {
		c.BootSyncTimeout = DefaultBootSyncTimeout
	}
	if c.NFSListenAddr == "" {
		c.NFSListenAddr = "127.0.0.1:11049"
	}
	if c.DBPath == "" {
		if c.DataDir == "" {
			return errors.New("serve: DBPath or DataDir is required")
		}
		c.DBPath = filepath.Join(c.DataDir, "metadata.db")
	}
	if c.DataDir == "" {
		c.DataDir = filepath.Dir(c.DBPath)
	}
	if c.RedisURL == "" {
		return errors.New("serve: RedisURL is required")
	}
	level, err := resolveEngineLevel(*c)
	if err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	if c.FUSEPath == "" && level != enginehost.LevelDirect {
		return errors.New("serve: FUSEPath is required")
	}
	if err := ValidateReplacementRecovery(c.ReplacementRecovery, c.SpoolEnabled); err != nil {
		return err
	}
	if c.SpoolEnabled && c.SpoolDir == "" {
		c.SpoolDir = defaultSpoolDir()
	}
	return nil
}

func defaultSpoolDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), "jm5-spool")
	}
	return filepath.Join(home, "Library", "Application Support", "JuiceMount", "spool")
}
