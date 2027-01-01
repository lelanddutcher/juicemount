package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/cplane"
	"github.com/lelanddutcher/juicemount/internal/derivatives"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/farm"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	jmlibnfs "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/nfsexport"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/internal/testguard"
	"github.com/lelanddutcher/juicemount/internal/thumbcache"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// globalServer is the singleton NFS server instance.
//
// Lifecycle note: on a normal Start/Stop cycle from the menu bar, we
// deliberately leave the FUSE mount and the NFS mount in place. The
// rationale:
//
//   - Both mounts require an admin password prompt to set up or tear down,
//     so a Stop+Start cycle would prompt twice for nothing.
//   - Leaving them mounted across a "soft" stop makes the next Start
//     near-instant and avoids races where the kernel mount table hasn't
//     caught up before the next mount attempt fires off.
//
// Full teardown (unmount everything) only happens via NFSServerShutdown,
// which the Swift app calls from applicationWillTerminate.
var (
	// globalLifecycleMu serializes whole Start/Stop/StopMount/Shutdown
	// transitions without making ordinary status readers wait behind slow
	// unmounts. globalMu still protects the published component pointers.
	globalLifecycleMu  sync.Mutex
	globalMu           sync.Mutex
	globalStopPending  bool
	globalServer       *jmnfs.Server
	globalRC           *metadata.RedisClient
	globalStore        *metadata.Store
	globalCacheOwner   *bridgeCacheOwner
	globalMonitor      *health.HealthMonitor
	globalMetrics      *metrics.Server
	globalFUSE         *health.FUSEManager
	globalOwner        *ownerFacade // isolated serving engine only; original manager and Link stay in owner
	globalOwnerLoop    *ownerCallbackLoop
	globalOwnerStopID  string
	globalFUSEBinary   string        // exact executable selected for the retained FUSE generation
	globalFUSEConfig   *ServerConfig // original inputs retained with the manager; never logged
	globalFUSEPath     string        // remembered across Stop/Start so we can detect existing mount
	globalMountPath    string
	globalMountFlights *nfsMountFlights
	// globalWantMountPoint is the CONFIGURED mount point from the last
	// Start — unlike globalMountPath it is set even when the mount attempt
	// failed, so /mount-now (LB-2) knows what to mount. Never cleared on
	// stop: retrying against the last-configured path is exactly the
	// recovery /mount-now exists for.
	globalWantMountPoint string
	// The ordinary health monitor proves mount-table presence and a bounded
	// stat. That is necessary but not sufficient: a cold-start race once left
	// those reads green while every NFS mutation wedged. Publish NFS readiness
	// only after a real create/write/fsync/delete succeeds through the
	// user-visible mount. The generation prevents a late probe from a stopped
	// server from blessing a later Start.
	globalNFSWriteReadiness  atomic.Pointer[nfsWriteReadiness]
	globalNFSWriteGeneration atomic.Uint64
	// Exactly one self-healing write verifier owns a generation. A newer Start
	// replaces the owner atomically; the old loop observes the change and exits.
	globalNFSWriteVerifyGeneration atomic.Uint64
	// Shutdown clears this before it begins unmounting. Generation invalidation
	// stops an existing verifier at its next cancellation point; this gate also
	// prevents a late mount/recovery callback from arming a replacement verifier
	// during the unmount window.
	globalNFSWriteVerifyArmed atomic.Bool
	// Tracks the actual dd/rm helpers, not just their owning Go verifier. A
	// killed process can remain stuck inside a kernel NFS open until a force
	// unmount releases it, so teardown must retain visibility until Wait reaps
	// the child or the bounded drain deadline expires.
	globalNFSWriteProbeProcesses = newNFSWriteProbeProcessTracker()

	// Pin / offline / prefetch globals
	globalPinStore   *pin.Store
	globalPrefetcher *pin.Prefetcher

	// Tier-B shared-derivative index (contract JM-14). Backs /derivatives +
	// /metadata. Its own SQLite file (sibling of metadata.db / pin.db) so it
	// doesn't contend on their WALs. Server-side truth, mirror-synced via JM-15
	// later; for now the farm (JM-16) and tests populate it. Read-only on the
	// query path. nil between Stop and the next Start ⇒ endpoints fail closed.
	globalDerivStore *derivatives.Store
	// #1 hydration pack: bounded local thumbnail blob cache + the
	// folder-open warmer feeding it (nil when JM_THUMB_WARM=0 or open failed).
	globalThumbCache  *thumbcache.Cache
	globalThumbWarmer *jmnfs.ThumbWarmer

	// [JM6 tier-1.7-1.10] Reachability monitor for offline-mode
	// auto-engage. Runs independently of the health monitor: the
	// health monitor reports backend component status (Redis/MinIO
	// pings), this one tracks "is the route from this Mac to the
	// metadata host alive at all." Items 3-5 of the offline-
	// resilience plan consume its state and OnChange callback.
	globalReach *health.Reachability

	// globalKeyspaceNetWatcher provides the active-interface NAME signal used
	// to class-gate the metadata keyspace-push backstop cadence + coalescer
	// (LAN/WiFi/tunnel). Instantiated while keyspace push is enabled (default);
	// nil only under its rollback switch (class-gating then falls back to
	// JM_WAN_MODE-only).
	globalKeyspaceNetWatcher *health.NetWatcher

	// Spool architecture (Option 2 / slices A-E). Set when
	// JM_SPOOL_ENABLE=1 at startup. Both nil → spool path is fully
	// dormant and the existing fdPool/FUSE write+read path runs
	// unchanged. Stop tears the drainer down with a 30 s deadline
	// before closing the spool store, then nils both globals so
	// /spool returns 503 between Stop and the next Start.
	globalPresence       *jmnfs.PresenceTracker
	globalSpool          *jmnfs.SpoolStore
	globalSpoolSweepDone chan struct{}
	globalDrainer        *jmnfs.Drainer
	// globalProjectLeases is the H-8B project-lease client (nil when the
	// spool is off). Owned by the spool lifecycle.
	// Atomic: the spool sweep goroutine publishes it without globalMu, which
	// the startup path may still hold.
	globalProjectLeases atomic.Pointer[jmnfs.ProjectLeaseClient]

	// globalDrainerAtomic mirrors globalDrainer for lock-free readers that
	// must never contend on globalMu (review fix: the reachability liveness
	// hook runs on the prober goroutine while NFSServerStart can hold
	// globalMu for its entire body — a mutex read there freezes offline
	// detection during start). Stored wherever globalDrainer is assigned.
	globalDrainerAtomic atomic.Pointer[jmnfs.Drainer]

	// Control-plane / contract identity (JM-1 /whoami, JM-6 version-of-record).
	// Captured at Start because cfg.MountPoint/DBPath/MetricsAddr are otherwise
	// local to NFSServerStart; the /whoami handler needs them later. Read under
	// globalMu like every other global in this block.
	globalDBPath      string // cfg.DBPath — metadata.db path + instance-id dir
	globalMetricsAddr string // cfg.MetricsAddr — control-plane bind addr
	// globalFUSEMetricsAddr is the host:port the JuiceFS FUSE daemon binds its
	// Prometheus /metrics to (health.FUSEManager.EffectiveMetricsAddr). The
	// block-cache scraper (pin.BlockCacheBytes) reads juicefs_blockcache_bytes
	// from here to report the true cache_used_bytes in /cache-status. Distinct
	// from globalMetricsAddr (our own control plane) and from the :9567 sync
	// metrics addr — see the loopback-port-collision note in health/fuse.go.
	globalFUSEMetricsAddr string
	globalVolumeName      string   // basename of the mount point
	globalInstanceID      string   // stable per-install UUID (minted/persisted once)
	globalCapabilities    []string // capabilities DERIVED from this binary's routes
	// globalRedisURL is the configured metadata-backend URL from the last
	// Start — the /diagnose network probes (INSTANT-NAV #14) dial its
	// host:port. Like globalWantMountPoint it is deliberately NOT cleared on
	// stop: diagnosing "why did it break" right after a stop still needs to
	// know where the backend was.
	globalRedisURL string
)

// Test seam: production local/CLI startup uses the original Link constructor.
// A selected isolated owner must never enter this branch.
var startServingLink = startLinkIfConfigured

type nfsMountFlights struct {
	mu      sync.Mutex
	active  int
	retired bool
	idle    chan struct{}
}

func newNFSMountFlights() *nfsMountFlights {
	idle := make(chan struct{})
	close(idle)
	return &nfsMountFlights{idle: idle}
}

func (f *nfsMountFlights) begin() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retired {
		return false
	}
	if f.active == 0 {
		f.idle = make(chan struct{})
	}
	f.active++
	return true
}

func (f *nfsMountFlights) end() {
	f.mu.Lock()
	f.active--
	if f.active == 0 {
		close(f.idle)
	}
	f.mu.Unlock()
}

func (f *nfsMountFlights) retire(deadline time.Duration) bool {
	if f == nil {
		return true
	}
	f.mu.Lock()
	f.retired = true
	idle := f.idle
	f.mu.Unlock()
	select {
	case <-idle:
		return true
	case <-time.After(deadline):
		return false
	}
}

func (f *nfsMountFlights) isRetired() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.retired
}

// restore re-opens mount flights after an attempted Stop whose NFS unmount was
// refused while the volume stayed mounted. Caller holds globalLifecycleMu and
// has already retired active flights to zero.
func (f *nfsMountFlights) restore() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.retired = false
	f.mu.Unlock()
}

func retireNFSMountFlights(deadline time.Duration) bool {
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	return flights.retire(deadline)
}

// backendRoutePolicyState is the sanitized route-policy proof exported through
// /metrics. The raw interface and target never leave the route resolver/logs.
// Atomics keep the metrics callback lock-free while NetWatcher updates policy.
var backendRoutePolicyState struct {
	tunneled       atomic.Bool
	ceilingApplied atomic.Bool
}

// backendFailuresToOffline is the number of consecutive failed PROTOCOL-level
// probes (TCP connect + Redis PING + RESP reply) before the volume goes
// auto-offline. It was 1. On a lossy WAN (2026-11-11 lab: 200 ms RTT, 1% loss
// each way) one lost SYN or PING failed a probe, so the volume flipped offline
// 38 times in 80 minutes and refused un-pinned opens with ENXIO while the link
// worked. Two failures are required now, but the second probe runs 250 ms after
// the first (health.Reachability confirmDelay), not a full interval later. A
// real route loss on a LAN goes offline in 4-8 s: about 4.3 s with no recent
// traffic, about 8.3 s in normal use, because Redis replies up to the cut keep
// suppressing failures for the 4 s liveness window. That stays well clear of
// the ~22 s Finder stall an earlier extra timer caused. The first successful
// probe still recovers online.
const backendFailuresToOffline = 2

// ServerConfig is the JSON configuration passed from Swift.
type ServerConfig struct {
	RedisURL        string `json:"redis_url"`
	FUSEPath        string `json:"fuse_path"`
	MountPoint      string `json:"mount_point"`
	VolumeName      string `json:"volume_name,omitempty"`
	ListenAddr      string `json:"listen_addr"`
	DBPath          string `json:"db_path"`
	CacheSize       string `json:"cache_size"`
	MetricsAddr     string `json:"metrics_addr"`
	LogFile         string `json:"log_file"`
	LogLevel        string `json:"log_level"`
	BucketOverride  string `json:"bucket_override"`
	JuiceFSBin      string `json:"juicefs_bin,omitempty"`
	SpoolDir        string `json:"spool_dir,omitempty"`
	FUSEMetricsAddr string `json:"fuse_metrics_addr,omitempty"`

	// JuiceMount Link (Tier-2 T2.2): embedded tailnet node for remote use.
	NetControlURL string `json:"net_control_url"` // Headscale coordination URL
	NetAuthKey    string `json:"net_authkey"`     // preauth key from pairing
	NetHostname   string `json:"net_hostname"`    // this Mac's node name
	// NetNASAddr is retained for config compatibility with early Link builds.
	// Link now keeps the original LAN endpoint and reaches it through the NAS
	// subnet route, so a tailnet IP is neither required nor used.
	NetNASAddr string `json:"net_nas_addr"`

	// Spool (Option 2). Passed from the Swift app via this config JSON —
	// the env var (JM_SPOOL_ENABLE) does NOT work for the embedded
	// c-archive because Go snapshots os.Environ at runtime init, so a
	// host-side setenv() after that is invisible to os.Getenv. The CLI
	// (cmd/jm5) still uses the env var, set before the process starts so
	// it's in the startup snapshot. SpoolSizeGB < 1 means "use default".
	SpoolEnable bool `json:"spool_enable"`
	SpoolSizeGB int  `json:"spool_size_gb"`
	// Explicit opt-in for accepted replacement recovery; absent config stays off.
	ReplacementRecovery bool `json:"replacement_recovery,omitempty"`
	// The app config always supplies a value; absent or null old-app JSON
	// decodes false. Keep this comparable for retained-FUSE config equality.
	NativePreviewWarm bool `json:"native_preview_warm"`
	// OpenCacheTTL is the juicefs --open-cache duration, e.g. "5s". Empty = OFF
	// (today's behaviour: every open re-validates against Redis).
	//
	// It rides the config for the same reason SpoolEnable does — os.Getenv
	// cannot see a Swift setenv() after c-archive init — but the stakes are
	// higher here. Every other cellular lever in health/fuse.go defaults to the
	// behaviour we want, so being env-only merely made them untunable. This one
	// defaults OFF, so being env-only made the largest measured win on a real
	// cellular link (66x: first open 1226-5660ms, second 24-36ms, 2026-07-29)
	// impossible to switch on in the build under test.
	//
	// Deliberately NOT surfaced in the Settings UI: the exposure is a stale
	// slice map — WRONG BYTES from an existing file — which is the family behind
	// #18 torn reads, #104 black frames and the membuf stale-partial image.
	// Set it for a measured test with:
	//     defaults write com.juicemount.app openCacheTTL -string 5s
	OpenCacheTTL string `json:"open_cache_ttl"`
	// LB-4 (Phase 3b): tuning knobs that previously existed in the app's
	// preferences UI but were consumed by nothing. All three are optional —
	// 0 (or absent, for config JSON written by older app builds) preserves
	// the previous hardcoded defaults exactly:
	//   memory_buffer_mb      → nfs.DefaultMemBufBudget    (2048 MB)
	//   membuf_file_limit_mb  → nfs.DefaultMemBufThreshold (128 MB)
	//   reconcile_seconds     → metadata.DefaultReconcileInterval (30 s)
	MemoryBufferMB    int `json:"memory_buffer_mb"`
	MemBufFileLimitMB int `json:"membuf_file_limit_mb"`
	ReconcileSeconds  int `json:"reconcile_seconds"`

	// H-8B object key: this Mac's no-delete object-store key from Manager
	// enrollment, for the juicefs child as MINIO_ACCESS_KEY /
	// MINIO_SECRET_KEY. Secrets like the Redis password: in memory only,
	// stripped by persistableServerConfig, restored from the credential
	// store by hydrateServingConfig. Empty = today's behavior (juicefs uses
	// the key in the volume `setting`).
	ObjectAccessKey string `json:"object_access_key,omitempty"`
	ObjectSecretKey string `json:"object_secret_key,omitempty"`

	// EngineLevel is the engine-direct switch (JM_ENGINE): "" or "fuse" is
	// today's behaviour; "direct" serves through the engine helper with no
	// macFUSE mount; "shadow" also runs an idle, read-only engine
	// helper beside the FUSE path (step 1; bridge/engine_shadow.go). A
	// hidden preference: defaults write com.juicemount.app engineLevel
	// -string shadow. Empty falls back to the JM_ENGINE environment.
	EngineLevel string `json:"engine_level,omitempty"`
}

// Resolve the legacy spool environment at admission, once, so validation and
// later spool construction use the same effective setting.
func (c ServerConfig) spoolConfigured(legacyEnv bool) bool {
	return c.SpoolEnable || legacyEnv
}

func (c ServerConfig) validateReplacementRecoveryConfig(spoolConfigured bool) error {
	if c.ReplacementRecovery && !spoolConfigured {
		return errors.New("replacement recovery requires an enabled spool")
	}
	return nil
}

// reconcileInterval resolves the config's reconcile cadence; 0 means
// "keep the metadata package default" (SetReconcileInterval ignores
// non-positive values, so passing 0 through is safe — this helper exists
// so the contract is unit-testable without a live server).
func (c ServerConfig) reconcileInterval() time.Duration {
	return time.Duration(c.ReconcileSeconds) * time.Second
}

var (
	linkMu         sync.Mutex
	linkTestMu     sync.Mutex
	linkStateMu    sync.Mutex
	globalLinkNode *jmnfs.LinkNode
	globalLinkID   linkNodeIdentity
)

type linkNodeIdentity struct {
	ControlURL  string
	Hostname    string
	StateDir    string
	AuthKeyHash [sha256.Size]byte
}

func identityForLink(cfg ServerConfig) linkNodeIdentity {
	return linkNodeIdentity{
		ControlURL:  strings.TrimRight(strings.TrimSpace(cfg.NetControlURL), "/"),
		Hostname:    strings.TrimSpace(cfg.NetHostname),
		StateDir:    linkStateDir(cfg),
		AuthKeyHash: sha256.Sum256([]byte(strings.TrimSpace(cfg.NetAuthKey))),
	}
}

// reusableLinkNode returns the warm node only when it represents the exact
// pairing inputs currently saved by the app. A changed identity must never
// stop this node here: its loopback endpoints may still be owned by a warm
// JuiceFS mount. The caller must perform a full teardown (FUSE first, Link
// second) before applying different pairing inputs.
func reusableLinkNode(cfg ServerConfig) (*jmnfs.LinkNode, error) {
	want := identityForLink(cfg)
	linkMu.Lock()
	defer linkMu.Unlock()
	node := globalLinkNode
	if node != nil && globalLinkID == want {
		return node, nil
	}
	if node != nil {
		return nil, fmt.Errorf("JuiceMount Link pairing changed while its data plane is active; stop everything before applying or testing the new pairing")
	}
	return nil, nil
}

func publishLinkNode(cfg ServerConfig, node *jmnfs.LinkNode) (*jmnfs.LinkNode, error) {
	want := identityForLink(cfg)
	linkMu.Lock()
	if globalLinkNode == nil {
		globalLinkNode = node
		globalLinkID = want
		linkMu.Unlock()
		return node, nil
	}
	existing := globalLinkNode
	sameIdentity := globalLinkID == want
	linkMu.Unlock()
	node.Stop()
	if !sameIdentity {
		return nil, fmt.Errorf("JuiceMount Link pairing changed while its data plane is active; stop everything before publishing the replacement")
	}
	return existing, nil
}

type linkTestResult struct {
	OK                   bool     `json:"ok"`
	Authorized           bool     `json:"authorized"`
	Online               bool     `json:"online"`
	BackendReachable     bool     `json:"backend_reachable"`
	RedisReachable       bool     `json:"redis_reachable"`
	ObjectStoreReachable bool     `json:"object_store_reachable"`
	Hostname             string   `json:"hostname,omitempty"`
	Addresses            []string `json:"addresses"`
	RTTMS                int64    `json:"rtt_ms,omitempty"`
	TransportMode        string   `json:"transport_mode,omitempty"`
	UploadMbps           float64  `json:"upload_mbps,omitempty"`
	DownloadMbps         float64  `json:"download_mbps,omitempty"`
	Error                string   `json:"error,omitempty"`
}

func linkStateRoot(cfg ServerConfig) string {
	if cfg.DBPath != "" {
		if parent := filepath.Dir(cfg.DBPath); parent != "." && parent != "" {
			return filepath.Join(parent, "link")
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, "Library", "Application Support", "JuiceMount", "link")
	}
	return ""
}

// linkStateDir isolates each one-time pairing authorization. Keeping every
// pairing code in the old shared directory made tsnet prefer the previous
// durable profile and silently ignore a newly entered code after revocation.
// The hash is non-secret, stable for identical settings, and lets a new code
// enroll cleanly while preserving restart identity for the active code.
func linkStateDir(cfg ServerConfig) string {
	root := linkStateRoot(cfg)
	if root == "" {
		return ""
	}
	// Hostname is intentionally excluded: it is mutable profile metadata and
	// setHostname applies it after reconnect. Requiring another one-time code
	// just to rename the same Mac would make hostname assignment unreliable.
	sum := sha256.Sum256([]byte(strings.TrimRight(strings.TrimSpace(cfg.NetControlURL), "/") + "\x00" +
		strings.TrimSpace(cfg.NetAuthKey)))
	return filepath.Join(root, "identities", hex.EncodeToString(sum[:12]))
}

// prepareLinkStateDir performs a one-time, recoverable migration from the
// pre-RC shared state directory into the current pairing-specific directory.
// Old pairing directories are retained so a failed re-pair never destroys the
// last known machine identity.
func prepareLinkStateDir(cfg ServerConfig) error {
	root, desired := linkStateRoot(cfg), linkStateDir(cfg)
	if scope, isolated, err := appisolation.CurrentControl(); err != nil {
		return err
	} else if isolated {
		for _, item := range []struct {
			path string
			dir  bool
		}{
			{desired, true}, {filepath.Join(desired, "tailscaled.state"), false}, {filepath.Join(root, "tailscaled.state"), false},
		} {
			if err := scope.RequirePrivateChild(item.path, item.dir); err != nil {
				return err
			}
		}
	}
	if root == "" || desired == "" {
		return nil
	}
	linkStateMu.Lock()
	defer linkStateMu.Unlock()

	if _, err := os.Stat(filepath.Join(desired, "tailscaled.state")); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("link: inspect pairing state: %w", err)
	}
	legacyState := filepath.Join(root, "tailscaled.state")
	if _, err := os.Stat(legacyState); errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(desired, 0o700)
	} else if err != nil {
		return fmt.Errorf("link: inspect legacy pairing state: %w", err)
	}

	identitiesRoot := filepath.Join(root, "identities")
	identities, err := os.ReadDir(identitiesRoot)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("link: inspect pairing identities: %w", err)
	}
	// If a prior launch created only this desired directory and stopped before
	// moving the legacy files, resume the migration. Any different identity is
	// proof that pairing-specific state is already established and the legacy
	// profile must not be adopted by a newer code.
	if len(identities) > 1 || (len(identities) == 1 && identities[0].Name() != filepath.Base(desired)) {
		return os.MkdirAll(desired, 0o700)
	}
	if err := os.MkdirAll(desired, 0o700); err != nil {
		return fmt.Errorf("link: create pairing state: %w", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("link: read legacy pairing state: %w", err)
	}
	for _, entry := range entries {
		if entry.Name() == "identities" {
			continue
		}
		if err := os.Rename(filepath.Join(root, entry.Name()), filepath.Join(desired, entry.Name())); err != nil {
			return fmt.Errorf("link: migrate legacy pairing state %q: %w", entry.Name(), err)
		}
	}
	return nil
}

// startLinkIfConfigured brings up the embedded tailnet node and rewrites
// backend URLs to stable adaptive loopback proxies. Each outbound connection
// authenticates through Link first, then uses direct LAN only when the paired
// NAS's fresh private peer endpoint exactly matches that backend. It returns
// the live node so startup can prove the encrypted route rather than treating
// a local listener as proof that the NAS is reachable.
func startLinkIfConfigured(cfg *ServerConfig) (*jmnfs.LinkNode, bool, error) {
	configured, err := validateLinkConfig(*cfg)
	if err != nil {
		return nil, false, err
	}
	if !configured {
		return nil, false, nil
	}
	if err := prepareLinkStateDir(*cfg); err != nil {
		return nil, false, err
	}
	node, err := reusableLinkNode(*cfg)
	if err != nil {
		return nil, false, err
	}
	owned := false
	if node == nil {
		var err error
		node, err = jmnfs.StartLinkNodeDeferred(cfg.NetControlURL, cfg.NetAuthKey, cfg.NetHostname, linkStateDir(*cfg))
		if err != nil {
			return nil, false, fmt.Errorf("JuiceMount Link node failed to start: %w", err)
		}
		owned = true
	}
	redisURL, err := node.AdaptiveProxyEndpoint(cfg.RedisURL, "6379")
	if err != nil {
		if owned {
			node.Stop()
		}
		return nil, false, fmt.Errorf("JuiceMount Link Redis proxy failed: %w", err)
	}
	bucketURL := cfg.BucketOverride
	bucketURL, err = node.AdaptiveProxyEndpoint(bucketURL, "")
	if err != nil {
		if owned {
			node.Stop()
		}
		return nil, false, fmt.Errorf("JuiceMount Link object-store proxy failed: %w", err)
	}
	cfg.RedisURL = redisURL
	cfg.BucketOverride = bucketURL
	if owned {
		node, err = publishLinkNode(*cfg, node)
		if err != nil {
			return nil, false, err
		}
	}
	if addrs := node.Addresses(); len(addrs) > 0 {
		jmlog.Info("JuiceMount Link: node up", "addrs", fmt.Sprint(addrs))
	} else {
		jmlog.Info("JuiceMount Link: node started; registration and route acceptance continuing in background")
	}
	jmlog.Info("JuiceMount Link: backend endpoints now use authenticated adaptive loopback proxies")
	return node, owned, nil
}

func validateLinkConfig(cfg ServerConfig) (bool, error) {
	configured := strings.TrimSpace(cfg.NetControlURL) != "" || strings.TrimSpace(cfg.NetAuthKey) != ""
	if !configured {
		return false, nil
	}
	if strings.TrimSpace(cfg.NetControlURL) == "" || strings.TrimSpace(cfg.NetAuthKey) == "" {
		return true, fmt.Errorf("JuiceMount Link requires both the server URL and pairing code")
	}
	if strings.TrimSpace(cfg.RedisURL) == "" {
		return true, fmt.Errorf("JuiceMount Link requires a Redis endpoint")
	}
	if strings.TrimSpace(cfg.BucketOverride) == "" {
		return true, fmt.Errorf("JuiceMount Link requires an object-store endpoint override; refusing to leave JuiceFS data traffic outside the tunnel")
	}
	return true, nil
}

func linkBackendReachableRTT(node *jmnfs.LinkNode, redisURL string, timeout time.Duration) (bool, time.Duration) {
	rtt, err := linkRedisPingRTT(node, redisURL, timeout)
	if err != nil {
		jmlog.Warn("JuiceMount Link: Redis unavailable at startup", "error", err.Error())
		return false, 0
	}
	netprofile.Default().ObserveRTT(rtt)
	statusCtx, statusCancel := context.WithTimeout(context.Background(), 2*time.Second)
	if transport, statusErr := node.TransportStatus(statusCtx); statusErr == nil {
		jmlog.Info("JuiceMount Link: active NAS transport",
			"mode", transport.Mode, "peer", transport.Peer,
			"endpoint", transport.Endpoint, "relay", transport.Relay)
	}
	statusCancel()
	return true, rtt
}

// waitForLinkStartupReady gives a newly-created deferred Link node a small,
// bounded registration grace before the one-shot backend probe. The live cold
// boot race was only 35 ms: the 1.5 s Redis probe expired immediately before
// Link announced ready, incorrectly selecting the offline/deferred-FUSE path.
// A truly offline node still returns within this bound and then takes the
// existing fast-fail probe path.
func waitForLinkStartupReady(node *jmnfs.LinkNode, timeout time.Duration) {
	if node == nil || timeout <= 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if _, err := node.WaitReady(ctx); err != nil {
		jmlog.Info("JuiceMount Link: startup readiness still pending; continuing with bounded backend probe",
			"grace_ms", timeout.Milliseconds(), "error", err.Error())
	}
}

// objectStoreHealthBase strips the bucket path while retaining the scheme and
// authority. HealthMonitor appends /minio/health/live itself.
func objectStoreHealthBase(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	u.Path = ""
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/")
}

// cacheRedisOptions keeps the cache probe's caller-supplied context deadline
// authoritative. go-redis otherwise ignores context deadlines once a local
// Link proxy has accepted the TCP connection and waits for ReadTimeout instead;
// a promised 200 ms offline cache probe then stalls an NFS READ for 10 seconds.
func cacheRedisOptions(addr string, db int) *redis.Options {
	return cacheRedisTimeouts(&redis.Options{Addr: addr, DB: db})
}

func cacheRedisTimeouts(opts *redis.Options) *redis.Options {
	opts.ReadTimeout = 10 * time.Second
	opts.WriteTimeout = 5 * time.Second
	opts.DialTimeout = 5 * time.Second
	opts.ContextTimeoutEnabled = true
	return opts
}

// linkMountRTT is FUSEConfig.LinkRTT for an in-process Link node: one
// Redis round trip through it to the configured backend. Nil without Link.
func linkMountRTT(node *jmnfs.LinkNode, logical string) func(time.Duration) (time.Duration, error) {
	if node == nil || logical == "" {
		return nil
	}
	return func(timeout time.Duration) (time.Duration, error) {
		return linkRedisPingRTT(node, logical, timeout)
	}
}

func linkRedisPingRTT(node *jmnfs.LinkNode, redisURL string, timeout time.Duration) (time.Duration, error) {
	opts, err := redisurl.Parse(redisURL)
	if err != nil {
		return 0, fmt.Errorf("parse Redis endpoint: %w", err)
	}
	if opts.TLSConfig != nil {
		return 0, fmt.Errorf("embedded Link Redis probe does not support TLS")
	}
	opts.DialTimeout = timeout
	opts.ReadTimeout = timeout
	opts.WriteTimeout = timeout
	opts.ContextTimeoutEnabled = true
	opts.Dialer = node.DialContext
	client := redis.NewClient(opts)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	started := time.Now()
	if err := client.Ping(ctx).Err(); err != nil {
		return 0, err
	}
	return time.Since(started), nil
}

// Keep the startup proof large enough to clear netprofile's 256 KiB wire-sample
// floor, but small enough to finish on a genuinely usable 1 Mbps cellular
// uplink. The previous 4 MiB payload needed at least 33.5 seconds at 1 Mbps,
// while each direction had a 15-second deadline, so it deterministically called
// a healthy cellular Link "offline" before the mount policy was selected.
const linkDataPlaneBenchmarkBytes = 512 << 10

// linkRedisDataPlaneBenchmark proves that the encrypted subnet route carries
// a verified payload in both directions. Tiny PING and MinIO liveness
// checks passed on the live RC while a DERP-only path took ~30 seconds per S3
// chunk and repeatedly killed JuiceFS. A short-lived Redis value exercises the
// same routed peer without touching volume metadata or requiring S3 secrets.
func linkRedisDataPlaneBenchmark(node *jmnfs.LinkNode, redisURL string, size int, timeout time.Duration) (uploadMbps, downloadMbps float64, err error) {
	if node == nil {
		return 0, 0, fmt.Errorf("link node is nil")
	}
	return linkRedisDataPlaneBenchmarkWithDial(redisURL, size, timeout, node.DialContext)
}

func linkRedisDataPlaneBenchmarkWithDial(redisURL string, size int, timeout time.Duration, dial func(context.Context, string, string) (net.Conn, error)) (uploadMbps, downloadMbps float64, err error) {
	if size <= 0 {
		return 0, 0, fmt.Errorf("benchmark size must be positive")
	}
	if dial == nil {
		return 0, 0, fmt.Errorf("benchmark dialer is nil")
	}
	opts, err := redisurl.Parse(redisURL)
	if err != nil {
		return 0, 0, fmt.Errorf("parse Redis endpoint: %w", err)
	}
	if opts.TLSConfig != nil {
		return 0, 0, fmt.Errorf("embedded Link Redis benchmark does not support TLS")
	}
	opts.DialTimeout = timeout
	opts.ReadTimeout = timeout
	opts.WriteTimeout = timeout
	opts.ContextTimeoutEnabled = true
	opts.PoolSize = 1
	opts.Dialer = dial
	client := redis.NewClient(opts)
	defer client.Close()

	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*31 + 17)
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return 0, 0, fmt.Errorf("benchmark key: %w", err)
	}
	key := fmt.Sprintf("jm:link-bench:%x", nonce[:])
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = client.Del(ctx, key).Err()
	}
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	started := time.Now()
	if err := client.Set(ctx, key, payload, time.Minute).Err(); err != nil {
		cancel()
		return 0, 0, fmt.Errorf("upload: %w", err)
	}
	uploadElapsed := time.Since(started)
	cancel()

	ctx, cancel = context.WithTimeout(context.Background(), timeout)
	started = time.Now()
	got, err := client.Get(ctx, key).Bytes()
	downloadElapsed := time.Since(started)
	cancel()
	if err != nil {
		return 0, 0, fmt.Errorf("download: %w", err)
	}
	if !bytes.Equal(got, payload) {
		return 0, 0, fmt.Errorf("download verification failed (got %d bytes, want %d)", len(got), len(payload))
	}
	bits := float64(size * 8)
	return bits / uploadElapsed.Seconds() / 1_000_000,
		bits / downloadElapsed.Seconds() / 1_000_000, nil
}

// observeLinkDataPlaneDownload seeds the same process-wide adaptive profile
// consumed by JuiceFS mount policy and the live NFS read-ahead controller. The
// benchmark returns Mbps rather than elapsed time, so reconstruct the measured
// duration exactly. Only download is folded in: Profile throughput describes
// cold-read capacity, while upload remains separately reported to the user.
func observeLinkDataPlaneDownload(p *netprofile.Profile, size int, downloadMbps float64) {
	if p == nil || size <= 0 || downloadMbps <= 0 || math.IsNaN(downloadMbps) || math.IsInf(downloadMbps, 0) {
		return
	}
	seconds := float64(size*8) / (downloadMbps * 1_000_000)
	if seconds <= 0 {
		return
	}
	p.ObserveThroughput(int64(size), time.Duration(seconds*float64(time.Second)))
}

func takeGlobalLinkNode() *jmnfs.LinkNode {
	linkMu.Lock()
	node := globalLinkNode
	globalLinkNode = nil
	globalLinkID = linkNodeIdentity{}
	linkMu.Unlock()
	return node
}

func stopLinkNode(node *jmnfs.LinkNode) {
	if node == nil {
		return
	}
	linkMu.Lock()
	if globalLinkNode == node {
		globalLinkNode = nil
		globalLinkID = linkNodeIdentity{}
	}
	linkMu.Unlock()
	node.Stop()
}

// proveLinkRedisReadiness is the first point where a Link test may claim that
// the saved identity is authorized and online. WaitReady only proves that the
// local tsnet backend once reached Running and has addresses; those values can
// remain cached after an operator expires the node. A successful Redis PING
// through Link proves a current encrypted route to the far side.
func proveLinkRedisReadiness(result *linkTestResult, probe func() (time.Duration, error)) (time.Duration, error) {
	if result == nil {
		return 0, fmt.Errorf("Link test result is nil")
	}
	if probe == nil {
		return 0, fmt.Errorf("Link Redis readiness probe is nil")
	}
	rtt, err := probe()
	if err != nil {
		return 0, err
	}
	result.Authorized = true
	result.Online = true
	result.RedisReachable = true
	return rtt, nil
}

func linkTestMountPathsClear(cfg ServerConfig, snapshot mounttable.Snapshot) error {
	for _, path := range []string{cfg.FUSEPath, cfg.MountPoint} {
		if path == "" || path == "/" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return errors.New("FUSE or NFS mount path cannot be verified")
		}
	}
	if snapshot.Version != 1 || snapshot.BootID == "" || snapshot.Entries == nil {
		return errors.New("mount absence cannot be verified from an incomplete snapshot")
	}
	for _, entry := range snapshot.Entries {
		if entry.Path == "" || entry.Source == "" || entry.Type == "" || !filepath.IsAbs(entry.Path) || filepath.Clean(entry.Path) != entry.Path {
			return errors.New("mount absence cannot be verified from an incomplete entry")
		}
		path := strings.ToLower(entry.Path)
		for _, target := range []string{cfg.FUSEPath, cfg.MountPoint} {
			name := strings.ToLower(target)
			if path == name || strings.HasPrefix(path, name+string(os.PathSeparator)) {
				return errors.New("a mount occupies the configured FUSE or NFS path; Link settings remain saved and pending")
			}
		}
	}
	return nil
}

// linkTestNoMount refuses any retained serving owner or kernel occupant before
// a pairing test can replace Link's process-wide identity. The lifecycle lock
// stays held through the test so Start cannot acquire FUSE after this proof.
func linkTestNoMount(cfg ServerConfig) error {
	globalMu.Lock()
	retained := globalStopPending || globalServer != nil || globalFUSE != nil || globalDirectEngine != nil || globalOwner != nil ||
		globalFUSEConfig != nil || globalFUSEPath != "" || globalMountPath != "" || globalNFSController != nil || globalMountFlights != nil
	globalMu.Unlock()
	if retained || globalNFSWriteProbeProcesses.activeCount() != 0 {
		return errors.New("volume resources are still in use; Link settings are saved and pending until the volume can be safely restarted")
	}
	if cfg.FUSEPath == "" || cfg.MountPoint == "" {
		return errors.New("FUSE or NFS mount path cannot be verified")
	}
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("mount absence cannot be verified: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := mounttable.SnapshotFromHelper(ctx, filepath.Join(filepath.Dir(executable), "juicemount-mount-probe"))
	if err != nil {
		return fmt.Errorf("mount absence cannot be verified: %w", err)
	}
	return linkTestMountPathsClear(cfg, snapshot)
}

//export NFSServerLinkTest
func NFSServerLinkTest(configJSON *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("link-test", []string{C.GoString(configJSON)}, nil)
	}
	result := linkTestResult{Addresses: []string{}}
	encode := func() *C.char {
		raw, _ := json.Marshal(result)
		return C.CString(string(raw))
	}
	if configJSON == nil {
		result.Error = "missing configuration"
		return encode()
	}
	var cfg ServerConfig
	if err := json.Unmarshal([]byte(C.GoString(configJSON)), &cfg); err != nil {
		result.Error = "invalid configuration: " + err.Error()
		return encode()
	}
	result.Hostname = cfg.NetHostname
	if cfg.NetControlURL == "" || cfg.NetAuthKey == "" {
		result.Error = "server URL and pairing code are required"
		return encode()
	}
	if cfg.RedisURL == "" {
		result.Error = "Redis endpoint is required to test the remote route"
		return encode()
	}
	if cfg.BucketOverride == "" {
		result.Error = "Object storage endpoint is required to prove all mount traffic uses JuiceMount Link"
		return encode()
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	globalMu.Lock()
	selectedLinkOwner := globalOwner != nil
	globalMu.Unlock()
	if selectedLinkOwner {
		result.Error = "selected volume owner retains the original Link; pairing test cannot create another listener"
		return encode()
	}
	// A first setup may test without stopping anything. A retained or unknown
	// mount must not be torn down just to test newly saved pairing fields.
	if err := linkTestNoMount(cfg); err != nil {
		result.Error = err.Error()
		return encode()
	}
	linkTestMu.Lock()
	defer linkTestMu.Unlock()
	// Without FUSE, an earlier test node owns no mounted data plane. Retire it
	// before testing a changed pairing identity; never do this on a mount.
	if _, err := reusableLinkNode(cfg); err != nil {
		if old := takeGlobalLinkNode(); old != nil {
			old.Stop()
		}
	}
	if err := prepareLinkStateDir(cfg); err != nil {
		result.Error = err.Error()
		return encode()
	}

	// A pairing test is serialized because tsnet owns a persistent machine
	// identity directory. Concurrent Up calls against it corrupt the very state
	// this operation is meant to validate.
	node, err := reusableLinkNode(cfg)
	if err != nil {
		result.Error = err.Error()
		return encode()
	}
	if node == nil {
		node, result.Addresses, err = jmnfs.StartLinkNode(cfg.NetControlURL, cfg.NetAuthKey, cfg.NetHostname, linkStateDir(cfg))
		if err != nil {
			result.Error = err.Error()
			return encode()
		}
		node, err = publishLinkNode(cfg, node)
		if err != nil {
			result.Error = err.Error()
			return encode()
		}
		result.Addresses = node.Addresses()
	} else {
		result.Addresses = node.Addresses()
	}
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 45*time.Second)
	readyAddrs, readyErr := node.WaitReady(readyCtx)
	readyCancel()
	if readyErr != nil {
		result.Error = "paired identity is saved, but JuiceMount Link is not online yet: " + readyErr.Error()
		return encode()
	}
	result.Addresses = readyAddrs

	rtt, err := proveLinkRedisReadiness(&result, func() (time.Duration, error) {
		return linkRedisPingRTT(node, cfg.RedisURL, 12*time.Second)
	})
	if err != nil {
		result.Error = "Link identity is saved, but current authorization/online status could not be verified through Redis on the NAS route: " + err.Error()
		return encode()
	}
	objectRTT, err := node.ProbeHTTP(cfg.BucketOverride, "/minio/health/live", 12*time.Second)
	if err != nil {
		result.RTTMS = rtt.Milliseconds()
		result.Error = "paired and Redis is ready, but object storage failed through the NAS route: " + err.Error()
		return encode()
	}
	result.ObjectStoreReachable = true
	statusCtx, statusCancel := context.WithTimeout(context.Background(), 2*time.Second)
	if transport, statusErr := node.TransportStatus(statusCtx); statusErr == nil {
		result.TransportMode = transport.Mode
	}
	statusCancel()
	uploadMbps, downloadMbps, err := linkRedisDataPlaneBenchmark(node, cfg.RedisURL, linkDataPlaneBenchmarkBytes, 15*time.Second)
	if err != nil {
		result.RTTMS = rtt.Milliseconds()
		result.Error = "paired and endpoints are reachable, but the encrypted data-plane benchmark failed: " + err.Error()
		return encode()
	}
	result.UploadMbps = uploadMbps
	result.DownloadMbps = downloadMbps
	observeLinkDataPlaneDownload(netprofile.Default(), linkDataPlaneBenchmarkBytes, downloadMbps)
	result.BackendReachable = true
	if objectRTT > rtt {
		rtt = objectRTT
	}
	result.RTTMS = rtt.Milliseconds()
	result.OK = true
	netprofile.Default().ObserveRTT(rtt)
	return encode()
}

func startupUnfinishedSpoolRows(db *sql.DB) (int, error) {
	if err := metadata.InitSpoolSchema(db); err != nil {
		return 0, err
	}
	var files, symlinks int
	if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state != ?`, metadata.DrainDone).Scan(&files); err != nil {
		return 0, err
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM pending_symlinks`).Scan(&symlinks); err != nil {
		return 0, err
	}
	return files + symlinks, nil
}

// The acceptance build supplies a temp drainer root without configuring FUSE.
// Production uses the configured path unchanged.
var startupDrainerFuseRoot = func(path string) string { return path }
var startupNFSListener = func(server *jmnfs.Server) error { return server.Start() }

//export NFSServerStart
func NFSServerStart(configJSON *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("start", []string{C.GoString(configJSON)}, nil)
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	return nfsServerStartSerialized(configJSON, nil)
}

//export NFSServerStartAutomatic
func NFSServerStartAutomatic(configJSON *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("start-automatic", []string{C.GoString(configJSON)}, nil)
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	servingDesiredMu.Lock()
	_, err := readServingDesired()
	servingDesiredMu.Unlock()
	if !errors.Is(err, os.ErrNotExist) {
		return C.CString("automatic_start_superseded")
	}
	return nfsServerStartSerialized(configJSON, nil)
}

// The listener's recovery worker may call this once after it has rechecked
// its revision under globalLifecycleMu. It must not recursively take that lock.
func nfsServerStartSerialized(configJSON *C.char, recovery *servingDesiredRecord) *C.char {
	globalMu.Lock()
	defer globalMu.Unlock()
	var linkNode *jmnfs.LinkNode
	linkOwned := false
	linkSucceeded := false
	freshDirect := false // this Start launched the direct helper
	defer func() {
		if !linkSucceeded && freshDirect && globalDirectEngine != nil {
			// A failed start keeps no helper: it would hold the Link proxy
			// ports (and the cache folder) this start is about to release.
			stale := globalDirectEngine
			globalDirectEngine, globalDirectConfig = nil, nil
			globalMu.Unlock()
			engineReach.Store(nil)
			enginehost.StopShadow(stale)
			globalMu.Lock()
		}
		if !linkSucceeded && linkOwned && globalFUSE == nil && globalDirectEngine == nil && globalMountPath == "" && globalNFSController == nil {
			stopLinkNode(linkNode)
		}
	}()

	if globalStopPending || globalNFSController != nil {
		return C.CString("error: previous shutdown is incomplete; retry Stop before starting again")
	}
	if globalServer != nil {
		return C.CString("error: server already running")
	}

	// Reset the /stop gate so the next /stop in this process lifetime
	// actually triggers teardown. Without this, after a Start+Stop+Start
	// cycle the second /stop would CAS-fail and silently no-op.
	stopInProgress.Store(false)

	var cfg ServerConfig
	rawJSON := C.GoString(configJSON)
	if err := json.Unmarshal([]byte(rawJSON), &cfg); err != nil {
		return C.CString(fmt.Sprintf("error: parse config: %v", err))
	}
	spoolConfigured := cfg.spoolConfigured(os.Getenv("JM_SPOOL_ENABLE") == "1")
	if err := cfg.validateReplacementRecoveryConfig(spoolConfigured); err != nil {
		return C.CString("error: " + err.Error())
	}
	cfg = canonicalServerConfig(cfg)
	if err := validateIsolatedServerConfig(cfg); err != nil {
		return C.CString("error: " + err.Error())
	}
	privatePaths, privateMode, privateErr := appisolation.ResolvePaths()
	if privateErr != nil {
		return C.CString("error: " + privateErr.Error())
	}
	// A retained manager still owns the old mount and its recovery work. A
	// new configuration cannot redirect that ownership to another path.
	// Keep EngineLevel cleared in requestedConfig so serving-desired.json,
	// launchd crash recovery, and ownerMode servingConfigDigest stay invariant.
	// fuseReuseConfig preserves whether a Door (>= LevelReads) is required for
	// in-process FUSE manager reuse checks.
	// The exception is direct, which has no mount to come back to.
	ownerMode, scopeErr := selectedOwnerMode()
	if scopeErr != nil {
		return C.CString("error: " + scopeErr.Error())
	}
	level, levelErr := admitEngineLevel(cfg, ownerMode)
	if levelErr != nil {
		jmlog.Error("start refused", "error", levelErr.Error())
		return C.CString("error: " + levelErr.Error())
	}
	requestedConfig, fuseReuseConfig, doorRequired := resolveStartEngineConfigs(cfg, level)
	// Standalone engine-direct has no macFUSE mount: nothing below may find,
	// mount or probe a FUSE path (requestedConfig above keeps the saved one).
	directLevel := level == enginehost.LevelDirect
	if directLevel {
		cfg.FUSEPath = ""
	}
	var selectedOwner *ownerFacade
	var ownerReceipt volumeOwnerReceipt
	logicalRedisURL := cfg.RedisURL // immutable selector before debug/Link proxy rewrites
	// A direct helper kept across a soft stop is reused only by the same
	// configuration at the same level; anything else waits for a full shutdown
	// (a FUSE mount beside it would share its cache folder).
	if globalDirectEngine != nil && (!directLevel || globalDirectConfig == nil || *globalDirectConfig != fuseReuseConfig) {
		return C.CString("error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted")
	}
	if globalFUSE != nil {
		if globalFUSEConfig == nil || *globalFUSEConfig != fuseReuseConfig || (globalEngineDoor != nil) != doorRequired {
			return C.CString("error: volume resources are still in use; saved settings remain pending until the volume can be safely restarted")
		}
		if !globalFUSE.CanReuse(globalFUSEPath, globalRedisURL) {
			return C.CString("error: the current volume is not ready to restart; saved settings remain pending")
		}
	}
	var desiredRevision uint64
	if recovery != nil {
		if recovery.Config != persistableServerConfig(requestedConfig) {
			return C.CString("error: recovery requested configuration changed")
		}
		desiredRevision = recovery.Revision
	} else {
		var desiredErr error
		desiredRevision, desiredErr = beginServingDesired(requestedConfig)
		if desiredErr != nil {
			return C.CString("error: desired serving state unavailable: " + desiredErr.Error())
		}
	}
	// Debug: show what we received from Swift
	jmlog.Info("cbridge received config",
		"fuse_path", cfg.FUSEPath,
		"mount_point", cfg.MountPoint,
		"listen_addr", cfg.ListenAddr,
		"db_path", cfg.DBPath,
		"raw_json_bytes", len(rawJSON))

	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:11049"
	}
	if cfg.MetricsAddr == "" {
		cfg.MetricsAddr = "127.0.0.1:11050"
	}
	helpersReady := globalNFSWriteProbeProcesses.enable(cfg.MountPoint != "")
	globalNFSWriteVerifyArmed.Store(cfg.MountPoint != "" && helpersReady)
	resetNFSWriteReadiness(cfg.MountPoint != "", "waiting for a verified NFS mount")
	if cfg.MountPoint != "" && !helpersReady {
		return C.CString("error: previous NFS write-probe helper is still exiting; retry Start after the stale mount finishes releasing")
	}

	// Capture control-plane identity for /whoami (JM-1). These config values
	// are local to this function; the handler reads them later under globalMu.
	// instance_id is minted+persisted once next to metadata.db.
	globalDBPath = cfg.DBPath
	globalMetricsAddr = cfg.MetricsAddr
	globalVolumeName = filepath.Base(cfg.MountPoint)
	if name := nfsexport.SanitizeName(cfg.VolumeName); name != "" {
		globalVolumeName = name
	}
	globalInstanceID = cplane.LoadOrMintInstanceID(cfg.DBPath)
	// Preserve the configured backend solely for route-policy classification.
	// JM_DEBUG_META_ADDR and JuiceMount Link both replace the runtime endpoint
	// with a loopback proxy; classifying that proxy would report lo0 and erase
	// the tunnel ceiling even though every forwarded byte still traverses utun.
	// This value is never used for a dial or a reachability probe.
	// JM_DEBUG_META_ADDR (dev): rewrite the metadata endpoint ONCE, here at config
	// ingest, so every consumer agrees — the Go metadata client, the reachability
	// probes, AND the juicefs mount args (which are built from this same value).
	// Rewriting only the juicefs URL left the Go client dialling the real LAN
	// address: it was blocked by macOS Local Network Privacy, the backend read as
	// unreachable, and the app took start-while-offline and never mounted FUSE at
	// all — so the proxy saw zero connections. Unset, this is a pure passthrough.
	runtimeRedisURL, routePolicyURL := startRedisURLs(logicalRedisURL)
	cfg.RedisURL = runtimeRedisURL
	globalRedisURL = cfg.RedisURL

	// Initialize structured logging early so all subsequent log lines
	// flow through the JSON sink (and optional log file).
	if err := jmlog.Init(jmlog.Config{
		LogFile: cfg.LogFile,
		Level:   jmlog.ParseLevel(cfg.LogLevel),
	}); err != nil {
		return C.CString(fmt.Sprintf("error: init logger: %v", err))
	}
	jmlog.Info("JuiceMount build", "version", version.Version, "commit", version.Commit)
	jmlog.Info("engine level", "level", level.String())

	// F1 (cellular): the control plane starts FIRST — before FUSE, Redis,
	// sync, pin store, spool, or mount. The menu bar's truth and the pprof
	// endpoints must exist during slow-link startup stalls, not after them.
	// Routes are attached later via RegisterRoutes as subsystems wire up.
	var ms *metrics.Server
	if cfg.MetricsAddr != "" {
		ms = metrics.NewServer(cfg.MetricsAddr, metrics.Default())
		if err := ms.Start(); err != nil {
			jmlog.Warn("metrics server failed to start",
				"addr", cfg.MetricsAddr, "error", err.Error())
			ms = nil
		} else {
			globalMetrics = ms
			jmlog.Info("metrics server listening", "addr", ms.Addr())
		}
	}
	stopEarlyMetrics := func() {
		if globalMetrics != nil {
			globalMetrics.Stop()
			globalMetrics = nil
		}
	}

	// A1 — Pre-mount conflict probe. Inspect the kernel mount table for any
	// foreign owner at the FUSE path or the NFS mount point BEFORE we call
	// juicefs or mount_nfs. The downstream code's "already mounted, reuse"
	// branches deliberately don't distinguish foreign mounts from our own —
	// without this, starting on top of an unrelated disk image mounted at
	// /Volumes/zpool would happily expose that disk via NFS, or worse,
	// blow up later with confusing errors. Refuse early with a clear hint
	// the user can act on. (Mounts we placed are passed through; the existing
	// reuse logic below handles them.)
	if ownerMode {
		// The setup-only Link test can retain a local node without a FUSE
		// generation. Retire that exact test node before the selected owner
		// acquires its state directory and persistent proxy listeners.
		if globalFUSE == nil {
			if setupNode := takeGlobalLinkNode(); setupNode != nil {
				setupNode.Stop()
			}
		}
		var ownerErr error
		if recovery != nil && !selectedOwnerAbandoned(recovery.Owner) {
			selectedOwner, ownerErr = claimServingOwner(requestedConfig, recovery.Owner)
		} else {
			// A fresh Start, or recovery of an original that ended without
			// retirement: selection publishes a successor under the fence.
			selectedOwner, ownerErr = selectServingOwner(requestedConfig)
		}
		// An ambiguous claim still belongs to the selected original. Retain the
		// client identity for the next exact-ID query; never start local Link.
		if selectedOwner != nil {
			globalOwner = selectedOwner
		}
		if ownerErr != nil {
			stopEarlyMetrics()
			return C.CString("error: " + ownerErr.Error())
		}
		ownerReceipt = selectedOwner.claimed
		if desiredRevision != 0 && (recovery == nil || selectedOwner.intent != recovery.Owner) {
			if err := updateServingDesired(desiredRevision, func(r *servingDesiredRecord) error {
				r.Owner = selectedOwner.intent
				return nil
			}); err != nil {
				stopEarlyMetrics()
				return C.CString("error: selected owner could not be bound to desired state: " + err.Error())
			}
		}
		if known, expensive, constrained := hostNetworkCostSnapshot(); known {
			if err := selectedOwner.setCost(expensive, constrained); err != nil {
				stopEarlyMetrics()
				return C.CString("error: selected owner network policy unknown: " + err.Error())
			}
		}
	}
	conflictFUSEPath := cfg.FUSEPath
	if ownerMode {
		conflictFUSEPath = ""
	} // owner selected the physical generation; NFS ownership is still checked
	if errMsg := preMountConflictCheck(conflictFUSEPath, cfg.MountPoint); errMsg != "" {
		jmlog.Error("pre-mount conflict refused", "detail", errMsg)
		stopEarlyMetrics()
		return C.CString("error: " + errMsg)
	}

	// R-4 (start-while-offline): probe the metadata backend ONCE, up front, with
	// a cheap short TCP dial. When it's unreachable (laptop opened on a plane,
	// NAS asleep, router down) startup takes the offline path: skip the
	// synchronous boot-time FUSE mount (which would otherwise stall ~30s on a
	// dead Redis before failing), don't burn ~65s on connect retries, build a
	// deferred Redis client, and pre-engage auto-offline so directory navigation
	// serves from the SQLite mirror while reads fail-fast. The watchdog +
	// reconcile loop recover everything automatically when the backend returns.
	// A reachable backend — the overwhelmingly common case — takes the unchanged
	// online path.
	// V2.3 U3: persisted user-offline intent — the user toggled offline in a
	// previous session and never toggled back, so this session STARTS with
	// the user-offline gates engaged (field report: "clicking the offline
	// toggle doesn't just start it in offline mode"). One menu click returns
	// online (SetOffline clears the marker).
	//
	// Batch-3 adversarial review (HIGH): a persisted-offline boot still
	// PROBES the backend and — when reachable — MOUNTS FUSE. Offline pinned
	// reads REQUIRE the mount: OpenFile's read path opens the FUSE fd and the
	// JuiceFS LRU serves pinned bytes from local SSD, so the original
	// skip-the-probe/skip-the-mount behavior made EVERY pinned-and-ready file
	// unreadable (ENOENT against a plain empty dir) for the entire relaunched
	// offline session — and the U4 watchdog stand-down (correctly) never
	// remounts while the USER flag is held, so nothing recovered it. The
	// original "touches no network at all" goal was WRONG for the same
	// reason: JuiceFS may need its Redis metadata engine for a fresh mount.
	// The bridge metadata client is separate from that physical handshake:
	//   - FUSE activation keys on backendUp (TRUE probed reachability);
	//   - the bridge Redis constructor defers on persisted user-offline intent
	//     even if TCP is reachable, avoiding a blocking protocol PING;
	//   - boot sync/SCAN suppression, the offline read/readdir gates, and
	//     the started_offline banner key on startedOffline (forced below).
	// On a metered link the only added traffic is the 1.5s TCP probe + the
	// possible JuiceFS mount metadata handshake — no data reads (the offline gates
	// refuse un-pinned opens from the first RPC). On a dead link the probe
	// fails fast and boot degenerates to the existing R-4 path.
	//
	// Batch-3 review #7: resolve the marker path via os.UserHomeDir with
	// warn-and-disable — os.Getenv("HOME") made the marker path cwd-relative
	// when HOME was unset (arbitrary in a launchd/daemon context), silently
	// losing the user's offline choice. Unconfigured persistence is the pin
	// package's designed inert mode: degrade loudly and safely.
	if privateMode {
		pin.SetOfflinePersistPath(privatePaths.OfflineIntent)
	} else if home, homeErr := os.UserHomeDir(); homeErr == nil && home != "" {
		pin.SetOfflinePersistPath(filepath.Join(home, ".juicemount", "offline-intent"))
	} else {
		jmlog.Warn("cannot resolve home directory — offline-intent persistence disabled (the offline toggle will not stick across launches)",
			"error", fmt.Sprintf("%v", homeErr))
	}
	bootUserOffline := pin.PersistedOfflineIntent()
	// Batch-3 review #10: a marker that outlived the metadata mirror DB (an
	// app-data reset — including the app's own "Reset local metadata cache" —
	// deletes Application Support but not ~/.juicemount) would make this boot
	// skip the U1 empty-mirror blocking sync and serve a completely EMPTY
	// volume that looks like data loss. Treat the marker as stale when there
	// is nothing to serve: clear it and take the normal online boot.
	if bootUserOffline && pin.DropStaleOfflineIntent(cfg.DBPath) {
		jmlog.Warn("persisted offline intent but the metadata mirror DB is missing/empty (app data reset?) — ignoring the stale marker and booting online",
			"db_path", cfg.DBPath)
		bootUserOffline = false
	}
	if bootUserOffline {
		jmlog.Info("persisted user-offline intent found — starting offline (U3); still probing + mounting FUSE so pinned files stay readable")
	}
	// Bring Link up before the boot probe. tsnet is a userspace network stack,
	// so ordinary TCP dials cannot use its subnet routes; startLink rewrites the
	// Redis and object-store URLs to loopback proxies, while this probe dials the
	// original backend through tsnet to verify the far side is genuinely alive.
	linkProbeURL := cfg.RedisURL
	var linkErr error
	if ownerMode {
		cfg.RedisURL, cfg.BucketOverride = ownerReceipt.RedisURL, ownerReceipt.BucketURL
		cfg.JuiceFSBin = ownerReceipt.JuiceFSBin
		globalFUSEPath = ownerReceipt.MountPath
		globalFUSEMetricsAddr = ownerReceipt.MetricsAddr
		pin.SetFUSEIdentityPath(globalFUSEPath)
		pin.SetBlockCacheMetricsAddr(globalFUSEMetricsAddr)
		cachePolicyFromOwner(ownerReceipt)
	} else {
		linkNode, linkOwned, linkErr = startServingLink(&cfg)
	}
	if linkErr != nil {
		stopEarlyMetrics()
		return C.CString("error: " + linkErr.Error())
	}
	globalRedisURL = cfg.RedisURL
	// The same resolved executable must drive the actual FUSE generation and
	// the cache-layout compatibility probe. A saved reader without it remains
	// locally detached rather than verifying an unrelated Homebrew binary.
	if bin, err := engineLaunchJuiceFS(globalFUSE != nil, globalFUSEBinary, cfg.JuiceFSBin); err != nil {
		stopEarlyMetrics()
		return C.CString("error: " + err.Error())
	} else {
		cfg.JuiceFSBin = bin
	}
	// Resolve the route to the ORIGINAL backend before mount policy is chosen.
	// A system Tailscale route can hide a cellular underlay behind a 2 ms local
	// tunnel endpoint, and Network.framework does not reliably propagate
	// isExpensive through every VPN. Cap automatic policy at Slow whenever the
	// backend itself traverses utun. The lookup is a kernel routing decision and
	// sends no traffic.
	if backendAddr := backendRouteTarget(routePolicyURL); backendAddr != "" {
		if routeErr := resolveAndApplyBackendRouteCeiling(backendAddr, health.ResolveRouteInterface); routeErr != nil {
			jmlog.Warn("could not resolve backend route for startup link ceiling; retaining prior conservative policy",
				"error", routeErr.Error())
		}
	}
	var backendUp bool
	var bootRTT time.Duration
	if ownerMode && ownerReceipt.LinkEnabled {
		proof, proofErr := selectedOwner.startupProbe()
		if proofErr != nil {
			jmlog.Warn("selected owner startup Link proof unavailable", "error", proofErr.Error())
		} else {
			backendUp, bootRTT = proof.BackendUp, time.Duration(proof.ProbeRTTNanos)
			netprofile.Default().ObserveRTT(bootRTT)
			if proof.DownloadMbps > 0 {
				observeLinkDataPlaneDownload(netprofile.Default(), linkDataPlaneBenchmarkBytes, proof.DownloadMbps)
			}
		}
	} else if linkNode == nil {
		backendUp, bootRTT = bootBackendRTT(cfg.RedisURL, 1500*time.Millisecond)
	} else {
		waitForLinkStartupReady(linkNode, 2500*time.Millisecond)
		backendUp, bootRTT = linkBackendReachableRTT(linkNode, linkProbeURL, 1500*time.Millisecond)
		if backendUp {
			uploadMbps, downloadMbps, benchErr := linkRedisDataPlaneBenchmark(linkNode, linkProbeURL, linkDataPlaneBenchmarkBytes, 15*time.Second)
			if benchErr != nil {
				backendUp = false
				jmlog.Warn("JuiceMount Link: encrypted data-plane benchmark failed at startup — taking offline path",
					"error", benchErr.Error())
			} else {
				observeLinkDataPlaneDownload(netprofile.Default(), linkDataPlaneBenchmarkBytes, downloadMbps)
				jmlog.Info("JuiceMount Link: encrypted data-plane benchmark verified at startup",
					"bytes", linkDataPlaneBenchmarkBytes,
					"upload_mbps", uploadMbps, "download_mbps", downloadMbps)
			}
		}
	}
	// V2.3 U2/K2: a link can be reachable-but-useless — the TCP handshake
	// completes inside 1.5s but the RTT is so high that the synchronous
	// online boot (juicefs mount + first syncs) would churn for minutes.
	// Above the threshold, take the SAME start-while-offline path as a dead
	// backend: nav serves from the mirror instantly and the watchdog +
	// reconcile loop bring everything online in the background. Conservative
	// default (tonight's 42ms DERP-relay cellular booted fine in 19s —
	// deferral is for genuinely broken links); JM_BOOT_DEFER_RTT_MS tunes,
	// 0 disables (REVERT_LOG 2026-07-02).
	// Batch-3 adversarial review (HIGH follow-through): the U2 RTT defer is
	// SKIPPED on a persisted-offline (U3) boot. The defer works by fabricating
	// backendUp=false, which skips the boot fm.Mount() — but a U3 session
	// holds the USER offline flag, so the watchdog's gone-branch remount
	// stands down (fuseSkipRemountWhileUserOffline) and FUSE would NEVER
	// mount: the same pinned-files-unreadable failure on a slow-but-alive
	// link. A U3 boot already has everything the defer buys (startedOffline
	// is forced below: no boot sync, offline gates live, banner) EXCEPT the
	// mount skip — which is exactly the part that must not happen.
	//
	// Lossy-link rule (2026-11-11 lab, after-8): one connect sample is not
	// proof of a slow link. One delayed packet on a 200 ms + 1% loss path
	// measured 611 ms against the 500 ms limit, and a cold install started
	// offline with nothing to show. confirmSlowBootRTT re-measures a slow
	// first sample and defers only when the fastest of two or more samples is
	// still over the limit (boot_offline_policy.go).
	bootRTTDeferred := false
	if backendUp && bootRTT > 0 && !bootUserOffline {
		var resample bootRTTSampler
		switch {
		case ownerMode && ownerReceipt.LinkEnabled:
			// The owner proof is one bounded operation that cannot be
			// repeated cheaply: confirmSlowBootRTT then defers only far over
			// the limit.
		case linkNode == nil:
			resample = func() (bool, time.Duration) {
				return bootBackendRTT(cfg.RedisURL, 1500*time.Millisecond)
			}
		default:
			resample = func() (bool, time.Duration) {
				rtt, err := linkRedisPingRTT(linkNode, linkProbeURL, 1500*time.Millisecond)
				if err != nil {
					return false, 0
				}
				netprofile.Default().ObserveRTT(rtt)
				return true, rtt
			}
		}
		threshold := bootDeferThreshold()
		first := bootRTT
		best, slow, samples := confirmSlowBootRTT(first, threshold, resample)
		bootRTT = best
		if slow {
			// Review fix (HIGH): do NOT just flip backendUp — a
			// reachable-but-slow backend ANSWERS the single connect attempt,
			// which would leave startedOffline=false and produce the worst
			// of both worlds (no offline gating, NFS serving over an
			// unmounted FUSE, and a fresh-install boot blocking on a
			// synchronous SCAN over the terrible link). Carry the decision
			// and force the FULL offline-start semantics after the connect
			// block below.
			backendUp = false
			bootRTTDeferred = true
			jmlog.Warn("backend reachable but RTT above boot-defer threshold — forcing the start-while-offline path (U2)",
				"rtt_ms", best.Milliseconds(), "first_rtt_ms", first.Milliseconds(),
				"samples", samples, "threshold_ms", threshold.Milliseconds())
		} else if samples > 1 {
			jmlog.Info("boot RTT sample over the defer threshold was not confirmed — starting online",
				"first_rtt_ms", first.Milliseconds(), "best_rtt_ms", best.Milliseconds(),
				"samples", samples, "threshold_ms", threshold.Milliseconds())
		}
	}

	// Mount JuiceFS FUSE if not already mounted. This is what the standalone
	// CLI (cmd/jm5/main.go) does on startup; the c-archive bridge needs to do
	// it too, otherwise NFS will be pointing at an empty directory.
	//
	// Idempotent path: if a FUSE mount already exists at cfg.FUSEPath (e.g.
	// from a previous soft-stopped Start within this process), skip the
	// juicefs invocation entirely. FUSEManager.Mount() also handles this
	// internally, but we want to avoid even creating a second monitor
	// goroutine for the same mount.
	//
	// S1 (2026-07-02): this block, metadata.Open(), and connectRedisWithRetry
	// are mutually independent (the mount needs only cfg + backendUp; connect
	// needs only the opened store), so they are run CONCURRENTLY and JOINED
	// before srv.Start(). No semantic change — identical work, identical
	// causal order (store→connect stays serial; the mount overlaps both),
	// only the ~1.4-7s fm.Mount() and the ~6s Open+~2s connect now overlap
	// instead of stacking (the ~16s serial boot → ~max(mount, open+connect)).
	// Extracted into a closure so the parallel and serial (JM_BOOT_PARALLEL=0
	// kill switch) paths share ONE copy of the mount logic verbatim. Runs
	// under the already-held globalMu; the only global it writes (globalFUSE /
	// globalFUSEPath / globalFUSEMetricsAddr) is disjoint from the store lane's
	// globalStore, and the parent blocks on the join before any other code
	// reads them, so there is no added race.
	bootFUSEReady := false
	var generationErr error
	mountFUSE := func() {
		if directLevel {
			// A FUSE session before this one must not leave its mount identity
			// (a plain directory now) or metrics endpoint behind.
			pin.SetFUSEIdentityPath("")
			if ownerMode {
				// The owner mounts nothing at this level; this only arms its stop.
				if _, err := selectedOwner.activate(backendUp); err != nil {
					generationErr = fmt.Errorf("selected volume owner activation: %w", err)
					return
				}
			}
			linkRTT := linkMountRTT(linkNode, linkProbeURL)
			if ownerMode && ownerReceipt.LinkEnabled {
				linkRTT = selectedOwner.linkRTT
			}
			if mb, perr := strconv.Atoi(cfg.CacheSize); globalDirectEngine == nil && perr == nil && mb > 0 {
				pin.SetCacheBudgetBytes(int64(mb) << 20) // until the helper's own policy is known, as before a mount
			}
			volumeCfg := cfg
			fresh, err := startEngineDirectLocked(cfg, privatePaths.FUSELog, func() health.FUSEConfig {
				return volumeFUSEConfig(volumeCfg, privatePaths.CacheBase, routePolicyURL, savedPinnedBytes(volumeCfg.DBPath), linkRTT)
			}, fuseReuseConfig)
			if err != nil {
				generationErr = err
				return
			}
			freshDirect = freshDirect || fresh
			return
		}
		if cfg.FUSEPath == "" {
			return
		}
		if ownerMode {
			r, mountErr := selectedOwner.activate(backendUp)
			if mountErr != nil {
				generationErr = fmt.Errorf("selected original FUSE activation: %w", mountErr)
				return
			}
			globalFUSEPath, globalFUSEMetricsAddr = r.MountPath, r.MetricsAddr
			pin.SetFUSEIdentityPath(r.MountPath)
			pin.SetBlockCacheMetricsAddr(r.MetricsAddr)
			cachePolicyFromOwner(r)
			bootFUSEReady = fuseLooksHealthy(r.MountPath)
			return
		}
		// A same-manager restart can reuse its exact child and configuration.
		// Failed health is not authority to discard that manager or force a
		// replacement mount; its existing recovery loop retains responsibility.
		if globalFUSE != nil {
			bootFUSEReady = fuseLooksHealthy(globalFUSEPath)
			return
		}
		var door *enginehost.Door
		if doorRequired {
			if door = prepareEngineDoor(cfg); door == nil {
				generationErr = fmt.Errorf("engine level %s: no private folder for its socket", level)
				return
			}
		}
		fuseCfg := volumeFUSEConfig(cfg, privatePaths.CacheBase, routePolicyURL, savedPinnedBytes(cfg.DBPath), linkMountRTT(linkNode, linkProbeURL))
		fuseCfg.EngineDoor = door
		fm, err := health.NewGenerationFUSEManager(fuseCfg)
		if err != nil {
			if door != nil {
				door.Close()
			}
			generationErr = fmt.Errorf("reserve FUSE generation: %w", err)
			return
		}
		physicalFUSEPath := fm.MountPoint()
		globalFUSEPath = physicalFUSEPath
		pin.SetFUSEIdentityPath(physicalFUSEPath)
		// Pin-capacity baseline (audit fix v2, 2026-07-14): record the
		// CONFIGURED budget before any mount attempt so the capacity
		// verdict caps correctly on EVERY mount path (inline success,
		// launch-fail → watchdog remount, adopt-existing). The
		// inline-success branch below refines it with the effective
		// (possibly auto-expanded) value; watchdog paths keep this
		// config baseline — the user's intent and the right ceiling
		// for pin math. Live gap: first deploy only wired the inline
		// branch and a watchdog-remounted boot reported budget 0.
		if mb, perr := strconv.Atoi(cfg.CacheSize); perr == nil && mb > 0 {
			pin.SetCacheBudgetBytes(int64(mb) << 20)
		}
		// Tell the block-cache scraper where the FUSE daemon's prometheus
		// /metrics endpoint is so /cache-status can report the TRUE on-disk
		// block-cache size (juicefs_blockcache_bytes) as cache_used_bytes.
		globalFUSEMetricsAddr = fm.EffectiveMetricsAddr()
		pin.SetBlockCacheMetricsAddr(globalFUSEMetricsAddr)
		// Start the watchdog and register globalFUSE UNCONDITIONALLY —
		// even if the initial mount fails (a transient backend blip at
		// launch). Pre-2026-05-29 this returned before StartMonitor() on
		// failure, so a launch-time error — especially on a restart that
		// had just Stopped the previous watchdog (see line ~208) — left the
		// app with NO FUSE self-heal at all. The watchdog retries once the
		// backend is reachable; registering globalFUSE keeps a later retry
		// from leaking a second monitor goroutine.
		// R-4: skip the SYNCHRONOUS boot-time mount when the backend is
		// unreachable. juicefs mount needs Redis as its metadata engine, so
		// fm.Mount() would block up to ~30s before failing — the dominant
		// offline-boot stall. We still StartMonitor + register globalFUSE so
		// the watchdog mounts it the moment the backend returns (the same
		// self-heal path a failed mount already relies on).
		var mountErr error
		if backendUp {
			mountErr = fm.Mount()
		}
		fm.StartMonitor()
		globalFUSE = fm
		globalEngineDoor = door
		globalFUSEBinary = cfg.JuiceFSBin
		globalFUSEConfig = &fuseReuseConfig
		if !backendUp {
			jmlog.Warn("deferred FUSE mount — backend unreachable at startup; the watchdog will mount it once the backend returns",
				"path", physicalFUSEPath)
		} else if mountErr != nil {
			// Keep the startup control plane available for diagnostics. A
			// consumed generation cannot be reused by the watchdog; a failure
			// before launch may still be retried at this reserved path.
			if fm.GenerationAttempted() {
				jmlog.Error("juicefs FUSE launch failed after generation was consumed — automatic replacement blocked pending safe settlement",
					"error", mountErr.Error(), "path", physicalFUSEPath)
			} else {
				jmlog.Error("juicefs FUSE mount failed before child launch — watchdog may retry the reserved generation",
					"error", mountErr.Error(), "path", physicalFUSEPath)
			}
		} else {
			bootFUSEReady = true
			// Note: FUSEManager.Mount may have auto-expanded CacheSize. Log
			// the *effective* config from the mount, not the user input —
			// otherwise the user reads "100 GiB" and is confused why the
			// daemon was actually launched with 800 GiB.
			jmlog.Info("juicefs FUSE mounted",
				"path", physicalFUSEPath,
				"effective_cache_size_mb", fm.EffectiveCacheSize(),
				"free_space_ratio", serve.DefaultFreeSpaceRatio)
			// Pin-capacity audit (2026-07-14): the user's cache budget is a
			// hard ceiling on what juicefs will keep resident — capacity
			// verdicts must cap at it, or a budget-exceeding pin set is
			// approved and then perpetually evicted.
			if mb, perr := strconv.Atoi(fm.EffectiveCacheSize()); perr == nil && mb > 0 {
				pin.SetCacheBudgetBytes(int64(mb) << 20)
			}
		}
	}

	// openStore opens the metadata store. Fatal on error (as before): a caller
	// with no store cannot serve nav. The connect lane runs AFTER this (it
	// needs the opened store), so store→connect stays serial; only the mount
	// overlaps them. (Link node startup moved above the probe — T2.2.)
	var unfinishedSpoolRows int
	openStore := func() (*metadata.Store, error) {
		// Open metadata store. metadata.Open reconciles any interrupted archive
		// journal under the shared store flock before SQLite opens the file.
		// If this fails, leave FUSE mounted — the next Start can pick it up.
		// Tearing FUSE down here would force an admin password prompt on the
		// next attempt, which is hostile.
		store, err := metadata.Open(cfg.DBPath)
		if err != nil {
			return nil, err
		}
		unfinishedSpoolRows, err = startupUnfinishedSpoolRows(store.DB())
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("inspect local write spool before serving: %w", err)
		}
		if err := store.CheckSpoolRecovery(); err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("inspect spool publication before serving: %w", err)
		}
		return store, nil
	}

	// Retry schedule for an ONLINE boot: 5 attempts, with 1s, 2s, 4s,
	// and 8s sleeps plus up to 10s per protocol PING (~65s nominal total).
	// A user-OFFLINE or slow-link boot does not call the
	// connected constructor at all. The up-front probe has already made the
	// policy decision, and metadata.NewRedisClient performs a second PING with
	// a 10s deadline. On an 800ms shaped link that redundant PING added 9.1s
	// before the cached namespace could be published. Build the lazy deferred
	// client instead; rc.Start owns background reconnection as before.
	connectAttempts := 5

	// Refuse a different saved selector and initialize the path admission
	// index before either parallel mount effect. Connection still overlaps the
	// mount; only the local Store open moves ahead of both lanes.
	store, openErr := openStore()
	if openErr != nil {
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: open store: %v", openErr))
	}
	globalStore = store
	// Is there a saved file list to serve while offline? Only the status uses
	// this: an offline start with no list says so. It does NOT cancel the U2
	// defer — an online boot over a slow link runs qualification, the mount
	// and the connect synchronously, then a BLOCKING first SCAN for an empty
	// mirror (minutes on a big volume). Offline-first plus the qualified
	// replay (metadata.RedisClient) loads the list as soon as the backend is
	// checked. An error reads as "has entries" (the old status).
	mirrorHasEntries := true
	if has, hasErr := store.HasEntries(); hasErr != nil {
		jmlog.Warn("could not check for a saved file list at startup", "error", hasErr.Error())
	} else {
		mirrorHasEntries = has
	}
	if !backendUp {
		jmlog.Warn("metadata backend unreachable at startup — taking the start-while-offline path (serving cached navigation; reads resume when the backend returns)",
			"backend", "redis", "saved_file_list", mirrorHasEntries)
	}
	cachePaths, pathErr := metadata.OpenCachePathEligibility(store)
	if pathErr != nil {
		_ = store.Close()
		globalStore = nil
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: cache path eligibility: %v", pathErr))
	}
	cacheOpts, optsErr := redisurl.Parse(cfg.RedisURL)
	if optsErr != nil {
		_ = store.Close()
		globalStore = nil
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: cache Redis endpoint: %v", optsErr))
	}
	cacheStateDir, stateErr := cacheSessionStateDir(cfg.DBPath)
	if stateErr != nil {
		_ = store.Close()
		globalStore = nil
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: cache state directory: %v", stateErr))
	}
	selection := []string{requestedConfig.BucketOverride, requestedConfig.NetControlURL, requestedConfig.NetNASAddr}
	cacheOwner, cacheErr := newBridgeCacheOwner(store, logicalRedisURL, selection, cacheOpts, cacheStateDir, cfg.JuiceFSBin)
	if cacheErr != nil {
		_ = store.Close()
		globalStore = nil
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: bind selected cache volume: %v", cacheErr))
	}
	globalCacheOwner = cacheOwner
	var rc *metadata.RedisClient
	var connectErr error
	connectBootRedis := func() {
		rc, connectErr = redisClientForBoot(cfg.RedisURL, store, backendUp, bootUserOffline, connectAttempts)
	}
	if os.Getenv("JM_BOOT_PARALLEL") == "0" {
		mountFUSE()
		connectBootRedis()
	} else {
		var mountWG sync.WaitGroup
		mountWG.Add(1)
		go func() { defer mountWG.Done(); mountFUSE() }()
		connectBootRedis()
		mountWG.Wait()
	}

	if generationErr != nil {
		cacheOwner.stop()
		globalCacheOwner = nil
		if rc != nil {
			rc.Stop()
		}
		if store != nil {
			_ = store.Close()
			globalStore = nil
		}
		stopEarlyMetrics()
		return C.CString("error: " + generationErr.Error())
	}
	// Every FUSE consumer below this join receives the physical path. The
	// requested configuration above remains unchanged for equality/reuse.
	if globalFUSE != nil || selectedOwner != nil {
		cfg.FUSEPath = globalFUSEPath
	}
	if rc == nil {
		cacheOwner.stop()
		globalCacheOwner = nil
		store.Close()
		globalStore = nil
		stopEarlyMetrics()
		return C.CString(fmt.Sprintf("error: redis: %v", connectErr))
	}

	startedOffline := !backendUp
	// Batch-3 adversarial review #8: carry a per-cause reason for the
	// "started_offline:" status instead of always reusing the R-4 constant —
	// a deliberate user-offline relaunch was reported to Swift (and os_log'd)
	// as "backend unreachable at launch", a false causal story, and the U2
	// slow-backend defer claimed "unreachable" while its own SetAutoOffline
	// reason said "responding slowly".
	startOfflineReason := offlineStartReason
	if bootRTTDeferred {
		startOfflineReason = "backend responding slowly — started offline; recovering in background"
	}
	if err := connectErr; err != nil {
		// redisClientForBoot has already replaced a failed connected client with
		// a lazy deferred one. This error is retained only as the diagnostic that
		// explains why an otherwise-online boot changed modes.
		startedOffline = true
	}
	if startedOffline {
		// No saved file list: say so in the status instead of letting the
		// empty volume look like every file is missing.
		startOfflineReason = startOfflineReasonFor(startOfflineReason, mirrorHasEntries)
		detail := "boot reachability probe classified the backend unavailable"
		if connectErr != nil {
			detail = connectErr.Error()
		} else if bootRTTDeferred {
			detail = fmt.Sprintf("measured RTT %dms exceeded the boot threshold", bootRTT.Milliseconds())
		}
		jmlog.Warn("started offline — serving cached navigation; backend recovery continues in background",
			"reason", detail)
		// Engage offline mode NOW (don't wait the reachability debounce) so the
		// open/read gates AND the readdir empty-fast path are live from the first
		// RPC. connected=false on the deferred client also suppresses phantom
		// pruning while the backend is absent.
		pin.SetAutoOffline(true, startOfflineReason)
	}
	// V2.3 U3: persisted USER intent — engage the user flag (not auto), so
	// U4's watchdog stand-down holds and only an explicit toggle clears it.
	// Batch-3 review (HIGH): when the backend was reachable, FUSE is ALREADY
	// mounted above (the mount keys on backendUp, never on user intent) —
	// this block only engages the gates/banner and suppresses the boot sync,
	// so pinned files stay readable through the whole offline session.
	if bootUserOffline {
		startedOffline = true
		startOfflineReason = "offline mode is on (your setting from last session)"
		if !mirrorHasEntries {
			startOfflineReason = "offline mode is on (your setting from last session), and this Mac has no saved file list yet. Turn offline mode off to load files"
		}
		pin.SetOffline(true)
	}
	if startedOffline {
		offlineBootAt.Store(time.Now().UnixNano())
	} else {
		offlineBootAt.Store(0)
	}
	if selectedOwner != nil {
		if err := selectedOwner.syncOffline(); err != nil {
			cacheOwner.stop()
			globalCacheOwner = nil
			rc.Stop()
			_ = store.Close()
			globalStore = nil
			stopEarlyMetrics()
			return C.CString("error: selected owner offline state unknown: " + err.Error())
		}
	}
	globalRC = rc
	// Capture bounded post-commit metadata hints even if boot SyncOnce runs
	// before the NFS handler exists. Work starts only after spool recovery.
	rc.SetCacheCandidateSink(cacheOwner.offerCandidate)
	rc.SetBackendQualified(false)
	cacheOwner.rc.Store(rc)
	cacheOwner.session.SetOnline(!startedOffline)
	if !startedOffline {
		qualifyCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if err := cacheOwner.session.Qualify(qualifyCtx); err != nil {
			if isVolumeUUIDMismatch(err) {
				jmlog.Warn("volume UUID changed (NAS may have been re-created or reformatted); keeping local mirror safe until archived", "error", err.Error())
			} else {
				jmlog.Warn("cache backend qualification unavailable; serving local mirror", "error", err.Error())
			}
		}
		cancel()
	}

	// QA-30 (2026-05-25): give the reconcile loop the path config it needs
	// for pin-filter normalization (mountpoint-prefixed pin paths vs
	// internal metadata paths) and per-path FUSE Lstat verification of
	// prune candidates. Both are essential to prevent ESTALE on still-
	// valid files; SetPathConfig MUST happen before rc.Start launches the
	// reconcile goroutine below.
	rc.SetPathConfig(cfg.MountPoint, cfg.FUSEPath)
	// LB-4: user-tunable reconcile cadence. Must land before rc.Start()
	// (reconcileLoop snapshots the interval once); 0/absent keeps the
	// 30 s default.
	rc.SetReconcileInterval(cfg.reconcileInterval())

	// [JM6 tier-1.8/1.9] Reachability monitor against the metadata
	// host. Probes (TCP connect + Redis PING) at a 2 s cadence and
	// transitions reachable→unreachable after backendFailuresToOffline
	// consecutive failures; the second is a 250 ms confirm probe. LAN
	// detection is 4-8 s: ~4.3 s with no recent traffic, ~8.3 s in normal
	// use, when recent Redis replies or drains hold off failures for the
	// 4 s liveness window. That is above the original 5 s tier-1.8 target;
	// the trade is deliberate (a lossy WAN flapped offline 38 times in
	// 80 minutes with the 1-failure policy). See docs/TUNING/REVERT_LOG.md
	// 2026-11-11. Its OnChange callback (cacheOwner.reachChanged) engages
	// and lifts auto-offline.
	reachURL := cfg.RedisURL
	if linkNode != nil || (ownerMode && ownerReceipt.LinkEnabled) {
		// The proxy listener is local and therefore reachable even while Link's
		// far-side route is down. Probe the original NAS endpoint through the
		// Link dialer so recovery/offline transitions describe the real encrypted
		// data plane and never clear offline merely because 127.0.0.1 accepted.
		reachURL = linkProbeURL
	}
	if reachAddr, _, _ := metadata.ParseRedisURL(reachURL); reachAddr != "" {
		// Feed successful-probe RTT into the network-profile link estimator so
		// adaptive readahead can bootstrap link class (fast LAN vs slow WAN)
		// before any throughput sample arrives (internal/netprofile).
		reachOpts := []health.ReachabilityOption{
			health.WithFailureThreshold(backendFailuresToOffline),
			health.WithRTTObserver(netprofile.Default().ObserveRTT),
			health.WithInitialRTT(bootRTT),
			// Drain-liveness false-flap override (task #66 salvage, NFSv3
			// sprint): a completed drain (a MinIO PUT that landed) is positive
			// proof the backend is reachable over the SAME link the probe
			// dials. When the drainer saturates the uplink, a cold probe SYN
			// can queue behind its bulk PUT traffic and exceed the dial
			// timeout — a FALSE "unreachable" that would arm the 18s
			// offline-engage deferral and (pre-fix) let a reconcile prune real
			// files mid-copy. This hook reports the age of the last proven
			// drain; the monitor suppresses a probe FAILURE while that age is
			// within ~2*baseInterval. Review fix (phase-1 adversarial review):
			// the hook runs on the reachability prober's goroutine — taking
			// globalMu here would block the ENTIRE offline-detection loop for
			// as long as NFSServerStart holds globalMu (its whole body, which
			// includes this very Reachability.Start), freezing offline
			// detection exactly during start-while-offline. Read the drainer
			// through a dedicated atomic instead (LastDrainSuccess is
			// internally synchronized). Nil (spool disabled / server stopped)
			// → MaxInt64 sentinel → the override never fires.
			health.WithLivenessHook(func() time.Duration {
				d := globalDrainerAtomic.Load()
				if d == nil {
					return time.Duration(math.MaxInt64)
				}
				last := d.LastDrainSuccess()
				if last.IsZero() {
					return time.Duration(math.MaxInt64)
				}
				return time.Since(last)
			}),
			// Any Redis reply on the metadata or cache-reader clients is proof
			// the backend link works (internal/liveness). On a lossy WAN a
			// probe can lose a packet while reads and lookups keep flowing;
			// this keeps that probe failure from taking the volume offline.
			// JM_REACH_REDIS_LIVENESS=0 turns this proof off (nil hook).
			health.WithLivenessHook(liveness.ReachabilityHook()),
		}
		if linkNode != nil {
			reachOpts = append(reachOpts, health.WithDialContext(linkNode.DialContext))
		} else if ownerMode && ownerReceipt.LinkEnabled {
			reachOpts = append(reachOpts, health.WithProbe(func(ctx context.Context) (time.Duration, error) {
				proof, err := selectedOwner.client.probe(ctx)
				if err != nil {
					return 0, err
				}
				return time.Duration(proof.ProbeRTTNanos), nil
			}))
		}
		globalReach = health.NewReachability(reachAddr, reachOpts...)
		globalReach.EndCallsWhenGone(health.ServerGonePath(cfg.DBPath)) // before the first OnChange
		globalReach.OnChange(cacheOwner.reachChanged)
		if directLevel {
			attachEngineDirectReach()
		}
		// R-4: if we started offline, seed the monitor "unreachable" so the FIRST
		// successful probe is a real unreachable→reachable transition that fires
		// the OnChange(true) branch above → pin.SetAutoOffline(false) + TriggerSync.
		// Without this the monitor boots "presumed reachable" and a backend that
		// returns quickly never transitions, leaving the boot-engaged offline mode
		// stuck on. Must precede Start() (it seeds the state the first probe moves off).
		if startedOffline {
			globalReach.SeedUnreachable()
		}
	}

	// [metadata keyspace push] Wire the class-gating signals BEFORE rc.Start so
	// the keyspace loop (started inside Start unless JM_METADATA_KEYSPACE_PUSH=0)
	// can class-gate its rare-backstop cadence + coalescer from launch.
	// Review fix (phase-1 adversarial review): the reachability signal is
	// wired UNCONDITIONALLY — RecentlyDegraded's reachableNow() gate (the G2
	// b.1 false-flap prune protection) must be live in every config, not
	// only when the push is enabled. Only the NetWatcher (active-interface
	// NAME signal, an extra 1s-poll goroutine) stays push-gated; with a nil
	// interface fn, class-gating falls back to JM_WAN_MODE + a WiFi default
	// — safe and link-sparing, byte-identical to before for push-off.
	var reachFn func() bool
	if globalReach != nil {
		reachFn = globalReach.Reachable
	}
	var ifaceFn func() string
	if metadata.KeyspacePushEnabled() {
		// G8 (task #81): classify by the route to the BACKEND, not the default
		// route. Proven live 2026-07-02 (hotspot + Tailscale): the NAS route was
		// utun6 but the default-route heuristic reported en0, so currentLinkClass
		// said WiFi on a metered tunnel — G7's SCAN budget used 120s instead of
		// 300s, the SCAN never finished, engagement never ENABLED, and the 60s
		// retry loop burned the metered link (also mis-gated G6's deferral, the
		// backstop cadence, and the coalescer). WithBackendTarget makes the
		// watcher resolve the interface the kernel routes to the Redis host
		// (connected-UDP trick, no probe traffic; resolver failure falls back to
		// the old default-route behavior — see health/netwatch.go). JM_WAN_MODE /
		// JM_NET_FORCE_CLASS override precedence is untouched: those are consulted
		// in metadata.currentLinkClass / netprofile BEFORE this signal.
		var opts []health.NetWatcherOption
		backendAddr := backendRouteTarget(routePolicyURL)
		if backendAddr != "" {
			opts = append(opts, health.WithBackendTarget(backendAddr))
		}
		globalKeyspaceNetWatcher = health.NewNetWatcher(1*time.Second, opts...)
		if backendAddr != "" {
			// The ceiling follows the backend-route lookup itself, not the
			// default-route guess the watcher reports when a lookup fails: a
			// failed lookup takes the fallback the mount also takes
			// (health.RouteCeiling). Start reports the first result.
			globalKeyspaceNetWatcher.OnBackendRoute(applyBackendRouteResult)
		} else {
			// No usable backend address (malformed URL): the default route
			// is the only signal, as before.
			globalKeyspaceNetWatcher.OnChange(func(_, current string) {
				applyBackendRouteCeiling(current)
			})
		}
		globalKeyspaceNetWatcher.Start()
		if backendAddr == "" {
			applyBackendRouteCeiling(globalKeyspaceNetWatcher.ActiveInterface())
		}
		ifaceFn = globalKeyspaceNetWatcher.ActiveInterface
	}
	metadata.SetClassSignals(ifaceFn, reachFn)

	// Initial sync. R-4: skip when started offline — it would only fail against
	// the dead backend. rc.Start() still launches the reconcile loop, which flips
	// connected=true and catches up the mirror on its first success once the
	// backend returns.
	//
	// V2.3 U1 (serve-first boot, field report "5+ min to first items"): the
	// full-tree SyncOnce used to BLOCK here, ahead of the NFS server and the
	// control plane — 136s of empty Finder over a cellular relay (measured
	// 2026-07-02: mount up in 5s, everything else waiting on this call). The
	// mirror is already RAM-hydrated from disk (metadata.Open→rebuildCaches),
	// so serving it immediately is exactly what offline mode already does;
	// the sync runs in the background (syncMu single-flights it against the
	// reconcile loop) and IsSyncing drives the "Rebuilding index…" indicator.
	// Blocking is kept for: (a) an EMPTY mirror (fresh install / wiped DB) —
	// there is nothing to serve and an empty Finder tree is worse than a
	// short wait; (b) JM_BOOT_SYNC_FIRST=1 (kill switch, restores the old
	// ordering; REVERT_LOG 2026-07-02).
	// Review fix (G6/U1 adversarial review): the background sync must not
	// reach its prune pass before the prune guards are wired — SetPinChecker
	// (Layer C) and SetSpoolGuard (Layer D) are installed further down in
	// this function. bootSyncWired is closed by the deferred call on EVERY
	// exit path (success = all wiring done; error = rc is being torn down
	// and the goroutine's SyncOnce fails harmlessly), so the goroutine can
	// never run a guard-less prune and never leaks.
	bootSyncWired := make(chan struct{})
	defer close(bootSyncWired)
	if !startedOffline {
		// C1 (2026-07-02): skip the boot SCAN entirely when the mirror is fresh
		// AND keyspace push is engaged. In that config the PSUBSCRIBE gap-fill +
		// the periodic backstop already guarantee convergence, so a full boot
		// SCAN over a recently-synced mirror is redundant work (the 174s
		// "Rebuilding index…" spinner over a cellular relay). ShouldSkipBootSync
		// fails safe on a first-run/wiped mirror (no persisted last_sync_time),
		// on push-off, on a stale timestamp, and under the JM_BOOT_SYNC_SKIP=0
		// kill switch — every one of those falls through to today's behavior
		// below. We deliberately do NOT stamp lastSyncStartedAt here, so
		// IsSyncing() stays false and G7's /activity never shows "Rebuilding
		// index…" for a skipped boot. rc.Start() below still launches the
		// reconcile + keyspace loops as normal.
		if rc.ShouldSkipBootSync() {
			jmlog.Info("boot SCAN skipped — mirror fresh + push engaged; PSUBSCRIBE + backstop carry deltas")
		} else {
			bootSyncBlocking := os.Getenv("JM_BOOT_SYNC_FIRST") == "1"
			if !bootSyncBlocking {
				if n, cErr := store.Count(); cErr != nil || n == 0 {
					bootSyncBlocking = true
				}
			}
			if bootSyncBlocking {
				if err := rc.SyncOnce(); err != nil {
					jmlog.Warn("initial sync failed", "error", err.Error())
				}
			} else {
				go func() {
					<-bootSyncWired
					t0 := time.Now()
					jmlog.Info("initial metadata sync running in background (serve-first boot)")
					if err := rc.SyncOnce(); err != nil {
						jmlog.Warn("background initial sync failed — reconcile loop retries",
							"error", err.Error())
						return
					}
					jmlog.Info("background initial sync complete",
						"duration_ms", time.Since(t0).Round(time.Millisecond).Milliseconds())
				}()
			}
		}
	}
	rc.Start()

	// Cache admission, saved Reader and handler attach below are completed
	// before either Session or Reachability starts background callbacks.

	// NFS server
	var srv *jmnfs.Server
	if directLevel {
		srv = jmnfs.NewServerWithOptions(nfsServerConfig(cfg), store, jmnfs.WithEngine(jmnfs.NewDirectEngine(globalDirectEngine)))
	} else if !ownerMode && doorRequired && cfg.FUSEPath != "" {
		hybrid := jmnfs.NewHybridEngine(
			jmnfs.NewFUSEEngine(cfg.FUSEPath),
			globalEngineDoor,
			engineHybridOptions(level)...,
		)
		srv = jmnfs.NewServerWithOptions(nfsServerConfig(cfg), store, jmnfs.WithEngine(hybrid))
	} else {
		srv = jmnfs.NewServer(nfsServerConfig(cfg), store)
	}

	// NewServer prepares the handler without opening the listener. Wire every
	// dependency before Start so the first accepted RPC cannot race partially
	// initialized cache/Redis/presence state.
	h := srv.Handler()
	cacheOwner.attach(rc, h, cachePaths)
	jmlog.Info("STARTUP-TRACE: B-post-cacheReader")
	h.SetRedisClient(rc)
	// Persistence belongs to the selected cache session and is available
	// independently of thumbnail hydration. Load before listener publication.
	if cfg.DBPath != "" && cfg.DBPath != ":memory:" {
		h.SidecarPersistEnable(filepath.Join(cacheStateDir, "sidecars.gob"))
	}
	jmlog.Info("STARTUP-TRACE: C-post-redisClient")
	pt := jmnfs.NewPresenceTracker(rc.RawDB())
	jmlog.Info("STARTUP-TRACE: D-post-presenceTracker")
	h.SetPresence(pt)
	jmlog.Info("STARTUP-TRACE: E-post-globalMu")

	// This local atomic lets the FUSE watchdog notify the health monitor after
	// a verified remount without taking globalMu. Taking globalMu here can
	// deadlock shutdown: Stop holds it while waiting for the watchdog to exit.
	// The closure owns this pointer for the lifetime of the FUSE manager.
	var fuseRecoveryMonitor atomic.Pointer[health.HealthMonitor]
	var spoolStartupReady atomic.Bool
	if globalFUSE != nil || selectedOwner != nil {
		reachability := globalReach
		applyOwnerRemount := func() bool {
			closed, marked := h.FlushStaleFDs()
			jmlog.Info("fd pool flushed after FUSE remount (#12)",
				"closed_idle", closed, "marked_stale_held", marked)
			if !spoolStartupReady.Load() {
				return false
			}
			// A deferred/failed boot mount deliberately leaves the NFS listener
			// closed. Start it only after the watchdog has verified FUSE, then
			// give absent-mount recovery the actual bound address. Start is
			// idempotent, so ordinary remounts keep the existing listener.
			if err := startupNFSListener(srv); err != nil {
				jmlog.Error("nfs listener failed to start after FUSE recovery",
					"error", err.Error())
				return false
			}
			// A verified FUSE remount is the second half of recovery. Lift only
			// the automatic cached-only gate (never the user's explicit Offline
			// choice) once the metadata path is also known reachable.
			cacheOwner.recoverIfSafe(func() bool {
				return reachability == nil || reachability.Reachable()
			}, cfg.FUSEPath)
			if mon := fuseRecoveryMonitor.Load(); mon != nil {
				mon.SetNFSServerAddr(srv.Addr())
				mon.RecoverAbsentNFSNow()
			}
			return true
		}
		if selectedOwner != nil {
			globalOwnerLoop = startOwnerCallbackLoop(selectedOwner, applyOwnerRemount, func(mode string) {
				cacheOwner.transportChanged(mode, func() bool { return reachability == nil || reachability.Reachable() })
			})
		} else {
			globalFUSE.SetOnRemount(func() { applyOwnerRemount() })
		}
	}
	// Never accept NFS requests against a path whose JuiceFS identity has not
	// been verified. The recovery callback above starts the listener after a
	// deferred FUSE mount succeeds. NFS-only/server deployments have no FUSE
	// dependency and continue to start immediately.
	listenerBackingReady := bootFUSEReady
	if !listenerBackingReady && cfg.FUSEPath != "" && fuseLooksHealthy(cfg.FUSEPath) {
		// The watchdog can recover during the metadata/bootstrap work before
		// SetOnRemount is installed. Re-probe once here so that narrow window
		// cannot leave a healthy FUSE mount with a listener that never starts.
		listenerBackingReady = true
		jmlog.Info("JuiceFS backing mount recovered during startup; opening NFS listener")
	}
	// Listener publication follows spool recovery below. A remount callback
	// cannot open it while the local write queue is still being inspected.
	globalPresence = pt // already holding globalMu from function entry
	globalServer = srv
	globalMountFlights = newNFSMountFlights()
	linkSucceeded = true
	jmlog.Info("STARTUP-TRACE: F-post-globalServer")

	// Pin store + prefetcher. The pin store lives in its own SQLite file so
	// it doesn't compete with the metadata store's WAL.
	var startPinWorkers func()
	clearJuiceFSPins := false // JM_PIN_WHOLE_BLOCKS=0: unpin what juicefs persisted
	jmlog.Info("BOOT-TRACE: step-2 pre-pin-store")
	pinDBPath := pinStorePath(cfg.DBPath)
	if ps, err := pin.Open(pinDBPath); err == nil {
		globalPinStore = ps
		// QA-30 (2026-05-25): wire the pin store as the metadata layer's
		// PinChecker so syncMetadata's prune and Store.evictOldest skip
		// pinned paths. Pinning is an explicit user contract for offline
		// availability — its files MUST remain in the metadata caches to
		// keep kernel-cached NFS handles valid. Without this, transient
		// Redis SCAN gaps trigger ESTALE on still-cached files mid-edit
		// (observed: DaVinci treating fully-cached media as offline).
		store.SetPinChecker(metadata.MirrorPins(ps, cfg.MountPoint))
		srv.Handler().SetPinStore(ps, cfg.MountPoint)
		provider := jmnfs.NewOwnedPinProvider(srv.Handler(), ps)
		if err := ps.SetReadyValidator(provider.Current); err != nil {
			jmlog.Error("pin authority validator unavailable", "error", err.Error())
		} else if err := ps.SetReadyRevoker(provider.Revoke); err != nil {
			jmlog.Error("pin authority revoker unavailable", "error", err.Error())
		} else {
			globalPrefetcher = pin.NewPrefetcher(ps, cfg.FUSEPath, cfg.MountPoint, 4, provider)
			if directLevel {
				if src := jmnfs.NewEnginePinSource(srv.Handler().Engine()); src != nil {
					globalPrefetcher.SetSource(src) // no mount to read through
				}
			}
			// Pin through whole blocks that juicefs keeps out of eviction
			// (bundled juicefs patch 0026). JM_PIN_WHOLE_BLOCKS=0 is the
			// field rollback to the read-through pin.
			if os.Getenv("JM_PIN_WHOLE_BLOCKS") == "0" {
				clearJuiceFSPins = true
			} else {
				globalPrefetcher.SetBlockPinner(newServerBlockPinner(srv))
				// One download per fill on a slow or metered link, so pins
				// do not crowd out reads the editor waits for.
				globalPrefetcher.SetFillWorkers(func() int {
					switch netprofile.Default().ReadPolicyClass() {
					case netprofile.ClassMetered, netprofile.ClassSlow:
						return 1
					}
					return 4
				})
			}
		}
		if globalPrefetcher != nil {
			// Long-running daemons that drain the queue and re-warm pinned
			// files. Launched via Prefetcher.Go so they're tracked by the
			// prefetcher's wg — Stop()'s wg.Wait then actually waits for
			// them to exit before the caller proceeds to pinStore.Close.
			// QA-7a fix: previously these were `go globalPrefetcher.X(...)`
			// directly, leaving them outside wg tracking, so Stop returned
			// while they still had pin.db connections out → SQLite file-
			// descriptor leak on every Stop cycle.
			//
			// Capture the prefetcher into a local before closing over it so
			// a future Stop-then-Start cycle's new globalPrefetcher doesn't
			// silently inherit these still-running closures (review MEDIUM).
			pf := globalPrefetcher
			pinCtx := pf.Context()
			eng := srv.Handler().Engine()
			startPinWorkers = func() {
				if clearJuiceFSPins {
					// Rollback: juicefs still loads the pins an earlier run
					// persisted, and they would hold up to 90% of the cache
					// for ever. One empty SWEEP unpins them all (retried
					// every 30 s for 10 min until the FUSE mount answers).
					pf.Go(func() {
						_ = pin.ClearBlockPins(pinCtx, jmnfs.NewJFSBlockPinnerOn(eng), 30*time.Second, 20)
					})
				}
				// Restore local witnesses first; then the pin guard pins their
				// blocks in juicefs again (a relaunched juicefs holds none),
				// sends pins with lost blocks back to the workers, and unpins
				// files no longer pinned, every minute.
				pf.Go(func() {
					_, _ = pf.RestoreReady(pinCtx)
					pf.PinGuardLoop(pinCtx, time.Minute)
				})
				pf.Go(func() { pf.PullPending(pinCtx, 100) })
				// C-H6: each pinned folder is walked again, so files added
				// to it later are pinned and unreadable subfolders show.
				// Not in JM_ENGINE=direct: there is no FUSE mount to walk.
				if walk := pinRootWalkerFor(cfg.MountPoint, cfg.FUSEPath); walk != nil {
					pf.Go(func() { pf.RootSyncLoop(pinCtx, pin.RootSyncInterval(), walk) })
				}
				// Failed pins are retried with backoff (30 s doubling to 30 min).
				pf.Go(func() { pf.RetryFailedLoop(pinCtx, 15*time.Second) })
				pf.Go(func() { pf.ReWarmupLoop(pinCtx, 6*time.Hour, 50) })
				// R-1: keep the pinned-set-vs-disk-capacity verdict fresh. Gates the
				// re-warm loop above (no futile thrash when the pinned set can't fit)
				// and feeds the over-capacity banner in /cache-status. Empty cacheBaseDir
				// uses the default ~/.juicefs/cache.
				pf.Go(func() { pf.CapacityLoop(pinCtx, 60*time.Second, "") })
				// Eviction watch (pin-integrity guarantee, 2026-07-14): juicefs
				// eviction has no pin awareness, so transient traffic pushing the
				// cache past its budget can evict pinned blocks even when the
				// pinned set itself fits. CapacityLoop refreshes CacheUsageBytes
				// every 60s; a large drop with a stable pinned set means eviction
				// churn ran — schedule ONE VerifyAndRepair (re-read: present
				// blocks local-speed, missing blocks re-pulled) so pinned content
				// converges back to fully-resident within minutes instead of the
				// 6h re-warm TTL. Gated: never over-capacity (R-1 thrash guard),
				// never on Metered/Slow links (the re-pull belongs on LAN), and
				// single-flight with a cooldown.
				pf.Go(func() { evictionWatchLoop(pinCtx, pf) })
				// Wire the pin store into the NFS handler so the offline-mode
				// open gate can fail-fast on un-pinned reads. The mount point is
				// the prefix the gate uses to canonicalize in-mount filenames into
				// the absolute paths the pin store keys on.
				jmlog.Info("BOOT-TRACE: step-3 pin-store-ready", "path", pinDBPath, "workers", 4)

				// Item 0: heal dirs pinned in a PRIOR session. On boot the pin store
				// remembers the pinned roots but the metadata mirror may not have their
				// subtree rows (older build, or the warm never completed) — so those
				// dirs would list empty offline. Enumerate PinRoots() and warm each
				// root's ancestor chain + subtree. Runs in the background so it never
				// blocks boot; self-gates on JM_PIN_WARM_METADATA and pin.IsOffline()
				// (offline reconcileDir burns a 30s Redis timeout per dir — the metadata
				// warm resumes when online; blocks are already cached).
				warmMount := cfg.MountPoint
				scheduleBootPinWarm(pf, ps, rc, warmMount)
			}
		}
	} else {
		jmlog.Warn("pin store open failed (offline-pin disabled)", "error", err.Error())
	}

	// Tier-B shared-derivative index (contract JM-14). Its own SQLite file
	// alongside metadata.db / pin.db. Read-only query path (/derivatives,
	// /metadata); the farm (JM-16) + JM-15 sync populate it later. Open failure
	// is non-fatal — the endpoints fail closed (exists:false) until it's back.
	derivDBPath := derivStorePath(cfg.DBPath)
	if ds, err := derivatives.Open(derivDBPath); err == nil {
		globalDerivStore = ds
		jmlog.Info("derivative index ready", "path", derivDBPath)
	} else {
		jmlog.Warn("derivative index open failed (JM-14 reads disabled)", "error", err.Error())
	}

	// #1 (INSTANT-NAV) hydration pack: bounded local thumb cache + the
	// folder-open warmer. The warmer hydrates farm poster thumbnails (kind
	// "thumbnail", ~10-50KB) into the local cache when a dir is listed, so
	// preview bytes are local before anything asks for source bytes; /blob
	// serves small kinds local-first from the same cache. Fail-quiet: no
	// derivative index / cache-open failure just leaves them nil.
	// Kill switch JM_THUMB_WARM=0; size JM_THUMB_CACHE_MB (default 2048).
	if os.Getenv("JM_THUMB_WARM") != "0" && globalDerivStore != nil && derivDBPath != ":memory:" {
		maxBytes := int64(thumbcache.DefaultMaxBytes)
		if v := os.Getenv("JM_THUMB_CACHE_MB"); v != "" {
			if mb, perr := strconv.Atoi(v); perr == nil && mb >= 64 && mb <= 65536 {
				maxBytes = int64(mb) << 20
			}
		}
		thumbDir := derivDBPath[:len(derivDBPath)-len("/derivatives.db")] + "/thumbs"
		if tc, terr := thumbcache.Open(thumbDir, maxBytes); terr == nil {
			globalThumbCache = tc
			warmer := jmnfs.NewThumbWarmer(tc, resolveWarmThumbBlobPath, func(dir string) []jmnfs.ThumbChildRef {
				entries, lerr := store.ListChildren(dir)
				if lerr != nil {
					return nil
				}
				refs := make([]jmnfs.ThumbChildRef, 0, len(entries))
				for _, e := range entries {
					refs = append(refs, jmnfs.ThumbChildRef{Inode: e.Inode, Name: e.Name, IsDir: e.IsDir})
				}
				return refs
			})
			globalThumbWarmer = warmer
			srv.Handler().SetThumbWarmer(warmer)
			// Sidecar-cache disk persistence (2026-07-13): `._`/.DS_Store
			// bodies survive restarts, so a re-launch no longer re-cools
			// every folder (the tunnel first-visit tax was ~2min/dir).
			// Same parent dir as the thumb cache; per-serve mirror
			// validation makes loading stale entries harmless.
			st := tc.Stats()
			jmlog.Info("thumb cache ready", "path", thumbDir,
				"resident_mb", st.Bytes>>20, "files", st.Files, "max_mb", maxBytes>>20)
		} else {
			jmlog.Warn("thumb cache open failed (hydration pack disabled)", "error", terr.Error())
		}
	}

	// QLPROXY (F5): arm the hot-project prewarm engine — polls the measured
	// link class and hydrates posters + QL previews for the hottest project
	// when on a LAN-class link; /prewarm is its manual/manager trigger.
	// Re-reads globals per tick, so it no-ops across Stop/Start; JM_QL_PREWARM=0
	// disables the poller. See bridge/qlproxy.go.
	startQLPrewarm()

	// Spool wiring (Option 2). Env-gated by JM_SPOOL_ENABLE so the
	// pre-spool behavior is preserved by default until the rollout
	// completes (docs/ROADMAP/option-2-spool.md section 9). When
	// enabled, O_CREATE writes route through the spool (slice C) and
	// reads consult the spool index before metadata/FUSE (slice D);
	// when disabled, the handler's spool field stays nil and the
	// pre-spool writeFile / cachedFile paths run unchanged.
	// Resolved before startup effects; the same value passed the recovery gate.
	// Even if the spool is toggled OFF, a previous spool-enabled run may have
	// left writing/ready/draining rows whose bytes are on the local SSD but NOT
	// yet on the NAS — while Finder already told the user "copied". Losing those
	// is unacceptable, so force the spool wiring on to recover + drain the
	// backlog (boot recovery runs inside the block); the user can re-disable
	// once it clears. Store opening initializes the schema and refuses any
	// unreadable status, so a failed row or a SQLite error cannot look empty.
	spoolHasPending := !spoolConfigured && unfinishedSpoolRows > 0
	if spoolHasPending {
		jmlog.Warn("spool disabled but UNFINISHED ENTRIES exist — enabling the spool for recovery before serving",
			"unfinished_files", unfinishedSpoolRows)
	}
	var spoolStartErr error
	if spoolConfigured || spoolHasPending {
		spoolDir := cfg.SpoolDir
		if spoolDir == "" {
			spoolDir = os.Getenv("JM_SPOOL_DIR")
		}
		if spoolDir == "" {
			home, err := os.UserHomeDir()
			if err != nil || home == "" {
				// Sandboxed-process fallback — without this, an empty
				// home string would prefix to `/Library/...`, silently
				// redirecting the spool to the filesystem root.
				spoolDir = filepath.Join(os.TempDir(), "juicemount-spool")
				jmlog.Warn("UserHomeDir failed; spool dir fell back to tmp",
					"dir", spoolDir, "error", fmt.Sprintf("%v", err))
			} else {
				spoolDir = filepath.Join(home, "Library", "Application Support", "JuiceMount", "spool")
			}
		}
		// Capacity: env override → default 50 GiB. Reviewer HIGH fix:
		// JM_SPOOL_SIZE_GB=0 (or any value < 1) was silently treated
		// as "use default 50 GiB", giving the OPPOSITE of what a user
		// who set 0 to disable buffering would expect. Now we warn
		// explicitly and keep the default so the user knows the env
		// var was ignored.
		// Default auto-sizes to free disk (minus a floor) so a large SD-card
		// offload — e.g. an 87 GB RAW shoot — fits in the spool instead of
		// overflowing the old fixed 50 GiB and aborting the copy with NOSPC.
		// An explicit JM_SPOOL_SIZE_GB still wins (and is clamped to free disk
		// inside NewSpoolStore).
		spoolCapacity := jmnfs.AutoSpoolCapacity(spoolDir)
		if cfg.SpoolSizeGB >= 1 {
			spoolCapacity = int64(cfg.SpoolSizeGB) << 30
		} else if s := os.Getenv("JM_SPOOL_SIZE_GB"); s != "" {
			if v, err := strconv.ParseInt(s, 10, 64); err != nil || v < 1 {
				jmlog.Warn("JM_SPOOL_SIZE_GB ignored (must be >= 1), using auto-sized default",
					"raw", s)
			} else {
				spoolCapacity = v << 30
			}
		}
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			spoolStartErr = fmt.Errorf("spool schema init: %w", err)
		} else {
			meta := metadata.NewSpoolStore(store.DB())
			// Recovery qualifies local read shadows against the persisted mirror
			// before SetSpool publishes them to the NFS handler.
			store.SetSpoolStore(meta)
			if spool, err := jmnfs.NewSpoolStore(spoolDir, spoolCapacity, meta); err != nil {
				spoolStartErr = fmt.Errorf("open spool store %q: %w", spoolDir, err)
			} else {
				drainerCfg := jmnfs.DrainerConfig{
					FuseRoot:            startupDrainerFuseRoot(cfg.FUSEPath),
					ReplacementRecovery: cfg.ReplacementRecovery,
				}
				if directLevel {
					drainerCfg.Engine = srv.Handler().Engine() // no mount: publish over the helper socket
				}
				drainer, err := jmnfs.NewDrainer(spool, drainerCfg)
				if err != nil {
					spoolStartErr = fmt.Errorf("construct spool drainer: %w", err)
					spool.Stop()
				} else {
					// Slice F: boot-time scrubber. MUST run BEFORE
					// drainer.Start so it doesn't race with worker
					// claims on the `draining`-state rows it resets.
					//
					// It reads for one minute at most. A save that was not read by
					// then waits, listed with a reason, and the drainer reads it
					// when the volume is there (nfs/spool_unread.go).
					recReport, recErr := spool.RecoverOnBoot(context.Background())
					if recErr != nil {
						spoolStartErr = fmt.Errorf("recover local spool before serving: %w", recErr)
						spool.Stop()
					} else {
						if recReport.OrphanFilesDeleted > 0 || recReport.OrphanRowsFailed > 0 ||
							recReport.WritingFailedRows > 0 || recReport.WritingResumed > 0 ||
							recReport.DrainingReset > 0 || recReport.ReadyResumed > 0 || recReport.SetAside > 0 || recReport.Unread > 0 {
							jmlog.Info("spool boot recovery",
								"orphan_files_deleted", recReport.OrphanFilesDeleted,
								"orphan_rows_failed", recReport.OrphanRowsFailed,
								"writing_failed", recReport.WritingFailedRows,
								"writing_resumed", recReport.WritingResumed,
								"draining_reset", recReport.DrainingReset,
								"ready_resumed", recReport.ReadyResumed,
								"set_aside", recReport.SetAside,
								"unread", recReport.Unread)
						}

						globalSpool = spool
						globalDrainer = drainer
						globalDrainerAtomic.Store(drainer)
						drainer.SetOnAssertionMerged(syncMergedAssertionSidecar)
						spool.SetOpenFiles(openFilesOfVolume)
						srv.Handler().SetSpool(spool, drainer)
						// QA-30 Layer D: spare live spool paths from reconcile prune.
						// The reconciler has already started, but cannot reach its first
						// keyspace/SCAN prune before this live spool index is registered.
						// Register all callbacks before the sweep can start the drainer.
						rc.SetSpoolGuard(spool.KeepsName)
						rc.SetUploadProbe(spool.HasPending)
						rc.SetUploadList(spool.PendingPaths)

						// Beside the start: connecting the lease client takes round trips, and the
						// control plane binds only after this function. Stop() is safe for a
						// drainer that was never started.
						sweepDone := make(chan struct{})
						globalSpoolSweepDone = sweepDone
						go func() {
							defer close(sweepDone)
							// H-8B: wire the project-lease client before the first
							// drain, so the drainer acquires (or parks) per project
							// from its very first row.
							if leases := startBridgeProjectLeases(cfg.RedisURL, spool); leases != nil {
								drainer.SetProjectLeases(leases)
								globalProjectLeases.Store(leases)
							}
							drainer.Start()
							jmlog.Info("drainer started")
						}()

						used, total := spool.Capacity()
						jmlog.Info("spool ready",
							"dir", spoolDir,
							"capacity_gb", float64(total)/(1<<30),
							"used_bytes", used)
					}
				}
			}
		}
	}
	// (The spool-disabled-with-pending-entries case is now handled above by
	// force-enabling the spool to drain the backlog, so there is no stranded-
	// data path left here. A clean disabled start with zero pending rows needs
	// no action.)
	if spoolStartErr != nil {
		jmlog.Error("NFS startup refused: local spool is not ready", "error", spoolStartErr.Error())
		globalMu.Unlock()
		stopped := stopServerSerialized()
		globalMu.Lock()
		linkSucceeded = false
		if !stopped {
			return C.CString("error: spool startup failed and cleanup is incomplete; retry Stop before Start")
		}
		return C.CString("error: " + spoolStartErr.Error())
	}
	// All handler, spool, metadata and FUSE gates are initialized. Give an
	// already-qualified boot one fenced recovery attempt before a remount
	// callback may open the listener or pin workers issue their first read.
	// The ticker still retries deferred startup. The selected owner mirrors
	// the local offline state through its existing identity-fenced loop.
	cacheOwner.startBeforeListener(reachFn, cfg.FUSEPath, &spoolStartupReady)
	if startPinWorkers != nil {
		startPinWorkers()
	}
	cacheOwner.startRecovery(reachFn, cfg.FUSEPath)
	if globalReach != nil {
		globalReach.Start()
	}
	if linkNode != nil {
		linkNode.SetOnProxyTransportChanged(func(mode string) { cacheOwner.transportChanged(mode, reachFn) })
	}
	if !listenerBackingReady && cfg.FUSEPath != "" && fuseLooksHealthy(cfg.FUSEPath) {
		listenerBackingReady = true
	}
	if nfsListenerMayStart(cfg.FUSEPath, listenerBackingReady, startedOffline) {
		if err := startupNFSListener(srv); err != nil {
			globalMu.Unlock()
			stopped := stopServerSerialized()
			globalMu.Lock()
			linkSucceeded = false
			if !stopped {
				return C.CString("error: NFS listener failed and cleanup is incomplete; retry Stop before Start")
			}
			return C.CString(fmt.Sprintf("error: start: %v", err))
		}
		jmlog.Info("STARTUP-TRACE: A-post-srvStart")
	} else {
		jmlog.Warn("deferring NFS listener — JuiceFS backing mount is not verified; FUSE recovery will start it",
			"listen_addr", cfg.ListenAddr, "fuse_path", cfg.FUSEPath)
	}

	// [#6 metrics-server-first] Record the intended mount point NOW, but do
	// the actual NFS mount AFTER the metrics server is up (below). The mount
	// step can hang or fail (haunted mountpoint EBUSY, osascript admin
	// prompt, wedged diskarbitrationd — all observed live 2026-07-10), and
	// when it ran first, a hung mount left the app fully functional but
	// HEADLESS: no /health, /offline, /diagnose, /spool — undebuggable and
	// uncontrollable unattended. The control plane must never be gated on
	// the mount.
	globalWantMountPoint = cfg.MountPoint

	// Wire NFS RPC observation into the metrics package.
	jmlibnfs.SetObserver(metrics.ObserveRPC)
	enableContentionProfilers()

	jmlog.Info("BOOT-TRACE: step-6 pre-metrics-routes")
	// Attach control-plane routes to the already-running metrics server
	// (started early per F1). Safe on a live listener: Go 1.22+ ServeMux.
	if cfg.MetricsAddr != "" && ms != nil {
		// Register pin/offline control endpoints on the same listener so the
		// CLI doesn't need a separate port.
		routes := controlPlaneRoutes()
		// Derive the contract capability list (JM-1) from the routes this binary
		// actually serves plus the metrics-server built-ins (/health, /metrics),
		// so /whoami can never advertise a route that isn't registered.
		served := []string{"/health", "/metrics"}
		ms.RegisterRoutes(routes)
		for route := range ms.ExtraRoutes {
			served = append(served, route)
		}
		globalCapabilities = cplane.DeriveCapabilities(served)
	}

	// Mount NFS at the user-visible mount point (e.g. /Volumes/zpool) so
	// Finder can browse it. Runs AFTER the metrics server (see the [#6
	// metrics-server-first] note above) so a hung/failed mount never leaves
	// the app headless. Requires sudo, obtained via an AppleScript "with
	// administrator privileges" prompt the user accepts once.
	//
	// Idempotent path: if the user already has an NFS mount at this path
	// from a previous soft-stop cycle, reuse it. Re-running mount_nfs would
	// fail because the mount point is busy and would prompt for a password
	// for no reason.
	// DEADLOCK FIX (2026-07-10, INSTANT-NAV): this mount attempt used to run
	// INLINE here — inside NFSServerStart's whole-body globalMu hold — and
	// mountNFSWithPrompt blocks on an INTERACTIVE admin-password prompt. An
	// unanswered prompt (user away, unattended window, or the kernel-haunted
	// mountpoint forcing a prompt every boot) therefore deadlocked every
	// globalMu consumer: /du, /diagnose, /thumbs, offline detection — while
	// /health kept answering, masking it. Now: reuse-check + mount run on
	// their own goroutine AFTER the boot wiring, taking globalMu only for
	// the globalMountPath publish; the prompt itself is bounded (180s) in
	// mountNFSWithPrompt. Boot never waits on a human again.
	bootMounted := recordExistingBootNFSMount(cfg.MountPoint, inspectConfiguredNFSMount)
	if cfg.MountPoint != "" && !bootNFSMountAllowed(cfg.FUSEPath, bootFUSEReady, startedOffline) {
		// Never publish an ONLINE loopback NFS volume over an unverified/partial
		// FUSE mount. A live RC reproduced that state and Finder entered
		// uninterruptible kernel waits. Cached-only startup is the explicit safe
		// exception: pin.IsOffline remains engaged, so handlers serve the SQLite
		// namespace, verified SSD mappings, and spool while every FUSE fallthrough
		// fails closed. Once the watchdog verifies FUSE, recovery lifts only the
		// automatic offline gate.
		jmlog.Warn("deferring user-visible NFS mount — JuiceFS backing mount is not verified; absent-mount recovery will publish it after FUSE recovers",
			"mount_point", cfg.MountPoint, "fuse_path", cfg.FUSEPath)
	} else if cfg.MountPoint != "" {
		jmlog.Info("BOOT-TRACE: step-4 pre-mount-check")
		mounted := bootMounted
		if mounted && nfsMountResponsive(cfg.MountPoint, 2*time.Second) {
			jmlog.Info("nfs already mounted, reusing", "mount_point", cfg.MountPoint)
			warmupMarkServing()
			globalMountPath = cfg.MountPoint
		} else {
			mountAddr, mountExportPath, mountPoint := srv.Addr(), srv.ExportPath(), cfg.MountPoint
			flights := globalMountFlights
			go func() {
				// Share the same process-wide mount flight as /mount-now and
				// absent-mount recovery. With immediate recovery enabled, the
				// first health observation can otherwise race this boot mount and
				// stack two administrator prompts or two mount_nfs processes.
				if !mountNowInFlight.CompareAndSwap(false, true) {
					jmlog.Info("nfs boot mount deferred — another mount is already in flight",
						"mount_point", mountPoint)
					return
				}
				defer mountNowInFlight.Store(false)
				if !flights.begin() {
					return
				}
				defer flights.end()
				if mounted {
					// A prior process can leave a syntactically valid loopback NFS
					// mount whose kernel session is still bound to the dead server.
					// Reusing it makes Finder hang and can briefly publish healthy
					// state from cached attributes. Prove a fresh LOOKUP reaches this
					// process. Unknown ownership must retain the old mount for recovery.
					jmlog.Warn("existing nfs mount is unresponsive — remounting",
						"mount_point", mountPoint)
					if !unmountNFS(mountPoint) {
						jmlog.Error("stale nfs mount recovery failed",
							"mount_point", mountPoint,
							"hint", "old mount ownership is unresolved; serving resources retained")
						return
					}
					globalMu.Lock()
					if globalMountPath == mountPoint {
						globalMountPath = ""
					}
					globalMu.Unlock()
				}
				if flights.isRetired() {
					return
				}
				if err := mountNFSWithPrompt(mountAddr, mountExportPath, mountPoint); err != nil {
					jmlog.Error("nfs mount incomplete; original operation retained", "mount_point", mountPoint, "error", err)
					return
				}
				recordAndConfirmNFSMount(mountPoint)
			}()
		}
	}

	// Health monitor. A failed/deferred boot mount still gets a brief settle
	// window so its first synchronous health sample does not race a late mount
	// publication. A successful mount or reuse has already passed
	// FUSEManager.Mount/fuseLooksHealthy's two-consecutive data-plane proof;
	// repeating the same remote root probe here added several seconds to every
	// slow-link launch without increasing confidence.
	if needsFUSEMonitorSettle(cfg.FUSEPath, bootFUSEReady) &&
		!waitForFUSEResponsive(cfg.FUSEPath, 3*time.Second) {
		jmlog.Warn("FUSE data plane was not stable before health-monitor startup",
			"fuse_path", cfg.FUSEPath)
	}

	redisAddr, _, _ := metadata.ParseRedisURL(cfg.RedisURL)
	jmlog.Info("BOOT-TRACE: step-7 pre-monitor")
	globalMonitor = health.New(health.Config{
		RedisURL:      redisAddr,
		RedisOptions:  rc.RawDB().Options(),
		MinIOURL:      objectStoreHealthBase(cfg.BucketOverride),
		FUSEPath:      cfg.FUSEPath,
		NFSMountPoint: cfg.MountPoint,
	})
	if selectedOwner != nil {
		// The serving process has no child or Link node. Query only its
		// selected owner for the original Wait and complete mount identity.
		globalMonitor.SetOwnedFUSEProbe(selectedOwner.fuseEvidence)
	} else if globalFUSE != nil {
		manager := globalFUSE
		globalMonitor.SetOwnedFUSEProbe(manager.SteadyEvidence)
	} else if directLevel && globalDirectEngine != nil {
		globalMonitor.SetOwnedFUSEProbe(serve.DirectHelperEvidence(globalDirectEngine))
	}
	// L1 (2026-08-06): the network-change grace period had NEVER FIRED in the
	// shipping app.
	//
	// health/monitor.go:369 suppresses a transient FUSE failure while the
	// network is re-establishing, gated on InGracePeriod(). That returns false
	// unconditionally when netWatcher is nil (monitor.go:347) — and the ONLY
	// caller of SetNetWatcher anywhere was cmd/jm5 (the dev CLI). Both objects
	// have existed in this file all along and were simply never connected, so
	// every WiFi<->cellular flip reported FUSE unhealthy immediately instead of
	// riding out the reconnect.
	//
	// Reuse the watcher the keyspace consumer already runs rather than starting
	// a second one: it is created above (globalKeyspaceNetWatcher) and polls the
	// active interface every 1s, which is exactly the signal the grace period
	// needs. Nil-guarded because that watcher is created conditionally — a nil
	// here would merely restore the old behaviour, but being explicit keeps the
	// dependency visible to the next reader.
	if globalKeyspaceNetWatcher != nil {
		globalMonitor.SetNetWatcher(globalKeyspaceNetWatcher)
	}
	// L5b (2026-08-06): SetStatsProvider had no caller either, so /health
	// reported PathCacheSize/FDPoolOpen/MemBuf* as hard zeros while the fields,
	// the struct and the copy at health/monitor.go:425 all existed. Found by the
	// dead-wiring sweep AFTER the /metrics half was fixed — the two halves of
	// this chain were separately dead, which is exactly why a sweep beats
	// finding them one at a time.
	//
	// Zeros are reported when no mount is up (LiveFDStats ok=false). That is
	// honest here: /health describes a running server, and its consumer is a
	// status indicator rather than an fd investigation. The absent-vs-empty
	// distinction that matters for leak-hunting is preserved in /metrics, which
	// omits the section entirely.
	globalMonitor.SetStatsProvider(func() health.MemoryStats {
		open, active, mbEntries, mbMB, ok := jmnfs.LiveFDStats()
		if !ok {
			return health.MemoryStats{}
		}
		return health.MemoryStats{
			FDPoolOpen:    open,
			FDPoolActive:  active,
			MemBufEntries: mbEntries,
			MemBufSizeMB:  mbMB,
		}
	})
	// #89 online busy-suppression: give the health monitor a lock-free view of
	// the drainer's live ingest state so a stat/readdir TIMEOUT during a
	// legitimate high-concurrency ingest is reported as "busy (heavy ingest)"
	// rather than the false "mount losing communication" degraded state. Mirrors
	// the reachability WithLivenessHook idiom EXACTLY (read the drainer via the
	// dedicated atomic, never globalMu — the probe runs on the health-check
	// goroutine and must not block on NFSServerStart holding globalMu). Nil
	// drainer (spool disabled / server stopped) → inFlight 0 + MaxInt64 age
	// sentinel → busyIngesting() is false → no suppression (byte-identical to
	// the pre-drainer behavior).
	globalMonitor.SetDrainProbe(func() (int64, time.Duration) {
		d := globalDrainerAtomic.Load()
		if d == nil {
			return 0, time.Duration(math.MaxInt64)
		}
		inFlight := d.Metrics().InFlight.Load()
		since := time.Duration(math.MaxInt64)
		if last := d.LastDrainSuccess(); !last.IsZero() {
			since = time.Since(last)
		}
		return inFlight, since
	})
	// Recovery uses the same retained user-owned controller. An unsettled
	// prior operation refuses a new birth until Stop Mount retires it.
	// Deliberate Stop paths tear the monitor down, so auto-remount can't
	// fight an intentional unmount.
	if cfg.MountPoint != "" {
		remountPoint := cfg.MountPoint
		flights := globalMountFlights
		// Stale-but-present NFS is retired by the unmount helper (by fsid and
		// receipt), never by path, and only when the exact JuiceFS child is
		// proven dead; then the remount below runs a new birth.
		wireStaleNFSRecovery(globalMonitor)
		globalMonitor.EnableNFSRemount(func() error {
			if !flights.begin() {
				return fmt.Errorf("NFS mount is stopping")
			}
			defer flights.end()
			remountAddr, remountExportPath := srv.Addr(), srv.ExportPath()
			if remountAddr == "" {
				return fmt.Errorf("nfs listener is not ready")
			}
			if err := mountNFSNonInteractive(remountAddr, remountExportPath, remountPoint); err != nil {
				return err
			}
			recordAndConfirmNFSMount(remountPoint)
			return nil
		})
		// #93 NFS-layer absent-mount recovery: when the volume is genuinely
		// GONE from the mount table while juicefs is alive and this listener
		// is up, the monitor uses the same controller path as boot. Shares
		// /mount-now's single-flight CAS; retained custody refuses a new birth.
		globalMonitor.SetNFSServerAddr(srv.Addr())
		globalMonitor.EnableNFSAbsentRemount(func() error {
			if !mountNowInFlight.CompareAndSwap(false, true) {
				return fmt.Errorf("mount already in flight")
			}
			defer mountNowInFlight.Store(false)
			if !flights.begin() {
				return fmt.Errorf("NFS mount is stopping")
			}
			defer flights.end()
			remountAddr, remountExportPath := srv.Addr(), srv.ExportPath()
			if remountAddr == "" {
				return fmt.Errorf("nfs listener is not ready")
			}
			if err := mountNFSNonInteractive(remountAddr, remountExportPath, remountPoint); err != nil {
				return err
			}
			recordAndConfirmNFSMount(remountPoint)
			return nil
		})
	}
	// Publish only after the server address and remount callback are both
	// configured. A subsequent verified FUSE recovery can now engage NFS
	// recovery immediately instead of waiting up to three 10-second ticks.
	fuseRecoveryMonitor.Store(globalMonitor)
	globalMonitor.Start()
	jmlog.Info("BOOT-TRACE: step-8 monitor-started")
	// The mount runs concurrently so startup never blocks on an admin prompt.
	// Always arm the fail-closed read/write verifier when a user-visible mount
	// is configured, even if FUSE was not ready during the boot mount check.
	// On a high-latency cold start FUSE can recover later while an existing NFS
	// mount remains present; gating this verifier on the boot-time reuse branch
	// left /health permanently degraded despite a fully working data plane.
	// The verifier already retries until the mount is real and responsive, and
	// its generation/single-flight guards safely coalesce later mount callbacks.
	if cfg.MountPoint != "" {
		generation := globalNFSWriteGeneration.Load()
		go confirmNFSMountReady(globalMonitor, cfg.MountPoint, generation)
	}

	// Expose health to /health endpoint. Capture the monitor in the
	// closure rather than reading the package var: that way a Stop that
	// nils globalMonitor won't cause this closure to panic if /health is
	// scraped during the tear-down window.
	mon := globalMonitor
	co := globalCacheOwner
	metrics.Default().SetHealthProvider(func() metrics.HealthSnapshot {
		if mon == nil {
			return metrics.HealthSnapshot{Healthy: false, Reason: "stopped"}
		}
		st := mon.Status()
		writeReady := nfsWriteReadinessSnapshot()
		nfsHealthy := st.NFS.Healthy && writeReady.Ready
		nfsMessage := st.NFS.Message
		if st.NFS.Healthy && !writeReady.Ready {
			nfsMessage = writeReady.Reason
		}
		comps := map[string]string{
			"redis": labelFor(st.Redis.Healthy, st.Redis.Message),
			"minio": labelFor(st.MinIO.Healthy, st.MinIO.Message),
			"fuse":  labelFor(st.FUSE.Healthy, st.FUSE.Message),
			"nfs":   labelFor(nfsHealthy, nfsMessage),
			// Informational; not part of overall health.
			"unmount_helper": unmountHelperHealthLabel(),
		}
		if vid := co.volumeIdentityHealth(); vid != "" {
			comps["volume_identity"] = vid
		}
		reason := ""
		overall := st.Overall && writeReady.Ready
		if !overall {
			reason = "degraded"
		}
		return metrics.HealthSnapshot{
			Healthy:     overall,
			Components:  comps,
			Reason:      reason,
			EngineLevel: level.String(),
		}
	})

	// Expose backend-vs-cache byte accounting on /metrics. This is the only
	// place a cellular run can learn whether an open was served from the local
	// SSD or pulled over the link — our own bytes_read cannot distinguish them.
	// Returns nil (field omitted) until the juicefs daemon has been scraped
	// successfully, so a failed scrape never reports as a zero-backend session.
	metrics.Default().SetBackendProvider(func() *metrics.BackendSnapshot {
		bs, ok := pin.BackendStatsSnapshot()
		if !ok {
			return nil
		}
		return &metrics.BackendSnapshot{
			CacheHits:      bs.CacheHits,
			CacheMiss:      bs.CacheMiss,
			CacheHitBytes:  bs.CacheHitBytes,
			CacheMissBytes: bs.CacheMissBytes,
			ObjectGetBytes: bs.ObjectGetBytes,
			ObjectPutBytes: bs.ObjectPutBytes,
			MetaOps:        bs.MetaOps,
		}
	})

	// Expose the adaptive link estimate on /metrics for observability + tuning.
	metrics.Default().SetNetworkProvider(func() *metrics.NetworkSnapshot {
		s := netprofile.Default().Snapshot()
		ra := netprofile.Default().Readahead()
		costObserved, costExpensive, costConstrained := hostNetworkCostSnapshot()
		fakeLink := netprofile.FakeLinkSpec()
		fakeProfile := ""
		if fakeLink != nil {
			fakeProfile = fakeLink.CanonicalProfile()
		}
		backendTransport := "system-direct"
		var directLANConnections, encryptedConnections uint64
		if linkNode != nil {
			proxyStatus := linkNode.ProxyTransportStatus()
			backendTransport = proxyStatus.Mode
			directLANConnections = proxyStatus.DirectLANConns
			encryptedConnections = proxyStatus.LinkConns
		} else if selectedOwner != nil {
			backendTransport, directLANConnections, encryptedConnections = selectedOwner.transportStatus()
		}
		return &metrics.NetworkSnapshot{
			Class:                s.Class.String(),
			RTTMs:                float64(s.RTT.Microseconds()) / 1000.0,
			BandwidthMBps:        s.BytesPerSec / (1024 * 1024),
			HaveRTT:              s.HaveRTT,
			HaveBandwidth:        s.HaveBW,
			ThroughputN:          s.ThroughputN,
			BootstrappedRTT:      s.BootstrappedRTT,
			LowBandwidth:         s.LowBandwidth,
			ReadClass:            s.ReadClass.String(),
			Simulated:            fakeLink != nil,
			FakeProfile:          fakeProfile,
			FUSEContentReadGuard: testguard.RefuseFUSEContentReads(),
			BackendRouteTunneled: backendRoutePolicyState.tunneled.Load(),
			RouteCeilingApplied:  backendRoutePolicyState.ceilingApplied.Load(),
			RouteCeilingClass: func() string {
				if !backendRoutePolicyState.ceilingApplied.Load() {
					return ""
				}
				if c, ok := netprofile.Default().RouteCeiling(); ok {
					return c.String()
				}
				return netprofile.ClassSlow.String()
			}(),
			HostNetworkCostObserved: costObserved,
			HostNetworkExpensive:    costExpensive,
			HostNetworkConstrained:  costConstrained,
			HighLatency:             netprofile.Default().HighLatency(),
			ReadaheadEnabled:        ra.Enabled,
			ReadaheadSeq:            ra.SeqThreshold,
			ReadaheadBlocks:         ra.Blocks,
			ReadaheadWorkers:        ra.Workers,
			BackendTransport:        backendTransport,
			DirectLANConnections:    directLANConnections,
			EncryptedConnections:    encryptedConnections,
		}
	})

	// Engine-direct step 1: an idle helper beside FUSE when the level says so.
	startEngineShadowWithLevelLocked(cfg, level, privatePaths.FUSELog)

	// A2 — kick off the post-mount self-test in the background so it doesn't
	// block the Swift Start completion handler (a slow probe shouldn't gate
	// the UI flipping to "running"). Results land in selfTestLast and Swift
	// reads them via GET /self-test on its post-start refresh.
	//
	// Delayed by 10 s after Start so the initial SyncOnce's BulkInsert (which
	// holds metadata.Store.writeMu for the duration of the cache-rebuild fold,
	// ~seconds on a 100K+ entry sync) has time to complete. Without the delay,
	// the self-test's ListChildren walk stalls behind writeMu and the probe
	// goroutine wedges for tens of seconds during the exact window the user
	// is most likely to click the menu bar.
	go func() {
		time.Sleep(10 * time.Second)
		runAndStoreSelfTest(false)
	}()

	// R-4: when started offline, hand Swift a "started_offline:" status so it
	// enters .running with the "showing cached state" banner instead of treating
	// the start as a failure. The NFS share is already mounted (above); the
	// listen addr remains available via the stats path. Recovery is automatic
	// (watchdog remounts FUSE; reachability OnChange lifts auto-offline).
	if startedOffline {
		// Batch-3 review #8: per-cause reason (R-4 unreachable / U2 slow
		// backend / U3 persisted user intent), not the R-4 constant for all.
		if err := confirmServingDesired(desiredRevision); err != nil {
			return C.CString("error: serving state confirmation unavailable: " + err.Error())
		}
		return C.CString("started_offline: " + startOfflineReason)
	}
	if err := confirmServingDesired(desiredRevision); err != nil {
		return C.CString("error: serving state confirmation unavailable: " + err.Error())
	}
	return C.CString(srv.Addr())
}

func startServingRecoverySerialized(record servingDesiredRecord) error {
	// The saved record carries no secrets; put them back from the store the
	// app wrote them to, so launchd can recover the volume with no app.
	data, err := json.Marshal(hydrateServingConfig(record.Config))
	if err != nil {
		return err
	}
	input := C.CString(string(data))
	defer C.free(unsafe.Pointer(input))
	output := nfsServerStartSerialized(input, &record)
	if output == nil {
		return errors.New("recovery Start returned no status")
	}
	defer C.free(unsafe.Pointer(output))
	status := C.GoString(output)
	if strings.HasPrefix(status, "error:") {
		return errors.New(status)
	}
	return nil
}

func labelFor(healthy bool, msg string) string {
	if healthy {
		return "ok"
	}
	if msg == "" {
		return "unhealthy"
	}
	return msg
}

type nfsWriteReadiness struct {
	Ready     bool
	Required  bool
	Reason    string
	CheckedAt string
}

func resetNFSWriteReadiness(required bool, reason string) uint64 {
	generation := globalNFSWriteGeneration.Add(1)
	state := &nfsWriteReadiness{Required: required, Reason: reason}
	if !required {
		state.Ready = true
		state.Reason = "not required (no user-visible NFS mount configured)"
	}
	globalNFSWriteReadiness.Store(state)
	return generation
}

func publishNFSWriteReadiness(generation uint64, ready bool, reason string) {
	if globalNFSWriteGeneration.Load() != generation {
		return
	}
	globalNFSWriteReadiness.Store(&nfsWriteReadiness{
		Ready:     ready,
		Required:  true,
		Reason:    reason,
		CheckedAt: time.Now().UTC().Format(time.RFC3339),
	})
}

func restoreNFSWriteReadiness(generation uint64, prev nfsWriteReadiness) {
	if globalNFSWriteGeneration.Load() != generation {
		return
	}
	copy := prev
	globalNFSWriteReadiness.Store(&copy)
}

func nfsWriteReadinessSnapshot() nfsWriteReadiness {
	if state := globalNFSWriteReadiness.Load(); state != nil {
		return *state
	}
	return nfsWriteReadiness{Reason: "NFS write path has not been verified"}
}

// refreshNFSHealthAfterMount closes the short race between mount_nfs returning
// and the new mount becoming visible through macOS's mount table. It never
// publishes optimistic success: HealthMonitor.RefreshNFS runs the same bounded
// checks as the periodic monitor. The one-second retry window covers normal
// kernel publication latency; genuinely absent/wedged mounts stay unhealthy
// and remain subject to the ordinary recovery loop.
type nfsHealthRefresher interface {
	RefreshNFS() health.ComponentStatus
}

func refreshNFSHealthAfterMount(mon nfsHealthRefresher, mountPoint string, generation uint64) bool {
	if mon == nil || mountPoint == "" {
		return false
	}
	for attempt := 1; attempt <= 10; attempt++ {
		if !nfsWriteVerifierCurrent(generation) {
			return false
		}
		st := mon.RefreshNFS()
		if !nfsWriteVerifierCurrent(generation) {
			return false
		}
		if st.Healthy {
			jmlog.Info("nfs health refreshed after mount", "mount_point", mountPoint, "attempt", attempt)
			return true
		}
		if attempt < 10 {
			if !waitForNFSWriteVerifier(generation, 100*time.Millisecond) {
				return false
			}
		}
	}
	jmlog.Warn("nfs mount completed but health confirmation is still pending",
		"mount_point", mountPoint, "hint", "periodic health checks will continue")
	return false
}

// confirmNFSMountReady advances the mount to user-visible ready only after both
// the bounded read/stat check and a real mutation through the NFS client path.
// This is deliberately separate from the optional throughput self-test: write
// readiness is a correctness gate and costs only 4 KiB.
func confirmNFSMountReady(mon nfsHealthRefresher, mountPoint string, generation uint64) {
	if mon == nil || mountPoint == "" || generation == 0 {
		publishNFSWriteReadiness(generation, false, "NFS write verifier is not configured")
		return
	}
	if !globalNFSWriteVerifyArmed.Load() || globalNFSWriteGeneration.Load() != generation {
		return
	}
	// Claim this generation without allowing duplicate mount/recovery callbacks
	// to stack probes. A new Start supersedes an older verifier immediately.
	for {
		active := globalNFSWriteVerifyGeneration.Load()
		if active == generation {
			return
		}
		if globalNFSWriteVerifyGeneration.CompareAndSwap(active, generation) {
			break
		}
	}
	go verifyNFSMountReadyLoop(mon, mountPoint, generation, runWriteProbe)
}

func verifyNFSMountReadyLoop(
	mon nfsHealthRefresher,
	mountPoint string,
	generation uint64,
	probe func(string, time.Duration) (bool, int64, string),
) {
	verifyNFSMountReadyLoopWithAdmission(mon, mountPoint, generation, probe,
		productionNFSWriteProbeAdmissionDeps(), nfsWriteVerificationWait)
}

func verifyNFSMountReadyLoopWithAdmission(
	mon nfsHealthRefresher,
	mountPoint string,
	generation uint64,
	probe func(string, time.Duration) (bool, int64, string),
	admission nfsWriteProbeAdmissionDeps,
	wait func(int, uint64) bool,
) {
	defer globalNFSWriteVerifyGeneration.CompareAndSwap(generation, 0)
	for attempt := 1; nfsWriteVerifierCurrent(generation); attempt++ {
		if !refreshNFSHealthAfterMount(mon, mountPoint, generation) {
			if !nfsWriteVerifierCurrent(generation) {
				return
			}
			publishNFSWriteReadiness(generation, false, "NFS mount is not read-responsive; retrying verification")
		} else {
			if !nfsWriteVerifierCurrent(generation) {
				return
			}
			original, admitted := admission.capture(generation)
			if !admitted {
				publishNFSWriteReadiness(generation, false, "write verification deferred: offline or backend unqualified")
				if !wait(attempt, generation) {
					return
				}
				continue
			}
			publishNFSWriteReadiness(generation, false, "verifying NFS write path")
			ok, elapsedMs, hint := probe(mountPoint, 5*time.Second)
			if !nfsWriteVerifierCurrent(generation) {
				return
			}
			if !admission.stillCurrent(generation, original) {
				publishNFSWriteReadiness(generation, false, "write verification deferred: offline or backend unqualified")
				if !wait(attempt, generation) {
					return
				}
				continue
			}
			if ok {
				publishNFSWriteReadiness(generation, true, "verified")
				warmupMarkServing()
				jmlog.Info("nfs mount write path verified",
					"mount_point", mountPoint, "elapsed_ms", elapsedMs, "attempt", attempt)
				return
			}
			reason := "NFS write verification failed: " + hint + "; retrying"
			publishNFSWriteReadiness(generation, false, reason)
			if attempt == 1 || attempt%5 == 0 {
				jmlog.Warn("nfs mount write-readiness verification failed; retrying",
					"mount_point", mountPoint, "attempt", attempt,
					"elapsed_ms", elapsedMs, "error", hint)
			}
		}

		if !wait(attempt, generation) {
			return
		}
	}
}

var nfsWriteVerificationWait = func(attempt int, generation uint64) bool {
	return waitForNFSWriteVerifier(generation, nfsWriteVerificationRetryDelay(attempt))
}

func nfsWriteVerifierCurrent(generation uint64) bool {
	return generation != 0 &&
		globalNFSWriteVerifyArmed.Load() &&
		globalNFSWriteGeneration.Load() == generation &&
		globalNFSWriteVerifyGeneration.Load() == generation
}

// waitForNFSWriteVerifier sleeps without making shutdown wait behind the
// verifier's exponential retry backoff. Generation invalidation is polled at a
// short interval because this is process-local lifecycle state, not a hot path.
func waitForNFSWriteVerifier(generation uint64, delay time.Duration) bool {
	if delay <= 0 {
		return nfsWriteVerifierCurrent(generation)
	}
	deadline := time.Now().Add(delay)
	for nfsWriteVerifierCurrent(generation) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return true
		}
		if remaining > 25*time.Millisecond {
			remaining = 25 * time.Millisecond
		}
		time.Sleep(remaining)
	}
	return false
}

// disarmNFSWriteVerifier must run before an NFS unmount. The verifier performs
// a real create/write/fsync/delete through that same hard mount. Leaving its
// retry loop armed during unmount can keep a dd helper blocked in open(2), make
// the mount busy, and let the next app process inherit a readable-but-
// unwritable kernel NFS session. The ordinary probe has a five-second process
// budget, so six seconds lets an in-flight helper be killed and the owning
// verifier goroutine retire. A timeout retains the mount and serving stack;
// no replacement probe can start.
// nfsWriteVerifierDisarmTimeout bounds waiting for the NFS write verifier to
// retire before unmount/shutdown. Variable for fast unit tests.
var nfsWriteVerifierDisarmTimeout = 6 * time.Second

func disarmNFSWriteVerifier(reason string, timeout time.Duration) bool {
	globalNFSWriteVerifyArmed.Store(false)
	resetNFSWriteReadiness(true, reason)
	deadline := time.Now().Add(timeout)
	processesClean, activeProcesses := globalNFSWriteProbeProcesses.stopAndWait(deadline)
	if !processesClean {
		jmlog.Warn("nfs write probe helpers did not reap before unmount",
			"timeout_ms", timeout.Milliseconds(), "active_helpers", activeProcesses)
	}
	for globalNFSWriteVerifyGeneration.Load() != 0 {
		if !time.Now().Before(deadline) {
			jmlog.Warn("nfs write verifier did not quiesce before unmount",
				"timeout_ms", timeout.Milliseconds())
			return false
		}
		time.Sleep(25 * time.Millisecond)
	}
	return processesClean
}

func nfsWriteVerificationRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := time.Second << min(attempt-1, 5) // 1s, 2s, 4s, 8s, 16s, then 30s
	if delay > 30*time.Second {
		return 30 * time.Second
	}
	return delay
}

// recordAndConfirmNFSMount is the single success path for asynchronous boot,
// watchdog, absent-mount, and user-triggered mount recovery. It publishes the
// recovered path immediately, then advances warm-up only if the health
// monitor's bounded mount-table + stat probe confirms the kernel can actually
// use it. If confirmation is temporarily late, /warmup self-heals from the
// monitor's next healthy sample rather than remaining stuck at 5%.
func recordAndConfirmNFSMount(mountPoint string) {
	if mountPoint == "" {
		return
	}
	globalMu.Lock()
	globalMountPath = mountPoint
	mon := globalMonitor
	globalMu.Unlock()
	generation := globalNFSWriteGeneration.Load()
	if mon != nil {
		confirmNFSMountReady(mon, mountPoint, generation)
		return
	}
	// A fast passwordless boot mount can complete before the monitor is
	// published. Join it asynchronously rather than losing the correctness
	// probe for the entire session.
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && globalNFSWriteGeneration.Load() == generation {
			globalMu.Lock()
			candidate := globalMonitor
			globalMu.Unlock()
			if candidate != nil {
				confirmNFSMountReady(candidate, mountPoint, generation)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		publishNFSWriteReadiness(generation, false, "NFS health monitor was not available for write verification")
	}()
}

// NFSServerStop is a soft stop for server-only deployments. A live NFS mount
// must be unmounted by StopMount or Shutdown before its handler stores close.
//
//export NFSServerStop
func NFSServerStop() C.int {
	if serviceClientBuild {
		return forwardServiceInt("stop", nil, nil)
	}
	if stopServerLocked() {
		return 1
	}
	return 0
}

// stopServerLocked serializes a soft stop against every Start and hard-stop
// lifecycle, then tears down everything except the FUSE/NFS mounts.
//
// Locking: this function takes globalMu BRIEFLY to swap globals into
// locals (atomically nil-ing the publicly-observable state), then
// releases the lock and calls .Stop() / .Close() on the snapshots
// without holding it. The .Stop() methods can each take seconds (NFS
// server waits for in-flight RPCs to drain; HealthMonitor cancels its
// context and joins probe goroutines); holding globalMu across them
// would make every concurrent Stats / IsRunning / CacheStatus call from
// the menu-bar poller park behind the teardown.
func stopServerLocked() bool {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if _, err := stopServingDesired(); err != nil {
		jmlog.Error("soft stop desired state unavailable", "error", err)
		return false
	}
	return stopServerSerialized()
}

// stopServerSerialized implements the teardown after the caller has acquired
// globalLifecycleMu. StopMount and Shutdown keep that mutex across their NFS
// unmount and call this directly, preventing a concurrent Start from rearming
// the verifier between disarm and component teardown.
func stopServerSerialized() bool {
	return stopServerSerializedWithDeadline(30 * time.Second)
}

func stopServerSerializedWithDeadline(deadline time.Duration) bool {
	if !quiesceServerSerialized(deadline) {
		return false
	}
	closeServerResourcesSerialized()
	return true
}

// lastQuiesceFailure remembers why the most recent quiesceServerSerialized
// returned false so shutdownServer can surface an accurate Detail.
var lastQuiesceFailure atomic.Value

func recordQuiesceFailure(detail string) {
	lastQuiesceFailure.Store(detail)
}

func lastQuiesceFailureText() string {
	if v, ok := lastQuiesceFailure.Load().(string); ok {
		return v
	}
	return ""
}

// Quiesce accepted work while keeping every dependency published and open.
// A hard shutdown must also settle FUSE before final resource closure.
// The caller holds globalLifecycleMu throughout both phases.
func quiesceServerSerialized(deadline time.Duration) bool {
	recordQuiesceFailure("")
	end := time.Now().Add(deadline)
	left := func() time.Duration {
		rem := time.Until(end)
		if rem < 0 {
			return 0
		}
		return rem
	}
	fail := func(msg string) bool {
		recordQuiesceFailure(msg)
		jmlog.Error("shutdown incomplete: " + msg)
		return false
	}
	globalMu.Lock()
	mounted := globalMountPath != "" || globalNFSController != nil
	globalMu.Unlock()
	if mounted {
		return fail("NFS mount must be unmounted before handler teardown")
	}
	if !retireNFSMountFlights(left()) {
		return fail("NFS mount attempt still in flight")
	}
	globalMu.Lock()
	mounted = globalMountPath != "" || globalNFSController != nil
	globalMu.Unlock()
	if mounted {
		return fail("NFS mount must be unmounted before handler teardown")
	}
	if !disarmNFSWriteVerifier("server stopped", minDuration(nfsWriteVerifierDisarmTimeout, left())) {
		return fail("NFS write verifier still owns mount")
	}

	globalMu.Lock()
	preStopServer := globalServer
	preStopDrainer := globalDrainer
	preStopPrefetcher := globalPrefetcher
	preStopFUSE := globalFUSE
	preStopOwnerLoop := globalOwnerLoop
	sweepDone := globalSpoolSweepDone
	globalStopPending = true
	globalMu.Unlock()
	if preStopOwnerLoop != nil && !preStopOwnerLoop.stopWithin(left()) {
		return fail("selected owner recovery callback still owns handler stores")
	}
	if preStopFUSE != nil && !preStopFUSE.QuiesceRemountCallbacks(left()) {
		return fail("FUSE recovery callback still owns handler stores")
	}
	if preStopServer != nil {
		jmlog.Info("shutdown step", "component", "server.Stop")
		_ = preStopServer.DisableStart()
		if !preStopServer.QuiesceClients(left()) {
			return fail("accepted NFS connections or RPCs still own handler stores")
		}
	}
	// Stop the dispatcher before waiting for boot's streamed-partial sweep.
	// A Stop before Start prevents the sweep goroutine from starting a late
	// dispatcher; the sweep itself must finish before its spool can be closed.
	if preStopDrainer != nil {
		preStopDrainer.Stop(0)
	}
	if sweepDone != nil {
		select {
		case <-sweepDone:
		default:
			rem := left()
			if rem <= 0 {
				return fail("stream-partial sweep still owns the spool")
			}
			timer := time.NewTimer(rem)
			select {
			case <-sweepDone:
				timer.Stop()
			case <-timer.C:
				return fail("stream-partial sweep still owns the spool")
			}
		}
	}
	// Owned pin work retains a bound-cache ticket. Cancel and join it before
	// StopHandler waits for those tickets, while spool/FUSE remain published.
	if preStopPrefetcher != nil && !preStopPrefetcher.StopWithin(left()) {
		return fail("prefetch work still owns pin store and FUSE")
	}
	if preStopServer != nil {
		if !preStopServer.Handler().StopHandlerWithDeadline(left()) {
			return fail("handler or drainer still owns spool and metadata")
		}
	} else if preStopDrainer != nil && !preStopDrainer.Stop(left()) {
		return fail("drainer still owns spool and metadata")
	}
	return true
}

// Called only after all users of the published resources have relinquished
// custody. Soft Stop deliberately keeps the FUSE manager and Link alive;
// hard Shutdown first requires its typed FUSE stop to complete as well.
func closeServerResourcesSerialized() {
	// Keep health/status attached while shutdown is incomplete so the UI can
	// still inspect the retained spool. Detach only before resource closure.
	metrics.Default().SetHealthProvider(nil)

	// Snapshot + nil under the lock. Includes globalPinStore and
	// globalPrefetcher (added on review feedback) — previously these
	// stayed live across Stop, but the NEXT Start re-runs
	// `pin.Open(pinDBPath)` and overwrites the global without closing the
	// previous SQLite handle, leaking a connection + WAL file lock on
	// every Stop/Start cycle.
	globalMu.Lock()
	metricsSrv := globalMetrics
	monitor := globalMonitor
	server := globalServer
	cacheOwner := globalCacheOwner
	linkNode := globalLinkNode
	rc := globalRC
	store := globalStore
	pinStore := globalPinStore
	prefetcher := globalPrefetcher
	reach := globalReach
	keyspaceNW := globalKeyspaceNetWatcher
	spool := globalSpool
	drainer := globalDrainer
	projectLeases := globalProjectLeases.Swap(nil)
	globalDrainerAtomic.Store(nil)
	derivStore := globalDerivStore
	globalMetrics = nil
	globalOwnerLoop = nil
	globalMonitor = nil
	globalServer = nil
	globalMountFlights = nil
	globalCacheOwner = nil
	globalRC = nil
	globalStore = nil
	globalPinStore = nil
	globalPrefetcher = nil
	globalReach = nil
	globalKeyspaceNetWatcher = nil
	globalSpool = nil
	globalSpoolSweepDone = nil
	globalDrainer = nil
	globalDerivStore = nil
	globalStopPending = false
	thumbWarmer := globalThumbWarmer
	globalThumbWarmer = nil
	globalThumbCache = nil
	globalMu.Unlock()

	// Now run the slow shutdown work on the snapshots, no lock held.
	// During this window, Stats / IsRunning / CacheStatus correctly
	// report "Running: false" — we already nil'd the publicly-visible
	// state, so the answer is honest, not a lie.
	// DIAGNOSTIC (2026-07-15): per-step logging to pinpoint the "Stop
	// everything"/quit teardown deadlock — the last "shutdown step" logged
	// before the freeze names the component whose Stop()/Close() hangs.
	if thumbWarmer != nil {
		jmlog.Info("shutdown step", "component", "thumbWarmer.Stop")
		thumbWarmer.Stop()
	}
	if server != nil {
		// Final sidecar-cache snapshot: a clean stop preserves every warmed
		// `._`/.DS_Store body for the next launch (the periodic saver bounds
		// loss on a hard kill to the last interval).
		jmlog.Info("shutdown step", "component", "SidecarPersistStop")
		server.Handler().SidecarPersistStop()
		switch eng := server.Handler().Engine().(type) {
		case *jmnfs.HybridEngine:
			_ = eng.Close()
		case *jmnfs.DirectEngine:
			_ = eng.Close() // the helper itself outlives a soft stop
		}
		warmupReset()
	}
	if metricsSrv != nil {
		jmlog.Info("shutdown step", "component", "metricsSrv.Stop")
		metricsSrv.Stop()
	}
	if monitor != nil {
		jmlog.Info("shutdown step", "component", "monitor.Stop")
		monitor.Stop()
	}
	// The listener and handler stopped while their dependencies were still
	// published. Only a completed drainer may reach these resource closes.
	if drainer != nil {
		// Belt-and-suspenders: handler StopHandler already drained
		// this 30 s above. Calling Stop again is idempotent.
		jmlog.Info("shutdown step", "component", "drainer.Stop")
		drainer.Stop(5 * time.Second)
	}
	// After the drainer: no drain may still need a lease. Stop does NOT
	// release leases (pending spool must keep its project; the proxy frees an
	// idle lease itself).
	if projectLeases != nil {
		jmlog.Info("shutdown step", "component", "projectLeases.Stop")
		projectLeases.Stop()
	}
	if spool != nil {
		jmlog.Info("shutdown step", "component", "spool.Stop")
		spool.Stop()
	}
	if reach != nil {
		jmlog.Info("shutdown step", "component", "reach.Stop")
		reach.Stop()
	}
	if linkNode != nil {
		linkNode.SetOnProxyTransportChanged(nil)
	}
	if cacheOwner != nil {
		jmlog.Info("shutdown step", "component", "cacheSession.Stop")
		cacheOwner.stop()
	}
	if rc != nil {
		jmlog.Info("shutdown step", "component", "rc.Stop")
		rc.Stop()
	}
	if keyspaceNW != nil {
		jmlog.Info("shutdown step", "component", "keyspaceNW.Stop")
		keyspaceNW.Stop()
	}
	if prefetcher != nil {
		// Quiesce completed this retained join before globals were detached.
		jmlog.Info("shutdown step", "component", "prefetcher.StopWithin")
		prefetcher.StopWithin(0)
	}
	if pinStore != nil {
		jmlog.Info("shutdown step", "component", "pinStore.Close")
		pinStore.Close()
	}
	if derivStore != nil {
		jmlog.Info("shutdown step", "component", "derivStore.Close")
		derivStore.Close()
	}
	if store != nil {
		jmlog.Info("shutdown step", "component", "store.Close")
		store.Close()
	}
	jmlog.Info("shutdown step", "component", "stopServerLocked-complete")

	// Detach the RPC observer so the next start cleanly re-registers.
	jmlibnfs.SetObserver(nil)
	// NB: we don't call jmlog.Close() here — the logger is process-wide
	// and the next Start will Init() it again. Closing the file handle
	// here causes log writes during the tear-down window to silently
	// hit a closed fd.
}

// NFSServerShutdown is a *hard* stop: unmount NFS, then tear down the
// server, then unmount FUSE. Use this on app Quit and on user-initiated
// Stop.
//
// Order is critical and reverses the previous behavior:
//
//  1. Unmount NFS FIRST while the server is still alive and responding.
//     A live server can fulfill the kernel's flush/getattr calls during
//     the unmount handshake. If we kill the server first, the kernel's
//     mount table entry becomes orphaned — every subsequent stat() on
//     that path waits the full NFS timeout (3 s with the new
//     timeo=10,retrans=2 settings, was 150 s before that change) before
//     returning EIO. Finder, doing /Volumes/ enumeration on launch, would
//     visibly hang on each orphan.
//
//  2. If unmount fails, retain the mounted server and its dependencies for
//     an explicit retry. Never orphan a live kernel mount.
//
//  3. After confirmed unmount, retire accepted NFS clients and in-flight
//     RPCs before closing the handler's spool and metadata stores.
//
// NFSServerStopMount is the middle-ground Stop semantic (QA-7,
// 2026-05-17): unmount NFS so /Volumes/<name> disappears from the
// user's view, then tear down the NFS server + metadata + caches +
// metrics — but leave FUSE/JuiceFS alive so the next Start avoids
// the admin-password re-prompt for re-mount.
//
// Use this for the menu-bar "Stop mount and finish sync" button.
// Full teardown (kills JuiceFS daemons + unmounts FUSE) is still
// NFSServerShutdown — wired to the "Stop everything" button.
//
//export NFSServerStopMount
func NFSServerStopMount() C.int {
	if serviceClientBuild {
		return forwardServiceInt("stop-mount", nil, nil)
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	recordShutdownOutcome(shutdownOutcome{Reason: shutdownReasonIncomplete})
	savedDesired, err := stopServingDesiredWithSnapshot()
	if err != nil {
		jmlog.Error("StopMount desired state unavailable", "error", err)
		return 0
	}
	budget := shutdownOnlineBudget
	if isShutdownOffline() {
		budget = shutdownOfflineBudget
	}
	end := time.Now().Add(budget)
	left := func() time.Duration {
		rem := time.Until(end)
		if rem < 0 {
			return 0
		}
		return rem
	}
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	flightsWasRetired := flights != nil && flights.isRetired()
	if !retireNFSMountFlights(left()) {
		jmlog.Error("StopMount incomplete: NFS mount attempt still in flight")
		return 0
	}
	globalMu.Lock()
	mountPath := retainedNFSPathLocked()
	mon := globalMonitor
	server := globalServer
	globalMu.Unlock()
	var restartWasDisabled bool
	if server != nil {
		restartWasDisabled = server.RestartDisabled()
		server.DisableRestart()
	}

	// Disarm NFS auto-remount BEFORE unmounting (review P1-B): the
	// monitor's 10s tick can land mid-unmount, see its stale-streak hit
	// the threshold, and REMOUNT the volume this deliberate stop is
	// tearing down — once the server then dies, that's an orphaned kernel
	// NFS mount (the QA-27 60s-EIO Finder-hang class). The monitor itself
	// is stopped later in stopServerSerialized; only the remount callback must
	// be neutered before the unmount window opens.
	var prevRemount, prevAbsentRemount func() error
	if mon != nil {
		prevRemount = mon.SwapNFSRemount(nil)
		prevAbsentRemount = mon.SwapNFSAbsentRemount(nil) // #93 path too — same rationale
	}
	// The write-readiness verifier owns short-lived dd helpers that mutate the
	// same hard mount. Retire it before unmount so it cannot hold the volume busy
	// or race a replacement probe into the teardown window.
	prevWriteArmed := globalNFSWriteVerifyArmed.Load()
	prevWriteReadiness := nfsWriteReadinessSnapshot()
	if !disarmNFSWriteVerifier("server stopping", minDuration(nfsWriteVerifierDisarmTimeout, left())) {
		jmlog.Error("shutdown incomplete: NFS write verifier still owns mount")
		return 0
	}

	// Step 1: unmount NFS while server is still alive so the kernel
	// gets clean flush/getattr responses during the unmount handshake.
	if mountPath != "" {
		if unmountErr := unmountAndClearNFSErr(mountPath, func(p string) error { return stopOwnedNFSMountWithinErr(p, left()) }); unmountErr != nil {
			outcome := nfsUnmountRefusedOutcome(unmountErr)
			mounts := remainingOwnedMounts()
			outcome.RemainingMounts = mounts
			outcome.Detail = formatIncompleteDetail(outcome.Detail, mounts)
			recordShutdownOutcome(outcome)
			restored := restoreAfterRefusedUnmount(mountPath, refusedStopSafetyState{
				desired:            savedDesired,
				flights:            flights,
				flightsWasRetired:  flightsWasRetired,
				server:             server,
				restartWasDisabled: restartWasDisabled,
				mon:                mon,
				prevRemount:        prevRemount,
				prevAbsentRemount:  prevAbsentRemount,
				prevWriteArmed:     prevWriteArmed,
				prevWriteReadiness: prevWriteReadiness,
			})
			jmlog.Error("nfs unmount FAILED during StopMount",
				"mount_point", mountPath,
				"reason", outcome.Reason,
				"detail", outcome.Detail,
				"blockers", strings.Join(outcome.Blockers, ", "),
				"safety_net_restored", restored,
				"hint", "server and mount retained for retry")
			return 0
		}
	}

	// Step 2: tear down server + metadata + caches + metrics. This is
	// the same drain that NFSServerStop does (which is what gives the
	// "finish sync" semantic — the metadata sync goroutine and the
	// in-flight RPC queue both drain cleanly here).
	if !stopServerSerializedWithDeadline(left()) {
		return 0
	}

	// Step 3: deliberately DO NOT touch globalFUSE — leaving
	// FUSE/JuiceFS alive is the whole point of this entry point.
	// The next Start will reuse the existing FUSE mount.
	recordShutdownOutcome(shutdownOutcome{Complete: true, Reason: shutdownReasonComplete})
	return 1
}

//export NFSServerShutdown
func NFSServerShutdown() C.int {
	if serviceClientBuild {
		return forwardServiceInt("shutdown", nil, nil)
	}
	return shutdownServer(false)
}

//export NFSServerShutdownForced
func NFSServerShutdownForced() C.int {
	if serviceClientBuild {
		return forwardServiceInt("shutdown-forced", nil, nil)
	}
	return shutdownServer(true)
}

func inspectSpoolClear(spool *jmnfs.SpoolStore) (clear bool, detail string) {
	if spool == nil {
		return true, ""
	}
	// ListForStatus includes every non-done row, including historical failed
	// rows that the UI intentionally hides after its relevance window.
	rows, err := spool.Meta().ListForStatus(time.Now())
	if err != nil {
		jmlog.Warn("shutdown cannot verify spool", "error", err)
		return false, "cannot verify spool: " + err.Error()
	}
	for _, row := range rows {
		if row.DrainState != metadata.DrainDone {
			jmlog.Warn("shutdown found unfinished upload",
				"path", row.NFSPath, "state", row.DrainState)
			return false, fmt.Sprintf("unfinished upload %q (%s)", row.NFSPath, row.DrainState)
		}
	}
	return true, ""
}

func spoolClearAfterUnmount(spool *jmnfs.SpoolStore) bool {
	ok, _ := inspectSpoolClear(spool)
	return ok
}

func inspectPendingSymlinksClear(store *metadata.Store) (clear bool, detail string) {
	if store == nil {
		return true, ""
	}
	links, err := metadata.NewSpoolStore(store.DB()).ListPendingSymlinks()
	if err != nil {
		jmlog.Warn("shutdown cannot verify pending symlinks", "error", err)
		return false, "cannot verify pending symlinks: " + err.Error()
	}
	if len(links) > 0 {
		jmlog.Warn("shutdown found offline symlinks awaiting materialization", "count", len(links))
		return false, fmt.Sprintf("%d offline symlink(s) awaiting materialization", len(links))
	}
	return true, ""
}

func pendingSymlinksClearAfterUnmount(store *metadata.Store) bool {
	ok, _ := inspectPendingSymlinksClear(store)
	return ok
}

func unmountAndClearNFS(mountPath string, unmount func(string) bool) bool {
	if !unmount(mountPath) {
		return false
	}
	globalMu.Lock()
	if globalMountPath == mountPath {
		globalMountPath = ""
	}
	globalMu.Unlock()
	return true
}

func unmountAndClearNFSErr(mountPath string, unmount func(string) error) error {
	if err := unmount(mountPath); err != nil {
		return err
	}
	globalMu.Lock()
	if globalMountPath == mountPath {
		globalMountPath = ""
	}
	globalMu.Unlock()
	return nil
}

type refusedStopSafetyState struct {
	desired            stoppedServingIntent
	flights            *nfsMountFlights
	flightsWasRetired  bool
	server             *jmnfs.Server
	restartWasDisabled bool
	mon                *health.HealthMonitor
	prevRemount        func() error
	prevAbsentRemount  func() error
	prevWriteArmed     bool
	prevWriteReadiness nfsWriteReadiness
}

// restoreAfterRefusedUnmount restores durable "running" desired state and the
// in-memory safety switches (server restart, mount flights, legacy and absent
// NFS auto-remount, and write verifier) ONLY when an attempted Stop failed at
// NFS unmount AND the owned volume is confirmed still mounted and serving.
// If the mount disappeared, observation fails, the server is not running, or
// restoring desired state fails, this fails closed and leaves "stopped".
func restoreAfterRefusedUnmount(mountPath string, state refusedStopSafetyState) bool {
	if mountPath == "" || state.server == nil || !state.server.IsRunning() {
		return false
	}
	liveNFS, ok := provenOwnedNFSMount(mountPath)
	if !ok {
		return false
	}
	if servingProcessMode.Load() && !state.desired.wasRunning {
		return false
	}
	if !state.restartWasDisabled {
		if !state.server.EnableRestart() {
			jmlog.Warn("refused unmount restore aborted: NFS listener is no longer running",
				"mount_point", mountPath)
			return false
		}
	}
	if servingProcessMode.Load() {
		if err := restoreServingDesired(state.desired, liveNFS); err != nil {
			if !state.restartWasDisabled {
				state.server.DisableRestart()
			}
			jmlog.Error("failed to restore serving desired state after refused unmount",
				"mount_point", mountPath, "error", err)
			return false
		}
	}
	if state.flights != nil && !state.flightsWasRetired {
		state.flights.restore()
	}
	if state.mon != nil {
		state.mon.EnableNFSRemount(state.prevRemount)
		state.mon.EnableNFSAbsentRemount(state.prevAbsentRemount)
	}
	gen := globalNFSWriteGeneration.Load()
	if state.prevWriteArmed {
		if helpersReady := globalNFSWriteProbeProcesses.enable(true); helpersReady {
			globalNFSWriteVerifyArmed.Store(true)
			if state.prevWriteReadiness.Ready {
				restoreNFSWriteReadiness(gen, state.prevWriteReadiness)
			} else {
				restoreNFSWriteReadiness(gen, state.prevWriteReadiness)
				if state.mon != nil {
					go confirmNFSMountReady(state.mon, mountPath, gen)
				}
			}
		}
	} else {
		// disarmNFSWriteVerifier unconditionally overwrote write readiness
		// with "server shutting down" / "server stopping". Restore the prior
		// snapshot verbatim so /health is not poisoned when the verifier was
		// not armed before Stop.
		restoreNFSWriteReadiness(gen, state.prevWriteReadiness)
	}
	return true
}

// Test seam for lifecycle outcomes; when nil (production), shutdown calls
// (*health.FUSEManager).StopWithin with the remaining shutdown budget.
var stopManagedFUSE func(*health.FUSEManager) health.FUSEStopResult
var recoverShutdownOwner = recoverServingShutdownOwner
var stopSelectedOwner = (*ownerFacade).stop

// Shutdown budgets (variables so regression tests can verify bounded
// completion deterministically in milliseconds).
var (
	shutdownOnlineBudget     = 30 * time.Second
	shutdownOfflineBudget    = 15 * time.Second
	shutdownOfflineCutWait   = 2 * time.Second
	shutdownOwnerStopOnline  = 90 * time.Second
	shutdownOwnerStopOffline = 15 * time.Second
)

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

// Typed reasons behind shutdown's Boolean C result. The C ABI stays 1 = done,
// 0 = not done (Swift tests `!= 0`, so any new nonzero code would read as
// success). The reason is kept here for the GUI to fetch and explain.
const (
	shutdownReasonComplete                 = "complete"
	shutdownReasonIncomplete               = "incomplete"
	shutdownReasonUploadsPending           = "uploads_pending"
	shutdownReasonNFSMountRetained         = "nfs_mount_retained"
	shutdownReasonFUSERetained             = "fuse_or_link_retained"
	shutdownReasonFUSEAdmissionPending     = "fuse_admission_pending"
	shutdownReasonNetworkVolumesNotGranted = "network_volumes_permission_denied"
	shutdownReasonVolumeBusy               = "volume_busy"
	shutdownReasonUnmountRefused           = "unmount_refused"
)

type shutdownOutcome struct {
	Complete        bool     `json:"complete"`
	Reason          string   `json:"reason"`
	Detail          string   `json:"detail,omitempty"`
	RemainingMounts []string `json:"remaining_mounts,omitempty"`
	Blockers        []string `json:"blockers,omitempty"`
}

var lastShutdown struct {
	sync.Mutex
	outcome shutdownOutcome
}

func cloneShutdownOutcome(o shutdownOutcome) shutdownOutcome {
	if len(o.RemainingMounts) > 0 {
		o.RemainingMounts = append([]string(nil), o.RemainingMounts...)
	}
	if len(o.Blockers) > 0 {
		o.Blockers = append([]string(nil), o.Blockers...)
	}
	return o
}

func recordShutdownOutcome(o shutdownOutcome) {
	lastShutdown.Lock()
	lastShutdown.outcome = cloneShutdownOutcome(o)
	lastShutdown.Unlock()
}

// lastShutdownOutcome is the typed result of the most recent shutdown in this
// engine process. A service method must forward it for the GUI to read it.
func lastShutdownOutcome() shutdownOutcome {
	lastShutdown.Lock()
	defer lastShutdown.Unlock()
	return cloneShutdownOutcome(lastShutdown.outcome)
}

// isShutdownOffline reports whether the serving engine currently knows the
// backend is offline/unreachable so shutdown uses bounded offline waits and
// cuts stalled offline engine/FUSE calls instead of hanging for minutes.
func isShutdownOffline() bool {
	if pin.IsOffline() {
		return true
	}
	globalMu.Lock()
	reach := globalReach
	globalMu.Unlock()
	return reach != nil && !reach.Reachable()
}

// remainingOwnedMounts returns every owned NFS or FUSE mount path currently
// retained by this process, in deterministic order (NFS first, then FUSE).
func remainingOwnedMounts() []string {
	globalMu.Lock()
	nfsPath := retainedNFSPathLocked()
	fusePath := globalFUSEPath
	if fusePath == "" && globalOwner != nil {
		fusePath = globalOwner.mountPath()
	}
	if fusePath == "" && globalFUSE != nil {
		fusePath = globalFUSE.MountPoint()
	}
	hasFUSE := globalFUSE != nil || globalOwner != nil || globalFUSEPath != ""
	globalMu.Unlock()
	var mounts []string
	if nfsPath != "" {
		mounts = append(mounts, nfsPath)
	}
	if hasFUSE && fusePath != "" && fusePath != nfsPath {
		mounts = append(mounts, fusePath)
	}
	return mounts
}

func formatIncompleteDetail(detail string, mounts []string) string {
	if len(mounts) == 0 {
		return detail
	}
	suffix := "mounts still mounted: " + strings.Join(mounts, ", ")
	if detail == "" {
		return suffix
	}
	return detail + "; " + suffix
}

func recordIncompleteShutdown(reason, detail string) shutdownOutcome {
	mounts := remainingOwnedMounts()
	out := shutdownOutcome{
		Complete:        false,
		Reason:          reason,
		Detail:          formatIncompleteDetail(detail, mounts),
		RemainingMounts: mounts,
	}
	recordShutdownOutcome(out)
	return out
}

// fuseRetainedOutcome types a retained-FUSE result. It accepts the owner's
// receipt string ("state: detail") or the in-process FUSEStopResult text.
func fuseRetainedOutcome(stopResult, fallback string) shutdownOutcome {
	state, _, _ := strings.Cut(stopResult, ":")
	reason := shutdownReasonFUSERetained
	switch health.FUSEStopState(state) {
	case health.FUSEPermissionDenied:
		reason = shutdownReasonNetworkVolumesNotGranted
	case health.FUSEAdmissionPending:
		// Neutral: a pending prompt and a hung daemon look identical here.
		reason = shutdownReasonFUSEAdmissionPending
	}
	detail := stopResult
	if detail == "" {
		detail = fallback
	}
	return shutdownOutcome{Reason: reason, Detail: detail}
}

func shutdownServer(allowPending bool) C.int {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	recordIncompleteShutdown(shutdownReasonIncomplete, "")

	// Check pending local changes BEFORE mutating desired state, disarming
	// remounts, or unmounting NFS: a refusal for unfinished uploads leaves
	// the volume cleanly mounted and explicitly reports what remained.
	if !allowPending {
		globalMu.Lock()
		spool := globalSpool
		store := globalStore
		sweepDone := globalSpoolSweepDone
		globalMu.Unlock()
		if sweepDone != nil {
			select {
			case <-sweepDone:
			default:
				jmlog.Warn("shutdown cannot verify spool while boot sweep is active")
				recordIncompleteShutdown(shutdownReasonUploadsPending, "boot spool verification still active")
				return 0
			}
		}
		if clear, detail := inspectSpoolClear(spool); !clear {
			recordIncompleteShutdown(shutdownReasonUploadsPending, detail)
			return 0
		}
		if clear, detail := inspectPendingSymlinksClear(store); !clear {
			recordIncompleteShutdown(shutdownReasonUploadsPending, detail)
			return 0
		}
	}

	offline := isShutdownOffline()
	budget := shutdownOnlineBudget
	if offline {
		budget = shutdownOfflineBudget
	}
	end := time.Now().Add(budget)
	left := func() time.Duration {
		rem := time.Until(end)
		if rem < 0 {
			return 0
		}
		return rem
	}

	savedDesired, err := stopServingDesiredWithSnapshot()
	if err != nil {
		jmlog.Error("shutdown desired state unavailable", "error", err)
		recordIncompleteShutdown(shutdownReasonIncomplete, "desired state unavailable: "+err.Error())
		return 0
	}
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	flightsWasRetired := flights != nil && flights.isRetired()
	if !retireNFSMountFlights(left()) {
		jmlog.Error("shutdown incomplete: NFS mount attempt still in flight")
		recordIncompleteShutdown(shutdownReasonNFSMountRetained, "NFS mount attempt still in flight")
		return 0
	}
	// Snapshot briefly, then keep dependencies published while bounded
	// lifecycle work runs. An incomplete result must remain inspectable and
	// must never discard the manager or its stores to make shutdown look done.
	globalMu.Lock()
	mountPath := retainedNFSPathLocked()
	fuse := globalFUSE
	owner := globalOwner
	mon := globalMonitor
	server := globalServer
	globalMu.Unlock()
	if servingProcessMode.Load() && fuse == nil && owner == nil {
		// A restarted idle engine can have no local facade while the original
		// owner still holds FUSE. Reconstruct only its control identity before
		// any NFS or physical-owner teardown; uncertainty retains authority.
		recovered, err := recoverShutdownOwner()
		if err != nil {
			jmlog.Error("shutdown original owner custody unavailable", "error", err)
			recordIncompleteShutdown(shutdownReasonFUSERetained, "original owner custody unavailable: "+err.Error())
			return 0
		}
		if recovered != nil {
			globalMu.Lock()
			globalOwner = recovered
			globalMu.Unlock()
			owner = recovered
		}
	}
	var restartWasDisabled bool
	if server != nil {
		restartWasDisabled = server.RestartDisabled()
		server.DisableRestart()
	}

	// Disarm NFS auto-remount BEFORE the unmount window (review P1-B —
	// see NFSServerStopMount for the full rationale): a monitor tick
	// landing mid-unmount must not remount the volume we're shutting down.
	var prevRemount, prevAbsentRemount func() error
	if mon != nil {
		prevRemount = mon.SwapNFSRemount(nil)
		prevAbsentRemount = mon.SwapNFSAbsentRemount(nil) // #93 path too — same rationale
	}
	// See NFSServerStopMount: verifier helpers must be gone before the first
	// unmount syscall, while the NFS server is still alive to finish their RPCs.
	prevWriteArmed := globalNFSWriteVerifyArmed.Load()
	prevWriteReadiness := nfsWriteReadinessSnapshot()
	if !disarmNFSWriteVerifier("server shutting down", minDuration(nfsWriteVerifierDisarmTimeout, left())) {
		jmlog.Error("shutdown incomplete: NFS write verifier still owns mount")
		recordIncompleteShutdown(shutdownReasonNFSMountRetained, "NFS write verifier still owns mount")
		return 0
	}

	// Prove NFS absence while its server is still available. Present or
	// unknown occupancy keeps the serving stack alive for recovery.
	if mountPath != "" {
		if unmountErr := unmountAndClearNFSErr(mountPath, func(p string) error { return stopOwnedNFSMountWithinErr(p, left()) }); unmountErr != nil {
			outcome := nfsUnmountRefusedOutcome(unmountErr)
			mounts := remainingOwnedMounts()
			outcome.RemainingMounts = mounts
			outcome.Detail = formatIncompleteDetail(outcome.Detail, mounts)
			recordShutdownOutcome(outcome)
			restored := restoreAfterRefusedUnmount(mountPath, refusedStopSafetyState{
				desired:            savedDesired,
				flights:            flights,
				flightsWasRetired:  flightsWasRetired,
				server:             server,
				restartWasDisabled: restartWasDisabled,
				mon:                mon,
				prevRemount:        prevRemount,
				prevAbsentRemount:  prevAbsentRemount,
				prevWriteArmed:     prevWriteArmed,
				prevWriteReadiness: prevWriteReadiness,
			})
			jmlog.Error("nfs unmount FAILED during shutdown",
				"mount_point", mountPath,
				"reason", outcome.Reason,
				"detail", outcome.Detail,
				"blockers", strings.Join(outcome.Blockers, ", "),
				"safety_net_restored", restored,
				"hint", "server and mount retained for retry")
			return 0
		}
	}

	engineStopped := false
	fuseStopped := false
	clearStoppedFUSE := func() {
		globalMu.Lock()
		globalFUSE = nil
		globalOwner = nil
		globalOwnerStopID = ""
		globalFUSEBinary = ""
		globalFUSEConfig = nil
		globalFUSEPath = ""
		globalMu.Unlock()
		pin.SetFUSEIdentityPath("")
		pin.SetBlockCacheMetricsAddr("")
	}
	stopFUSEOrOwner := func(fast bool) bool {
		if fuseStopped {
			return true
		}
		if fuse != nil {
			// Always set EndNow explicitly (never leave fast=true sticky
			// across a failed offline stop into a later online retry).
			fuse.SetEndNow(fast)
			var result health.FUSEStopResult
			if stopManagedFUSE != nil {
				result = stopManagedFUSE(fuse)
			} else {
				fuseBudget := left()
				if fast {
					if fuseBudget > shutdownOfflineBudget {
						fuseBudget = shutdownOfflineBudget
					}
					if fuseBudget < time.Second {
						fuseBudget = time.Second
					}
				} else if fuseBudget < 2*time.Second {
					fuseBudget = 2 * time.Second
				}
				result = fuse.StopWithin(fuseBudget)
			}
			if !result.Complete() {
				outcome := fuseRetainedOutcome(result.String(), "")
				recorded := recordIncompleteShutdown(outcome.Reason, outcome.Detail)
				jmlog.Warn("shutdown incomplete: FUSE dependencies retained",
					"result", result.String(), "reason", recorded.Reason,
					"remaining_mounts", recorded.RemainingMounts)
				return false
			}
			fuseStopped = true
			clearStoppedFUSE()
			return true
		}
		if owner != nil {
			globalMu.Lock()
			if globalOwnerStopID == "" {
				id, err := randomOwnerID()
				if err != nil {
					globalMu.Unlock()
					jmlog.Error("owner stop ID unavailable", "error", err)
					recordIncompleteShutdown(shutdownReasonFUSERetained, "owner stop ID unavailable: "+err.Error())
					return false
				}
				globalOwnerStopID = id
			}
			id := globalOwnerStopID
			globalMu.Unlock()
			if fast {
				owner.setStopOptions(true, minDuration(shutdownOwnerStopOffline, maxDuration(left(), time.Second)))
			} else {
				owner.setStopOptions(false, 0)
			}
			var result volumeOwnerReceipt
			var err error
			if confirmOwnerRetired(owner.intent) != nil {
				result, err = stopSelectedOwner(owner, id)
			}
			if err != nil {
				if result.OperationState == "error" {
					globalMu.Lock()
					if globalOwnerStopID == id {
						globalOwnerStopID = ""
					}
					globalMu.Unlock()
				}
				outcome := fuseRetainedOutcome(result.StopResult, err.Error())
				recorded := recordIncompleteShutdown(outcome.Reason, outcome.Detail)
				jmlog.Warn("shutdown incomplete: selected owner retains FUSE or Link", "error", err,
					"stop_result", result.StopResult, "reason", recorded.Reason,
					"remaining_mounts", recorded.RemainingMounts)
				return false
			}
			if err := owner.retire(); err != nil {
				recordIncompleteShutdown(shutdownReasonFUSERetained, err.Error())
				jmlog.Warn("shutdown incomplete: selected owner terminal settlement pending", "error", err)
				return false
			}
			fuseStopped = true
			clearStoppedFUSE()
		}
		return true
	}

	hasOfflineBackendToCut := func() bool {
		return (!engineStopped && hasEngineHelper()) || (!fuseStopped && (fuse != nil || owner != nil))
	}

	// cutOfflineEngine ends the offline JuiceFS helper and/or FUSE mount when
	// in-flight NFS RPCs or drainer uploads are stalled against an unreachable
	// backend. NFS is already unmounted and local spool/online_mutations are
	// durable on disk, so ending the offline backend unblocks stuck calls with
	// an error without dropping any saved bytes.
	cutOfflineEngine := func(why string) bool {
		if !hasOfflineBackendToCut() {
			return false
		}
		globalMu.Lock()
		drainer := globalDrainer
		globalMu.Unlock()
		if drainer != nil {
			drainer.Stop(0)
		}
		jmlog.Info("shutdown: ending offline engine before stalled work", "reason", why)
		if !engineStopped {
			stopEngineShadowWithFast(true)
			engineStopped = true
		}
		return stopFUSEOrOwner(true)
	}

	if server != nil {
		if err := server.DisableStart(); err != nil {
			jmlog.Error("shutdown could not retire NFS listener", "error", err)
			recordIncompleteShutdown(shutdownReasonIncomplete, "could not retire NFS listener: "+err.Error())
			return 0
		}
		quiesced := false
		if offline && hasOfflineBackendToCut() {
			quiesced = server.QuiesceClients(minDuration(shutdownOfflineCutWait, left()))
			if !quiesced && cutOfflineEngine("offline NFS RPCs stalled") {
				quiesced = server.QuiesceClients(left())
			}
		} else {
			quiesced = server.QuiesceClients(left())
		}
		if !quiesced {
			jmlog.Error("shutdown incomplete: accepted NFS RPCs still active")
			if lastShutdownOutcome().Reason == shutdownReasonIncomplete {
				recordIncompleteShutdown(shutdownReasonIncomplete, "accepted NFS RPCs still active")
			}
			return 0
		}
	}
	if !allowPending {
		globalMu.Lock()
		spool := globalSpool
		store := globalStore
		globalMu.Unlock()
		if clear, detail := inspectSpoolClear(spool); !clear {
			recordIncompleteShutdown(shutdownReasonUploadsPending, detail)
			return 0
		}
		if clear, detail := inspectPendingSymlinksClear(store); !clear {
			recordIncompleteShutdown(shutdownReasonUploadsPending, detail)
			return 0
		}
	}

	// Settle handler/drainer/callback work, but keep stores, Link and the
	// actual manager published until the FUSE lifecycle also completes.
	quiescedServer := false
	if offline && hasOfflineBackendToCut() {
		quiescedServer = quiesceServerSerialized(minDuration(shutdownOfflineCutWait, left()))
		if !quiescedServer && cutOfflineEngine("offline handler or drainer work stalled") {
			quiescedServer = quiesceServerSerialized(left())
		}
	} else {
		quiescedServer = quiesceServerSerialized(left())
	}
	if !quiescedServer {
		if lastShutdownOutcome().Reason == shutdownReasonIncomplete {
			detail := lastQuiesceFailureText()
			if detail == "" {
				detail = "handler or drainer still owns spool and metadata"
			}
			recordIncompleteShutdown(shutdownReasonIncomplete, detail)
		}
		return 0
	}
	// The NFS volume is gone and its handler quiesced: no engine call is in
	// flight. Stop the helper before FUSE (engine-direct design 2.7).
	if !engineStopped {
		stopEngineShadowWithFast(offline)
		engineStopped = true
	}
	if !stopFUSEOrOwner(offline) {
		return 0
	}
	// Final invariant: check BEFORE releasing stores, Link, or any retained
	// globals so shutdown can never close dependencies or report complete (1)
	// while any owned NFS or FUSE mount remains.
	if rem := remainingOwnedMounts(); len(rem) > 0 {
		jmlog.Error("shutdown refused to report complete while mounts remain", "remaining_mounts", rem)
		recordIncompleteShutdown(shutdownReasonIncomplete, "owned mounts remain after teardown")
		return 0
	}
	closeServerResourcesSerialized()
	globalMu.Lock()
	door := globalEngineDoor
	globalEngineDoor = nil
	globalMu.Unlock()
	pin.SetFUSEIdentityPath("")
	pin.SetBlockCacheMetricsAddr("")
	if door != nil {
		door.Close()
	}
	// Link owns the loopback endpoints used by the FUSE daemon, so it must
	// outlive soft stops (which intentionally leave FUSE mounted). A hard
	// shutdown is the matching lifecycle boundary: FUSE is gone and all tsnet
	// state/proxies can be released.
	if node := takeGlobalLinkNode(); node != nil {
		jmlog.Info("shutdown step", "component", "LinkNode.Stop")
		node.Stop()
	}

	if rem := remainingOwnedMounts(); len(rem) > 0 {
		jmlog.Error("shutdown refused to report complete while mounts remain", "remaining_mounts", rem)
		recordIncompleteShutdown(shutdownReasonIncomplete, "owned mounts remain after teardown")
		return 0
	}

	recordShutdownOutcome(shutdownOutcome{Complete: true, Reason: shutdownReasonComplete})
	jmlog.Close()
	return 1
}

//export NFSServerIsRunning
func NFSServerIsRunning() C.int {
	if serviceClientBuild {
		return forwardServiceInt("is-running", nil, nil)
	}
	// Snapshot-then-release. Holding globalMu across the read meant any
	// in-flight Shutdown (which holds globalMu for up to ~70 s during the
	// osascript admin prompt for unmount) would park IsRunning calls from
	// the menu-bar poller — blocking the UI's idle render loop.
	globalMu.Lock()
	server := globalServer
	globalMu.Unlock()
	running := server != nil && server.IsRunning()
	if running {
		return 1
	}
	return 0
}

// networkCostClass converts the host OS's path-cost signal into the automatic
// policy's cost override. Explicit operator force remains authoritative. The
// bool return is false when automatic passive classification should resume.
func networkCostClass(expensive, constrained bool) (netprofile.LinkClass, bool) {
	if expensive || constrained {
		return netprofile.ClassMetered, true
	}
	return 0, false
}

// startRedisURLs is Start's ingest of the configured metadata endpoint. It
// records the logical URL (before Link or debug rewrites) as the only
// endpoint "enroll-verify" checks (noteServingRedisURL: without it every
// desktop enroll-verify is refused, review 4 N16), and returns the runtime
// and route-policy URLs (redisURLsAtConfigIngest). One function, so Start
// cannot take the URLs without recording the endpoint.
func startRedisURLs(logical string) (runtimeURL, routePolicyURL string) {
	noteServingRedisURL(logical)
	return redisURLsAtConfigIngest(logical)
}

// redisURLsAtConfigIngest separates the endpoint used by all runtime traffic
// from the endpoint used only for route policy. In production with no debug
// override they are byte-identical. Acceptance can route runtime traffic
// through its bounded loopback accounting proxy without making NetWatcher
// classify lo0 instead of the real backend route.
func redisURLsAtConfigIngest(configured string) (runtimeURL, routePolicyURL string) {
	return health.MetaURLForMount(configured), configured
}

// backendRouteTarget extracts the probe-free routing target from the original
// configured Redis URL. Empty/malformed values fail closed to default-route
// classification; credentials and database indexes are never returned.
func backendRouteTarget(redisURL string) string {
	addr, _, err := metadata.ParseRedisURL(strings.TrimSpace(redisURL))
	if err != nil || strings.TrimSpace(addr) == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(host) == "" {
		return ""
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return ""
	}
	return addr
}

// resolveAndApplyBackendRouteCeiling is split out so tests can prove that the
// original target reaches policy application without opening a socket. The
// production resolver is health.ResolveRouteInterface (UDP connect routing
// lookup only; no packet is transmitted).
func resolveAndApplyBackendRouteCeiling(target string, resolver func(string) (string, error)) error {
	iface, err := health.ResolveBackendRoute(target, resolver)
	applyBackendRouteResult(iface, err)
	return err
}

// applyBackendRouteCeiling applies a successful route lookup.
func applyBackendRouteCeiling(iface string) { applyBackendRouteResult(iface, nil) }

// applyBackendRouteResult is the serving process's side of the tunnel
// ceiling. It goes through health.DefaultRouteCeiling, the same rule and the
// same failed-lookup fallback (keep the last ceiling; slow before any
// success) that the volume owner applies before it chooses the juicefs
// mount flags (FUSEConfig.RouteTarget).
func applyBackendRouteResult(iface string, err error) {
	p := netprofile.Default()
	tunneled, looked := health.DefaultRouteCeiling().Apply(p, iface, err)
	backendRoutePolicyState.tunneled.Store(tunneled)
	backendRoutePolicyState.ceilingApplied.Store(tunneled)
	if !looked {
		jmlog.Warn("backend route lookup failed; keeping the last link ceiling (slow if none)",
			"error", err.Error(), "route_ceiling", tunneled,
			"effective_class", p.Class().String())
		return
	}
	jmlog.Info("backend route link ceiling updated",
		"interface", iface,
		"effective_class", p.Class().String())
}

var hostNetworkCost = struct {
	sync.Mutex
	initialized bool
	expensive   bool
	constrained bool
}{}

func hostNetworkCostSnapshot() (observed, expensive, constrained bool) {
	hostNetworkCost.Lock()
	defer hostNetworkCost.Unlock()
	return hostNetworkCost.initialized, hostNetworkCost.expensive, hostNetworkCost.constrained
}

// NFSServerSetNetworkCost receives Network.framework's live path-cost signal
// from the macOS host. Passive RTT alone cannot identify a phone hotspot behind
// a low-latency Tailscale hop: that exact combination was classified Medium at
// startup and enabled source-thumbnail fallback, speculative warmers, and
// unrestricted background reads over cellular. The OS signal is authoritative
// for data-cost policy; when it clears, passive classification resumes.
//
//export NFSServerSetNetworkCost
func NFSServerSetNetworkCost(expensive C.int, constrained C.int) {
	if serviceClientBuild {
		forwardNetworkCost(int(expensive), int(constrained))
		return
	}
	exp := expensive != 0
	con := constrained != 0

	hostNetworkCost.Lock()
	if hostNetworkCost.initialized && hostNetworkCost.expensive == exp && hostNetworkCost.constrained == con {
		hostNetworkCost.Unlock()
		return
	}
	hostNetworkCost.initialized = true
	hostNetworkCost.expensive = exp
	hostNetworkCost.constrained = con
	hostNetworkCost.Unlock()

	p := netprofile.Default()
	// Keep OS cost separate from JM_NET_FORCE_CLASS/JM_NET_ADAPTIVE so a later
	// non-expensive callback cannot erase an explicit operator override.
	if class, costly := networkCostClass(exp, con); costly {
		p.SetNetworkCostClass(&class)
	} else {
		p.SetNetworkCostClass(nil)
	}
	// Drop measurements learned on the previous physical path. This preserves
	// both the explicit force and OS-cost class (Profile's documented contract).
	p.ResetForTransportChange()
	globalMu.Lock()
	selected := globalOwner
	globalMu.Unlock()
	if selected != nil {
		if err := selected.setCost(exp, con); err != nil {
			jmlog.Warn("selected owner network cost delivery uncertain", "error", err.Error())
		}
	}
	jmlog.Info("host network cost changed",
		"expensive", exp,
		"constrained", con,
		"effective_class", p.Class().String())
}

// StatsResult is the JSON stats returned to Swift.
type StatsResult struct {
	Running      bool   `json:"running"`
	EntryCount   int    `json:"entry_count"`
	LastSyncMs   int64  `json:"last_sync_ms"`
	LastSyncTime string `json:"last_sync_time"`
	ServerAddr   string `json:"server_addr"`
	HealthRedis  bool   `json:"health_redis"`
	HealthMinIO  bool   `json:"health_minio"`
	HealthFUSE   bool   `json:"health_fuse"`
}

//export NFSServerStats
func NFSServerStats() *C.char {
	if serviceClientBuild {
		return forwardServiceText("stats", nil, nil)
	}
	// Snapshot all globals under the lock, release IMMEDIATELY, then call
	// methods on the snapshots without holding globalMu. Each method we
	// call (RC.LastSyncDuration, server.Addr, monitor.Status) has its own
	// internal locking and can take milliseconds-to-seconds under load.
	// Holding globalMu across them meant a single slow Stats call would
	// block every other export — most importantly, Shutdown couldn't
	// proceed and IsRunning calls from the menu bar poller would queue
	// behind it. The menu freeze.
	//
	// Snapshots can briefly outlive their globals (e.g. mid-Shutdown), but
	// the underlying objects are not yet finalized when their pointers are
	// nil'd — they're still alive until their .Stop() returns and Go GCs
	// them. So calling a method on a snapshot post-nil is safe; it returns
	// a stale-but-coherent reading. The next poll cycle 2 s later picks up
	// the cleared state.
	globalMu.Lock()
	server := globalServer
	rc := globalRC
	monitor := globalMonitor
	globalMu.Unlock()

	stats := StatsResult{Running: server != nil && server.IsRunning()}
	if rc != nil {
		stats.LastSyncMs = rc.LastSyncDuration().Milliseconds()
		stats.LastSyncTime = rc.LastSyncTime().Format(time.RFC3339)
		stats.EntryCount = rc.LastSyncEntries()
	}
	if server != nil {
		stats.ServerAddr = server.Addr()
	}
	if monitor != nil {
		status := monitor.Status()
		stats.HealthRedis = status.Redis.Healthy
		stats.HealthMinIO = status.MinIO.Healthy
		stats.HealthFUSE = status.FUSE.Healthy
	}

	data, _ := json.Marshal(stats)
	return C.CString(string(data))
}

//export NFSServerFreeString
func NFSServerFreeString(s *C.char) {
	C.free(unsafe.Pointer(s))
}

// NFSServerMetrics returns the same JSON payload exposed at /metrics.
// Useful for the menu bar app when the HTTP server isn't reachable
// (e.g. when metrics-addr is disabled or behind a firewall).
//
//export NFSServerMetrics
func NFSServerMetrics() *C.char {
	if serviceClientBuild {
		return forwardServiceText("metrics", nil, nil)
	}
	snap := metrics.Default().Snapshot()
	data, _ := json.Marshal(snap)
	return C.CString(string(data))
}

// SyncNow triggers an immediate metadata reconciliation.
//
//export NFSServerSyncNow
func NFSServerSyncNow() *C.char {
	if serviceClientBuild {
		return forwardServiceText("sync", nil, nil)
	}
	// Snapshot RC under the lock, release, then run the (slow) SyncOnce
	// without holding globalMu. SyncOnce does a Redis Lua EVAL bounded by
	// 120 s — holding globalMu across that window would freeze every other
	// export, including the menu-bar poller's Stats calls. The user's
	// "Sync Now froze the app" report was directly this bug.
	globalMu.Lock()
	rc := globalRC
	globalMu.Unlock()

	if rc == nil {
		return C.CString("error: not running")
	}

	if err := rc.SyncOnce(); err != nil {
		return C.CString(fmt.Sprintf("error: %v", err))
	}
	return C.CString("ok")
}

// SearchResult is the JSON search result returned to Swift.
type SearchResult struct {
	Path  string  `json:"path"`
	Name  string  `json:"name"`
	IsDir bool    `json:"is_dir"`
	Size  int64   `json:"size"`
	Mtime string  `json:"mtime"`
	Rank  float64 `json:"rank"`
}

// NFSServerSearch performs a full-text search on filenames.
// query: the search string (partial match supported, e.g. "explosion")
// limit: max results (0 = default 50)
// parentPath: scope to subtree (empty = search all)
// Returns JSON array of SearchResult, or "error: ..." on failure.
//
//export NFSServerSearch
func NFSServerSearch(query *C.char, limit C.int, parentPath *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("search", []string{C.GoString(query), C.GoString(parentPath)}, []int{int(limit)})
	}
	// Snapshot store under the lock; release; run the FTS query without
	// the lock. Search reads the SQLite FTS5 index which can take tens of
	// milliseconds on a 100K+ entry corpus — holding globalMu for that
	// duration would block the popover's poller.
	globalMu.Lock()
	store := globalStore
	globalMu.Unlock()

	if store == nil {
		return C.CString("error: not running")
	}

	q := C.GoString(query)
	pp := C.GoString(parentPath)
	lim := int(limit)

	results, err := store.Search(q, lim, pp)
	if err != nil {
		return C.CString(fmt.Sprintf("error: %v", err))
	}

	out := make([]SearchResult, len(results))
	for i, r := range results {
		out[i] = SearchResult{
			Path:  r.Entry.Path,
			Name:  r.Entry.Name,
			IsDir: r.Entry.IsDir,
			Size:  r.Entry.Size,
			Mtime: r.Entry.Mtime.Format(time.RFC3339),
			Rank:  r.Rank,
		}
	}

	data, _ := json.Marshal(out)
	return C.CString(string(data))
}

// nfsMountArgs derives the mount_nfs source + options string from the NFS
// server's listen address and its enforced export path. Shared by the
// interactive (mountNFSWithPrompt)
// and non-interactive (mountNFSNonInteractive) paths so the heavily-tuned
// option string below can never fork between them. The export path must come
// from the server that will answer MOUNT; a legacy host:/ source is refused.
func nfsMountArgs(serverAddr, exportPath string) (source, opts string, err error) {
	if !validNFSExportPath(exportPath) {
		return "", "", fmt.Errorf("invalid NFS export path %q", exportPath)
	}
	host, port, err := net.SplitHostPort(serverAddr)
	if err != nil || host == "" {
		return "", "", fmt.Errorf("invalid NFS listener address %q", serverAddr)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", "", fmt.Errorf("invalid NFS listener port %q", port)
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	opts = nfsMountOpts(port)
	return host + ":" + exportPath, opts, nil
}

func nfsServerConfig(cfg ServerConfig) jmnfs.Config {
	return jmnfs.Config{
		ListenAddr: cfg.ListenAddr,
		FUSEPath:   cfg.FUSEPath,
		VolumeName: cfg.VolumeName,
		MountPoint: cfg.MountPoint,
		// LB-4: membuf tuning from preferences. 0/absent → package
		// defaults (2 GiB budget, 128 MB file limit) via NewMemoryBuffer's
		// <= 0 fallback, so old config JSON behaves identically.
		MemBufBudgetMB:    cfg.MemoryBufferMB,
		MemBufFileLimitMB: cfg.MemBufFileLimitMB,
		NativePreviewWarm: &cfg.NativePreviewWarm,
		// After a crash the app does not take its old mount over: the mount
		// helper, or the next start (retireOrphanNFS), forces it away. So
		// ExportMounted stays nil, each start has a new export, and the state
		// folder only says how the last run ended.
		ExportStateDir: jmnfs.ExportStateDirFor(cfg.DBPath),
		ExportVolume:   jmnfs.ExportVolume(cfg.RedisURL),
	}
}

func validNFSExportPath(path string) bool {
	_, ok := mountbroker.ExportToken(path)
	return ok
}

// Both callers use the retained user-owned mount controller. Only an explicit
// user path may authorize exact directory setup; unattended recovery never
// prompts or transfers directory ownership. mount_nfs itself is never elevated.
func mountNFSNonInteractive(serverAddr, exportPath, mountPoint string) error {
	return startOwnedNFSMount(serverAddr, exportPath, mountPoint, false)
}

func mountNFSWithPrompt(serverAddr, exportPath, mountPoint string) error {
	return startOwnedNFSMount(serverAddr, exportPath, mountPoint, true)
}

// nfsMountOpts delegates to serve.NFSMountOpts, the canonical macOS mount_nfs
// option string shared with internal/serve (including timeo=400, hard, intr,
// mutejukebox, nonegnamecache, nordirplus, dsize=1048576, and validated JM_NFS_ACREG /
// JM_NFS_ACDIR / JM_NFS_LEGACY_ACTIMEO handling).
func nfsMountOpts(port string) string {
	return serve.NFSMountOpts(port)
}

// runProcessBounded starts a cleanup process and returns at the deadline even
// when the child is stuck in an uninterruptible kernel syscall. Go's
// CommandContext(...).Run() is not sufficient here: after its context fires it
// kills the child and then waits to reap it, and that Wait can remain blocked
// behind a wedged diskutil/umount indefinitely.
func runProcessBounded(timeout time.Duration, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		_ = cmd.Process.Kill()
		// The waiter remains responsible for reaping the child if and when the
		// kernel releases it. Shutdown must not wait for that event.
		return fmt.Errorf("%s timed out after %s: %w", name, timeout, context.DeadlineExceeded)
	}
}

var errNFSWriteProbeDisarmed = errors.New("NFS write probe helpers are disarmed")
var errNFSWriteProbeHelperActive = errors.New("a previous NFS write probe helper is still exiting")

// nfsWriteProbeProcessTracker owns the real child-process lifetime behind the
// write-readiness verifier. Tracking only the Go verifier is insufficient on
// macOS: after SIGKILL, a dd blocked in an NFS open can remain in the kernel
// until force-unmount releases it. The active entry is therefore removed only
// after cmd.Wait returns.
type nfsWriteProbeProcessTracker struct {
	mu        sync.Mutex
	accepting bool
	active    map[*exec.Cmd]struct{}
}

func newNFSWriteProbeProcessTracker() *nfsWriteProbeProcessTracker {
	return &nfsWriteProbeProcessTracker{active: make(map[*exec.Cmd]struct{})}
}

func (p *nfsWriteProbeProcessTracker) enable(on bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on && len(p.active) != 0 {
		p.accepting = false
		return false
	}
	p.accepting = on
	return true
}

func (p *nfsWriteProbeProcessTracker) run(timeout time.Duration, name string, args ...string) error {
	err, _ := p.runTracked(timeout, name, args...)
	return err
}

// runTracked also returns a channel closed only after cmd.Wait completes. A
// timed-out caller can use it to defer safe sentinel cleanup until the killed
// process no longer holds the NFS mount.
func (p *nfsWriteProbeProcessTracker) runTracked(timeout time.Duration, name string, args ...string) (error, <-chan struct{}) {
	cmd := exec.Command(name, args...)
	reaped := make(chan struct{})
	reject := func(err error) (error, <-chan struct{}) {
		close(reaped)
		return err, reaped
	}
	// Start and register under the same lock used by stopAndWait. Shutdown can
	// therefore either observe+kill this exact child or reject it before start;
	// there is no untracked gap between the accepting check and cmd.Start.
	p.mu.Lock()
	if !p.accepting {
		p.mu.Unlock()
		return reject(errNFSWriteProbeDisarmed)
	}
	// A timed-out SIGKILLed helper can remain in an uninterruptible kernel NFS
	// open. Never stack a second dd/rm beside it; retries stay fail-closed until
	// Wait proves the previous process is really gone.
	if len(p.active) != 0 {
		p.mu.Unlock()
		return reject(errNFSWriteProbeHelperActive)
	}
	if err := cmd.Start(); err != nil {
		p.mu.Unlock()
		return reject(err)
	}
	p.active[cmd] = struct{}{}
	p.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		delete(p.active, cmd)
		p.mu.Unlock()
		close(reaped)
		done <- err
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err, reaped
	case <-timer.C:
		_ = cmd.Process.Kill()
		// Do not remove the active entry here. Wait owns that transition, so a
		// kernel-blocked child remains visible to shutdown's bounded drain.
		return fmt.Errorf("%s timed out after %s: %w", name, timeout, context.DeadlineExceeded), reaped
	}
}

func (p *nfsWriteProbeProcessTracker) activeCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.active)
}

// stopAndWait closes the start gate, kills every registered helper, and waits
// until Wait has actually reaped each one or the shared shutdown deadline
// expires. The force-unmount ladder proceeds on timeout; the important
// guarantees are that no new helper can start and every survivor is SIGKILLed.
func (p *nfsWriteProbeProcessTracker) stopAndWait(deadline time.Time) (bool, int) {
	p.mu.Lock()
	p.accepting = false
	children := make([]*exec.Cmd, 0, len(p.active))
	for cmd := range p.active {
		children = append(children, cmd)
	}
	p.mu.Unlock()
	for _, cmd := range children {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	for {
		active := p.activeCount()
		if active == 0 {
			return true, 0
		}
		if !time.Now().Before(deadline) {
			return false, active
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// unmountNFS joins the live controller and requires fresh absence before
// releasing custody. Unknown or foreign mounts retain the serving stack.
func unmountNFS(mountPoint string) bool {
	return stopOwnedNFSMount(mountPoint)
}

func unmountNFSErr(mountPoint string) error {
	return stopOwnedNFSMountErr(mountPoint)
}

// The runner seam is retained so the foreign/replaced-mount regression tests
// can prove that no destructive command is dispatched. It must not be used
// again without an instance-safe broker contract.
func unmountNFSWith(mountPoint string, inspect func(string) nfsMountOwnership, _ func(time.Duration, string, ...string) error) bool {
	if mountPoint == "" || inspect(mountPoint) == nfsMountAbsent {
		return true
	}
	jmlog.Error("NFS detach incomplete: kernel mount ownership is unproved", "mount_point", mountPoint)
	return false
}

func isMounted(path string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := mounttable.Output(ctx)
	if err != nil {
		// A fresh lookup that also times out distinguishes a likely stale
		// mount from a normal local directory when getfsstat itself is wedged.
		// Treat the former as mounted so the configured-path recovery flow
		// attempts a scoped force-unmount instead of mounting on top of it.
		stale := !nfsMountResponsive(path, 300*time.Millisecond)
		jmlog.Warn("mount table unavailable during ownership check",
			"path", path, "treating_as_stale_mount", stale, "error", err.Error())
		return stale
	}
	return strings.Contains(string(out), " "+path+" ")
}

type nfsMountOwnership uint8

const (
	nfsMountAbsent nfsMountOwnership = iota
	nfsMountOurs
	nfsMountForeignOrUnknown
)

// A mount-table entry is observation, not an ownership receipt. Even a matching
// generation can have been mounted by another process. Until broker-backed
// adoption exists, present entries are foreign/unknown and only absence is
// authoritative. In particular a legacy loopback root export is never ours.
func classifyConfiguredNFSMount(path string, out []byte, lookupErr error) nfsMountOwnership {
	if path == "" || lookupErr != nil {
		return nfsMountForeignOrUnknown
	}
	needle := " on " + path
	found := false
	state := nfsMountAbsent
	for _, line := range strings.Split(string(out), "\n") {
		idx := strings.Index(line, needle)
		if idx < 0 {
			continue
		}
		tail := line[idx+len(needle):]
		if tail != "" && !strings.HasPrefix(tail, " ") {
			continue // A different mount point with this path as a prefix.
		}
		if !strings.HasPrefix(tail, " (") {
			return nfsMountForeignOrUnknown
		}
		if found {
			return nfsMountForeignOrUnknown
		}
		found = true
		state = nfsMountForeignOrUnknown
	}
	return state
}

func inspectConfiguredNFSMount(path string) nfsMountOwnership {
	if path == "" {
		return nfsMountForeignOrUnknown
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := observeOwnedNFS(ctx)
	if err != nil {
		jmlog.Warn("mount table unavailable during NFS ownership check", "path", path, "error", err.Error())
		return nfsMountForeignOrUnknown
	}
	// An empty mount table cannot establish absence on a running system.
	if len(snapshot.Entries) == 0 || !mountbroker.ObservedAbsent(snapshot, path) {
		return nfsMountForeignOrUnknown
	}
	return nfsMountAbsent
}

// nfsMountResponsive proves that an existing kernel NFS mount can exchange a
// fresh RPC with the currently-running loopback server. A stat of the mount
// root is insufficient: macOS can satisfy it from its attribute cache after
// the previous app process has died. Looking up a process-unique missing name
// forces an uncached NFS LOOKUP while remaining read-only. Both ENOENT and an
// improbable existing file are successful server responses; a timeout or I/O
// error means the mount must not be reused.
func nfsMountResponsive(path string, timeout time.Duration) bool {
	return nfsMountResponsiveWith(path, timeout, os.Lstat)
}

func nfsMountResponsiveWith(path string, timeout time.Duration, lstat func(string) (os.FileInfo, error)) bool {
	if path == "" || timeout <= 0 || lstat == nil {
		return false
	}
	probe := filepath.Join(path, fmt.Sprintf(".jm-live-probe-%d-%d", os.Getpid(), time.Now().UnixNano()))
	done := make(chan error, 1)
	go func() {
		_, err := lstat(probe)
		done <- err
	}()
	select {
	case err := <-done:
		return err == nil || errors.Is(err, os.ErrNotExist)
	case <-time.After(timeout):
		return false
	}
}

// mountAt parses `mount` output and returns the current owner of the given
// mount point, if any.
//
// macOS `mount` output line format is "source on /path (type, opts...)".
// We return:
//   - source: e.g. "JuiceFS:zpool" or "127.0.0.1:11049"
//   - kind:   the parenthesized type token, e.g. "macfuse", "nfs"
//   - found:  true if a line for `path` was located
//
// On parse failure, found is false.
func mountAt(path string) (source string, kind string, found bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := mounttable.Output(ctx)
	if err != nil {
		jmlog.Warn("mount table unavailable during conflict check", "path", path, "error", err.Error())
		return "", "", false
	}
	// Walk every line; match on " on <path> (" so partial-prefix paths
	// (e.g. "/Volumes/zpool" vs "/Volumes/zpool2") don't false-positive.
	needle := " on " + path + " ("
	for _, line := range strings.Split(string(out), "\n") {
		idx := strings.Index(line, needle)
		if idx < 0 {
			continue
		}
		source = strings.TrimSpace(line[:idx])
		// Type token is between the first "(" after needle and the next "," or ")"
		rest := line[idx+len(needle)-1:] // include the leading "(" so we re-find it
		op := strings.Index(rest, "(")
		if op >= 0 {
			tail := rest[op+1:]
			end := strings.IndexAny(tail, ",)")
			if end > 0 {
				kind = strings.TrimSpace(tail[:end])
			}
		}
		return source, kind, true
	}
	return "", "", false
}

// isOurFUSEMount reports whether the existing mount at `path` looks like a
// JuiceFS FUSE mount we (or a previous instance of us) put there. The source
// reported by macOS for a JuiceFS-on-macfuse mount is "JuiceFS:<volname>"
// (e.g. "JuiceFS:zpool") with type "macfuse".
func isOurFUSEMount(source, kind string) bool {
	if !strings.HasPrefix(source, "JuiceFS:") {
		return false
	}
	// kind is best-effort; if we can't parse it, accept on source alone
	// (older macOS versions report the fs type differently).
	if kind == "" {
		return true
	}
	return strings.Contains(kind, "fuse") || strings.Contains(kind, "macfuse")
}

// preMountConflictCheck inspects the kernel mount table for any foreign mount
// at the FUSE path or the NFS mount point. If a foreign mount is found, returns
// a JSON-encoded error string that includes which path, who owns it, and a
// suggested resolution. Returns "" if both paths are clear (or already owned
// by us — which the existing soft-stop reuse logic will pick up downstream).
func preMountConflictCheck(fusePath, mountPoint string) string {
	if fusePath != "" {
		if src, kind, found := mountAt(fusePath); found {
			if !isOurFUSEMount(src, kind) {
				return formatMountConflictError(fusePath, src, kind,
					"Another volume is using this path. JuiceMount detaches only the mounts it created, so eject that volume in Finder, then start JuiceMount again.")
			}
		}
	}
	if mountPoint != "" {
		if inspectConfiguredNFSMount(mountPoint) == nfsMountForeignOrUnknown {
			return fmt.Sprintf("mount conflict at %s: existing mount ownership is unverified; recovery is incomplete", mountPoint)
		}
	}
	return ""
}

// formatMountConflictError builds the human-readable error string Swift will
// surface in the popover's lastError field.
func formatMountConflictError(path, source, kind, hint string) string {
	if kind == "" {
		kind = "unknown"
	}
	return fmt.Sprintf(
		"mount conflict at %s: foreign mount in place (source=%q, type=%s). %s",
		path, source, kind, hint)
}

// fuseLooksHealthy checks reuse/data-plane readiness, not mount ownership.
// A complete snapshot must match exactly. If observation fails, retain the
// previous bounded data-plane fallback; mount creation still separately needs
// a fresh complete snapshot and owner/generation custody.
func fuseLooksHealthy(path string) bool {
	if runtime.GOOS != "darwin" {
		// The bundled native helper is Darwin-only. Preserve the prior
		// cross-platform reuse probe and its observation-error fallback.
		if path == "" {
			return false
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		out, err := mounttable.Output(ctx)
		if err == nil && !strings.Contains(string(out), path) {
			return false
		}
		return health.WaitForFUSEDataPlaneStable(path, 2*time.Second)
	}
	observe := func(ctx context.Context) (mounttable.Snapshot, error) {
		executable, err := os.Executable()
		if err != nil {
			return mounttable.Snapshot{}, err
		}
		return mounttable.SnapshotFromHelper(ctx, filepath.Join(filepath.Dir(executable), "juicemount-mount-probe"))
	}
	return fuseLooksHealthyWith(path, observe, health.WaitForFUSEDataPlaneStable)
}

func fuseLooksHealthyWith(path string, observe func(context.Context) (mounttable.Snapshot, error),
	stable func(string, time.Duration) bool) bool {
	if path == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := observe(ctx)
	if err != nil {
		jmlog.Warn("FUSE reuse mount observation unavailable; checking data plane only", "error", err)
		return stable(path, 2*time.Second)
	}
	if !fuseSnapshotMatchesPath(snapshot, path) {
		return false
	}
	return stable(path, 2*time.Second)
}

func fuseSnapshotMatchesPath(snapshot mounttable.Snapshot, path string) bool {
	if snapshot.Version != 1 || snapshot.BootID == "" || path == "" {
		return false
	}
	folded, found := strings.ToLower(path), false
	for _, entry := range snapshot.Entries {
		if strings.EqualFold(entry.Path, path) {
			if found || entry.Path != path || entry.Type != "macfuse" ||
				!strings.HasPrefix(entry.Source, "JuiceFS:") || len(entry.Source) <= len("JuiceFS:") ||
				entry.FSID == [2]int32{} {
				return false
			}
			found = true
		} else if strings.HasPrefix(strings.ToLower(entry.Path), folded+string(os.PathSeparator)) {
			return false
		}
	}
	return found
}

// recordExistingBootNFSMount runs while NFSServerStart holds globalMu. Even
// when FUSE readiness defers a new mount, an old kernel NFS mount must remain
// visible to StopMount/Shutdown so it cannot be orphaned with closed stores.
func recordExistingBootNFSMount(mountPoint string, probe func(string) nfsMountOwnership) bool {
	if mountPoint == "" {
		return false
	}
	mounted := probe(mountPoint) == nfsMountOurs
	if mounted {
		globalMountPath = mountPoint
	}
	return mounted
}

// bootNFSMountAllowed is the startup publication gate for the user-visible
// loopback NFS volume. An empty FUSE path preserves the explicit NFS-only
// configuration used by focused/dev setups. A normal online desktop boot must
// prove that JuiceFS is ready. cachedOnly is the deliberate local-first
// exception: offline handler gates prevent any request from falling through to
// the unverified backing directory while the cached namespace remains useful.
func bootNFSMountAllowed(fusePath string, fuseReady, cachedOnly bool) bool {
	return fusePath == "" || fuseReady || cachedOnly
}

// nfsListenerMayStart applies the same backing-store gate one layer earlier.
// Keeping the listener closed for an ONLINE partial mount prevents clients from
// entering a handler backed by a plain directory; cached-only mode is safe
// because the handler's offline gates remain engaged until FUSE recovery.
func nfsListenerMayStart(fusePath string, fuseReady, cachedOnly bool) bool {
	return bootNFSMountAllowed(fusePath, fuseReady, cachedOnly)
}

// waitForFUSEResponsive polls fuseLooksHealthy until it succeeds or the
// timeout expires. We use this right before starting the health monitor
// so the monitor's initial synchronous check doesn't see a transient
// in-flight mount.
func waitForFUSEResponsive(path string, timeout time.Duration) bool {
	return health.WaitForFUSEDataPlaneStable(path, timeout)
}

// needsFUSEMonitorSettle keeps the late-recovery safety net without paying for
// a duplicate remote data-plane proof on the common successful boot path.
// bootFUSEReady is set only after FUSEManager.Mount or fuseLooksHealthy has
// already completed the same two-consecutive readiness check.
func needsFUSEMonitorSettle(fusePath string, bootFUSEReady bool) bool {
	return fusePath != "" && !bootFUSEReady
}

// ----------------------------------------------------------------------------
// Pin / offline / prefetch exports (Swift app + CLI use these)
// ----------------------------------------------------------------------------

// pinStorePath puts the pin DB next to the metadata DB but as its own file.
func pinStorePath(metadataDBPath string) string {
	if metadataDBPath == "" || metadataDBPath == ":memory:" {
		return ":memory:"
	}
	dir := metadataDBPath
	for i := len(dir) - 1; i >= 0; i-- {
		if dir[i] == '/' {
			dir = dir[:i]
			break
		}
	}
	return dir + "/pin.db"
}

// derivStorePath puts the Tier-B derivative index (JM-14) next to the metadata
// DB as its own SQLite file, so it doesn't contend on metadata.db / pin.db WALs.
func derivStorePath(metadataDBPath string) string {
	if metadataDBPath == "" || metadataDBPath == ":memory:" {
		return ":memory:"
	}
	dir := metadataDBPath
	for i := len(dir) - 1; i >= 0; i-- {
		if dir[i] == '/' {
			dir = dir[:i]
			break
		}
	}
	return dir + "/derivatives.db"
}

// PinResult is the JSON returned to Swift after a Pin call.
type PinResult struct {
	OK          bool   `json:"ok"`
	FilesPinned int    `json:"files_pinned"`
	BytesTotal  int64  `json:"bytes_total"`
	Error       string `json:"error,omitempty"`
	// Scanning is true when the pin's subtree enumeration was kicked off
	// asynchronously (R-2). FilesPinned/BytesTotal are 0 in that case — the
	// real counts land in /cache-status as the walk completes. The UI shows a
	// "Scanning…" row meanwhile (see pin.ScanningRoots).
	//
	// NOT omitempty: Swift's synthesized Codable uses required decode() for
	// this non-optional Bool, so a missing key throws keyNotFound and aborts
	// the whole PinResult decode (the roots:null lesson). Always emit it.
	Scanning bool `json:"scanning"`
}

// NFSServerPin pins a file or directory tree for offline availability.
// Walks the tree under fusePath equivalent (since the user passes a
// /Volumes/zpool path, we translate to the FUSE mount root) and adds
// every regular file to the pin registry. The prefetcher daemon picks
// them up and warms the cache.
//
// R-2: the subtree walk can take TENS OF SECONDS on a large reel. Doing it
// synchronously left the menu-bar UI dead (no spinner, no new root) until it
// finished — "pinning looks broken." We now mark the root as scanning, return
// immediately, and run the walk + insert on a background goroutine. The UI
// shows "Scanning <folder>…" (pin.ScanningRoots in /cache-status) the instant
// the click lands, then the real pinned-root row takes over once rows exist.
//
//export NFSServerPin
func NFSServerPin(rootPath *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("pin", []string{C.GoString(rootPath)}, nil)
	}
	globalMu.Lock()
	pinStore := globalPinStore
	mountPath := globalMountPath
	fusePath := globalFUSEPath
	prefetcher := globalPrefetcher
	rc := globalRC
	store := globalStore
	globalMu.Unlock()

	return jsonStr(pinRootResultWithStore(C.GoString(rootPath), pinStore, prefetcher, rc, store, mountPath, fusePath))
}

func pinRootResult(root string, pinStore *pin.Store, prefetcher *pin.Prefetcher,
	rc *metadata.RedisClient, mountPath, fusePath string) PinResult {
	return pinRootResultWithStore(root, pinStore, prefetcher, rc, nil, mountPath, fusePath)
}

func pinRootResultWithStore(root string, pinStore *pin.Store, prefetcher *pin.Prefetcher,
	rc *metadata.RedisClient, store *metadata.Store, mountPath, fusePath string) PinResult {
	if pinStore == nil {
		return PinResult{Error: "pin store not initialized"}
	}
	walkPath := translateMountToFUSE(root, mountPath, fusePath)

	// Internal namespaces cannot be mirrored offline.
	if rel := metaRelPath(root, mountPath); metadata.ScanFilteredPath(rel) {
		jmlog.Warn("pin rejected: cannot pin internal namespace", "root", root, "rel", rel)
		return PinResult{Error: "cannot pin internal namespace (.trash/.juicemount)"}
	}
	if prefetcher == nil {
		return PinResult{Error: "prefetcher not running"}
	}
	if !schedulePinWalkWithStore(prefetcher, pinStore, rc, store, root, walkPath, mountPath, fusePath) {
		return PinResult{Error: "prefetcher stopping"}
	}
	return PinResult{OK: true, Scanning: true}
}

// schedulePinWalk admits the complete scan, SQL insert and metadata warm under
// the captured prefetcher's stop join. The marker is cleared on every exit.
func schedulePinWalk(pf *pin.Prefetcher, ps *pin.Store, rc *metadata.RedisClient, root, walkPath, mountPath, fusePath string) bool {
	return schedulePinWalkWithStore(pf, ps, rc, nil, root, walkPath, mountPath, fusePath)
}

func recordPinRootInode(ps *pin.Store, store *metadata.Store, root, mountPath string) uint64 {
	if ps == nil || store == nil {
		return 0
	}
	rel := metaRelPath(root, mountPath)
	if rel == "" || rel == "." {
		return 0
	}
	ino := store.FolderNumberQuiet(rel)
	if ino == 0 {
		if ent := store.LookupByPath(rel); ent != nil && ent.Inode > 1 && !ent.LocalOnly && !metadata.IsSyntheticInode(ent.Inode) {
			ino = ent.Inode
		}
	}
	if ino > 1 && !metadata.IsSyntheticInode(ino) {
		_ = ps.EnsureRootInode(root, ino)
		return ino
	}
	return 0
}

func schedulePinWalkWithStore(pf *pin.Prefetcher, ps *pin.Store, rc *metadata.RedisClient, store *metadata.Store, root, walkPath, mountPath, fusePath string) bool {
	// The walk and the insert run one after the other on the walk goroutine.
	var walked pin.RootWalk
	return schedulePinWalkWith(pf, root, walkPath, mountPath, fusePath,
		func(p string) ([]pin.Entry, error) {
			entries, err := pin.CountFilesUnder(p)
			walked = pin.WalkResult(pinWalkErrToMount(err, fusePath, mountPath), time.Now())
			return entries, err
		},
		func(entries []pin.Entry) error {
			if err := ps.PinMany(entries); err != nil {
				return err
			}
			// Folders the walk could not read show on the root (C-H6).
			_ = ps.RecordRootWalk(root, walked)
			recordPinRootInode(ps, store, root, mountPath)
			return nil
		},
		func(ctx context.Context) {
			warmPinnedMetadata(ctx, rc, root, mountPath)
			recordPinRootInode(ps, store, root, mountPath)
		})
}

// The injected operations let lifecycle tests hold the real scheduling path at
// the walk, SQL insert and final metadata stages without timing assumptions.
func schedulePinWalkWith(pf *pin.Prefetcher, root, walkPath, mountPath, fusePath string,
	countFiles func(string) ([]pin.Entry, error), pinMany func([]pin.Entry) error, warm func(context.Context)) bool {
	if pf == nil {
		return false
	}
	ctx := pf.Context()
	ready := make(chan struct{})
	if !pf.TryGo(func() {
		<-ready // Admission is complete before the marker becomes visible.
		defer func() {
			if rec := recover(); rec != nil {
				jmlog.Warn("pin walk panicked (recovered)", "root", root, "panic", fmt.Sprint(rec))
			}
			pin.ClearScanning(root)
		}()
		if ctx.Err() != nil {
			return
		}
		entries, err := countFiles(walkPath)
		var partial *pin.WalkError
		if errors.As(err, &partial) {
			// Pin what was read; the root shows the rest as unreadable. When
			// nothing was readable no root is made, so the log line is all:
			// a root exists only while it has a pinned file, which keeps
			// an unpin by 0.5.2 (files table only) final after a downgrade.
			jmlog.Warn("pin walk could not read every folder", "root", root, "unreadable", partial.Count, "error", err.Error())
		} else if err != nil {
			jmlog.Warn("pin walk failed", "root", root, "error", err.Error())
			return
		}
		if ctx.Err() != nil {
			return
		}
		var totalBytes int64
		for i := range entries {
			entries[i].Path = translateFUSEToMount(entries[i].Path, fusePath, mountPath)
			entries[i].PinRoot = root
			totalBytes += entries[i].Size
		}
		pin.UpdateScanProgress(root, len(entries), totalBytes)
		if ctx.Err() != nil {
			return
		}
		// PinMany may be inside a noncancelable SQLite transaction when stop
		// arrives. Its returned effect remains joined before resource closure.
		if err := pinMany(entries); err != nil {
			jmlog.Warn("pin insert failed", "root", root, "files", len(entries), "error", err.Error())
			return
		}
		jmlog.Info("pinned folder", "root", root, "files", len(entries), "gb", totalBytes>>30)
		pf.Wake()
		if ctx.Err() == nil {
			warm(ctx)
		}
	}) {
		return false
	}
	pin.MarkScanning(root)
	close(ready)
	return true
}

// NFSServerUnpin removes a pin root and all its files from the registry.
//
//export NFSServerUnpin
func NFSServerUnpin(rootPath *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("unpin", []string{C.GoString(rootPath)}, nil)
	}
	globalMu.Lock()
	pinStore := globalPinStore
	globalMu.Unlock()

	if pinStore == nil {
		return jsonStr(PinResult{Error: "pin store not initialized"})
	}
	n, err := pinStore.Unpin(C.GoString(rootPath))
	if err != nil {
		return jsonStr(PinResult{Error: err.Error()})
	}
	return jsonStr(PinResult{OK: true, FilesPinned: n})
}

// CacheStatus is the JSON returned by NFSServerCacheStatus.
type CacheStatus struct {
	Aggregate   pin.AggregateStats `json:"aggregate"`
	Roots       []pin.RootSummary  `json:"roots"`
	LiveStats   pin.LiveStats      `json:"live"`
	OfflineMode bool               `json:"offline_mode"`
	// Capacity is the pinned-set-vs-disk verdict (R-1). OverCapacity true means
	// the pinned set can't be kept fully resident; the UI shows a "free disk or
	// unpin" banner with ShortfallBytes.
	Capacity pin.CapacityVerdict `json:"capacity"`
	// CacheUsedBytes (A2) is the TRUE on-disk block-cache size, exposed as an
	// unambiguous top-level field so the app + OpenLoupe stop reporting the
	// pinned-only Aggregate.CachedBytes as "cache used" (the long-standing
	// metric bug: pinned files are a SUBSET of the real LRU block cache).
	// Sourced from JuiceFS's authoritative juicefs_blockcache_bytes gauge
	// (scraped from the FUSE daemon's prometheus /metrics), falling back to a
	// du of the cache dir (Capacity.CacheUsageBytes) when the scrape is
	// unavailable.
	CacheUsedBytes int64 `json:"cache_used_bytes"`
	// Scanning lists pin roots whose subtree is still being enumerated (R-2).
	// The UI renders a "Scanning <folder>…" row until the real pinned root
	// appears in Roots.
	Scanning []pin.ScanningRoot `json:"scanning"`
}

//export NFSServerCacheStatus
func NFSServerCacheStatus() *C.char {
	if serviceClientBuild {
		return forwardServiceText("cache-status", nil, nil)
	}
	return jsonStr(engineCacheStatus())
}

// engineCacheStatus is the serving engine's cache snapshot. Only the serving
// process (built without the serviceclient tag) produces it; the desktop
// archive forwards to that process instead. It is separate from the C export
// so the contract test can check the engine document in both builds.
func engineCacheStatus() CacheStatus {
	// Snapshot-then-release (see NFSServerStats comment for rationale).
	// CacheStatus is called every 2 s by the popover; cannot park behind
	// other long-held globalMu callers.
	globalMu.Lock()
	pinStore := globalPinStore
	prefetcher := globalPrefetcher
	globalMu.Unlock()

	if pinStore == nil {
		return CacheStatus{OfflineMode: pin.IsOffline(), Roots: []pin.RootSummary{}, Scanning: []pin.ScanningRoot{}}
	}
	cs := CacheStatus{OfflineMode: pin.IsOffline(), Capacity: pin.Capacity(), Scanning: pin.ScanningRoots()}
	// cache_used_bytes = the TRUE on-disk JuiceFS block-cache size. PREFER the
	// authoritative juicefs_blockcache_bytes gauge scraped LAZILY (≤ once per
	// ~2s, never per-RPC — NFS hot-path discipline) from the FUSE daemon's
	// prometheus endpoint; FALL BACK to the existing cache-dir du
	// (Capacity.CacheUsageBytes) when the scrape is unavailable (addr unknown,
	// endpoint not yet up, transient miss). Nil/err-safe and non-blocking.
	cs.CacheUsedBytes = cs.Capacity.CacheUsageBytes // fallback: cache-dir du
	if bc, ok := pin.BlockCacheBytes(); ok {
		cs.CacheUsedBytes = bc // authoritative block-cache gauge
		// Clamp DOWN to the on-disk cache-dir du. After "Clear Cache" we
		// os.Remove the chunk files behind the JuiceFS daemon's back, so its
		// in-memory juicefs_blockcache_bytes gauge lingers stale-high until the
		// daemon independently rescans — while the du already reflects the
		// emptied dir. Never report more cached than is physically on disk; that
		// stale-high gauge is the "X cached doesn't reset after Clear Cache"
		// symptom. Normal operation: du ≈ gauge, so this is a no-op.
		if du := cs.Capacity.CacheUsageBytes; du >= 0 && du < cs.CacheUsedBytes {
			cs.CacheUsedBytes = du
		}
	}
	if a, err := pinStore.AggregateStats(); err == nil {
		cs.Aggregate = a
	}
	if r, err := pinStore.PinRoots(); err == nil {
		cs.Roots = r
	}
	if prefetcher != nil {
		cs.LiveStats = prefetcher.LiveStats()
		cs.LiveStats.ETASec = pin.ETASeconds(cs.Aggregate, float64(cs.LiveStats.RateBytesPerSec))
	}
	// Never emit `"roots": null`: a nil Go slice marshals to JSON null, which the
	// Swift CacheStatus decoder historically choked on (valueNotFound aborted the
	// whole decode → offline_mode silently read as false → offline toggle stuck
	// whenever nothing was pinned). Emit [] so the contract is clean for every
	// consumer. PinRoots can return (nil, nil) when there are no pins.
	if cs.Roots == nil {
		cs.Roots = []pin.RootSummary{}
	}
	return cs
}

//export NFSServerSetOffline
func NFSServerSetOffline(on C.int) *C.char {
	if serviceClientBuild {
		return forwardServiceText("set-offline", nil, []int{int(on)})
	}
	pin.SetOffline(on != 0)
	globalMu.Lock()
	selected := globalOwner
	globalMu.Unlock()
	if selected != nil {
		if err := selected.syncOffline(); err != nil {
			return C.CString("error: selected owner offline state unknown: " + err.Error())
		}
	}
	jmlog.Info("offline mode toggled", "on", pin.IsOffline())
	return jsonStr(map[string]any{"ok": true, "offline_mode": pin.IsOffline()})
}

//export NFSServerIsOffline
func NFSServerIsOffline() C.int {
	if serviceClientBuild {
		return forwardServiceInt("is-offline", nil, nil)
	}
	if pin.IsOffline() {
		return 1
	}
	return 0
}

// NFSServerLog bridges a Swift-side line into the Go rotating file log
// (~/Library/Logs/JuiceMount/juicemount.log). The Swift app's os.Logger
// info/warning lines are NOT persisted to `log show`, which made the UI state
// machine invisible across several rounds of the stuck-offline bug. Routing key
// UI-state events through here puts them in the same log everything else uses,
// prefixed "[swift]" for easy grepping.
//
//export NFSServerLog
func NFSServerLog(msg *C.char) {
	if serviceClientBuild {
		_ = forwardServiceCall("log", []string{C.GoString(msg)}, nil)
		return
	}
	jmlog.Info("[swift] " + C.GoString(msg))
}

// translateMountToFUSE turns "/Volumes/zpool/foo" into "<fuseRoot>/foo".
func translateMountToFUSE(p, mountRoot, fuseRoot string) string {
	if mountRoot == "" || fuseRoot == "" {
		return p
	}
	if len(p) >= len(mountRoot) && p[:len(mountRoot)] == mountRoot {
		rest := p[len(mountRoot):]
		return fuseRoot + rest
	}
	return p
}

// translateFUSEToMount is the inverse.
func translateFUSEToMount(p, fuseRoot, mountRoot string) string {
	if mountRoot == "" || fuseRoot == "" {
		return p
	}
	if len(p) >= len(fuseRoot) && p[:len(fuseRoot)] == fuseRoot {
		rest := p[len(fuseRoot):]
		return mountRoot + rest
	}
	return p
}

// jsonStr marshals v to JSON and returns it as a C string. Caller must
// NFSServerFreeString it.
func jsonStr(v any) *C.char {
	b, err := json.Marshal(v)
	if err != nil {
		return C.CString(fmt.Sprintf(`{"ok":false,"error":%q}`, err.Error()))
	}
	return C.CString(string(b))
}

// We need to also tear down pinPrefetcher on shutdown. Augment stopServerLocked
// is not the right place (that's soft-stop; pinning persists across restarts).
// Tear down only on the hard NFSServerShutdown path. This is handled via
// ShutdownPinResources below, which the existing NFSServerShutdown can call.
//
// Note: actual integration of this into NFSServerShutdown is left to the
// caller — to avoid touching the existing shutdown flow too much, we just
// expose the helper. The prefetcher leaking on shutdown is benign because
// the OS will reap the workers when the process exits.

// ----------------------------------------------------------------------------
// HTTP handlers for the CLI (registered on the metrics server's mux)
// ----------------------------------------------------------------------------

// controlPlaneRoutes is the production route inventory, shared by startup and
// isolated HTTP acceptance without starting storage or mounting a volume.
func controlPlaneRoutes() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		"/pin":          handlePinHTTP,
		"/unpin":        handleUnpinHTTP,
		"/cache-status": handleCacheStatusHTTP,
		"/offline":      handleOfflineHTTP,
		"/sync":         handleSyncHTTP,
		// Contract endpoints (juicemount-contract v1). /whoami: identity +
		// version + capabilities handshake (JM-1). /residency: honest
		// per-path cache residency for OpenLoupe's green badge (JM-2).
		// /lookup: stable (inode, nas_rel_path) identity (JM-4).
		"/whoami":    handleWhoamiHTTP,
		"/residency": handleResidencyHTTP,
		"/lookup":    handleLookupHTTP,
		// JM-14 Tier-B shared-derivative reads. /derivatives?inode=N: the
		// per-asset derivative manifest (what machine-derived artifacts
		// exist + their integrity hash). /metadata?inode=N&kind=tech:
		// structured ffprobe tech/EXIF. Keyed by durable inode (from
		// /lookup); read-only + fail-closed.
		"/derivatives":         countingManifestHandler(handleDerivativesHTTP),
		"/derivatives/changes": handleDerivativesChangesHTTP,
		// JM-22 bulk manifest query: POST /derivatives/batch answers
		// "which of these inodes do you have?" for up to 1000 inodes in one
		// round trip. NO on-miss reconcile (unlike /derivatives) — that is
		// what makes it cheap.
		"/derivatives/batch": handleDerivativesBatchHTTP,
		"/metadata":          handleMetadataHTTP,
		// PROXY-CODEC (#50) byte-range blob delivery. GET /blob?inode=N&kind=proxy
		// streams a derivative blob (proxy.mp4 etc.) with Accept-Ranges: bytes,
		// answers Range with 206 + Content-Range/Content-Length, serves the
		// Content-Type from the manifest media_type, and 200 + Content-Length
		// unranged — what a browser <video> / remote AVPlayer need to seek over
		// HTTP. Capability token `blob` (route path == token).
		"/blob":        countingBlobHandler(handleBlobHTTP),
		"/deriv-reads": handleDerivReadsHTTP,
		// #1 hydration pack observability: local thumb-cache stats
		// (bytes/files/hits/misses/puts/evictions). Read-only.
		"/thumbs": handleThumbsHTTP,
		// Wave-3 QuickLook appex fetch: GET /thumb-local?path=<abs>&size=N
		// serves the farm poster from the LOCAL cache (hit <5ms), does a
		// bounded read-through populate on miss, or 404s fast so the appex
		// errors and macOS falls back to its own generator.
		"/thumb-local": handleThumbLocalHTTP,
		// QLPROXY (T1.1/F4/F5): GET /ql-preview?path=<abs> serves a clip's
		// kind="qlpreview" sidecar asset (short faststart H.264 MP4) from
		// the local cache / bounded FUSE read-through — the bytes a Quick
		// Look preview extension plays for camera-native RAW so spacebar
		// never touches the source. GET /prewarm reads status; POST
		// /prewarm?run=1[&path=<dir>] triggers a hot-project pass.
		"/ql-preview": handleQLPreviewHTTP,
		"/prewarm":    handlePrewarmHTTP,
		// Release UX: the popover's warm-up card — one consolidated phase
		// machine (starting/indexing/warming/steady) with a progress pct.
		"/warmup": handleWarmupHTTP,
		// JM-ASSERT (#51) portable-human-metadata channel. POST /assertions writes
		// the <media>.loupe.json sidecar (source of truth — atomic, LWW,
		// merge-not-clobber) + upserts the asset_key-keyed Tier-B index; GET
		// reads the resolved set by asset_key (or inode/path → asset_key).
		// Capability token `assertions` (route path == token).
		"/assertions": handleAssertionsHTTP,
		// OL-1 on-device AI contribute-back (write). POST: a consumer that
		// wrote ai.loupe.json through the mount registers it so the server
		// indexes it for every client + the web UI. Capability token =
		// `contribute` (route-aliased in cplane.DeriveCapabilities).
		"/derivatives/register": handleDerivativesRegisterHTTP,
		"/reclaim":              handleReclaimHTTP,
		// Clears the on-disk JuiceFS chunk cache. POST-only.
		// Optional ?keep-pinned=true reissues a verify-pins after
		// the clear so pinned content immediately starts re-caching.
		// Returns bytes_freed + files_removed. Destructive but safe
		// — chunks are immutable, in-flight reads via open fds keep
		// working, next access just misses and refetches.
		"/cache-clear": handleCacheClearHTTP,
		"/verify-pins": handleVerifyPinsHTTP,
		// Legacy rescue route, kept only so old clients get an honest
		// refusal (409). JuiceMount never detaches a mount by path; a
		// stuck volume waits for the privileged unmount helper (H-3).
		"/force-eject": handleForceEjectHTTP,
		// H-3 busy-Quit force-eject through the privileged unmount helper
		// (identity-bound by fsid + receipt, never by path). GET reports
		// availability; POST needs X-JM-Control. See eject_now.go.
		"/eject-now": handleEjectNowHTTP,
		// Soft stop: tears down NFS server + metadata + caches without
		// unmounting (Stop/Start cycle stays fast, no admin password
		// re-prompt). Use Stop Mount for a full teardown.
		// Returns immediately; teardown runs async so the response
		// flushes before the metrics server closes its own socket.
		"/stop": handleStopHTTP,
		// A2 — post-mount self-test. GET returns cached result; POST reruns.
		"/self-test": handleSelfTestHTTP,
		// Spool status (Option 2 / slice E). Returns pending-files
		// count, pending bytes, in-flight drains, capacity used,
		// and per-entry details. 503 when the spool is disabled
		// (JM_SPOOL_ENABLE != 1) or hasn't been wired yet.
		"/spool": handleSpoolHTTP,
		// Tier-1 #3: cross-Mac who-has-this-open. GET /presence → this
		// Mac's open write-handles; GET /presence?all=1 → every host.
		"/presence": handlePresenceHTTP,
		// Background-operation activity surface (roadmap 4.10): plain-language
		// view of reconcile / drain / prefetch so the UI can explain why
		// Finder is momentarily slow ("Uploading 412 files", "Rebuilding
		// index…", "Warming pinned project"). GET, loopback.
		"/activity": handleActivityHTTP,
		// "Why is it slow?" self-diagnosis (INSTANT-NAV #14): runs the six
		// known silent-failure probes (Local Network permission, tunnel
		// route, FUSE identity, backend components, spool backlog, link
		// RTT) concurrently and time-bounded, on demand only. GET, loopback.
		// Not in the contract capability vocabulary — operational/UI route,
		// excluded from /whoami automatically like reclaim/mount-now.
		"/diagnose": handleDiagnoseHTTP,
		// Instant recursive folder size (INSTANT-NAV #2): GET /du?path=…
		// answers "total bytes + file count under this folder" in O(1)
		// from the mirror's incrementally-maintained subtree aggregates
		// (JM_SUBTREE_SIZES, default on) — the app/OpenLoupe surface that
		// replaces du-walking. GET, loopback. Operational/UI route,
		// excluded from /whoami automatically like reclaim/mount-now.
		"/du": handleDuHTTP,
		// Spool recovery actions (LB-5): ?action=retry-failed
		// requeues failed rows whose spool file survives;
		// ?action=clear-stalled force-finalizes leaked-handle
		// writing entries (bytes preserved). Actions require POST and
		// X-JM-Control; clear-failed preview is a safe GET.
		"/spool-recover": handleSpoolRecoverHTTP,
		// H-8B project leases (menu bar): GET /project-leases lists projects
		// this Mac edits and projects another Mac holds (changes waiting);
		// POST /project-leases/release?project=A/B ("Done editing") needs
		// X-JM-Control (checked here, before the client is consulted). 503 when
		// the spool or the lease client is off.
		"/project-leases":         handleProjectLeasesHTTP,
		"/project-leases/release": handleProjectLeasesHTTP,
		// LB-2 "Mount Now": re-runs the user-visible NFS mount for
		// the configured mount point. No-op success when already
		// mounted. POST with X-JM-Control; may block on the macOS
		// admin prompt.
		"/mount-now": handleMountNowHTTP,
		// Phase B observability: net/http/pprof routes for live
		// goroutine/heap/cpu/trace dumps. pprof.Index serves
		// /debug/pprof/goroutine, /debug/pprof/heap, etc. via the
		// trailing-slash handler plus ?debug=1 query.
		// /debug/pprof/mutex and /debug/pprof/block are served by
		// pprof.Index's trailing-slash handler, but they are USELESS
		// until the runtime is told to sample: both profilers default
		// to off, so those two endpoints returned "sampling period=0"
		// and an empty profile for every one of them.
		//
		// That is the one instrument this codebase most needed and never
		// had. A CPU profile CANNOT see blocking by construction — it
		// samples running goroutines — so the 2026-08-19 finding that
		// "our RPC handling is only 12.73% of the profile" said nothing
		// about a read path whose ceiling (~1,650 MB/s, flat from 16 to
		// 88 in-flight RPCs) sits ~10x below the FUSE layer beneath it
		// (17,108 MB/s at 4 readers) and below the loopback transport
		// above it (6,949 MB/s). Contention is exactly what a mutex or
		// block profile shows and a CPU profile hides.
		//
		// Both stay OFF by default: they add cost to every lock and every
		// blocking operation, which is not something to carry in a
		// shipped mount daemon. Set the env var to sample.
		"/debug/pprof/":        pprof.Index,
		"/debug/pprof/cmdline": pprof.Cmdline,
		"/debug/pprof/profile": pprof.Profile,
		"/debug/pprof/symbol":  pprof.Symbol,
		"/debug/pprof/trace":   pprof.Trace,
	}
}

// A non-formable header keeps browser forms and headerless loopback requests
// from invoking local operator controls. It is an intent marker, not a secret.
const localControlHeader = "X-JM-Control"

// projectLeaseCredentials supplies the metadata password for the lease
// client's own Redis connection. Until the H-8B L3 credential store merges,
// the default returns "" and the client uses the credentials in the mount's
// Redis URL. The secret is never logged.
type projectLeaseCredentials interface {
	MetaPassword() (string, error)
}

type urlOnlyLeaseCredentials struct{}

func (urlOnlyLeaseCredentials) MetaPassword() (string, error) { return "", nil }

var bridgeLeaseCredentials projectLeaseCredentials = urlOnlyLeaseCredentials{}

// startBridgeProjectLeases builds and starts the project-lease client on the
// same metadata endpoint and credentials as the mount. Against a Redis with
// no lease proxy it reports "unsupported" and drains run exactly as before,
// which is why there is no kill switch: an env knob would not reach the
// launchd-started serving process anyway. Returns nil when unbuildable.
func startBridgeProjectLeases(redisURL string, spool *jmnfs.SpoolStore) *jmnfs.ProjectLeaseClient {
	if strings.TrimSpace(redisURL) == "" || spool == nil {
		return nil
	}
	password, err := bridgeLeaseCredentials.MetaPassword()
	if err != nil {
		jmlog.Warn("project leases disabled: credential lookup failed", "error", err.Error())
		return nil
	}
	c, err := jmnfs.NewProjectLeaseClient(jmnfs.ProjectLeaseConfig{RedisURL: redisURL, Password: password, Spool: spool})
	if err != nil {
		// redisurl errors never contain the URL or its credentials.
		jmlog.Warn("project leases disabled: client not built", "error", err.Error())
		return nil
	}
	c.Start()
	return c
}

// handleProjectLeasesHTTP serves /project-leases and /project-leases/release
// from the live lease client.
func handleProjectLeasesHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/project-leases/release" && !requireLocalControlMutation(w, r) {
		return
	}
	leases := globalProjectLeases.Load()
	if leases == nil {
		http.Error(w, "project leases unavailable", http.StatusServiceUnavailable)
		return
	}
	leases.HTTPHandler().ServeHTTP(w, r)
}

func requireLocalControlMutation(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return false
	}
	if r.Header.Get(localControlHeader) != "1" {
		http.Error(w, "missing local control header", http.StatusForbidden)
		return false
	}
	return true
}

func handleSyncHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	globalMu.Lock()
	rc := globalRC
	globalMu.Unlock()
	if rc == nil {
		http.Error(w, "metadata sync unavailable: server not running", http.StatusServiceUnavailable)
		return
	}
	rc.TriggerSync()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func handlePinHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "missing ?path", 400)
		return
	}
	cstr := NFSServerPin(C.CString(path))
	defer NFSServerFreeString(cstr)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(C.GoString(cstr)))
}

func handleUnpinHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "missing ?path", 400)
		return
	}
	cstr := NFSServerUnpin(C.CString(path))
	defer NFSServerFreeString(cstr)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(C.GoString(cstr)))
}

// writeContractJSON marshals v as the JSON body of a control-plane response.
func writeContractJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// metaRelPath maps a user-facing NFS path ("/Volumes/<vol>/a/b") to the
// volume-relative key the metadata mirror + spool store use ("a/b"). The
// `entries` and `spool_entries` tables are anchored at the volume root, NOT the
// mount point. (The pin store, by contrast, is keyed by the full user-facing
// path — do NOT translate pin lookups.)
func metaRelPath(path, mountPoint string) string {
	mountPoint = strings.TrimRight(mountPoint, "/")
	return strings.Trim(strings.TrimPrefix(path, mountPoint), "/")
}

// warmPinnedMetadata reconciles a pinned root's ancestor chain and (if it is a
// directory) its whole subtree into the metadata mirror so the pinned dir lists
// OFFLINE (Item 0). The pin store keys on the full user-facing path (e.g.
// "/Volumes/zpool/movies/reel"); the metadata store is keyed volume-relative,
// so we translate once via metaRelPath and resolve the inode via LookupByPath.
//
// Everything here is best-effort and self-gating: the metadata calls no-op when
// JM_PIN_WARM_METADATA=0 or pin.IsOffline(), and a nil RedisClient (pin issued
// before the metadata layer wired, or a CLI build) simply skips warming. A
// failure never breaks pinning — the blocks are already cached and the next
// full SCAN eventually mirrors the subtree.
func warmPinnedMetadata(ctx context.Context, rc *metadata.RedisClient, root, mountPath string) {
	if rc == nil || ctx.Err() != nil {
		return
	}
	if !metadata.PinWarmMetadataEnabled() {
		return
	}
	if pin.IsOffline() {
		jmlog.Info("pin warm: skipped (offline)", "root", root)
		return
	}
	rel := metaRelPath(root, mountPath)
	if metadata.ScanFilteredPath(rel) {
		// Already rejected at NFSServerPin entry; defensive double-check.
		jmlog.Warn("pin warm: refusing scan-filtered namespace", "root", root, "rel", rel)
		return
	}

	// Warm the ancestor chain first so the pinned dir is reachable from root,
	// then warm the subtree. ReconcileAncestors also reconciles root inode 1.
	if ctx.Err() != nil {
		return
	}
	if err := rc.ReconcileAncestors(rel); err != nil {
		jmlog.Warn("pin warm: ReconcileAncestors failed", "root", root, "rel", rel, "error", err.Error())
	}

	if ctx.Err() != nil {
		return
	}
	ent := rc.Store().LookupByPath(rel)
	if ent == nil {
		jmlog.Warn("pin warm: pinned path not yet in mirror after ancestor warm — subtree left to SCAN",
			"root", root, "rel", rel)
		return
	}
	if ent.IsDir && ctx.Err() == nil {
		if err := rc.ReconcileSubtree(ent.Inode, 0); err != nil {
			jmlog.Warn("pin warm: ReconcileSubtree failed", "root", root, "inode", ent.Inode, "error", err.Error())
		}
	}
}

// scheduleBootPinWarm captures the startup generation and joins even a
// noncancelable metadata reconcile already in progress when Stop begins.
func scheduleBootPinWarm(pf *pin.Prefetcher, ps *pin.Store, rc *metadata.RedisClient, mountPath string) bool {
	return scheduleBootPinWarmWith(pf, ps, rc, mountPath, warmPinnedMetadata)
}

func scheduleBootPinWarmWith(pf *pin.Prefetcher, ps *pin.Store, rc *metadata.RedisClient, mountPath string,
	warm func(context.Context, *metadata.RedisClient, string, string)) bool {
	if pf == nil {
		return false
	}
	return pf.TryGo(func() { warmPinnedRootsAtBootWith(pf.Context(), ps, rc, mountPath, warm) })
}

// warmPinnedRootsAtBootWith re-warms the metadata mirror for every pin root that
// survived from a prior session (Item 0). Runs on a background goroutine at
// boot. Self-gates: no-op when warming is disabled or offline; a nil
// RedisClient (e.g. metadata layer not wired yet) skips silently. Each root is
// warmed via the same warmPinnedMetadata path used at pin time.
func warmPinnedRootsAtBootWith(ctx context.Context, ps *pin.Store, rc *metadata.RedisClient, mountPath string,
	warm func(context.Context, *metadata.RedisClient, string, string)) {
	defer func() {
		if r := recover(); r != nil {
			jmlog.Warn("pin warm (boot) panicked (recovered)", "panic", fmt.Sprint(r))
		}
	}()
	if ps == nil || rc == nil || ctx.Err() != nil {
		return
	}
	if !metadata.PinWarmMetadataEnabled() {
		return
	}
	if pin.IsOffline() {
		jmlog.Info("pin warm (boot): skipped (offline) — resumes when online")
		return
	}
	if ctx.Err() != nil {
		return
	}
	roots, err := ps.PinRoots()
	if err != nil {
		jmlog.Warn("pin warm (boot): PinRoots failed", "error", err.Error())
		return
	}
	if len(roots) == 0 {
		return
	}
	jmlog.Info("pin warm (boot): warming pinned roots from prior session", "roots", len(roots))
	for _, r := range roots {
		if ctx.Err() != nil {
			return
		}
		if r.Root == "" {
			continue
		}
		// Re-check offline between roots: the user may toggle offline mid-pass;
		// each warmPinnedMetadata also self-gates, but bailing early avoids a
		// stack of 30s-timeout dir reconciles.
		if pin.IsOffline() {
			jmlog.Info("pin warm (boot): offline mid-pass — stopping", "remaining_hint", r.Root)
			return
		}
		warm(ctx, rc, r.Root, mountPath)
	}
	jmlog.Info("pin warm (boot): pinned-root warm pass complete", "roots", len(roots))
}

// handleWhoamiHTTP serves GET /whoami (contract JM-1): JuiceMount identity,
// public version, contract_version, and the DERIVED capability list. Reads the
// identity captured at Start. This is the GUI (cbridge) variant; jm5 has its
// own (cmd/jm5) that reports deployment:"cli" and the smaller capability set.
func handleWhoamiHTTP(w http.ResponseWriter, r *http.Request) {
	globalMu.Lock()
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	addr := globalMetricsAddr
	if globalMetrics != nil {
		addr = globalMetrics.Addr()
	}
	who := cplane.WhoAmI{
		App:             "JuiceMount",
		Version:         version.Version,
		ContractVersion: cplane.ContractVersion,
		InstanceID:      globalInstanceID,
		DeviceDigest:    cplane.DeviceDigest(), // shared with jm5
		VolumeName:      globalVolumeName,
		MountPoint:      mp,
		NASRoot:         mp,
		ControlPlane:    "http://" + addr,
		MetadataDBPath:  globalDBPath,
		Deployment:      "gui",
		WireTerms:       cplane.WireTerms,
		Capabilities:    append([]string(nil), globalCapabilities...),
	}
	globalMu.Unlock()
	writeContractJSON(w, who)
}

// residencyResponse is the GET /residency body. Schema:
// contract/spec/schema/residency.schema.json. Pointer fields so inode is
// omitted on exists=false and upload_state serializes as null (not absent).
type residencyResponse struct {
	Path        string  `json:"path"`
	Exists      bool    `json:"exists"`
	Inode       *uint64 `json:"inode,omitempty"`
	Resident    bool    `json:"resident"`
	Pinned      bool    `json:"pinned"`
	BytesCached int64   `json:"bytes_cached"`
	Total       int64   `json:"total"`
	Streaming   bool    `json:"streaming"`
	UploadState *string `json:"upload_state"` // null when no undrained spool row
	CheckedAt   int64   `json:"checked_at"`
}

// handleResidencyHTTP serves GET /residency?path=<abs> (contract JM-2): the
// honest per-path residency that OpenLoupe's green "resident" badge depends on.
//
// Per-byte reporting exists only for pinned files. A complete durable counter
// becomes resident=true only with current exact-generation local admission and
// matching metadata size. Unpinned, unadmitted and failed rows under-claim
// availability; active prefetch progress remains visible without Ready.
func handleResidencyHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "missing ?path", 400)
		return
	}
	globalMu.Lock()
	store := globalStore
	pinStore := globalPinStore
	spool := globalSpool
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	globalMu.Unlock()

	// entries + spool are keyed VOLUME-RELATIVE; the pin store is keyed by the
	// full user-facing path. Translate once for the relative-keyed stores.
	rel := metaRelPath(path, mp)

	resp := residencyResponse{Path: path, CheckedAt: time.Now().Unix()}

	var entry *metadata.Entry
	var initialIdentity metadata.CachedFileIdentity
	var identityAvailable bool
	if store != nil {
		// Capture publication identity before the response entry. A same-size
		// replacement during admission must not inherit the older response.
		initialIdentity, identityAvailable = store.LookupCachedFileIdentity(rel)
		entry = store.LookupByPath(rel)
	}
	if entry == nil {
		// exists=false ⇒ all flags false, bytes 0, inode omitted (schema rule).
		writeContractJSON(w, resp)
		return
	}
	resp.Exists = true
	in := volumeInode(entry.Inode) // the row can still have the number from before the upload
	resp.Inode = &in
	resp.Total = entry.Size

	if pinStore != nil {
		if pe, ok := pinStore.Get(path); ok {
			resp.Pinned = true
			// Durable Ready and its byte counter are not current availability.
			// The admission validator is RAM-only; Get has already released SQL.
			if pe.Status == pin.StatusReady && pe.Size == entry.Size && entry.Size > 0 &&
				pe.BytesCached >= entry.Size {
				if admitted, current := pinStore.ReadyAdmission(path); current &&
					admitted.Generation == pe.Generation && admitted.Size == pe.Size &&
					bytes.Equal(admitted.Authority, pe.Authority) && identityAvailable &&
					initialIdentity.Path == entry.Path && initialIdentity.Inode == entry.Inode &&
					initialIdentity.Size == entry.Size && initialIdentity.MtimeNS == entry.Mtime.UnixNano() &&
					initialIdentity.Version == entry.Version {
					if now, ok := store.LookupCachedFileIdentity(rel); ok && now == initialIdentity {
						resp.BytesCached = pe.BytesCached
						resp.Resident = true
					}
				}
			} else if pe.Status == pin.StatusPrefetching && pe.Size == entry.Size {
				// Retain visible progress while a producer is actively filling it.
				resp.BytesCached = pe.BytesCached
			}
		}
	}
	resp.Streaming = resp.Exists && !resp.Resident

	// A failed row may still hold the only copy of the file. Report it until
	// resolved; a fully drained file has no undrained row and reports null.
	if spool != nil {
		if row, err := spool.Meta().LookupUndrainedByPath(rel); err == nil && row != nil {
			s := string(row.DrainState)
			resp.UploadState = &s
		}
	}
	writeContractJSON(w, resp)
}

// lookupResponse is the GET /lookup body. Schema:
// contract/spec/schema/lookup.schema.json. Pointer fields so the per-field
// set collapses to {path, exists:false} when the path is unknown, and is_dir
// serializes even when false.
type lookupResponse struct {
	Path       string  `json:"path"`
	Exists     bool    `json:"exists"`
	Inode      *uint64 `json:"inode,omitempty"`
	NASRelPath *string `json:"nas_rel_path,omitempty"`
	IsDir      *bool   `json:"is_dir,omitempty"`
	Size       *int64  `json:"size,omitempty"`
	Mtime      *int64  `json:"mtime,omitempty"`
}

// handleLookupHTTP serves GET /lookup?path=<abs> (contract JM-4): durable
// identity (inode + nas_rel_path) for a path so OpenLoupe never opens
// JuiceMount's SQLite. nas_rel_path is computed as path minus the mount point.
func handleLookupHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "missing ?path", 400)
		return
	}
	globalMu.Lock()
	store := globalStore
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	globalMu.Unlock()

	// entries are keyed VOLUME-RELATIVE; translate before lookup. nas_rel_path
	// is that same relative key.
	rel := metaRelPath(path, mp)
	resp := lookupResponse{Path: path}
	var entry *metadata.Entry
	if store != nil {
		entry = store.LookupByPath(rel)
	}
	if entry == nil {
		writeContractJSON(w, resp) // {path, exists:false}
		return
	}
	resp.Exists = true
	in := volumeInode(entry.Inode) // the row can still have the number from before the upload
	resp.Inode = &in
	resp.NASRelPath = &rel
	isDir := entry.IsDir
	resp.IsDir = &isDir
	size := entry.Size
	resp.Size = &size
	mtime := entry.Mtime.Unix()
	resp.Mtime = &mtime
	writeContractJSON(w, resp)
}

// duResponse is the GET /du body (INSTANT-NAV #2): instant recursive folder
// totals from the metadata mirror's incrementally-maintained subtree
// aggregates — no du-walk, no FUSE, no backend round-trip.
type duResponse struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
	Files int64  `json:"files"`
	Human string `json:"human"`
}

// duHuman renders a byte count the way the app's UI does elsewhere (binary
// units, one decimal). Kept tiny and local — presentation only.
func duHuman(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

// handleDuHTTP serves GET /du?path=<user-path>: O(1) "total bytes + file count
// under this folder" from the mirror's subtree aggregates (metadata.Store.
// SubtreeSize, JM_SUBTREE_SIZES default-on). Path convention matches /lookup:
// entries are keyed VOLUME-RELATIVE, so translate via metaRelPath; the mount
// root maps to "." (root children key under "." in the mirror). A file path
// answers with its own size (files=1), du-style. 503 when the store isn't up
// or the gate is off; 404 when the path isn't in the mirror.
func handleDuHTTP(w http.ResponseWriter, r *http.Request) {
	userPath := r.URL.Query().Get("path")
	if userPath == "" {
		http.Error(w, "missing ?path", 400)
		return
	}
	globalMu.Lock()
	store := globalStore
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	globalMu.Unlock()
	if store == nil {
		http.Error(w, "metadata store not initialized", 503)
		return
	}

	rel := metaRelPath(userPath, mp)
	if rel == "" {
		rel = "." // volume root
	}
	bytes, files, ok := store.SubtreeSize(rel)
	if !ok {
		http.Error(w, "subtree sizes disabled (JM_SUBTREE_SIZES=0)", 503)
		return
	}
	if rel != "." {
		entry := store.LookupByPath(rel)
		if entry == nil {
			http.Error(w, "path not in metadata mirror", 404)
			return
		}
		if !entry.IsDir {
			bytes, files = entry.Size, 1 // du on a file: its own size
		}
	}
	writeContractJSON(w, duResponse{Path: userPath, Bytes: bytes, Files: files, Human: duHuman(bytes)})
}

// derivativesResponse is the GET /derivatives body. Schema:
// contract/spec/schema/derivatives.schema.json. `derivatives` is always a
// non-nil slice (serializes as [] not null — the schema requires an array, and
// exists=false demands maxItems:0). source_hash is null until the farm computes
// it.
type derivativesResponse struct {
	Inode       uint64                 `json:"inode"`
	Exists      bool                   `json:"exists"`
	SourceHash  *string                `json:"source_hash"`
	Derivatives []derivatives.DerivRow `json:"derivatives"`
}

// parseInodeQuery reads the required ?inode=N (unsigned). Returns false (and
// writes a 400) when absent or unparseable.
func parseInodeQuery(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	raw := r.URL.Query().Get("inode")
	if raw == "" {
		http.Error(w, "missing ?inode", 400)
		return 0, false
	}
	inode, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		http.Error(w, "invalid ?inode", 400)
		return 0, false
	}
	return inode, true
}

// volumeInode is the volume's inode of the file that programs on this Mac see as
// inode. A file that was made here keeps its local number for them after the upload
// (metadata.Store.ShownInode), and what is kept for a file has the volume's inode.
func volumeInode(inode uint64) uint64 {
	globalMu.Lock()
	store := globalStore
	globalMu.Unlock()
	if store == nil || inode&(1<<63) == 0 {
		return inode
	}
	now, _ := store.FileOnVolume(inode)
	return now
}

// handleDerivativesHTTP serves GET /derivatives?inode=N (contract JM-14): the
// derivative MANIFEST for one asset — which machine-derived artifacts exist,
// their status/producer/version/integrity-hash, and (for blob kinds) the
// volume-relative blob path. Read-only + fail-closed: an unknown inode (or a
// torn-down store) reports exists:false with an empty manifest and null hash,
// never a guess. Keyed by the durable JuiceFS inode (from /lookup).
func handleDerivativesHTTP(w http.ResponseWriter, r *http.Request) {
	inode, ok := parseInodeQuery(w, r)
	if !ok {
		return
	}
	globalMu.Lock()
	ds := globalDerivStore
	globalMu.Unlock()

	resp := derivativesResponse{Inode: inode, Derivatives: []derivatives.DerivRow{}}
	inode = volumeInode(inode)
	if ds == nil {
		// No index wired (pre-Start / post-Stop / open failed) ⇒ fail closed.
		writeContractJSON(w, resp)
		return
	}
	known, srcHash := ds.Known(inode)
	if !known {
		// On-miss lazy reconcile (the JM-15 auto-reconcile bridge): the farm may
		// have written a sidecar on the volume this app hasn't ingested yet (there's
		// no full periodic derivatives reconcile in-app). Try ingesting JUST this
		// inode's sidecar on the fly so navigating to a farm-derived asset surfaces
		// it without a manual `jmfarm -reconcile`. Best-effort + bounded (one inode,
		// only on a miss; ingested rows are cached, so the next query hits the DB).
		//
		// READ VIA FUSE, NOT VIA THE NFS MOUNT. The sidecars live under
		// .juicemount/derivatives, an INTERNAL namespace that is scan-filtered
		// out of the metadata mirror — and the NFS server serves from that
		// mirror. So over /Volumes/zpool the directory is empty while the same
		// path under the FUSE mount has every manifest. Measured 2026-08-17
		// after backfilling 26,447 sidecars: 0 derivative dirs visible via NFS,
		// 37,255 via FUSE.
		//
		// This handler was the ONLY one of the three ReconcileOneSidecar call
		// sites reading globalMountPath; bridge/thumbs.go and the manifest
		// handler below already prefer globalFUSEPath. The failure was silent
		// in the worst way: a sidecar that cannot be seen returns
		// (found=false, err=nil), so there was no error to log and no warning
		// to find — /derivatives simply answered exists:false forever and the
		// consumer concluded the farm had produced nothing.
		globalMu.Lock()
		mount := globalFUSEPath
		if mount == "" {
			mount = globalMountPath
		}
		globalMu.Unlock()
		if mount != "" {
			if found, ferr := farm.ReconcileOneSidecar(ds, mount, inode); ferr != nil {
				jmlog.Warn("derivatives on-miss reconcile failed", "inode", inode, "error", ferr.Error())
			} else if found {
				known, srcHash = ds.Known(inode)
			}
		}
	}
	if !known {
		// exists=false ⇒ empty manifest, source_hash:null (schema rule).
		writeContractJSON(w, resp)
		return
	}
	resp.Exists = true
	resp.SourceHash = srcHash
	rows, err := ds.Manifest(inode)
	if err != nil {
		jmlog.Warn("derivatives manifest query failed", "inode", inode, "error", err.Error())
		// Known asset but the manifest read errored — return the honest
		// exists:true with an empty list rather than a 500; the client
		// fail-closes (regenerates) exactly as it would for status:absent.
		writeContractJSON(w, resp)
		return
	}
	if rows != nil {
		resp.Derivatives = rows
	}
	writeContractJSON(w, resp)
}

// derivativesBatchMaxInodes caps one POST /derivatives/batch request. The
// consumer reconciles tens of thousands of assets; 1000 keeps a single request
// bounded (one indexed point query per inode against a local SQLite DB, no
// filesystem work at all) while cutting the round trips by three orders of
// magnitude.
const derivativesBatchMaxInodes = 1000

// derivativesBatchRequest is the POST /derivatives/batch body (contract JM-22).
type derivativesBatchRequest struct {
	Inodes []uint64 `json:"inodes"`
}

// derivativesBatchEntry is one value in the batch response map, keyed by the
// decimal inode. ready_kinds is ALWAYS a non-nil slice (serializes as [] not
// null) so a consumer can range over it without a nil check; source_hash is
// null for an unknown asset and for a known one whose hash the farm has not
// computed yet.
//
// ready_kinds answers "do we have a READY ROW", NOT "are the bytes on the
// volume" — measured 2026-08-18, 214 of 400 sampled ready rows had no blob.
// The consumer still fails open on X-JM-Blob-Miss: blob-absent at fetch time.
// Contract (AO) Q3 option (a), chosen as the default; the ?verify=1 stat-each-
// blob variant (option (b)) is NOT implemented.
type derivativesBatchEntry struct {
	ReadyKinds []string `json:"ready_kinds"`
	SourceHash *string  `json:"source_hash"`
}

// handleDerivativesBatchHTTP serves POST /derivatives/batch (contract JM-22):
// the bulk form of GET /derivatives?inode=N, for a consumer reconciling
// thousands of inodes at once ("which of these does the farm already have?").
//
//	POST {"inodes":[48899,48908]}
//	200  {"48899":{"ready_kinds":["poster","proxy"],"source_hash":"7f3197..."},
//	      "48908":{"ready_kinds":[],"source_hash":null}}
//
// An inode the index has never heard of is reported as ready_kinds:[] — absence
// is an answer, not an error, so one unknown asset never fails the whole batch.
//
// THIS ROUTE DOES NO ON-MISS RECONCILE. DO NOT ADD ONE. The single-inode route
// deliberately runs farm.ReconcileOneSidecar on a miss (an on-the-fly read of
// <mount>/.juicemount/derivatives/<inode>/manifest.json through FUSE) so that
// navigating to a farm-derived asset surfaces it without a manual sweep. That
// is right for ONE interactive lookup and catastrophic 1000 times: it would
// turn a single indexed query into 1000 filesystem reads through the mount,
// which is the exact cost this route exists to remove. A consumer that needs
// the reconciling behaviour for a specific inode uses GET /derivatives?inode=N
// for that one. Agreed with the consumer in PROVIDER_STATUS (AO) Q3.
func handleDerivativesBatchHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req derivativesBatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json body", 400)
		return
	}
	// REJECT, never truncate. A silently dropped tail comes back as an ABSENT
	// key, which a reconciling consumer reads as "the farm has nothing for
	// these" — it would then regenerate thousands of derivatives that already
	// exist, and nothing anywhere would report an error.
	if len(req.Inodes) > derivativesBatchMaxInodes {
		http.Error(w, fmt.Sprintf("too many inodes: %d (max %d per request) — page the "+
			"reconcile. Truncating silently would answer the dropped tail as absent, "+
			"which is indistinguishable from \"no derivatives exist\".",
			len(req.Inodes), derivativesBatchMaxInodes), 400)
		return
	}

	globalMu.Lock()
	ds := globalDerivStore
	globalMu.Unlock()

	out := make(map[string]derivativesBatchEntry, len(req.Inodes))
	for _, inode := range req.Inodes {
		key := strconv.FormatUint(inode, 10)
		if _, dup := out[key]; dup {
			continue // a repeated inode costs one query, not two
		}
		entry := derivativesBatchEntry{ReadyKinds: []string{}}
		// ds == nil is pre-Start / post-Stop / open-failed ⇒ fail closed with
		// the same empty shape an unknown inode gets, never a guess or a 500.
		if ds != nil {
			at := volumeInode(inode)
			if known, srcHash := ds.Known(at); known {
				entry.SourceHash = srcHash
				rows, err := ds.Manifest(at)
				if err != nil {
					jmlog.Warn("derivatives batch manifest query failed",
						"inode", inode, "error", err.Error())
				}
				for _, row := range rows {
					if row.Status == "ready" {
						entry.ReadyKinds = append(entry.ReadyKinds, row.Kind)
					}
				}
			}
		}
		out[key] = entry
	}
	writeContractJSON(w, out)
}

// handleDerivativesChangesHTTP serves GET /derivatives/changes?since=<unix> — the
// poll-based delta feed: a JSON array [{inode,kind,status,hash,updated_at}] of
// derivative rows with updated_at > since, ascending. OpenLoupe polls this on its
// refresh cadence (NOT SSE — bounded probes), folds it into the badge cache, and
// swaps a farm derivative onto an on-screen asset when it appears. A missing or
// unparseable `since` returns full history (cold-start has no cursor).
func handleDerivativesChangesHTTP(w http.ResponseWriter, r *http.Request) {
	var since int64
	if v := r.URL.Query().Get("since"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			since = n
		}
	}
	var limit int
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	globalMu.Lock()
	ds := globalDerivStore
	globalMu.Unlock()
	out := []derivatives.ChangeRow{}
	if ds != nil {
		if rows, err := ds.ListChangedSince(since, limit); err != nil {
			jmlog.Warn("derivatives changes query failed", "since", since, "error", err.Error())
		} else if rows != nil {
			out = rows
		}
	}
	writeContractJSON(w, out)
}

// metadataResponse is the GET /metadata body. Schema:
// contract/spec/schema/metadata.schema.json. On exists=false only
// {inode,exists,kind,tech:null} is emitted (producer/version/hash omitted);
// `tech` is a verbatim passthrough of the stored ffprobe payload (additive).
type metadataResponse struct {
	Inode    uint64          `json:"inode"`
	Exists   bool            `json:"exists"`
	Kind     string          `json:"kind"`
	Producer string          `json:"producer,omitempty"`
	Version  int             `json:"version,omitempty"`
	Hash     *string         `json:"hash,omitempty"`
	Tech     json.RawMessage `json:"tech"` // nil ⇒ marshals as null
}

// handleMetadataHTTP serves GET /metadata?inode=N&kind=tech (contract JM-14):
// the structured machine-derived metadata for one asset. MVP kind = "tech"
// (ffprobe container/video/audio/timecode/color). Read-only + fail-closed: a
// kind with no produced row reports exists:false, tech:null. exists==true means
// the source is present AND this kind has been produced.
func handleMetadataHTTP(w http.ResponseWriter, r *http.Request) {
	inode, ok := parseInodeQuery(w, r)
	if !ok {
		return
	}
	kind := r.URL.Query().Get("kind")
	if kind == "" {
		kind = "tech" // MVP default; the only kind served today.
	}
	globalMu.Lock()
	ds := globalDerivStore
	globalMu.Unlock()

	resp := metadataResponse{Inode: inode, Kind: kind}
	if ds == nil {
		writeContractJSON(w, resp) // fail closed ⇒ exists:false, tech:null
		return
	}
	tm, err := ds.Metadata(volumeInode(inode), kind)
	if err != nil {
		jmlog.Warn("metadata query failed", "inode", inode, "kind", kind, "error", err.Error())
		writeContractJSON(w, resp)
		return
	}
	if tm == nil {
		// Not produced for this kind ⇒ exists:false, tech:null.
		writeContractJSON(w, resp)
		return
	}
	resp.Exists = true
	resp.Producer = tm.Producer
	resp.Version = tm.Version
	resp.Hash = tm.Hash
	resp.Tech = tm.Payload
	// OUT-8 log_profile LWW-over-detection: a human log_profile assertion
	// (namespace=log_profile) OVERRIDES the ffprobe-DETECTED tech.video.log_format
	// — the user's deliberate "this is clog3" (or force-negative "none") wins over
	// a best-effort tag scrape. Privacy opt-in gate: OFF by default (per-author
	// human assertions don't leak into the shared /metadata view) — enabled with
	// JM_LOG_PROFILE_OVERLAY=1. Read-only overlay; the stored detection is
	// untouched, and a retract (value:null) simply leaves the detected value.
	if kind == "tech" && os.Getenv("JM_LOG_PROFILE_OVERLAY") == "1" {
		resp.Tech = overlayLogProfile(ds, inode, resp.Tech)
	}
	writeContractJSON(w, resp)
}

// overlayLogProfile applies the OUT-8 log_profile LWW-over-detection overlay: if
// an accepted (LWW-resolved, non-retracted) log_profile assertion exists for this
// inode's asset, it replaces tech.video.log_format with the asserted value. A
// retract (value:null) or absent assertion leaves the detected value verbatim. On
// any error the original payload is returned unchanged (fail-open to detection).
func overlayLogProfile(ds *derivatives.Store, inode uint64, tech json.RawMessage) json.RawMessage {
	if len(tech) == 0 {
		return tech
	}
	assetKey, err := ds.AssetKeyForInode(inode)
	if err != nil || assetKey == "" {
		return tech
	}
	raws, err := ds.AssertionsByAssetKey(assetKey)
	if err != nil {
		return tech
	}
	var asserted *string
	for _, a := range raws {
		if a.Namespace != "log_profile" || a.Key != "value" {
			continue
		}
		// value_json is raw JSON: "null" = retract (no override); a string = the pick.
		if a.ValueJSON == "null" {
			return tech // retracted → defer to detection
		}
		var s string
		if json.Unmarshal([]byte(a.ValueJSON), &s) == nil {
			asserted = &s
		}
		break
	}
	if asserted == nil {
		return tech
	}
	// Decode → set tech.video.log_format → re-encode. Tolerant of a null/absent
	// video object (no overlay target then).
	var m map[string]any
	if json.Unmarshal(tech, &m) != nil {
		return tech
	}
	video, ok := m["video"].(map[string]any)
	if !ok {
		return tech
	}
	video["log_format"] = *asserted
	out, err := json.Marshal(m)
	if err != nil {
		return tech
	}
	return out
}

// contributableKind describes one derivative kind a CONSUMER may register.
//
// REGISTER-ROUTE (2026-08-04, founder-prioritized). Before this, the route was
// pinned to kind=="ai", so Tier 1 contribute-back had no commit path for ANY
// other kind — a consumer could write proxy.mp4 through the mount and then had
// no way to make it real, and spec/WRITE_PLACEMENT.md §4 forbids deleting the
// orphan it just made. This table is the widening, and it is deliberately a
// TABLE rather than a permissive check:
//
//   - `file` pins the reserved filename from WRITE_PLACEMENT §2. A consumer
//     cannot choose the path, so it cannot write outside the per-key directory
//     or shadow another kind's artifact.
//   - `mediaType` is assigned SERVER-SIDE from the kind, never echoed from the
//     request. /blob pins its response Content-Type from this row field, so a
//     contributor-supplied media_type would be a contributor-controlled
//     Content-Type served from the control-plane origin.
//
// `filmstrip` is deliberately ABSENT: its reader contract (minimum canvas,
// zero-gutter cell origin, upright-as-displayed, undefined trailing cells) is
// still unspecified, so an edge-written strip is not yet safely renderable by
// another client. See PROVIDER_STATUS 2026-08-04 D.
type contributableKind struct {
	file      string
	mediaType string
}

var contributableKinds = map[string]contributableKind{
	"ai":    {file: "", mediaType: "application/json"}, // "" => resolved dual-name (logger/loupe)
	"proxy": {file: "proxy.mp4", mediaType: "video/mp4"},
	// NOTE the kind is "thumbnail", not "poster" — `poster.jpg` is the FILE.
	// Using the filename as the kind was caught by TestContributableKindsAreValidManifestKinds:
	// the manifest enum has no "poster", so the row would have failed the
	// consumer's own validation of /derivatives.
	"thumbnail": {file: "poster.jpg", mediaType: "image/jpeg"},
	"waveform":  {file: "waveform.json", mediaType: "application/json"},
	// audio_proxy (A8): a small streamable stereo MP4 for audio-only assets, so
	// a remote resolver can prefer it over a 2 GB original. Distinct from proxy
	// because the PK is (inode, kind) and an asset may carry both.
	"audio_proxy": {file: "audio_proxy.mp4", mediaType: "audio/mp4"},
	// filmstrip: OPENED 2026-08-05. It was withheld because its reader contract
	// was unspecified — an edge-written strip was not safely renderable by
	// another client. That was a real gap and the answer is to SPECIFY it, not
	// to keep the kind shut: see filmstripGeometryContract below, now enforced
	// here and written into derivatives.schema.json.
	"filmstrip": {file: "strip.jpg", mediaType: "image/jpeg"},
}

// filmstripGeometryContract is what a contributed strip must satisfy for any
// other client to render it. Enforced at register, so a strip that reaches the
// index is renderable by definition rather than by convention.
//
//	LAYOUT     row-major, origin TOP-LEFT, ZERO gutter. Cell (r,c) occupies
//	           x=[c*cell_w,(c+1)*cell_w), y=[r*cell_h,(r+1)*cell_h).
//	CANVAS     the image is EXACTLY cols*cell_w by rows*cell_h. No padding, no
//	           border — a reader computes a cell rect by multiplication alone.
//	ORIENTATION frames are stored UPRIGHT AS DISPLAYED. Rotation metadata on the
//	           source has already been applied; a reader must not re-apply it.
//	FRAME i    is at row i/cols, col i%cols, for i in [0, frame_count).
//	TRAILING   cols*rows MAY exceed frame_count. Cells at index >= frame_count
//	           are UNDEFINED and must not be rendered — this is the one that
//	           silently produces a duplicated or black last frame if ignored.
//	TIME       frame i covers [i*interval_ms, (i+1)*interval_ms) of a
//	           duration_ms source. interval_ms > 0.
//
// registerConflict is the JSON body for a 409 from /derivatives/register.
//
// WHY IT EXISTS: the route returns 409 for six distinct conditions whose
// remedies CONTRADICT each other — "blob not yet visible" means keep retrying
// with this inode, "synthetic inode" means STOP using this inode, "source
// stale" means recompute the derivative, "farm row wins" is permanent. Every
// one was a bare prose string, so a consumer could only apply one uniform
// retry, which silently masks the stale-source case (the safety-relevant one)
// and burns its whole budget on the permanent ones.
//
// Additive and backward-compatible: the status code is unchanged and a consumer
// that only reads the code and logs the body is unaffected.
type registerConflict struct {
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
	Message   string `json:"message"`
	Inode     uint64 `json:"inode,omitempty"`
	// RealInode is the resolved backend inode when the server could determine
	// it, so the consumer can place the blob correctly on the next attempt
	// rather than re-registering into an empty derivative directory.
	RealInode uint64 `json:"real_inode"`
	Path      string `json:"path,omitempty"`
}

// statErrRetryable partitions a source-stat failure into transient vs permanent.
//
// Calling EVERY stat failure permanent discards contributions that would have
// succeeded moments later. entry.Path comes from the RAM mirror with no liveness
// check, so an out-of-band rename (another client, the web UI, the farm) leaves
// it stale until reconcile lands — that ENOENT clears itself. EIO/ENOTCONN/ENXIO
// are transient mount trouble of the same character. A permission or shape error
// is what genuinely cannot improve on retry.
func statErrRetryable(err error) bool {
	switch {
	case errors.Is(err, os.ErrPermission), errors.Is(err, syscall.ENOTDIR),
		errors.Is(err, syscall.ENAMETOOLONG), errors.Is(err, syscall.ELOOP):
		return false
	default:
		return true
	}
}

func writeRegisterConflict(w http.ResponseWriter, c registerConflict) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	_ = json.NewEncoder(w).Encode(c)
}

func validateFilmstripGeometry(g *derivatives.FilmstripGeo) error {
	if g == nil {
		return fmt.Errorf(`kind "filmstrip" requires a "filmstrip" geometry object — ` +
			`without it a strip is an image no other client can index into`)
	}
	switch {
	case g.Cols < 1 || g.Rows < 1:
		return fmt.Errorf("filmstrip cols/rows must both be >= 1 (got %dx%d) — cols==0 is a "+
			"divide-by-zero in any reader's i%%cols", g.Cols, g.Rows)
	case g.CellW < 1 || g.CellH < 1:
		return fmt.Errorf("filmstrip cell_w/cell_h must both be >= 1 (got %dx%d)", g.CellW, g.CellH)
	case g.FrameCount < 1:
		return fmt.Errorf("filmstrip frame_count must be >= 1 (got %d)", g.FrameCount)
	case g.FrameCount > g.Cols*g.Rows:
		return fmt.Errorf("filmstrip frame_count %d exceeds the %dx%d grid (%d cells) — "+
			"the frames do not fit the canvas the geometry describes",
			g.FrameCount, g.Cols, g.Rows, g.Cols*g.Rows)
	case g.Cols > maxStripGridDim || g.Rows > maxStripGridDim:
		return fmt.Errorf("filmstrip grid %dx%d exceeds %d", g.Cols, g.Rows, maxStripGridDim)
	case g.CellW > maxStripCellDim || g.CellH > maxStripCellDim:
		return fmt.Errorf("filmstrip cell %dx%d exceeds %d", g.CellW, g.CellH, maxStripCellDim)
	case g.IntervalMS < 1:
		return fmt.Errorf("filmstrip interval_ms must be >= 1 (got %d) — a reader maps time to "+
			"a cell by dividing by it", g.IntervalMS)
	case g.DurationMS < 0:
		return fmt.Errorf("filmstrip duration_ms must be >= 0 (got %d)", g.DurationMS)
	}
	return nil
}

const (
	maxStripGridDim = 4096
	maxStripCellDim = 8192
)

// registerRequest is the POST /derivatives/register body (OL-1 on-device AI
// contribute-back, widened by REGISTER-ROUTE). The consumer wrote the blob
// through the mount, then vouches with source_size+source_mtime (it cannot
// compute the contract xxh3).
type registerRequest struct {
	Inode       uint64 `json:"inode"`
	Kind        string `json:"kind"`
	Producer    string `json:"producer"`
	Model       string `json:"model"`
	Dim         int    `json:"dim"`
	SourceSize  int64  `json:"source_size"`
	SourceMtime int64  `json:"source_mtime"`
	BlobRelPath string `json:"blob_rel_path"`
	// BlobSize is OPTIONAL and closes the truncated-blob hole (contract (AO)
	// Q1.2). register never reads the consumer's blob bytes — deliberately, on
	// the reasoning that a phantom row degrades gracefully because a failed blob
	// read makes the reader regenerate. That reasoning does not cover a blob
	// truncated at a plausible NON-ZERO length: it passes the exists/regular/
	// non-empty checks and mints a `ready` row over partial data, and nothing
	// downstream detects it. We stat the blob anyway, so comparing the size the
	// consumer vouched is free. A pointer, not an int64: absent must behave
	// EXACTLY as it did before (no check), and 0 is a value a caller could
	// legitimately send by accident — it must not read as "not supplied".
	BlobSize *int64 `json:"blob_size,omitempty"`
	// Codec is REQUIRED for a proxy kind and DECLARATIVE, not gated on a floor
	// (founder decision 2026-08-04). derivatives.schema.json reads an ABSENT
	// codec as h264, so silence would mislabel a richer codec rather than
	// describe it — which is why it stays required even though no value is
	// rejected on quality grounds.
	Codec       string `json:"codec,omitempty"`
	CodecString string `json:"codec_string,omitempty"`
	// Width/Height/BitrateBPS let the server rank a contributed artifact WITHOUT
	// decoding it, so a cheap one can be earmarked for upgrade. A 320px and a
	// 720px poster are otherwise distinguishable on the wire only by blob_size,
	// which is a bad quality proxy (a flat LOG-graded 720 frame can encode
	// smaller than a busy 320).
	Width      int   `json:"width,omitempty"`
	Height     int   `json:"height,omitempty"`
	BitrateBPS int64 `json:"bitrate_bps,omitempty"`
	// Filmstrip is REQUIRED for kind=="filmstrip". A sprite sheet without its
	// geometry is an image no other client can index into — which is exactly why
	// the kind was withheld until the contract below was written down.
	Filmstrip *derivatives.FilmstripGeo `json:"filmstrip,omitempty"`
}

// Bounds for artifact descriptors. Generous enough for 8K-plus, tight enough
// that a forged value cannot walk a reader into an absurd allocation.
const (
	maxArtifactDim     = 65535
	maxArtifactBitrate = int64(10) << 30 // 10 Gbps
)

// knownProxyCodecs mirrors derivatives.schema.json's codec enum. Asserted
// against the vendored contract by a conformance test — a vocabulary narrower
// than the contract rejects legitimate contributions, and one wider writes rows
// that fail the consumer's own validation.
var knownProxyCodecs = map[string]bool{
	"h264": true, "hevc": true, "av1": true, "aac": true, "opus": true,
}

func knownProxyCodecList() []string {
	out := make([]string, 0, len(knownProxyCodecs))
	for c := range knownProxyCodecs {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// registerResponse is the 200 body. Schema: contract/spec/schema/register.schema.json.
type registerResponse struct {
	Inode      uint64               `json:"inode"`
	Registered bool                 `json:"registered"`
	Derivative derivatives.DerivRow `json:"derivative"`
}

// handleDerivativesRegisterHTTP serves POST /derivatives/register (OL-1): the
// on-device AI contribute-back. A consumer (OpenLoupe) that computed expensive,
// identity-bearing AI on-device — and already wrote the ai.loupe.json blob
// through the mount — registers it so JuiceMount indexes it for every other
// client + the web UI.
//
// AI-only. Trust model: the consumer can't produce the contract's xxh3 (it uses
// xxh64), so the SERVER is the source-hash authority — the consumer vouches with
// source_size+source_mtime (the live stat it computed the AI against); we re-stat
// the live source and accept ONLY on a match (else 409 — the AI was computed
// against stale bytes), then stamp the canonical sampled xxh3 ourselves. The blob
// itself the consumer wrote; we only index the manifest row.
func handleDerivativesRegisterHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req registerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json body", 400)
		return
	}
	if req.Inode == 0 {
		http.Error(w, "missing inode", 400)
		return
	}
	spec, kindOK := contributableKinds[req.Kind]
	if !kindOK {
		allowed := make([]string, 0, len(contributableKinds))
		for k := range contributableKinds {
			allowed = append(allowed, k)
		}
		sort.Strings(allowed)
		http.Error(w, fmt.Sprintf("kind %q is not consumer-registrable; allowed: %s",
			req.Kind, strings.Join(allowed, ", ")), 400)
		return
	}
	if req.Producer != "on-device" && req.Producer != "macos-node" {
		http.Error(w, "producer must be on-device or macos-node", 400)
		return
	}
	rel := req.BlobRelPath

	globalMu.Lock()
	store := globalStore
	ds := globalDerivStore
	fusePath := globalFUSEPath
	globalMu.Unlock()

	// Wire-term cutover (2026-08-03): when the consumer omits blob_rel_path we
	// resolve it against what is actually on disk — the post-cutover
	// `ai.logger.json` if present, else the legacy `ai.loupe.json`. Defaulting
	// to a fixed name would 404 a blob an older consumer had already written
	// under the other one. An explicit blob_rel_path is honoured as-is; the
	// register schema accepts both names.
	if spec.file != "" {
		// The reserved name is authoritative. A supplied blob_rel_path is only
		// accepted when it MATCHES it — the consumer does not get to choose a
		// path inside our namespace (WRITE_PLACEMENT §2).
		if rel != "" && rel != spec.file {
			http.Error(w, fmt.Sprintf("blob_rel_path %q is not the reserved name for kind %q (expected %q)",
				rel, req.Kind, spec.file), 400)
			return
		}
		rel = spec.file
	} else if rel == "" {
		// kind=="ai" keeps its dual-name resolution (wire-term cutover): the
		// post-cutover `ai.logger.json` if present, else the legacy name.
		// Resolved through a DESCRIPTOR, not a joined path: the path form stat'ed
		// through a consumer-swappable <inode> component, so an ancestor symlink
		// steered the very choice of filename from outside the volume.
		if dir, derr := derivatives.OpenDirUnder(fusePath, derivatives.DerivDirRel(req.Inode)); derr == nil {
			rel = derivatives.AIBlobWriteNameAt(dir)
			dir.Close()
		} else {
			rel = derivatives.AIBlobName
		}
	}

	if store == nil || ds == nil {
		http.Error(w, "control plane not ready", 503)
		return
	}
	// SYNTHETIC INODES ARE REFUSED BEFORE THE LOOKUP, NOT AFTER IT.
	//
	// This check MUST precede LookupByInode. A synthetic inode is not merely an
	// inode that fails to resolve — juiceFS.Create mints one via
	// nextSyntheticInode() and then InsertToCache's it (nfs/handler.go:3247),
	// so it is a LIVE CACHE KEY and the lookup SUCCEEDS. Placing the guard in
	// the `entry == nil` branch therefore left the actual failure wide open: the
	// register returned 200 and committed a manifest row keyed to an identifier
	// that ceases to exist once Redis reconcile assigns the real inode. The blob
	// then lives forever at .juicemount/derivatives/<vanished>/ with nothing
	// pointing at it, and no GC exists for derivative rows. Silent data loss,
	// with a success code — caught by adversarial review, which reproduced it by
	// seeding through the production InsertToCache path.
	//
	// Exposure is widest for files created OFFLINE, which hold a synthetic inode
	// indefinitely rather than for the drain window.
	if req.Inode&(1<<63) != 0 {
		// Resolve to the real inode when we can, so the consumer gets an
		// actionable answer in ONE round trip. It cannot be resolved from the
		// inode alone: the derivative BLOB is addressed by inode too
		// (DerivBlobRel), so a consumer told merely to "retry with the right
		// inode" would re-register against an empty derivative dir and get a
		// second, indistinguishable 409. Handing back real_inode lets it place
		// the blob correctly the first time.
		srcPath, _ := store.SyntheticHandlePath(req.Inode)
		if srcPath == "" {
			if e := store.LookupByInode(req.Inode); e != nil {
				srcPath = e.Path
			}
		}
		realInode, uploaded := store.FileOnVolume(req.Inode)
		if !uploaded {
			realInode = 0
		}
		if realInode == 0 && srcPath != "" {
			if e := store.LookupByPath(srcPath); e != nil && e.Inode&(1<<63) == 0 {
				realInode = e.Inode
			}
		}
		writeRegisterConflict(w, registerConflict{
			Code:      "synthetic_inode",
			Retryable: false,
			Inode:     req.Inode,
			RealInode: realInode,
			Path:      srcPath,
			Message: "inode is a local number of this Mac, not a backend inode " +
				"(high bit set). A file that was made here keeps it on the mount, also " +
				"after its upload, until the volume is mounted again. Registering under " +
				"it would key the derivative to an identifier that ceases to exist. If " +
				"real_inode is set, rewrite the blob under that inode's derivative " +
				"directory and register with it. If it is 0 the file is not uploaded " +
				"yet: ask again after the upload; stat and READDIR give the same local " +
				"number then, and this answer has real_inode.",
		})
		return
	}

	entry := store.LookupByInode(req.Inode)
	if entry == nil {
		http.Error(w, "inode not found", 404)
		return
	}

	// The manifest row is the commit point (WRITE_PLACEMENT §4), so refuse to
	// mint a row for a blob that is not on disk — that would be a phantom row
	// pointing at nothing, and readers fail closed on it rather than
	// regenerating. Cheap: one stat, and it catches a consumer that registered
	// before its own atomic rename landed.
	//
	// ORDER MATTERS: this runs AFTER the inode lookup. Placed before it, an
	// unknown inode reported 409 "blob missing" instead of 404 "inode not
	// found" — a real regression caught by TestDerivativesRegisterOL1.
	// ANCHORED. Lstat on a joined path guards only the LEAF, so an ancestor
	// symlink let an out-of-tree file satisfy this "write it BEFORE registering"
	// gate — minting a `ready` row that the (correctly anchored) serve path then
	// permanently 404s, with the slot occupied. Same walk the serve path uses,
	// so the two cannot disagree about what exists.
	bfi, statErr := derivatives.StatRegularUnder(fusePath, derivatives.DerivBlobRel(req.Inode, rel))
	if statErr != nil {
		// A non-regular file at a reserved blob name is PERMANENT — retrying cannot
		// change it; the consumer must remove it and rewrite. Reporting it as
		// "still draining" made the consumer retry against its own symlink until
		// the budget ran out.
		if errors.Is(statErr, derivatives.ErrNotRegular) {
			writeRegisterConflict(w, registerConflict{
				Code: "blob_not_regular", Retryable: false, Inode: req.Inode,
				Message: fmt.Sprintf("blob %q exists but is not a regular file (%v) — remove it and "+
					"write a regular file; retrying cannot change this", rel, statErr),
			})
			return
		}
		writeRegisterConflict(w, registerConflict{
			Code: "blob_not_visible", Retryable: true, Inode: req.Inode,
			Message: fmt.Sprintf("blob %q not present as a regular file under the derivative dir — "+
				"write it (atomically) BEFORE registering. RETRYABLE with THIS inode: the write may "+
				"still be draining through the spool (~6s). %v", rel, statErr),
		})
		return
	}
	// NON-EMPTY, for the same reason CommitStagedAt refuses to publish an empty
	// staged file: a MISSING blob 404s and the reader regenerates locally, while
	// a 0-byte blob is served with 200 and looks like a real answer. The farm
	// side already enforces this; leaving it off the contribute path made the
	// rule asymmetric, and the consumer is the LESS trusted writer of the two.
	//
	// It also catches the honest mistake this was found by: registering straight
	// after writing, before the bytes are actually visible through the mount.
	if bfi.Size() == 0 {
		writeRegisterConflict(w, registerConflict{
			Code: "blob_empty", Retryable: true, Inode: req.Inode,
			Message: fmt.Sprintf("blob %q is 0 bytes — an empty blob would be served as a real answer "+
				"instead of 404ing so the reader can regenerate. RETRYABLE with THIS inode: the "+
				"drainer creates the destination at its final name and then copies into it, so a blob "+
				"is legitimately 0 bytes for part of the drain window. Let the write land, then "+
				"register.", rel),
		})
		return
	}

	// OPTIONAL blob-size vouch (contract (AO) Q1.2). Only when the consumer
	// supplied one: omitting blob_size behaves exactly as before this existed.
	//
	// NOT RETRYABLE. A size mismatch means the bytes on the volume are not the
	// bytes the consumer thinks it wrote — a short write, an interrupted copy,
	// or a register that raced its own non-atomic write. Retrying the SAME
	// request cannot change either number; the consumer must rewrite the blob
	// (atomically: temp name + rename) and register again. Marking it retryable
	// would burn the whole retry budget and then publish nothing.
	if req.BlobSize != nil && *req.BlobSize != bfi.Size() {
		writeRegisterConflict(w, registerConflict{
			Code: "blob_truncated", Retryable: false, Inode: req.Inode,
			Message: fmt.Sprintf("blob %q is %d bytes on disk but you vouched %d — the row would "+
				"be published over partial data, which no reader can detect. NOT retryable: "+
				"rewrite the blob (write to a temp name and rename() into the reserved name so "+
				"a partial file never appears at a name we stat), then register again.",
				rel, bfi.Size(), *req.BlobSize),
		})
		return
	}

	// Re-stat the live source via the FUSE mount (direct JuiceFS — no NFS
	// self-loop). entry.Path is volume-relative. Gate: the AI must have been
	// computed against the CURRENT bytes.
	src := filepath.Join(fusePath, entry.Path)
	fi, err := os.Stat(src)
	if err != nil {
		writeRegisterConflict(w, registerConflict{
			Code: "source_unreadable", Retryable: statErrRetryable(err), Inode: req.Inode,
			Path:    entry.Path,
			Message: "source unreadable through the mount: " + err.Error(),
		})
		return
	}
	if fi.Size() != req.SourceSize || fi.ModTime().Unix() != req.SourceMtime {
		writeRegisterConflict(w, registerConflict{
			Code: "source_stale", Retryable: false, Inode: req.Inode, Path: entry.Path,
			Message: fmt.Sprintf("live size/mtime (%d/%d) != vouched (%d/%d) — the derivative was "+
				"computed against OLD bytes. NOT retryable: recompute it against the current source, "+
				"then register. Retrying unchanged would publish a derivative that does not describe "+
				"the file.", fi.Size(), fi.ModTime().Unix(), req.SourceSize, req.SourceMtime),
		})
		return
	}

	// Stamp the canonical source_hash (sampled xxh3) — the server is the hash
	// authority. (The consumer wrote the blob; we do not re-verify its bytes,
	// matching OL-1 "the server only indexes it" — a phantom row degrades
	// gracefully: a reader's blob read fails closed → regenerate locally.)
	hash, err := farm.SampleHash(src, fi.Size())
	if err != nil {
		http.Error(w, "hash source: "+err.Error(), 500)
		return
	}

	mt := spec.mediaType // SERVER-assigned from the kind, never from the request
	var modelP *string
	if req.Model != "" {
		modelP = &req.Model
	}
	// PRODUCER PRECEDENCE (2026-08-04 review, HIGH). PutDeriv is a blind upsert
	// on (inode,kind), so before this an on-device register silently replaced a
	// farm-produced row — flipping producer "linux-farm" -> "on-device" and
	// repointing the row at different bytes, with no admin visibility and no
	// self-healing resync. The farm is the higher-trust producer (it hashes the
	// source itself and runs the locked recipe), so a consumer may ADD a kind the
	// farm has not produced, and may replace its OWN earlier contribution, but may
	// not overwrite the farm's.
	if existing, mErr := ds.Manifest(req.Inode); mErr == nil {
		for _, er := range existing {
			if er.Kind != req.Kind {
				continue
			}
			// COORDINATION, NOT AUTHENTICATION. Read this before "hardening" it.
			//
			// On the Mac, EVERY farm row arrives through farm.ReconcileOneSidecar
			// reading manifest.json off the volume — farm generation itself only
			// ever runs server-side in cmd/jmfarm. There is no authentication on
			// that file, so "produced by the farm" is simply NOT an authenticated
			// property here, and any guard built on it is advisory by nature.
			//
			// A previous attempt keyed this on an unforgeable provenance stamp to
			// stop a forged manifest impersonating the farm. That stamp is applied
			// to every reconciled row — including genuine farm rows, since they
			// take the same path — so the predicate was never true in production
			// and this guard silently became a dead branch, re-opening the very
			// clobber it exists to prevent. The test that "proved" it seeded the
			// row with a direct PutDeriv, a state production cannot reach.
			//
			// So: back to the producer string, which is right for the case that
			// actually happens — a well-behaved consumer must not silently replace
			// the farm's work.
			//
			// The forged-row DoS is NOT excused by "they could write the blob bytes
			// anyway". That comparison is access-equivalent but outcome-inequivalent,
			// and the earlier version of this comment had it wrong:
			//   forged BLOB  → the legitimate producer still registers (200), owns
			//                  the row, and can re-register later. Recoverable.
			//   forged ROW   → producer:"linux-farm", status:"failed", NO blob at
			//                  all. Every register for that (inode,kind) 409s
			//                  forever, and "failed" is deliberately accepted
			//                  because it means "this artifact will never appear".
			//                  There is no API path back; recovery is out-of-band.
			// So the forgery is strictly MORE durable than the write it is compared
			// to. Tracked, not dismissed: the fix is an authenticated sidecar, and
			// until then this guard is coordination rather than a trust boundary.
			if er.Producer == "linux-farm" && req.Producer != "linux-farm" {
				writeRegisterConflict(w, registerConflict{
					Code: "producer_conflict", Retryable: false, Inode: req.Inode,
					Message: fmt.Sprintf("kind %q for inode %d already has a farm-produced row; a %q "+
						"contribution may not replace it. PERMANENT — do not retry; the farm row wins "+
						"by precedence, not by timing.", req.Kind, req.Inode, req.Producer),
				})
				return
			}
		}
	}

	// CODEC IS DECLARED, NOT MANDATED (founder decision, 2026-08-04, superseding
	// the H.264 floor this route shipped with hours earlier).
	//
	// The floor made the LEAST capable node set the ceiling for every node. The
	// ruling inverts it: a node that cannot do a thing contributes the things it
	// CAN do, and the fleet's output is the UNION, not the intersection. An older
	// iMac with no HEVC encoder is not a reason to make every Mac emit H.264 — it
	// is a node that contributes posters, filmstrips and waveforms while a
	// capable machine contributes the HEVC proxy.
	//
	// So the codec is still REQUIRED — silence is read as h264 by every
	// downstream reader, and inferring a codec from silence is how an HEVC blob
	// gets mislabelled — but any codec in the closed vocabulary is accepted, and
	// the reader checks the row before fetching.
	var codecP, codecStrP *string
	if req.Kind == "proxy" || req.Kind == "audio_proxy" {
		c := strings.ToLower(strings.TrimSpace(req.Codec))
		if c == "" {
			http.Error(w, fmt.Sprintf(
				`kind %q requires an explicit "codec" — an absent codec is read as h264 by every downstream reader, so silence would mislabel a richer codec rather than describe it`, req.Kind), 400)
			return
		}
		if !knownProxyCodecs[c] {
			http.Error(w, fmt.Sprintf(
				`codec %q is not in the manifest vocabulary %v — a codec a reader cannot recognise is worse than one it cannot decode, because it cannot even choose`, c, knownProxyCodecList()), 400)
			return
		}
		codecP = &c
		if cs := strings.TrimSpace(req.CodecString); cs != "" {
			if len(cs) > 256 {
				http.Error(w, `"codec_string" exceeds 256 bytes`, 400)
				return
			}
			codecStrP = &cs
		}
	}

	// FILMSTRIP GEOMETRY — required and validated, so a strip that reaches the
	// index is renderable by any client by definition (see
	// validateFilmstripGeometry for the contract this enforces).
	var stripGeo *derivatives.FilmstripGeo
	if req.Kind == "filmstrip" {
		if err := validateFilmstripGeometry(req.Filmstrip); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		g := *req.Filmstrip
		stripGeo = &g
	} else if req.Filmstrip != nil {
		http.Error(w, fmt.Sprintf("filmstrip geometry is not meaningful for kind %q", req.Kind), 400)
		return
	}

	// ARTIFACT DESCRIPTORS (consumer ask, founder-endorsed 2026-08-04).
	//
	// If a node's contribution is a FLOOR rather than a finished artifact, the
	// server has to be able to tell a cheap artifact from a good one WITHOUT
	// decoding it, so it can earmark the cheap one for upgrade. Today it cannot:
	// a 320px poster and a 720px poster differ on the wire only by blob_size,
	// which is a bad proxy for quality — a flat LOG-graded 720 frame can encode
	// smaller than a busy 320. `dim` is embedding dimensionality, not image size.
	var widthP, heightP *int
	if req.Width != 0 || req.Height != 0 {
		if req.Kind != "thumbnail" && req.Kind != "proxy" && req.Kind != "audio_proxy" && req.Kind != "filmstrip" {
			http.Error(w, fmt.Sprintf(`width/height are pixel dimensions and are not meaningful for kind %q`, req.Kind), 400)
			return
		}
		if req.Width <= 0 || req.Height <= 0 || req.Width > maxArtifactDim || req.Height > maxArtifactDim {
			http.Error(w, fmt.Sprintf(`width/height must both be in 1..%d (got %dx%d)`, maxArtifactDim, req.Width, req.Height), 400)
			return
		}
		w2, h2 := req.Width, req.Height
		widthP, heightP = &w2, &h2
	}
	var bitrateP *int64
	if req.BitrateBPS != 0 {
		if req.Kind != "proxy" && req.Kind != "audio_proxy" {
			http.Error(w, `bitrate_bps is only meaningful for a proxy`, 400)
			return
		}
		if req.BitrateBPS < 0 || req.BitrateBPS > maxArtifactBitrate {
			http.Error(w, fmt.Sprintf(`bitrate_bps must be in 1..%d`, maxArtifactBitrate), 400)
			return
		}
		b := req.BitrateBPS
		bitrateP = &b
	}

	var dimP *int
	if req.Dim > 0 {
		dimP = &req.Dim
	}
	// Persist the authoritative (re-stat'd) source size+mtime on the row so any
	// other client's read-gate can stat-verify off the manifest directly.
	srcSize := fi.Size()
	srcMtime := fi.ModTime().Unix()
	row := derivatives.DerivRow{
		Kind: req.Kind, Status: "ready", Producer: req.Producer, Version: 1,
		Hash: &hash, BlobRelPath: &rel, MediaType: &mt, Model: modelP, Dim: dimP,
		UpdatedAt:   time.Now().Unix(),
		SourceSize:  &srcSize,
		SourceMtime: &srcMtime,
		Codec:       codecP,
		CodecString: codecStrP,
		Width:       widthP,
		Height:      heightP,
		BitrateBPS:  bitrateP,
		Filmstrip:   stripGeo,
	}
	if err := ds.PutSource(req.Inode, &hash); err != nil {
		http.Error(w, "put source: "+err.Error(), 500)
		return
	}
	if err := ds.PutDeriv(req.Inode, row); err != nil {
		http.Error(w, "put deriv: "+err.Error(), 500)
		return
	}
	jmlog.Info("contribute-back registered",
		"inode", req.Inode, "kind", req.Kind, "blob", rel,
		"producer", req.Producer, "model", req.Model, "hash", hash)
	writeContractJSON(w, registerResponse{Inode: req.Inode, Registered: true, Derivative: row})
}

// handleBlobHTTP serves GET /blob?inode=N&kind=proxy (PROXY-CODEC #50): the
// byte-range delivery of a derivative blob (proxy.mp4 etc.). It resolves the
// blob via the asset's manifest row (blob_rel_path + media_type, fail-closed: a
// kind that isn't a READY blob row → 404), opens it through the FUSE mount, and
// hands it to http.ServeContent, which implements the full Range/206/Accept-
// Ranges contract: a ranged request gets 206 + Content-Range + Content-Length,
// an unranged GET gets 200 + Content-Length, both with Accept-Ranges: bytes.
// That is exactly what a browser <video> and a remote AVPlayer need to seek over
// HTTP, identical for h264/hevc/av1.

// blobVouchHeaders publishes the row's own vouch on a successful /blob response.
//
// The consumer's D3 trust gate compares the manifest's source_size against a
// live stat before applying identity-bearing state (embeddings, transcripts).
// Without these it must fetch /derivatives as well as /blob for every asset —
// two round trips to answer one question, on a link where round trips are the
// cost model. Same values the manifest carries; no new source of truth.
func blobVouchHeaders(w http.ResponseWriter, kind string, row derivatives.DerivRow) {
	w.Header().Set("X-JM-Kind", kind)
	if row.Hash != nil {
		w.Header().Set("X-JM-Hash", *row.Hash)
	}
	if row.SourceSize != nil {
		w.Header().Set("X-JM-Source-Size", strconv.FormatInt(*row.SourceSize, 10))
	}
	if row.SourceMtime != nil {
		w.Header().Set("X-JM-Source-Mtime", strconv.FormatInt(*row.SourceMtime, 10))
	}
}

func handleBlobHTTP(w http.ResponseWriter, r *http.Request) {
	inode, ok := parseInodeQuery(w, r)
	if !ok {
		return
	}
	kind := r.URL.Query().Get("kind")
	if kind == "" {
		kind = "proxy" // the only blob kind /blob serves today.
	}
	inode = volumeInode(inode)
	globalMu.Lock()
	ds := globalDerivStore
	tc := globalThumbCache
	mount := globalFUSEPath
	if mount == "" {
		mount = globalMountPath
	}
	globalMu.Unlock()
	if ds == nil || mount == "" {
		http.Error(w, "control plane not ready", http.StatusServiceUnavailable)
		return
	}

	// On a miss, try the JM-15 on-demand reconcile so a farm-derived blob this app
	// hasn't ingested yet still resolves (same bridge the /derivatives handler uses).
	if known, _ := ds.Known(inode); !known {
		if found, ferr := farm.ReconcileOneSidecar(ds, mount, inode); ferr == nil && found {
			// reconciled — fall through to the manifest read below.
		}
	}
	rows, err := ds.Manifest(inode)
	if err != nil {
		http.Error(w, "manifest read failed", http.StatusInternalServerError)
		return
	}
	var blobRel, mediaType string
	var row derivatives.DerivRow
	for _, d := range rows {
		if d.Kind != kind || d.Status != "ready" || d.BlobRelPath == nil || *d.BlobRelPath == "" {
			continue
		}
		row = d
		blobRel = *d.BlobRelPath
		if d.MediaType != nil {
			mediaType = *d.MediaType
		}
		break
	}
	if blobRel == "" {
		// WHY A REASON HEADER. Every miss here is a 404 with a prose body, and a
		// consumer cannot tell "you do not serve this kind" from "the row exists
		// but its bytes are gone" — which are opposite problems: the first is an
		// integration bug on their side, the second is a data gap on ours.
		// Measured 2026-08-18: 214 of 400 sampled ready rows point at a
		// blob_rel_path with no file on the volume, so the second case is the
		// COMMON one and was indistinguishable. The status stays 404; only the
		// diagnosis is added.
		w.Header().Set("X-JM-Blob-Miss", "no-ready-row")
		http.Error(w, "no ready "+kind+" blob for this inode", http.StatusNotFound)
		return
	}
	// C5 (data integrity): the row is READY, but derivatives are keyed by INODE
	// and an inode is not a content identity — overwrite this file in place
	// (re-export, re-transcode) or let JuiceFS recycle a deleted inode, and this
	// row (and any blob cached under it) now depicts bytes that are gone. Gate on
	// the row's own vouch, source_size/source_mtime, against the live size/mtime
	// the in-RAM mirror already holds. This is the SAME comparison the AI
	// contribute-back POST path enforces above (409 "computed against old bytes")
	// — it simply was never applied on the way out.
	//
	// liveSourceFor is a mirror map read, deliberately NOT a stat of the source:
	// a stat here would add a full ~500ms cellular round-trip to every thumbnail
	// and to every byte-range request a player makes while scrubbing a proxy.
	// A mismatch is treated as a MISS — same 404 an absent derivative gets, so
	// the caller regenerates — and the persistent thumb-cache copy is dropped so
	// the stale bytes are not served from local disk after a restart either.
	if live := liveSourceFor(inode); derivRowStale(row, live) {
		rejectStaleDeriv(tc, inode, kind, row, live)
		w.Header().Set("X-JM-Blob-Miss", "stale-source")
		http.Error(w, "no ready "+kind+" blob for this inode", http.StatusNotFound)
		return
	}
	if mediaType == "" {
		mediaType = "application/octet-stream"
	}

	// Resolve the blob under the Tier-A per-inode dir and open it through the FUSE
	// mount (direct JuiceFS — no NFS self-loop). filepath.Clean on the rel path
	// keeps it inside the inode dir (the farm only ever writes flat names there).

	// #1 hydration pack: SMALL kinds (everything but proxy) serve LOCAL-FIRST
	// from the thumb cache, populated by the folder-open warmer or a prior
	// read-through here. The manifest row above still authorized the kind,
	// supplied the media type, AND passed the C5 freshness gate, so the
	// fail-closed 404 semantics are identical and the cached bytes are known to
	// match the live source — only the byte source swaps (local SSD instead of
	// a FUSE round-trip). tc was captured with ds above.
	smallKind := kind != "proxy"
	if tc != nil && smallKind {
		if croot, crel, ok := tc.PathParts(inode, kind); ok {
			// Anchored, like the FUSE read below. This branch serves BEFORE the
			// guarded open further down, so leaving it unguarded made that guard
			// bypassable through the very cache a poisoned read populates.
			if lf, lerr := derivatives.OpenRegularUnder(croot, crel); lerr == nil {
				defer lf.Close()
				if lfi, serr := lf.Stat(); serr == nil {
					blobVouchHeaders(w, kind, row)
					w.Header().Set("Content-Type", mediaType)
					http.ServeContent(w, r, "", lfi.ModTime(), lf)
					return
				}
			}
		}
	}
	if testguard.RefuseFUSEContentReads() {
		w.Header().Set("X-JM-Blob-Miss", "test-content-guard")
		http.Error(w, "blob unavailable during bounded cellular acceptance", http.StatusServiceUnavailable)
		return
	}

	// Anchored at the MOUNT, not at the per-inode directory: O_NOFOLLOW binds
	// only the final component, so guarding just the blob name left the <inode>
	// directory itself swappable for a symlink to anywhere (round-3 HIGH).
	f, err := derivatives.OpenRegularUnder(mount, derivatives.DerivBlobRel(inode, blobRel))
	if err != nil {
		// The row promised this file and it is not there. Distinct from
		// no-ready-row: the manifest ADVERTISED it, so a consumer that gated on
		// isReadyAndFresh did everything right and still got nothing.
		w.Header().Set("X-JM-Blob-Miss", "blob-absent")
		http.Error(w, "blob unreadable", http.StatusNotFound)
		return
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		http.Error(w, "blob stat failed", http.StatusInternalServerError)
		return
	}
	// Read-through populate: a small blob served from FUSE lands in the local
	// cache so the NEXT request (and offline browsing) is 0-RTT. Bounded by
	// thumbReadThroughCap; the bytes are served from RAM in the same response.
	if tc != nil && smallKind && fi.Size() <= thumbReadThroughCap {
		data, rerr := io.ReadAll(io.LimitReader(f, thumbReadThroughCap))
		if rerr == nil && int64(len(data)) == fi.Size() {
			if _, perr := tc.Put(inode, kind, bytes.NewReader(data)); perr != nil {
				jmlog.Debug("thumb read-through populate failed", "inode", inode, "kind", kind, "error", perr.Error())
			}
			blobVouchHeaders(w, kind, row)
			w.Header().Set("Content-Type", mediaType)
			http.ServeContent(w, r, fi.Name(), fi.ModTime(), bytes.NewReader(data))
			return
		}
		// Short/failed read: fall back to the plain file path from offset 0.
		if _, serr := f.Seek(0, io.SeekStart); serr != nil {
			http.Error(w, "blob read failed", http.StatusInternalServerError)
			return
		}
	}
	// http.ServeContent sets Content-Type (we pin it from the manifest media_type),
	// Accept-Ranges: bytes, and the full 200/206 + Content-Range/Content-Length
	// Range machinery. modtime drives caching validators; the blob's mtime is fine.
	blobVouchHeaders(w, kind, row)
	w.Header().Set("Content-Type", mediaType)
	http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
}

// assertRequest is the POST /assertions body (JM-ASSERT #51). The consumer
// targets an asset by inode, absolute path, or the portable asset_key/
// content_hash directly; the server resolves it to the content-hash asset_key,
// writes the <media>.loupe.json sidecar (source of truth), and upserts the
// asset_key-keyed Tier-B index. value is json.RawMessage so null (retract) is
// preserved verbatim and distinct from a missing field.
type assertRequest struct {
	Inode       uint64          `json:"inode"`
	Path        string          `json:"path"`
	AssetKey    string          `json:"asset_key"`
	ContentHash string          `json:"content_hash"`
	Namespace   string          `json:"namespace"`
	Key         string          `json:"key"`
	Value       json.RawMessage `json:"value"`
	AssertedBy  string          `json:"asserted_by"`
	AssertedAt  string          `json:"asserted_at"`
}

// assertWriteResponse is the POST /assertions 200 body. Schema:
// contract/spec/schema/assertions.schema.json. inode is echoed (omitempty) only
// when the write resolved/queried an accelerator inode.
type assertWriteResponse struct {
	Accepted          bool   `json:"accepted"`
	WinningAssertedAt string `json:"winning_asserted_at"`
	AssetKey          string `json:"asset_key"`
	Inode             uint64 `json:"inode,omitempty"`
}

// assertReadResponse is the GET /assertions 200 body. Schema:
// contract/spec/schema/assertions-get.schema.json. assertions is ALWAYS a
// non-null array (empty when none).
type assertReadResponse struct {
	AssetKey   string             `json:"asset_key"`
	Inode      uint64             `json:"inode,omitempty"`
	Assertions []assertReadTriple `json:"assertions"`
}

type assertReadTriple struct {
	Namespace  string          `json:"namespace"`
	Key        string          `json:"key"`
	Value      json.RawMessage `json:"value"`
	AssertedBy string          `json:"asserted_by"`
	AssertedAt string          `json:"asserted_at"`
}

// handleAssertionsHTTP serves POST/GET /assertions (JM-ASSERT #51). POST applies
// one namespaced human assertion under last-writer-wins: it resolves the asset to
// a content-hash asset_key (hashing the live source when given inode/path,
// path:<basename> fallback when the bytes aren't hashable), writes the portable
// <media>.loupe.json sidecar (the source of truth — atomic, merge-not-clobber)
// AND upserts the asset_key-keyed Tier-B index, then returns whether it won LWW.
// GET reads the resolved (LWW) set by asset_key, or by inode/path resolved to an
// asset_key; assertions is a non-null array (empty on a miss — fail-closed).
func handleAssertionsHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		handleAssertionsGet(w, r)
	case http.MethodPost:
		handleAssertionsPost(w, r)
	default:
		http.Error(w, "GET or POST only", http.StatusMethodNotAllowed)
	}
}

func handleAssertionsGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	assetKey := q.Get("asset_key")
	if assetKey == "" {
		assetKey = q.Get("content_hash")
	}
	var inode uint64
	if v := q.Get("inode"); v != "" {
		inode, _ = strconv.ParseUint(v, 10, 64)
	}

	globalMu.Lock()
	ds := globalDerivStore
	store := globalStore
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	globalMu.Unlock()

	resp := assertReadResponse{Assertions: []assertReadTriple{}}
	if ds == nil {
		writeContractJSON(w, resp) // fail closed → empty set, empty asset_key
		return
	}
	// Resolve a path query to an accelerator inode (entries are volume-relative).
	if assetKey == "" && inode == 0 && q.Get("path") != "" && store != nil {
		if e := store.LookupByPath(metaRelPath(q.Get("path"), mp)); e != nil {
			inode = e.Inode
		}
	}
	// inode/path → asset_key via the accelerator column.
	if assetKey == "" && inode != 0 {
		resp.Inode = inode
		if k, err := ds.AssetKeyForInode(volumeInode(inode)); err == nil {
			assetKey = k
		}
	}
	if assetKey == "" {
		writeContractJSON(w, resp) // unknown → empty asset_key + empty assertions[]
		return
	}
	raws, err := ds.AssertionsByAssetKey(assetKey)
	if err != nil {
		jmlog.Warn("assertions read failed", "asset_key", assetKey, "error", err.Error())
		writeContractJSON(w, resp)
		return
	}
	resp.AssetKey = assetKey
	for _, a := range raws {
		resp.Assertions = append(resp.Assertions, assertReadTriple{
			Namespace: a.Namespace, Key: a.Key, Value: json.RawMessage(a.ValueJSON),
			AssertedBy: a.AssertedBy, AssertedAt: a.AssertedAt,
		})
	}
	writeContractJSON(w, resp)
}

// maxSidecarBytes bounds a sidecar that JuiceMount edits: another program writes it, and an
// edit has it in memory about four times.
const maxSidecarBytes = 16 << 20

// volumeRel gives the path on the volume of p, a path under the mount point or one
// that is on the volume already. ok is false for any other path.
func volumeRel(p, mountPoint string) (rel string, ok bool) {
	p = filepath.Clean(p)
	if filepath.IsAbs(p) {
		if rel, ok = strings.CutPrefix(p, mountPoint+"/"); mountPoint == "" || rel == "" {
			ok = false
		}
		return rel, ok
	}
	return p, p != "." && p != ".." && !strings.HasPrefix(p, "../")
}

// sidecarErrorStatus says if the same request can work later (503) or if the file must
// change first (409).
func sidecarErrorStatus(err error) int {
	if errors.Is(err, farm.ErrNotASidecar) || errors.Is(err, jmnfs.ErrEditTooLarge) {
		return http.StatusConflict
	}
	return http.StatusServiceUnavailable
}

// sidecarCutOffWait is how long a program can need for the rest of a file that it writes.
const sidecarCutOffWait = time.Minute

// sidecarRests reports that no program on this Mac writes the first of names that is there,
// and that it has not changed for sidecarCutOffWait.
func sidecarRests(files *jmnfs.JuiceMountHandler, store *metadata.Store, names []string) bool {
	for _, name := range names {
		if row := store.LookupByPath(name); row != nil {
			err := files.ReadFile(name, func(io.ReaderAt, int64) error { return nil })
			return time.Since(row.Mtime) > sidecarCutOffWait && !errors.Is(err, jmnfs.ErrStillWritten)
		}
	}
	return false
}

func handleAssertionsPost(w http.ResponseWriter, r *http.Request) {
	var req assertRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json body", 400)
		return
	}
	if req.Namespace == "" || req.Key == "" {
		http.Error(w, "missing namespace/key", 400)
		return
	}
	if req.AssertedBy == "" || req.AssertedAt == "" {
		http.Error(w, "missing asserted_by/asserted_at", 400)
		return
	}
	valueJSON := strings.TrimSpace(string(req.Value))
	if valueJSON == "" {
		valueJSON = "null" // an omitted value is a retract (null)
	}

	globalMu.Lock()
	ds := globalDerivStore
	store := globalStore
	srv := globalServer
	mp := globalMountPath
	if mp == "" {
		mp = globalWantMountPoint
	}
	globalMu.Unlock()
	if ds == nil {
		http.Error(w, "control plane not ready", http.StatusServiceUnavailable)
		return
	}

	// Resolve identity: asset_key (preferred), else inode/path → live source →
	// content-hash asset_key, with a path:<path on the volume> fallback. mediaRel is
	// the media file on the volume; empty when only an asset_key was given that no
	// file here is known for.
	assetKey := req.AssetKey
	if assetKey == "" {
		assetKey = req.ContentHash
	}
	askedRel := ""
	if req.Path != "" {
		var ok bool
		if askedRel, ok = volumeRel(req.Path, mp); !ok {
			http.Error(w, "the path is not on this volume", http.StatusBadRequest)
			return
		}
	}
	var entry *metadata.Entry
	if store != nil {
		if req.Inode != 0 {
			entry = store.LookupByInode(req.Inode)
		} else if req.Path != "" {
			entry = store.LookupByPath(askedRel)
		} else if assetKey != "" {
			// Pure asset_key write: if this key was previously bound to an
			// accelerator inode (an earlier inode/path write), resolve the media
			// so we still write the sidecar (the source of truth) — not just the
			// index. A never-before-seen portable key has no inode → sidecar-less
			// index write, which the response honestly reflects.
			if in, err := ds.InodeForAssetKey(assetKey); err == nil && in != 0 {
				entry = store.LookupByInode(in)
			}
		}
	}
	resolvedInode, mediaRel := req.Inode, askedRel
	if entry != nil {
		resolvedInode, mediaRel = entry.Inode, entry.Path
	}
	mediaName := filepath.Base(mediaRel)
	if mediaRel != "" && srv == nil {
		http.Error(w, "the file server is not ready", http.StatusServiceUnavailable)
		return
	}
	// Hash the media for the portable asset_key when we have no explicit key. It is
	// read as a program on this Mac reads it: also when it is not uploaded yet, and
	// with JM_ENGINE=direct, where there is no FUSE path.
	if mediaRel != "" && (assetKey == "" || entry == nil) {
		hash := ""
		err := srv.Handler().ReadFile(mediaRel, func(f io.ReaderAt, size int64) (err error) {
			hash, err = farm.SampleHashReader(f, size)
			return err
		})
		switch {
		case errors.Is(err, os.ErrNotExist):
			http.Error(w, "there is no such file on this volume", http.StatusNotFound)
			return
		case assetKey != "":
		case err == nil:
			assetKey = "xxh3:" + hash
		default:
			// Two cards have a C0001.MP4 each, so the key has the folder too (§2).
			assetKey = derivatives.PathAssetKey(mediaRel)
		}
	}
	if assetKey == "" {
		http.Error(w, "could not resolve an asset_key (need asset_key, inode, or path)", 400)
		return
	}

	// 1) Write the sidecar (the SOURCE OF TRUTH) when we know where the media is.
	//    The sidecar's LWW result is authoritative; the index mirrors it. Another
	//    program keeps its own data in the same file, so the edit goes the way of a
	//    save on this Mac (EditFile). When it fails, so does the request: with the
	//    value in the index alone the client would take it for stored with the media.
	incoming := farm.SidecarAssertion{
		Namespace: req.Namespace, Key: req.Key, Value: json.RawMessage(valueJSON),
		AssertedBy: req.AssertedBy, AssertedAt: req.AssertedAt,
	}
	var sidecarRes farm.ApplyAssertionResult
	sidecarWritten := false
	if mediaRel != "" {
		fileKey := assetKey
		if !derivatives.IsHashAssetKey(fileKey) {
			fileKey = "" // not hashed: the file's place is the binding (contract §2)
		}
		mergeOp := metadata.AssertionMergeOp{
			AssetKey:      fileKey,
			MediaFilename: mediaName,
			Namespace:     req.Namespace,
			Key:           req.Key,
			ValueJSON:     valueJSON,
			AssertedBy:    req.AssertedBy,
			AssertedAt:    req.AssertedAt,
		}
		err := srv.Handler().EditAssertionFile(farm.AssertionSidecarNames(mediaRel), maxSidecarBytes, mergeOp, func(old []byte) (text []byte, err error) {
			text, sidecarRes, err = farm.EditAssertionSidecar(old, fileKey, mediaName, incoming)
			return text, err
		})
		if err != nil {
			status := sidecarErrorStatus(err)
			if errors.Is(err, farm.ErrSidecarCutOff) && sidecarRests(srv.Handler(), store, farm.AssertionSidecarNames(mediaRel)) {
				status = http.StatusConflict // nobody is writing it: it stays like that
			}
			jmlog.Warn("assertion sidecar write failed", "media", mediaRel, "error", err.Error())
			http.Error(w, "the sidecar stays as it is: "+err.Error(), status)
			return
		}
		sidecarWritten = true
	}

	// 2) Upsert the rebuildable Tier-B index (the accelerator GET answers from).
	idxRes, err := ds.AssertLWW(assetKey, req.Namespace, req.Key, valueJSON, req.AssertedBy, req.AssertedAt, resolvedInode)
	if err != nil {
		http.Error(w, "assertion index write failed: "+err.Error(), 500)
		return
	}

	// The sidecar is authoritative when written; otherwise the index decides.
	out := assertWriteResponse{AssetKey: assetKey, Inode: resolvedInode}
	if sidecarWritten {
		out.Accepted = sidecarRes.Accepted
		out.WinningAssertedAt = sidecarRes.WinningAssertedAt
	} else {
		out.Accepted = idxRes.Accepted
		out.WinningAssertedAt = idxRes.WinningAssertedAt
	}
	jmlog.Info("JM-ASSERT write",
		"asset_key", assetKey, "namespace", req.Namespace, "key", req.Key,
		"accepted", out.Accepted, "sidecar", sidecarWritten)
	writeContractJSON(w, out)
}

// syncMergedAssertionSidecar refreshes the rebuildable Tier-B assertions index
// after an upload conflict merge absorbs a teammate's assertions (or adopts a
// teammate's newer LWW winner).
func syncMergedAssertionSidecar(nfsPath, fallbackAssetKey string, body []byte) {
	globalMu.Lock()
	ds := globalDerivStore
	store := globalStore
	globalMu.Unlock()
	if ds == nil || len(body) == 0 {
		return
	}
	var sc struct {
		AssetKey   string `json:"asset_key"`
		Assertions []struct {
			Namespace  string          `json:"namespace"`
			Key        string          `json:"key"`
			Value      json.RawMessage `json:"value"`
			AssertedBy string          `json:"asserted_by"`
			AssertedAt string          `json:"asserted_at"`
		} `json:"assertions"`
	}
	if err := json.Unmarshal(body, &sc); err != nil || len(sc.Assertions) == 0 {
		return
	}
	mediaRel, _, ok := farm.AssertionSidecarMedia(nfsPath)
	assetKey := sc.AssetKey
	var inode uint64
	if ok && store != nil {
		if e := store.LookupByPath(mediaRel); e != nil {
			inode = e.Inode
			if assetKey == "" {
				if k, err := ds.AssetKeyForInode(volumeInode(inode)); err == nil {
					assetKey = k
				}
			}
		}
	}
	if assetKey == "" {
		assetKey = fallbackAssetKey
	}
	if assetKey == "" && ok {
		assetKey = derivatives.PathAssetKey(mediaRel)
	}
	if assetKey == "" {
		return
	}
	for _, a := range sc.Assertions {
		if a.Namespace == "" || a.Key == "" || a.AssertedBy == "" || a.AssertedAt == "" {
			continue
		}
		val := strings.TrimSpace(string(a.Value))
		if val == "" {
			val = "null"
		}
		_, _ = ds.AssertLWW(assetKey, a.Namespace, a.Key, val, a.AssertedBy, a.AssertedAt, inode)
	}
}

func handleCacheStatusHTTP(w http.ResponseWriter, r *http.Request) {
	cstr := NFSServerCacheStatus()
	defer NFSServerFreeString(cstr)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(C.GoString(cstr)))
}

// handleSpoolHTTP returns the live spool state for menu bar / Manager
// UI consumption. 503 when the spool isn't wired (JM_SPOOL_ENABLE=0
// or pre-Start / post-Stop).
//
// Response shape (GET):
//
//	{
//	  "enabled":         true,
//	  "pending_files":   12,
//	  "pending_bytes":   3400000000,
//	  "in_progress":     4,
//	  "succeeded":       142,
//	  "failed":          0,
//	  "quarantined":     0,
//	  "capacity_used":   3400000000,
//	  "capacity_total":  53687091200,
//	  "stalled_files":   0,
//	  "failed_files":    0,
//	  "oldest_pending_age_sec": 42,
//	  "entries":         [
//	    { "path": "...", "size": ..., "drain_state": "draining",
//	      "drain_attempts": 0, "last_error": "",
//	      "age_sec": 42, "stalled": false },
//	    ...
//	  ]
//	}
//
// The `entries` array lists ACTIVE rows (writing/ready/draining, plus
// still-relevant failed rows) newest-first, followed by a short
// recently-done tail — not all-time history. Capped at 200 rows to
// keep menu-bar payloads responsive on a 1 Hz poll. Older rows live
// in SQLite for audit but are not returned here.
// handlePresenceHTTP serves the live presence snapshot (Tier-1 #3).
func handlePresenceHTTP(w http.ResponseWriter, r *http.Request) {
	globalMu.Lock()
	pt := globalPresence
	globalMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if pt == nil {
		w.Write([]byte(`{"enabled":false}`))
		return
	}
	out := map[string]any{"enabled": true, "host": pt.Host()}
	if r.URL.Query().Get("all") == "1" {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		out["hosts"] = pt.AllSnapshots(ctx)
	} else {
		local := pt.LocalSnapshot()
		out["files"] = local
		out["open_count"] = len(local)
	}
	_ = json.NewEncoder(w).Encode(out)
}

func handleSpoolHTTP(w http.ResponseWriter, r *http.Request) {
	globalMu.Lock()
	spool := globalSpool
	drainer := globalDrainer
	globalMu.Unlock()
	jmnfs.WriteSpoolStatusJSON(w, spool, drainer)
}

// activityOperation is one background task surfaced to the user by /activity.
type activityOperation struct {
	Kind   string `json:"kind"`   // reconcile | drain | prefetch
	Active bool   `json:"active"` // running right now?
	Detail string `json:"detail"` // plain-language, UI-ready
	Files  int    `json:"files,omitempty"`
	Bytes  int64  `json:"bytes,omitempty"`
}

// handleActivityHTTP (roadmap 4.10) aggregates the background operations that
// can make Finder feel sluggish — the metadata reconcile (index rebuild), the
// spool drain (uploading to the backend), and the pin prefetch (warming pinned
// content) — into a single plain-language view. The menu-bar / Manager polls
// this so a slow moment reads as "a known task is in progress", not "broken".
// GET, loopback. Always 200 with a JSON body; absent subsystems are omitted.
func handleActivityHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	globalMu.Lock()
	rc := globalRC
	spool := globalSpool
	drainer := globalDrainer
	pinStore := globalPinStore
	store := globalStore
	globalMu.Unlock()

	var ops []activityOperation
	var working []string

	// 1. Reconcile — the metadata index rebuild (full Redis SCAN).
	if rc != nil {
		op := activityOperation{Kind: "reconcile", Active: rc.IsSyncing()}
		if op.Active {
			// V2.3 U6 (task #37): show real progress — an opaque
			// multi-minute rebuild reads as "stuck" (field report). The
			// total is the previous sync's entry count, hence the ~.
			scanned, estTotal := rc.SyncProgress()
			switch {
			case estTotal > 0 && scanned > 0:
				pct := scanned * 100 / estTotal
				if pct > 99 {
					pct = 99 // estimate — never claim done before completion
				}
				op.Detail = fmt.Sprintf("Rebuilding index… %d / ~%d (%d%%)", scanned, estTotal, pct)
			case scanned > 0:
				op.Detail = fmt.Sprintf("Rebuilding index… %d entries scanned", scanned)
			default:
				op.Detail = "Rebuilding index…"
			}
			op.Files = int(scanned)
			working = append(working, "rebuilding index")
		} else {
			last := rc.LastSyncTime()
			op.Files = rc.LastSyncEntries()
			switch {
			case rc.SyncDeferredReason() != "":
				// G7 (task #80): the slow-link full rebuild was DEFERRED, not
				// failed — IsSyncing() now reports false for a dead attempt,
				// so say what actually happened instead of the eternal
				// "Rebuilding index…" (live 2026-07-01: 3h of it while the
				// push was engaged and healthy the whole time).
				op.Detail = "Index sync deferred — link too slow for a full rebuild; live updates continue via push"
			case last.IsZero():
				op.Detail = "Index not yet built"
			default:
				op.Detail = fmt.Sprintf("Index up to date — %d entries, synced %s ago",
					op.Files, time.Since(last).Round(time.Second))
			}
		}
		// After an offline start, keep saying the list is still loading until
		// the first full sync lands (the replay of the refused reconcile).
		if !op.Active {
			if at := offlineBootAt.Load(); at != 0 {
				hasEntries := true
				if store != nil {
					if has, err := store.HasEntries(); err == nil {
						hasEntries = has
					}
				}
				if d, active := fileListRefreshDetail(time.Unix(0, at), rc.LastSyncTime(), hasEntries, pin.IsOffline()); d != "" {
					op.Detail, op.Active = d, active
					if active {
						working = append(working, "loading file list")
					}
				}
			}
		}
		ops = append(ops, op)
	}

	// 2. Drain — uploading spooled writes to the backend.
	if spool != nil {
		if st, err := jmnfs.BuildSpoolStatus(spool, drainer); err == nil && st.Enabled {
			op := activityOperation{
				Kind:   "drain",
				Active: st.PendingFiles > 0 || st.InProgress > 0,
				Files:  st.PendingFiles,
				Bytes:  st.PendingBytes,
			}
			switch {
			case st.OfflineBufferFull:
				op.Detail = fmt.Sprintf("Offline buffer full — %d copies paused, reconnect to drain", st.StallWaiters)
				working = append(working, "uploads paused (offline)")
			case op.Active:
				op.Detail = fmt.Sprintf("Uploading %d file(s) (%.1f GB) to backend",
					st.PendingFiles, float64(st.PendingBytes)/(1<<30))
				working = append(working, fmt.Sprintf("uploading %d files", st.PendingFiles))
			default:
				op.Detail = "All uploads complete"
			}
			ops = append(ops, op)
		}
	}

	// 3. Prefetch — warming pinned content into the local cache. "Warming"
	// counts files NOT yet Ready and NOT Failed — i.e. both Pending (queued)
	// and Prefetching (actively reading). AggregateStats exposes only Ready /
	// Pending / Failed counts, so the in-flight Prefetching set is the
	// remainder: Total − Ready − Failed (NOT just PendingFiles, which misses
	// the file the worker is actively reading — caught in live test 2026-06-17).
	if pinStore != nil {
		if agg, err := pinStore.AggregateStats(); err == nil && agg.TotalFiles > 0 {
			warming := agg.TotalFiles - agg.ReadyFiles - agg.FailedFiles
			if warming < 0 {
				warming = 0
			}
			op := activityOperation{Kind: "prefetch", Active: warming > 0, Files: warming, Bytes: agg.CachedBytes}
			if op.Active {
				pct := 0.0
				if agg.TotalBytes > 0 {
					pct = 100 * float64(agg.CachedBytes) / float64(agg.TotalBytes)
				}
				op.Detail = fmt.Sprintf("Warming %d pinned file(s) — %.0f%% cached", warming, pct)
				working = append(working, fmt.Sprintf("warming %d pinned files", warming))
			} else {
				op.Detail = fmt.Sprintf("%d pinned file(s) cached", agg.ReadyFiles)
			}
			ops = append(ops, op)
		}
	}

	busy := len(working) > 0
	summary := "Idle — no background work"
	if busy {
		summary = "Working — " + strings.Join(working, "; ")
	}
	data, _ := json.Marshal(map[string]any{
		"busy":       busy,
		"summary":    summary,
		"operations": ops,
	})
	w.Write(data)
}

func spoolRecoverError(w http.ResponseWriter, code int, err error) {
	w.WriteHeader(code)
	data, _ := json.Marshal(map[string]any{"ok": false, "error": err.Error()})
	w.Write(data)
}

// handleSpoolRecoverHTTP is the operator-facing recovery action behind the
// LB-5 stuck-spool UI affordance. Mutations require POST with X-JM-Control.
//
//	POST /spool-recover?action=retry-failed
//	    ResetForRetry every `failed` row whose spool file still exists on
//	    disk (state→ready, fresh attempt budget) and wake the drainer.
//	    Rows with no surviving data are skipped — never deletes user bytes.
//
//	POST /spool-recover?action=save-kept
//	    Move every save that cannot be uploaded to a folder in the user's home
//	    (SpoolStore.TakeOutKept) and end its entry. It never deletes a save.
//
//	GET /spool-recover?action=clear-failed
//	    List the failed saves with their true sizes. Changes nothing.
//
//	POST /spool-recover?action=clear-failed&confirm=true&list_id=ID
//	    DELETE the listed saves. ID is the list_id of the GET; with any other
//	    list nothing is deleted and the answer is 409.
//
//	POST /spool-recover?action=clear-stalled
//	    Force-finalize stalled `writing` entries NOW via the Phase-1
//	    escalation helper (leaked handles zeroed, fsync + SHA +
//	    mark-ready) so their bytes drain like any normal finalize.
//
// Responses:
//
//	200 {"ok":true,"action":"retry-failed","recovered":N}
//	400 {"ok":false,"error":"…"}   — missing/unknown action
//	409 {"ok":false,"error":"…"}   — the list changed, or save-kept runs already
//	500 {"ok":false,"error":"…"}   — SQL or file failure
//	503 {"ok":false,"error":"…"}   — spool not enabled / not wired
func handleSpoolRecoverHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("action") == "clear-failed" && r.URL.Query().Get("confirm") != "true" {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "GET or POST only", http.StatusMethodNotAllowed)
			return
		}
	} else if !requireLocalControlMutation(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	globalMu.Lock()
	spool := globalSpool
	globalMu.Unlock()
	if spool == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"ok":false,"error":"spool not enabled"}`)
		return
	}
	switch action := r.URL.Query().Get("action"); action {
	case "retry-failed":
		n, err := spool.RetryFailed()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
			return
		}
		saves, err := spool.FailedSaves()
		if err != nil {
			spoolRecoverError(w, http.StatusInternalServerError, err)
			return
		}
		kept := 0
		for _, f := range saves {
			if f.Kind == jmnfs.FailedKept {
				kept++
			}
		}
		jmlog.Info("spool-recover: retry-failed", "requeued", n, "cannot_upload", kept)
		fmt.Fprintf(w, `{"ok":true,"action":"retry-failed","recovered":%d,"cannot_upload":%d}`, n, kept)
	case "save-kept":
		home, err := os.UserHomeDir()
		if err != nil {
			spoolRecoverError(w, http.StatusInternalServerError, err)
			return
		}
		globalMu.Lock()
		volume := globalVolumeName
		if globalWantMountPoint != "" { // the name of the folder in /Volumes
			volume = filepath.Base(globalWantMountPoint)
		}
		globalMu.Unlock()
		// On another disk this copies, which can take long. It goes on when the
		// caller stops waiting.
		res, err := spool.TakeOutKept(home, volume, time.Now())
		if err != nil {
			code := http.StatusInternalServerError
			if errors.Is(err, jmnfs.ErrTakeoutRuns) {
				code = http.StatusConflict
			}
			spoolRecoverError(w, code, err)
			return
		}
		jmlog.Info("spool-recover: save-kept", "saved", len(res.Saved), "left", len(res.Left), "folder", res.Folder)
		data, _ := json.Marshal(struct {
			OK     bool   `json:"ok"`
			Action string `json:"action"`
			jmnfs.KeptResult
		}{true, "save-kept", res})
		w.Write(data)
	case "clear-stalled":
		n := spool.RecoverStalled()
		jmlog.Info("spool-recover: clear-stalled", "finalized", n)
		fmt.Fprintf(w, `{"ok":true,"action":"clear-stalled","recovered":%d}`, n)
	case "clear-failed":
		// DESTRUCTIVE with confirm=true. Without it, only the list (FailedSaves).
		if r.URL.Query().Get("confirm") == "true" {
			deleted, bytes, err := spool.DiscardFailed(r.URL.Query().Get("list_id"))
			if errors.Is(err, jmnfs.ErrFailedListChanged) || errors.Is(err, jmnfs.ErrTakeoutRuns) {
				spoolRecoverError(w, http.StatusConflict, err)
				return
			} else if err != nil {
				spoolRecoverError(w, http.StatusInternalServerError, err)
				return
			}
			jmlog.Warn("spool-recover: clear-failed confirmed", "cleared", deleted, "bytes", bytes)
			fmt.Fprintf(w, `{"ok":true,"action":"clear-failed","preview":false,"cleared":%d,"freed_bytes":%d}`, deleted, bytes)
			return
		}
		saves, err := spool.FailedSaves()
		if err != nil {
			spoolRecoverError(w, http.StatusInternalServerError, err)
			return
		}
		data, _ := json.Marshal(map[string]any{
			"ok": true, "action": "clear-failed", "preview": true,
			"list_id": jmnfs.FailedListID(saves), "items": saves,
			"note": "nothing was changed; items of the kinds retry and kept are the only copy of a save",
		})
		w.Write(data)
	default:
		w.WriteHeader(http.StatusBadRequest)
		msg := fmt.Sprintf("unknown action %q (want retry-failed | save-kept | clear-stalled | clear-failed)", action)
		fmt.Fprintf(w, `{"ok":false,"error":%q}`, msg)
	}
}

// handleVerifyPinsHTTP re-enqueues every pinned-Ready file for prefetch.
// Use this when you suspect cache eviction has hollowed out files that
// the pin store still claims are Ready (which is exactly what happens
// when --cache-size < total pinned bytes). Idempotent — running it on a
// fully-cached set is fast (kernel-cache reads, no S3).
func handleVerifyPinsHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if globalPrefetcher == nil {
		w.WriteHeader(503)
		fmt.Fprint(w, `{"ok":false,"error":"prefetcher not running"}`)
		return
	}
	report, err := globalPrefetcher.VerifyAndRepair(r.Context())
	if err != nil {
		w.WriteHeader(500)
		fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
		return
	}
	jmlog.Info("pin coverage verify",
		"total_pinned", report.TotalPinned,
		"reenqueued", report.Reenqueued,
		"queue_overflow", report.QueueOverflow,
		"bytes_gb", fmt.Sprintf("%.1f", float64(report.Bytes)/(1<<30)))
	data, _ := json.Marshal(map[string]any{
		"ok":             true,
		"total_pinned":   report.TotalPinned,
		"reenqueued":     report.Reenqueued,
		"queue_overflow": report.QueueOverflow,
		"bytes_gb":       float64(report.Bytes) / (1 << 30),
		"note":           report.Note,
	})
	w.Write(data)
}

// handleReclaimHTTP triggers tmutil thinlocalsnapshots / 0 4 — frees Time
// Machine local snapshots and other purgeable space so JuiceFS can use it
// for cache. POST with X-JM-Control; no body. Returns JSON with bytes freed.
// The legacy rescue endpoint cannot bypass the controller's lifecycle and
// verifier barriers. Stop Mount is the supported retained-operation path.
func handleForceEjectHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	fmt.Fprint(w, `{"ok":false,"error":"Use Stop Mount to retire the owned mount safely; force eject is unavailable"}`)
}

// mountNowDeps are the side-effecting pieces of handleMountNowHTTP,
// swappable so the handler's decision logic is unit-testable without a
// live server or exec'ing mount(8) (same extract-the-handler discipline
// as nfs.WriteSpoolStatusJSON). Production values are the real functions.
var mountNowDeps = struct {
	isMounted func(string) bool
	mount     func(serverAddr, exportPath, mountPoint string) error
	server    func() (addr, exportPath string, running bool)
}{
	isMounted: currentOwnedNFSMount,
	mount:     mountNFSWithPrompt,
	server: func() (string, string, bool) {
		globalMu.Lock()
		srv := globalServer
		globalMu.Unlock()
		if srv == nil {
			return "", "", false
		}
		return srv.Addr(), srv.ExportPath(), true
	},
}

// handleMountNowHTTP re-runs the user-visible NFS mount (LB-2 "Mount
// Now"). POST with X-JM-Control. Idempotent: when the volume is
// already mounted it reports success without touching anything.
//
//	POST /mount-now                   → mount the configured mount point
//	POST /mount-now?path=/Volumes/x   → must match configured mount point
//
// Responses:
//
//	200 {"ok":true,"mount_point":"…","already_mounted":true|false}
//	400 {"ok":false,"error":"no mount point configured"}
//	500 {"ok":false,"mount_point":"…","error":"…"}  — mount attempt failed
//	503 {"ok":false,"error":"server not running"}
//
// May block while macOS shows the admin-password prompt (the AppleScript
// tier inside mountNFSWithPrompt) — callers should allow a generous
// timeout, like the Swift force-eject caller does.
//
// Single-flight (Phase 3 review follow-up): mountNFSWithPrompt can sit on
// the admin-password prompt for minutes; a second /mount-now arriving in
// that window must NOT stack a second prompt (or race the first mount).
// The Swift Mount Now button has its own in-flight guard, but the control
// plane is reachable by curl/scripts/a second client, so the server
// enforces it too: concurrent calls get 409 {"mount already in flight"}.
var mountNowInFlight atomic.Bool

func handleMountNowHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if !mountNowInFlight.CompareAndSwap(false, true) {
		w.WriteHeader(http.StatusConflict)
		fmt.Fprint(w, `{"ok":false,"error":"mount already in flight"}`)
		return
	}
	defer mountNowInFlight.Store(false)
	globalMu.Lock()
	flights := globalMountFlights
	mp := r.URL.Query().Get("path")
	configured := globalWantMountPoint
	if mp == "" {
		mp = configured
	}
	if mp == "" {
		mp = globalMountPath
	}
	globalMu.Unlock()
	if mp != configured {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"ok":false,"error":"mount path differs from configured volume"}`)
		return
	}
	if !flights.begin() {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"ok":false,"error":"NFS mount is stopping"}`)
		return
	}
	defer flights.end()

	addr, exportPath, running := mountNowDeps.server()
	if !running {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"ok":false,"error":"server not running"}`)
		return
	}
	if !validNFSExportPath(exportPath) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"ok":false,"error":"server export path unavailable"}`)
		return
	}
	if mp == "" {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"ok":false,"error":"no mount point configured"}`)
		return
	}
	if mountNowDeps.isMounted(mp) {
		recordAndConfirmNFSMount(mp)
		fmt.Fprintf(w, `{"ok":true,"mount_point":%q,"already_mounted":true}`, mp)
		return
	}
	jmlog.Info("mount-now: mounting", "mount_point", mp)
	if err := mountNowDeps.mount(addr, exportPath, mp); err != nil {
		// Lost a race with a concurrent mount (auto-remount, a second
		// click): if the volume IS mounted now, that's still success.
		if mountNowDeps.isMounted(mp) {
			recordAndConfirmNFSMount(mp)
			fmt.Fprintf(w, `{"ok":true,"mount_point":%q,"already_mounted":true}`, mp)
			return
		}
		jmlog.Warn("mount-now: mount failed", "mount_point", mp, "error", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintf(w, `{"ok":false,"mount_point":%q,"error":%q}`, mp, err.Error())
		return
	}
	recordAndConfirmNFSMount(mp)
	jmlog.Info("mount-now: mounted", "mount_point", mp)
	fmt.Fprintf(w, `{"ok":true,"mount_point":%q,"already_mounted":false}`, mp)
}

// stopInProgress gates the /stop handler's teardown goroutine.
// Concurrent /stop POSTs within the 100 ms flush-grace would otherwise
// each spawn their own teardown goroutine. stopServerLocked is already
// serialized by globalLifecycleMu, but spawning an extra
// goroutine just to nil-then-no-op is wasteful and pollutes the
// goroutine count the iter-11 watchdog watches. CAS gates the spawn
// at the handler level.
//
// Reset by NFSServerStart so the NEXT Start+Stop cycle works. A
// process-wide sync.Once would be permanently "spent" after the first
// /stop and silently break subsequent /stops after a Start.
var stopInProgress atomic.Bool
var stopHTTPFlights sync.WaitGroup

// handleStopHTTP triggers the soft-stop sequence (stopServerLocked).
// Returns immediately with {"ok": true, "stopping": true} so the
// response is flushed BEFORE the metrics server tears itself down —
// otherwise the active HTTP connection would be killed mid-write by
// metricsSrv.Stop() and the client wouldn't see the response.
//
// Restricted to POST: this is a destructive operation, the listener
// is localhost-only but HTTP convention is to use POST for state-
// changing requests. GET callers get 405 with an Allow: POST header.
//
// The response acknowledges a stop request, not completed teardown. Only
// one attempt runs at a time; if a drainer deadline leaves the metrics
// listener alive, a later POST can retry after the blocked work finishes.
//
// Does NOT unmount FUSE/NFS — Stop/Start should not require admin
// re-prompt. For a full teardown use /force-eject after /stop, or
// add /shutdown in a future iteration if there's demand.
//
// KNOWN LIMITATION: the 100 ms grace before tearing down the metrics
// listener is a heuristic. Under sustained NFS I/O load (exactly the
// condition the tier-1.2 wedge harness creates) the loopback TCP send
// buffer might not drain in 100 ms, and a slow client may see a
// connection reset instead of the JSON body. The fix would be to
// Hijack() the connection and write+close before sleeping — overkill
// for v1; revisit if the wedge harness sees flaky empty-body results.
func handleStopHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	var stopRevision uint64
	globalLifecycleMu.Lock()
	admitted := stopInProgress.CompareAndSwap(false, true)
	if admitted {
		var err error
		stopRevision, err = stopServingDesired()
		if err != nil {
			stopInProgress.Store(false)
			globalLifecycleMu.Unlock()
			http.Error(w, "desired stop unavailable", http.StatusServiceUnavailable)
			return
		}
	} else if servingProcessMode.Load() {
		servingDesiredMu.Lock()
		state, err := readServingDesired()
		servingDesiredMu.Unlock()
		if err != nil || state.Desired != "stopped" {
			globalLifecycleMu.Unlock()
			http.Error(w, "desired stop unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	globalLifecycleMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"ok":true,"stopping":true}`)
	// Flush the response onto the socket before triggering teardown.
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	jmlog.Info("handleStopHTTP: soft-stop requested via HTTP", "remote", r.RemoteAddr)
	if admitted {
		stopHTTPFlights.Add(1)
		go func() {
			defer stopHTTPFlights.Done()
			// Tiny grace so the kernel actually writes the queued bytes
			// to the client before we yank the listener out from under
			// it. See KNOWN LIMITATION in the doc comment.
			time.Sleep(100 * time.Millisecond)
			globalLifecycleMu.Lock()
			if !servingProcessMode.Load() || stoppedServingRevision(stopRevision) {
				if !stopServerSerialized() {
					stopInProgress.Store(false)
				}
			} else {
				stopInProgress.Store(false)
			}
			globalLifecycleMu.Unlock()
		}()
	}
}

func handleReclaimHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	freed, snapshots, source, err := health.ReclaimPurgeableSpace(health.ReclaimExplicitUserAction, "/", 0)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(500)
		fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
		return
	}
	fmt.Fprintf(w, `{"ok":true,"freed_bytes":%d,"freed_gb":%.2f,"snapshots_thinned":%d,"source":%q}`,
		freed, float64(freed)/(1<<30), snapshots, source)
}

// cacheClearInProgress gates concurrent /cache-clear POSTs. Without
// it, two simultaneous calls would each walk the chunks tree and
// each spawn a VerifyAndRepair goroutine — double-marking every
// pinned file Pending, which doubles the re-download bandwidth on
// the next prefetcher pass. atomic.Bool matches the /stop pattern.
var cacheClearInProgress atomic.Bool

// handleCacheClearHTTP — POST /cache-clear[?keep-pinned=true]
//
// Walks the JuiceFS chunk cache (~/.juicefs/cache/{uuid}/raw/chunks/)
// and removes every chunk file. Reports bytes freed and files removed.
// Returns 405 on non-POST.
//
// SAFETY: chunks are immutable content-addressed blobs. Removing one
// while JuiceFS has an open fd to it is benign (Unix fd semantics —
// the fd keeps the inode alive until close). New chunk requests after
// the rm will miss and refetch from MinIO. Worst case is a brief
// cache-miss spike on next access, no data loss.
//
// keep-pinned=true: after clearing, issue an internal verify-pins so
// pinned content immediately starts re-downloading. Pinned files are
// chunk-cached too, so without this they would be evicted along with
// everything else — defeating the pinned-for-offline contract until
// the next user action.
func handleCacheClearHTTP(w http.ResponseWriter, r *http.Request) {
	if !requireLocalControlMutation(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")

	if !cacheClearInProgress.CompareAndSwap(false, true) {
		w.WriteHeader(http.StatusConflict)
		fmt.Fprint(w, `{"ok":false,"error":"cache-clear already in progress"}`)
		return
	}
	defer cacheClearInProgress.Store(false)

	keepPinned := r.URL.Query().Get("keep-pinned") == "true"

	privatePaths, isolated, err := appisolation.ResolvePaths()
	if err != nil {
		w.WriteHeader(500)
		fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
		return
	}
	cacheBase := privatePaths.CacheBase
	if !isolated {
		home, homeErr := os.UserHomeDir()
		if homeErr != nil {
			w.WriteHeader(500)
			fmt.Fprintf(w, `{"ok":false,"error":%q}`, homeErr.Error())
			return
		}
		cacheBase = filepath.Join(home, ".juicefs", "cache")
	}
	if isolated {
		if err := filepath.WalkDir(cacheBase, func(_ string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.Type()&os.ModeSymlink != 0 {
				return errors.New("private cache contains a symlink")
			}
			return nil
		}); err != nil {
			w.WriteHeader(500)
			fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
			return
		}
	}

	// Walk every UUID's chunks dir under cacheBase. There's usually one
	// UUID per JuiceFS volume; supporting many is robust against future
	// multi-volume setups.
	var bytesFreed int64
	var filesRemoved int64
	entries, err := os.ReadDir(cacheBase)
	if err != nil {
		w.WriteHeader(500)
		fmt.Fprintf(w, `{"ok":false,"error":%q}`, err.Error())
		return
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		chunksDir := filepath.Join(cacheBase, e.Name(), "raw", "chunks")
		// If the chunks dir doesn't exist (no JuiceFS writes yet, or
		// alternate layout), filepath.Walk returns an error at the
		// top level. ENOENT is benign; anything else is a real
		// problem and needs to be visible.
		walkErr := filepath.Walk(chunksDir, func(p string, info os.FileInfo, walkErr error) error {
			if walkErr != nil {
				// Per-entry error (e.g. file deleted under us) — skip
				// the entry but keep walking the rest of the tree.
				return nil
			}
			if info.IsDir() {
				return nil
			}
			sz := info.Size()
			if rmErr := os.Remove(p); rmErr == nil {
				bytesFreed += sz
				filesRemoved++
			} else if !os.IsNotExist(rmErr) {
				// EPERM/EACCES on a chunk would otherwise be invisible.
				jmlog.Warn("cache-clear: failed to remove chunk",
					"path", p, "error", rmErr.Error())
			}
			return nil
		})
		if walkErr != nil && !os.IsNotExist(walkErr) {
			jmlog.Warn("cache-clear: walk failed for chunks dir",
				"dir", chunksDir, "error", walkErr.Error())
		}
	}

	jmlog.Info("handleCacheClearHTTP: cleared JuiceFS chunk cache",
		"files_removed", filesRemoved,
		"bytes_freed", bytesFreed,
		"keep_pinned", keepPinned,
		"remote", r.RemoteAddr)

	// Capture the owner once. Admission and the final store update are joined
	// with that owner even if a new server generation is published later.
	reverify := false
	if keepPinned {
		globalMu.Lock()
		pf := globalPrefetcher
		globalMu.Unlock()
		reverify = schedulePinReverify(pf)
	}

	fmt.Fprintf(w, `{"ok":true,"files_removed":%d,"bytes_freed":%d,"bytes_freed_gb":%.2f,"keep_pinned":%t,"pin_reverify_triggered":%t}`,
		filesRemoved, bytesFreed, float64(bytesFreed)/(1<<30), keepPinned, reverify)
}

// schedulePinReverify owns the captured prefetcher through its final store
// update. The returned verdict describes admission, not eventual repair.
func schedulePinReverify(pf *pin.Prefetcher) bool {
	if pf == nil {
		return false
	}
	return schedulePinReverifyWith(pf, func(ctx context.Context) error {
		_, err := pf.VerifyAndRepair(ctx)
		return err
	})
}

func schedulePinReverifyWith(pf *pin.Prefetcher, verify func(context.Context) error) bool {
	if pf == nil {
		return false
	}
	return pf.TryGo(func() {
		ctx, cancel := context.WithTimeout(pf.Context(), 30*time.Second)
		defer cancel()
		if ctx.Err() != nil {
			return
		}
		if err := verify(ctx); err != nil {
			jmlog.Warn("cache-clear keep-pinned: verify-pins failed", "error", err.Error())
		}
	})
}

func handleOfflineHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	// If `on` is present, treat as a user-intent toggle (existing
	// behavior — preserved for callers like the Swift offline switch).
	// If absent, return the full OfflineState snapshot — gives the UI
	// the data it needs to render auto-vs-user distinction and the
	// human-readable reason without a second round trip.
	if on := r.URL.Query().Get("on"); on != "" {
		if !requireLocalControlMutation(w, r) {
			return
		}
		var v C.int
		if on == "on" || on == "true" || on == "1" {
			v = 1
		}
		cstr := NFSServerSetOffline(v)
		defer NFSServerFreeString(cstr)
		w.Write([]byte(C.GoString(cstr)))
		return
	}
	_ = json.NewEncoder(w).Encode(pin.State())
}

// offlineStartReason is the human-readable reason surfaced (via pin.SetAutoOffline
// → pin.State().Reason and the "started_offline:" start result) when the app
// boots with the metadata backend unreachable (R-4). The UI shows it in the
// "Started offline — showing cached state" banner. Batch-3 review #8: this is
// now only the R-4 DEFAULT for startOfflineReason — the U2 (slow backend) and
// U3 (persisted user intent) offline starts carry their own per-cause reason.
const offlineStartReason = "Started offline — backend unreachable at launch"

// backendReachableQuick does a single cheap TCP dial to the metadata host so
// startup can decide up front whether to take the normal (online) path or the
// start-while-offline path (R-4). It MUST be cheap and short — it gates startup
// latency. Returns true (assume reachable, fall through to the normal connect)
// when the URL can't be parsed, so a parse quirk never forces a spurious
// offline start.
// backendReachableRTT is the boot reachability probe plus the dial RTT it
// was previously performing-and-discarding (V2.3 U2/K2). The RTT seeds
// netprofile (so class-gated behavior is correct from the first moment) and
// lets the boot path treat a reachable-but-terrible link as effectively
// down. rtt is 0 when the address can't be parsed (optimistic-up).
//
// Review fix (MED): DNS resolution happens OUTSIDE the timed window — a cold
// resolver / MagicDNS lookup at wake could otherwise push a healthy link
// past the defer threshold and seed netprofile with an inflated first
// sample. Only the TCP connect against the resolved address is timed.
// bootBackendRTT is the boot probe the start path calls. A variable so the
// boot-level acceptance test can script slow and lost samples.
var bootBackendRTT = backendReachableRTT

func backendReachableRTT(redisURL string, timeout time.Duration) (up bool, rtt time.Duration) {
	addr, _, err := metadata.ParseRedisURL(redisURL)
	if err != nil || addr == "" {
		return true, 0
	}
	resolved, rerr := net.ResolveTCPAddr("tcp", addr)
	if rerr != nil {
		// Resolution failure = unreachable for boot purposes (same signal a
		// dial would return, just without burning the timeout on it).
		return false, 0
	}
	t0 := time.Now()
	conn, derr := net.DialTimeout("tcp", resolved.String(), timeout)
	if derr != nil {
		return false, 0
	}
	rtt = time.Since(t0)
	_ = conn.Close()
	netprofile.Default().ObserveRTT(rtt)
	return true, rtt
}

// connectRedisWithRetry wraps metadata.NewRedisClient with exponential
// backoff. Returns the connected client, or the LAST error if all attempts
// fail. The first attempt happens immediately; subsequent attempts wait
// 2^(attempt-1) seconds.
//
// We intentionally cap the number of attempts rather than retrying forever:
// if the user's NAS is genuinely unreachable, they should see the failure
// quickly enough to act on it (move closer, fix network, plug back in)
// rather than stare at a frozen popover.
func connectRedisWithRetry(redisURL string, store *metadata.Store, maxAttempts int) (*metadata.RedisClient, error) {
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		rc, err := metadata.NewRedisClient(redisURL, store)
		if err == nil {
			if attempt > 1 {
				jmlog.Info("redis connect recovered",
					"attempt", attempt, "max_attempts", maxAttempts)
			}
			return rc, nil
		}
		lastErr = err
		if attempt >= maxAttempts {
			break
		}
		backoff := time.Duration(1<<uint(attempt-1)) * time.Second // 1, 2, 4, 8, 16
		jmlog.Warn("redis connect failed, retrying",
			"attempt", attempt,
			"max_attempts", maxAttempts,
			"backoff_sec", int(backoff.Seconds()),
			"error", err.Error())
		time.Sleep(backoff)
	}
	return nil, fmt.Errorf("after %d attempts: %w", maxAttempts, lastErr)
}

type bootRedisConnectFunc func(string, *metadata.Store, int) (*metadata.RedisClient, error)
type bootRedisDeferredFunc func(string, *metadata.Store) (*metadata.RedisClient, error)

// redisClientForBoot enforces the serve-local-first boot decision. Once the
// bounded reachability probe has classified a backend as unavailable or too
// slow, or persisted user-offline intent is valid, startup must not repeat
// network work through the connected Redis constructor. This policy is
// independent of backendUp used by physical FUSE activation. A deferred client
// has the same background recovery path but performs no constructor I/O while
// the local mirror and control plane are published.
//
// For an online boot, preserve the established retry
// budget. If those protocol-level attempts still fail, return a deferred client
// plus the original connect error so the caller can explain the mode change.
func redisClientForBoot(redisURL string, store *metadata.Store, backendUp, userOffline bool, maxAttempts int) (*metadata.RedisClient, error) {
	return redisClientForBootWith(redisURL, store, backendUp, userOffline, maxAttempts,
		connectRedisWithRetry, metadata.NewRedisClientDeferred)
}

func redisClientForBootWith(
	redisURL string,
	store *metadata.Store,
	backendUp bool,
	userOffline bool,
	maxAttempts int,
	connect bootRedisConnectFunc,
	deferred bootRedisDeferredFunc,
) (*metadata.RedisClient, error) {
	if !backendUp || userOffline {
		return deferred(redisURL, store)
	}
	rc, connectErr := connect(redisURL, store, maxAttempts)
	if connectErr == nil {
		return rc, nil
	}
	drc, deferredErr := deferred(redisURL, store)
	if deferredErr != nil {
		return nil, fmt.Errorf("connect failed: %v; deferred client: %w", connectErr, deferredErr)
	}
	return drc, connectErr
}

// ----------------------------------------------------------------------------
// A2 — Post-mount self-test
// ----------------------------------------------------------------------------
//
// A 10 MB read measured against the live mount, intended to catch the
// "everything is up and we're handing out reads but they're abysmally slow"
// failure mode. Runs once automatically after start (post initial sync) and
// is rerunnable via POST /self-test. GET /self-test returns the cached
// result. Swift overlays a non-green icon dot whenever the result is yellow
// or red so the user sees the alert without opening the popover.

// SelfTestResult is the JSON shape served at /self-test and consumed by Swift.
type SelfTestResult struct {
	ElapsedMs int64   `json:"elapsed_ms"`
	BytesRead int64   `json:"bytes_read"`
	MBPerSec  float64 `json:"mb_per_sec"`
	Status    string  `json:"status"` // green|yellow|red|error|deferred|constrained
	Hint      string  `json:"hint"`
	RanAt     string  `json:"ran_at"` // RFC3339; empty until first run
	Target    string  `json:"target"` // path that was read; "" on error

	// Write probe: a 4 KiB create-write-fsync-delete cycle through the
	// user-visible NFS mount path. If a write through NFS fails (as
	// happened during the 2026-05-16 incident: backend issues left
	// directories with stale handles that rejected writes), surfacing
	// it in self-test means Swift can show a degraded status icon and
	// the user notices BEFORE they try to copy a real project file
	// and have it fail silently.
	WriteOK   bool   `json:"write_ok"`
	WriteMs   int64  `json:"write_ms"`
	WriteHint string `json:"write_hint,omitempty"`

	// B.6 (2026-05-17): first-byte read latency in milliseconds.
	// Distinct signal from MBPerSec — measures round-trip latency
	// (FUSE → JuiceFS → metadata Redis → chunk fetch starts), not
	// sustained throughput. High RTT + high MB/s = bursty cache hits
	// after a slow first hop; low RTT + low MB/s = uniformly slow
	// backend. UI surfaces both because each signal points at a
	// different remediation.
	FirstByteMs int64 `json:"first_byte_ms,omitempty"`
}

var (
	selfTestMu   sync.Mutex
	selfTestLast SelfTestResult
)

const (
	// LAN-sized probe: large enough to traverse multiple JuiceFS blocks and
	// exercise sustained read throughput.
	selfTestLANSize = 10 * 1024 * 1024
	// Manual constrained-link probes must remain small enough not to monopolize
	// the very connection they are measuring. Automatic probes are deferred
	// entirely on these classes; these sizes apply only after an explicit POST.
	selfTestSlowSize    = 2 * 1024 * 1024
	selfTestMeteredSize = 512 * 1024
)

func selfTestSizeForClass(class netprofile.LinkClass) int64 {
	switch class {
	case netprofile.ClassMetered:
		return selfTestMeteredSize
	case netprofile.ClassSlow:
		return selfTestSlowSize
	default:
		return selfTestLANSize
	}
}

// runSelfTest performs an adaptive read probe when force is true. Automatic
// startup calls always return a zero-I/O deferred result: the link classifier
// is passive and may not have a sample ten seconds after launch, so using its
// bootstrap class to authorize synthetic traffic would be unsafe on cellular.
// Explicit runs pick a target file from the SQLite metadata store if one is
// large enough, otherwise write a class-sized temp file, read it back, and
// clean up. The probe routes the read through the
// FUSE mount path (`~/.juicemount/fuse-internal/...`) rather than the NFS
// loopback (`/Volumes/zpool/...`) to avoid an in-process deadlock:
//
//   - The NFS path goes kernel-NFS-client → our jmlibnfs server → handler.
//   - The handler reads the same `metadata.Store` that the initial `SyncOnce`
//     holds `writeMu` on for ~seconds during its `BulkInsert` + `RebuildFTS`.
//   - If Swift is synchronously waiting on `/self-test` (via the menu-bar
//     poller) and the read parks behind `writeMu`, the menu-bar hangs.
//
// FUSE-direct bypasses all of that. JuiceFS still backs the read, the cache
// reader still serves cached blocks, but the path is local-process kernel
// FUSE — no loopback through our own RPC machinery.
//
// Also bounded with a wall-clock deadline so a slow FUSE / dead JuiceFS
// daemon can't wedge the probe goroutine indefinitely.
func runSelfTest(force bool) SelfTestResult {
	globalMu.Lock()
	mountPath := globalMountPath
	fusePath := globalFUSEPath
	store := globalStore
	globalMu.Unlock()

	now := time.Now().UTC().Format(time.RFC3339)
	class := netprofile.Default().Class()
	if !force {
		return SelfTestResult{
			Status: "deferred",
			Hint: fmt.Sprintf(
				"Automatic throughput probe deferred to protect navigation. Click rerun for a bounded %d KiB test (current link: %s).",
				selfTestSizeForClass(class)/1024, class),
			RanAt: now,
		}
	}
	if testguard.RefuseFUSEContentReads() {
		return SelfTestResult{
			Status: "deferred",
			Hint:   "Throughput probe disabled by the bounded cellular acceptance guard.",
			RanAt:  now,
		}
	}
	if fusePath == "" {
		return SelfTestResult{
			Status: "error",
			Hint:   "self-test skipped: FUSE mount not active",
			RanAt:  now,
		}
	}

	// Overall deadline: 30 s. Even a slow backend should finish a 10 MiB
	// FUSE read inside this window; if not, the mount is unhealthy and the
	// probe correctly reports an error rather than hanging forever.
	probeDeadline := time.Now().Add(30 * time.Second)
	probeSize := selfTestSizeForClass(class)

	target, cleanup, err := pickSelfTestTarget(store, mountPath, fusePath, probeSize, probeDeadline)
	if err != nil {
		return SelfTestResult{
			Status: "error",
			Hint:   "self-test could not pick target: " + err.Error(),
			RanAt:  now,
		}
	}
	if cleanup != nil {
		defer cleanup()
	}

	// Open with deadline guarded by a goroutine + select. A bare os.Open on
	// a wedged FUSE path can hang in kernel forever.
	type openResult struct {
		f   *os.File
		err error
	}
	openCh := make(chan openResult, 1)
	go func() {
		f, err := os.Open(target)
		openCh <- openResult{f, err}
	}()
	var f *os.File
	select {
	case res := <-openCh:
		if res.err != nil {
			return SelfTestResult{
				Status: "error",
				Hint:   "self-test open failed: " + res.err.Error(),
				RanAt:  now,
				Target: target,
			}
		}
		f = res.f
	case <-time.After(time.Until(probeDeadline)):
		return SelfTestResult{
			Status: "error",
			Hint:   "self-test open timed out (FUSE/JuiceFS unresponsive)",
			RanAt:  now,
			Target: target,
		}
	}
	defer f.Close()

	// B.6: time the FIRST chunk separately. Captures round-trip
	// latency (how long until any byte comes back) — different
	// signal from sustained throughput. The overall MB/s
	// measurement still covers the full read including the first
	// chunk, so the two metrics agree at the integral level even
	// though FirstByteMs is reported separately.
	buf := make([]byte, 256*1024) // 256 KiB read chunks; cheaper than one 10 MB alloc
	var total int64
	var firstByteMs int64
	start := time.Now()
	firstN, firstErr := f.Read(buf)
	firstByteMs = time.Since(start).Milliseconds()
	if firstN > 0 {
		total += int64(firstN)
	}
	if firstErr != nil && firstErr != io.EOF {
		return SelfTestResult{
			ElapsedMs:   time.Since(start).Milliseconds(),
			BytesRead:   total,
			Status:      "error",
			Hint:        "self-test read failed: " + firstErr.Error(),
			RanAt:       now,
			Target:      target,
			FirstByteMs: firstByteMs,
		}
	}
	// If the first read already hit EOF (regular files can return data
	// AND io.EOF in one call), don't re-enter the loop — it would
	// spin returning (0, EOF) every iteration until probeDeadline,
	// turning a tiny file into a 30s false-timeout.
	for firstErr != io.EOF && total < probeSize {
		if time.Now().After(probeDeadline) {
			return SelfTestResult{
				ElapsedMs:   time.Since(start).Milliseconds(),
				BytesRead:   total,
				Status:      "error",
				Hint:        "self-test read exceeded 30 s wall-clock deadline",
				RanAt:       now,
				Target:      target,
				FirstByteMs: firstByteMs,
			}
		}
		n, readErr := f.Read(buf)
		if n > 0 {
			total += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return SelfTestResult{
				ElapsedMs: time.Since(start).Milliseconds(),
				BytesRead: total,
				Status:    "error",
				Hint:      "self-test read failed: " + readErr.Error(),
				RanAt:     now,
				Target:    target,
			}
		}
	}
	elapsed := time.Since(start)

	mbps := 0.0
	if elapsed > 0 {
		mbps = (float64(total) / (1024 * 1024)) / elapsed.Seconds()
	}
	status, hint := classifySelfTestForClass(mbps, class)

	// Write probe: exercise the user-facing write path (NFS → handler →
	// FUSE → JuiceFS → MinIO/Redis). Failures here are the 2026-05-16
	// incident class: read paths can look fine while writes silently
	// fail. If the write probe fails on an otherwise-green read, we
	// downgrade overall status to "yellow" so Swift surfaces the
	// degraded state.
	writeOK, writeMs, writeHint := runWriteProbe(mountPath, 5*time.Second)
	if !writeOK {
		if status == "green" || status == "yellow" {
			status = "yellow"
			hint = "read OK; WRITE failed: " + writeHint
		}
	}

	return SelfTestResult{
		ElapsedMs:   elapsed.Milliseconds(),
		BytesRead:   total,
		MBPerSec:    mbps,
		Status:      status,
		Hint:        hint,
		RanAt:       now,
		Target:      target,
		WriteOK:     writeOK,
		WriteMs:     writeMs,
		WriteHint:   writeHint,
		FirstByteMs: firstByteMs,
	}
}

// runWriteProbe creates a 4 KiB sentinel under the user-visible mount path,
// writes it, fsyncs, and deletes it. The mutation runs in short-lived helper
// processes rather than a Go goroutine: a macOS NFS open can park in the
// kernel until macFUSE's daemon timeout, and an in-process timeout used to
// strand an application goroutine/thread for that entire window. The helper
// is killed at the wall-clock deadline and reaped whenever the kernel releases
// it, leaving the app able to retry and self-heal. Returns
// (ok, elapsed_ms, hint).
//
// We deliberately go through `mountPath` (the NFS-loopback path, e.g.
// /Volumes/zpool-dev) rather than the FUSE-internal path, because the
// failure modes that bit the user on 2026-05-16 only manifested on
// the user-facing path (stale NFS handles in the kernel mount table,
// handler-layer bugs). A FUSE-direct probe would have reported green
// while the user couldn't copy a file.
//
// If mountPath is empty (mount hasn't come up yet), return ok=true
// with an explanatory hint — the read probe will already have caught
// the "FUSE not active" case.
func runWriteProbe(mountPath string, overallBudget time.Duration) (ok bool, elapsedMs int64, hint string) {
	if mountPath == "" {
		return true, 0, "write probe skipped: mount path not configured"
	}
	start := time.Now()
	deadline := start.Add(overallBudget)
	// One stable hidden sentinel per process bounds residue even if permissions
	// or an unhealthy mount make cleanup fail repeatedly. The process tracker
	// never permits another helper while a timed-out one is still alive, so
	// reusing this path cannot collide with an older kernel-blocked dd.
	sentinelPath := filepath.Join(mountPath, fmt.Sprintf(
		".juicemount-writetest.%d.tmp", os.Getpid()))

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false, time.Since(start).Milliseconds(), "write probe budget expired before create"
	}
	// BSD and GNU dd both provide conv=fsync. Keeping create+write+fsync in one
	// helper gives the whole operation one hard process deadline.
	ddErr, ddReaped := globalNFSWriteProbeProcesses.runTracked(remaining, "/bin/dd",
		"if=/dev/zero", "of="+sentinelPath, "bs=4096", "count=1", "conv=fsync")
	if ddErr != nil {
		// If dd timed out, cleanup waits for its actual Wait/reap transition; it
		// can never race a still-kernel-blocked process or teardown. Rejected
		// starts did not create anything and need no cleanup attempt.
		if !errors.Is(ddErr, errNFSWriteProbeDisarmed) &&
			!errors.Is(ddErr, errNFSWriteProbeHelperActive) {
			cleanupNFSWriteSentinelAfterReap(sentinelPath, ddReaped)
		}
		return false, time.Since(start).Milliseconds(), "create/write/fsync: " + ddErr.Error()
	}

	remaining = time.Until(deadline)
	if remaining <= 0 {
		cleanupNFSWriteSentinelAfterReap(sentinelPath, ddReaped)
		return false, time.Since(start).Milliseconds(), "write probe exceeded " + overallBudget.String() + " budget before remove"
	}
	// Delete exercises a different path (REMOVE → handler → metadata.Store.Delete
	// + JuiceFS unlink + Redis prune) and shares the same overall deadline.
	if err := globalNFSWriteProbeProcesses.run(remaining, "/bin/rm", sentinelPath); err != nil {
		return false, time.Since(start).Milliseconds(), "remove: " + err.Error()
	}
	return true, time.Since(start).Milliseconds(), ""
}

// cleanupNFSWriteSentinelAfterReap is deliberately asynchronous only with
// respect to the owning verifier, never with respect to the child process. It
// waits until dd is fully reaped, then submits rm through the same tracked,
// shutdown-aware single-helper gate. If teardown has begun, rm is rejected and
// the stable per-process sentinel bounds residue to one tiny file.
func cleanupNFSWriteSentinelAfterReap(sentinelPath string, reaped <-chan struct{}) {
	go func() {
		<-reaped
		if !globalNFSWriteVerifyArmed.Load() {
			return
		}
		_ = globalNFSWriteProbeProcesses.run(2*time.Second, "/bin/rm", sentinelPath)
	}()
}

// pickSelfTestTarget finds a file at least probeSize bytes long via the metadata store. If
// none exists yet (fresh mount, empty bucket), it writes a temp file in the
// mount and returns a cleanup callback that removes it.
//
// Translation note: store paths are mount-relative (e.g. "/foo/bar.mov"), so
// we prefix with fusePath (NOT mountPath — see runSelfTest doc for the
// loopback rationale). If store is nil for any reason (early-start race),
// we skip straight to the temp-file path.
//
// `mountPath` is unused for I/O but kept in the signature for future
// per-mount probe logic. `deadline` bounds the BFS by wall-clock so a
// concurrent BulkInsert (holding writeMu, blocking ListChildren) can't
// wedge the probe.
func pickSelfTestTarget(store *metadata.Store, mountPath, fusePath string, probeSize int64, deadline time.Time) (string, func(), error) {
	_ = mountPath // intentionally unused
	if store != nil {
		if p := largeFileFromStore(store, fusePath, probeSize, deadline); p != "" {
			return p, nil, nil
		}
	}
	// Fallback: create a class-sized temp file via the FUSE path. This path is
	// unreachable for every automatic probe (they defer above), so an upload
	// occurs only after an explicit user rerun.
	tmpPath := filepath.Join(fusePath, ".juicemount-selftest.tmp")
	if err := writeRandomFile(tmpPath, probeSize); err != nil {
		return "", nil, fmt.Errorf("write probe file: %w", err)
	}
	cleanup := func() { _ = os.Remove(tmpPath) }
	return tmpPath, cleanup, nil
}

// largeFileFromStore returns an absolute path under fusePath for a regular
// file at least minSize bytes long. Walks the directory tree in the store
// breadth-first, bounded by both visit count AND wall-clock deadline so
// contention on the store can't pin the probe.
func largeFileFromStore(store *metadata.Store, fusePath string, minSize int64, deadline time.Time) string {
	type qItem struct{ path string }
	queue := []qItem{{path: ""}} // root in store's coordinates
	const maxVisits = 5000
	visits := 0
	for len(queue) > 0 && visits < maxVisits {
		// Wall-clock guard. If a concurrent BulkInsert is holding writeMu
		// and our ListChildren calls are queuing behind it, give up early
		// rather than wedge the probe goroutine. Returns empty → temp-file
		// fallback path runs next.
		if time.Now().After(deadline) {
			return ""
		}
		head := queue[0]
		queue = queue[1:]
		visits++
		children, err := store.ListChildren(head.path)
		if err != nil || len(children) == 0 {
			continue
		}
		for _, e := range children {
			if e.IsDir {
				queue = append(queue, qItem{path: e.Path})
				continue
			}
			if e.Size >= minSize {
				// Skip our own probe file if it's still around from a crash.
				if strings.HasSuffix(e.Path, ".juicemount-selftest.tmp") {
					continue
				}
				return filepath.Join(fusePath, e.Path)
			}
		}
	}
	return ""
}

// writeRandomFile creates a file of the given size in the given path, filling
// it with random bytes (so JuiceFS can't dedup it away from a cold cache).
func writeRandomFile(path string, size int64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	// Use 256 KiB chunks of random data to avoid blowing memory.
	const chunk = 256 * 1024
	buf := make([]byte, chunk)
	var written int64
	for written < size {
		if _, err := rand.Read(buf); err != nil {
			return err
		}
		n := int64(chunk)
		if size-written < n {
			n = size - written
		}
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		written += n
	}
	return f.Sync()
}

// classifySelfTest maps a measured MB/s to a status badge + actionable hint.
// Thresholds match the planning doc: >=200 green, 50-200 yellow, <50 red.
func classifySelfTest(mbps float64) (status, hint string) {
	switch {
	case mbps >= 200:
		return "green", fmt.Sprintf("Self-test: %.0f MB/s — healthy.", mbps)
	case mbps >= 50:
		return "yellow", fmt.Sprintf(
			"Self-test: %.0f MB/s — slower than expected. Likely cache miss or warm-up; rerun after a few seconds of activity.",
			mbps)
	default:
		return "red", fmt.Sprintf(
			"Self-test: %.0f MB/s — read path is degraded. Check FUSE health, cache disk space, and network to backend.",
			mbps)
	}
}

func classifySelfTestForClass(mbps float64, class netprofile.LinkClass) (status, hint string) {
	if class <= netprofile.ClassSlow {
		return "constrained", fmt.Sprintf(
			"Constrained-link probe: %.2f MB/s. Cellular/WAN navigation safeguards are active.", mbps)
	}
	return classifySelfTest(mbps)
}

// runAndStoreSelfTest is the thread-safe wrapper that updates the cached
// result for the /self-test endpoint.
func runAndStoreSelfTest(force bool) SelfTestResult {
	r := runSelfTest(force)
	selfTestMu.Lock()
	selfTestLast = r
	selfTestMu.Unlock()
	jmlog.Info("self-test complete",
		"status", r.Status,
		"mb_per_sec", fmt.Sprintf("%.1f", r.MBPerSec),
		"elapsed_ms", r.ElapsedMs,
		"target", r.Target)
	return r
}

// handleSelfTestHTTP serves GET (cached) and POST (rerun) on /self-test.
//
// GET is intentionally non-blocking: if no run has happened yet, return a
// "pending" placeholder rather than running synchronously. Synchronous runs
// inside HTTP handlers serialize with other operations on the localhost NFS
// mount and make the entire mount appear unresponsive while a read is in
// flight. POST still runs synchronously with a class-sized bound — the user
// explicitly asked for a rerun by POSTing.
func handleSelfTestHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		if !requireLocalControlMutation(w, r) {
			return
		}
	} else if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "GET or POST only", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	var out SelfTestResult
	if r.Method == http.MethodPost {
		out = runAndStoreSelfTest(true)
	} else {
		selfTestMu.Lock()
		out = selfTestLast
		selfTestMu.Unlock()
		if out.RanAt == "" {
			out = SelfTestResult{
				Status: "pending",
				Hint:   "Self-test has not finished its first run yet. Try again in a few seconds.",
			}
		}
	}
	_ = json.NewEncoder(w).Encode(out)
}
