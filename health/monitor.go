// Package health provides periodic health monitoring and recovery triggers
// for the JuiceMount5 NFS loopback server.
package health

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	rmetrics "runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

// Config holds the endpoints and paths that the monitor checks.
type Config struct {
	RedisURL      string         // e.g. "127.0.0.1:6379"
	RedisOptions  *redis.Options // full saved URL options; RedisURL stays address-only for diagnostics
	MinIOURL      string         // e.g. "http://127.0.0.1:9000"
	StoreOverride string         // JuiceFS's --bucket; "": the volume's own settings name the store
	FUSEPath      string         // e.g. ~/.juicemount/fuse-internal
	NFSMountPoint string         // e.g. /mnt/juice
}

// ComponentStatus represents the health of a single subsystem.
type ComponentStatus struct {
	Healthy   bool
	LastCheck time.Time
	Message   string
	// A failed mount-table observer cannot establish either a present stale
	// mount or an absent one. Keep reporting unhealthy, but do not recover
	// from this uncertainty. Unexported to preserve the public status shape.
	nfsObserverUnavailable bool
	nfsWentSilent          bool          // not mounted, and it had not answered this look
	began                  time.Duration // awakeSoFar when an NFS look began
}

// NFSRecoveryState is the typed outcome of stale-NFS recovery. It is
// reported in HealthStatus.NFSRecovery so the app and diagnostics can tell
// "stale and waiting for the unmount helper" apart from an ordinary fault.
type NFSRecoveryState string

const (
	// NFSRecoveryNone: no stale-mount recovery is pending.
	NFSRecoveryNone NFSRecoveryState = ""
	// NFSRecoveryHelperRequired: the NFS mount is present in the kernel
	// table but stale, the recovery threshold has passed, and detaching it
	// requires the privileged JuiceMount unmount helper. JuiceMount never
	// unmounts by pathname, so it keeps serving and waits. The user remedy
	// until the helper ships is to quit JuiceMount and restart the Mac.
	NFSRecoveryHelperRequired NFSRecoveryState = "stale_mount_helper_required"
	// NFSRecoveryGivenUp: macOS has given the mount up for good, and JuiceMount
	// replaces it (dead_mount.go).
	NFSRecoveryGivenUp NFSRecoveryState = "given_up_by_macos"
)

// NFSStaleHelperRequiredMessage is the NFS component message while
// NFSRecoveryHelperRequired holds. It reaches the app through /health.
// It must not contain "not mounted": the app reads that phrase as absence.
const NFSStaleHelperRequiredMessage = "stale mount: recovery requires the JuiceMount unmount helper"

// NFSGivenUpMessage is the same for NFSRecoveryGivenUp.
const NFSGivenUpMessage = "stale mount: macOS has given the volume up; JuiceMount mounts it again"

// StaleMountRetirer is the seam for the privileged JuiceMount unmount
// helper (H-3 design §2, lanes L1/L4), implemented in the bridge.
// RetireStaleNFSMount must detach the stale NFS mount that this process
// owns, identified by the helper's own proof of instance authority (kernel
// fsid plus mount receipt), never by pathname. That is why it takes no path.
//
// liveness is PROVEN liveness only: client.LivenessDead (the exact JuiceFS
// child's own Wait returned) or client.LivenessWedged. The monitor never
// calls it while the servers are alive or unproven: an ordinary unmount of
// a slow-but-live volume ejects it, a busy one leaves an EBUSY-backoff job
// that ejects it later, and on a hard-mounted wedge the ordinary call blocks
// in VFS_SYNC and sets MNT_LUNMOUNT, after which even a force gets EBUSY.
// It returns nil only when the helper has proved the owned mount is gone;
// the monitor then runs a new mount birth. It must return when ctx is done
// and withdraw what it started if it gives up.
type StaleMountRetirer interface {
	RetireStaleNFSMount(ctx context.Context, liveness string) error
}

// ConnState represents a connection lifecycle state.
type ConnState string

const (
	ConnStateConnected    ConnState = "connected"
	ConnStateDisconnected ConnState = "disconnected"
	ConnStateReconnecting ConnState = "reconnecting"
)

// MemoryStats holds cache/pool/buffer sizes provided by the main application
// via SetStatsProvider.
type MemoryStats struct {
	PathCacheSize  int
	InodeCacheSize int
	FDPoolOpen     int
	FDPoolActive   int
	MemBufEntries  int
	MemBufSizeMB   float64
}

// HealthStatus is a snapshot of all component health states.
type HealthStatus struct {
	Redis ComponentStatus
	MinIO ComponentStatus
	FUSE  ComponentStatus
	NFS   ComponentStatus
	// NFSRecovery is the typed stale-recovery state (empty when none).
	NFSRecovery NFSRecoveryState
	// Overall is true only when every component is healthy.
	Overall bool

	// Connection state tracking
	RedisConnState ConnState
	MinIOConnState ConnState

	// Runtime memory telemetry
	HeapAllocMB   float64 // current heap allocation in MB
	HeapSysMB     float64 // total heap obtained from OS in MB
	NumGC         uint32  // number of GC cycles
	GCPauseLastUs uint64  // last GC pause in microseconds; 0 when non-blocking telemetry cannot supply it

	// Application-level memory stats (populated via SetStatsProvider)
	PathCacheSize  int     // entries in metadata pathCache
	InodeCacheSize int     // entries in metadata inodeCache
	FDPoolOpen     int     // open file descriptors in pool
	FDPoolActive   int     // active (in-use) fds in pool
	MemBufEntries  int     // entries in memory buffer
	MemBufSizeMB   float64 // total memory buffer size in MB
}

type runtimeMemorySnapshot struct {
	heapAllocBytes uint64
	heapSysBytes   uint64
	numGC          uint32
}

// readRuntimeMemorySnapshot uses runtime/metrics counters instead of
// runtime.ReadMemStats. ReadMemStats performs a stop-the-world: on
// macOS a goroutine stuck in an uninterruptible FUSE syscall can then prevent
// the world from restarting, starving the otherwise-independent local control
// plane and every mirror-served NFS request. Health telemetry must never be
// able to turn a slow backend operation into an application-wide freeze.
func readRuntimeMemorySnapshot() runtimeMemorySnapshot {
	samples := []rmetrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
	rmetrics.Read(samples)
	readUint := func(i int) uint64 {
		if samples[i].Value.Kind() != rmetrics.KindUint64 {
			return 0
		}
		return samples[i].Value.Uint64()
	}
	heapAlloc := readUint(0)
	heapSys := heapAlloc + readUint(1) + readUint(2) + readUint(3)
	gc := readUint(4)
	maxUint32 := uint64(^uint32(0))
	if gc > maxUint32 {
		gc = maxUint32
	}
	return runtimeMemorySnapshot{
		heapAllocBytes: heapAlloc,
		heapSysBytes:   heapSys,
		numGC:          uint32(gc),
	}
}

// GracePeriod is the duration after a network change during which
// FUSE fallback errors are suppressed to allow connections to re-establish.
const GracePeriod = 5 * time.Second

// HealthMonitor runs periodic health checks and exposes the latest status.
type HealthMonitor struct {
	cfg           Config
	rdb           *redis.Client
	http          *http.Client
	store         atomic.Value // string: the address of the store (store_address.go)
	netWatcher    *NetWatcher  // optional: for grace period awareness
	statsProvider func() MemoryStats
	mu            sync.RWMutex
	status        HealthStatus
	cancel        context.CancelFunc
	done          chan struct{}

	// NFS auto-remount state. Guarded by mu.
	remountFn      func() error // optional: called to remount the NFS volume
	nfsStaleStreak int          // consecutive failed NFS checks
	lastRemountAt  time.Time    // last successful remount time
	// nfsRecovery is the typed stale-recovery outcome surfaced in
	// HealthStatus.NFSRecovery and, while NFS is unhealthy, as the NFS
	// component message. staleRetirer is the unmount-helper seam; nil until
	// the privileged helper ships (H-3 L1/L4).
	nfsRecovery  NFSRecoveryState
	staleRetirer StaleMountRetirer
	// juiceFSLiveness is the exact JuiceFS child's liveness (its own Wait),
	// with proven=false when this process holds no child receipt.
	juiceFSLiveness func() (alive, proven bool)
	// ownedFUSEProbe is the retained manager's exact child plus complete
	// kernel mount proof. When wired, unknown never falls through to ps.
	ownedFUSEProbe func() FUSESteadyEvidence

	// NFS-layer absent-mount recovery (#93 — see absentremount.go).
	// Guarded by mu. absentRemountFn is the PROMPT-CAPABLE two-tier mount
	// (the same machinery boot uses), distinct from remountFn (legacy,
	// passwordless-sudo-only). absentTicks is the consecutive-tick
	// threshold resolved at construction (env JM_NFS_AUTOREMOUNT_TICKS).
	absentState     nfsAbsentState
	absentRemountFn func() error
	nfsServerAddr   string
	absentTicks     int

	// Whether somebody ejected the volume (eject.go). Guarded by mu.
	ejection NFSEjection
	presence nfsPresence
	lookedAt time.Duration // awakeSoFar at the last NFS look or mount; guarded by mu
	wake     wakeWatch
	dead     deadWatch // dead_mount.go

	// #106: per-component "local-network-permission suspected" latches, so
	// the guidance WARN fires once per suspicion streak instead of every
	// 10s tick. Guarded by mu; lazily allocated.
	localNetSuspected map[string]bool

	// FUSE health debounce (anti-flap). The raw checkFUSE probe flips on
	// every backend-link blip; reporting that verbatim strobes the menu bar.
	// Require several consecutive unhealthy raw checks before flipping the
	// REPORTED FUSE state to degraded; recover on the first healthy check.
	// Guarded by mu.
	fuseRawUnhealthyStreak int
	fuseRawHealthyStreak   int
	fuseDebounced          ComponentStatus
	fuseDebouncedInit      bool

	// Throttle timestamp for wedge diagnostics (logWedgeDiagnostics).
	// Guarded by mu.
	lastWedgeDiagAt time.Time

	// drainProbe, if set, reports the drainer's live ingest state: the number
	// of in-flight drains and the elapsed time since the last COMPLETED drain.
	// Injected as a hook (not an nfs import) so package health stays free of an
	// nfs dependency — mirrors the reachability WithLivenessHook idiom. Wired
	// from bridge via globalDrainerAtomic. Nil when no spool/drainer is
	// configured (the pre-drainer no-op — no online busy-suppression). Guarded
	// by mu. See #89: an ONLINE analogue of the pin.IsOffline() readdir busy-
	// suppression, so a legitimate high-concurrency ingest (the drain's
	// synchronous MinIO PUTs saturating the FUSE request queue) is reported as
	// "busy", not the false "mount losing communication" degraded state.
	drainProbe func() (inFlight int64, sinceLastSuccess time.Duration)
}

// Tunables for NFS auto-remount. Exposed as vars so tests can override.
var (
	// NFSStaleThreshold is the number of consecutive failed NFS health
	// checks (10s apart) before triggering a remount WHEN THE JUICEFS PROCESS
	// TREE IS GONE. While juicefs is alive, the remount is deferred to the
	// FUSE watchdog (see handleNFSAutoRemount / health/fuse.go).
	NFSStaleThreshold = 3

	// NFSStaleHardRemountThreshold is the last-resort streak (10s/tick) after
	// which the NFS path remounts EVEN IF juicefs is still alive — a backstop
	// for a genuinely-stuck NFS layer that the FUSE watchdog's own escalation
	// (FUSEStaleEscalateTicks ≈ 90s) didn't clear. Set well beyond that window
	// so a transient backend blip (which recovers in seconds) never reaches
	// it. 18 ticks ≈ 180s.
	NFSStaleHardRemountThreshold = 18

	// NFSRemountCooldown is the minimum time between auto-remount
	// attempts. Prevents flapping if the underlying issue is persistent.
	NFSRemountCooldown = 60 * time.Second

	// NFSStatTimeout bounds the combined mount-point stat and mount-table probe.
	// It is also the budget passed to the mount-table query.
	NFSStatTimeout = 5 * time.Second

	// FUSEFlapToDegraded is the number of consecutive unhealthy raw FUSE
	// probes (10s apart) required before the REPORTED FUSE status flips to
	// degraded. Anti-flap: a few-second backend-link blip stalls the FUSE
	// stat and would otherwise strobe the menu-bar indicator up/down every
	// tick. Recovery is immediate (one healthy probe). The watchdog in
	// health/fuse.go has its own, separate liveness logic — this only
	// smooths the reported UI state.
	FUSEFlapToDegraded = 3

	// DrainBusyRecentWindow is how recently the LAST drain must have completed
	// for a stat/readdir TIMEOUT to be treated as "busy (heavy ingest)" rather
	// than a mount fault (#89). InFlight>0 is the primary signal; this window
	// covers the brief lull between a burst's last completed PUT and the next
	// enqueue, so a stat that queued behind the just-finished bulk traffic
	// isn't misreported as degraded. Kept short so a genuinely-wedged mount
	// (no drain activity) still degrades on the very next tick. Exposed as a
	// var so tests can override.
	DrainBusyRecentWindow = 15 * time.Second

	// NFSStaleRetireTimeout bounds one call into the unmount helper seam
	// (StaleMountRetirer). The 10 s check loop runs the call inline, so an
	// implementation must return when its context is done.
	NFSStaleRetireTimeout = 20 * time.Second

	// isJuiceFSProcessAliveFn reports whether the juicefs process for one exact
	// mount point is alive.
	// Indirected through a var (default: the real pgrep probe in fuse.go) so
	// the remount-decision tests are deterministic regardless of what's running
	// on the host. Without this, a developer's own running JuiceMount makes the
	// probe return true, the handler defers ("juicefs alive — not remounting"),
	// and TestNFSAutoRemountThreshold sees calls=0 and fails. Production never
	// reassigns it, so behavior is identical to calling isJuiceFSProcessAlive.
	isJuiceFSProcessAliveFn = isJuiceFSProcessAlive
)

// SetDrainProbe registers the drainer ingest-state hook used for the online
// busy-suppression (#89). fn must return the drainer's current in-flight drain
// count and the elapsed time since its last COMPLETED drain (a huge sentinel
// when none has completed). Wired from bridge via globalDrainerAtomic. Passing
// nil restores the pre-drainer no-op (no online suppression). Guarded by mu so
// it is safe to (re)wire while the check loop runs.
func (m *HealthMonitor) SetDrainProbe(fn func() (inFlight int64, sinceLastSuccess time.Duration)) {
	m.mu.Lock()
	m.drainProbe = fn
	m.mu.Unlock()
}

// busyIngesting reports whether a legitimate heavy ingest/drain is active right
// now — either drains in flight, or a drain completed within
// DrainBusyRecentWindow. It is the ONLINE analogue of pin.IsOffline() for the
// stat/readdir TIMEOUT suppression (#89): under such an ingest the drain's
// synchronous MinIO PUTs saturate the FUSE request queue, so a foreground stat
// can time out on a mount that is BUSY, not wedged. Returns false when no drain
// probe is wired (pre-drainer no-op). Concurrent-safe (the hook reads atomics).
func (m *HealthMonitor) busyIngesting() bool {
	m.mu.RLock()
	probe := m.drainProbe
	m.mu.RUnlock()
	if probe == nil {
		return false
	}
	inFlight, since := probe()
	return inFlight > 0 || since < DrainBusyRecentWindow
}

// New creates a HealthMonitor for the given configuration.
func New(cfg Config) *HealthMonitor {
	opts := &redis.Options{Addr: cfg.RedisURL}
	if cfg.RedisOptions != nil {
		copy := *cfg.RedisOptions
		opts = &copy
		opts.Dialer = nil // The metadata pool's default closure retains its deadlines.
	}
	opts.DialTimeout = 3 * time.Second
	opts.ReadTimeout = 3 * time.Second
	opts.WriteTimeout = 3 * time.Second
	opts.ContextTimeoutEnabled = true
	rdb := redis.NewClient(opts)

	return &HealthMonitor{
		cfg: cfg,
		rdb: rdb,
		http: &http.Client{
			Timeout: 5 * time.Second,
		},
		done:        make(chan struct{}),
		absentTicks: absentRemountTicksFromEnv(),
	}
}

// Start begins periodic health checks every 10 seconds.
// It runs an immediate check, then ticks every 10s.
func (m *HealthMonitor) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel

	// Run an initial check immediately.
	m.runChecks(ctx)

	var watch sync.WaitGroup
	watch.Go(func() { m.watchForUnmount(ctx) })
	go func() {
		defer close(m.done)
		defer watch.Wait()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.runChecks(ctx)
			}
		}
	}()
}

// Stop halts the health-check loop and releases resources.
func (m *HealthMonitor) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	<-m.done
	_ = m.rdb.Close()
}

// SetNetWatcher attaches a network watcher for grace-period awareness.
func (m *HealthMonitor) SetNetWatcher(nw *NetWatcher) {
	m.netWatcher = nw
}

// SetStatsProvider registers a callback that returns application-level
// memory statistics (cache sizes, fd pool counts, buffer usage). The
// callback is invoked on every health check tick.
func (m *HealthMonitor) SetStatsProvider(fn func() MemoryStats) {
	m.statsProvider = fn
}

// EnableNFSRemount registers a callback that re-runs the NFS mount
// command. When set, the monitor remounts after NFSStaleThreshold
// consecutive failures (NFSRemountCooldown between attempts) when the
// mount is verified absent. A present-but-stale mount is never unmounted by
// path: it is retired through the StaleMountRetirer seam first, or, with no
// helper wired, held in NFSRecoveryHelperRequired (see handleNFSAutoRemount).
//
// Pass nil to disable auto-remount.
func (m *HealthMonitor) EnableNFSRemount(fn func() error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remountFn = fn
}

// SetJuiceFSLiveness wires the exact-child liveness used by the stale-NFS
// path (FUSEManager.ExactChildLiveness). Without it, liveness is never
// proven and the stale path never calls the unmount helper.
func (m *HealthMonitor) SetJuiceFSLiveness(fn func() (alive, proven bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.juiceFSLiveness = fn
}

// SetOwnedFUSEProbe supplies the original manager's bounded local evidence.
// A nil hook preserves the legacy unowned monitor path.
func (m *HealthMonitor) SetOwnedFUSEProbe(fn func() FUSESteadyEvidence) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ownedFUSEProbe = fn
}

func (m *HealthMonitor) ownedFUSESource() func() FUSESteadyEvidence {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ownedFUSEProbe
}

// JuiceFSLiveness reports the wired exact-child liveness, or (false,
// false) — unproven — when none is wired.
func (m *HealthMonitor) JuiceFSLiveness() (alive, proven bool) {
	m.mu.RLock()
	fn := m.juiceFSLiveness
	m.mu.RUnlock()
	if fn == nil {
		return false, false
	}
	return fn()
}

// SetStaleMountRetirer wires the privileged unmount helper seam. Pass nil
// to remove it.
func (m *HealthMonitor) SetStaleMountRetirer(r StaleMountRetirer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.staleRetirer = r
}

// EnableNFSAbsentRemount registers the mount callback for the NFS-layer
// absent-mount recovery (#93 — see absentremount.go). fn must be the SAME
// two-tier mount machinery boot uses (passwordless sudo → bounded admin
// prompt) — it may block up to that prompt's 180s bound, so the monitor
// always invokes it on its own goroutine, single-flighted. Pass nil to
// disable (deliberate Stop paths do, so recovery can't fight an
// intentional unmount).
func (m *HealthMonitor) EnableNFSAbsentRemount(fn func() error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.absentRemountFn = fn
}

// PauseNFSRemounts switches both remounts off for a deliberate unmount. The
// returned function switches them on again, for a stop that macOS refused. It is
// nil when both were off already.
func (m *HealthMonitor) PauseNFSRemounts() (resume func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	remount, absent := m.remountFn, m.absentRemountFn
	if remount == nil && absent == nil {
		return nil
	}
	m.remountFn, m.absentRemountFn = nil, nil
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.remountFn, m.absentRemountFn = remount, absent
	}
}

// SetNFSServerAddr tells the monitor where the app's own NFS listener
// lives (e.g. "127.0.0.1:11049") so the absent-mount recovery can verify
// the server is up before remounting. Empty (never set) keeps the
// recovery disabled — a remount nobody can serve would only wedge the
// kernel client.
func (m *HealthMonitor) SetNFSServerAddr(addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nfsServerAddr = addr
}

// Status returns a snapshot of the current health state.
func (m *HealthMonitor) Status() HealthStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.status
}

// RefreshNFS performs an out-of-band, truthful NFS probe and folds only that
// component into the cached health snapshot. The app's user-visible mount is
// created asynchronously after the NFS server starts; a successful mount can
// therefore land just after Start's initial check and would otherwise remain
// reported as "not mounted" until the next 10-second tick. Mount completion
// calls this method to remove that stale window. It never assumes success: the
// same bounded stat + kernel mount-table checks as the periodic monitor must
// pass before NFS or Overall become healthy.
func (m *HealthMonitor) RefreshNFS() ComponentStatus {
	nextNFS := m.checkNFS()

	m.mu.Lock()
	recovery := m.nfsRecovery
	nextNFS = overlayNFSRecovery(nextNFS, recovery)
	prevNFS := m.status.NFS
	prevOverall := m.status.Overall
	m.status.NFS = nextNFS
	m.status.NFSRecovery = recovery
	m.status.Overall = m.status.Redis.Healthy && m.status.MinIO.Healthy &&
		m.status.FUSE.Healthy && nextNFS.Healthy
	nextOverall := m.status.Overall
	m.mu.Unlock()

	m.logTransition("NFS", prevNFS, nextNFS)
	if prevOverall != nextOverall {
		if nextOverall {
			jmlog.Info("system recovered — all components healthy")
		} else {
			jmlog.Warn("system degraded — one or more components unhealthy")
		}
	}
	return nextNFS
}

// RecoverAbsentNFSNow performs an out-of-band, fully guarded absent-mount
// observation. The FUSE watchdog calls this immediately after a verified
// watchdog remount so the user-visible NFS volume does not wait for the next
// 10-second health tick. It does not trust the notification by itself: the
// ordinary raw FUSE probe, kernel mount-table check, JuiceFS process check,
// loopback listener probe, offline/kill-switch guards, single-flight, and
// failure backoff all still apply. A qualifying recovery is launched
// asynchronously by handleNFSAbsentRecovery. The return value reports whether
// this monitor claimed the absent-mount condition, not whether the asynchronous
// mount has completed.
func (m *HealthMonitor) RecoverAbsentNFSNow() bool {
	fuseStatus := m.checkFUSE()
	nfsStatus := m.checkNFS()
	return m.handleNFSAbsentRecovery(nfsStatus, fuseStatus.Healthy)
}

// InGracePeriod returns true if a network change happened recently enough
// that transient failures should be suppressed.
func (m *HealthMonitor) InGracePeriod() bool {
	if m.netWatcher == nil {
		return false
	}
	return m.netWatcher.InGracePeriod(GracePeriod)
}

// runChecks executes every health probe and updates the stored status.
func (m *HealthMonitor) runChecks(ctx context.Context) {
	prev := m.Status()

	redisStatus := m.checkRedis(ctx)
	minioStatus := m.checkMinIO()
	fuseStatus := m.checkFUSE()
	nfsStatus := m.checkNFS()

	// #93: capture the RAW FUSE verdict before the grace-period and
	// debounce layers soften it — the absent-mount recovery must gate on
	// honest FUSE health, not the smoothed UI indicator.
	rawFUSEHealthy := fuseStatus.Healthy

	// During grace period after network change, suppress FUSE failures
	// since FUSE stat may transiently fail while connections re-establish.
	if !fuseStatus.Healthy && m.InGracePeriod() {
		fuseStatus.Healthy = true
		fuseStatus.Message = "suppressed (network grace period)"
		jmlog.Debug("fuse error suppressed during network grace period")
	}

	// Anti-flap: smooth the reported FUSE status so a few-second backend-link
	// blip doesn't strobe the menu bar. (Functional outage detection is the
	// reachability monitor's job; this is purely the reported UI indicator.)
	fuseStatus = m.debounceFUSE(fuseStatus)

	// #93: NFS-layer absent-mount recovery runs FIRST and, when it claims
	// the tick (mountpoint genuinely absent + juicefs alive + our listener
	// up), the legacy handler is fed "healthy" so the two paths can never
	// double-act on the same condition — no more per-tick "deferring to the
	// fuse watchdog" spam, no 180s hard remount racing this path.
	if m.routeNFSRecovery(nfsStatus, rawFUSEHealthy) {
		nfsStatus = m.checkNFS()
	}
	m.mu.RLock()
	nfsRecovery := m.nfsRecovery
	m.mu.RUnlock()
	nfsStatus = overlayNFSRecovery(nfsStatus, nfsRecovery)

	// Derive connection states
	redisConnState := connStateFor(prev.RedisConnState, prev.Redis.Healthy, redisStatus.Healthy)
	minioConnState := connStateFor(prev.MinIOConnState, prev.MinIO.Healthy, minioStatus.Healthy)

	overall := redisStatus.Healthy && minioStatus.Healthy &&
		fuseStatus.Healthy && nfsStatus.Healthy

	// Collect runtime memory stats without the ReadMemStats stop-the-world path.
	// runtime/metrics exposes a cumulative pause histogram, not a truthful
	// "last pause" sample, so report unavailable instead of retaining stale data.
	ms := readRuntimeMemorySnapshot()

	next := HealthStatus{
		Redis:          redisStatus,
		MinIO:          minioStatus,
		FUSE:           fuseStatus,
		NFS:            nfsStatus,
		NFSRecovery:    nfsRecovery,
		Overall:        overall,
		RedisConnState: redisConnState,
		MinIOConnState: minioConnState,
		HeapAllocMB:    float64(ms.heapAllocBytes) / (1024 * 1024),
		HeapSysMB:      float64(ms.heapSysBytes) / (1024 * 1024),
		NumGC:          ms.numGC,
		GCPauseLastUs:  0,
	}

	// Populate application-level stats if a provider is registered.
	if m.statsProvider != nil {
		appStats := m.statsProvider()
		next.PathCacheSize = appStats.PathCacheSize
		next.InodeCacheSize = appStats.InodeCacheSize
		next.FDPoolOpen = appStats.FDPoolOpen
		next.FDPoolActive = appStats.FDPoolActive
		next.MemBufEntries = appStats.MemBufEntries
		next.MemBufSizeMB = appStats.MemBufSizeMB
	}

	m.mu.Lock()
	m.status = next
	m.mu.Unlock()

	// Log state transitions.
	m.logTransition("Redis", prev.Redis, next.Redis)
	m.logTransition("MinIO", prev.MinIO, next.MinIO)
	m.logTransition("FUSE", prev.FUSE, next.FUSE)
	m.logTransition("NFS", prev.NFS, next.NFS)

	if prev.Overall != next.Overall {
		if next.Overall {
			jmlog.Info("system recovered — all components healthy")
		} else {
			jmlog.Warn("system degraded — one or more components unhealthy")
		}
	}
}

// Route one probe verdict through both recovery paths. An unreadable mount
// table is still an unhealthy observation, but cannot authorize an unmount or
// contribute to a stale-mount streak. The legacy bool handler stays unchanged.
// It reports whether the volume was replaced, so that st is out of date.
func (m *HealthMonitor) routeNFSRecovery(st ComponentStatus, rawFUSEHealthy bool) (replaced bool) {
	m.noteNFSLook(st)
	claimed := m.handleNFSAbsentRecovery(st, rawFUSEHealthy)
	if dead, back := m.handleDeadNFS(st); dead {
		m.mu.Lock()
		m.nfsStaleStreak = 0
		m.mu.Unlock()
		return back
	}
	m.handleNFSAutoRemount(st.Healthy || claimed || st.nfsObserverUnavailable,
		st.Message == nfsMsgNotMounted)
	return false
}

// overlayNFSRecovery makes the typed stale-recovery state user-visible: while
// NFS is unhealthy and recovery waits for the unmount helper, the component
// message names that cause instead of the raw probe text. A healthy status
// is never rewritten, and neither is a verified-absent one: the app decides
// mounted-vs-absent by looking for "not mounted" in this message.
func overlayNFSRecovery(st ComponentStatus, state NFSRecoveryState) ComponentStatus {
	if st.Healthy || st.Message == nfsMsgNotMounted {
		return st
	}
	switch state {
	case NFSRecoveryHelperRequired:
		st.Message = NFSStaleHelperRequiredMessage
	case NFSRecoveryGivenUp:
		st.Message = NFSGivenUpMessage
	}
	return st
}

// handleNFSAutoRemount tracks consecutive NFS health failures and, once
// the threshold is crossed (and cooldown allows), recovers the volume.
// It is a no-op when no remount callback is registered or when the mount
// point is not configured.
//
// H-3 (2026-10-06): this path never unmounts by pathname. The former
// `sudo umount -f <mountpoint>` step was deleted because a pathname cannot
// prove which kernel mount it reaches: a replaced or foreign mount at the
// same path would be force-detached, together with every mount nested
// under it. Recovery now splits on what the probe observed:
//
//   - verified absent ("not mounted"): nothing needs detaching, so the
//     registered remount callback runs a new birth directly.
//   - present but stale/unresponsive: a detach is required first. Only the
//     privileged JuiceMount unmount helper may perform it, because it
//     targets the kernel mount by its proven identity, not by path. It is
//     asked only when the exact JuiceFS child is PROVEN dead (its own Wait
//     returned; SetJuiceFSLiveness), with Liveness Dead. While the servers
//     are alive or unproven, or no helper is wired, the monitor enters the
//     typed NFSRecoveryHelperRequired state, keeps serving, and reports
//     NFSStaleHelperRequiredMessage to the user instead of acting.
func (m *HealthMonitor) handleNFSAutoRemount(healthy, absent bool) {
	m.mu.Lock()
	remountFn := m.remountFn
	mountPoint := m.cfg.NFSMountPoint
	if remountFn == nil || mountPoint == "" {
		m.nfsStaleStreak = 0
		m.nfsRecovery = NFSRecoveryNone
		m.mu.Unlock()
		return
	}
	if healthy {
		m.nfsStaleStreak = 0
		m.nfsRecovery = NFSRecoveryNone
		m.mu.Unlock()
		return
	}
	if absent {
		// A confirmed-absent probe proves there is no stale mount left to
		// detach (e.g. the user chose Disconnect in macOS's "server not
		// responding" dialog). Helper-required no longer applies, even if
		// the remount below fails: the app must see "not mounted".
		m.nfsRecovery = NFSRecoveryNone
	}
	m.nfsStaleStreak++
	streak := m.nfsStaleStreak
	if streak < NFSStaleThreshold {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	// QA-39 (2026-06-13): do NOT tear the mount down while juicefs is alive.
	// NFS staleness during a backend-link blip is a temporarily-wedged FUSE
	// mount, not a dead one. While juicefs is alive, defer to the FUSE
	// watchdog (health/fuse.go), which owns the last-resort escalation after
	// a sustained window + backend-reachable check. Act from here only when
	// the juicefs process tree is gone, or — as a far-out backstop — if the
	// NFS layer stays wedged well past the FUSE watchdog's own window.
	// Liveness comes from the exact child's own Wait. Without a child
	// receipt in this process it is unproven; the process-table probe then
	// only informs the deferral below and never licenses a helper call.
	alive, proven := m.JuiceFSLiveness()
	if !proven {
		alive = isJuiceFSProcessAliveFn(m.cfg.FUSEPath)
	}
	provenDead := proven && !alive
	if alive && streak < NFSStaleHardRemountThreshold {
		jmlog.Warn("nfs mount stale but juicefs alive — deferring to the fuse watchdog, not remounting",
			"mount_point", mountPoint, "consecutive_failures", streak)
		return
	}

	m.mu.Lock()
	retirer := m.staleRetirer
	if !absent && (retirer == nil || !provenDead) {
		// A stale mount is still in the kernel table and nothing here may
		// detach it. Hold the typed state while unhealthy; log only on the
		// edge so the 10 s loop does not spam. The NFS server keeps serving
		// so the mount can recover by itself if the wedge clears.
		entered := m.nfsRecovery != NFSRecoveryHelperRequired
		m.nfsRecovery = NFSRecoveryHelperRequired
		m.mu.Unlock()
		if entered {
			jmlog.Warn("nfs mount stale; recovery requires the JuiceMount unmount helper — not unmounting by path",
				"mount_point", mountPoint,
				"consecutive_failures", streak,
				"juicefs_alive", alive,
				"liveness_proven", proven,
				"helper_wired", retirer != nil,
				"state", string(NFSRecoveryHelperRequired),
			)
		}
		return
	}
	if !m.lastRemountAt.IsZero() && time.Since(m.lastRemountAt) < NFSRemountCooldown {
		jmlog.Debug("nfs auto-remount suppressed by cooldown",
			"streak", streak,
			"since_last_sec", int64(time.Since(m.lastRemountAt).Seconds()),
		)
		m.mu.Unlock()
		return
	}
	// Reset streak; record attempt so cooldown holds even on failure.
	m.nfsStaleStreak = 0
	m.lastRemountAt = time.Now()
	m.mu.Unlock()

	if !absent {
		// The helper proves and retires the stale mount by kernel identity.
		// It is given no path on purpose. A failure keeps the typed state:
		// remounting over a still-present mount would stack a second mount.
		ctx, cancel := context.WithTimeout(context.Background(), NFSStaleRetireTimeout)
		err := retirer.RetireStaleNFSMount(ctx, client.LivenessDead)
		cancel()
		if err != nil {
			m.mu.Lock()
			m.nfsRecovery = NFSRecoveryHelperRequired
			m.mu.Unlock()
			jmlog.Warn("nfs stale-mount retirement by the unmount helper failed; not remounting",
				"mount_point", mountPoint, "error", err.Error())
			return
		}
		m.mu.Lock()
		m.presence.ownDetach = true // until the next mount
		m.mu.Unlock()
	}

	jmlog.Warn("nfs mount stale, attempting auto-remount",
		"mount_point", mountPoint,
		"consecutive_failures", streak,
		"juicefs_alive", alive,
		"absent", absent,
	)
	if err := remountFn(); err != nil {
		jmlog.Error("nfs auto-remount failed",
			"mount_point", mountPoint, "error", err.Error())
		return
	}
	m.mu.Lock()
	m.nfsRecovery = NFSRecoveryNone
	m.mu.Unlock()
	jmlog.Info("nfs auto-remount succeeded", "mount_point", mountPoint)
}

// handleNFSAbsentRecovery is the NFS-layer absent-mount watcher (#93 — the
// decision logic lives in absentremount.go). Returns true when it CLAIMS
// the tick: the mountpoint is genuinely absent from the mount table while
// juicefs is alive and our NFS listener is up (and no guard vetoes) — the
// exact condition the legacy handler used to log "deferring to the fuse
// watchdog" on forever. A claimed tick makes runChecks feed the legacy
// handler "healthy" so only one path acts.
//
// The remount itself runs on a dedicated goroutine (single-flighted via
// absentState.inProgress) because the wired callback may park on the
// 180s-bounded admin prompt — the 10s check loop must keep ticking.
func (m *HealthMonitor) handleNFSAbsentRecovery(st ComponentStatus, rawFUSEHealthy bool) bool {
	m.mu.Lock()
	fn := m.absentRemountFn
	mountPoint := m.cfg.NFSMountPoint
	serverAddr := m.nfsServerAddr
	threshold := m.absentTicks
	m.mu.Unlock()
	if fn == nil || mountPoint == "" {
		return false
	}
	if m.nfsStaysEjected(st) {
		return true // claimed: the legacy handler must not mount it either
	}
	if threshold <= 0 {
		threshold = absentRemountTicksFromEnv()
	}

	// "not mounted" is checkNFS's mount-table-verified absence verdict —
	// the ONLY message that means nothing is mounted (a timeout reports
	// "unresponsive", a sick-but-present mount "stale: …").
	absent := !st.Healthy && st.Message == nfsMsgNotMounted
	in := nfsAbsentInputs{
		Absent:  absent,
		Healthy: st.Healthy,
		Offline: pin.IsOffline(),
		Enabled: nfsAutoRemountEnabled(),
		Now:     time.Now(),
	}
	// Probe process table + listener only on ticks that could qualify —
	// never exec pgrep / dial per tick on the happy path.
	if absent && in.Enabled && !in.Offline {
		if m.ownedFUSESource() != nil {
			alive, proven := m.JuiceFSLiveness()
			in.JuiceFSAlive = rawFUSEHealthy && proven && alive
		} else {
			in.JuiceFSAlive = rawFUSEHealthy && isJuiceFSProcessAliveFn(m.cfg.FUSEPath)
		}
		in.ServerUp = serverAddr != "" && nfsServerUpFn(serverAddr)
	}
	claimed := absent && in.Enabled && !in.Offline && in.JuiceFSAlive && in.ServerUp

	m.mu.Lock()
	fire, reason := m.absentState.tick(in, threshold)
	streak, failures := m.absentState.streak, m.absentState.failures
	nextAttempt := m.absentState.nextAttempt
	if fire {
		m.absentState.inProgress = true
	}
	m.mu.Unlock()

	if fire {
		jmlog.Warn("nfs mount absent while juicefs alive — nfs-layer auto-remount engaging",
			"mount_point", mountPoint,
			"consecutive_ticks", streak,
			"prior_failures", failures,
			"kill_switch", "JM_NFS_AUTOREMOUNT=0",
		)
		go m.runAbsentRemount(fn, mountPoint)
	} else if absent {
		// One line per held tick at Debug — the WARN budget is reserved for
		// the engage/success/failure edges.
		jmlog.Debug("nfs-layer absent watcher holding",
			"reason", reason,
			"streak", streak,
			"claimed", claimed,
			"backoff_until", nextAttempt.Format(time.RFC3339),
		)
	}
	return claimed
}

// runAbsentRemount executes one absent-mount recovery attempt and folds
// the outcome into the backoff state. Runs on its own goroutine; the
// inProgress flag it clears is what re-arms the decision path.
func (m *HealthMonitor) runAbsentRemount(fn func() error, mountPoint string) {
	err := fn()

	m.mu.Lock()
	m.absentState.inProgress = false
	if err == nil {
		m.absentState.streak, m.absentState.failures = 0, 0
		m.absentState.nextAttempt = time.Time{}
		m.mu.Unlock()
		jmlog.Info("nfs-layer auto-remount succeeded", "mount_point", mountPoint)
		return
	}
	m.absentState.failures++
	failures := m.absentState.failures
	backoff := absentBackoff(failures)
	m.absentState.nextAttempt = time.Now().Add(backoff)
	m.mu.Unlock()

	retry := backoff.Round(time.Second).String()
	if isMountBusyError(err) {
		// The kernel-haunted-mountpoint case: EBUSY with nothing in the
		// mount table. Must not hot-loop — say so and back off loudly.
		jmlog.Warn("nfs-layer auto-remount: mountpoint busy, will retry in "+retry,
			"mount_point", mountPoint, "attempt", failures, "error", err.Error())
		return
	}
	jmlog.Warn("nfs-layer auto-remount failed, will retry in "+retry,
		"mount_point", mountPoint, "attempt", failures, "error", err.Error())
}

// debounceFUSE applies hysteresis to the raw FUSE probe so a transient
// backend-link blip doesn't strobe the reported status. The reported state
// flips to degraded only after FUSEFlapToDegraded consecutive unhealthy raw
// probes; it recovers on the first healthy probe. When degraded, the message
// tracks the raw probe so the underlying reason is still surfaced.
func (m *HealthMonitor) debounceFUSE(raw ComponentStatus) ComponentStatus {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.fuseDebouncedInit {
		m.fuseDebounced = raw
		m.fuseDebouncedInit = true
		if raw.Healthy {
			m.fuseRawHealthyStreak = 1
		} else {
			m.fuseRawUnhealthyStreak = 1
		}
		return m.fuseDebounced
	}

	if raw.Healthy {
		m.fuseRawHealthyStreak++
		m.fuseRawUnhealthyStreak = 0
		// Recover immediately on a healthy probe.
		if !m.fuseDebounced.Healthy {
			m.fuseDebounced = raw
		}
	} else {
		m.fuseRawUnhealthyStreak++
		m.fuseRawHealthyStreak = 0
		// Flip to degraded only after a sustained unhealthy streak.
		if m.fuseDebounced.Healthy && m.fuseRawUnhealthyStreak >= FUSEFlapToDegraded {
			m.fuseDebounced = raw
		}
	}

	// Keep LastCheck fresh so liveness-of-the-probe is still visible even
	// while the debounced Healthy bit is held steady.
	out := m.fuseDebounced
	out.LastCheck = raw.LastCheck
	return out
}

// connStateFor derives the connection state from previous state and health transitions.
func connStateFor(prevState ConnState, wasHealthy, isHealthy bool) ConnState {
	if isHealthy {
		if prevState == ConnStateDisconnected || prevState == ConnStateReconnecting {
			return ConnStateConnected // reconnected
		}
		return ConnStateConnected
	}
	// Not healthy
	if wasHealthy {
		return ConnStateDisconnected
	}
	return ConnStateDisconnected
}

func (m *HealthMonitor) logTransition(name string, prev, next ComponentStatus) {
	if prev.Healthy && !next.Healthy {
		jmlog.Warn("component degraded",
			"component", name,
			"reason", next.Message,
		)
	} else if !prev.Healthy && next.Healthy && prev.LastCheck != (time.Time{}) {
		jmlog.Info("component recovered", "component", name)
	}
}

// --------------- individual checks ---------------

func (m *HealthMonitor) checkRedis(ctx context.Context) ComponentStatus {
	now := time.Now()
	err := m.rdb.Ping(ctx).Err()
	if err != nil {
		jmlog.Debug("redis ping failed", "error", err.Error())
		return m.classifyBackendFailure("redis", m.cfg.RedisURL, err,
			ComponentStatus{Healthy: false, LastCheck: now, Message: fmt.Sprintf("ping failed: %v", err)})
	}
	m.clearLocalNetSuspect("redis")
	m.learnStore(ctx)
	return ComponentStatus{Healthy: true, LastCheck: now, Message: "ok"}
}

// ServerAway asks the metadata server and the object store now. True: at least
// one of them did not answer within the limit, so nothing can be finished there.
// An answer of any kind counts as an answer.
func (m *HealthMonitor) ServerAway(limit time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	silent := make(chan bool, 2)
	go func() {
		var reply redis.Error
		err := m.rdb.Ping(ctx).Err()
		silent <- err != nil && !errors.As(err, &reply)
	}()
	go func() { silent <- m.storeSilent(ctx) }()
	return <-silent || <-silent
}

func (m *HealthMonitor) checkMinIO() ComponentStatus {
	now := time.Now()
	if m.cfg.MinIOURL == "" {
		return ComponentStatus{Healthy: true, LastCheck: now, Message: "not configured"}
	}
	url := m.cfg.MinIOURL + "/minio/health/live"
	resp, err := m.http.Get(url)
	if err != nil {
		jmlog.Debug("minio health check failed", "error", err.Error())
		return m.classifyBackendFailure("minio", minioHostPort(m.cfg.MinIOURL), err,
			ComponentStatus{Healthy: false, LastCheck: now, Message: fmt.Sprintf("request failed: %v", err)})
	}
	m.clearLocalNetSuspect("minio")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg := fmt.Sprintf("unexpected status %d", resp.StatusCode)
		jmlog.Debug("minio health check failed", "status", resp.StatusCode)
		return ComponentStatus{Healthy: false, LastCheck: now, Message: msg}
	}
	return ComponentStatus{Healthy: true, LastCheck: now, Message: "ok"}
}

// classifyBackendFailure upgrades a generic backend-dial failure to the
// distinct MsgLocalNetworkPermission status when the failure matches the
// macOS Local Network permission-denial signature (#106 — see localnet.go
// for the exact, deliberately conservative conditions). Non-matching
// failures pass through untouched, so every existing report is preserved.
// The first tick of a suspicion streak logs a WARN with the remediation.
func (m *HealthMonitor) classifyBackendFailure(component, targetAddr string, err error, base ComponentStatus) ComponentStatus {
	if targetAddr == "" || !IsLocalNetPermissionSignature(err, targetAddr, localNetSnapshotFn()) {
		m.clearLocalNetSuspect(component)
		return base
	}
	base.Message = MsgLocalNetworkPermission

	m.mu.Lock()
	first := !m.localNetSuspected[component]
	if first {
		if m.localNetSuspected == nil {
			m.localNetSuspected = make(map[string]bool)
		}
		m.localNetSuspected[component] = true
	}
	m.mu.Unlock()
	if first {
		jmlog.Warn("backend dial blocked — macOS Local Network permission likely denied (it silently resets after every rebuild/re-sign/update)",
			"component", component,
			"target", targetAddr,
			"error", err.Error(),
			"action", "enable JuiceMount in System Settings → Privacy & Security → Local Network, then relaunch",
		)
	}
	return base
}

// clearLocalNetSuspect drops a component's permission-suspected latch so
// the next suspicion streak logs its WARN again.
func (m *HealthMonitor) clearLocalNetSuspect(component string) {
	m.mu.Lock()
	if m.localNetSuspected[component] {
		delete(m.localNetSuspected, component)
	}
	m.mu.Unlock()
}

// minioHostPort extracts "host:port" from the configured MinIO base URL so
// the #106 classifier can judge the target address. Empty on parse failure
// (classifier stays silent — conservative).
func minioHostPort(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Host
}

func (m *HealthMonitor) checkFUSE() ComponentStatus {
	return m.checkFUSEWith(productionHealthMountDeps())
}

func (m *HealthMonitor) checkFUSEWith(deps healthMountDeps) ComponentStatus {
	now := time.Now()
	if probe := m.ownedFUSESource(); probe != nil {
		evidence := probe()
		if evidence.Ready && evidence.ChildProven && evidence.ChildAlive {
			return ComponentStatus{Healthy: true, LastCheck: now, Message: "ok"}
		}
		problem := evidence.Problem
		if problem == "" {
			problem = "owned JuiceFS mount unproven or unavailable"
		}
		return ComponentStatus{Healthy: false, LastCheck: now, Message: problem}
	}

	// Check 1: a complete native snapshot proves exact macFUSE presence on
	// Darwin. An unknown observation is never a proof of absence.
	present, mountErr := healthMountPresentWith(m.cfg.FUSEPath, "macfuse", 5*time.Second, deps)
	if mountErr != nil {
		jmlog.Warn("mount table query timed out in checkFUSE", "path", m.cfg.FUSEPath)
		return ComponentStatus{Healthy: false, LastCheck: now, Message: "mount table query timed out"}
	}
	if !present {
		jmlog.Debug("fuse mount not in mount table", "path", m.cfg.FUSEPath)
		// V2.3 G0d: when the miss is the kext-approval loss, say so with the
		// remediation — "no FUSE" alone reads like a transient.
		if KextApprovalBlocked() {
			return ComponentStatus{Healthy: false, LastCheck: now,
				Message: "macFUSE not approved — System Settings → Privacy & Security → Allow, then reboot (writes buffered in spool)"}
		}
		return ComponentStatus{Healthy: false, LastCheck: now, Message: "not mounted (directory exists but no FUSE)"}
	}

	// Check 2: the exact JuiceFS service process is alive. Do not stat, read,
	// or readdir any FUSE path here: even .config incurs an uncached Redis lookup
	// on the shipping JuiceFS build, and this function runs every 10 seconds
	// forever. Redis and object-store reachability are checked independently;
	// actual user I/O feeds the NFS stall detector.
	if !isJuiceFSProcessAliveFn(m.cfg.FUSEPath) {
		jmlog.Warn("fuse mount present but JuiceFS service is not running", "path", m.cfg.FUSEPath)
		return ComponentStatus{Healthy: false, LastCheck: now, Message: "JuiceFS service not running"}
	}
	return ComponentStatus{Healthy: true, LastCheck: now, Message: "ok"}
}

// logWedgeDiagnostics captures backend RTT + process liveness at the instant a
// FUSE wedge is detected, so wedges can be correlated with backend/link events
// (the TrueNAS ConnectX flap — docs/HANDOFF_truenas_connectx_flapping.md). It is
// the diagnostic half of the Finder "not responding" investigation: a wedge
// almost always coincides with a Redis/MinIO RTT spike, and this log is the
// evidence to confirm it.
//
// QA-35 perf discipline: runs ONLY in the HealthMonitor goroutine (never on an
// NFS RPC path), probes ONLY the backend sockets + process table — NEVER the
// wedged mountpoint itself — bounds every probe, and is throttled to once per
// minute so a sustained wedge cannot spam Redis/MinIO or flood the log.
func (m *HealthMonitor) logWedgeDiagnostics(reason string) {
	m.mu.Lock()
	if !m.lastWedgeDiagAt.IsZero() && time.Since(m.lastWedgeDiagAt) < time.Minute {
		m.mu.Unlock()
		return
	}
	m.lastWedgeDiagAt = time.Now()
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	t0 := time.Now()
	redisStatus := m.checkRedis(ctx)
	redisMs := time.Since(t0).Milliseconds()
	t1 := time.Now()
	minioStatus := m.checkMinIO()
	minioMs := time.Since(t1).Milliseconds()

	jmlog.Warn("fuse wedge diagnostics",
		"reason", reason,
		"redis_ok", redisStatus.Healthy, "redis_probe_ms", redisMs, "redis_msg", redisStatus.Message,
		"minio_ok", minioStatus.Healthy, "minio_probe_ms", minioMs, "minio_msg", minioStatus.Message,
		"juicefs_alive", isJuiceFSProcessAliveFn(m.cfg.FUSEPath),
	)
}

// checkNFS verifies the kernel mount-table entry, then the mount-point stat.
// The combined probe is time-bounded; the last observed phase identifies
// how far the worker progressed without changing the health decision.
func (m *HealthMonitor) checkNFS() ComponentStatus {
	began := awakeSoFar()
	st, _ := m.checkNFSWithProbe(nfsProbeDeps{stat: os.Stat, mountTable: mountTableHas}, NFSStatTimeout)
	st.began = began
	return st
}

type nfsProbeDeps struct {
	stat       func(string) (os.FileInfo, error)
	mountTable func(string, time.Duration) (bool, error)
}

const (
	nfsProbeStat uint32 = iota
	nfsProbeMountTable
)

// The completion channel belongs to this invocation. Production ignores it;
// focused tests release held dependencies and join the original worker.
func (m *HealthMonitor) checkNFSWithProbe(deps nfsProbeDeps, timeout time.Duration) (ComponentStatus, <-chan struct{}) {
	now := time.Now()
	workerDone := make(chan struct{})
	if m.cfg.NFSMountPoint == "" {
		close(workerDone)
		return ComponentStatus{Healthy: true, LastCheck: now, Message: "not configured"}, workerDone
	}

	done := make(chan ComponentStatus, 1)
	var phase atomic.Uint32
	phase.Store(nfsProbeMountTable)
	go func() {
		defer close(workerDone)
		// The kernel's list first. A stat can hang for as long as an unmount runs,
		// and macOS takes the mount out of its list when the unmount begins. A plain
		// directory left behind after an unmount also stats fine (LB-2). On a
		// table-read failure report stale rather than not-mounted so the UI doesn't
		// offer a Mount Now that would fail against a busy mount point.
		mounted, err := deps.mountTable(m.cfg.NFSMountPoint, timeout)
		if err == nil && !mounted {
			done <- ComponentStatus{Healthy: false, LastCheck: now, Message: nfsMsgNotMounted}
			return
		}
		phase.Store(nfsProbeStat)
		_, statErr := deps.stat(m.cfg.NFSMountPoint)
		if err != nil && !os.IsNotExist(statErr) {
			done <- ComponentStatus{Healthy: false, LastCheck: now, Message: fmt.Sprintf("stale: mount table unreadable: %v", err), nfsObserverUnavailable: true}
			return
		}
		if err := statErr; err != nil {
			if os.IsNotExist(err) {
				// Mount-point directory gone — nothing is mounted there, also when the
				// list could not be read.
				// Distinct from "stale" so the UI can offer "Mount Now"
				// (LB-2 state honesty) instead of a generic fault, and so
				// the absent-mount recovery (#93) can key on it.
				done <- ComponentStatus{Healthy: false, LastCheck: now, Message: nfsMsgNotMounted}
				return
			}
			jmlog.Debug("nfs stat failed", "mount_point", m.cfg.NFSMountPoint, "error", err.Error())
			done <- ComponentStatus{Healthy: false, LastCheck: now, Message: fmt.Sprintf("stale: %v", err)}
			return
		}
		done <- ComponentStatus{Healthy: true, LastCheck: now, Message: "ok"}
	}()

	select {
	case st := <-done:
		// A resolved probe (success OR a genuine error/ENOTCONN from the inner
		// goroutine) is authoritative — return it verbatim. The busy-suppression
		// below covers ONLY the TIMEOUT branch, never a real error.
		return st, workerDone
	case <-time.After(timeout):
		observedPhase := "stat"
		message := "unresponsive (stat timeout)"
		if phase.Load() == nfsProbeMountTable {
			observedPhase = "mount_table"
			message = "unresponsive (mount table timeout)"
		} else if mounted, err := deps.mountTable(m.cfg.NFSMountPoint, timeout); err == nil && !mounted {
			// The mount left the list during a stat without an answer: an unmount
			// began, and the stat waits for its end, or macOS has given it up.
			return ComponentStatus{Healthy: false, LastCheck: now, Message: nfsMsgNotMounted, nfsWentSilent: true}, workerDone
		}
		// #89 online busy-suppression (same rationale as checkFUSE): an NFS stat
		// that TIMES OUT while a heavy ingest is draining is the drain saturating
		// the FUSE queue behind the NFS layer — BUSY, not stale. Suppress the
		// degraded report so a legitimate ingest doesn't surface as "mount
		// losing communication". TIMEOUT-only: a resolved error/ENOTCONN takes
		// the `case st := <-done` branch above and still degrades.
		if m.busyIngesting() {
			jmlog.Info("nfs probe slow but drain in flight (busy, heavy ingest) — not flagging stale",
				"mount_point", m.cfg.NFSMountPoint, "timeout_ms", timeout.Milliseconds(), "phase", observedPhase)
			return ComponentStatus{Healthy: true, LastCheck: now, Message: "busy (heavy ingest)"}, workerDone
		}
		jmlog.Warn("nfs mount unresponsive (probe timed out)",
			"mount_point", m.cfg.NFSMountPoint,
			"timeout_ms", timeout.Milliseconds(), "phase", observedPhase,
		)
		return ComponentStatus{Healthy: false, LastCheck: now, Message: message,
			nfsObserverUnavailable: observedPhase == "mount_table"}, workerDone
	}
}

// mountTableHas reports exact NFS presence, not ownership or retirement
// authority. Native observer errors stay unknown for recovery routing.
func mountTableHas(path string, timeout time.Duration) (bool, error) {
	return healthMountPresent(path, "nfs", timeout)
}
