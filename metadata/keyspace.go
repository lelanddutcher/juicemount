package metadata

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/redis/go-redis/v9"
)

// ============================================================================
// Redis keyspace-notification push (FOREIGN-write fast path).
//
// THE PROBLEM this solves: the authoritative full-tree Lua SCAN
// (syncMetadata) was running every 30s, taking 87-178s over cellular and
// finding zero changes ~93% of the time — saturating the link and killing
// navigation. THE FIX: subscribe to Redis keyspace notifications so only
// CHANGED directories are pushed, and incrementally reconcile just those
// dirs (one HGETALL each). The full SCAN demotes to a rare, class-gated
// backstop.
//
// This path is COMPLEMENTARY to:
//   - the self-write juicemount:metadata pub/sub (subscribeLoop/applyEvent),
//     which covers ONLY JuiceMount's own writes (nfs/handler.go publishEvent);
//   - the periodic full SCAN (reconcileLoop/syncMetadata), which remains the
//     sole source of truth and the convergence backstop.
//
// FAILURE MODEL: Redis keyspace notifications are fire-and-forget pub/sub —
// NO buffering, NO replay, NO ack. Any event published while we are
// disconnected, mid-reconnect, or not-yet-subscribed is permanently lost.
// Therefore push is an ACCELERATOR, never the sole source of truth.
// Convergence is guaranteed by three mandatory backstops:
//   (A) startup blocking SyncOnce() (cbridge.go) establishes the baseline;
//   (B) every (re)connect runs PSUBSCRIBE-then-full-SCAN gap-fill;
//   (C) a rare, class-gated periodic SCAN (backstopNanos) defends against
//       silently-dropped events, half-open TCP, and unmapped schema ops.
//
// Idempotency underpins all of it: reconcileDir and syncMetadata both
// upsert-by-path comparing mtime/size/inode before any write, so
// subscribe-before-SCAN double-processing and DEGRADED<->ENABLED flapping
// are harmless.
// ============================================================================

// keyspaceEngagement is the state of the keyspace-push subsystem.
type keyspaceEngagement int32

const (
	keyspaceDisabled keyspaceEngagement = iota // not engaged: classic 30s SCAN
	keyspaceEnabled                            // push carrying deltas, backstop long
	keyspaceDegraded                           // was enabled, subscription dropped; 30s SCAN until back
)

func (e keyspaceEngagement) String() string {
	switch e {
	case keyspaceEnabled:
		return "ENABLED"
	case keyspaceDegraded:
		return "DEGRADED"
	default:
		return "DISABLED"
	}
}

// KeyspacePushEnabled reports whether keyspace-notification push is enabled.
// It defaults ON: the release contract is baseline SCAN, then PSUBSCRIBE-driven
// deltas with a rare authoritative backstop — not a full-tree polling loop.
// JM_METADATA_KEYSPACE_PUSH=0 is the explicit rollback switch. A Redis server
// whose notify-keyspace-events flags are insufficient is detected at runtime
// and safely falls back to the configured periodic SCAN.
func KeyspacePushEnabled() bool {
	return os.Getenv("JM_METADATA_KEYSPACE_PUSH") != "0"
}

func (rc *RedisClient) keyspacePushEnabled() bool {
	return KeyspacePushEnabled()
}

// ----------------------------------------------------------------------------
// Class-gating signal hooks.
//
// metadata must not import health/ (and bridge holds the NetWatcher +
// Reachability instances), so the class signals are injected as function
// hooks set once at startup from bridge — mirroring the existing lstatFnPtr
// injection idiom in redis.go. When unset, class-gating degrades to a safe
// default band derived from JM_WAN_MODE alone.
// ----------------------------------------------------------------------------

var (
	keyspaceSignalMu sync.RWMutex
	// activeIfaceFn returns the current active interface NAME (e.g. "en21",
	// "en0", "utun4"). Set from bridge to NetWatcher.ActiveInterface.
	activeIfaceFn func() string
	// reachableFn reports backend reachability. Set from bridge to
	// globalReach.Reachable.
	reachableFn func() bool
)

// SetClassSignals wires the link-class signals used to gate the rare-backstop
// cadence and the coalescer's debounce/burst behavior. Called once at startup
// from bridge after NetWatcher + Reachability exist. Either argument may be
// nil; a nil signal simply isn't consulted (the gating falls back to its
// JM_WAN_MODE-only default).
func SetClassSignals(activeIface func() string, reachable func() bool) {
	keyspaceSignalMu.Lock()
	activeIfaceFn = activeIface
	reachableFn = reachable
	keyspaceSignalMu.Unlock()
}

// linkClass is a coarse band derived from the active interface name, matching
// the SAME rules NetWatcher.detectActiveInterface uses (health/netwatch.go).
type linkClass int

const (
	classLAN    linkClass = iota // ethernet (en* != en0, eth*) — fastest
	classWiFi                    // en0 on macOS
	classTunnel                  // utun*/tailscale0, OR JM_WAN_MODE=1 (cellular/WAN)
)

func (c linkClass) String() string {
	switch c {
	case classLAN:
		return "lan"
	case classWiFi:
		return "wifi"
	default:
		return "tunnel"
	}
}

// currentLinkClass derives the link class from the active interface name band
// (same rules as health/netwatch.go detectActiveInterface) plus the coarse
// JM_WAN_MODE override. JM_WAN_MODE=1 always forces the tunnel/cellular band
// (the loosest, link-sparing) regardless of interface — it is the explicit
// "treat this as metered WAN" flag.
func currentLinkClass() linkClass {
	if os.Getenv("JM_WAN_MODE") == "1" {
		return classTunnel
	}
	keyspaceSignalMu.RLock()
	fn := activeIfaceFn
	keyspaceSignalMu.RUnlock()
	if fn == nil {
		// No interface signal wired — default to WiFi: snappier than tunnel
		// but not as aggressive as assuming wired LAN.
		return classWiFi
	}
	name := fn()
	switch {
	case (strings.HasPrefix(name, "en") && name != "en0") || strings.HasPrefix(name, "eth"):
		return classLAN
	case name == "en0":
		return classWiFi
	case strings.HasPrefix(name, "utun") || name == "tailscale0":
		return classTunnel
	default:
		// Unknown band — be conservative (treat like WiFi, not LAN).
		return classWiFi
	}
}

// reachableNow reports backend reachability via the injected hook. If no hook
// is wired it optimistically returns true (the keyspace read loop's own
// read-error detection still drives reconnect).
func reachableNow() bool {
	keyspaceSignalMu.RLock()
	fn := reachableFn
	keyspaceSignalMu.RUnlock()
	if fn == nil {
		return true
	}
	return fn()
}

// backstopForClass returns the long safety-audit interval used when the
// subscription is ENABLED+healthy. Push is the live path: after the initial
// baseline, routine directory changes must arrive through PSUBSCRIBE rather
// than a recurring full-tree poll. A healthy 380k-entry mirror used to be
// re-read every 15-20 minutes even when push was demonstrably delivering. On a
// cellular link that periodic audit competed with Finder for hundreds of
// seconds and made the online mount feel worse than its recalled offline
// mirror. The safety audit is therefore daily for every class. It still guards
// against a silently missed event, while a detected subscription drop snaps
// immediately to the short fallback cadence in setEngagement.
// reconcileBackstopOverride forces the demoted periodic-SCAN backstop to a
// caller-chosen interval for ALL link classes when JM_RECONCILE_BACKSTOP_SEC is a
// positive integer. Field-tuning kill switch per the cellular-revert-safety
// doctrine (env-overridable + logged; record changes in docs/TUNING/REVERT_LOG.md).
// 0 / unset keeps the class-gated defaults below.
func reconcileBackstopOverride() (time.Duration, bool) {
	if v := os.Getenv("JM_RECONCILE_BACKSTOP_SEC"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Second, true
		}
	}
	return 0, false
}

// backstopForClass returns the DEMOTED periodic full-SCAN cadence used while
// keyspace-push is engaged. The push (real-time per-dir d-key reconcile) is the
// live path; this SCAN is only a missed-event safety net, so it is a long
// interval. SAFETY: if push DROPS, keyspaceLoop calls setEngagement(degraded)
// which resets the cadence to DefaultReconcileInterval (30s) until push
// re-engages — so a long value here only ever applies WHILE PUSH IS HEALTHY,
// and a real outage still converges fast on reconnect.
//
// Lengthened to 24h for the RC cellular acceptance gate: the shipped client
// proves subscription health, re-subscribes with a gap-fill on disconnect, and
// incrementally reconciles every changed directory. A frequent full SCAN while
// that feed is healthy is polling by another name. Tunable live via
// JM_RECONCILE_BACKSTOP_SEC.
func backstopForClass(c linkClass) time.Duration {
	if d, ok := reconcileBackstopOverride(); ok {
		return d
	}
	_ = c // all healthy classes use the same non-interactive safety-audit floor
	return 24 * time.Hour
}

// unknownAncestorSyncMin is the global floor between full-SCAN promotions
// from the unknown-ancestor path (reconcileDir). Env override
// JM_UNKNOWN_ANCESTOR_SYNC_SEC. See noteUnknownAncestor.
// unknownAncestorScanOnWAN restores the pre-fix behavior: promote a full SCAN
// for an unknown ancestor even on a high-latency link. Off by default.
func unknownAncestorScanOnWAN() bool {
	return os.Getenv("JM_UNKNOWN_ANCESTOR_SCAN_ON_WAN") == "1"
}

func unknownAncestorSyncMin() time.Duration {
	if raw := os.Getenv("JM_UNKNOWN_ANCESTOR_SYNC_SEC"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			return time.Duration(n) * time.Second
		}
	}
	return 10 * time.Minute
}

// unknownAncestorSeenCap bounds the seen-inode set. On overflow the set
// resets wholesale — worst case each accumulated inode earns ONE more
// (rate-limited) promotion round, then re-suppresses.
const unknownAncestorSeenCap = 65536

// noteUnknownAncestor handles a dir event whose inode the mirror doesn't
// hold. First sighting of an inode → promote to a full SCAN, but never more
// than one promotion per unknownAncestorSyncMin globally. Repeat sightings
// (the permanent steady state for scan-filtered farm namespaces, which the
// promoted SCAN can never establish) are dropped with a counter that logs
// every 1000 drops.
func (rc *RedisClient) noteUnknownAncestor(dirInode uint64) {
	rc.unknownAncestorMu.Lock()
	if rc.unknownAncestorSeen == nil {
		rc.unknownAncestorSeen = make(map[uint64]struct{})
	}
	if _, seen := rc.unknownAncestorSeen[dirInode]; seen {
		rc.unknownAncestorDrops++
		drops := rc.unknownAncestorDrops
		rc.unknownAncestorMu.Unlock()
		if drops%1000 == 1 {
			jmlog.Info("metadata keyspace push: unknown-ancestor events suppressed (scan-filtered namespace churn — farm output)",
				"dropped_total", drops)
		}
		return
	}
	if len(rc.unknownAncestorSeen) >= unknownAncestorSeenCap {
		rc.unknownAncestorSeen = make(map[uint64]struct{})
	}
	rc.unknownAncestorSeen[dirInode] = struct{}{}
	now := time.Now()
	allowed := now.Sub(rc.unknownAncestorLastSync) >= unknownAncestorSyncMin()
	if allowed {
		rc.unknownAncestorLastSync = now
	}
	rc.unknownAncestorMu.Unlock()

	// HIGH-LATENCY LINKS NEVER PAY FOR A PROMOTED SCAN.
	//
	// The once-per-inode dedup above bounds REPEATS, not ARRIVALS. The farm
	// mints a new derivative directory per asset under .juicemount/…, a
	// namespace the mirror deliberately never holds (#78), so each one is a
	// brand-new unknown inode and earns its own promotion. Observed on a real
	// cellular link 2026-07-29: NINE promotions in twelve hours, every one a
	// different inode — a full-tree SCAN over a phone tunnel, roughly hourly,
	// which is precisely the "index rebuilding for seemingly no reason" the
	// user reports. The 10-minute rate limit permits up to six an hour.
	//
	// A full SCAN is the most expensive thing this client can do and, for the
	// filtered namespace that triggers it, it CANNOT establish the ancestor —
	// the comment at the call site says so. On a far link that is pure cost.
	// Defer to the class backstop, which already guarantees eventual
	// convergence for anything deferred here (see keyspaceBackstop). On a
	// LAN, promotion is cheap and behavior is unchanged.
	//
	// High latency is sufficient, but it is not necessary: a phone hotspot
	// behind a nearby VPN hop can report a 5 ms startup RTT while every byte is
	// billed and the full SCAN still saturates the physical link. Treat an
	// active tunnel route as link-sparing too. LAN/Wi-Fi promotion is unchanged.
	// Kill switch JM_UNKNOWN_ANCESTOR_SCAN_ON_WAN=1 restores unconditional
	// promotion.
	link := currentLinkClass()
	if allowed && (link == classTunnel || netprofile.Default().HighLatency()) && !unknownAncestorScanOnWAN() {
		jmlog.Info("metadata keyspace push: unknown ancestor — SKIPPING promoted SCAN on a remote/metered route (backstop will converge)",
			"inode", dirInode, "link_class", link.String())
		return
	}

	if allowed {
		jmlog.Info("metadata keyspace push: unknown ancestor — promoting ONE full SCAN (rate-limited)",
			"inode", dirInode)
		rc.keyspaceTriggerSync()
	} else {
		jmlog.Debug("metadata keyspace push: unknown ancestor deferred to backstop (promotion rate-limited)",
			"inode", dirInode)
	}
}

// scanContextTimeout returns the wall-clock budget for ONE full-SCAN reconcile
// attempt (syncMetadata's context deadline around the SCAN batch loop).
//
// G7 (task #80): the budget was a fixed 120s. On a degraded cellular relay the
// full SCAN needs ~200-300s, so EVERY attempt died with "redis SCAN batch:
// context deadline exceeded" (live 2026-07-01: 31 consecutive failures over
// 3h), each one saturating the metered link for the full 120s first. Class
// gate, same accessor as the backstop/coalescer/G6 gating:
//
//   - LAN / WiFi        → 120s (byte-identical to the historical fixed budget)
//   - tunnel / cellular → 300s (utun*/tailscale0/JM_WAN_MODE=1 — enough for the
//     observed ~200-300s slow-link SCAN to actually finish)
//
// Env override JM_SCAN_TIMEOUT_SEC: a positive integer forces that budget (in
// seconds) for ALL classes — field-tuning kill switch per the cellular-revert
// doctrine (docs/TUNING/REVERT_LOG.md). 0 / unset / garbage keeps the class
// logic. Read per call so it can be flipped live.
func scanContextTimeout() time.Duration {
	if v := os.Getenv("JM_SCAN_TIMEOUT_SEC"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	if currentLinkClass() == classTunnel {
		return 300 * time.Second
	}
	return 120 * time.Second
}

// coalescerTuning bundles the class-gated debounce/burst parameters.
type coalescerTuning struct {
	debounce     time.Duration // quiet-period before flushing a batch
	maxWait      time.Duration // hard ceiling from first event in a batch to flush
	burstCeiling int           // distinct dirs above which we promote to one full SCAN
}

// largeDirPacingThreshold is the direct-child count at or above which
// inodeCoalescer gives a directory its own wider debounce/maxWait window so
// sustained renders into a 50,000-file folder coalesce into fewer HGETALLs
// without delaying small folders or urgent requests (HurryFolder). Package var
// so unit tests can exercise large-dir pacing without creating 5,000 rows.
var largeDirPacingThreshold = 5000

// largeDirTuningForClass smoothly scales coalescer debounce and maxWait
// linearly from 1x at largeDirPacingThreshold (5k) to 10x (50k+), capped per
// link class:
//   - LAN:    1s..2s debounce, 5s..10s maxWait
//   - WiFi:   2s..4s debounce, 8s..20s maxWait
//   - Tunnel: 4s..8s debounce, 12s..30s maxWait
func largeDirTuningForClass(c linkClass, count int) (debounce, maxWait time.Duration) {
	thresh := largeDirPacingThreshold
	if thresh <= 0 {
		thresh = 1
	}
	span := 9 * thresh
	num := count - thresh
	if num < 0 {
		num = 0
	}
	if num > span {
		num = span
	}
	lerp := func(lo, hi time.Duration) time.Duration {
		return lo + (hi-lo)*time.Duration(num)/time.Duration(span)
	}
	switch c {
	case classLAN:
		return lerp(time.Second, 2*time.Second), lerp(5*time.Second, 10*time.Second)
	case classWiFi:
		return lerp(2*time.Second, 4*time.Second), lerp(8*time.Second, 20*time.Second)
	default: // tunnel / cellular
		return lerp(4*time.Second, 8*time.Second), lerp(12*time.Second, 30*time.Second)
	}
}

// tuningForClass returns the coalescer parameters for a link class: tighter on
// LAN (snappier UX), looser on tunnel/cellular (fewer, larger batches to spare
// the metered link).
func tuningForClass(c linkClass) coalescerTuning {
	switch c {
	case classLAN:
		return coalescerTuning{debounce: 200 * time.Millisecond, maxWait: 2 * time.Second, burstCeiling: 200}
	case classWiFi:
		return coalescerTuning{debounce: 400 * time.Millisecond, maxWait: 3 * time.Second, burstCeiling: 200}
	default: // tunnel / cellular
		return coalescerTuning{debounce: 1500 * time.Millisecond, maxWait: 5 * time.Second, burstCeiling: 200}
	}
}

// ----------------------------------------------------------------------------
// Engagement state + connected-state freshness.
// ----------------------------------------------------------------------------

// setEngagement records the engagement state and adjusts the backstop cadence.
// ENABLED + backend reachable -> long class-gated interval; anything else ->
// the config cadence / DefaultReconcileInterval (30s) so the periodic SCAN
// resumes as the authoritative fallback. We never go long while the backend is
// known unreachable: an unreachable backend means push delivery has stopped, so
// the SCAN must stay frequent enough to converge fast on reconnect.
//
// The actual backstop value is computed by resolveBackstop, the SINGLE
// precedence resolver shared with SetReconcileInterval (#90). setEngagement's
// only extra job is to RECORD the new engagement state (rc.engaged) so a later
// config change can re-derive with the same precedence.
func (rc *RedisClient) setEngagement(e keyspaceEngagement) {
	rc.engaged.Store(int32(e))
	rc.resolveBackstop("engagement=" + e.String())
}

// resolveBackstop computes the live periodic-SCAN backstop with the #90
// precedence and stores it into backstopNanos, logging every ACTUAL change
// (old->new + reason) so a future 900->300 collapse can never hide.
//
// Precedence (highest first):
//  1. JM_RECONCILE_BACKSTOP_SEC env override — folded INTO backstopForClass via
//     reconcileBackstopOverride, so it wins for every class in the ENABLED path.
//     (In the non-ENABLED path we also honor it explicitly, so the field-tuning
//     kill switch wins regardless of engagement.)
//  2. push ENABLED + backend reachable -> max(classBackstop, configReconcile):
//     the config seed can only LENGTHEN the push-mode backstop, never shorten it
//     below the class-gated floor. This is the crux of #90 — the 300s config seed
//     used to clobber the 900s class value straight into backstopNanos.
//  3. otherwise (DISABLED / DEGRADED / ENABLED-but-unreachable) -> the config
//     cadence drives the SCAN directly (config, else DefaultReconcileInterval).
//     This is the non-push authoritative fallback, so the LB-4 preference still
//     applies when push isn't carrying deltas.
//
// reason is a short tag (e.g. "config", "engagement=ENABLED") threaded into the
// change log so the driver of each transition is auditable.
func (rc *RedisClient) resolveBackstop(reason string) {
	e := keyspaceEngagement(rc.engaged.Load())
	cfg := time.Duration(rc.configReconcileNanos.Load())

	var next time.Duration
	if e == keyspaceEnabled && reachableNow() {
		// Precedence 1+2. backstopForClass already short-circuits to the
		// JM_RECONCILE_BACKSTOP_SEC override when set, so that override wins here.
		classBackstop := backstopForClass(currentLinkClass())
		next = classBackstop
		if cfg > next {
			// The config seed can only LENGTHEN the push-mode backstop.
			next = cfg
		}
	} else {
		// Precedence 1+3. The env override (highest precedence) still wins even
		// off the push path; otherwise the config cadence drives the SCAN, else
		// the 30s default.
		if d, ok := reconcileBackstopOverride(); ok {
			next = d
		} else if cfg > 0 {
			next = cfg
		} else if e == keyspaceDegraded {
			next = rc.degradedInterval()
		} else {
			next = DefaultReconcileInterval
		}
	}

	old := time.Duration(rc.backstopNanos.Swap(int64(next)))
	if old != next {
		jmlog.Info("metadata reconcile backstop changed",
			"old_sec", old.Seconds(), "new_sec", next.Seconds(),
			"reason", reason, "engaged", e.String(),
			"class", currentLinkClass().String(),
			"config_sec", cfg.Seconds())
		if rc.backstopChangedCh != nil {
			select {
			case rc.backstopChangedCh <- struct{}{}:
			default:
			}
		}
	}
}

// markKeyspaceConnected/Disconnected keep rc.connected/lastReconnect/
// lastDisconnect fresh from the keyspace loop's own transitions. With the
// full SCAN now rare, doReconcile (the only other writer of these fields)
// runs infrequently, so RecentlyDegraded() — which gates the prune
// skipIncrement and the nfs phantom-purge — would otherwise read stale data.
// These mirror doReconcile's bookkeeping exactly, under rc.mu.
func (rc *RedisClient) markKeyspaceConnected() {
	rc.mu.Lock()
	if !rc.connected {
		rc.connected = true
		rc.lastReconnect = time.Now()
	}
	rc.mu.Unlock()
}

func (rc *RedisClient) markKeyspaceDisconnected() {
	rc.mu.Lock()
	if rc.connected {
		rc.connected = false
		rc.lastDisconnect = time.Now()
	}
	rc.mu.Unlock()
}

// ----------------------------------------------------------------------------
// Availability detection: does this Redis publish the notifications we need?
// ----------------------------------------------------------------------------

// keyspaceNotifySufficient reports whether a notify-keyspace-events flags
// string is sufficient for the d-key push to function. We require the keyspace
// channel family (K) AND coverage of hash + generic verbs — either via 'A'
// (all classes) or explicitly both 'g' (generic: DEL/RENAME) and 'h' (hash:
// HSET/HDEL).
func keyspaceNotifySufficient(flags string) bool {
	return strings.Contains(flags, "K") &&
		(strings.Contains(flags, "A") ||
			(strings.Contains(flags, "g") && strings.Contains(flags, "h")))
}

// keyspaceNotifyWant is the notify-keyspace-events value the self-heal path
// (JM_KEYSPACE_AUTOCONFIG) writes when the NAS has it unset/insufficient. "KEA"
// = Keyspace + Keyevent + All-classes — the canonical "enable everything" that
// keyspaceNotifySufficient accepts; the extra classes cost negligible publish
// overhead on a dedicated metadata Redis and we only PSUBSCRIBE :d*.
const keyspaceNotifyWant = "KEA"

// probeKeyspaceConfig runs CONFIG GET notify-keyspace-events and reports
// whether the live config is sufficient, along with the raw flags string for
// logging. On any error it returns (false, "") — fail safe to DISABLED.
func (rc *RedisClient) probeKeyspaceConfig(ctx context.Context) (sufficient bool, flags string) {
	sufficient, flags, _ = rc.readKeyspaceConfig(ctx)
	return sufficient, flags
}

func (rc *RedisClient) readKeyspaceConfig(ctx context.Context) (sufficient bool, flags string, err error) {
	if rc.testProbeKeyspaceConfig != nil {
		sufficient, flags = rc.testProbeKeyspaceConfig(ctx)
		return sufficient, flags, nil
	}
	vals, err := rc.redisDB().ConfigGet(ctx, "notify-keyspace-events").Result()
	if err != nil {
		return false, "", err
	}
	flags = vals["notify-keyspace-events"]
	return keyspaceNotifySufficient(flags), flags, nil
}

// feedStepTimeout bounds each question that opening a session asks. On a
// connection that died in silence the client's own limit is 60 s. A variable
// for tests.
var feedStepTimeout = 10 * time.Second

// isRedisReply reports that the server answered, with an error (for example
// that this user may not read the setting).
func isRedisReply(err error) bool {
	var reply redis.Error
	return errors.As(err, &reply)
}

// ----------------------------------------------------------------------------
// keyspaceLoop: the subscriber goroutine.
// ----------------------------------------------------------------------------

// keyspaceLoop owns the PSUBSCRIBE on __keyspace@<db>__:d* and the inode
// coalescer. It mirrors subscribeLoop's retry idiom: run runKeyspaceSubscribe,
// and on return (subscription lost) reset the backstop to 30s, sleep 2s, retry.
func (rc *RedisClient) keyspaceLoop() {
	jmlog.Info("metadata keyspace push: loop starting (default-on; JM_METADATA_KEYSPACE_PUSH=0 disables)")
	for {
		select {
		case <-rc.stopCh:
			return
		default:
		}

		backend, _, _ := rc.backendAdmission()
		established := rc.runKeyspaceSubscribe()
		if established {
			// Before the state says so: whoever sees DEGRADED also sees the
			// gap (feedWillAsk).
			feedGaps.Add(1)
			rc.noteFeedGap(time.Now())
		}

		// Reset the backstop to 30s so the periodic SCAN resumes as the fallback
		// BEFORE the retry sleep (regardless of how this iteration ended).
		rc.setEngagement(keyspaceDegraded)

		// Only mark the connection DEGRADED (which makes RecentlyDegraded report
		// true, gating the QA-30 prune skipIncrement and the NFS phantom-purge)
		// when a subscription was ACTUALLY established this iteration and then
		// dropped. If we never subscribed — notify-keyspace-events insufficient
		// (the live NAS today with the kill switch on), URL parse error, or
		// PSUBSCRIBE failure — Redis itself is still healthy and reachable, so
		// flipping connected=false here would wrongly suppress legitimate
		// prune/purge work and fight the reconcileLoop (which sets
		// connected=true). See EDGE Bug B. The same holds when only the feed's
		// connection was cut and Redis answers other commands.
		if established && (!rc.backendAdmitted(backend) || !rc.backendAnswers()) {
			rc.markKeyspaceDisconnected()
		}

		select {
		case <-rc.stopCh:
			return
		case <-time.After(feedRetryPause):
			jmlog.Info("metadata keyspace push: reconnecting")
		}
	}
}

// runKeyspaceSubscribe establishes the PSUBSCRIBE, runs the gap-fill SCAN, and
// pumps events into the coalescer until the subscription drops or stop fires.
// It returns true iff a subscription was ACTUALLY established (PSUBSCRIBE
// confirmed) this iteration — keyspaceLoop uses that to decide whether to mark
// the connection DEGRADED on return (EDGE Bug B: never flip connected=false on
// a healthy-but-unconfigured NAS where we never subscribed).
//
// CRITICAL ORDERING (subscribe-before-SCAN): establish the PSUBSCRIBE FIRST,
// confirm it active, START draining its channel into the coalescer, THEN run
// the full gap-fill SCAN. Events landing during the SCAN are coalesced and
// double-processed (idempotent upsert — harmless) but NONE are lost. We do NOT
// flip to ENABLED (and the backstop does NOT go long) until the gap-fill SCAN
// has actually COMPLETED successfully — otherwise push would be trusted, and
// the 30s SCAN demoted to the rare backstop, before the gap-fill that closes
// the "events lost while disconnected" hole has run (EDGE Bug C). This fires on
// initial connect AND every reconnect — a reconnect is the only window the
// subscriber was ever absent.
func (rc *RedisClient) runKeyspaceSubscribe() (established bool) {
	generation, changed, admitted := rc.backendAdmission()
	if !admitted {
		return false
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Monitor stopCh to cancel the subscription context.
	go func() {
		select {
		case <-rc.stopCh:
			cancel()
		case <-changed:
			cancel()
		case <-ctx.Done():
		}
	}()

	// Derive the db from the URL — NEVER hardcode @0. Subscribing to the
	// wrong db silently receives ZERO events while appearing healthy.
	_, db, err := ParseRedisURL(rc.redisURL)
	if err != nil {
		jmlog.Warn("metadata keyspace push: cannot parse redis URL, disabling", "error", err.Error())
		return false
	}

	// Re-probe CONFIG on every (re)connect — the NAS config can change under
	// an app update. Insufficient -> DISABLED: do not subscribe, let the 30s
	// SCAN run. Returning here exits runKeyspaceSubscribe; keyspaceLoop will
	// retry in 2s and re-probe (cheap), so a later NAS enablement is picked up.
	probeCtx, probed := context.WithTimeout(ctx, feedStepTimeout)
	sufficient, flags, probeErr := rc.readKeyspaceConfig(probeCtx)
	probed()
	if probeErr != nil && !isRedisReply(probeErr) {
		// No answer says nothing about the setting. Try again in 2 s, not in
		// 60 s: the link may be back by then.
		jmlog.Info("metadata keyspace push: the server does not answer", "error", probeErr.Error())
		return false
	}
	if !sufficient {
		// SELF-HEAL (2026-07-10): the perpetual 30s SCAN over a slow/cellular
		// link — root cause of "index rebuild takes 10 minutes" — is caused by
		// the NAS Redis simply not having notify-keyspace-events enabled (its
		// default is off, and a Redis started without a config file loses any
		// manual CONFIG SET on restart). Rather than passively fall back to
		// SCAN forever, ENABLE the feature we need: CONFIG SET the flags
		// ourselves (best-effort) and re-probe. This is our own dedicated
		// metadata Redis, the flag only affects our own d-key subscription, and
		// it makes push work on any fresh NAS with zero manual setup + survive a
		// Redis restart (we re-set on every reconnect). Kill switch
		// JM_KEYSPACE_AUTOCONFIG=0 restores the passive-fallback behavior; a SET
		// that fails (ACL/read-only) just falls through to the 30s SCAN as before.
		if os.Getenv("JM_KEYSPACE_AUTOCONFIG") != "0" {
			cfgCtx, cfgCancel := context.WithTimeout(ctx, feedStepTimeout)
			if err := rc.redisDB().ConfigSet(cfgCtx, "notify-keyspace-events", keyspaceNotifyWant).Err(); err != nil {
				jmlog.Info("metadata keyspace push: auto-enable CONFIG SET failed (staying on SCAN)",
					"error", err.Error(), "want", keyspaceNotifyWant)
			} else {
				sufficient, flags = rc.probeKeyspaceConfig(cfgCtx)
				if sufficient {
					jmlog.Info("metadata keyspace push: auto-enabled notify-keyspace-events (self-heal)",
						"flags", flags, "db", db)
				}
			}
			cfgCancel()
		}
	}
	if !sufficient {
		rc.setEngagement(keyspaceDisabled)
		jmlog.Info("metadata keyspace push: notify-keyspace-events insufficient, staying on 30s SCAN",
			"flags", flags, "db", db)
		// Sleep here (interruptible) so we don't hot-loop CONFIG GET every 2s
		// forever on an un-reconfigured NAS.
		if rc.testBeforeConfigBackoff != nil {
			rc.testBeforeConfigBackoff()
		}
		select {
		case <-rc.stopCh:
		case <-ctx.Done():
		case <-time.After(60 * time.Second):
		}
		return false
	}

	pattern := "__keyspace@" + strconv.Itoa(db) + "__:d*"
	prefix := "__keyspace@" + strconv.Itoa(db) + "__:" // strip to get the bare key (e.g. "d732093")

	// File attribute push (keyspace_attr.go): a peer's write to an existing
	// file changes only its i{inode} key, never a d key. Subscribed on the same
	// connection when the server publishes string-class events.
	patterns := []string{pattern}
	attrCtx, attrCancel := context.WithTimeout(ctx, feedStepTimeout)
	attrOn := AttrPushEnabled() && rc.ensureAttrNotify(attrCtx, flags)
	attrCancel()
	if attrOn {
		patterns = append(patterns, prefix+"i*")
	}

	subCtx, subCancel := context.WithTimeout(ctx, feedStepTimeout)
	sub := rc.redisDB().PSubscribe(subCtx, patterns...)
	stopSub := context.AfterFunc(ctx, func() { _ = sub.Close() })
	defer stopSub()
	defer sub.Close()
	defer rc.noAttrFeed.Store(false)

	// Confirm the subscription is actually active before the gap-fill SCAN.
	// Receive() blocks for the subscription confirmation; a failure here means
	// PSUBSCRIBE never took effect, so we must NOT mark ENABLED or report
	// established.
	_, subErr := sub.ReceiveTimeout(subCtx, feedStepTimeout)
	subCancel()
	if subErr != nil {
		jmlog.Warn("metadata keyspace push: PSUBSCRIBE failed", "error", subErr.Error(), "pattern", pattern)
		return false
	}
	if !rc.backendAdmitted(generation) {
		return false
	}

	rc.markKeyspaceConnected()
	rc.noAttrFeed.Store(!attrOn)
	jmlog.Info("metadata keyspace push: subscribed", "pattern", pattern, "attr_push", attrOn, "flags", flags, "class", currentLinkClass().String())

	// Start draining the subscription channel into the coalescer IMMEDIATELY —
	// before the gap-fill SCAN — so events arriving during the (cellular: long)
	// SCAN are coalesced rather than backing up in the connection buffer, and so
	// none are lost. The coalescer's reconcileDir is idempotent w.r.t. the SCAN.
	co := newInodeCoalescer(rc)
	co.backendGeneration = generation
	defer co.stop()
	var attrCo *inodeCoalescer
	if attrOn {
		attrCo = rc.newAttrCoalescer(generation)
		defer attrCo.stop()
	}

	// Wire reconcileDir's new-subtree discovery back into THIS coalescer (the
	// B4' burst-ordering fix): a newly-discovered child dir is requeued so a
	// burst-created tree mirrors completely, not just its top level. Cleared
	// before co.stop() runs (defers are LIFO) so SCAN/pinwarm reconciles never
	// recurse through a dead coalescer; co.add's stopped-guard double-covers.
	requeue := requeueFunc(co.add)
	rc.keyspaceRequeue.Store(&requeue)
	defer rc.keyspaceRequeue.Store(nil)
	urgent := requeueFunc(co.addNow)
	rc.keyspaceUrgent.Store(&urgent)
	defer rc.keyspaceUrgent.Store(nil)
	rc.dirFeed.Store(co) // requests wait for its reads (fresh_folder.go)
	defer rc.dirFeed.Store(nil)
	if attrCo != nil {
		attrRequeue := requeueFunc(attrCo.add)
		rc.attrRequeue.Store(&attrRequeue)
		defer rc.attrRequeue.Store(nil)
		rc.forgetRights() // changes before this feed were not seen
	}
	// Paths deferred while owned during the gap reach this session.
	rc.resumeOwnedDeferrals()

	// Read the previous session's seal before opening this one. The durable
	// guard must exist before the first notification is consumed.
	skipBootGapFill := rc.shouldSkipBootGapFill()
	session, err := rc.openPushSession()
	if err != nil {
		jmlog.Warn("metadata keyspace push: cannot persist dirty session", "error", err.Error())
		return true
	}
	if !rc.backendAdmitted(generation) {
		rc.closePushSession(session, false)
		return true
	}
	rc.noteFeedSession(time.Now())
	bootToken := rc.scanToken()
	defer func() {
		stopping := false
		select {
		case <-rc.stopCh:
			stopping = true
		default:
		}
		rc.closePushSession(session, stopping && keyspaceEngagement(rc.engaged.Load()) == keyspaceEnabled)
	}()
	if !skipBootGapFill {
		if err := rc.markBaselineIncomplete(); err != nil {
			jmlog.Warn("metadata keyspace push: cannot persist pending gap-fill", "error", err.Error())
			return true
		}
	}
	// Anchor last_heard to Redis server time before the feed pump begins reporting
	// answered pings. Failure is non-fatal: last_heard fails safe until TIME succeeds.
	rc.syncServerTime(ctx)

	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		err := readFeed(ctx, sub, len(patterns)-1, func(msg *redis.Message) bool {
			inode, isFile := parseFileInodeFromChannel(msg.Channel, prefix)
			isFile = isFile && attrCo != nil
			if !isFile {
				var ok bool
				if inode, ok = parseDirInodeFromChannel(msg.Channel, prefix); !ok {
					return true
				}
			}
			if !rc.backendAdmitted(generation) {
				return false
			}
			rc.notePushEvent()
			rc.payOwedScan()
			if isFile {
				noteAttrPushDelivered()
				attrCo.add(inode)
			} else {
				noteKeyspacePushDelivered()
				co.event(inode)
			}
			return true
		}, func(asked time.Time) {
			// Only a feed that is trusted, and that reports changes of files, has it all. A
			// first session can be trusted without a SCAN (shouldSkipBootGapFill): then nothing
			// has read what changed while the app did not run.
			if attrCo != nil && keyspaceEngagement(rc.engaged.Load()) == keyspaceEnabled && rc.scansDone.Load() > 0 {
				rc.noteFeedHeard(asked)
			}
		})
		rc.store.SaveHeard() // the link is gone, or the app stops
		if ctx.Err() == nil {
			jmlog.Warn("metadata feed: cut; changes by other clients may have been missed, so the list is read again",
				"cause", describeFeedEnd(err))
		}
	}()
	defer func() {
		cancel()
		_ = sub.Close()
		<-pumpDone
	}()

	// [#6/C1] Push-liveness heartbeat: while subscribed, persist a wall-clock
	// "push was alive" stamp every minute (one tiny SQLite meta upsert). On
	// the NEXT boot, a recent stamp bounds our downtime — the basis for
	// skipping the boot gap-fill SCAN below. Stamped immediately so even a
	// short-lived subscription records liveness.
	heartbeatStop := make(chan struct{})
	heartbeatDone := make(chan struct{})
	stampAlive := func() {
		if err := rc.store.SetMeta(metaKeyPushLastAlive, strconv.FormatInt(time.Now().Unix(), 10)); err != nil {
			jmlog.Debug("keyspace push: liveness stamp failed", "error", err.Error())
		}
	}
	// ORDER MATTERS: the boot gap-fill freshness decision must read the
	// PREVIOUS process's heartbeat — so it is evaluated HERE, before the
	// first stampAlive() below. (v1 stamped first and then read its own
	// fresh stamp: downtime always ~0s, the skip always fired, and a
	// weeks-stale mirror would have skipped its baseline SCAN.)
	stampAlive()
	go func() {
		defer close(heartbeatDone)
		t := time.NewTicker(pushHeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-heartbeatStop:
				return
			case <-rc.stopCh:
				return
			case <-t.C:
				stampAlive()
				if rc.store != nil && rc.store.ServerTimeNeedsRefresh() {
					rc.syncServerTime(ctx)
				}
			}
		}
	}()
	defer func() {
		close(heartbeatStop)
		<-heartbeatDone
	}()

	// Gap-fill: one immediate authoritative full SCAN, run SYNCHRONOUSLY now
	// that the subscriber is established and draining. Covers any change that
	// happened while we were absent. We only flip to ENABLED (long backstop,
	// trust push deltas) AFTER it succeeds — on error we stay DEGRADED/30s and
	// let keyspaceLoop retry, so push is never trusted before its baseline
	// exists (EDGE Bug C). The SCAN is single-flighted internally, so a
	// concurrent periodic doReconcile cannot double-run it.
	//
	// [#6/C1 skip-SCAN-when-fresh] EXCEPTION, on a far link only: on the FIRST subscribe of this
	// process, if the previous process's push heartbeat is recent (downtime <
	// the freshness window), the gap the SCAN would fill is bounded and tiny —
	// and on a cellular/tunnel link that SCAN costs 160s+ of boot latency plus
	// real data (measured live: 297k entries, 163s, every boot). Skip it, flip
	// to ENABLED on the fresh mirror, and let the push + the periodic backstop
	// (which still runs on its normal cadence) cover the bounded gap. The SCAN is
	// owed, and comes with the first change (payOwedScan). A STALE
	// stamp, a disabled kill-switch (JM_BOOT_SCAN_FRESH_SKIP=0), or any later
	// re-subscribe runs the full gap-fill exactly as before.
	if skipBootGapFill {
		if rc.testBeforeBootSkipPromotion != nil {
			rc.testBeforeBootSkipPromotion()
		}
		rc.lifecycleMu.Lock()
		rc.sessionClean = rc.scanTokenValidLocked(bootToken) &&
			rc.sessionGeneration == bootToken.session &&
			rc.debtGeneration == bootToken.debt && rc.eventGeneration == bootToken.events
		rc.lifecycleMu.Unlock()
		if !rc.backendAdmitted(generation) {
			return true
		}
		rc.setEngagement(keyspaceEnabled)
		rc.scanOwed.Store(true)
		if rc.scanToken().events != bootToken.events {
			rc.payOwedScan()
		}
	} else {
		rc.scanOwed.Store(false)
		// The SCAN runs beside the session on every link, not only on a far one
		// (where it takes minutes): this function has to see the feed's end
		// while it runs. The mirror as it is serves in the meantime.
		rc.requestCatchUp("new session")
		rc.readListedFolders()
	}

	// Block until the pump exits (subscription dropped or stop fired).
	select {
	case <-rc.stopCh:
	case <-changed:
	case <-pumpDone:
	}
	return true
}

// payOwedScan has the SCAN run that the start of the app went without. As long as nobody
// changes anything the list is right without it. With the first change the volume is in
// use, and the next start would read the list anyway; until it was read, this run does not
// know what it missed (last_heard.go).
func (rc *RedisClient) payOwedScan() {
	if rc.scanOwed.CompareAndSwap(true, false) {
		rc.requestCatchUp("the first change in a run that began without a SCAN")
	}
}

// pushHeartbeatInterval is how often the live subscription persists its
// "push alive" stamp (see stampAlive above). One SQLite meta upsert per tick.
const pushHeartbeatInterval = 60 * time.Second

// bootGapFillEvaluated makes the fresh-skip a strictly boot-time (first
// subscribe per process) decision: reconnect gap-fills mid-run always SCAN.
// Guarded by the subscribe loop's serial execution; atomic for safety.
var bootGapFillEvaluated atomic.Bool

// shouldSkipBootGapFill reports whether the boot gap-fill SCAN can be safely
// skipped: first subscribe of the process AND the persisted push heartbeat is
// younger than the freshness window AND the kill-switch is not set. Logs its
// decision either way (the skip saves 160s+ and real data on cellular boots,
// so the operator should always see which path ran).
func (rc *RedisClient) shouldSkipBootGapFill() bool {
	if bootGapFillEvaluated.Swap(true) {
		return false // not the boot subscribe — reconnects always gap-fill
	}
	if os.Getenv("JM_BOOT_SCAN_FRESH_SKIP") == "0" {
		return false
	}
	if rc.baselineIncomplete() {
		return false
	}
	if !onFarLink() {
		return false // some seconds, beside the session; and without it this run never knows what it missed
	}
	window := bootScanFreshWindow
	if v := os.Getenv("JM_BOOT_SCAN_FRESH_WINDOW_SEC"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			window = time.Duration(n) * time.Second
		}
	}
	// Freshness evidence, either signal suffices: (a) the push heartbeat —
	// bounds true downtime; (b) the existing C1 ShouldSkipBootSync (recent
	// full SCAN + push engaged) — covers a first boot after a clean SCAN
	// before any heartbeat existed.
	downtime := time.Duration(-1)
	if raw, ok, err := rc.store.GetMeta(metaKeyPushLastAlive); err == nil && ok {
		if sec, perr := strconv.ParseInt(raw, 10, 64); perr == nil {
			if d := time.Since(time.Unix(sec, 0)); d >= 0 {
				downtime = d
			}
		}
	}
	if downtime >= 0 && downtime <= window {
		jmlog.Info("metadata keyspace push: boot gap-fill SCAN SKIPPED (mirror fresh)",
			"downtime", downtime.Round(time.Second).String(), "window", window.String(),
			"note", "push+backstop cover the bounded gap; JM_BOOT_SCAN_FRESH_SKIP=0 disables")
		return true
	}
	if rc.ShouldSkipBootSync() {
		jmlog.Info("metadata keyspace push: boot gap-fill SCAN SKIPPED (recent full SCAN, C1)",
			"note", "JM_BOOT_SCAN_FRESH_SKIP=0 disables")
		return true
	}
	jmlog.Info("metadata keyspace push: boot gap-fill SCAN required (mirror not fresh)",
		"heartbeat_downtime", downtime.Round(time.Second).String(), "window", window.String())
	return false
}

// bootScanFreshWindow is the default max downtime for which the boot gap-fill
// SCAN is skipped. Chosen ≥ several heartbeat intervals and ≥ a typical
// deploy/relaunch cycle, but well under the shortest interval in which large
// out-of-band changes typically accumulate.
const bootScanFreshWindow = 15 * time.Minute

// parseDirInodeFromChannel extracts the parent inode from a keyspace channel
// name. channel looks like "__keyspace@1__:d732093"; prefix is
// "__keyspace@1__:". We strip the prefix and the leading 'd', then parse the
// remainder as a uint64. Returns ok=false for anything that isn't a d{inode}
// dir-entry key (defensive — the pattern already restricts to d*).
func parseDirInodeFromChannel(channel, prefix string) (uint64, bool) {
	if !strings.HasPrefix(channel, prefix) {
		return 0, false
	}
	key := channel[len(prefix):] // e.g. "d732093"
	if len(key) < 2 || key[0] != 'd' {
		return 0, false
	}
	inode, err := strconv.ParseUint(key[1:], 10, 64)
	if err != nil {
		return 0, false // d followed by non-numeric (e.g. delfiles/delSlices) — ignore
	}
	return inode, true
}

// ----------------------------------------------------------------------------
// InodeCoalescer: leading-edge debounce of changed-dir inodes.
// ----------------------------------------------------------------------------

// inodeCoalescer collects changed parent inodes into a dirty set and flushes
// them as a batch when EITHER quiet for `debounce` OR `maxWait` elapsed since
// the batch started. On flush, each unique inode is reconciled
// (reconcileDir); if the batch exceeds the class-gated burst ceiling we DROP
// the per-dir work and call TriggerSync() once instead (one full SCAN is
// cheaper than thousands of HGETALLs and reuses the proven path).
//
// Class-gating: debounce/maxWait/burstCeiling are re-read from the current
// link class on each flush, so a class change between batches takes effect
// without restarting the loop.
type inodeCoalescer struct {
	rc                *RedisClient
	backendGeneration uint64

	// runMu lets stop wait for a timer callback that has already begun. A
	// stopped timer alone cannot guarantee its callback is not concurrently in
	// reconcileDir, which would otherwise allow RedisClient.Stop to return and
	// SQLite to close under an in-flight push application.
	runMu      sync.Mutex
	mu         sync.Mutex
	dirty      map[uint64]struct{}
	batchStart time.Time
	timer      *time.Timer
	stopped    bool
	waits      bool // a flush waits for the one that runs
	// quietAt is the end of the pause: then all changed folders are read. A
	// request can ask for some of them (wanted): those are read at due,
	// whatever else is added. asked keeps a folder that the app wants at once
	// from being read again for the next request (addNow).
	quietAt time.Time
	due     time.Time
	wanted  map[uint64]struct{}
	asked   map[uint64]time.Time
	// slowStart and slowQuiet track per-folder batchStart and quietAt for large
	// directories (>= largeDirPacingThreshold children) so background renders
	// into a 50k-file folder do not pull HGETALL every 1.5-5s while leaving
	// small folders and urgent requests (wanted/hurry) unthrottled.
	slowStart map[uint64]time.Time
	slowQuiet map[uint64]time.Time
	// The folders of the flush that runs now, until each one is read
	// (fresh_folder.go). read is closed and made anew when one of them is.
	running map[uint64]struct{}
	read    chan struct{}
	hurried map[uint64][freshFolderBurst]time.Time // the last times a request had a folder read
	// told: the folders of dirty that an event of Redis named, and so can hold
	// a teammate's change. toldRunning: the same of running. A folder that the
	// app has read for itself (a ghost file, a folder found below a new one)
	// is in neither, and no request waits for it.
	told, toldRunning map[uint64]struct{}
	unread            atomic.Int64 // len(told) + len(toldRunning), for a look without the lock
	// seq counts the reads of folders that began. begun: the count at which
	// the read of a folder of running began. readAt: the same for the last
	// read of a folder that ended. A request waits for one read that began
	// after it came, and for no more (fresh_folder.go).
	seq           uint64
	begun, readAt map[uint64]uint64

	// tuningFn and apply turn this into another feed's coalescer (the file
	// attribute push, keyspace_attr.go). Nil means the directory feed:
	// tuningForClass and reconcileDir per inode.
	tuningFn func() coalescerTuning
	apply    func(batch []uint64)
}

func (c *inodeCoalescer) tuning() coalescerTuning {
	if c.tuningFn != nil {
		return c.tuningFn()
	}
	return tuningForClass(currentLinkClass())
}

func newInodeCoalescer(rc *RedisClient) *inodeCoalescer {
	generation, _, _ := rc.backendAdmission()
	return &inodeCoalescer{
		rc:                rc,
		backendGeneration: generation,
		dirty:             make(map[uint64]struct{}),
	}
}

// add inserts an inode into the dirty set and (re)arms the debounce timer.
// Leading-edge: the first add of an empty batch records batchStart and arms
// the timer; subsequent adds extend the quiet window but never push past
// maxWait (enforced at fire time).
func (c *inodeCoalescer) add(inode uint64) { c.addFor(inode, false) }

// event is add for a change that Redis reported: a teammate can have made it,
// and a request waits for its read (fresh_folder.go).
func (c *inodeCoalescer) event(inode uint64) {
	c.rc.folderWaits.changed(inode)
	c.addFor(inode, true)
}

func (c *inodeCoalescer) dirChildCount(inode uint64) int {
	if c.rc == nil {
		return 0
	}
	return c.rc.dirChildCount(inode)
}

func (c *inodeCoalescer) earliestDueLocked() time.Time {
	var next time.Time
	pick := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	pick(c.quietAt)
	pick(c.due)
	for _, at := range c.slowQuiet {
		pick(at)
	}
	return next
}

func (c *inodeCoalescer) addFor(inode uint64, event bool) {
	// Compute folder size before taking c.mu to keep c.mu strictly outside
	// store.mu / largeDirSizesMu. Only external Redis events (event == true)
	// receive large-folder pacing; internal self-reads (deferOwnedDir,
	// requeueAfterPublicationRace, readFolderLater, new-subdir requeues)
	// cannot be hurried via HurryFolder and must flush on the normal cadence.
	count := 0
	if event && c.apply == nil {
		count = c.dirChildCount(inode)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	_, alreadyDirty := c.dirty[inode]
	_, alreadySlow := c.slowQuiet[inode]
	c.dirty[inode] = struct{}{}
	if event {
		if c.told == nil {
			c.told = make(map[uint64]struct{})
		}
		c.told[inode] = struct{}{}
	}
	c.countLocked()

	now := time.Now()
	if c.apply == nil {
		// Once an inode is already on the normal (non-slow) batch path, a
		// subsequent Redis event must keep it there rather than demoting it
		// back into slowStart/slowQuiet (which would starve under alternating
		// co.add and co.event).
		if event && count >= largeDirPacingThreshold && (!alreadyDirty || alreadySlow) {
			if c.slowStart == nil {
				c.slowStart = make(map[uint64]time.Time)
				c.slowQuiet = make(map[uint64]time.Time)
			}
			start, exists := c.slowStart[inode]
			if !exists {
				start = now
				c.slowStart[inode] = start
			}
			debounce, maxWait := largeDirTuningForClass(currentLinkClass(), count)
			delay := debounce
			remaining := maxWait - now.Sub(start)
			if remaining < 0 {
				remaining = 0
			}
			if remaining < delay {
				delay = remaining
			}
			c.slowQuiet[inode] = now.Add(delay)
			if next := c.earliestDueLocked(); !next.IsZero() {
				c.armLocked(max(0, next.Sub(now)))
			}
			return
		}
		delete(c.slowStart, inode)
		delete(c.slowQuiet, inode)
	}

	if c.batchStart.IsZero() {
		c.batchStart = now
	}
	tuning := c.tuning()
	// Compute the next fire delay: min(debounce, remaining-until-maxWait).
	delay := tuning.debounce
	elapsed := now.Sub(c.batchStart)
	remaining := tuning.maxWait - elapsed
	if remaining < 0 {
		remaining = 0
	}
	if remaining < delay {
		delay = remaining
	}
	c.quietAt = now.Add(delay)
	if next := c.earliestDueLocked(); !next.IsZero() {
		c.armLocked(max(0, next.Sub(now)))
	}
}

func (c *inodeCoalescer) armLocked(delay time.Duration) {
	if c.timer == nil {
		c.timer = time.AfterFunc(delay, c.flush)
	} else {
		c.timer.Reset(delay)
	}
}

const (
	urgentDelay  = 10 * time.Millisecond // collects what one request asks for
	urgentRepeat = time.Second
)

// addNow is add for a folder a request waits for: it is read without the
// debounce, at most once per urgentRepeat. The other changed folders keep it.
func (c *inodeCoalescer) addNow(inode uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if c.stopped || now.Sub(c.asked[inode]) < urgentRepeat {
		return
	}
	for i, at := range c.asked {
		if now.Sub(at) >= urgentRepeat {
			delete(c.asked, i)
		}
	}
	if c.asked == nil {
		c.asked = make(map[uint64]time.Time)
	}
	c.asked[inode] = now
	if len(c.dirty) == 0 {
		c.batchStart = now
	}
	c.dirty[inode] = struct{}{}
	c.wantLocked(inode)
	c.countLocked()
	if c.due.IsZero() {
		c.due = now.Add(urgentDelay)
	}
	if next := c.earliestDueLocked(); !next.IsZero() {
		c.armLocked(max(0, next.Sub(now)))
	}
}

// flush swaps out the dirty set and reconciles each unique inode (or promotes
// to one full SCAN if the batch is too large).
func (c *inodeCoalescer) flush() {
	// One waiting flush is enough: it takes all that is due when its turn comes, and sets
	// the timer for the rest. In a long copy the timer fires for each event of Redis.
	c.mu.Lock()
	if c.waits {
		c.mu.Unlock()
		return
	}
	c.waits = true
	c.mu.Unlock()
	c.runMu.Lock()
	defer c.runMu.Unlock()
	c.mu.Lock()
	c.waits = false
	c.mu.Unlock()
	if !c.rc.backendAdmitted(c.backendGeneration) {
		return
	}

	c.mu.Lock()
	if c.stopped || len(c.dirty) == 0 {
		c.mu.Unlock()
		return
	}
	batch, told := c.takeLocked(time.Now())
	if len(batch) == 0 { // the timer of a request whose folder another flush read
		c.mu.Unlock()
		return
	}
	tuning := c.tuning()
	// A request can wait for one of these folders (fresh_folder.go): they
	// count as not read until each one is.
	c.running = make(map[uint64]struct{}, len(batch))
	for inode := range batch {
		c.running[inode] = struct{}{}
	}
	c.toldRunning = told
	c.countLocked()
	c.mu.Unlock()
	defer c.allRead()

	if c.apply != nil {
		inodes := make([]uint64, 0, len(batch))
		for inode := range batch {
			inodes = append(inodes, inode)
		}
		c.beginRead(inodes...)
		c.apply(inodes)
		if c.rc.dirFeed.Load() == c { // FolderFeedForTest
			c.rc.folderWaits.read(0, 0, nil)
		}
		return
	}
	if len(batch) > tuning.burstCeiling {
		noteKeyspaceScanPromotion()
		jmlog.Info("metadata keyspace push: burst over ceiling, promoting to full SCAN",
			"dirs", len(batch), "ceiling", tuning.burstCeiling, "class", currentLinkClass())
		c.rc.promoteToScan("a burst of changed folders")
		return
	}

	queue := slices.Collect(maps.Keys(batch))
	for row := 0; len(queue) > 0; {
		// A folder that a request asked for is next, not last, also when it
		// asked since this flush began: on a far link each read takes two
		// round trips.
		next, asked := 0, 0
		if queue, asked = c.jumpTheQueue(queue); asked > 0 {
			row++
		}
		if asked == 0 || row > freshFolderRow && asked < len(queue) {
			next, row = asked, 0
		}
		inode := queue[next]
		queue = slices.Delete(queue, next, next+1)
		began := time.Now()
		c.beginRead(inode)
		err := c.rc.keyspaceReconcileDirWithBackend(inode, c.backendGeneration)
		if err != nil {
			jmlog.Warn("metadata keyspace push: reconcileDir failed",
				"inode", inode, "error", err.Error())
			if errors.Is(err, ErrBackendUnqualified) {
				c.rc.deferOwnedDir(inode) // nothing else asks for this folder again
			}
		}
		c.oneRead(inode, time.Since(began), err)
	}
}

// stop halts the debounce timer and waits for an already-running flush. Pending
// work is intentionally discarded on process teardown: Redis remains the
// authority, and the next subscribe-before-SCAN gap-fill recovers it. Trying to
// flush after RedisClient.Stop has closed the client only creates noisy failed
// requests and delays shutdown without improving durability.
func (c *inodeCoalescer) stop() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.stopped = true
	if c.timer != nil {
		c.timer.Stop()
	}
	c.dirty = make(map[uint64]struct{})
	c.told, c.toldRunning, c.begun, c.wanted = nil, nil, nil, nil
	c.slowStart, c.slowQuiet = nil, nil
	c.countLocked()
	c.wakeLocked() // nobody reads what a request waits for
	c.mu.Unlock()

	// Wait for any callback that passed the stopped check before us. Callbacks
	// that start later observe stopped=true and return without backend work.
	c.runMu.Lock()
	c.runMu.Unlock()
}

// ----------------------------------------------------------------------------
// decodeDirChild: SINGLE SOURCE OF TRUTH for the JuiceFS d/i byte layout.
//
// These offsets are load-bearing and MUST match the Lua script's gi()/ft and
// the i-key attr reads (redis.go luaScript). Extracting them here means the
// incremental path and the Lua SCAN share one definition; a future Go-side
// backstop would call these too.
// ----------------------------------------------------------------------------

// be32 reads a big-endian uint32 from b[off:off+4]. Caller guarantees length.
func be32(b []byte, off int) uint64 {
	return uint64(b[off])<<24 | uint64(b[off+1])<<16 | uint64(b[off+2])<<8 | uint64(b[off+3])
}

// be64 reads a big-endian uint64 from b[off:off+8]. Caller guarantees length.
func be64(b []byte, off int) uint64 {
	return be32(b, off)<<32 | be32(b, off+4)
}

// decodeDirChild decodes a 9-byte directory-entry HASH value into the child
// inode and file type. Matches the Lua gi(): the inode is the LOW 4 bytes of
// the value, big-endian — 1-based bytes 6..9 == 0-based [5:9]. ft is the first
// byte (1=file, 2=dir). Returns ok=false if the value isn't exactly 9 bytes.
//
// INODE >= 2^32 note: like the Lua gi(), this reads only the low 32 bits (the
// high word is always 0 in the live tree, max inode ~748363). A >2^32 inode
// would mis-resolve — the identical limitation the current SCAN already has,
// not a regression.
func decodeDirChild(val []byte) (childInode uint64, ft byte, ok bool) {
	if len(val) != 9 {
		return 0, 0, false
	}
	// gi(): bytes 6..9 (1-based) => indices 5..8 (0-based), big-endian.
	childInode = be32(val, 5)
	ft = val[0]
	return childInode, ft, true
}

// decodeInodeAttr decodes mtime (unix seconds) and size from a JuiceFS i-key
// attr blob. Matches the Lua: mtime = u64 at 1-based offset 24 (0-based 23),
// size = u64 at 1-based offset 52 (0-based 51). Guards len>=59; returns
// ok=false otherwise (mtime/size left 0, exactly as the Lua does).
func decodeInodeAttr(attr []byte) (mtime int64, size int64, ok bool) {
	exact, size, ok := decodeInodeAttrTime(attr)
	if !ok {
		return 0, 0, false
	}
	return exact.Unix(), size, true
}

// JuiceFS v1.3.1 Attr.Marshal stores seconds at23 and nsec at31. Keep the
// fraction separate until time.Unix; a double cannot exactly hold UnixNano.
func decodeInodeAttrTime(attr []byte) (time.Time, int64, bool) {
	if len(attr) < 59 {
		return time.Time{}, 0, false
	}
	ns := be32(attr, 31)
	if ns >= 1e9 {
		return time.Time{}, 0, false
	}
	return time.Unix(int64(be64(attr, 23)), int64(ns)), int64(be64(attr, 51)), true
}

// decodeInodeAttrCtime is the ctime of a juicefs attr (meta.Attr.Marshal:
// the ctime's seconds at byte 35, its nanoseconds at 43).
func decodeInodeAttrCtime(attr []byte) (time.Time, bool) {
	if len(attr) < 59 {
		return time.Time{}, false
	}
	sec := int64(be64(attr, 35))
	ns := be32(attr, 43)
	if ns >= 1e9 || (sec <= 0 && ns == 0) {
		return time.Time{}, false
	}
	return time.Unix(sec, int64(ns)), true
}

// decodeInodeParent is the folder that a juicefs attr names as its own
// (meta.Attr.Marshal: byte 63), 0 for a file with several names, and whether
// the attr is a folder's (the type is in the high bits of the mode at byte 1).
func decodeInodeParent(attr []byte) (parent uint64, isDir, ok bool) {
	if len(attr) < 71 {
		return 0, false, false
	}
	return be64(attr, 63), attr[1]>>4 == jfsTypeDir, true
}

// readAttrs reads juicefs attrs by key ("i" and the inode); nil: no such key.
func (rc *RedisClient) readAttrs(ctx context.Context, keys []string) ([]interface{}, error) {
	if rc.testReadAttrs != nil {
		return rc.testReadAttrs(keys)
	}
	return rc.redisDB().MGet(ctx, keys...).Result()
}

// dirAttrChunk is how many records the read of a folder asks for at once.
const dirAttrChunk = 1000

// dirSelectiveAttrThreshold is the child count above which reconcileDirOnce
// skips MGET for already-mirrored children whose (path, inode, type) is
// unchanged, relying on the live i* attribute push for in-place file edits.
// Folders at or below this threshold fit in a single MGET round trip and keep
// full-folder attr refreshes. Package var so unit tests can lower it.
var dirSelectiveAttrThreshold = dirAttrChunk

// dirChild is one decoded, mirrorable child of a reconciling directory
// (reconcileDir PASS 1 output).
type dirChild struct {
	inode     uint64
	childPath string
	mode      fs.FileMode
	isDir     bool
}

// buildReconcileChildEntries is reconcileDir's PASS 2, split out for direct
// testing: build the upsert set from the decoded children + their (possibly
// incomplete) attr map.
//
// SIZE-CLOBBER FIX (2026-07-10, found live: 1,922 mirror rows zeroed while
// backend data was intact): a FAILED attr read (transient error, blown
// deadline, MGET miss) used to leave size/mtime 0 and upsert that over a
// known-good row — the upsert-diff saw real≠0 as "changed" and wrote the
// zero, so every farm sweep / dir-event storm on a slow link progressively
// zeroed the mirror ("0-byte file" UX, OL verified-offload false-fails,
// task #38's family). A failed read is NOT evidence of an empty file:
// PRESERVE the existing row's size/mtime (the diff then sees no change — no
// write). A genuinely empty file still mirrors as 0 because its attr READS
// OK with size 0. An unreadable new regular file is deferred for a parent
// retry; a new directory can still establish ancestry for its children.
func buildReconcileChildEntries(children []dirChild, attrByInode map[uint64][]byte, lookup func(string) *Entry) (toUpsert []*Entry, newDirs []uint64) {
	for _, c := range children {
		var mtime, ctime time.Time
		var size int64
		attrOK, mode := false, c.mode
		if attr, ok := attrByInode[c.inode]; ok {
			mode = withRights(mode, attr)
			if mt, sz, ok2 := decodeInodeAttrTime(attr); ok2 {
				mtime = mt
				size = sz
				attrOK = true
				// The attr push's baseline for a late commit (review H1).
				ctime, _ = decodeInodeAttrCtime(attr)
			}
		}
		existing := lookup(c.childPath)
		if !attrOK {
			// An unreadable replacement cannot inherit its predecessor's size.
			if existing != nil || !c.isDir {
				continue
			}
		}

		e := &Entry{
			Path:           c.childPath,
			Name:           path.Base(c.childPath),
			ParentPath:     path.Dir(c.childPath),
			IsDir:          c.isDir,
			Size:           size,
			Mtime:          mtime,
			MtimeNsecKnown: attrOK,
			Ctime:          ctime,
			Inode:          c.inode,
			Mode:           mode,
			span:           &attrSpan{ctime: ctime, sig: unknownSig},
		}

		// Upsert-diff: only write if new or changed (same compare as
		// syncMetadata). Idempotent — harmless under double-processing.
		if existing == nil ||
			!existing.Mtime.Equal(e.Mtime) || existing.MtimeNsecKnown != e.MtimeNsecKnown ||
			existing.Size != e.Size ||
			existing.Inode != e.Inode ||
			existing.LocalOnly {
			toUpsert = append(toUpsert, e)
		}
		// A never-mirrored (or recreated) child DIR needs its own contents
		// reconciled — collect for the post-upsert requeue (B4' fix).
		if c.isDir && (existing == nil || existing.Inode != e.Inode) {
			newDirs = append(newDirs, c.inode)
		}
	}
	return toUpsert, newDirs
}

// JuiceFS directory-entry file-type bytes (the first byte of the 9-byte dir
// HASH value; see decodeDirChild). These mirror the upstream meta encoding.
const (
	jfsTypeFile    byte = 1 // regular file
	jfsTypeDir     byte = 2 // directory
	jfsTypeSymlink byte = 3 // symbolic link
)

// modeForFiletype maps a JuiceFS dir-entry filetype byte to the cache Entry's
// (fs.FileMode, isDir) pair. This is the SINGLE SOURCE OF TRUTH for the
// type→mode classification shared by EVERY decode/sync site (the full Lua SCAN
// in redis.go, this file's live keyspace dir-resync, and the per-key
// MetadataEvent applyEvent path) so a backend-resident symlink (ft==3) is never
// silently collapsed to a 0644 regular file.
//
// ft==2 (dir)     → 0755 | ModeDir, isDir=true   (the existing precedent)
// ft==3 (symlink) → 0644-perm + os.ModeSymlink, isDir=false — the type bit is
//
//	set the SAME way the Create/Symlink write path does
//	(mode = (mode &^ os.ModeType) | os.ModeSymlink) so it
//	survives the uint32(mode) SQLite round-trip (ModeSymlink
//	is 1<<27) and a cache-hit Lstat reports type=symlink, which
//	makes NFS clients issue READLINK.
//
// any other (incl. ft==1 file) → 0644 regular, isDir=false.
func modeForFiletype(ft byte) (mode fs.FileMode, isDir bool) {
	switch ft {
	case jfsTypeDir:
		return 0755 | fs.ModeDir, true
	case jfsTypeSymlink:
		// Preserve perm bits, set ONLY the symlink type bit — identical to the
		// write-side juiceFS.Symlink mapping in nfs/handler.go.
		return (fs.FileMode(0644) &^ os.ModeType) | os.ModeSymlink, false
	default:
		return 0644, false
	}
}

// ----------------------------------------------------------------------------
// reconcileDir: single-dir incremental reconcile (NO scan).
// ----------------------------------------------------------------------------

// PublicationGeneration returns the monotonically increasing count of accepted
// mirror publications (including unchanged directory reconciliations that do
// not advance NFS directory visibility mtime).
func (rc *RedisClient) PublicationGeneration() uint64 {
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	return rc.publicationGeneration
}

// reconcileDir incrementally reconciles ONE directory identified by its inode:
// HGETALL d{dirInode}, upsert-diff every child against the store, and prune
// children that vanished from Redis — all guarded by the QA-30 pin/FUSE
// checks so a transient miss can never ESTALE cached media.
//
// It resolves the dir's own path via LookupByInode (root inode 1 -> "/" which
// we represent as the internal-root ""). On a miss (event for a dir not yet in
// the store — out-of-order events or cold start) it defers to the full SCAN
// via TriggerSync and returns; it NEVER re-walks Redis ancestors (that
// re-incurs the SCAN cost the whole feature exists to avoid).
func (rc *RedisClient) reconcileDir(dirInode uint64) error {
	generation, _, _ := rc.backendAdmission()
	return rc.reconcileDirWithBackend(dirInode, generation)
}

func (rc *RedisClient) markDirNeedsFullAttrs(dirInode uint64) {
	if rc == nil || dirInode == 0 {
		return
	}
	rc.fullAttrDirsMu.Lock()
	if rc.fullAttrDirs == nil {
		rc.fullAttrDirs = make(map[uint64]struct{})
	}
	rc.fullAttrDirs[dirInode] = struct{}{}
	rc.fullAttrDirsMu.Unlock()
}

func (rc *RedisClient) markParentNeedsFullAttrs(parent string) {
	if rc == nil || rc.store == nil {
		return
	}
	if parent == "." || parent == "/" || parent == "" {
		rc.markDirNeedsFullAttrs(1)
		return
	}
	if e := rc.store.LookupByPath(parent); e != nil && e.IsDir && e.Inode != 0 {
		rc.markDirNeedsFullAttrs(e.Inode)
	}
}

func (rc *RedisClient) consumeDirNeedsFullAttrs(dirInode uint64) bool {
	if rc == nil || dirInode == 0 {
		return false
	}
	rc.fullAttrDirsMu.Lock()
	_, ok := rc.fullAttrDirs[dirInode]
	if ok {
		delete(rc.fullAttrDirs, dirInode)
	}
	rc.fullAttrDirsMu.Unlock()
	return ok
}

const maxTrackedLargeDirs = 4096

func (rc *RedisClient) noteDirSize(dirInode uint64, count int) {
	if rc == nil || dirInode == 0 {
		return
	}
	rc.largeDirSizesMu.Lock()
	if count >= largeDirPacingThreshold {
		if rc.largeDirSizes == nil || len(rc.largeDirSizes) >= maxTrackedLargeDirs {
			rc.largeDirSizes = make(map[uint64]int)
		}
		rc.largeDirSizes[dirInode] = count
	} else if rc.largeDirSizes != nil {
		delete(rc.largeDirSizes, dirInode)
	}
	rc.largeDirSizesMu.Unlock()
}

func (rc *RedisClient) dirChildCount(dirInode uint64) int {
	if rc == nil || dirInode == 0 {
		return 0
	}
	count := 0
	if rc.store != nil {
		count = rc.store.DirChildCount(dirInode)
	}
	rc.largeDirSizesMu.Lock()
	recorded := rc.largeDirSizes[dirInode]
	rc.largeDirSizesMu.Unlock()
	if recorded > count {
		count = recorded
	}
	return count
}

func (rc *RedisClient) reconcileDirWithBackend(dirInode, generation uint64) error {
	return rc.reconcileDirWithBackendMode(dirInode, generation, false)
}

func (rc *RedisClient) reconcileDirFullAttrsWithBackend(dirInode, generation uint64) error {
	return rc.reconcileDirWithBackendMode(dirInode, generation, true)
}

func (rc *RedisClient) reconcileDirWithBackendMode(dirInode, generation uint64, forceFullAttrs bool) error {
	fullAttrs := forceFullAttrs || rc.consumeDirNeedsFullAttrs(dirInode)
	alone, release := rc.takeTurn(dirInode)
	defer release()
	var (
		completed bool
		err       error
	)
	for try := 0; try < folderReadTries; try++ {
		completed, err = rc.reconcileDirOnce(dirInode, generation, true, alone, fullAttrs)
		if !errors.Is(err, errFolderChanged) {
			if fullAttrs && !completed {
				rc.markDirNeedsFullAttrs(dirInode)
			}
			return err
		}
	}
	completed, err = rc.reconcileDirOnce(dirInode, generation, false, alone, fullAttrs)
	if fullAttrs && !completed {
		rc.markDirNeedsFullAttrs(dirInode)
	}
	return err
}

// errFolderChanged: an event or a local operation changed the folder's rows
// while its listing was on the way from Redis. The listing can be the older of
// the two; publishing it would undo a rename that has just been shown. Another
// folder's publication in between is reported the same way.
var errFolderChanged = errors.New("the folder changed while it was read")

const folderReadTries = 3

// reconcileDirOnce reads the folder once. With strict it returns
// errFolderChanged instead of publishing a listing the mirror has outrun.
// completed is true only when the read published cleanly without attr fetch
// failures or deferred/requeued exits, so callers preserve a one-shot fullAttrs
// request across every retry path.
func (rc *RedisClient) reconcileDirOnce(dirInode, generation uint64, strict, alone, fullAttrs bool) (completed bool, err error) {
	// The parent lookup below is part of the Redis observation's authority: a
	// SCAN that replaces that row must invalidate this whole reconcile too.
	token := rc.scanToken()
	token.alone = alone
	if token.backend != generation || !rc.scanTokenValid(token) {
		return false, ErrBackendUnqualified
	}
	// Resolve two distinct path values:
	//
	//   parentPath  — the prefix used to BUILD each child's path (root: "", so a
	//                 top-level child path is just its bare name, e.g. "movies").
	//   storeParent — the key the Store indexes those children UNDER, which is
	//                 each child's ParentPath = path.Dir(childPath). For a bare
	//                 top-level name path.Dir("movies") == ".", so root children
	//                 live in childrenIdx["."], NOT childrenIdx[""]. The NFS
	//                 handler and syncMetadata both ListChildren(".") for the
	//                 root. scopedPrune MUST use storeParent, or a foreign
	//                 delete/rmdir of a TOP-LEVEL entry (fired as hdel/del on d1)
	//                 would never be pruned by the push path — scopedPrune("")
	//                 hits an empty index and is a no-op (EDGE Bug A).
	var parentPath, storeParent string
	if dirInode == 1 {
		parentPath = "" // tree root: children's paths are bare names
		storeParent = "."
	} else {
		ent := rc.store.LookupByInode(dirInode)
		if ent == nil {
			// Unknown ancestor. Historically this promoted straight to a full
			// SCAN ("let the authoritative SCAN establish it") — right for the
			// rare out-of-order USER event, catastrophic for the farm: its
			// derivative writes land under .juicemount/…, a namespace the
			// mirror DELIBERATELY never holds (task #78 scan-filter), so every
			// farm output dir arrives here — and the promoted SCAN can never
			// establish it, so the SAME inode re-promotes on every subsequent
			// write, forever. Live 2026-07-13 (single user, farm backfill
			// sweep running): a tunnel-priced full SCAN per coalescer flush —
			// the user-visible "index rebuilding every so often" and a
			// saturated cellular link doing zero useful work.
			//
			// noteUnknownAncestor promotes AT MOST ONCE per inode (a genuine
			// user dir is established by that one SCAN and never re-enters; a
			// filtered farm dir stays unknown and is dropped forever after)
			// and rate-limits promotions globally. The class backstop SCAN
			// still guarantees eventual convergence for anything deferred.
			// New user dirs normally never reach this branch at all: their
			// PARENT is known, and the parent's own d-key event mirrors the
			// child.
			rc.noteUnknownAncestor(dirInode)
			return false, nil
		}
		parentPath = ent.Path
		storeParent = ent.Path // non-root: path.Dir(parent+"/"+name) == parent
	}

	// Task #78: never reconcile a directory inside a scan-filtered namespace
	// (.trash/, .juicemount/ — see scanFilteredPath). The full SCAN can never
	// return these paths, so push-mirrored rows under them are permanently
	// absent from every SCAN diff and cycle in the pruneAbsent ladder forever.
	// Checked BEFORE any Redis round-trip: a trash/derivative burst (mass
	// delete-to-trash, farm fan-out) otherwise costs one HGETALL + N attr GETs
	// per event for rows we'd refuse to mirror anyway.
	if parentPath != "" && scanFilteredPath(parentPath) {
		noteScanFilteredSkip("reconcileDir", parentPath, 1)
		return true, nil
	}
	// A folder rename is moving this folder's rows: read it after that, or
	// every row that has not moved yet is written a second time.
	if rc.folderMoves.busy(storeParent) {
		rc.deferOwnedDir(dirInode)
		return false, nil
	}

	// Capture the store epoch, per-directory mutation generation, and deletion
	// fence atomically BEFORE reading Redis. Unrelated busy folders never move
	// fence.DirGen, while any mutation in storeParent (including create+delete
	// ABA or deletion of a RAM-evicted row) moves it monotonically.
	fence, err := rc.store.CaptureDirFence(storeParent)
	if err != nil {
		rc.scheduleAttrRetryWithBackend(dirInode, token.backend)
		return false, err
	}
	var dirFence *dirFenceCheck
	if strict {
		token.store = fence.Epoch
		dirFence = &dirFenceCheck{dir: storeParent, gen: fence.DirGen}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The rows' versions and unsent saves before the read (Entry.overtaken).
	rows, err := rc.store.ListChildren(storeParent)
	if err != nil {
		return false, err
	}
	from := make(map[string]MirrorToken, len(rows))
	byInode := make(map[uint64]*Entry, len(rows))
	byPath := make(map[string]*Entry, len(rows))
	var unsentBefore map[string]struct{}
	uploads := rc.loadUploadProbe()
	for _, e := range rows {
		from[e.Path], byInode[e.Inode], byPath[e.Path] = e.Version, e, e
		if uploads != nil && !e.IsDir && uploads(e.Path) {
			if unsentBefore == nil {
				unsentBefore = make(map[string]struct{})
			}
			unsentBefore[e.Path] = struct{}{}
		}
	}

	asked := time.Now()
	var raw map[string]string
	if rc.testReadDirRaw != nil {
		raw, err = rc.testReadDirRaw(dirInode)
	} else {
		raw, err = rc.redisDB().HGetAll(ctx, "d"+strconv.FormatUint(dirInode, 10)).Result()
	}
	if err != nil {
		return false, err
	}
	rc.noteDirSize(dirInode, len(raw))

	// Build the fresh child set and the entries to upsert.
	freshNames := make(map[string]struct{}, len(raw))
	var toUpsert []*Entry
	// Child DIRS the mirror has never seen (or whose inode changed — a
	// recreate): their contents were never reconciled and their create-burst
	// events were dropped as unknown-ancestor. Requeued below (B4' fix).
	var newDirs []uint64
	skippedFiltered := 0 // task #78: scan-filtered children not mirrored
	// PASS 1: decode the dir listing and collect mirrorable children. Attrs
	// are fetched in PASS 2 via chunked MGET — one round trip per chunk
	// instead of one sequential GET per child. The old per-child GETs shared
	// this function's single 30s ctx: a 257-child dir on a ~300ms tunnel
	// needs ~77s of sequential round-trips, so BIG DIRS' TAILS FAILED EVERY
	// RECONCILE on high-RTT links — feeding the size-clobber below.
	children := make([]dirChild, 0, len(raw))
	for name, valStr := range raw {
		val := []byte(valStr)
		childInode, ft, ok := decodeDirChild(val)
		if !ok {
			continue
		}
		freshNames[name] = struct{}{}

		// Classify via the shared single-source-of-truth mapper so ft==3
		// (symlink) maps to os.ModeSymlink instead of collapsing to 0644 — a
		// backend-resident symlink synced through this live dir-resync stays a
		// symlink (NFS then issues READLINK) rather than degrading to a regular
		// file. ft==2 still → ModeDir, ft==1/other → regular.
		mode, isDir := modeForFiletype(ft)

		// Child path: parentPath + "/" + name, mirroring syncMetadata. For the
		// tree root (parentPath==""), the child path is just the name.
		var childPath string
		if parentPath == "" {
			childPath = name
		} else {
			childPath = parentPath + "/" + name
		}

		// Task #78: never mirror a child row in a scan-filtered namespace
		// (reachable here only on a ROOT reconcile, where ".trash"/".juicemount"
		// appear as bare child names — deeper dirs are skipped wholesale above).
		// The name stays in freshNames (set above) so scopedPrune keeps seeing
		// it as Redis-fresh; we just refuse to MIRROR it. Skipping before the
		// attr fetch also saves the per-child Redis payload.
		if scanFilteredPath(childPath) {
			skippedFiltered++
			continue
		}
		children = append(children, dirChild{inode: childInode, childPath: childPath, mode: mode, isDir: isDir})
	}

	// Record any newly-visible child that already has a mirror row for a
	// pending upload before reading its attrs from Redis (e.g. evicted from RAM
	// before ListChildren). Must require an existing mirror row (unsentRow), so
	// a server file at a path with no local save row is never suppressed.
	if uploads != nil {
		for _, c := range children {
			if !c.isDir && rc.unsentRow(c.childPath) {
				if unsentBefore == nil {
					unsentBefore = make(map[string]struct{})
				}
				unsentBefore[c.childPath] = struct{}{}
			}
		}
	}

	// PASS 2: bulk attr fetch (mtime/size) via chunked MGET.
	//
	// For large folders (> dirSelectiveAttrThreshold children) when the i*
	// attribute push is enabled (the default), skip MGET for children whose
	// (path, inode, type) is already confirmed in the mirror and has no hard
	// link, pending upload, local mutation, or external inode holder. Adding 1
	// new frame to a 50,000-file folder then issues 1 single-key MGET instead
	// of 50+ chunked MGETs for all 50,000 unchanged children. When attr push
	// is disabled or fullAttrs is requested (e.g., overtaken SCAN catch-up or
	// coalesced ended-save burst), fetch attrs for every child.
	fetchChildren := children
	selectiveAttrs := !fullAttrs && len(children) > dirSelectiveAttrThreshold && AttrPushEnabled() && !rc.noAttrFeed.Load()
	if selectiveAttrs {
		inodeCount := make(map[uint64]int, len(children))
		for _, c := range children {
			inodeCount[c.inode]++
		}
		evictedRAM := rc.store.cacheEvicted.Load() && !serveFromSQLite()
		trackedUnsent := rc.unsentRows.snapshotTracked()
		fetchChildren = make([]dirChild, 0, min(len(children), 64))
		skipCandidates := make([]dirChild, 0, len(children))
		for _, c := range children {
			existing := byPath[c.childPath]
			if existing == nil && evictedRAM {
				existing = rc.store.LookupByPath(c.childPath)
			}
			// Always fetch child directories because keyspace_attr.go ignores
			// folder mtime events by design.
			needsFetch := c.isDir ||
				existing == nil ||
				existing.Inode != c.inode ||
				existing.IsDir != c.isDir ||
				existing.Mode.Type() != c.mode.Type() ||
				existing.LocalOnly ||
				!existing.MtimeNsecKnown ||
				inodeCount[c.inode] > 1 ||
				rc.store.ForegroundOwned(c.childPath) ||
				rc.store.rightsWait(c.inode)
			if !needsFetch && unsentBefore != nil {
				_, needsFetch = unsentBefore[c.childPath]
			}
			if !needsFetch && trackedUnsent != nil {
				_, needsFetch = trackedUnsent[c.childPath]
			}
			if needsFetch {
				fetchChildren = append(fetchChildren, c)
			} else {
				skipCandidates = append(skipCandidates, c)
			}
		}
		if held := rc.store.childrenHeldElsewhere(skipCandidates); len(held) > 0 {
			fetchChildren = append(fetchChildren, held...)
		}
	}

	// Deduplicate inodes before MGET so hard-linked children sharing an inode
	// in fetchChildren only fetch i<inode> once.
	fetchInodes := make([]uint64, 0, len(fetchChildren))
	if len(fetchChildren) > 0 {
		seenInode := make(map[uint64]struct{}, len(fetchChildren))
		for _, c := range fetchChildren {
			if _, dup := seenInode[c.inode]; !dup {
				seenInode[c.inode] = struct{}{}
				fetchInodes = append(fetchInodes, c.inode)
			}
		}
	}

	attrByInode := make(map[uint64][]byte, len(fetchInodes))
	attrFetchErr := false
	for start := 0; start < len(fetchInodes); start += dirAttrChunk {
		end := start + dirAttrChunk
		if end > len(fetchInodes) {
			end = len(fetchInodes)
		}
		keys := make([]string, 0, end-start)
		for _, ino := range fetchInodes[start:end] {
			keys = append(keys, "i"+strconv.FormatUint(ino, 10))
		}
		vals, merr := rc.readAttrs(ctx, keys)
		if merr != nil {
			attrFetchErr = true
			break
		}
		for i, v := range vals {
			if str, okS := v.(string); okS {
				attrByInode[fetchInodes[start+i]] = []byte(str)
			}
		}
	}

	// An inode that a save of this client holds goes to that save, and one that
	// another link of the file holds stays there. This name gets a temporary
	// one (saved_names.go).
	named := make(map[uint64]bool)
	links := make(map[string]uint64) // the names here of files with several
	for _, c := range fetchChildren {
		if !c.isDir && decodeInodeNlink(attrByInode[c.inode]) > 1 {
			links[c.childPath] = c.inode
		}
	}
	for i, c := range fetchChildren {
		linked := links[c.childPath] != 0
		second := linked && named[c.inode]
		if at := rc.store.linkHolder(c.inode, c.childPath); linked && at != nil {
			// A name that left this folder does not keep it.
			second = second || path.Dir(c.childPath) != path.Dir(at.Path) || links[at.Path] == c.inode
		}
		if linked && !second {
			named[c.inode] = true
		}
		if !c.isDir && (second || rc.store.saveHolds(c.inode, c.childPath)) {
			fetchChildren[i].inode = rc.store.temporaryInodeOf(&Entry{Path: c.childPath, Inode: c.inode})
			if attr, ok := attrByInode[c.inode]; ok {
				attrByInode[fetchChildren[i].inode] = attr
			}
		}
	}
	toUpsert, newDirs = buildReconcileChildEntries(fetchChildren, attrByInode, rc.store.LookupByPath)
	for _, e := range toUpsert {
		if rc.store.rightsWait(e.Inode) {
			e.Mode = keepRights(e.Mode, rc.store.LookupByInode(e.Inode))
		}
	}
	toUpsert = rc.leaveUnsentSavesObserved(toUpsert, unsentBefore, dirInode)
	for _, e := range toUpsert {
		// The Mac's own bytes keep their true mtime here too (#100 review b
		// M1: a folder read can publish the Mac's own save first).
		// Both files and directories are fenced with pre-read versions and
		// fence.DeleteGen so even a strict=false attempt never resurrects a
		// deleted folder or overwrites a replaced one.
		if e.span != nil {
			if !e.IsDir {
				e.span.own = rc.store.ownBytes(e.Inode, e.Size, e.Mtime, e.span.ctime, e.span.sig)
			}
			e.span.from, e.span.fenced = from[e.Path], true
			e.span.deleteFenced, e.span.deleteFence = true, fence.DeleteGen
		}
	}
	// Whatever happens below, a folder whose own row this read moves takes the
	// rows below it along: no later read would find that they stayed behind.
	folders := rc.traceFormerNames(toUpsert, attrByInode, links)
	defer rc.followMovedFolders(folders)
	if len(folders) > 0 {
		if dirFence != nil && rc.store.DirMutationGen(storeParent) != dirFence.gen {
			return false, errFolderChanged
		}
		inParent := rc.announceMovedFolders(folders, &token, storeParent)
		if dirFence != nil && inParent > 0 {
			want := DirMutationGen{epoch: dirFence.gen.epoch, count: dirFence.gen.count + uint64(inParent)}
			if rc.store.DirMutationGen(storeParent) != want {
				return false, errFolderChanged
			}
			dirFence.gen = want
		}
	}
	attrDecodeMiss := false
	for _, c := range fetchChildren {
		if _, _, ok := decodeInodeAttr(attrByInode[c.inode]); !ok {
			attrDecodeMiss = true
			rc.scheduleAttrRetryWithBackend(dirInode, token.backend)
			break
		}
	}
	if attrFetchErr {
		jmlog.Warn("reconcileDir: attr MGET failed; unreadable children deferred for retry",
			"dir_inode", dirInode, "children", len(children), "fetched", len(fetchInodes))
	}

	if skippedFiltered > 0 {
		noteScanFilteredSkip("reconcileDir children", parentPath, skippedFiltered)
	}

	owned, err := rc.applyReconcileUpsertsOwnedDir(toUpsert, &token, dirFence)
	if errors.Is(err, ErrMirrorConflict) && dirFence != nil && rc.store.DirMutationGen(storeParent) != dirFence.gen {
		return false, errFolderChanged
	}
	if errors.Is(err, ErrMirrorConflict) {
		// While a save of this Mac is being accepted, the Store takes no change
		// of a folder it has. The rest of the listing does not wait for that:
		// it is what a teammate added, renamed or replaced.
		rest := make([]*Entry, 0, len(toUpsert))
		var later []string
		for _, e := range toUpsert {
			if at := rc.store.LookupByPath(e.Path); e.IsDir && at != nil && at.Inode == e.Inode {
				later = append(later, e.Path)
			} else {
				rest = append(rest, e)
			}
		}
		if len(later) > 0 {
			owned, err = rc.applyReconcileUpsertsOwnedDir(rest, &token, dirFence)
			if errors.Is(err, ErrMirrorConflict) && dirFence != nil && rc.store.DirMutationGen(storeParent) != dirFence.gen {
				return false, errFolderChanged
			}
			owned = append(owned, later...)
		}
	}
	if err != nil {
		if strict && errors.Is(err, errScanPublicationInvalidated) && rc.onlyPublicationMoved(token) {
			return false, errFolderChanged
		}
		if rc.requeueAfterPublicationRace(dirInode, parentPath, token, err) {
			return false, nil
		}
		rc.scheduleAttrRetryWithBackend(dirInode, token.backend)
		return false, err
	}
	// Rows of which only the rights differ. One that was just written has a new
	// version, and the right mode already. Applied after scopedPruneOwned so it
	// does not bump dirMutGen ahead of our own dirFence check.
	var rights []seenRights
	for _, c := range fetchChildren {
		if e := byInode[c.inode]; e != nil && e.Path == c.childPath {
			rights = sawRights(rights, e, attrByInode[c.inode])
		}
	}
	ownedSet := make(map[string]struct{}, len(owned))
	for _, p := range owned {
		ownedSet[p] = struct{}{}
	}
	for _, e := range toUpsert {
		if e.IsDir || StreamPartialName(e.Name) || e.inodeYielded || (e.span != nil && e.span.again) {
			continue
		}
		if _, held := ownedSet[e.Path]; held {
			continue
		}
		rc.noteFileHeard(e.Inode, asked)
	}
	deferred, folderAgain := rc.readAgain(dirInode, toUpsert, owned)
	rc.readSlicesOf(toUpsert)

	// B4' burst-ordering fix: requeue newly-discovered child dirs into the
	// LIVE push coalescer (wired only while a subscription is up), so a
	// burst-created subtree is walked top-down until nothing new upserts —
	// debounced, burst-ceilinged, idempotent. Runs AFTER the upserts land so
	// the requeued reconcile can resolve the child via LookupByInode. Without
	// this, a tree created in one burst (server-side import, farm fan-out)
	// mirrors only its top level: the children's own create-events arrived
	// before their parent was mirrored and were dropped as unknown-ancestor,
	// and the SCAN backstop is tunnel-gated — measured live as B4' (server
	// content invisible to the client indefinitely on cellular).
	if len(newDirs) > 0 {
		if fnp := rc.keyspaceRequeue.Load(); fnp != nil {
			requeued := 0
			for _, ino := range newDirs {
				// Skip any dir whose upsert was refused (e.g. deleted during read):
				// requeueing an absent inode would trigger a spurious unknown-ancestor SCAN.
				if rc.store.LookupByInode(ino) == nil {
					continue
				}
				(*fnp)(ino)
				requeued++
			}
			if requeued > 0 {
				jmlog.Info("metadata keyspace push: requeued newly-discovered dirs",
					"parent", parentPath, "count", requeued)
			}
		}
	}

	if dirFence != nil && rc.store.DirMutationGen(storeParent) != dirFence.gen {
		return false, errFolderChanged
	}

	// Scoped prune: any store child of storeParent whose name is NOT in the
	// fresh Redis set is a removal candidate — but only after the SAME QA-30
	// guards syncMetadata uses (Layer C pin guard, Layer A FUSE-present guard).
	// Reusing these guards is mandatory to not re-open the QA-30 ESTALE bug.
	// storeParent (not parentPath) is the children-index key — see above.
	ownedSpared, pruned, err := rc.scopedPruneOwned(storeParent, freshNames, &token, from)
	if err != nil {
		if strict && errors.Is(err, errScanPublicationInvalidated) && rc.onlyPublicationMoved(token) {
			return false, errFolderChanged
		}
		if rc.requeueAfterPublicationRace(dirInode, parentPath, token, err) {
			return false, nil
		}
		rc.scheduleAttrRetryWithBackend(dirInode, token.backend)
		return false, err
	}
	rc.takeRights(rights)
	if deferred || ownedSpared {
		// A foreground mutation (a save, a rename) owns a child. That is a
		// wait, not a failure: the rest of the folder is published and
		// refreshed below, and the folder is read again after the owner has
		// published (owned_deferral.go). The failure path would mark push
		// DEGRADED and record baseline debt (review H1 of #100).
		rc.deferOwnedDirAgain(dirInode)
		first := ""
		if len(owned) > 0 {
			first = owned[0]
		}
		jmlog.Info("metadata keyspace push: reconcileDir deferred children owned by a local mutation",
			"parent", parentPath, "owned", len(owned), "prune_spared", ownedSpared, "first", first)
	} else {
		rc.ownedDeferrals.clearAgain(dirInode)
	}

	// Advance the memory-only NFS visibility generation only when membership
	// actually changed (upserted or pruned rows). An empty or unchanged
	// reconcile (such as the post-discovery requeue of a new empty folder) must
	// not clobber an explicit historical directory mtime with time.Now().
	rc.lifecycleMu.Lock()
	if rc.scanTokenValidLocked(token) {
		if len(toUpsert) > 0 || pruned > 0 {
			rc.store.NoteDirectoryChanged(parentPath)
		}
		rc.publicationGeneration++
	} else {
		rc.lifecycleMu.Unlock()
		if strict && rc.onlyPublicationMoved(token) {
			return false, errFolderChanged
		}
		if rc.requeueAfterPublicationRace(dirInode, parentPath, token, errScanPublicationInvalidated) {
			return false, nil
		}
		rc.scheduleAttrRetryWithBackend(dirInode, token.backend)
		return false, errScanPublicationInvalidated
	}
	rc.lifecycleMu.Unlock()
	rc.ownedDeferrals.clearRace(dirInode)
	if !folderAgain {
		rc.ownedDeferrals.clearOvertaken(dirInode)
	}
	rc.offerCacheCandidates(toUpsert, token)

	jmlog.Info("metadata keyspace push: reconcileDir",
		"inode", dirInode, "parent", parentPath, "children", len(raw), "upserted", len(toUpsert))
	return !attrFetchErr && !attrDecodeMiss && !deferred && !ownedSpared, nil
}

func (rc *RedisClient) applyReconcileUpserts(entries []*Entry) error {
	token := rc.scanToken()
	return rc.applyReconcileUpsertsWithToken(entries, &token)
}

func (rc *RedisClient) applyReconcileUpsertsWithToken(entries []*Entry, token *scanBaselineToken) error {
	_, err := rc.applyReconcileUpsertsOwned(entries, token)
	return err
}

// applyReconcileUpsertsOwned also returns the paths the Store skipped because
// a foreground mutation owned them (metadata/foreground_owner.go); the caller
// schedules a retry for them.
// still reports that the folder the entries describe has not changed since it
// was read.
func (rc *RedisClient) applyReconcileUpsertsOwned(entries []*Entry, token *scanBaselineToken, still ...func() bool) (owned []string, err error) {
	return rc.applyReconcileUpsertsOwnedDir(entries, token, nil, still...)
}

func (rc *RedisClient) applyReconcileUpsertsOwnedDir(entries []*Entry, token *scanBaselineToken, dirFence *dirFenceCheck, still ...func() bool) (owned []string, err error) {
	if token.store.StoreID == "" {
		epoch, err := rc.store.CaptureStoreEpoch()
		if err != nil {
			return nil, err
		}
		token.store = epoch
	}
	if dirFence != nil && rc.store.DirMutationGen(dirFence.dir) != dirFence.gen {
		return nil, ErrMirrorConflict
	}
	if len(still) > 0 && !still[0]() {
		return nil, ErrMirrorConflict
	}
	for start := 0; start < len(entries); start += 500 {
		end := start + 500
		if end > len(entries) {
			end = len(entries)
		}
		chunk := entries[start:end]
		err := rc.fencedScanMutation(token, func() error {
			// Use the same transaction-level accepted-publication guard as a
			// full SCAN. Preserve the keyspace byte-cache callback, but admit
			// it only for entries this guarded transaction will publish.
			next, skipped, err := rc.store.reconcileUpsertBatchOwnedDir(chunk, token.store, dirFence, still...)
			if err == nil {
				token.store, still = next, nil // dirFence.gen already advanced under writeMu
				owned = append(owned, skipped...)
			}
			return err
		})
		if err != nil {
			return owned, err
		}
	}
	return owned, nil
}

// scopedPrune removes store children of parentPath that are absent from the
// fresh Redis child-name set, applying the local-publication, QA-30 Layer C
// (pin), and Layer A (FUSE Lstat) guards. Unlike the full SCAN's
// PruneThreshold ladder, a push 'hdel'/'del' is an authoritative, targeted
// delete signal for established backend entries, so we act on a single
// observation. A LocalOnly child is different: its NFS create is already
// visible in the local mirror while JuiceFS may not have published the parent
// directory hash yet. Absence from that hash is therefore not delete evidence
// until a later reconcile actually observes the child and clears LocalOnly.
func (rc *RedisClient) scopedPrune(parentPath string, freshNames map[string]struct{}) {
	token := rc.scanToken()
	_ = rc.scopedPruneWithToken(parentPath, freshNames, &token)
}

func (rc *RedisClient) scopedPruneWithToken(parentPath string, freshNames map[string]struct{}, token *scanBaselineToken) error {
	_, _, err := rc.scopedPruneOwned(parentPath, freshNames, token, nil)
	return err
}

// scopedPruneOwned is scopedPruneWithToken that spares (with their ancestors)
// rows a foreground mutation owns and reports whether it spared any and how
// many entries were pruned, so the caller requeues the folder instead of
// treating it as a failure (foreground_owner.go; review H1 of #100). from has
// the rows' versions from before the listing was asked for: a "._" row that is
// not among them stays.
func (rc *RedisClient) scopedPruneOwned(parentPath string, freshNames map[string]struct{}, token *scanBaselineToken, from map[string]MirrorToken) (ownedSpared bool, pruned int, err error) {
	children, err := rc.store.listAbsentChildren(parentPath, freshNames)
	if err != nil || len(children) == 0 {
		if err == nil {
			rc.folderDecided(rc.folderInode(parentPath))
		}
		return ownedSpared, 0, nil
	}

	var candidates []string // internal paths to delete
	lostLocal := make(map[string]bool)
	candidateEntries := make(map[string]*Entry)
	for _, ch := range children {
		if _, present := freshNames[ch.Name]; present {
			continue
		}
		// A local NFS create is inserted into the mirror before JuiceFS commits
		// its directory entry to Redis. The self-write pub/sub echo deliberately
		// preserves LocalOnly; only seeing this exact child in HGETALL/full SCAN
		// clears it. During a burst, HGETALL can therefore contain the first
		// drained files while later files are still local-only. Pruning those
		// later entries made valid files disappear between close and reopen in
		// the live multi-track FUSE workflow. LocalOnly is the authoritative
		// publication-gap guard; explicit local Remove already deletes the row.
		//
		// Once a file's upload has completed (spool guard no longer keeps the
		// name) and the row has not changed since before HGETALL was asked,
		// absence from the server means a peer deleted it before any listing
		// cleared LocalOnly (FILES-7, same proof as ghost_sidecar.go).
		sidecar := AppleDouble(ch.Name) && !ch.IsDir
		if sidecar {
			if before, had := from[ch.Path]; !had || before != ch.Version || !rc.sidecarMayGo(ch) {
				continue
			}
			lostLocal[ch.Path] = true
		} else if ch.LocalOnly {
			if before, had := from[ch.Path]; !had || before != ch.Version || !rc.localFileMayGo(ch) {
				continue
			}
			lostLocal[ch.Path] = true
		} else if from != nil {
			if before, had := from[ch.Path]; !had || before != ch.Version {
				continue
			}
		}
		// Task #78: internal-namespace DESCENDANT rows (.trash/…,
		// .juicemount/…) are managed by the one-time open-GC + push-insert
		// filter, never by push-prune. Post-GC none should exist; if one does
		// (seeded by an older build mid-session), a prune attempt here would
		// just churn through Layer A every root reconcile (FUSE shows the
		// path present → spared → re-candidate next cycle).
		//
		// Batch-3 adversarial review #5: scanFilteredDescendant, NOT
		// scanFilteredPath — the BARE ".trash"/".juicemount" dir rows stay
		// eligible as candidates so the QA-30 per-path FUSE Lstat below can
		// prune them if the backend namespace is ever genuinely removed.
		// While the namespace exists, FUSE shows it present and the spare
		// keeps the row (bounded: 2 extra Lstats worst case per root
		// reconcile that reaches this loop).
		if scanFilteredDescendant(ch.Path) {
			continue
		}
		candidates = append(candidates, ch.Path)
		candidateEntries[ch.Path] = ch
	}
	if len(candidates) == 0 {
		rc.folderDecided(rc.folderInode(parentPath))
		return ownedSpared, 0, nil
	}
	atOnce := namesPerRead()
	if len(candidates) > atOnce {
		// Only some are dealt with in this read. Names that must stay do not
		// keep the others from their turn.
		rand.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
	}
	// === The minute after an outage (NFSv3 sprint slow-link false-flap, fix b.2,
	// task #66; feed_gap.go outageRest) ===
	// While the server is away or came back a moment ago, a name that is missing
	// proves nothing: one such observation once removed real files in the middle
	// of a copy. Such a name stays, and the folder is read again when the minute
	// is over. Only what the server proves goes on (movedAway), and it still
	// passes every guard below. The proof is about the file and not about the
	// name: a teammate may have saved a new file under it. So the folder is read
	// again in any case. A folder with no missing name is not put off.
	// This holds no rc.mu, so RecentlyDegraded's RLock cannot deadlock here.
	outage := rc.RecentlyDegraded(outageRest)
	if left := rc.newsFirst(); outage && left > 0 {
		rc.readFolderAfterNews(rc.folderInode(parentPath), left)
		return ownedSpared, 0, nil
	}
	more := false // names are left for the next read
	if outage {
		var proven []string
		// A list without a single name is what a half server gives. It counts
		// only when the folder itself is gone.
		if len(freshNames) > 0 || rc.folderProvenGone(parentPath) {
			proven, more = rc.provenGone(rc.folderInode(parentPath), candidates, candidateEntries)
		}
		if n := len(candidates) - len(proven); n > 0 {
			jmlog.Info("metadata keyspace push: scoped prune deferred (backend degraded)",
				"parent", parentPath, "candidates", n, "proven", len(proven))
		}
		rc.readFolderAfterOutage(rc.folderInode(parentPath))
		if candidates = proven; len(candidates) == 0 {
			return ownedSpared, 0, nil
		}
	}
	// Capture the candidate subtree before the FUSE absence probe. The Store
	// commit checks these versions and each directory's child membership again.
	subtrees := make(map[string][]*Entry, len(candidates))
	for _, p := range candidates {
		var err error
		subtrees[p], err = rc.collectSubtreeEntries(p)
		if err != nil {
			return ownedSpared, 0, err
		}
	}

	// === V2.3 G0: FUSE identity gate — skip this scoped prune when the
	// mountpoint has no real filesystem mounted (kext not loaded / mount
	// absent / wedged). The per-path FUSE Lstat spare below reads ENOENT for
	// everything against a plain directory, disabling its protection exactly
	// when it's needed most. The backstop SCAN re-derives these candidates
	// once the mount is real.
	if identOK, identReason := pin.FUSEIdentityState(); !identOK {
		jmlog.Warn("scoped prune: FUSE identity gate failed — skipping",
			"parent", parentPath, "reason", identReason,
			"would_have_pruned", len(candidates))
		return ownedSpared, 0, nil
	}

	// === QA-30 Layer D: never prune a spool-pending path ===
	// A path with a LIVE write-spool entry was just created by the user and is
	// still draining from local SSD — it is DEFINITIVELY live-and-local. It is
	// absent from the fresh Redis name set (not yet drained) and absent from
	// FUSE (only on the spool), so Layers A and C below both MISS it; pruning it
	// would Forget its path-stable Track-B NFS handle and surface ESTALE
	// mid-copy (live build-438 error 100070). Applied FIRST (before the per-path
	// FUSE Lstat) because the index probe is an O(1) in-memory lookup — far
	// cheaper than a FUSE round-trip — and spares the candidate before any
	// expensive verification. Candidate paths are store/JuiceFS-internal
	// (Entry.Path), the exact scheme the spool keys its index by (Create passes
	// the same string to store.MakeEntry and OpenWrite), so no conversion is
	// needed. The final toDelete set is re-filtered below to also spare any
	// spool-pending DESCENDANT of a (wrongly) candidate directory.
	{
		var spared int
		candidates, spared = rc.filterSpoolPending(candidates)
		if spared > 0 {
			jmlog.Info("metadata keyspace push: scoped prune: spared spool-pending",
				"count", spared, "parent", parentPath)
		}
		if len(candidates) == 0 {
			return ownedSpared, 0, nil
		}
	}

	// === QA-30 Layer C: never prune pinned paths ===
	pinned, perr := rc.store.pinnedSetPublic()
	if perr != nil {
		jmlog.Warn("metadata keyspace push: pin-checker error, skipping scoped prune",
			"error", perr.Error(), "would_have_pruned", len(candidates), "parent", parentPath)
		return ownedSpared, 0, nil
	}
	pinnedInternal := make(map[string]struct{}, len(pinned))
	if len(pinned) > 0 {
		for mp := range pinned {
			pinnedInternal[rc.internalFromMounted(mp)] = struct{}{}
		}
		filtered := candidates[:0]
		for _, p := range candidates {
			if _, ok := pinnedInternal[p]; ok {
				continue // pinned — spare it
			}
			filtered = append(filtered, p)
		}
		candidates = filtered
	}
	if len(candidates) == 0 {
		return ownedSpared, 0, nil
	}

	// === QA-30 Layer A: per-path FUSE Lstat verification ===
	// A FUSE-present-but-Redis-absent child means JuiceFS still has it; keep
	// it. A timed-out Lstat means FUSE is degraded; don't prune (retry later).
	if rc.fuseRoot != "" {
		if len(candidates) > atOnce {
			candidates, more = candidates[:atOnce], true
		}
		verified := candidates[:0]
		lstatTimeouts := 0
		// A few at once: on a far link each question is a round trip. When the
		// mount does not answer, not every name is asked.
		degraded := func() bool { return lstatTimeouts >= 4 && lstatTimeouts*4 > len(candidates) }
		rc.refreshesPass(token, func() {
			for start := 0; start < len(candidates) && !degraded(); start += lstatsAtOnce {
				names := candidates[start:min(start+lstatsAtOnce, len(candidates))]
				var absent, answered [lstatsAtOnce]bool
				var asked sync.WaitGroup
				for i, p := range names {
					asked.Add(1)
					go func() {
						defer asked.Done()
						absent[i], answered[i] = lstatNotExistWithTimeout(rc.fusePathFor(p), lstatLimit())
					}()
				}
				asked.Wait()
				for i, p := range names {
					switch {
					case !answered[i]:
						lstatTimeouts++
					case absent[i]:
						verified = append(verified, p)
					} // else: FUSE says present — keep it (drop from candidates)
				}
			}
		})
		if len(verified) < len(candidates) || more {
			// The local mount may only remember the name. Ask once more. What
			// went while the server was away is forgotten when the minute after
			// the outage is over.
			switch {
			case outage:
				rc.readFolderAfterOutage(rc.folderInode(parentPath))
			case lstatTimeouts > 0:
				rc.askMountAgain(rc.folderInode(parentPath))
			default:
				rc.readFolderLater(rc.folderInode(parentPath))
			}
		} else if !outage {
			rc.folderDecided(rc.folderInode(parentPath))
		}
		// Same >25% (floor 4) degraded-FUSE bail as syncMetadata.
		if degraded() {
			jmlog.Warn("metadata keyspace push: FUSE degraded, skipping scoped prune",
				"timeouts", lstatTimeouts, "candidates", len(candidates), "parent", parentPath)
			return ownedSpared, 0, nil
		}
		candidates = verified
	}

	candidates, elsewhere := rc.movedElsewhere(parentPath, candidates, candidateEntries, subtrees)
	ownedSpared = ownedSpared || elsewhere // this folder is read again after the other one
	if len(candidates) == 0 {
		return ownedSpared, 0, nil
	}

	// Expand directory candidates to their full subtrees. Neither Delete nor
	// DeletePaths prefix-prunes, so an rmdir/subtree-delete (HDEL d{parent}
	// <dirname>) would otherwise leave the directory's descendants orphaned in
	// the store until the rare backstop SCAN. We gather descendants from the
	// in-memory children index (no Redis round-trip) and delete the whole set
	// atomically with commit-time preconditions.
	toDelete := make([]*Entry, 0, len(candidates))
	for _, p := range candidates {
		toDelete = append(toDelete, candidateEntries[p])
		toDelete = append(toDelete, subtrees[p]...)
	}

	// === QA-30 Layer D (subtree pass): re-filter the FINAL toDelete set ===
	// collectSubtree expanded each candidate DIRECTORY to its descendants. A
	// spool-pending FILE can live inside a candidate dir (e.g. the dir's Redis
	// entry vanished but a child is still draining from the spool), and the
	// candidate-root filter above only vetted the roots. Filtering the whole
	// toDelete set here guarantees no spool-pending, pinned, or local-only
	// descendant is deleted. Its ancestor directory must also survive while
	// genuinely-gone siblings remain eligible.
	{
		selected := make(map[string]*Entry, len(toDelete))
		spoolGuard := rc.loadSpoolGuard()
		for _, e := range toDelete {
			selected[e.Path] = e
		}
		var spared int
		for _, e := range toDelete {
			_, isPinned := pinnedInternal[e.Path]
			isSpoolPending := spoolGuard != nil && spoolGuard(e.Path)
			// The Mac's own rename or remove of this name publishes it.
			isOwned := rc.store.ForegroundOwned(e.Path)
			if isOwned {
				ownedSpared = true
			}
			localOnly := e.LocalOnly && !lostLocal[e.Path]
			if !localOnly && !isPinned && !isSpoolPending && !isOwned {
				continue
			}
			// A deleted folder may still hold an uploaded LocalOnly regular file
			// whose own folder has not been reconciled yet (lostLocal only covers
			// direct children of parentPath). Requeue that file's parent folder
			// and this parent so the child is proven-gone under its own pre-read
			// version snapshot and the empty folder is pruned on the next pass.
			if localOnly && !isPinned && !isSpoolPending && !isOwned && rc.localFileMayGo(e) {
				rc.deferOwnedPath(e.Path)
				ownedSpared = true
			}
			spared++
			for p := e.Path; ; p = parentKeyOf(p) {
				delete(selected, p)
				if p == parentPath || p == "." {
					break
				}
			}
		}
		kept := toDelete[:0]
		for _, e := range toDelete {
			if _, ok := selected[e.Path]; ok {
				kept = append(kept, e)
			}
		}
		toDelete = kept
		if spared > 0 {
			jmlog.Info("metadata keyspace push: scoped prune: spared protected descendants",
				"count", spared, "parent", parentPath)
		}
		if len(toDelete) == 0 {
			return ownedSpared, 0, nil
		}
	}

	// A removed directory can cover an arbitrary cached subtree. toDelete has
	// already been expanded to every descendant, so invalidate exact file
	// inodes before mirror deletion instead of evicting unrelated working-set
	// mappings across the entire volume.
	if identOK, identReason := pin.FUSEIdentityFresh(); !identOK {
		jmlog.Warn("scoped prune: FUSE identity changed after probes — skipping",
			"parent", parentPath, "reason", identReason)
		return ownedSpared, 0, nil
	}
	err = rc.fencedScanMutation(token, func() error {
		return rc.store.DeleteLost(toDelete)
	})
	if IsForegroundOwned(err) {
		// An owner began after the spare above: nothing deleted, try again.
		return true, 0, nil
	}
	if err != nil {
		jmlog.Warn("metadata keyspace push: scoped prune delete", "parent", parentPath, "error", err.Error())
		return ownedSpared, 0, err
	}
	jmlog.Info("metadata keyspace push: scoped prune",
		"parent", parentPath, "removed_roots", len(candidates), "removed_total", len(toDelete))
	// Only after a read that removed something: names that all have to stay would
	// have the folder read without end.
	if read := rc.keyspaceRequeue.Load(); more && read != nil {
		(*read)(rc.folderInode(parentPath))
	}
	return ownedSpared, len(toDelete), nil
}

// namesPerRead is how many missing names one read of a folder deals with. The
// next read follows by itself. On a far link a read has the turn alone, and
// 1,000 questions to the mount take minutes. Near the server each read lists the
// whole folder again for less than a second of questions.
func namesPerRead() int {
	if onFarLink() {
		return 200
	}
	return 2000
}

// lstatsAtOnce is how many names scopedPrune asks the local mount about at the
// same time: half of what lstatGate lets through.
const lstatsAtOnce = 4

// lstatLimit is how long the local mount may take for a name. On a far link one
// answer takes about five round trips.
func lstatLimit() time.Duration {
	if onFarLink() {
		return 3 * time.Second
	}
	return time.Second
}

// folderProvenGone reports that the server proves that a folder of the list is
// not where the list has it. The top folder is never gone.
func (rc *RedisClient) folderProvenGone(dir string) bool {
	row := rc.store.LookupByPath(dir)
	if row == nil || !row.IsDir {
		return false
	}
	gone, _ := rc.provenGone(rc.folderInode(parentKeyOf(dir)), []string{dir}, map[string]*Entry{dir: row})
	return len(gone) == 1
}

// provenGone keeps the candidates whose deletion or move the server proves. No
// answer proves nothing. More than one read deals with are not looked for; then
// more is true.
func (rc *RedisClient) provenGone(dirInode uint64, candidates []string, rows map[string]*Entry) (kept []string, more bool) {
	if dirInode == 0 || !rc.Connected() || !reachableNow() {
		return nil, false
	}
	entries := make([]*Entry, len(candidates))
	for i, p := range candidates {
		entries[i] = rows[p]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	proven, more, err := rc.movedAway(ctx, dirInode, entries)
	if err != nil {
		jmlog.Info("metadata keyspace push: scoped prune: no answer about missing names", "error", err.Error())
		return nil, false
	}
	for _, p := range candidates {
		if proven[p] {
			kept = append(kept, p)
		}
	}
	return kept, more
}

// filterSpoolPending applies QA-30 Layer D to a prune candidate set: it removes
// every path that the injected spool guard reports as live-and-local (a
// not-yet-drained write-spool entry). Returns the kept paths (in place, reusing
// the backing array) and the count spared. When no guard is wired (nil) it is a
// no-op returning paths unchanged. The guard is loaded via the race-clean
// accessor (review FIX 1), so this is safe to call from the reconcile goroutine
// while SetSpoolGuard concurrently installs the guard.
//
// Shared by BOTH prune paths so the spool-pending spare is symmetric:
// scopedPrune (keyspace push) and syncMetadata (periodic full-SCAN backstop,
// review FIX 2). A spool-pending path is absent from Redis (not yet drained)
// AND absent from FUSE (only on the spool), so Layers A (FUSE Lstat) and C
// (pin) both MISS it; pruning it would Forget its path-stable Track-B NFS
// handle and surface ESTALE mid-copy (live build-438 error 100070).
func (rc *RedisClient) filterSpoolPending(paths []string) (kept []string, spared int) {
	guard := rc.loadSpoolGuard()
	if guard == nil || len(paths) == 0 {
		return paths, 0
	}
	kept = paths[:0]
	for _, p := range paths {
		if guard(p) {
			spared++
			continue
		}
		kept = append(kept, p)
	}
	return kept, spared
}

// collectSubtree returns every store path strictly below `root` (its
// descendants), gathered breadth-first from the in-memory children index.
// Used to prefix-prune a removed directory's subtree, since the Store's
// Delete/DeletePaths only remove the exact paths given. Returns nil if `root`
// has no children (a plain file). The QA-30 guards in scopedPrune already
// vetted `root`; descendants of a vanished directory are themselves gone, so
// they don't need re-verification (the directory's absence in Redis is
// authoritative for its whole subtree).
func (rc *RedisClient) collectSubtree(root string) []string {
	var out []string
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		children, err := rc.store.ListChildren(cur)
		if err != nil {
			continue
		}
		for _, ch := range children {
			out = append(out, ch.Path)
			if ch.IsDir {
				queue = append(queue, ch.Path)
			}
		}
	}
	return out
}

func (rc *RedisClient) collectSubtreeEntries(root string) ([]*Entry, error) {
	var out []*Entry
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		children, err := rc.store.ListChildren(cur)
		if err != nil {
			return nil, err
		}
		for _, ch := range children {
			out = append(out, ch)
			if ch.IsDir {
				queue = append(queue, ch.Path)
			}
		}
	}
	return out, nil
}
