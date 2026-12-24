// Package health — reachability monitor.
//
// Reachability actively probes whether a configured backend host:port is
// reachable from this Mac. Used by the offline-mode auto-engage path: when
// the network drops, we want to know within ~5 seconds so we can fail-fast
// un-pinned reads instead of letting the kernel-NFS timeout cascade into
// Finder hangs.
//
// Design constraints (from docs/ROADMAP/tier-4-network-resilience.md
// "NETWORK-MONITOR-SPECIFIC NON-NEGOTIABLES"):
//
//   - The probe MUST be a cheap TCP connect, not a Redis EVAL or a MinIO
//     HEAD. Don't load the network we're already worried is degraded.
//   - Don't flip state on a single failed probe — use a debounced signal.
//   - Distinguish "currently reachable" from "last seen reachable N ago"
//     so consumers can implement their own grace windows.
//
// Cadence: 2-second base probe interval, 2-consecutive-failure threshold
// to transition reachable→unreachable, 1-success threshold to transition
// back. A failed probe that does not yet flip the state is confirmed by a
// second probe after confirmDelay (250 ms) instead of waiting a full interval,
// so the second failure costs one probe timeout, not one interval.
//
// Offline detection bound on a real network drop (T = effective probe
// timeout, I = base interval, W = liveness window = 2*I, c = confirmDelay):
//
//	no recent backend traffic:  I + 2T + c      LAN (T=1s): ~4.3 s
//	traffic right up to the cut: W + I + 2T + c  LAN: ~8.3 s; 200 ms WAN (T~2s): ~10.3 s
//
// In normal use Redis traffic is nearly always flowing, so the second row is
// the realistic one: 4-8 s on a LAN. A Redis reply counts as proof only if it
// came back within liveness.MaxProofLatency (2 s), so a bufferbloated link
// whose replies take tens of seconds cannot hold the volume online.
//
// T is capped by maxDialTimeout (10 s, JM_REACH_MAX_DIAL_MS), so the absolute
// worst case is W + I + 2*10s + c ≈ 26.3 s on a link with multi-second RTT.
//
// Lossy-link rule (2026-11-11 lab, 200 ms RTT, 1% loss each way): one lost SYN
// or PING costs a full TCP retransmit (1 s initial RTO), which used to exceed a
// 1 s probe budget and flip the volume offline after a single probe — 38 flaps
// in 80 minutes, each one refusing un-pinned opens with ENXIO. Now (a) on a WAN
// the probe budget includes one retransmit, (b) two consecutive failures are
// required, and (c) any Redis reply or completed drain within W counts as
// proof the link works and resets the failure streak.
// Probe cost: <1 ms per attempt on a healthy LAN.
package health

import (
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/liveness"
)

const (
	// wanRTTThreshold is the smoothed probe RTT above which the link is
	// treated as a WAN and the probe budget gets one TCP retransmit of
	// headroom. LAN probes (handshake + PING) take a few milliseconds.
	wanRTTThreshold = 50 * time.Millisecond
	// retransmitAllowance is the extra budget for one lost SYN or PING. The
	// initial TCP retransmission timeout is 1 s (RFC 6298; macOS and Linux
	// both use it for SYN), so a single loss costs about 1 s.
	retransmitAllowance = 1 * time.Second
	// defaultConfirmDelay is the gap between a failed probe and the probe that
	// confirms it. Short, so real offline detection stays fast; non-zero, so
	// the confirm does not land in the same loss burst.
	defaultConfirmDelay = 250 * time.Millisecond
)

// ReachabilityCallback is invoked whenever the monitor's reachable
// state transitions. `reachable` is the new state; `reason` is a
// human-readable explanation suitable for logging or UI. Callbacks fire in
// transition order from a dedicated dispatcher (never the probe loop); they
// still MUST NOT block, because one callback delays later state delivery.
type ReachabilityCallback func(reachable bool, reason string)

type reachabilityTransition struct {
	reachable bool
	reason    string
	callbacks []ReachabilityCallback
}

// dialer is the interface segment of net.Dialer that we need. Pulled
// out so tests can inject a fake without touching real sockets.
type dialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// DialContextFunc adapts a function to the reachability dialer contract. Link
// uses this to make probes traverse its userspace encrypted route instead of
// probing the loopback proxy listener (which is reachable even when the far
// side is not).
type DialContextFunc func(context.Context, string, string) (net.Conn, error)

func (f DialContextFunc) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return f(ctx, network, address)
}

// Reachability monitors whether a backend host:port is reachable from
// this machine. Concurrent-safe; one instance per app process.
type Reachability struct {
	target         string
	remoteProbe    func(context.Context) (time.Duration, error)
	dialTimeout    time.Duration // FLOOR for the per-probe TCP dial timeout
	baseInterval   time.Duration // FLOOR for the probe cadence
	maxDialTimeout time.Duration // ceiling for the adaptive dial timeout
	adaptive       bool          // grow dialTimeout/interval with observed RTT
	wanRetransmit  bool          // add retransmitAllowance to the budget on a WAN
	failsToOffline int           // consecutive failures before flipping reachable→unreachable
	passesToOnline int           // consecutive successes before flipping unreachable→reachable
	confirmDelay   time.Duration // gap before the probe that confirms a failure

	// [JM6] Adaptive jitter tolerance (WAN/cellular). TCP-RTO-style smoothed
	// RTT + variance, measured from SUCCESSFUL probe dials. Only the probe loop
	// goroutine touches these (probe→update→next probe are sequential in loop()),
	// so no lock is needed. The effective dial timeout is
	// clamp(dialTimeout, 2*srtt + 4*rttvar, maxDialTimeout): on a LAN (sub-ms
	// RTT) the formula is far below the dialTimeout floor, so it clamps to the
	// floor and behavior is IDENTICAL to the fixed 1s/2s defaults — adaptation
	// engages only when RTT climbs into the hundreds of ms (a real WAN link),
	// where a fixed 1s timeout would otherwise flap on jitter spikes.
	srtt   time.Duration
	rttvar time.Duration

	// rttObserver, if set, receives the PING round trip of every successful
	// probe (one round trip on the open connection, not the handshake). The
	// network profile (netprofile) uses it to bootstrap link classification from
	// RTT before any throughput sample arrives. Kept as a plain func so this
	// package stays free of a netprofile import (clean layering). Called from the
	// probe loop goroutine; MUST NOT block.
	rttObserver func(time.Duration)

	// livenessHooks each return the elapsed time since the backend was last
	// proven reachable by REAL traffic over the same link the probe uses (a
	// completed drain / MinIO PUT, or any Redis reply). When a probe FAILS but a
	// hook reports a recent success (within livenessWindow), the failure is
	// treated as NOT-a-real-outage and the fail streak is reset — the probe
	// merely lost a packet on a lossy link, or queued behind bulk traffic on a
	// saturated uplink. A genuine outage stops all replies within seconds, the
	// window lapses, and the normal failure flip proceeds. Plain funcs keep
	// this package free of nfs/metadata imports. A hook returns a very large
	// duration when nothing has ever succeeded, which never satisfies the
	// window. Called from the probe-loop goroutine; MUST NOT block.
	livenessHooks []func() time.Duration

	// livenessOverride enables the drain-liveness override above. Default ON;
	// env kill-switch JM_REACH_DRAIN_LIVENESS=0 disables it so behavior is
	// byte-identical to the pre-fix monitor (WAN-tuning revert discipline —
	// docs/TUNING/REVERT_LOG.md). When disabled the hook is never consulted.
	livenessOverride bool

	// livenessWindow is the max age of a proven backend I/O that still suppresses
	// a probe failure. Sized to ~2*baseInterval so the override covers the brief
	// congestion spike that queues a cold SYN past its dial timeout, but lapses
	// fast on a real outage (the next probe after drains stop sees a stale hook
	// and flips). Derived once at construction from baseInterval.
	livenessWindow time.Duration

	dialer dialer

	mu               sync.RWMutex
	reachable        bool
	lastReachableAt  time.Time
	lastTransitionAt time.Time
	consecutiveFails int
	consecutivePass  int

	callbacksMu sync.Mutex
	callbacks   []ReachabilityCallback
	gone        *goneFile     // server_gone.go
	goneLook    time.Duration // how long it asks again; tests shorten it

	triggerCh chan struct{}
	// transitionCh keeps state notifications ordered without letting a slow
	// callback park the probe loop. The old "go cb" fan-out could deliver a
	// later online transition before an earlier offline transition, leaving UI
	// and auto-offline consumers in a stale state even though Reachable() was
	// correct. Transitions are rare; a modest buffer absorbs normal callback
	// latency, and overflow coalesces toward the newest truthful state.
	transitionCh chan reachabilityTransition
	stopCh       chan struct{}
	stopOnce     sync.Once
	running      atomic.Bool
}

// ReachabilityOption customizes monitor behavior. Defaults are tuned
// for tier-1's 5-second offline-detection target.
type ReachabilityOption func(*Reachability)

// WithBaseInterval sets the probe cadence under steady state.
// Default: 2 * time.Second.
func WithBaseInterval(d time.Duration) ReachabilityOption {
	return func(r *Reachability) { r.baseInterval = d }
}

// WithDialTimeout sets the per-probe TCP dial timeout. Default 1s.
// Should be strictly less than the base interval.
func WithDialTimeout(d time.Duration) ReachabilityOption {
	return func(r *Reachability) { r.dialTimeout = d }
}

// WithFailureThreshold sets the consecutive-failure count required
// to transition reachable→unreachable. Default 2. Values below 1 are
// treated as 1.
func WithFailureThreshold(n int) ReachabilityOption {
	return func(r *Reachability) {
		if n < 1 {
			n = 1
		}
		r.failsToOffline = n
	}
}

// WithConfirmDelay sets the gap between a failed probe and the probe that
// confirms it. Default 250 ms. A value at or above the base interval disables
// the early confirm (the next regular tick confirms instead).
func WithConfirmDelay(d time.Duration) ReachabilityOption {
	return func(r *Reachability) { r.confirmDelay = d }
}

// WithSuccessThreshold sets the consecutive-success count required
// to transition unreachable→reachable. Default 1 (fast recovery).
func WithSuccessThreshold(n int) ReachabilityOption {
	return func(r *Reachability) { r.passesToOnline = n }
}

// withDialer injects a custom dialer (test hook). Unexported because
// production code never needs it.
func withDialer(d dialer) ReachabilityOption {
	return func(r *Reachability) { r.dialer = d }
}

// WithDialContext routes probes through fn. A successful result must still
// answer the Redis protocol-level PING performed by probe(), so a connected
// local listener alone can never be mistaken for backend readiness.
func WithDialContext(fn func(context.Context, string, string) (net.Conn, error)) ReachabilityOption {
	return func(r *Reachability) {
		if fn != nil {
			r.dialer = DialContextFunc(fn)
		}
	}
}

// WithProbe keeps the regular adaptive reachability state machine while a
// surviving owner performs the actual backend RESP PING. A successful return
// must be protocol-level proof, never a local proxy TCP connect.
func WithProbe(fn func(context.Context) (time.Duration, error)) ReachabilityOption {
	return func(r *Reachability) { r.remoteProbe = fn }
}

// WithRTTObserver registers a callback invoked with the PING round trip of
// every SUCCESSFUL probe (with WithProbe: the remote probe's own RTT). Used to feed the network-profile link estimator. The
// callback runs on the probe-loop goroutine and MUST NOT block.
func WithRTTObserver(fn func(time.Duration)) ReachabilityOption {
	return func(r *Reachability) { r.rttObserver = fn }
}

// WithInitialRTT seeds the adaptive timeout from a bounded startup probe. The
// reachability probe performs a TCP handshake plus a Redis protocol PING, so a
// fixed 1s cold budget cannot obtain its first successful sample on an 800ms
// path. Reusing the already-measured handshake RTT avoids that bootstrap loop;
// normal LAN starts still clamp to the unchanged 1s floor.
func WithInitialRTT(sample time.Duration) ReachabilityOption {
	return func(r *Reachability) {
		if sample > 0 {
			r.observeRTT(sample)
		}
	}
}

// WithLivenessHook registers a hook returning the elapsed time since the
// backend was last proven reachable by real traffic (a completed drain / MinIO
// PUT, or a Redis reply) over the same physical link the probe uses. May be
// given more than once; any one recent proof is enough. It is consulted ONLY
// on a probe FAILURE: if a hook reports a success more recent than the
// liveness window (~2*baseInterval), the failure is suppressed and the fail
// streak is reset, because real traffic is positive proof the backend is
// reachable. A genuine outage stops all replies within seconds, the window
// lapses, and the normal 2-failure flip proceeds. A hook MUST return a large
// sentinel duration when nothing has ever succeeded so it never satisfies the
// window. nil hook → ignored. Disabled wholesale by JM_REACH_DRAIN_LIVENESS=0.
// Runs on the probe-loop goroutine and MUST NOT block.
func WithLivenessHook(fn func() time.Duration) ReachabilityOption {
	return func(r *Reachability) {
		if fn != nil {
			r.livenessHooks = append(r.livenessHooks, fn)
		}
	}
}

// NewReachability constructs a monitor against the given "host:port"
// target. The monitor starts in the "presumed reachable" state — it
// won't flip to unreachable until consecutive probes fail. This
// prevents a spurious "offline" notification at startup when the
// first probe is racing application initialization.
func NewReachability(target string, opts ...ReachabilityOption) *Reachability {
	r := &Reachability{
		target:           target,
		dialTimeout:      1 * time.Second,
		baseInterval:     2 * time.Second,
		maxDialTimeout:   10 * time.Second,
		adaptive:         true,
		wanRetransmit:    true,
		failsToOffline:   2,
		passesToOnline:   1,
		confirmDelay:     defaultConfirmDelay,
		goneLook:         goneLook,
		reachable:        true, // presumed reachable until proven otherwise
		livenessOverride: true, // drain-liveness false-flap suppression (kill: JM_REACH_DRAIN_LIVENESS=0)
		dialer:           &net.Dialer{},
		triggerCh:        make(chan struct{}, 1),
		transitionCh:     make(chan reachabilityTransition, 16),
		stopCh:           make(chan struct{}),
	}
	for _, opt := range opts {
		opt(r)
	}
	// livenessWindow is derived AFTER options so a non-default WithBaseInterval
	// scales it. ~2*baseInterval: long enough to cover a congestion spike that
	// queues a cold SYN past its dial timeout, short enough that a real outage
	// (drains stop) lapses it within a probe cycle or two.
	r.livenessWindow = 2 * r.baseInterval
	// Env overrides (operator escape hatch; defaults are LAN-safe).
	//   JM_REACH_ADAPTIVE=0         disable adaptive growth (fixed dialTimeout)
	//   JM_REACH_MAX_DIAL_MS=<n>    ceiling for the adaptive dial timeout
	//   JM_REACH_DRAIN_LIVENESS=0   disable the whole traffic-liveness override
	//                               (drain and Redis-reply proofs; REVERT_LOG).
	//                               JM_REACH_REDIS_LIVENESS=0 (read by the bridge
	//                               via liveness.ReachabilityHook) drops only the
	//                               Redis-reply proof.
	//   JM_REACH_WAN_RETRANSMIT=0   drop the 1 s WAN retransmit allowance only
	//                               (RTT adaptation stays on, as before 2026-11-11)
	//   JM_REACH_FAILS_TO_OFFLINE=<n>  consecutive failures before offline (1-5);
	//                               1 restores the pre-2026-11-11 single-probe flip
	if v := os.Getenv("JM_REACH_FAILS_TO_OFFLINE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 && n <= 5 {
			r.failsToOffline = n
		}
	}
	if os.Getenv("JM_REACH_WAN_RETRANSMIT") == "0" {
		r.wanRetransmit = false
	}
	if os.Getenv("JM_REACH_ADAPTIVE") == "0" {
		r.adaptive = false
	}
	if v := os.Getenv("JM_REACH_MAX_DIAL_MS"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil && ms >= 1000 {
			r.maxDialTimeout = time.Duration(ms) * time.Millisecond
		}
	}
	if os.Getenv("JM_REACH_DRAIN_LIVENESS") == "0" {
		r.livenessOverride = false
	}
	return r
}

// effectiveDialTimeout returns the per-probe dial timeout, grown to tolerate WAN
// jitter and loss when adaptation is on:
//
//	clamp(dialTimeout, 2*srtt + 4*rttvar [+ retransmitAllowance on a WAN], maxDialTimeout)
//
// On a LAN the RTT-based term is far below the floor so this returns
// dialTimeout exactly (no behavior change). On a WAN (srtt >= 50 ms) the budget
// also covers one TCP retransmit, because a probe is a fresh connection plus a
// PING and a single lost packet costs the 1 s initial RTO. Without that
// allowance a 200 ms link (probe ~410 ms, 2*srtt+4*rttvar ~0.9 s) clamped to the
// 1 s floor, and every lost SYN failed the probe. Called only from the probe
// loop goroutine.
func (r *Reachability) effectiveDialTimeout() time.Duration {
	if !r.adaptive {
		return r.dialTimeout
	}
	want := 2*r.srtt + 4*r.rttvar
	if r.wanRetransmit && r.srtt >= wanRTTThreshold {
		want += retransmitAllowance
	}
	if want < r.dialTimeout {
		return r.dialTimeout
	}
	if want > r.maxDialTimeout {
		return r.maxDialTimeout
	}
	return want
}

// observeRTT folds a successful-probe dial duration into the smoothed RTT/var
// (RFC 6298 style: alpha=1/8, beta=1/4). Loop-goroutine only.
func (r *Reachability) observeRTT(sample time.Duration) {
	if r.srtt == 0 {
		r.srtt = sample
		r.rttvar = sample / 2
		return
	}
	diff := r.srtt - sample
	if diff < 0 {
		diff = -diff
	}
	r.rttvar += (diff - r.rttvar) / 4
	r.srtt += (sample - r.srtt) / 8
}

// SeedUnreachable forces the monitor's initial state to "unreachable" BEFORE
// Start(), so the FIRST successful probe produces a real unreachable→reachable
// transition (firing OnChange(true)). R-4 (start-while-offline): when the app
// boots with the backend down and pre-engages auto-offline, recovery depends on
// that false→true transition to call SetAutoOffline(false). Without seeding, the
// monitor's default "presumed reachable" state means a backend that returns
// quickly never transitions, and the boot-engaged offline mode would never lift
// — leaving the mount stuck read-refused. Idempotent; must be called before
// Start() (it seeds the state the first probe will move off of).
func (r *Reachability) SeedUnreachable() {
	r.mu.Lock()
	r.reachable = false
	r.consecutivePass = 0
	r.consecutiveFails = r.failsToOffline // already "fully failed"; next success flips
	r.lastTransitionAt = time.Now()
	r.mu.Unlock()
}

// Start begins probing in a background goroutine. Safe to call once
// per instance; subsequent calls are no-ops.
func (r *Reachability) Start() {
	if !r.running.CompareAndSwap(false, true) {
		return
	}
	if r.gone != nil && !r.Reachable() {
		r.gone.lost() // a start without a link; the mount can be of an earlier start
	}
	go r.dispatchTransitions()
	go r.loop()
}

// Stop halts the monitor. Idempotent.
func (r *Reachability) Stop() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
		if r.gone != nil {
			r.gone.back()
		}
	})
}

// OnChange registers a callback for reachability transitions.
// Multiple callbacks may be registered; they fire in registration
// order from the monitor's polling goroutine.
func (r *Reachability) OnChange(cb ReachabilityCallback) {
	r.callbacksMu.Lock()
	defer r.callbacksMu.Unlock()
	r.callbacks = append(r.callbacks, cb)
}

// Reachable reports the current reachable state.
func (r *Reachability) Reachable() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.reachable
}

// TimeSinceLastReachable returns how long it's been since we last
// observed the backend as reachable. Returns 0 if we've never seen
// it reachable (i.e., still in the initial pre-probe state).
func (r *Reachability) TimeSinceLastReachable() time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.lastReachableAt.IsZero() {
		return 0
	}
	return time.Since(r.lastReachableAt)
}

// LastTransitionAt returns when the current reachable state was
// entered. Useful for "disconnected for Mm:Ss" UI strings.
func (r *Reachability) LastTransitionAt() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastTransitionAt
}

// Notify forces an immediate probe outside the regular cadence.
// Consumers that detect a network interface change (e.g., NetWatcher)
// can call this to converge faster than the base interval would
// allow. Non-blocking: if a probe is already pending, the call is
// dropped silently.
func (r *Reachability) Notify() {
	select {
	case r.triggerCh <- struct{}{}:
	default:
	}
}

func (r *Reachability) loop() {
	// Initial probe runs immediately so Reachable() reflects real
	// state within one dialTimeout of Start().
	r.probeAndUpdate()

	// The regular cadence is a fixed ticker, exactly as before the confirm
	// probe existed: a probe's own duration does not stretch the interval, so
	// recovery after an outage is still noticed within one interval. The
	// confirm probe uses its own one-shot timer and never moves the ticker.
	ticker := time.NewTicker(r.baseInterval)
	defer ticker.Stop()
	var confirm *time.Timer
	var confirmC <-chan time.Time
	scheduleConfirm := func() {
		if confirm != nil {
			confirm.Stop()
			confirm, confirmC = nil, nil
		}
		if d, ok := r.confirmDue(); ok {
			confirm = time.NewTimer(d)
			confirmC = confirm.C
		}
	}
	defer func() {
		if confirm != nil {
			confirm.Stop()
		}
	}()
	scheduleConfirm()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.probeAndUpdate()
		case <-confirmC:
			confirm, confirmC = nil, nil
			r.probeAndUpdate()
		case <-r.triggerCh:
			r.probeAndUpdate()
			// Reset the ticker so we don't immediately probe again.
			ticker.Reset(r.baseInterval)
		}
		scheduleConfirm()
	}
}

// confirmDue reports whether a failure streak is open and has not yet flipped
// the state, and if so how long to wait before the confirming probe. The early
// confirm keeps real offline detection near one probe timeout per required
// failure. With a threshold of 1 a streak never stays open, so no confirm
// probe ever runs and the cadence is the plain fixed ticker.
func (r *Reachability) confirmDue() (time.Duration, bool) {
	r.mu.RLock()
	pending := r.reachable && r.consecutiveFails > 0
	r.mu.RUnlock()
	if pending && r.confirmDelay > 0 && r.confirmDelay < r.baseInterval {
		return r.confirmDelay, true
	}
	return 0, false
}

// dispatchTransitions invokes callbacks serially in transition order. It is a
// separate goroutine so callbacks cannot delay probes. A callback that violates
// its non-blocking contract can still park only this dispatcher, never network
// detection itself; enqueue overflow is coalesced to the newest state below.
func (r *Reachability) dispatchTransitions() {
	for {
		select {
		case <-r.stopCh:
			return
		case evt := <-r.transitionCh:
			for _, cb := range evt.callbacks {
				cb(evt.reachable, evt.reason)
			}
		}
	}
}

func (r *Reachability) enqueueTransition(evt reachabilityTransition) {
	select {
	case r.transitionCh <- evt:
		return
	default:
	}

	// A callback has violated the non-blocking contract long enough to fill the
	// queue. Drop one stale transition and retain the newest state; consumers
	// may miss an intermediate flap but cannot be left permanently behind the
	// monitor's current truth.
	select {
	case <-r.transitionCh:
	default:
	}
	select {
	case r.transitionCh <- evt:
	default:
	}
}

// probeAndUpdate runs one probe and applies the result to the state
// machine. Fires callbacks on transition.
func (r *Reachability) probeAndUpdate() {
	ok := r.probe()
	r.applyResult(ok)
}

// probe attempts a single TCP dial with the (possibly adaptive) timeout.
// Returns true on success and folds the dial latency into the smoothed RTT so
// the timeout self-tunes to the link.
func (r *Reachability) probe() bool {
	ctx, cancel := context.WithTimeout(context.Background(), r.effectiveDialTimeout())
	defer cancel()
	sent, wasThere := liveness.Now(), r.Reachable()
	due := time.AfterFunc(r.dialTimeout+2*r.srtt, func() { liveness.Unanswered(sent) }) // the budget can be far longer
	defer due.Stop()
	rtt, ping, ok := r.ask(ctx)
	if !ok {
		liveness.Unanswered(sent)
		return false
	}
	liveness.NoDoubt()
	// Two numbers come out of one probe. The adaptive dial timeout gets the
	// whole probe (handshake + PING), because that is what its deadline has
	// to cover. The link estimator gets the PING exchange alone: one round
	// trip, which is what an established metadata connection pays per call
	// and what netprofile's thresholds (the high-latency flag at 40/20 ms,
	// the RTT bootstrap classes) and every other RTT sample it takes (the
	// mount's and the boot's TCP dials) measure. Feeding it the whole probe
	// counted two round trips: a direct 12 ms tunnel read 25-31 ms, sat above
	// the 20 ms release of the high-latency flag for good, and a single
	// jitter spike to 40 ms latched the flag for the whole session (real
	// remote run, 2026-11-26).
	// JM_NET_PROBE_RTT=full feeds the estimator the whole probe again, as
	// before (rollback without a rebuild).
	// The answer that ends an outage says nothing about the link: its question was sent
	// while the link was dead. Counted, it gave the next question 3 s instead of 1, and
	// the one after the next outage 8 s.
	if wasThere || r.srtt == 0 {
		r.observeRTT(rtt)
	}
	if r.rttObserver != nil {
		if os.Getenv("JM_NET_PROBE_RTT") == "full" {
			ping = rtt
		}
		r.rttObserver(ping)
	}
	return true
}

// ask sends the server one question. It changes nothing in r, so more than one can
// be on its way. rtt is the time of all of it, ping that of the question alone.
func (r *Reachability) ask(ctx context.Context) (rtt, ping time.Duration, ok bool) {
	if r.remoteProbe != nil {
		rtt, err := r.remoteProbe(ctx)
		return rtt, rtt, err == nil && ctx.Err() == nil && rtt > 0
	}
	start := time.Now()
	conn, err := r.dialer.DialContext(ctx, "tcp", r.target)
	if err != nil {
		return 0, 0, false
	}
	defer conn.Close()

	// A COMPLETED TCP HANDSHAKE IS NOT PROOF THE BACKEND IS THERE.
	//
	// This probe used to return true right here, and that produced the single
	// worst state this app can be in. Observed live on 2026-07-29 from an
	// iPhone hotspot, where the NAS (a 192.168.0.x LAN address) is genuinely
	// unroutable:
	//
	//	05:27:03  backend unreachable for sustained window — engaging offline mode
	//	08:43:15  network path lost … i/o timeout
	//	08:44:50  reachability transition → REACHABLE "probe succeeded"   <-- FALSE
	//	08:44:50  network path to backend recovered → SetAutoOffline(false)
	//
	// while a real Redis PING to that same address timed out and ping(8) showed
	// 100% packet loss. Carrier NAT, captive portals and other middleboxes
	// routinely answer the SYN for an address they cannot actually route to, so
	// the dial "succeeds" against the middlebox rather than the backend.
	//
	// Lifting auto-offline on that false signal leaves the app ONLINE WITH A
	// DEAD BACKEND — strictly worse than either honest state. Navigation still
	// feels fine because the mirror serves it (measured 25ms), but the FIRST
	// open of each file walks the full timeout stack before falling back to
	// locally cached blocks: measured 1,527ms / 6,250ms / 28,150ms for 32 KB,
	// against 24-36ms for every subsequent read of the same file. That is
	// exactly the reported symptom — "offline mode is amazing, but with offline
	// mode disabled performance is absolute trash and even my pinned files
	// struggle" — because the bytes ARE local and we pay the network anyway.
	//
	// So require a PROTOCOL-LEVEL answer. Any RESP reply proves a real Redis is
	// on the other end: "+PONG" normally, and "-NOAUTH ..." when the server
	// wants AUTH — an error reply is still proof of life, and this probe is a
	// liveness check, not an auth check. A middlebox that accepted the
	// connection will send nothing and hit the deadline.
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	pingStart := time.Now()
	if _, err := conn.Write([]byte("PING\r\n")); err != nil {
		return 0, 0, false
	}
	var buf [1]byte
	if _, err := io.ReadFull(conn, buf[:]); err != nil {
		return 0, 0, false
	}
	switch buf[0] {
	case '+', '-', ':', '$', '*': // any RESP type == a real server answered
	default:
		return 0, 0, false
	}
	return time.Since(start), time.Since(pingStart), true
}

// drainLivenessSuppresses reports whether a probe FAILURE should be ignored
// because the backend was proven reachable by real traffic (a completed drain
// or a Redis reply) within the liveness window. That traffic rides the SAME
// physical link the probe dials, so it is direct evidence the link is up — the
// failed probe merely lost a packet or queued behind bulk traffic. Returns
// false when the override is disabled (JM_REACH_DRAIN_LIVENESS=0), no hook is
// wired, or the last proof is older than the window (a real outage: replies
// stop → the override lapses → the normal failure flip proceeds). Called from
// the probe-loop goroutine OUTSIDE r.mu so a hook never nests under the
// reachability lock.
func (r *Reachability) drainLivenessSuppresses() bool {
	if !r.livenessOverride {
		return false
	}
	for _, hook := range r.livenessHooks {
		if since := hook(); since >= 0 && since <= r.livenessWindow {
			return true
		}
	}
	return false
}

// applyResult updates the state machine. Holds r.mu only briefly;
// fires callbacks outside the lock so callback delays can't park
// the loop holding a writer lock.
func (r *Reachability) applyResult(ok bool) {
	var (
		transitioned bool
		newState     bool
		reason       string
	)
	now := time.Now()

	// Liveness false-flap override. A probe FAILURE while real traffic (a
	// drain or a Redis reply) succeeded within the liveness window is NOT a
	// real outage. Suppress it: reset the fail streak (the traffic is proof of
	// a working link, so an earlier failure in the streak is contradicted
	// too), leave reachable/consecutivePass untouched, fire no callback.
	// Checked OUTSIDE r.mu. A genuine outage stops replies within seconds →
	// the window lapses → the next failed probes fall through here and the
	// normal 2-failure flip proceeds.
	if !ok && r.drainLivenessSuppresses() {
		r.mu.Lock()
		r.consecutiveFails = 0
		r.mu.Unlock()
		jmlog.Info("reachability probe failed but recent backend traffic proves it live — suppressing false-flap",
			"target", r.target, "liveness_window", r.livenessWindow.String())
		return
	}

	r.mu.Lock()
	if ok {
		r.lastReachableAt = now
		r.consecutiveFails = 0
		r.consecutivePass++
		if !r.reachable && r.consecutivePass >= r.passesToOnline {
			r.reachable = true
			r.lastTransitionAt = now
			transitioned = true
			newState = true
			reason = "probe succeeded — backend reachable"
		}
	} else {
		r.consecutivePass = 0
		r.consecutiveFails++
		if r.reachable && r.consecutiveFails < r.failsToOffline {
			jmlog.Info("reachability probe failed; confirming before going offline",
				"target", r.target, "failures", r.consecutiveFails, "needed", r.failsToOffline,
				"probe_timeout", r.effectiveDialTimeout().String())
		}
		if r.reachable && r.consecutiveFails >= r.failsToOffline {
			r.reachable = false
			r.lastTransitionAt = now
			transitioned = true
			newState = false
			reason = "probe failed " + strconv.Itoa(r.consecutiveFails) + "x — backend unreachable"
		}
	}
	r.mu.Unlock()

	if transitioned {
		if newState {
			jmlog.Info("reachability transition", "target", r.target, "state", "reachable", "reason", reason)
		} else {
			jmlog.Warn("reachability transition", "target", r.target, "state", "unreachable", "reason", reason)
		}
		r.callbacksMu.Lock()
		callbacks := append([]ReachabilityCallback(nil), r.callbacks...)
		r.callbacksMu.Unlock()
		// QA-15 defense (2026-05-17): dispatch callbacks ASYNCHRONOUSLY.
		// The ReachabilityCallback doc already specifies "MUST NOT block",
		// but a misbehaving callback (e.g., one that does a Redis round
		// trip without a deadline, or grabs a contended mutex) could park
		// this probe loop indefinitely and prevent recovery transitions
		// from ever firing. That is exactly the failure mode QA-15
		// documented: 15 min stuck unreachable while external probes to
		// the same target succeed. The separate dispatcher contains a hung
		// callback away from the probe loop, which stays alive and keeps
		// observing real state.
		//
		// The dedicated dispatcher preserves transition order. The earlier
		// per-callback goroutines allowed recovery=true to run before the prior
		// offline=false callback, which could leave auto-offline re-engaged while
		// Reachable() already reported healthy.
		r.enqueueTransition(reachabilityTransition{
			reachable: newState,
			reason:    reason,
			callbacks: callbacks,
		})
	}
}
