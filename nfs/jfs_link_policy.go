package nfs

import (
	"encoding/binary"
	"errors"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// The live link policy of the bundled juicefs (patch 0027,
// third_party/juicefs/pkg/vfs/jm_link_policy.go).
//
// The app mounts juicefs with flags chosen from the link class at that
// moment (health/fuse.go): longer object timeouts with fewer retries on a
// slow or metered read policy, and --demand-first on every class but fast
// (slow and metered only until 2026-11-13). Before patch 0027 those flags
// held until the next remount. A
// volume mounted at home that woke abroad (laptop run 2026-11-12, 200 ms, 1%
// loss, server BBR) kept fetching whole 4 MiB blocks for every miss: first
// byte of an unpinned clip 6-7 s and 1 MiB scrubs 5-6 s (p95 12.2 s),
// against 3.7 s and 1.5 s (p95 4.3 s) on a volume mounted abroad.
//
// linkFollower watches the live class in this process (the one the NFS
// layer's own read-ahead and demand-first rules follow) and sends juicefs
// the policy the mount would have got on that class, with hysteresis. No
// remount: open files keep their handles and in-flight GETs keep their
// deadlines.
const jfsMsgLinkPolicy = 1106

const (
	jfsLinkPolicyVersion   = 1
	jfsLinkFlagDemandFirst = 1
	// jfsLinkFlagNoReadComp: a read never starts a compaction (juicefs
	// patch 0036, netprofile.JuiceFSReadCompaction). A juicefs without the
	// patch ignores the bit and never reports it; see linkFollower.noReadCompUnsupported.
	jfsLinkFlagNoReadComp = 2
	// jfsLinkFlagPrefetchWorkers: live prefetcher worker count 0..32 (juicefs
	// patch 0039). A juicefs without the patch returns EINVAL on the 2-byte
	// query or 12-byte body; see linkFollower.prefetchWorkersUnsupported.
	jfsLinkFlagPrefetchWorkers = 4
	jfsLinkPrefetchWorkersMax  = 32
	jfsLinkReplyLen            = 1 + 1 + 4 + 4 + 1
	jfsLinkPrefetchReplyLen    = jfsLinkReplyLen + 2
	jfsLinkTimeout             = 10 * time.Second
)

// jfsLinkPolicy is the set of juicefs settings that follow the link.
type jfsLinkPolicy struct {
	DemandFirst bool
	GetTimeout  time.Duration
	PutTimeout  time.Duration
	IORetries   int
	// NoReadCompaction: juicefs --no-read-compaction (patch 0036). Not set
	// by jfsLinkPolicyFor; the follower adds it from
	// netprofile.JuiceFSReadCompaction.
	NoReadCompaction bool
	// HasPrefetchWorkers / PrefetchWorkers: live prefetcher worker count
	// (0..32, patch 0039).
	HasPrefetchWorkers bool
	PrefetchWorkers    int
}

// The upstream defaults: what a fast mount runs with (a medium mount adds
// demand-first).
var jfsLinkUpstream = jfsLinkPolicy{GetTimeout: 60 * time.Second, PutTimeout: 60 * time.Second, IORetries: 10}

// jfsLinkPolicyFor is the policy health/fuse.go gives a mount on these
// classes: --demand-first on every class except fast
// (desktopJuiceFSDemandFirstArgs: measured better on lan 2026-11-13; fast
// is not measured yet), the object deadlines by ReadPolicyClass
// (desktopJuiceFSObjectIOArgs). health's
// TestJuiceFSLivePolicyMatchesMountArgs keeps the two equal. The rollback
// switches of those flags hold here too.
func jfsLinkPolicyFor(class, readClass netprofile.LinkClass) jfsLinkPolicy {
	p := jfsLinkUpstream
	p.DemandFirst = os.Getenv("JM_JFS_DEMAND_FIRST") != "0" && class != netprofile.ClassFast
	if os.Getenv("JM_JFS_OBJECT_TIMEOUTS") != "0" {
		switch readClass {
		case netprofile.ClassMetered:
			p.GetTimeout, p.PutTimeout, p.IORetries = 3*time.Minute, 5*time.Minute, 2
		case netprofile.ClassSlow:
			p.GetTimeout, p.PutTimeout, p.IORetries = 2*time.Minute, 3*time.Minute, 3
		}
	}
	if os.Getenv("JM_JFS_PREFETCH_WORKERS") != "0" {
		p.HasPrefetchWorkers = true
		switch readClass {
		case netprofile.ClassFast:
			p.PrefetchWorkers = 12
		case netprofile.ClassMedium:
			p.PrefetchWorkers = 4
		case netprofile.ClassSlow:
			p.PrefetchWorkers = 1
		default: // ClassMetered
			p.PrefetchWorkers = 0
		}
	}
	return p
}

func encodeLinkPolicy(p jfsLinkPolicy) []byte {
	var flags byte
	if p.DemandFirst {
		flags |= jfsLinkFlagDemandFirst
	}
	if p.NoReadCompaction {
		flags |= jfsLinkFlagNoReadComp
	}
	if p.HasPrefetchWorkers {
		flags |= jfsLinkFlagPrefetchWorkers
	}
	b := []byte{flags}
	b = binary.BigEndian.AppendUint32(b, uint32(p.GetTimeout/time.Millisecond))
	b = binary.BigEndian.AppendUint32(b, uint32(p.PutTimeout/time.Millisecond))
	b = append(b, byte(p.IORetries))
	if p.HasPrefetchWorkers {
		w := min(max(p.PrefetchWorkers, 0), jfsLinkPrefetchWorkersMax)
		b = binary.BigEndian.AppendUint16(b, uint16(w))
	}
	return b
}

func decodeLinkPolicy(b []byte) jfsLinkPolicy {
	p := jfsLinkPolicy{
		DemandFirst:        b[0]&jfsLinkFlagDemandFirst != 0,
		NoReadCompaction:   b[0]&jfsLinkFlagNoReadComp != 0,
		HasPrefetchWorkers: b[0]&jfsLinkFlagPrefetchWorkers != 0,
		GetTimeout:         time.Duration(binary.BigEndian.Uint32(b[1:5])) * time.Millisecond,
		PutTimeout:         time.Duration(binary.BigEndian.Uint32(b[5:9])) * time.Millisecond,
		IORetries:          int(b[9]),
	}
	if p.HasPrefetchWorkers && len(b) >= 12 {
		p.PrefetchWorkers = int(binary.BigEndian.Uint16(b[10:12]))
	}
	return p
}

func linkPolicyWantLen(r []byte) int {
	if len(r) > 0 && r[0] != 0 {
		return 1
	}
	if len(r) >= 2 && r[1]&jfsLinkFlagPrefetchWorkers != 0 {
		return jfsLinkPrefetchReplyLen
	}
	return jfsLinkReplyLen
}

// linkPolicyOver queries (set == nil) or sets the policy; it returns the policy
// in force afterwards. errControlUnsupported: a juicefs without patch 0027.
func linkPolicyOver(c controlChannel, set *jfsLinkPolicy) (jfsLinkPolicy, error) {
	return linkPolicyOverWithPrefetch(c, set, true)
}

func linkPolicyOverWithPrefetch(c controlChannel, set *jfsLinkPolicy, queryPrefetch bool) (jfsLinkPolicy, error) {
	send := func(body []byte) ([]byte, error) {
		msg := append(controlHeader(jfsMsgLinkPolicy, len(body)), body...)
		return exchangeOver(c, msg, jfsLinkPrefetchReplyLen, linkPolicyWantLen, jfsLinkTimeout)
	}
	var body []byte
	if set == nil {
		if queryPrefetch {
			body = []byte{jfsLinkPolicyVersion, jfsLinkFlagPrefetchWorkers}
		} else {
			body = []byte{jfsLinkPolicyVersion}
		}
	} else {
		body = append([]byte{jfsLinkPolicyVersion}, encodeLinkPolicy(*set)...)
	}
	reply, err := send(body)
	if err == nil && len(reply) > 0 && syscall.Errno(reply[0]) == syscall.EINVAL {
		if set == nil && queryPrefetch {
			// A binary without patch 0039 rejects the 2-byte extended query with EINVAL;
			// fall back to the legacy 1-byte query before concluding patch 0027 is absent.
			reply, err = send([]byte{jfsLinkPolicyVersion})
		} else if set != nil && set.HasPrefetchWorkers {
			// A binary without patch 0039 rejects the 12-byte body with EINVAL;
			// fall back to the legacy 10-byte body.
			legacy := *set
			legacy.HasPrefetchWorkers, legacy.PrefetchWorkers = false, 0
			reply, err = send(append([]byte{jfsLinkPolicyVersion}, encodeLinkPolicy(legacy)...))
		}
	}
	if err != nil {
		return jfsLinkPolicy{}, err
	}
	if len(reply) == 0 {
		return jfsLinkPolicy{}, errors.New("juicefs link policy: empty reply")
	}
	if set == nil && syscall.Errno(reply[0]) == syscall.EINVAL {
		// A juicefs without patch 0027 answers any unknown message with one
		// EINVAL byte (pkg/vfs/internal.go default). A patched one never
		// refuses the bare version-1 query.
		return jfsLinkPolicy{}, errControlUnsupported
	}
	if err := controlErrno(reply[0]); err != nil {
		return jfsLinkPolicy{}, err
	}
	if len(reply) < jfsLinkReplyLen || (reply[1]&jfsLinkFlagPrefetchWorkers != 0 && len(reply) < jfsLinkPrefetchReplyLen) {
		return jfsLinkPolicy{}, errors.New("juicefs link policy: short reply")
	}
	return decodeLinkPolicy(reply[1:]), nil
}

// Hysteresis. A move to a more cautious policy must hold for
// linkSlowerHold, a move back for linkFasterHold: the cautious policy costs
// little on a fast link (ranged GETs of 256 KiB parts), while the fast one
// on a slow link is the 3x regression above. A link that flaps faster than
// linkSlowerHold keeps the policy it has.
const (
	linkSlowerHold   = 10 * time.Second
	linkFasterHold   = 60 * time.Second
	linkFollowTick   = 2 * time.Second
	linkVerifyPeriod = time.Minute
)

// linkHysteresis runs one hold for demand-first and one for the object
// deadlines. Abroad, ReadPolicyClass moves between slow and metered as the
// measured bandwidth crosses 3 MiB/s (netprofile has no hysteresis on
// bandwidth), so the requested deadlines can change every few seconds while
// demand-first stays on: one hold over the whole policy restarted on each
// change and kept a lan mount's whole-block reads abroad for minutes.
//
// Read compaction has a hold of its own: turning it off is the cautious
// move (linkSlowerHold), turning it back on waits linkFasterHold.
type linkHysteresis struct {
	demand   linkHold[bool]
	timeouts linkHold[jfsLinkTimeouts]
	noComp   linkHold[bool]
	prefetch linkHold[int]
}

type jfsLinkTimeouts struct {
	get, put time.Duration
	retries  int
}

// linkHold is the hold of one part of the policy. Its timer runs while
// requests differ from the stable value in one direction (all more
// cautious, or all less); it restarts only when that direction changes.
// When the hold ends the part takes the latest request.
type linkHold[T comparable] struct {
	stable T
	have   bool
	dir    int // 0 none, +1 more cautious, -1 less
	since  time.Time
}

func (h *linkHold[T]) observe(now time.Time, want T, slower bool) T {
	// The first decision has no hold: the first request becomes the stable
	// value at once, even when it is more cautious than the mount flags. The
	// mount flags came from an older sample (a single dial in the volume
	// owner, before the serving process measured anything), so there is no
	// settled state to protect yet. The holds apply from the second tick on.
	// That is why a lan mount whose live class is already slow switches at
	// the first successful tick, about 2 s after the NFS server starts, and
	// not after 10 s.
	if !h.have {
		h.stable, h.have = want, true
		return want
	}
	if want == h.stable {
		h.dir = 0
		return h.stable
	}
	dir, hold := -1, linkFasterHold
	if slower {
		dir, hold = 1, linkSlowerHold
	}
	if dir != h.dir {
		h.dir, h.since = dir, now
	}
	if now.Sub(h.since) >= hold {
		h.stable, h.dir = want, 0
	}
	return h.stable
}

// observe folds in the policy the classes ask for now and returns the
// policy to run.
func (h *linkHysteresis) observe(now time.Time, want jfsLinkPolicy) jfsLinkPolicy {
	d := h.demand.observe(now, want.DemandFirst, want.DemandFirst && !h.demand.stable)
	wt := jfsLinkTimeouts{want.GetTimeout, want.PutTimeout, want.IORetries}
	t := h.timeouts.observe(now, wt, wt.get > h.timeouts.stable.get)
	nc := h.noComp.observe(now, want.NoReadCompaction, want.NoReadCompaction && !h.noComp.stable)
	pf := 0
	if want.HasPrefetchWorkers {
		pf = h.prefetch.observe(now, want.PrefetchWorkers, want.PrefetchWorkers < h.prefetch.stable)
	}
	return jfsLinkPolicy{
		DemandFirst:        d,
		GetTimeout:         t.get,
		PutTimeout:         t.put,
		IORetries:          t.retries,
		NoReadCompaction:   nc,
		HasPrefetchWorkers: want.HasPrefetchWorkers,
		PrefetchWorkers:    pf,
	}
}

// linkFollower keeps the juicefs policy equal to the hysteresis output.
type linkFollower struct {
	exchange func(set *jfsLinkPolicy) (jfsLinkPolicy, error)
	classes  func() (class, readClass netprofile.LinkClass)
	// readCompaction: netprofile.JuiceFSReadCompaction of the live profile.
	// nil: reads may compact (tests that do not exercise it).
	readCompaction func() bool
	// noReadCompUnsupported: juicefs answered a set of NoReadCompaction
	// without it (a juicefs without patch 0036). The follower stops asking
	// for it, so it does not send the policy again every tick.
	noReadCompUnsupported bool
	// prefetchWorkersUnsupported: juicefs lacks patch 0039 (returned EINVAL
	// on the 12-byte body or answered without bit 4) or runs with --cache-size 0
	// (no prefetcher to scale). The follower stops asking for it so it does not
	// retry every tick.
	prefetchWorkersUnsupported bool
	// skipPrefetchQuery: true during tick when JM_JFS_PREFETCH_WORKERS=0 or
	// prefetchWorkersUnsupported, so queries use legacy [version=1].
	skipPrefetchQuery bool

	hyst        linkHysteresis
	applied     jfsLinkPolicy
	haveApplied bool
	verifiedAt  time.Time
	unsupported bool
	lastErrLog  time.Time
	startedAt   time.Time // the first tick
	answered    bool      // juicefs has answered at least once
	warn        func(msg string, attrs ...any)
}

// linkStartupGrace: the follower starts with the NFS server, and the first
// ticks can come before juicefs serves its control file (laptop run
// 2026-11-13: "no such process" at the first tick of every session, success
// 2 s later). Until juicefs first answers, failures in this window are
// logged at debug level only. A juicefs that never answers is still warned
// about once the window ends.
const linkStartupGrace = 30 * time.Second

func newLinkFollower(ctl controlChannel) *linkFollower {
	f := &linkFollower{
		classes: func() (netprofile.LinkClass, netprofile.LinkClass) {
			return jfsLinkClasses(netprofile.Default())
		},
		readCompaction: func() bool { return netprofile.Default().JuiceFSReadCompaction() },
	}
	f.exchange = func(set *jfsLinkPolicy) (jfsLinkPolicy, error) {
		return linkPolicyOverWithPrefetch(ctl, set, !f.skipPrefetchQuery && !f.prefetchWorkersUnsupported)
	}
	return f
}

// tick runs one step at now. It talks to juicefs only when the target
// changed or the last check is older than linkVerifyPeriod (a remount
// starts juicefs again with its mount flags).
func (f *linkFollower) tick(now time.Time) {
	if f.unsupported {
		return
	}
	if f.startedAt.IsZero() {
		f.startedAt = now
	}
	class, readClass := f.classes()
	want := jfsLinkPolicyFor(class, readClass)
	want.NoReadCompaction = f.readCompaction != nil && !f.readCompaction() && !f.noReadCompUnsupported
	if f.prefetchWorkersUnsupported {
		want.HasPrefetchWorkers, want.PrefetchWorkers = false, 0
	}
	target := f.hyst.observe(now, want)
	if f.noReadCompUnsupported {
		target.NoReadCompaction = false
	}
	if f.prefetchWorkersUnsupported {
		target.HasPrefetchWorkers, target.PrefetchWorkers = false, 0
	}
	f.skipPrefetchQuery = !target.HasPrefetchWorkers || f.prefetchWorkersUnsupported
	if f.haveApplied && f.applied == target && now.Sub(f.verifiedAt) < linkVerifyPeriod {
		return
	}
	cur, err := f.exchange(nil)
	if err == nil && f.prefetchWorkersUnsupported {
		cur.HasPrefetchWorkers, cur.PrefetchWorkers = false, 0
	}
	if err == nil && cur != target {
		var set jfsLinkPolicy
		if set, err = f.exchange(&target); err == nil {
			jmlog.Info("juicefs link policy switched",
				"class", class.String(), "read_class", readClass.String(),
				"demand_first", set.DemandFirst, "was_demand_first", cur.DemandFirst,
				"get_timeout_s", int(set.GetTimeout.Seconds()), "was_get_timeout_s", int(cur.GetTimeout.Seconds()),
				"put_timeout_s", int(set.PutTimeout.Seconds()), "io_retries", set.IORetries,
				"read_compaction", !set.NoReadCompaction, "was_read_compaction", !cur.NoReadCompaction,
				"prefetch_workers", set.PrefetchWorkers, "was_prefetch_workers", cur.PrefetchWorkers)
			if target.NoReadCompaction && !set.NoReadCompaction {
				f.noReadCompUnsupported = true
				jmlog.Info("juicefs link policy: this juicefs cannot turn read compaction off; reads compact as upstream")
				target.NoReadCompaction = false
			}
			if target.HasPrefetchWorkers && (!set.HasPrefetchWorkers || (target.PrefetchWorkers > 0 && set.PrefetchWorkers == 0)) {
				f.prefetchWorkersUnsupported = true
				target.HasPrefetchWorkers, target.PrefetchWorkers = false, 0
				set.HasPrefetchWorkers, set.PrefetchWorkers = false, 0
				jmlog.Info("juicefs link policy: this juicefs cannot scale prefetch workers (pre-0039 or --cache-size 0); keeping mount --prefetch")
			}
			cur = set
		}
	}
	if errors.Is(err, errControlUnsupported) {
		f.unsupported = true
		jmlog.Info("juicefs link policy: this juicefs has no live policy; its mount flags hold until a remount")
		return
	}
	if err != nil {
		f.haveApplied = false
		if !f.answered && now.Sub(f.startedAt) < linkStartupGrace {
			jmlog.Debug("juicefs link policy: juicefs not answering yet; retrying", "error", err.Error())
			return
		}
		if now.Sub(f.lastErrLog) >= 10*time.Minute {
			f.lastErrLog = now
			warn := f.warn
			if warn == nil {
				warn = jmlog.Warn
			}
			warn("juicefs link policy: exchange failed; retrying", "error", err.Error())
		}
		return
	}
	f.answered = true
	f.applied, f.haveApplied, f.verifiedAt = cur, true, now
}

// linkFollowers runs one follower per FUSE root while its NFS server serves.
var (
	linkFollowersMu sync.Mutex
	linkFollowers   = map[string]chan struct{}{}
)

// startLinkFollower starts the follower of the juicefs at fuseRoot, once.
// The policy (1106) goes through eng's shared channel; nil eng is a
// FUSEEngine on fuseRoot. JM_JFS_LIVE_POLICY=0 is the field rollback: the
// mount flags then hold until the next remount, as before patch 0027.
func startLinkFollower(fuseRoot string, eng Engine) {
	if fuseRoot == "" || os.Getenv("JM_JFS_LIVE_POLICY") == "0" {
		return
	}
	linkFollowersMu.Lock()
	defer linkFollowersMu.Unlock()
	if _, ok := linkFollowers[fuseRoot]; ok {
		return
	}
	stop := make(chan struct{})
	linkFollowers[fuseRoot] = stop
	if eng == nil {
		eng = NewFUSEEngine(fuseRoot)
	}
	f := newLinkFollower(engineControl{eng, ControlMeta})
	go func() {
		t := time.NewTicker(linkFollowTick)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case now := <-t.C:
				f.tick(now)
			}
		}
	}()
}

func stopLinkFollower(fuseRoot string) {
	linkFollowersMu.Lock()
	defer linkFollowersMu.Unlock()
	if stop, ok := linkFollowers[fuseRoot]; ok {
		close(stop)
		delete(linkFollowers, fuseRoot)
	}
}

// jfsLinkClasses reads the two classes the policy depends on, as
// health/fuse.go's desktopJuiceFSLinkArgs does at mount.
func jfsLinkClasses(p *netprofile.Profile) (class, readClass netprofile.LinkClass) {
	return p.Class(), p.ReadPolicyClass()
}

// JFSLinkPolicyFlags is the live policy for profile p, as the juicefs mount
// flags it stands for. health's tests check it against the flags a mount on
// the same profile gets, so the two cannot drift apart.
func JFSLinkPolicyFlags(prof *netprofile.Profile) []string {
	p := jfsLinkPolicyFor(jfsLinkClasses(prof))
	var args []string
	if p.GetTimeout != jfsLinkUpstream.GetTimeout || p.PutTimeout != jfsLinkUpstream.PutTimeout || p.IORetries != jfsLinkUpstream.IORetries {
		args = append(args, "--get-timeout", p.GetTimeout.String(), "--put-timeout", p.PutTimeout.String(),
			"--io-retries", strconv.Itoa(p.IORetries))
	}
	if p.DemandFirst {
		args = append(args, "--demand-first")
	}
	if !prof.JuiceFSReadCompaction() {
		args = append(args, "--no-read-compaction")
	}
	return args
}
