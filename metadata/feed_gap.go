package metadata

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// FEED GAPS.
//
// The event feed (keyspace.go) tells this Mac what other clients change. Redis
// keeps nothing for a listener that is away, so a change made while the feed
// was cut is known only after a full SCAN. For that the app must know about
// every cut. go-redis's Channel() hides them: after a broken connection it
// connects and subscribes again by itself, the channel stays open, and a
// connection that is merely mute is never given up. A teammate's change in the
// gap then stayed unseen until the 24 h backstop.
//
// So the feed has its own read loop, with one rule: one session, one
// connection. The first error, or a silence longer than feedSilenceLimit, ends
// the session. keyspaceLoop opens the next one, which is DEGRADED until a SCAN
// that began after its subscription is through (catchUp).
//
// A cut also means that this Mac learns about deletions from a SCAN or in the
// first minute after an outage, when prunes wait (RecentlyDegraded). Those
// folders are read again later instead of at the next backstop (lateFolders).

// feedPingEvery is how long a quiet feed waits before it asks "are you there".
const feedPingEvery = 3 * time.Second

// feedSilenceLimit is how long the feed may be mute, pings unanswered, before
// it counts as cut. It bounds the time a gap can stay unnoticed. A far link
// gets longer: a full uplink delays answers by seconds, and a needless
// catch-up is expensive there.
func feedSilenceLimit() time.Duration {
	if testFeedSilence > 0 {
		return testFeedSilence
	}
	if onFarLink() {
		return 30 * time.Second
	}
	return 8 * time.Second
}

// onFarLink: a slow or metered link, on which a SCAN is dear.
func onFarLink() bool {
	return currentLinkClass() == classTunnel || netprofile.Default().HighLatency()
}

var (
	testFeedSilence time.Duration
	testFeedPing    time.Duration

	// feedRetryPause is the pause before a cut feed subscribes again. A
	// variable for tests.
	feedRetryPause = 2 * time.Second

	// feedStoodStill: a read that ends this long after its limit was not
	// ended by the server's silence.
	feedStoodStill = 100 * time.Millisecond

	errFeedSilent       = errors.New("no answer from the server")
	errFeedResubscribed = errors.New("subscribed again")
)

// readFeed hands every message of sub to handle until the connection ends,
// the server is mute for too long, ctx ends, or handle returns false (nil
// error). confirmations is how many subscribe replies are still to come; one
// more means that a new connection took the place of this one.
func readFeed(ctx context.Context, sub *redis.PubSub, confirmations int, handle func(*redis.Message) bool) error {
	// go-redis dials again inside a failed read or ping. With a context that
	// has ended that dial fails at once; reads and writes use only their
	// timeouts. (With TLS it can still connect; the read reports its error
	// all the same.)
	once, cancel := context.WithCancel(context.Background())
	cancel()

	every := feedPingEvery
	if testFeedPing > 0 {
		every = testFeedPing
	}
	var heard atomic.Int64 // when the last frame came
	heard.Store(time.Now().UnixNano())
	defer context.AfterFunc(ctx, func() { _ = sub.Close() })() // ends a read that waits
	done := make(chan struct{})
	pinger := make(chan struct{})
	go func() {
		defer close(pinger)
		t := time.NewTicker(every / 3)
		defer t.Stop()
		var asked time.Time
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if time.Since(time.Unix(0, heard.Load())) >= every && time.Since(asked) >= every {
					asked = time.Now()
					_ = sub.Ping(once) // a failed write ends the read below
				}
			}
		}
	}()
	defer func() { close(done); <-pinger }()

	stood := false
	for {
		limit, began := feedSilenceLimit(), time.Now()
		got, err := sub.ReceiveTimeout(once, limit)
		heard.Store(time.Now().UnixNano())
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsTimeout(err) {
				// The process itself stood still past the limit (a debugger, a
				// starved machine): what the server sent meanwhile waits in the
				// socket, but Go reports the timeout first. Read once more.
				if !stood && time.Since(began) > limit+feedStoodStill {
					stood = true
					continue
				}
				return errFeedSilent
			}
			return err
		}
		stood = false
		switch m := got.(type) {
		case *redis.Subscription:
			if confirmations--; confirmations < 0 {
				return errFeedResubscribed
			}
		case *redis.Message:
			if !handle(m) {
				return nil
			}
		}
	}
}

var (
	feedGaps     atomic.Int64 // times a feed that worked was cut
	feedCatchUps atomic.Int64 // SCANs run for that
)

// FeedGapCounters reports how often the feed was cut and how many catch-up
// SCANs ran since the start (metrics, tests).
func FeedGapCounters() (gaps, catchUps int64) { return feedGaps.Load(), feedCatchUps.Load() }

// ---- the catch-up SCAN ----

const (
	// catchUpSettle: when the link broke a moment ago too, the feed must be
	// up this long before a SCAN is worth starting.
	catchUpSettle = 5 * time.Second
	// catchUpRepeat: cuts closer together than this count as a series.
	catchUpRepeat = time.Minute
	// catchUpMaxWait bounds the wait after an expensive SCAN.
	catchUpMaxWait = 5 * time.Minute
	// catchUpFarEvery: on a far or metered link one catch-up SCAN starts in
	// this time at most, whatever happens. (300,000 files are 25 MB.)
	catchUpFarEvery = 10 * time.Minute
)

// catchUpSpread is the random wait before a catch-up SCAN. A cut or a burst
// often reaches every Mac of a team in the same second, and SCANs that start
// together keep the server busy together. A variable for tests.
var catchUpSpread = func(far bool) time.Duration {
	limit := 10 * time.Second
	if far {
		limit = time.Minute
	}
	return rand.N(limit)
}

// catchUp runs the SCAN that a session needs before the feed is trusted. One
// goroutine at most: while a SCAN runs, further requests become one more.
type catchUp struct {
	mu      sync.Mutex
	wanted  bool
	running bool
	wake    chan struct{}

	sessionAt time.Time     // when the present session began
	lastGap   time.Time     // when the last session ended or a batch was dropped
	series    bool          // the last two of those came within catchUpRepeat
	notBefore time.Time     // the random wait (catchUpSpread)
	lastStart time.Time     // when the last SCAN after a gap began
	lastEnd   time.Time     // the last SCAN's end
	lastCost  time.Duration // and how long it took
	again     bool          // it did not settle the matter
	resumes   bool          // the link failed under it: the next one reads on from there
	wasted    int           // SCANs in a row that brought nothing
	lastLook  time.Time     // when readListedFolders ran
	lookAgain bool          // it was asked for too soon and runs once more
}

// wallClock is now for lastGap, lastStart, lastEnd and lastLook. Go measures
// between two times with a clock that stands still while a Mac sleeps, so
// "ten minutes" would be ten minutes awake and a laptop would wait in the
// morning for a SCAN of the evening before. Without that clock's reading the
// time of day counts. Who uses it must expect a time that lies ahead: a clock
// can be set back.
func wallClock(now time.Time) time.Time { return now.Round(0) }

// noteFeedSession records that a new session was opened.
func (rc *RedisClient) noteFeedSession(now time.Time) {
	c := &rc.catchUp
	c.mu.Lock()
	c.sessionAt = now
	c.mu.Unlock()
}

// noteFeedGap records that events were lost: a session ended, or a batch was
// dropped.
func (rc *RedisClient) noteFeedGap(now time.Time) {
	c := &rc.catchUp
	c.mu.Lock()
	c.series = !c.lastGap.IsZero() && now.Sub(c.lastGap) < catchUpRepeat
	c.lastGap = wallClock(now)
	c.resumes = false // what a SCAN has read is older than the gap
	c.mu.Unlock()
}

// waitLocked is how long the next SCAN still has to wait. After a single gap
// that is the random wait. In a series the feed must hold for catchUpSettle,
// and a SCAN rests for twice its own time (doubled for each one in a row that
// was in vain), so a link that breaks all the time is not filled with SCANs.
// On a far link catchUpFarEvery comes on top.
func (c *catchUp) waitLocked(now time.Time, far bool) time.Duration {
	for _, t := range []*time.Time{&c.lastStart, &c.lastEnd} {
		if t.After(now) { // the clock was set back
			*t = wallClock(now)
		}
	}
	until := c.notBefore
	if t := c.sessionAt.Add(catchUpSettle); c.series && t.After(until) {
		until = t
	}
	if far && !c.lastStart.IsZero() && !c.resumes {
		if t := c.lastStart.Add(catchUpFarEvery); t.After(until) {
			until = t
		}
	}
	if !c.lastEnd.IsZero() && (c.series || c.again) {
		rest := c.lastCost * 2 << min(c.wasted, 6)
		if c.wasted > 0 {
			rest = max(rest, catchUpSettle<<min(c.wasted-1, 6))
		}
		if rest > catchUpMaxWait {
			rest = catchUpMaxWait
		}
		if t := c.lastEnd.Add(rest); t.After(until) {
			until = t
		}
	}
	return max(0, until.Sub(now))
}

// requestCatchUp marks the feed as not to be trusted until a SCAN is through,
// and has one run. Callers hold no lock of rc.
func (rc *RedisClient) requestCatchUp(reason string) {
	rc.setEngagement(keyspaceDegraded)
	c := &rc.catchUp
	c.mu.Lock()
	defer c.mu.Unlock()
	// The first session of a process follows no gap: nothing to spread.
	if !c.wanted && !c.lastGap.IsZero() {
		c.notBefore = time.Now().Add(catchUpSpread(onFarLink()))
	}
	c.wanted = true
	if c.wake == nil {
		c.wake = make(chan struct{}, 1)
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
	if c.running {
		return
	}
	c.running = true
	jmlog.Info("metadata feed: catch-up SCAN wanted", "reason", reason,
		"wait_ms", c.waitLocked(time.Now(), onFarLink()).Milliseconds())
	rc.background.Add(1)
	go func() {
		defer rc.background.Done()
		rc.runCatchUp()
	}()
}

func (rc *RedisClient) runCatchUp() {
	c := &rc.catchUp
	for {
		c.mu.Lock()
		if !c.wanted {
			c.running = false
			c.mu.Unlock()
			return
		}
		wait := c.waitLocked(time.Now(), onFarLink())
		wake := c.wake
		c.mu.Unlock()
		if wait > 0 {
			if wait > 30*time.Second { // a timer stands still while the Mac sleeps: look at the time again
				wait = 30 * time.Second
			}
			t := time.NewTimer(wait)
			select {
			case <-rc.stopCh:
				t.Stop()
				return
			case <-wake: // a new session: its own wait counts
			case <-t.C:
			}
			t.Stop()
			c.mu.Lock()
			wait = c.waitLocked(time.Now(), onFarLink())
			c.mu.Unlock()
			if wait > 0 {
				continue
			}
		}
		select {
		case <-rc.stopCh:
			return
		default:
		}
		c.mu.Lock()
		c.wanted = false
		c.mu.Unlock()
		// Without a session the next one asks again. An ENABLED feed was
		// certified by another SCAN in the meantime.
		if !rc.feedNeedsScan() {
			continue
		}
		feedCatchUps.Add(1)
		start, done := time.Now(), rc.scansDone.Load()
		err := rc.syncUnlessDone()
		// Not the state now: a gap that came right after the SCAN's end does
		// not make it one in vain.
		trusted := rc.scansDone.Load() != done
		c.mu.Lock()
		if !c.lastGap.IsZero() { // the SCAN at the start of the app does not count
			c.lastStart = wallClock(start)
		}
		c.lastEnd, c.lastCost = wallClock(time.Now()), time.Since(start)
		c.again = !trusted
		c.resumes = err != nil && !errors.Is(err, errScanOutdated)
		switch {
		case trusted || errors.Is(err, errMoreFolders):
			c.wasted = 0
		default: // also when a new cut or a new burst ended it
			c.wasted++
		}
		if rc.feedNeedsScan() {
			c.wanted = true
		}
		wait = c.waitLocked(time.Now(), onFarLink())
		c.mu.Unlock()
		switch {
		case trusted:
			jmlog.Info("metadata feed: catch-up SCAN done", "ms", time.Since(start).Milliseconds())
		case errors.Is(err, errMoreFolders):
			jmlog.Info("metadata feed: catch-up SCAN goes on with the other folders", "wait_ms", wait.Milliseconds())
		case err != nil && !errors.Is(err, errScanOutdated):
			jmlog.Warn("metadata feed: catch-up SCAN failed, trying again", "wait_ms", wait.Milliseconds(), "error", err.Error())
		default:
			jmlog.Info("metadata feed: something overtook the catch-up SCAN, trying again", "wait_ms", wait.Milliseconds())
		}
	}
}

// catchUpPending reports that a catch-up SCAN runs or waits. It is the only
// one then: a periodic SCAN beside it would break its pace.
func (rc *RedisClient) catchUpPending() bool {
	c := &rc.catchUp
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

// feedWillAsk reports that a feed that worked was cut and is not trusted yet:
// its next session asks for the SCAN, so a network change needs none of its
// own. Every Mac sees the server come back in the same second, and only the
// catch-up spreads its SCANs. If no session opens, the periodic SCAN takes over.
// A Mac that never had a session (started offline) scans at once.
func (rc *RedisClient) feedWillAsk() bool {
	c := &rc.catchUp
	c.mu.Lock()
	cut := !c.lastGap.IsZero()
	c.mu.Unlock()
	return cut && keyspaceEngagement(rc.engaged.Load()) == keyspaceDegraded
}

// syncUnlessDone is a SCAN for a caller that only needs the list to be whole.
// SCANs run one at a time. When one ended while this caller waited for its
// turn, and the feed is trusted since, there is nothing left to do.
func (rc *RedisClient) syncUnlessDone() error {
	before := rc.scansDone.Load()
	rc.syncMu.Lock()
	defer rc.syncMu.Unlock()
	if rc.scansDone.Load() != before && keyspaceEngagement(rc.engaged.Load()) == keyspaceEnabled {
		jmlog.Info("metadata feed: no second SCAN, the list was just read")
		return nil
	}
	return rc.syncMetadataLocked()
}

// promoteToScan is for a batch of events that is too large to follow one by
// one. Dropping it is a gap like any other: a SCAN that already runs does not
// count, the feed is not trusted until a later one is through, and bursts are
// paced as cuts are.
func (rc *RedisClient) promoteToScan(reason string) {
	if rc.testTriggerSync != nil {
		rc.testTriggerSync()
		return
	}
	if err := rc.recordBaselineDebt(); err != nil {
		jmlog.Warn("metadata feed: cannot persist the pending SCAN", "error", err.Error())
	}
	rc.noteFeedGap(time.Now())
	rc.requestCatchUp(reason)
	rc.readListedFolders()
}

// readListedFolders reads the folders again that somebody on this Mac listed
// lately. After a gap that is what a person looks at, and it is two requests
// for each of a few folders, so it does not wait for the SCAN's turn. At most
// once a minute; a gap that comes sooner gets its look when the minute is over.
// It certifies nothing: the SCAN reads everything all the same.
func (rc *RedisClient) readListedFolders() {
	read := rc.keyspaceRequeue.Load()
	if read == nil || rc.store == nil {
		return
	}
	now := time.Now()
	dirs := rc.store.listed.since(now.Add(-listedFor))
	if len(dirs) == 0 {
		return
	}
	c := &rc.catchUp
	c.mu.Lock()
	since := now.Sub(c.lastLook)
	soon := !c.lastLook.IsZero() && since >= 0 && since < catchUpRepeat
	if !soon {
		c.lastLook = wallClock(now)
	} else if !c.lookAgain {
		c.lookAgain = true
		rc.background.Add(1)
		go func() {
			defer rc.background.Done()
			t := time.NewTimer(catchUpRepeat - since)
			defer t.Stop()
			select {
			case <-rc.stopCh:
				return
			case <-t.C:
			}
			c.mu.Lock()
			c.lookAgain = false
			c.mu.Unlock()
			// Without a session the next one looks, and a SCAN may be through.
			if rc.feedNeedsScan() {
				rc.readListedFolders()
			}
		}()
	}
	c.mu.Unlock()
	if soon {
		return
	}
	for _, dir := range dirs {
		if inode := rc.folderInode(dir); inode != 0 {
			(*read)(inode)
		}
	}
}

const (
	listedMax = 20
	listedFor = 30 * time.Minute
)

// listedFolders are the folders that were listed last, the latest first.
type listedFolders struct {
	mu   sync.Mutex
	last []listedFolder
}

type listedFolder struct {
	path string
	at   time.Time
}

func (l *listedFolders) note(dir string, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	i := 0
	for i < len(l.last) && l.last[i].path != dir {
		i++
	}
	if i == len(l.last) {
		if i < listedMax {
			l.last = append(l.last, listedFolder{})
		} else {
			i--
		}
	}
	copy(l.last[1:i+1], l.last[:i])
	l.last[0] = listedFolder{dir, now}
}

func (l *listedFolders) since(t time.Time) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, f := range l.last {
		if f.at.After(t) {
			out = append(out, f.path)
		}
	}
	return out
}

// feedNeedsScan: a session is open and no complete SCAN certified it yet.
func (rc *RedisClient) feedNeedsScan() bool {
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	return rc.sessionActive && rc.backendAdmittedLocked(rc.backendGeneration) &&
		keyspaceEngagement(rc.engaged.Load()) == keyspaceDegraded
}

// degradedInterval is the periodic SCAN's rhythm while the feed is not
// trusted: 30 s, stretched as doReconcile stretches it when a SCAN is
// expensive. Without that every cut on a far link would restart at 30 s.
func (rc *RedisClient) degradedInterval() time.Duration {
	rc.mu.RLock()
	last := rc.lastSyncDuration
	rc.mu.RUnlock()
	return adaptReconcileInterval(DefaultReconcileInterval, last, catchUpMaxWait)
}

// ---- a SCAN on a volume that is in use ----

// errScanOutdated is how a SCAN ends that something overtook: the feed's session
// changed, or a batch of events was dropped. It is no failure of the link.
var errScanOutdated = errors.New("SCAN invalidated by newer baseline debt or subscription")

// errMoreFolders is how an overtaken SCAN ends that read its share of the
// folders that differ. The next one goes on with the others.
var errMoreFolders = fmt.Errorf("%w: more folders differ than one SCAN reads", errScanOutdated)

// settledFolders are the folders that overtaken SCANs have read for one gap.
// Their next change is the feed's business, so a later SCAN of the same gap
// leaves them out, even if they still look different to it. The gap ends when
// the feed is trusted (listIsWholeLocked): from then on a folder that differs is one
// that the feed did not report, and every SCAN reads it. Under syncMu.
type settledFolders struct {
	gap    scanBaselineToken // only session, debt and backend are set
	inodes map[uint64]struct{}
}

func (s *settledFolders) of(token scanBaselineToken) map[uint64]struct{} {
	gap := scanBaselineToken{session: token.session, debt: token.debt, backend: token.backend}
	if s.inodes == nil || s.gap != gap {
		s.gap, s.inodes = gap, make(map[uint64]struct{})
	}
	return s.inodes
}

// listIsWholeLocked ends the gap: the feed is trusted again. Under syncMu and
// lifecycleMu.
func (rc *RedisClient) listIsWholeLocked() {
	rc.settled = settledFolders{}
	rc.scansDone.Add(1)
	rc.setEngagement(keyspaceEnabled)
}

// scanOvertaken reports that the mirror changed while a SCAN with this token
// read the server, but that the SCAN still covers the whole gap: the feed's
// session, the debt and the backend are those it began with.
func (rc *RedisClient) scanOvertaken(token scanBaselineToken) bool {
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	return rc.sessionActive && rc.scanCoversGapLocked(token)
}

func (rc *RedisClient) scanCoversGapLocked(token scanBaselineToken) bool {
	return rc.backendAdmittedLocked(token.backend) && token.debt == rc.debtGeneration &&
		token.session == rc.sessionGeneration
}

// settleByFolders finishes a SCAN that lost its right to write rows, because
// somebody published a row in the meantime. On a volume in use that happens
// to every SCAN that takes more than a moment, and the gap would stay open as
// long as people work. What the SCAN read is still good for one question:
// which folders differ. Those are read again, one by one, with the feed's own
// code and all its guards. A folder that did not differ was right when the
// SCAN read it, and the feed, up since before the SCAN began, reports every
// later change. So the mirror is whole and the feed can be trusted.
//
// It does not claim a complete SCAN: the baseline stays marked incomplete, so
// the next start of the app still scans.
func (rc *RedisClient) settleByFolders(token scanBaselineToken, differ []*Entry, inRedis map[string]struct{}) error {
	if !rc.scanOvertaken(token) {
		return nil
	}
	rows, err := rc.store.AllPaths()
	if err != nil {
		return fmt.Errorf("all paths: %w", err)
	}
	keys := rc.foldersOfAbsentRows(rows, inRedis, nil)
	for _, e := range differ {
		if e.IsDir {
			// The feed never reports a folder's own date, so it always differs.
			if row := rc.store.LookupByPath(e.Path); row != nil && row.IsDir && row.Inode == e.Inode {
				continue
			}
		}
		keys[e.ParentPath] = struct{}{}
	}
	settled := rc.settled.of(token)
	order := make([]string, 0, len(keys))
	for key := range keys {
		order = append(order, key)
	}
	sort.Strings(order) // a folder before those in it
	type folder struct {
		key   string
		inode uint64
	}
	folders := make([]folder, 0, len(order))
	for _, key := range order {
		// A folder the mirror does not have is reached from the one above.
		inode := rc.folderInode(key)
		if _, done := settled[inode]; inode != 0 && !done {
			folders = append(folders, folder{key, inode})
		}
	}
	more := len(folders) - lateFolderMax
	if more > 0 {
		folders = folders[:lateFolderMax]
	}
	for _, f := range folders {
		if rc.folderInode(f.key) != f.inode {
			continue // the read of the folder above moved or removed it
		}
		if err := rc.reconcileDirWithBackend(f.inode, token.backend); err != nil {
			return err
		}
		settled[f.inode] = struct{}{}
	}
	if more > 0 {
		jmlog.Info("metadata feed: the volume is in use and many folders differ; read some, the next SCAN goes on",
			"folders", len(folders), "left", more)
		return errMoreFolders
	}
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	rc.attrRetryMu.Lock()
	blocked := len(rc.attrRetries) != 0
	rc.attrRetryMu.Unlock()
	if blocked || !rc.sessionActive || !rc.scanCoversGapLocked(token) {
		return errScanOutdated
	}
	rc.listIsWholeLocked()
	rc.mu.Lock()
	start := rc.lastSyncStartedAt
	rc.lastSyncTime, rc.lastSyncDuration = time.Now(), time.Since(start)
	rc.mu.Unlock()
	jmlog.Info("metadata feed: the volume was in use during the SCAN; read the folders that differ",
		"folders", len(folders), "ms", time.Since(start).Milliseconds())
	return nil
}

// ---- was it only the feed? ----

// backendAnswers reports whether Redis answers an ordinary command now. When
// it does, the end of the feed was not an outage: deletions keep their
// ordinary proof instead of waiting a minute (RecentlyDegraded).
func (rc *RedisClient) backendAnswers() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return rc.redisDB().Ping(ctx).Err() == nil
}

// ---- deletions that could not be decided ----

const (
	// lateFolderDelay is past both reasons to wait: the minute after an
	// outage, and the 60 s for which the local juicefs mount may still list a
	// name that is gone (health/fuse.go metaCacheTTLs).
	lateFolderDelay = 65 * time.Second
	// lateFolderTries bounds the reads of a folder whose deletion stays
	// undecided; the backstop SCAN has the last word. The last try waits
	// lateFolderRounds delays (about 11 minutes): a link that is full for a
	// while leaves a deletion undecided twice in a row.
	lateFolderTries  = 3
	lateFolderRounds = 10
	// lateFolderForget: a folder that nobody asked for in this time has all
	// its tries again.
	lateFolderForget = 30 * time.Minute
	// lateFolderMax folders are read one by one; more get one SCAN.
	lateFolderMax = 200
)

// lateFolders are folders to read again because a row in them is gone from
// Redis and could not be removed yet. Every read passes all of scopedPrune's
// guards again.
type lateFolders struct {
	mu    sync.Mutex
	due   map[uint64]int // how many delays a folder still waits
	tries map[uint64]lateTries
	armed bool
	// after is time.AfterFunc, or a test's.
	after func(time.Duration, func())
}

type lateTries struct {
	n  int
	at time.Time
}

// readFolderLater has the folder read again after lateFolderDelay, or later
// for the last try.
func (rc *RedisClient) readFolderLater(inode uint64) {
	if inode == 0 {
		return
	}
	l := &rc.lateFolders
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.due == nil {
		l.due, l.tries = make(map[uint64]int), make(map[uint64]lateTries)
	}
	if _, waits := l.due[inode]; waits {
		return
	}
	now := time.Now()
	t := l.tries[inode]
	if now.Sub(t.at) > lateFolderForget {
		t.n = 0
	}
	if t.n >= lateFolderTries {
		return
	}
	t.n, t.at = t.n+1, now
	l.tries[inode] = t
	l.due[inode] = 1
	if t.n == lateFolderTries {
		l.due[inode] = lateFolderRounds
	}
	rc.armLateFoldersLocked()
}

func (rc *RedisClient) armLateFoldersLocked() {
	l := &rc.lateFolders
	if l.armed {
		return
	}
	l.armed = true
	after := l.after
	if after == nil {
		after = func(d time.Duration, f func()) { time.AfterFunc(d, f) }
	}
	after(lateFolderDelay, rc.readLateFolders)
}

func (rc *RedisClient) readLateFolders() {
	select {
	case <-rc.stopCh:
		return
	default:
	}
	l := &rc.lateFolders
	l.mu.Lock()
	l.armed = false
	for inode, t := range l.tries { // forget old counts
		if _, waits := l.due[inode]; !waits && time.Since(t.at) > lateFolderForget {
			delete(l.tries, inode)
		}
	}
	fnp := rc.keyspaceRequeue.Load()
	if len(l.due) > 0 && (fnp == nil || rc.RecentlyDegraded(60*time.Second)) {
		rc.armLateFoldersLocked() // no feed, or still too early
		l.mu.Unlock()
		return
	}
	due := make([]uint64, 0, len(l.due))
	for inode := range l.due {
		if l.due[inode]--; l.due[inode] <= 0 {
			due = append(due, inode)
			delete(l.due, inode)
		}
	}
	if len(l.due) > 0 {
		rc.armLateFoldersLocked()
	}
	l.mu.Unlock()
	if len(due) == 0 {
		return
	}
	jmlog.Info("metadata feed: reading folders again for deletions that had to wait", "folders", len(due))
	if len(due) > lateFolderMax {
		rc.requestCatchUp("deletions in many folders had to wait")
		return
	}
	for _, inode := range due {
		(*fnp)(inode)
	}
}

// folderInode is the inode of the folder with this store key, 0 if unknown.
func (rc *RedisClient) folderInode(key string) uint64 {
	if key == "." || key == "" || key == "/" {
		return 1
	}
	if e := rc.store.LookupByPath(key); e != nil && e.IsDir {
		return e.Inode
	}
	return 0
}

// readAbsentLater has the folders read again that hold rows which a SCAN did
// not see and did not remove either.
func (rc *RedisClient) readAbsentLater(rows, inRedis map[string]struct{}, removed []string) {
	for key := range rc.foldersOfAbsentRows(rows, inRedis, removed) {
		rc.readFolderLater(rc.folderInode(key))
	}
}

// foldersOfAbsentRows are the folders with a row that is not in Redis. Of a
// lost subtree only the top counts. Rows that are absent for a good reason (a
// save not sent yet, a "._" file, an internal folder) do not count.
func (rc *RedisClient) foldersOfAbsentRows(rows, inRedis map[string]struct{}, removed []string) map[string]struct{} {
	gone := make(map[string]struct{}, len(removed))
	for _, p := range removed {
		gone[p] = struct{}{}
	}
	guard := rc.loadSpoolGuard()
	folders := map[string]struct{}{}
	for p := range rows {
		if _, ok := inRedis[p]; ok {
			continue
		}
		if _, ok := gone[p]; ok {
			continue
		}
		parent := path.Dir(p)
		if _, ok := inRedis[parent]; !ok && parent != "." {
			continue
		}
		if strings.HasPrefix(path.Base(p), "._") || scanFilteredPath(p) || (guard != nil && guard(p)) {
			continue
		}
		if e := rc.store.LookupByPath(p); e == nil || e.LocalOnly {
			continue
		}
		folders[parent] = struct{}{}
	}
	return folders
}

// describeFeedEnd is the log's word for why a session ended.
func describeFeedEnd(err error) string {
	if err == nil {
		return "closed"
	}
	return fmt.Sprint(err)
}

// scannedRows prepares the rows a SCAN wants to write, so that what this Mac
// did itself survives it, as it survives the push. A file with a save that is
// not sent yet stays as it is (leaveUnsentSaves). The other files are marked
// for the Store to judge whether their date is this Mac's own (own_marks.go);
// without the mark an own save would look like another client's and get a new
// date.
func (rc *RedisClient) scannedRows(entries []*Entry) []*Entry {
	entries = rc.leaveUnsentSaves(entries)
	for _, e := range entries {
		if !e.IsDir {
			e.span = &attrSpan{sig: unknownSig}
		}
	}
	return entries
}

// ---- files with an unsent save ----

// leaveUnsentSaves takes the files out of a list from the server that have a
// save of this Mac which is not sent yet. Their rows show that save, and until
// it is sent the server's older version is no news. It is the one rule for
// everything that writes such a list: the SCAN and the read of a folder. The
// events of a teammate follow it too (applyFeedEventLocked).
//
// Their folders are read again when the save is over (readAfterSave). Most
// saves change the server's file, and the feed reports that as well. But the
// server keeps a teammate's version when the upload is given up, or when it
// goes to a file of another name.
func (rc *RedisClient) leaveUnsentSaves(entries []*Entry) []*Entry {
	if rc.loadUploadProbe() == nil {
		return entries
	}
	kept := entries[:0]
	for _, e := range entries {
		if !e.IsDir && rc.unsentRow(e.Path) {
			rc.readAfterSave(e.Path)
			continue
		}
		kept = append(kept, e)
	}
	return kept
}

// unsentRow reports a row that shows a save of this Mac which waits for its
// upload or is being sent. A save that failed sends nothing: its name shows the
// server's file.
func (rc *RedisClient) unsentRow(p string) bool {
	uploads := rc.loadUploadProbe()
	if uploads == nil || !uploads(p) {
		return false
	}
	row := rc.store.LookupByPath(p)
	return row != nil && !row.IsDir
}

// unsentSaveLook is how often the files that were left alone are looked at. It
// asks this Mac's own list of saves, not the server.
const unsentSaveLook = time.Second

// unsentRows are the files that leaveUnsentSaves left alone.
type unsentRows struct {
	mu    sync.Mutex
	paths map[string]struct{}
	next  *time.Timer   // the next look; nil when none is due
	every time.Duration // a test's unsentSaveLook; set before the client starts
	over  bool          // the client has stopped: no more looks
}

// stop ends the looks. One that has begun is over when stop returns.
func (u *unsentRows) stop() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.over = true
	if u.next != nil {
		u.next.Stop()
		u.next = nil
	}
}

func (rc *RedisClient) readAfterSave(p string) {
	u := &rc.unsentRows
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.paths == nil {
		u.paths = make(map[string]struct{})
	}
	u.paths[p] = struct{}{}
	rc.armUnsentRowsLocked()
}

func (rc *RedisClient) armUnsentRowsLocked() {
	if u := &rc.unsentRows; !u.over && u.next == nil && len(u.paths) > 0 {
		u.next = time.AfterFunc(cmp.Or(u.every, unsentSaveLook), rc.lookAtUnsentRows)
	}
}

func (rc *RedisClient) lookAtUnsentRows() {
	uploads := rc.loadUploadProbe()
	u := &rc.unsentRows
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.over {
		return
	}
	u.next = nil
	for p := range u.paths {
		if uploads == nil || !uploads(p) {
			delete(u.paths, p)
			rc.deferOwnedPath(p)
		}
	}
	rc.armUnsentRowsLocked()
}
