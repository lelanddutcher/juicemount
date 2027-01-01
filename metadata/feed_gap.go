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
	"strconv"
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
// first minute after an outage, when a missing name proves nothing yet
// (outageRest). What the server proves goes at once (movedAway); the other
// folders are read again when the minute is over (lateFolders).

// feedPingEvery is how often a feed asks "are you there". A busy one asks too: the
// answer also says up to when this Mac has heard everything (last_heard.go).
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
// more means that a new connection took the place of this one. answered, when it is
// set, gets the time of each question that was answered: everything that the server
// published before it was handed to handle.
func readFeed(ctx context.Context, sub *redis.PubSub, confirmations int, handle func(*redis.Message) bool, answered func(asked time.Time)) error {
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
	defer context.AfterFunc(ctx, func() { _ = sub.Close() })() // ends a read that waits
	done := make(chan struct{})
	pinger := make(chan struct{})
	var askedMu sync.Mutex
	var open []time.Time // questions without an answer, the oldest first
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
				if time.Since(asked) >= every {
					asked = time.Now()
					askedMu.Lock()
					open = append(open, asked)
					askedMu.Unlock()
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
		case *redis.Pong:
			askedMu.Lock()
			var asked time.Time
			if len(open) > 0 {
				asked, open = open[0], open[1:]
			}
			askedMu.Unlock()
			if answered != nil && !asked.IsZero() {
				answered(asked)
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

// catchUpSettle: when the link broke a moment ago too, the feed must be
// up this long before a SCAN is worth starting. Variable for tests.
var catchUpSettle = 5 * time.Second

const (
	// catchUpRepeat: cuts closer together than this count as a series.
	catchUpRepeat = time.Minute
	// catchUpMaxWait bounds the wait after an expensive SCAN.
	catchUpMaxWait = 5 * time.Minute
	// catchUpFarEvery: on a far or metered link one catch-up SCAN starts in
	// this time at most, whatever happens. (300,000 files are 25 MB.) A small
	// volume waits less: catchUpFarShare times what its last whole SCAN took.
	catchUpFarEvery = 10 * time.Minute
	catchUpFarShare = 40
	// listedLooks is how many looks at the listed folders may follow each other
	// at once. Each one is paid back in catchUpRepeat.
	listedLooks = 3
)

// catchUpSpread is the random wait before a catch-up SCAN. A cut or a burst
// often reaches every Mac of a team in the same second, and SCANs that start
// together keep the server busy together. A variable for tests.
var catchUpSpread = func() time.Duration { return rand.N(10 * time.Second) }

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
	farEvery  time.Duration // catchUpFarEvery for this volume; 0: not known
	looksPaid time.Time     // when the looks of readListedFolders are paid back
	lookAgain bool          // one was asked for too soon and runs once more
}

// wallClock is now for lastGap, lastStart, lastEnd and looksPaid. Go measures
// between two times with a clock that stands still while a Mac sleeps, so
// "ten minutes" would be ten minutes awake and a laptop would wait in the
// morning for a SCAN of the evening before. Without that clock's reading the
// time of day counts. Who uses it must expect a time that lies ahead: a clock
// can be set back.
func wallClock(now time.Time) time.Time { return now.Round(0) }

// farPace is how far apart the SCANs of a far link are when a whole one takes
// this long. So SCANs take a fortieth of the time at most, whatever the size of
// the volume. At 160 ms a round trip that is about 12 MB in an hour in which the
// link breaks all the time (computed: 83 bytes a file; an hour without a cut
// costs nothing). A large volume keeps catchUpFarEvery.
// TestAnHourOfTroubleHasABoundedCost holds the limits.
func farPace(whole time.Duration) time.Duration {
	if every := catchUpFarShare * whole; every < catchUpFarEvery {
		return max(every, catchUpSettle)
	}
	return catchUpFarEvery
}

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
		if t := c.lastStart.Add(cmp.Or(c.farEvery, catchUpFarEvery)); t.After(until) {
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
		c.notBefore = time.Now().Add(catchUpSpread())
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
		if took := rc.scanReadTook.Swap(0); took > 0 {
			c.farEvery = farPace(time.Duration(took))
		}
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
// for each of a few folders, so it does not wait for the SCAN's turn. Once a
// minute in the long run, but listedLooks may follow each other at once: a link
// that breaks twice in a minute is common. A gap that comes sooner still gets
// its look when its turn has come.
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
	paid := c.looksPaid
	if paid.Before(now) || paid.Sub(now) > listedLooks*catchUpRepeat { // or the clock was set back
		paid = now
	}
	wait := paid.Sub(now) - (listedLooks-1)*catchUpRepeat
	soon := wait > 0
	if !soon {
		c.looksPaid = wallClock(paid.Add(catchUpRepeat))
	} else if !c.lookAgain {
		c.lookAgain = true
		rc.background.Add(1)
		go func() {
			defer rc.background.Done()
			t := time.NewTimer(wait)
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
		if err := rc.reconcileDirFullAttrsWithBackend(f.inode, token.backend); err != nil {
			if errors.Is(err, errScanPublicationInvalidated) {
				return errScanOutdated // overtaken too: that says nothing about the link
			}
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
	start, began := rc.lastSyncStartedAt, rc.scanBegan
	rc.lastSyncTime, rc.lastSyncDuration = time.Now(), time.Since(start)
	rc.mu.Unlock()
	rc.noteHeard(began)
	jmlog.Info("metadata feed: the volume was in use during the SCAN; read the folders that differ",
		"folders", len(folders), "ms", time.Since(start).Milliseconds())
	return nil
}

// ---- was it only the feed? ----

// backendAnswers reports whether Redis answers an ordinary command now. When
// it does, the end of the feed was not an outage: deletions keep their
// ordinary proof instead of waiting a minute (RecentlyDegraded).
func (rc *RedisClient) backendAnswers() bool {
	timeout := 2 * time.Second
	if feedStepTimeout < timeout {
		timeout = feedStepTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return rc.redisDB().Ping(ctx).Err() == nil
}

// ---- deletions that could not be decided ----
//
// A name that is gone from Redis stays in the list for one of two reasons, and
// each has its own second look:
//
//   - The server came back a moment ago (outageRest). The folder is read again
//     when that time is over. It is a wait with a known end, so it is not
//     counted: a Mac whose Wi-Fi drops ten times in an hour has ten of them.
//     The local mount has then forgotten too what went during the outage.
//   - The local mount still shows the name at another time. It remembers names
//     for a minute, so the folder is read again after that, and a mount that
//     goes on showing the name is asked lateFolderTries times.

const (
	// outageRest is how long after an outage the mere absence of a name does
	// not remove it. A server that is half there (started without its data, or
	// with an old copy) looks exactly like one where the files were deleted, and
	// only time or a person can tell. A deletion that the server PROVES
	// (movedAway) does not wait.
	outageRest = 60 * time.Second
	// farNewsFirst: this long after an outage a far link only fetches news.
	// Asking the server and the mount about missing names takes a second for
	// each folder there, and the next folder's news would wait for it.
	farNewsFirst = 15 * time.Second
	// lateFolderDelay is past the 60 s for which the local juicefs mount may
	// still list a name that is gone (health/fuse.go metaCacheTTLs).
	lateFolderDelay = 65 * time.Second
	// lateFolderNoAnswer: the mount did not answer in time. That says nothing
	// about the name, so it is asked again soon, lateFolderSilent times, and each
	// time after twice as long: 150 s in all. Only then does it count as a try.
	lateFolderNoAnswer = 10 * time.Second
	lateFolderSilent   = 4
	// lateFolderTries bounds the reads of a folder whose deletion the mount
	// contradicts; the backstop SCAN has the last word. The last try waits
	// lateFolderRounds delays (about 11 minutes): a link that is full for a
	// while leaves a deletion undecided twice in a row. A folder in which
	// nothing is undecided any more has all its tries again (folderDecided).
	lateFolderTries  = 3
	lateFolderRounds = 10
	// lateFolderForget: a folder that nobody asked for in this time has all
	// its tries again.
	lateFolderForget = 30 * time.Minute
	// lateFolderMax folders are read one by one; more get one SCAN.
	lateFolderMax = 200
	// lateFoldersAtOnce of them are given to the feed together, and more after
	// lateFolderBatch. The feed drops a batch of more than 200 folders and asks
	// for a SCAN, and a teammate's changes come on top of these.
	lateFoldersAtOnce = lateFolderMax / 2
	lateFolderBatch   = 10 * time.Second
	// lateFolderLook is the longest wait of the timer: it stands still while a
	// Mac sleeps, so the time is looked at again. While the server is away,
	// nothing is due for at least outageRest.
	lateFolderLook = 30 * time.Second
)

// lateFolders are folders to read again because a row in them is gone from
// Redis and could not be removed yet. Every read passes all of scopedPrune's
// guards again.
type lateFolders struct {
	mu    sync.Mutex
	due   map[uint64]time.Time // when a folder is read; times of day (wallClock)
	tries map[uint64]lateTries // reads that the mount contradicted
	timer *time.Timer
	fires time.Time // when timer ends
	// now is time.Now, or a test's; then the test calls readLateFolders.
	now func() time.Time
}

type lateTries struct {
	n      int
	silent int // the mount did not answer
	at     time.Time
}

func (l *lateFolders) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return wallClock(time.Now())
}

// readFolderAfterOutage has the folder read again when outageRest is over.
func (rc *RedisClient) readFolderAfterOutage(inode uint64) {
	if inode == 0 {
		return
	}
	l := &rc.lateFolders
	l.mu.Lock()
	defer l.mu.Unlock()
	rc.readAtLocked(inode, l.clock().Add(rc.outageLeft()))
}

// readFolderLater has a folder read again whose deletion the local mount
// contradicts: after lateFolderDelay, or later for the last try.
func (rc *RedisClient) readFolderLater(inode uint64) { rc.tryFolderAgain(inode, false) }

// askMountAgain has a folder read again because the mount did not answer.
func (rc *RedisClient) askMountAgain(inode uint64) { rc.tryFolderAgain(inode, true) }

func (rc *RedisClient) tryFolderAgain(inode uint64, silent bool) {
	if inode == 0 {
		return
	}
	l := &rc.lateFolders
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, waits := l.due[inode]; waits {
		return
	}
	now := l.clock()
	t := l.tries[inode]
	if now.Sub(t.at) > lateFolderForget {
		t = lateTries{}
	}
	delay := lateFolderDelay
	switch {
	case silent && t.silent < lateFolderSilent:
		delay = lateFolderNoAnswer << t.silent
		t.silent++
	case t.n >= lateFolderTries:
		return
	default:
		if t.n++; t.n == lateFolderTries {
			delay = lateFolderRounds * lateFolderDelay
		}
	}
	t.at = now
	if l.tries == nil {
		l.tries = make(map[uint64]lateTries)
	}
	l.tries[inode] = t
	rc.readAtLocked(inode, now.Add(delay))
}

// folderDecided: the folder was read and no deletion in it is open.
func (rc *RedisClient) folderDecided(inode uint64) {
	l := &rc.lateFolders
	l.mu.Lock()
	delete(l.tries, inode)
	l.mu.Unlock()
}

// readAtLocked keeps the earlier time when the folder waits already.
func (rc *RedisClient) readAtLocked(inode uint64, at time.Time) {
	l := &rc.lateFolders
	if l.due == nil {
		l.due = make(map[uint64]time.Time)
	}
	if old, waits := l.due[inode]; !waits || at.Before(old) {
		l.due[inode] = at
	}
	rc.armLateFoldersLocked()
}

// outageLeft is how much of outageRest is left. While the server is away it is
// all of it.
func (rc *RedisClient) outageLeft() time.Duration {
	if !rc.RecentlyDegraded(outageRest) {
		return 0
	}
	reachable := reachableNow() // never under rc.mu, see RecentlyDegraded
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	if left := outageRest - time.Since(rc.lastReconnect); rc.connected && left > 0 && reachable {
		return left + 100*time.Millisecond
	}
	return outageRest
}

// newsFirst is how much of farNewsFirst is left.
func (rc *RedisClient) newsFirst() time.Duration {
	if !onFarLink() {
		return 0
	}
	return max(0, rc.outageLeft()-(outageRest-farNewsFirst))
}

// readFolderAfterNews has the folder read again when farNewsFirst is over.
func (rc *RedisClient) readFolderAfterNews(inode uint64, left time.Duration) {
	if inode == 0 {
		return
	}
	l := &rc.lateFolders
	l.mu.Lock()
	defer l.mu.Unlock()
	rc.readAtLocked(inode, l.clock().Add(left))
}

func (rc *RedisClient) armLateFoldersLocked() {
	l := &rc.lateFolders
	if len(l.due) == 0 || l.now != nil {
		return
	}
	now := l.clock()
	wait := lateFolderLook
	for _, at := range l.due {
		if d := at.Sub(now); d < wait {
			wait = max(d, 100*time.Millisecond)
		}
	}
	if l.timer != nil {
		if !l.fires.After(now.Add(wait)) {
			return
		}
		l.timer.Stop()
	}
	l.fires = now.Add(wait)
	l.timer = time.AfterFunc(wait, rc.readLateFolders)
}

func (rc *RedisClient) readLateFolders() {
	select {
	case <-rc.stopCh:
		return
	default:
	}
	l := &rc.lateFolders
	l.mu.Lock()
	l.timer = nil
	now := l.clock()
	for inode, t := range l.tries { // forget old counts
		if _, waits := l.due[inode]; !waits && now.Sub(t.at) > lateFolderForget {
			delete(l.tries, inode)
		}
	}
	read := rc.keyspaceRequeue.Load()
	wait := time.Duration(0)
	switch {
	case !rc.Connected() || !reachableNow():
		wait = outageRest // the server is away: its time begins when it is back
	case read == nil:
		wait = 5 * time.Second // no feed at the moment
	}
	var due []uint64
	for inode, at := range l.due {
		switch {
		case at.After(now) && at.Sub(now) <= lateFolderRounds*lateFolderDelay:
		case wait > 0:
			l.due[inode] = now.Add(wait)
		default: // also when the clock was set back
			due = append(due, inode)
			delete(l.due, inode)
		}
	}
	if left := rc.outageLeft(); left > 0 && len(due) > lateFolderMax {
		// Too many to read one by one, and a SCAN decides nothing yet.
		for _, inode := range due {
			l.due[inode] = now.Add(left)
		}
		due = nil
	}
	if len(due) > lateFoldersAtOnce && len(due) <= lateFolderMax {
		for _, inode := range due[lateFoldersAtOnce:] {
			l.due[inode] = now.Add(lateFolderBatch)
		}
		due = due[:lateFoldersAtOnce]
	}
	rc.armLateFoldersLocked()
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
		(*read)(inode)
	}
}

// movedAway returns the rows of a folder that the server PROVES to be gone from
// it: the file or folder still exists there, and its own record names another
// folder as its parent, the trash or where it was moved to. That is no missing
// answer but a statement, written in the same transaction that took the name
// away, so a server that is half there cannot make it by accident. A file that
// left no record (no trash) or that has more than one name (no parent in its
// record) is not proven. It stops when it has namesPerRead of them; more says
// that rows are left.
func (rc *RedisClient) movedAway(ctx context.Context, dirInode uint64, rows []*Entry) (proven map[string]bool, more bool, err error) {
	proven = make(map[string]bool)
	atOnce := namesPerRead()
	for ; len(rows) > 0; rows = rows[min(len(rows), attrMGetChunk):] {
		if len(proven) >= atOnce {
			return proven, true, nil
		}
		chunk := rows[:min(len(rows), attrMGetChunk)]
		keys := make([]string, len(chunk))
		for i, e := range chunk {
			keys[i] = "i" + strconv.FormatUint(e.Inode, 10)
		}
		vals, err := rc.readAttrs(ctx, keys)
		if err != nil {
			return nil, false, err
		}
		for i, v := range vals[:min(len(vals), len(chunk))] {
			raw, _ := v.(string)
			parent, isDir, ok := decodeInodeParent([]byte(raw))
			if ok && parent != 0 && parent != dirInode && isDir == chunk[i].IsDir {
				proven[chunk[i].Path] = true
			}
		}
	}
	return proven, false, nil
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
// not see and did not remove either. After an outage that is at once: the read
// of a folder can prove a deletion, a SCAN cannot.
func (rc *RedisClient) readAbsentLater(rows, inRedis map[string]struct{}, removed []string) {
	folders := rc.foldersOfAbsentRows(rows, inRedis, removed)
	outage := rc.RecentlyDegraded(outageRest)
	read := rc.keyspaceRequeue.Load()
	for key := range folders {
		inode := rc.folderInode(key)
		switch {
		case inode == 0:
		case !outage:
			rc.readFolderLater(inode)
		case read != nil && len(folders) <= lateFoldersAtOnce:
			(*read)(inode)
		default:
			rc.readFolderAfterOutage(inode)
		}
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
	return rc.scannedRowsObserved(entries, nil)
}

func (rc *RedisClient) scannedRowsObserved(entries []*Entry, unsentBefore map[string]struct{}) []*Entry {
	entries = rc.leaveUnsentSavesObserved(entries, unsentBefore, 0)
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
	return rc.leaveUnsentSavesObserved(entries, nil, 0)
}

// endedSaveFileRefreshMax caps per-call individual file attr deferrals for
// saves that ended mid-read. Above this cap (or once the deferral queue holds
// endedSaveQueueFileCap files), refreshes coalesce to deduplicated folder reads
// so large upload batches never trip attrBurstCeiling into a full SCAN.
const (
	endedSaveFileRefreshMax = sliceAskMax
	endedSaveQueueFileCap   = attrBurstCeiling / 2
)

// leaveUnsentSavesObserved also filters out entries whose save finished while
// this listing was being read from Redis (unsentBefore) so stale pre-upload
// server attrs never overwrite a freshly-completed save, and guards against
// real-inode collisions with an unsent save at another path.
func (rc *RedisClient) leaveUnsentSavesObserved(entries []*Entry, unsentBefore map[string]struct{}, dirInode uint64) []*Entry {
	if rc.loadUploadProbe() == nil && len(unsentBefore) == 0 {
		return entries
	}
	var (
		endedFiles     []uint64
		endedFilePaths []string
		endedDirs      map[string]struct{}
		needDir        bool
		coalesced      bool
		existingFiles  int
	)
	if len(unsentBefore) > 0 {
		existingFiles = rc.ownedDeferrals.fileCount()
		if existingFiles >= endedSaveQueueFileCap {
			coalesced = true
		}
	}
	addEndedParent := func(p string) {
		if dirInode != 0 {
			needDir = true
			return
		}
		if endedDirs == nil {
			endedDirs = make(map[string]struct{})
		}
		endedDirs[path.Dir(p)] = struct{}{}
	}
	kept := entries[:0]
	for _, e := range entries {
		if !e.IsDir {
			if rc.unsentRow(e.Path) {
				rc.readAfterSave(e.Path)
				continue
			}
			if _, wasUnsent := unsentBefore[e.Path]; wasUnsent && rc.store.LookupByPath(e.Path) != nil {
				if !coalesced && rc.canRefreshEndedFile(e) {
					if len(endedFiles) < endedSaveFileRefreshMax && existingFiles+len(endedFiles) < endedSaveQueueFileCap {
						endedFiles = append(endedFiles, e.Inode)
						if dirInode == 0 {
							endedFilePaths = append(endedFilePaths, e.Path)
						}
					} else {
						coalesced = true
						if dirInode != 0 {
							needDir = true
						} else {
							for _, ep := range endedFilePaths {
								addEndedParent(ep)
							}
							addEndedParent(e.Path)
						}
						endedFiles = nil
						endedFilePaths = nil
					}
				} else {
					addEndedParent(e.Path)
				}
				continue
			}
			if owner := rc.unsentOwnerByInode(e.Inode, e.Path); owner != "" {
				rc.readAfterSaveAlso(owner, e.Path, dirInode)
				continue
			}
		}
		kept = append(kept, e)
	}
	for _, ino := range endedFiles {
		rc.deferOwnedFile(ino)
	}
	if needDir {
		rc.markDirNeedsFullAttrs(dirInode)
		rc.deferOwnedDir(dirInode)
	}
	for parent := range endedDirs {
		rc.markParentNeedsFullAttrs(parent)
		rc.deferOwnedParent(parent)
	}
	return kept
}

// unsentOwnerByInode reports the path of an unsent save that holds real inode
// at a different path than entryPath, or "". Synthetic inodes (created by
// saveHolds for the server's former version under a renamed folder) return "".
func (rc *RedisClient) unsentOwnerByInode(inode uint64, entryPath string) string {
	if inode <= 1 || syntheticInode(inode) || rc.store == nil {
		return ""
	}
	owner := rc.store.ownerOf(inode)
	if owner == nil || owner.IsDir || owner.Path == entryPath {
		return ""
	}
	if rc.unsentRow(owner.Path) {
		return owner.Path
	}
	return ""
}

// canRefreshEndedFile reports whether a file whose upload ended mid-read can
// be refreshed via a single-file attr fetch (avoiding extra folder re-reads on
// busy/large directories) rather than re-reading its folder.
func (rc *RedisClient) canRefreshEndedFile(e *Entry) bool {
	at := rc.store.LookupByPath(e.Path)
	return rc.attrRequeue.Load() != nil && at != nil && !at.IsDir && at.Inode == e.Inode && !at.LocalOnly && !syntheticInode(e.Inode)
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
	runMu       sync.Mutex // held across lookAtUnsentRows so stop() waits for any in-flight pass
	mu          sync.Mutex
	count       atomic.Int32
	paths       map[string]struct{}
	targets     map[string]map[string]struct{} // pending file path -> extra paths to defer when done
	alsoDirs    map[string]map[uint64]struct{} // owner save path -> extra dir inodes to re-read when owner finishes
	alsoParents map[string]map[string]struct{} // owner save path -> extra parent paths to re-read when dir inode was unknown
	next        *time.Timer                    // the next look; nil when none is due
	every       time.Duration                  // a test's unsentSaveLook; set before the client starts
	over        bool                           // the client has stopped: no more looks
}

// snapshotTracked returns the paths currently tracked as unsent saves (and
// their extra targets), or nil when none are tracked.
func (u *unsentRows) snapshotTracked() map[string]struct{} {
	if u.count.Load() == 0 {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.paths) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(u.paths))
	for p := range u.paths {
		out[p] = struct{}{}
		for t := range u.targets[p] {
			out[t] = struct{}{}
		}
	}
	return out
}

// stop ends the looks. One that has begun is over when stop returns.
func (u *unsentRows) stop() {
	u.mu.Lock()
	u.over = true
	if u.next != nil {
		u.next.Stop()
		u.next = nil
	}
	u.mu.Unlock()
	u.runMu.Lock()
	u.runMu.Unlock()
}

func (rc *RedisClient) readAfterSave(p string) {
	rc.readAfterSaveAlso(p, "", 0)
}

func (rc *RedisClient) readAfterSaveTarget(pendingPath, deferTarget string) {
	u := &rc.unsentRows
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.paths == nil {
		u.paths = make(map[string]struct{})
	}
	u.paths[pendingPath] = struct{}{}
	u.count.Store(int32(len(u.paths)))
	if deferTarget != "" && deferTarget != pendingPath {
		if u.targets == nil {
			u.targets = make(map[string]map[string]struct{})
		}
		if u.targets[pendingPath] == nil {
			u.targets[pendingPath] = make(map[string]struct{})
		}
		u.targets[pendingPath][deferTarget] = struct{}{}
	}
	rc.armUnsentRowsLocked()
}

func (rc *RedisClient) readAfterSaveAlso(owner, droppedPath string, droppedDirInode uint64) {
	var extraParent string
	if droppedDirInode == 0 && droppedPath != "" {
		parent := path.Dir(droppedPath)
		if parent == "." || parent == "/" || parent == "" {
			droppedDirInode = 1
		} else if pe := rc.store.LookupByPath(parent); pe != nil && pe.IsDir && pe.Inode != 0 {
			droppedDirInode = pe.Inode
		} else if parent != path.Dir(owner) {
			extraParent = parent
		}
	}
	u := &rc.unsentRows
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.paths == nil {
		u.paths = make(map[string]struct{})
	}
	u.paths[owner] = struct{}{}
	u.count.Store(int32(len(u.paths)))
	if droppedDirInode != 0 {
		if u.alsoDirs == nil {
			u.alsoDirs = make(map[string]map[uint64]struct{})
		}
		if u.alsoDirs[owner] == nil {
			u.alsoDirs[owner] = make(map[uint64]struct{})
		}
		u.alsoDirs[owner][droppedDirInode] = struct{}{}
	} else if extraParent != "" {
		if u.alsoParents == nil {
			u.alsoParents = make(map[string]map[string]struct{})
		}
		if u.alsoParents[owner] == nil {
			u.alsoParents[owner] = make(map[string]struct{})
		}
		u.alsoParents[owner][extraParent] = struct{}{}
	}
	rc.armUnsentRowsLocked()
}

func (rc *RedisClient) armUnsentRowsLocked() {
	if u := &rc.unsentRows; !u.over && u.next == nil && len(u.paths) > 0 {
		u.next = time.AfterFunc(cmp.Or(u.every, unsentSaveLook), rc.lookAtUnsentRows)
	}
}

func (rc *RedisClient) refreshEndedUnsentPath(p string) {
	if rc.attrRequeue.Load() != nil {
		if at := rc.store.LookupByPath(p); at != nil && !at.IsDir && at.Inode > 1 && !syntheticInode(at.Inode) && !at.LocalOnly {
			// Attr push is live and the row holds a real server inode: refresh
			// its attrs via a 1-key MGET, and still defer the parent folder so
			// a server-side delete or inode replacement is also observed.
			rc.deferOwnedFile(at.Inode)
			rc.deferOwnedPath(p)
			return
		}
	}
	rc.markParentNeedsFullAttrs(path.Dir(p))
	rc.deferOwnedPath(p)
}

func (rc *RedisClient) lookAtUnsentRows() {
	u := &rc.unsentRows
	u.runMu.Lock()
	defer u.runMu.Unlock()
	uploads := rc.loadUploadProbe()
	type endedUnsent struct {
		path        string
		targets     []string
		alsoDirs    []uint64
		alsoParents []string
	}
	var ended []endedUnsent
	u.mu.Lock()
	if u.over {
		u.mu.Unlock()
		return
	}
	u.next = nil
	for p := range u.paths {
		if uploads == nil || !uploads(p) {
			delete(u.paths, p)
			item := endedUnsent{path: p}
			for t := range u.targets[p] {
				item.targets = append(item.targets, t)
			}
			delete(u.targets, p)
			for d := range u.alsoDirs[p] {
				item.alsoDirs = append(item.alsoDirs, d)
			}
			delete(u.alsoDirs, p)
			for parent := range u.alsoParents[p] {
				item.alsoParents = append(item.alsoParents, parent)
			}
			delete(u.alsoParents, p)
			ended = append(ended, item)
		}
	}
	u.count.Store(int32(len(u.paths)))
	rc.armUnsentRowsLocked()
	u.mu.Unlock()

	for _, item := range ended {
		rc.refreshEndedUnsentPath(item.path)
		for _, t := range item.targets {
			rc.refreshEndedUnsentPath(t)
		}
		for _, d := range item.alsoDirs {
			rc.markDirNeedsFullAttrs(d)
			rc.deferOwnedDir(d)
		}
		for _, parent := range item.alsoParents {
			rc.markParentNeedsFullAttrs(parent)
			rc.deferOwnedParent(parent)
		}
	}
}
