package metadata

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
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
	if currentLinkClass() == classTunnel || netprofile.Default().HighLatency() {
		return 30 * time.Second
	}
	return 8 * time.Second
}

var (
	testFeedSilence time.Duration
	testFeedPing    time.Duration

	// feedRetryPause is the pause before a cut feed subscribes again. A
	// variable for tests.
	feedRetryPause = 2 * time.Second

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

	for {
		got, err := sub.ReceiveTimeout(once, feedSilenceLimit())
		heard.Store(time.Now().UnixNano())
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsTimeout(err) {
				return errFeedSilent
			}
			return err
		}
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
)

// catchUp runs the SCAN that a session needs before the feed is trusted. One
// goroutine at most: while a SCAN runs, further requests become one more.
type catchUp struct {
	mu      sync.Mutex
	wanted  bool
	running bool
	wake    chan struct{}

	sessionAt time.Time     // when the present session began
	lastGap   time.Time     // when the last session ended
	series    bool          // the last two cuts came within catchUpRepeat
	lastEnd   time.Time     // the last SCAN's end
	lastCost  time.Duration // and how long it took
	again     bool          // it did not settle the matter
	wasted    int           // SCANs in a row that certified nothing, unasked
}

// noteFeedSession records that a new session was opened.
func (rc *RedisClient) noteFeedSession(now time.Time) {
	c := &rc.catchUp
	c.mu.Lock()
	c.sessionAt = now
	c.mu.Unlock()
}

// noteFeedGap records that a session ended.
func (rc *RedisClient) noteFeedGap(now time.Time) {
	c := &rc.catchUp
	c.mu.Lock()
	c.series = !c.lastGap.IsZero() && now.Sub(c.lastGap) < catchUpRepeat
	c.lastGap = now
	c.mu.Unlock()
}

// waitLocked is how long the next SCAN still has to wait. A single cut waits
// for nothing. In a series the feed must hold for catchUpSettle, and a SCAN
// rests for twice its own time (doubled for each one in a row that was in
// vain), so a link that breaks all the time is not filled with SCANs.
func (c *catchUp) waitLocked(now time.Time) time.Duration {
	var until time.Time
	if c.series {
		until = c.sessionAt.Add(catchUpSettle)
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
	jmlog.Info("metadata feed: catch-up SCAN wanted", "reason", reason)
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
		wait := c.waitLocked(time.Now())
		wake := c.wake
		c.mu.Unlock()
		if wait > 0 {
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
			wait = c.waitLocked(time.Now())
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
		// certified by the periodic SCAN in the meantime.
		if !rc.feedNeedsScan() {
			continue
		}
		feedCatchUps.Add(1)
		start := time.Now()
		err := rc.SyncOnce()
		needed := rc.feedNeedsScan()
		c.mu.Lock()
		c.lastEnd, c.lastCost = time.Now(), time.Since(start)
		c.again = needed
		switch {
		case !needed:
			c.wasted = 0
		case !c.wanted: // nobody asked again meanwhile: it was in vain
			c.wasted++
			c.wanted = true
		}
		wait = c.waitLocked(time.Now())
		c.mu.Unlock()
		switch {
		case !needed:
			jmlog.Info("metadata feed: catch-up SCAN done", "ms", time.Since(start).Milliseconds())
		case err != nil:
			jmlog.Warn("metadata feed: catch-up SCAN failed, trying again", "wait_ms", wait.Milliseconds(), "error", err.Error())
		default:
			jmlog.Info("metadata feed: the volume changed during the catch-up SCAN, trying again", "wait_ms", wait.Milliseconds())
		}
	}
}

// promoteToScan is for a batch of events that is too large to follow one by
// one. Dropping it is a gap like any other: a SCAN that already runs does not
// count, and the feed is not trusted until a later one is through.
func (rc *RedisClient) promoteToScan(reason string) {
	if rc.testTriggerSync != nil {
		rc.testTriggerSync()
		return
	}
	if err := rc.recordBaselineDebt(); err != nil {
		jmlog.Warn("metadata feed: cannot persist the pending SCAN", "error", err.Error())
	}
	rc.requestCatchUp(reason)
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
	folders := make([]uint64, 0, len(keys))
	for key := range keys {
		// A folder the mirror does not have is reached from the one above.
		if inode := rc.folderInode(key); inode != 0 {
			folders = append(folders, inode)
		}
	}
	if len(folders) > lateFolderMax {
		jmlog.Info("metadata feed: too many folders differ to read them one by one", "folders", len(folders))
		return errScanOutdated
	}
	for _, inode := range folders {
		if err := rc.reconcileDirWithBackend(inode, token.backend); err != nil {
			return err
		}
	}
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	rc.attrRetryMu.Lock()
	blocked := len(rc.attrRetries) != 0
	rc.attrRetryMu.Unlock()
	if blocked || !rc.sessionActive || !rc.scanCoversGapLocked(token) {
		return errScanOutdated
	}
	rc.setEngagement(keyspaceEnabled)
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
	// undecided; the backstop SCAN has the last word.
	lateFolderTries = 2
	// lateFolderMax folders are read one by one; more get one SCAN.
	lateFolderMax = 200
)

// lateFolders are folders to read again because a row in them is gone from
// Redis and could not be removed yet. Every read passes all of scopedPrune's
// guards again.
type lateFolders struct {
	mu    sync.Mutex
	due   map[uint64]struct{}
	tries map[uint64]lateTries
	armed bool
	// after is time.AfterFunc, or a test's.
	after func(time.Duration, func())
}

type lateTries struct {
	n  int
	at time.Time
}

// readFolderLater has the folder read again after lateFolderDelay.
func (rc *RedisClient) readFolderLater(inode uint64) {
	if inode == 0 {
		return
	}
	l := &rc.lateFolders
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.due == nil {
		l.due, l.tries = make(map[uint64]struct{}), make(map[uint64]lateTries)
	}
	if _, waits := l.due[inode]; waits {
		return
	}
	now := time.Now()
	t := l.tries[inode]
	if now.Sub(t.at) > 10*lateFolderDelay {
		t.n = 0
	}
	if t.n >= lateFolderTries {
		return
	}
	t.n, t.at = t.n+1, now
	l.tries[inode] = t
	l.due[inode] = struct{}{}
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
		if _, waits := l.due[inode]; !waits && time.Since(t.at) > 10*lateFolderDelay {
			delete(l.tries, inode)
		}
	}
	fnp := rc.keyspaceRequeue.Load()
	if len(l.due) > 0 && (fnp == nil || rc.RecentlyDegraded(60*time.Second)) {
		rc.armLateFoldersLocked() // no feed, or still too early
		l.mu.Unlock()
		return
	}
	due := l.due
	l.due = make(map[uint64]struct{})
	l.mu.Unlock()
	if len(due) == 0 {
		return
	}
	jmlog.Info("metadata feed: reading folders again for deletions that had to wait", "folders", len(due))
	if len(due) > lateFolderMax {
		rc.requestCatchUp("deletions in many folders had to wait")
		return
	}
	for inode := range due {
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
// not sent yet stays as it is: until then the server's older version is no
// news. The other files are marked for the Store to judge whether their date
// is this Mac's own (own_marks.go); without the mark an own save would look
// like another client's and get a new date.
func (rc *RedisClient) scannedRows(entries []*Entry) []*Entry {
	guard := rc.loadSpoolGuard()
	kept := entries[:0]
	for _, e := range entries {
		if !e.IsDir {
			if guard != nil && rc.store.LookupByPath(e.Path) != nil && guard(e.Path) {
				continue
			}
			e.span = &attrSpan{sig: unknownSig}
		}
		kept = append(kept, e)
	}
	return kept
}
