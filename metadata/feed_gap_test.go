package metadata

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// feedServer stands in for Redis: it answers what opening a feed asks, sends
// events, and can cut or mute its feed connections.
type feedServer struct {
	t  *testing.T
	ln net.Listener

	mu          sync.Mutex
	conns       map[net.Conn]struct{}
	feeds       map[net.Conn]*bufio.Writer // PSUBSCRIBE
	chans       map[net.Conn]*bufio.Writer // SUBSCRIBE
	subs        int                        // PSUBSCRIBEs answered
	chSubs      int                        // SUBSCRIBEs answered
	pings       int                        // PINGs on a feed
	pinged      []time.Time                // when each of them came
	slow        time.Duration              // before the answer to one
	mute        bool                       // feeds: accept everything, answer nothing
	down        bool                       // everything: accept, answer nothing
	flags       string
	config      int
	clockOffset time.Duration // added to time.Now() for Redis TIME replies
	noTime      bool          // return an error for Redis TIME
	timeCalls   int           // TIME requests handled
}

func newFeedServer(t *testing.T) *feedServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &feedServer{t: t, ln: ln, conns: map[net.Conn]struct{}{}, feeds: map[net.Conn]*bufio.Writer{},
		chans: map[net.Conn]*bufio.Writer{}, flags: "AKE"}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[c] = struct{}{}
			s.mu.Unlock()
			wg.Add(1)
			go func() { defer wg.Done(); s.serve(c) }()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		wg.Wait()
	})
	return s
}

func (s *feedServer) serve(c net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		delete(s.feeds, c)
		delete(s.chans, c)
		s.mu.Unlock()
		_ = c.Close()
	}()
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	for {
		args, err := readRESPCommand(r)
		if err != nil || len(args) == 0 {
			return
		}
		s.mu.Lock()
		cmd := strings.ToUpper(args[0])
		isFeed := s.feeds[c] != nil || s.chans[c] != nil || cmd == "PSUBSCRIBE" || cmd == "SUBSCRIBE"
		if s.down || (s.mute && isFeed) {
			s.mu.Unlock()
			continue
		}
		switch cmd {
		case "PSUBSCRIBE", "SUBSCRIBE":
			if cmd == "PSUBSCRIBE" {
				s.feeds[c] = w
				s.subs++
			} else {
				s.chans[c] = w
				s.chSubs++
			}
			for i, ch := range args[1:] {
				k := strings.ToLower(cmd)
				fmt.Fprintf(w, "*3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n", len(k), k, len(ch), ch, i+1)
			}
		case "PING":
			if isFeed {
				s.pings++
				s.pinged = append(s.pinged, time.Now())
				time.Sleep(s.slow)
				fmt.Fprint(w, "*2\r\n$4\r\npong\r\n$0\r\n\r\n")
			} else {
				fmt.Fprint(w, "+PONG\r\n")
			}
		case "CONFIG":
			s.config++
			fmt.Fprintf(w, "*2\r\n$22\r\nnotify-keyspace-events\r\n$%d\r\n%s\r\n", len(s.flags), s.flags)
		case "TIME":
			s.timeCalls++
			if s.noTime {
				fmt.Fprint(w, "-ERR TIME disabled\r\n")
			} else {
				now := time.Now().Add(s.clockOffset)
				sec := strconv.FormatInt(now.Unix(), 10)
				usec := strconv.FormatInt(int64(now.Nanosecond()/1000), 10)
				fmt.Fprintf(w, "*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(sec), sec, len(usec), usec)
			}
		case "HELLO":
			fmt.Fprint(w, "-ERR unknown command 'HELLO'\r\n")
		default:
			fmt.Fprint(w, "+OK\r\n")
		}
		_ = w.Flush()
		s.mu.Unlock()
	}
}

// event reports a change of key on every feed connection.
func (s *feedServer) event(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch, pat := "__keyspace@0__:"+key, "__keyspace@0__:"+key[:1]+"*"
	for _, w := range s.feeds {
		fmt.Fprintf(w, "*4\r\n$8\r\npmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n$4\r\nhset\r\n", len(pat), pat, len(ch), ch)
		_ = w.Flush()
	}
}

// cut ends the feed connections, as CLIENT KILL does.
func (s *feedServer) cut() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.feeds {
		_ = c.Close()
	}
	for c := range s.chans {
		_ = c.Close()
	}
}

func (s *feedServer) set(f func(*feedServer)) { s.mu.Lock(); f(s); s.mu.Unlock() }
func (s *feedServer) get(f func(*feedServer) int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return f(s)
}
func (s *feedServer) sessions() int { return s.get(func(s *feedServer) int { return s.subs }) }

// feedTree is the volume on the server: folder inode -> name -> child.
type feedTree struct {
	mu   sync.Mutex
	dirs map[uint64]map[string]feedChild
}

type feedChild struct {
	inode uint64
	dir   bool
	size  int64
	mtime int64
}

func (tr *feedTree) put(dir uint64, name string, c feedChild) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.dirs[dir] == nil {
		tr.dirs[dir] = map[string]feedChild{}
	}
	if c.mtime == 0 {
		c.mtime = 1700000000
	}
	tr.dirs[dir][name] = c
}

func (tr *feedTree) del(dir uint64, name string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	delete(tr.dirs[dir], name)
}

// trashFolder is where juicefs keeps what was deleted in one hour.
const trashFolder = 0x7FFFFFFF10000000 + 1

// trash deletes a name as a volume with a trash does: the file stays, and its
// record names the trash as its folder.
func (tr *feedTree) trash(dir uint64, name string) {
	tr.mu.Lock()
	c, ok := tr.dirs[dir][name]
	tr.mu.Unlock()
	if ok {
		tr.del(dir, name)
		tr.put(trashFolder, fmt.Sprintf("%d-%d-%s", dir, c.inode, name), c)
	}
}

func (tr *feedTree) rows() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := []string{"0"}
	for d, kids := range tr.dirs {
		for name, c := range kids {
			ft := jfsTypeFile
			if c.dir {
				ft = jfsTypeDir
			}
			out = append(out, fmt.Sprintf("v2:%d:1:%d:0:%d:%d:%d:%s", ft, c.mtime, c.size, c.inode, d, name))
		}
	}
	return out
}

func (tr *feedTree) readDir(d uint64) (map[string]string, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := map[string]string{}
	for name, c := range tr.dirs[d] {
		ft := jfsTypeFile
		if c.dir {
			ft = jfsTypeDir
		}
		out[name] = string(encodeDirChild(c.inode, ft))
	}
	return out, nil
}

func (tr *feedTree) readAttrs(keys []string) ([]interface{}, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	byInode := map[string]string{}
	for dir, kids := range tr.dirs {
		for _, c := range kids {
			byInode["i"+strconv.FormatUint(c.inode, 10)] = string(encodeAttrIn(c, dir))
		}
	}
	out := make([]interface{}, len(keys))
	for i, k := range keys {
		if raw, ok := byInode[k]; ok {
			out[i] = raw
		}
	}
	return out, nil
}

// encodeAttrIn is the record of c with its type and its folder.
func encodeAttrIn(c feedChild, dir uint64) []byte {
	b := append(encodeInodeAttr(c.mtime, c.size)[:63], make([]byte, 9)...)
	ft := jfsTypeFile
	if c.dir {
		ft = jfsTypeDir
	}
	b[1] = byte(ft) << 4
	putBE64(b, 63, dir)
	return b
}

// feedLab is a client on a feedServer and a feedTree.
type feedLab struct {
	t     *testing.T
	srv   *feedServer
	tree  *feedTree
	rc    *RedisClient
	scans atomic.Int32 // begun
	// during runs inside each SCAN, between the read and its return.
	during atomic.Pointer[func(n int32)]
}

func newFeedLab(t *testing.T) *feedLab {
	t.Helper()
	settleNetprofileLAN(t)
	oldSilence, oldPing, oldPause, oldStep, oldSettle := testFeedSilence, testFeedPing, feedRetryPause, feedStepTimeout, catchUpSettle
	oldSpread := catchUpSpread
	catchUpSpread = func() time.Duration { return 0 }
	feedStepTimeout = time.Second
	catchUpSettle = 600 * time.Millisecond
	testFeedSilence, testFeedPing, feedRetryPause = 400*time.Millisecond, 60*time.Millisecond, 20*time.Millisecond
	l := &feedLab{t: t, srv: newFeedServer(t), tree: &feedTree{dirs: map[uint64]map[string]feedChild{}}}
	l.tree.put(1, "media", feedChild{inode: 10, dir: true})
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 100})
	store := openTestStore(t)
	rc, err := NewRedisClient("redis://"+l.srv.ln.Addr().String()+"/0", store)
	if err != nil {
		t.Fatal(err)
	}
	rc.testScanBatch = func(context.Context, string, string) ([]string, error) {
		n := l.scans.Add(1)
		rows := l.tree.rows()
		if f := l.during.Load(); f != nil {
			(*f)(n)
		}
		return rows, nil
	}
	rc.unsentRows.every = 20 * time.Millisecond
	rc.testReadDirRaw = l.tree.readDir
	rc.testReadAttrs = l.tree.readAttrs
	l.rc = rc
	bootGapFillEvaluated.Store(true) // not the first session of the process
	t.Cleanup(func() {
		rc.Stop()
		testFeedSilence, testFeedPing, feedRetryPause, feedStepTimeout, catchUpSettle = oldSilence, oldPing, oldPause, oldStep, oldSettle
		catchUpSpread = oldSpread
		bootGapFillEvaluated.Store(false)
	})
	return l
}

func (l *feedLab) onScan(f func(n int32)) {
	if f == nil {
		l.during.Store(nil)
		return
	}
	l.during.Store(&f)
}

func (l *feedLab) state() keyspaceEngagement { return keyspaceEngagement(l.rc.engaged.Load()) }

func (l *feedLab) wait(what string, ok func() bool) {
	l.t.Helper()
	for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if ok() {
			return
		}
	}
	l.t.Fatalf("not within a minute: %s (state %s, scans %d, sessions %d)", what, l.state(), l.scans.Load(), l.srv.sessions())
}

// start opens the first session and waits until the feed is trusted.
func (l *feedLab) start() {
	l.t.Helper()
	l.rc.Start()
	l.wait("the first session is trusted", func() bool { return l.state() == keyspaceEnabled && !l.rc.catchUpPending() })
	l.sees("media/a.mov", 100)
}

func (l *feedLab) sees(p string, size int64) {
	l.t.Helper()
	l.wait(fmt.Sprintf("%s with %d bytes", p, size), func() bool {
		e := l.rc.store.LookupByPath(p)
		return e != nil && e.Size == size
	})
}

// A cut that go-redis repairs by itself must not stay unnoticed: the teammate's
// change made meanwhile shows up, through one SCAN.
func TestFeedCutIsNoticedAndCaughtUp(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	gaps, _ := FeedGapCounters()
	before, sessions := l.scans.Load(), l.srv.sessions()
	l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7}) // no event: it is lost
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 200, mtime: 1700000050})
	l.srv.cut()
	l.sees("media/new.mov", 7)
	l.sees("media/a.mov", 200)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if n := l.scans.Load() - before; n != 1 {
		t.Errorf("one cut cost %d SCANs, want 1", n)
	}
	if n := l.srv.sessions() - sessions; n != 1 {
		t.Errorf("one cut made %d subscriptions, want 1", n)
	}
	if now, _ := FeedGapCounters(); now != gaps+1 {
		t.Errorf("gaps counted: %d, want 1", now-gaps)
	}
}

// Until the SCAN is through the feed is DEGRADED, with the short rhythm.
func TestFeedStaysDegradedUntilTheScanIsThrough(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	hold, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	l.onScan(func(int32) { once.Do(func() { close(entered) }); <-hold })
	l.srv.cut()
	<-entered
	if l.state() != keyspaceDegraded || l.rc.currentBackstop() != DefaultReconcileInterval {
		t.Errorf("during the SCAN: %s, every %s; want DEGRADED, every 30 s", l.state(), l.rc.currentBackstop())
	}
	close(hold)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if l.rc.currentBackstop() != 24*time.Hour {
		t.Errorf("after the SCAN: every %s", l.rc.currentBackstop())
	}
}

// A connection that is open but mute counts as cut; one that is only quiet
// does not.
func TestMuteFeedIsCutQuietFeedIsNot(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	before, scans := l.srv.sessions(), l.scans.Load()
	time.Sleep(3 * testFeedSilence)
	if n := l.srv.sessions(); n != before || l.scans.Load() != scans {
		t.Fatalf("a quiet feed was cut: %d new sessions, %d SCANs", n-before, l.scans.Load()-scans)
	}
	if l.srv.get(func(s *feedServer) int { return s.pings }) == 0 {
		t.Fatal("a quiet feed was never asked")
	}
	l.srv.set(func(s *feedServer) { s.mute = true })
	l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7})
	l.wait("the mute feed is given up", func() bool { return l.state() == keyspaceDegraded })
	time.Sleep(200 * time.Millisecond) // the next subscription is sent, and gets no answer
	l.srv.set(func(s *feedServer) { s.mute = false })
	l.sees("media/new.mov", 7)
}

// If the library should ever take a new connection by itself, its second
// subscribe reply ends the session.
func TestSecondSubscribeReplyEndsTheSession(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	sessions := l.srv.sessions()
	l.srv.set(func(s *feedServer) {
		for _, w := range s.feeds {
			fmt.Fprint(w, "*3\r\n$10\r\npsubscribe\r\n$1\r\nx\r\n:1\r\n")
			_ = w.Flush()
		}
	})
	l.wait("a new session", func() bool { return l.srv.sessions() == sessions+1 })
}

// The first session of a process trusts a fresh mirror without a SCAN.
func TestFirstSessionMaySkipTheScan(t *testing.T) {
	l := newFeedLab(t)
	driveNetprofileHighLatency(t) // only there; near, a SCAN costs some seconds
	bootGapFillEvaluated.Store(false)
	for key, v := range map[string]string{
		metaKeyPushSessionDirty: "0", metaKeyIncompleteBaseline: "0",
		metaKeyPushLastAlive: strconv.FormatInt(time.Now().Unix(), 10),
	} {
		if err := l.rc.store.SetMeta(key, v); err != nil {
			t.Fatal(err)
		}
	}
	l.rc.Start()
	l.wait("trusted", func() bool { return l.state() == keyspaceEnabled })
	time.Sleep(100 * time.Millisecond)
	if n := l.scans.Load(); n != 0 {
		t.Fatalf("a skipped boot SCAN ran %d times", n)
	}
	l.srv.cut() // and the next session does scan
	l.sees("media/a.mov", 100)
}

// A SCAN that began before the cut does not count, even if it ends after it,
// and it does not read on.
func TestScanFromBeforeTheCutDoesNotCount(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	first := l.scans.Load() + 1
	release, entered := make(chan struct{}), make(chan struct{})
	l.onScan(func(n int32) {
		if n == first {
			close(entered)
			<-release
		}
	})
	done := make(chan error, 1)
	go func() { done <- l.rc.SyncOnce() }()
	<-entered
	sessions := l.srv.sessions()
	l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7})
	l.srv.cut()
	l.wait("the next session", func() bool {
		l.rc.lifecycleMu.Lock()
		defer l.rc.lifecycleMu.Unlock()
		return l.srv.sessions() > sessions && l.rc.sessionActive
	})
	close(release)
	if err := <-done; !errors.Is(err, errScanOutdated) {
		t.Fatalf("the old SCAN ended with %v, want errScanOutdated", err)
	}
	l.sees("media/new.mov", 7)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if n := l.scans.Load(); n != first+1 {
		t.Errorf("SCANs after the cut: %d, want 1", n-first)
	}
}

// One SCAN runs and one waits, however many cuts come.
func TestCatchUpsDoNotQueue(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	first := l.scans.Load() + 1
	release, entered := make(chan struct{}), make(chan struct{})
	l.onScan(func(n int32) {
		if n == first {
			close(entered)
			<-release
		}
	})
	l.rc.promoteToScan("test")
	<-entered
	for i := 0; i < 20; i++ {
		l.rc.promoteToScan("test")
	}
	close(release)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if n := l.scans.Load() - first; n != 1 {
		t.Errorf("20 requests during a SCAN led to %d more, want 1", n)
	}
}

// How long a catch-up waits: not at all after one cut; for the link to hold
// in a series of cuts; and longer after a SCAN that was dear or in vain.
func TestCatchUpWait(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for _, c := range []struct {
		name string
		c    *catchUp
		far  bool
		want time.Duration
	}{
		{"first session", &catchUp{sessionAt: now}, false, 0},
		{"one cut", &catchUp{sessionAt: now, lastEnd: now.Add(-time.Hour), lastCost: 160 * time.Second}, false, 0},
		{"one cut soon after a SCAN", &catchUp{sessionAt: now, lastEnd: now.Add(-time.Second), lastCost: 160 * time.Second}, false, 0},
		{"series", &catchUp{series: true, sessionAt: now.Add(-2 * time.Second)}, false, 3 * time.Second},
		{"series, link holds", &catchUp{series: true, sessionAt: now.Add(-6 * time.Second)}, false, 0},
		{"series, dear SCAN", &catchUp{series: true, sessionAt: now, lastEnd: now, lastCost: 20 * time.Second}, false, 40 * time.Second},
		{"series, very dear SCAN", &catchUp{series: true, sessionAt: now, lastEnd: now, lastCost: 160 * time.Second}, false, 5 * time.Minute},
		{"once in vain", &catchUp{sessionAt: now, lastEnd: now, lastCost: time.Millisecond, again: true, wasted: 1}, false, 5 * time.Second},
		{"three times in vain", &catchUp{sessionAt: now, lastEnd: now, lastCost: time.Millisecond, again: true, wasted: 3}, false, 20 * time.Second},
		{"always in vain", &catchUp{sessionAt: now, lastEnd: now, lastCost: time.Minute, again: true, wasted: 50}, false, 5 * time.Minute},
		{"asked again during a dear SCAN", &catchUp{sessionAt: now, lastEnd: now, lastCost: 20 * time.Second, again: true}, false, 40 * time.Second},
		{"random wait", &catchUp{sessionAt: now, notBefore: now.Add(7 * time.Second)}, false, 7 * time.Second},
		{"random wait in a series", &catchUp{series: true, sessionAt: now, notBefore: now.Add(time.Second)}, false, 5 * time.Second},
		{"far, first SCAN", &catchUp{sessionAt: now}, true, 0},
		{"far, one cut soon after a SCAN", &catchUp{sessionAt: now, lastStart: now.Add(-4 * time.Minute), lastEnd: now.Add(-time.Minute), lastCost: 3 * time.Minute}, true, 6 * time.Minute},
		{"far, one cut long after a SCAN", &catchUp{sessionAt: now, lastStart: now.Add(-time.Hour), lastEnd: now.Add(-time.Hour)}, true, 0},
		{"far, the clock was set back", &catchUp{sessionAt: now, lastStart: now.Add(8 * time.Hour), lastEnd: now.Add(8 * time.Hour)}, true, 10 * time.Minute},
		{"far, the link failed under the SCAN", &catchUp{sessionAt: now, lastStart: now, lastEnd: now, lastCost: time.Second, again: true, wasted: 1, resumes: true}, true, 5 * time.Second},
	} {
		if got := c.c.waitLocked(now, c.far); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
	rc := &RedisClient{}
	rc.noteFeedGap(now)
	if rc.catchUp.series {
		t.Error("the first cut counts as a series")
	}
	rc.noteFeedGap(now.Add(10 * time.Second))
	if !rc.catchUp.series {
		t.Error("two cuts within 10 s do not count as a series")
	}
	rc.noteFeedGap(now.Add(time.Hour))
	if rc.catchUp.series {
		t.Error("a cut after an hour counts as a series")
	}
}

// A link that breaks all the time gets no SCAN while it does, and one after.
func TestFlappingFeedDoesNotScanEachTime(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	before := l.scans.Load()
	l.srv.cut()
	l.wait("one catch-up", func() bool { return l.scans.Load() == before+1 && l.state() == keyspaceEnabled })
	for i := 0; i < 15; i++ {
		s := l.srv.sessions()
		l.srv.cut()
		l.wait("the next session", func() bool { return l.srv.sessions() > s })
	}
	l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7})
	if n := l.scans.Load() - before; n != 1 {
		t.Errorf("15 cuts in a row led to %d SCANs, want 0", n-1)
	}
	l.sees("media/new.mov", 7)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if n := l.scans.Load() - before; n != 2 {
		t.Errorf("after the last cut: %d SCANs, want 1", n-1)
	}
}

// The rhythm of the periodic SCAN does not fall back to 30 s at each cut when
// a SCAN is dear.
func TestDegradedRhythmFollowsTheCostOfAScan(t *testing.T) {
	for cost, want := range map[time.Duration]time.Duration{
		0: 30 * time.Second, time.Second: 30 * time.Second, 5 * time.Second: 150 * time.Second, 160 * time.Second: 5 * time.Minute,
	} {
		rc := &RedisClient{}
		rc.lastSyncDuration = cost
		rc.setEngagement(keyspaceDegraded)
		if got := rc.currentBackstop(); got != want {
			t.Errorf("a SCAN of %s: every %s, want %s", cost, got, want)
		}
	}
}

// More folders than the feed follows one by one: the batch is dropped, so a
// SCAN must run although the feed is trusted at that moment.
func TestDroppedBurstIsCaughtUp(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	n := tuningForClass(currentLinkClass()).burstCeiling + 1
	for i := 0; i < n; i++ {
		l.tree.put(10, fmt.Sprintf("d%03d", i), feedChild{inode: uint64(1000 + i), dir: true})
	}
	for i := 0; i < n; i++ {
		l.srv.event("d" + strconv.Itoa(1000+i))
	}
	l.wait("the folders of the burst", func() bool {
		return l.rc.store.LookupByPath(fmt.Sprintf("media/d%03d", n-1)) != nil
	})
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
}

// On a volume in use somebody publishes a row during every SCAN. The gap is
// closed all the same: the folders that differ are read again.
func TestScanOnABusyVolumeStillClosesTheGap(t *testing.T) {
	for _, local := range []bool{false, true} { // another client's row, this Mac's own row
		t.Run(fmt.Sprintf("local=%v", local), func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			l.tree.put(10, "gone.mov", feedChild{inode: 13, size: 5})
			l.tree.put(10, "old", feedChild{inode: 14, dir: true})
			l.tree.put(14, "child.mov", feedChild{inode: 15, size: 9})
			l.start()
			l.sees("media/old/child.mov", 9)
			i := int64(0)
			l.onScan(func(int32) {
				i++
				if local {
					if err := l.rc.store.Insert(MakeEntry("own.mov", false, i, time.Unix(1700000000+i, 0), 21)); err != nil {
						t.Error(err)
					}
					return
				}
				l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
				if err := l.rc.reconcileDir(20); err != nil {
					t.Error(err)
				}
			})
			before := l.scans.Load()
			l.tree.del(10, "gone.mov")
			l.tree.del(10, "old")
			l.tree.put(10, "new", feedChild{inode: 14, dir: true})
			l.tree.put(10, "a.mov", feedChild{inode: 11, size: 300, mtime: 1700000060})
			if local {
				l.tree.put(1, "own.mov", feedChild{inode: 21, size: 1})
			}
			l.srv.cut()
			l.sees("media/a.mov", 300)
			l.sees("media/new/child.mov", 9)
			l.wait("the rows that are gone", func() bool {
				return l.rc.store.LookupByPath("media/gone.mov") == nil && l.rc.store.LookupByPath("media/old") == nil
			})
			l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
			if n := l.scans.Load() - before; n > 2 {
				t.Errorf("%d SCANs, want at most 2", n)
			}
			// It is no complete SCAN: the next start scans.
			if !l.rc.baselineIncomplete() {
				t.Error("the baseline counts as complete")
			}
		})
	}
}

// settleByFolders gives up, and the feed stays untrusted, when too much
// differs or when the session changed under it.
func TestSettleByFoldersRefuses(t *testing.T) {
	l := newFeedLab(t)
	// This test exercises settleByFolders directly rather than 400 ms feed silence
	// detection; prevent slow disk/CI pauses from spuriously cutting the session.
	testFeedSilence, testFeedPing = 5*time.Second, 500*time.Millisecond
	l.start()
	dirs := make([]*Entry, 0, lateFolderMax+1)
	many := make([]*Entry, 0, lateFolderMax+1)
	for i := 0; i <= lateFolderMax; i++ {
		dir := fmt.Sprintf("m%d", i)
		dirs = append(dirs, MakeEntry(dir, true, 0, time.Unix(1700000000, 0), uint64(5000+i)))
		many = append(many, MakeEntry(dir+"/f", false, 1, time.Unix(1700000000, 0), uint64(9000+i)))
	}
	if err := l.rc.store.BulkInsert(dirs, 500); err != nil {
		t.Fatal(err)
	}
	l.rc.setEngagement(keyspaceDegraded)
	token := l.rc.scanToken()
	if !l.rc.scanOvertaken(token) {
		t.Fatalf("precondition: feed session inactive or token stale before settleByFolders")
	}
	if err := l.rc.settleByFolders(token, many, map[string]struct{}{}); !errors.Is(err, errScanOutdated) {
		t.Errorf("too many folders: %v", err)
	}
	// The read of the top folder removed them all: no server has them.
	l.rc.unknownAncestorMu.Lock()
	if n := len(l.rc.unknownAncestorSeen); n != 0 {
		t.Errorf("%d folders read that were gone", n)
	}
	l.rc.unknownAncestorMu.Unlock()
	// A batch of events is dropped right after the last folder was read (the
	// cache's offer runs there).
	l.tree.put(10, ".DS_Store", feedChild{inode: 77, size: 1})
	one := []*Entry{MakeEntry("media/.DS_Store", false, 1, time.Unix(1700000000, 0), 77)}
	dropped := false
	l.rc.cacheCandidateMu.Lock()
	l.rc.cacheCandidateSink = cacheCandidateSink{offer: func(CacheCandidate) {
		dropped = true
		if err := l.rc.recordBaselineDebt(); err != nil {
			t.Error(err)
		}
	}}
	l.rc.cacheCandidateMu.Unlock()
	inRedis := map[string]struct{}{"media": {}, "media/a.mov": {}}
	for i := 0; i <= lateFolderMax; i++ {
		inRedis[fmt.Sprintf("m%d", i)] = struct{}{}
	}
	err := l.rc.settleByFolders(l.rc.scanToken(), one, inRedis)
	if !dropped || !errors.Is(err, errScanOutdated) || l.state() == keyspaceEnabled {
		t.Errorf("a batch dropped (%v) during the folder reads: %v, %s", dropped, err, l.state())
	}
}

// What this Mac did itself survives the SCAN of an ordinary cut.
func TestCatchUpKeepsThisMacsOwnWork(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	l.tree.put(10, "saved.mov", feedChild{inode: 17, size: 60})
	l.rc.SetSpoolGuard(func(p string) bool { return p == "media/unsent.mov" || p == "media/edited.mov" })
	l.start()
	l.sees("media/saved.mov", 60)
	st := l.rc.store
	// A new file and an edit that wait for their upload.
	unsent := MakeEntry("media/unsent.mov", false, 1234, time.Unix(1700000100, 0), 1<<63|5)
	unsent.LocalOnly = true
	if err := st.Insert(unsent); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	// An in-place save that is through: the row has this Mac's clock, a bit
	// later than the date JuiceFS gave the same bytes.
	own := time.Unix(1700000200, 0)
	if err := st.SetSizeExact("media/saved.mov", 8000, own.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	st.NoteOwnContent("media/saved.mov", 8000, own)
	l.tree.put(10, "saved.mov", feedChild{inode: 17, size: 8000, mtime: own.Unix()})
	before := l.scans.Load()
	l.srv.cut()
	l.wait("the catch-up", func() bool { return l.scans.Load() > before && l.state() == keyspaceEnabled })
	if e := st.LookupByPath("media/unsent.mov"); e == nil || e.Size != 1234 || !e.LocalOnly {
		t.Errorf("the file that is not sent yet: %+v", e)
	}
	if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 {
		t.Errorf("the edit that is not sent yet: %+v", e)
	}
	if e := st.LookupByPath("media/saved.mov"); e == nil || !e.NFSMtime().Equal(own) {
		t.Errorf("the own save shows the date %v, want its own %v", e.NFSMtime(), own)
	}
}

// Deletions that cannot be decided in the minute after an outage are looked at
// again when it is over, for a push event and for a SCAN.
func TestDeletionsAfterAnOutageAreReadAgain(t *testing.T) {
	for _, by := range []string{"push", "scan"} {
		t.Run(by, func(t *testing.T) {
			l := newFeedLab(t)
			l.start()
			clock := newLateClock(l.rc)
			l.rc.mu.Lock()
			l.rc.lastDisconnect, l.rc.lastReconnect = time.Now().Add(-time.Second), time.Now()
			l.rc.mu.Unlock()
			l.tree.del(10, "a.mov")
			if by == "push" {
				l.srv.event("d10")
			} else if err := l.rc.SyncOnce(); err != nil {
				t.Fatal(err)
			}
			l.wait("it is put off", func() bool { return clock.waiting() == 1 })
			for i := 0; i < 2*lateFolderTries; i++ { // still inside: it waits, and no try is used up
				clock.pass(outageRest + time.Second)
				l.wait("it is put off again", func() bool { return clock.waiting() == 1 })
				if l.rc.store.LookupByPath("media/a.mov") == nil {
					t.Fatal("deleted inside the minute")
				}
			}
			// A busy machine can cut the connection for real, and then the minute begins anew.
			// So it ends at each look.
			l.wait("the deleted file is gone", func() bool {
				if l.rc.store.LookupByPath("media/a.mov") == nil {
					return true
				}
				l.rc.mu.Lock()
				l.rc.lastReconnect = time.Now().Add(-2 * time.Minute)
				l.rc.lastDisconnect = l.rc.lastReconnect.Add(-time.Second)
				l.rc.mu.Unlock()
				if clock.waiting() > 0 {
					clock.pass(outageRest + time.Second)
				}
				return false
			})
		})
	}
}

// lateClock is the time of lateFolders in a test: it passes when told to, and
// then the folders that are due are read.
type lateClock struct {
	rc *RedisClient
	at time.Time
}

func newLateClock(rc *RedisClient) *lateClock {
	c := &lateClock{rc: rc, at: time.Now()}
	rc.lateFolders.mu.Lock()
	defer rc.lateFolders.mu.Unlock()
	rc.lateFolders.now = func() time.Time { return c.at }
	return c
}

func (c *lateClock) waiting() int {
	c.rc.lateFolders.mu.Lock()
	defer c.rc.lateFolders.mu.Unlock()
	return len(c.rc.lateFolders.due)
}

func (c *lateClock) pass(d time.Duration) {
	c.rc.lateFolders.mu.Lock()
	c.at = c.at.Add(d)
	c.rc.lateFolders.mu.Unlock()
	c.rc.readLateFolders()
}

// A deletion that the local mount does not confirm yet is asked once more, and
// not for ever.
func TestLateFolderIsReadABoundedNumberOfTimes(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
	clock := newLateClock(rc)
	read := 0
	again := requeueFunc(func(inode uint64) { read++; rc.readFolderLater(inode) })
	rc.connected = true
	rc.keyspaceRequeue.Store(&again)
	rc.readFolderLater(10)
	rc.readFolderLater(10)
	for range 25 {
		clock.pass(time.Minute)
	}
	if read != lateFolderTries {
		t.Errorf("the folder was read %d times, want %d", read, lateFolderTries)
	}
}

// Only the feed was cut: Redis answers, so this is no outage, and a deletion
// needs no minute. When Redis does not answer it is one.
func TestOnlyAnOutageCountsAsOne(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	s := l.srv.sessions()
	l.tree.del(10, "a.mov")
	l.srv.cut()
	l.wait("the next session", func() bool { return l.srv.sessions() > s && l.state() == keyspaceEnabled })
	if l.rc.RecentlyDegraded(time.Minute) {
		t.Error("a cut of the feed alone counts as an outage")
	}
	l.srv.set(func(s *feedServer) { s.down = true })
	l.srv.cut()
	l.wait("the outage is noted", func() bool { return !l.rc.Connected() })
}

// A server that does not answer the question about its setting is asked again
// soon. Only an answer sends the feed into its minute of rest.
func TestUnansweredSettingIsAskedAgainSoon(t *testing.T) {
	l := newFeedLab(t)
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := dead.Addr().String()
	_ = dead.Close()
	rc, err := NewRedisClientDeferred("redis://"+addr+"/0", openTestStore(t))
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Stop()
	rested := false
	rc.testBeforeConfigBackoff = func() { rested = true; rc.stopOnce.Do(func() { close(rc.stopCh) }) }
	start := time.Now()
	if rc.runKeyspaceSubscribe() || rested || time.Since(start) > 30*time.Second {
		t.Errorf("no answer: rested %v after %s", rested, time.Since(start))
	}
	// An answer that the setting is off does rest.
	t.Setenv("JM_KEYSPACE_AUTOCONFIG", "0")
	l.srv.set(func(s *feedServer) { s.flags = "" })
	l.rc.testBeforeConfigBackoff = func() { rested = true; l.rc.stopOnce.Do(func() { close(l.rc.stopCh) }) }
	l.rc.runKeyspaceSubscribe()
	if !rested {
		t.Error("an answer that the setting is off did not rest")
	}
}

// The second channel opens again after a cut. When the server sends no file
// events, what it missed needs a SCAN; otherwise the keyspace feed has it.
func TestEventChannelCut(t *testing.T) {
	for _, flags := range []string{"AKE", "Kghx"} {
		t.Run(flags, func(t *testing.T) {
			t.Setenv("JM_KEYSPACE_AUTOCONFIG", "0")
			l := newFeedLab(t)
			l.srv.set(func(s *feedServer) { s.flags = flags })
			l.start()
			l.wait("the channel", func() bool { return l.srv.get(func(s *feedServer) int { return s.chSubs }) == 1 })
			before := l.scans.Load()
			l.tree.put(10, "a.mov", feedChild{inode: 11, size: 400, mtime: 1700000070})
			l.srv.set(func(s *feedServer) {
				for c := range s.chans {
					_ = c.Close()
				}
			})
			l.wait("the channel again", func() bool { return l.srv.get(func(s *feedServer) int { return s.chSubs }) == 2 })
			if flags == "Kghx" {
				l.sees("media/a.mov", 400)
				return
			}
			time.Sleep(200 * time.Millisecond)
			if n := l.scans.Load() - before; n != 0 {
				t.Errorf("%d SCANs although the keyspace feed reports files", n)
			}
		})
	}
}

// The same for a burst of changed files.
func TestDroppedBurstOfFilesIsCaughtUp(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	var files []*Entry
	var inodes []uint64
	for i := 0; i <= attrBurstCeiling; i++ {
		inode := uint64(100000 + i)
		name := fmt.Sprintf("f%05d", i)
		e := MakeEntry("media/"+name, false, 1, time.Unix(1700000000, 0), inode)
		e.MtimeNsecKnown = true
		files, inodes = append(files, e), append(inodes, inode)
		l.tree.put(10, name, feedChild{inode: inode, size: 1})
	}
	if err := l.rc.store.BulkInsert(files, 500); err != nil {
		t.Fatal(err)
	}
	l.tree.put(10, "f00000", feedChild{inode: 100000, size: 2, mtime: 1700000080})
	generation, _, _ := l.rc.backendAdmission()
	if _, _, err := l.rc.reconcileFileAttrsOwned(inodes, generation); err != nil {
		t.Fatal(err)
	}
	l.sees("media/f00000", 2)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
}

// The local mount may still know a name that is gone from Redis. The row stays
// then, and the folder is read again.
func TestDeletionTheLocalMountDoesNotConfirmIsAskedAgain(t *testing.T) {
	l := newFeedLab(t)
	l.rc.SetPathConfig("/Volumes/x", t.TempDir())
	var known atomic.Bool
	known.Store(true)
	here, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	prev := setLstatFn(func(string) (os.FileInfo, error) {
		if known.Load() {
			return here, nil
		}
		return nil, os.ErrNotExist
	})
	defer setLstatFn(prev)
	clock := newLateClock(l.rc)
	l.start()
	l.tree.del(10, "a.mov")
	l.srv.event("d10")
	l.wait("the folder waits for a second look", func() bool { return clock.waiting() == 1 })
	if l.rc.store.LookupByPath("media/a.mov") == nil {
		t.Fatal("removed although the mount shows it")
	}
	known.Store(false)
	clock.pass(lateFolderDelay)
	l.wait("the deleted file is gone", func() bool { return l.rc.store.LookupByPath("media/a.mov") == nil })
}

// A SCAN that something overtook says nothing about the link.
func TestOutdatedScanIsNoOutage(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.onScan(func(int32) {
		if err := l.rc.recordBaselineDebt(); err != nil {
			t.Error(err)
		}
	})
	failures, backoff := 0, 30*time.Second
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	l.rc.doReconcile(&failures, &backoff, time.Minute, ticker)
	if failures != 0 || !l.rc.Connected() {
		t.Errorf("failures %d, connected %v", failures, l.rc.Connected())
	}
}

// A SCAN that is outdated half-way does not read the rest of the volume.
func TestOutdatedScanDoesNotReadOn(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
	batches := 0
	rc.testScanBatch = func(context.Context, string, string) ([]string, error) {
		batches++
		if batches == 1 {
			return []string{"7", "v2:1:1:1700000000:0:1:42:1:a.mov"}, rc.recordBaselineDebt()
		}
		return []string{"0"}, nil
	}
	if err := rc.SyncOnce(); !errors.Is(err, errScanOutdated) || batches != 1 {
		t.Fatalf("%v after %d batches, want errScanOutdated after 1", err, batches)
	}
}

// This Mac saves a file while a SCAN finds nothing new: one SCAN is enough.
func TestOwnSaveDuringAScanWithNoNewsNeedsNoSecondScan(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	before := l.scans.Load()
	l.onScan(func(int32) {
		own := MakeEntry("own.mov", false, 1, time.Unix(1700000000, 0), 21)
		own.LocalOnly = true // not sent yet, so the SCAN has nothing to write at all
		if err := l.rc.store.Insert(own); err != nil {
			t.Error(err)
		}
	})
	l.srv.cut()
	l.wait("trusted again", func() bool { return l.scans.Load() > before && l.state() == keyspaceEnabled })
	if n := l.scans.Load() - before; n != 1 {
		t.Errorf("%d SCANs, want 1", n)
	}
}

// On a busy volume a deletion is the only news of its folder.
func TestScanOnABusyVolumeFindsALoneDeletion(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "other", feedChild{inode: 20, dir: true})
	l.start()
	l.wait("the other folder", func() bool { return l.rc.store.LookupByPath("other") != nil })
	i := int64(0)
	l.onScan(func(int32) {
		i++
		l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
		if err := l.rc.reconcileDir(20); err != nil {
			t.Error(err)
		}
	})
	l.tree.del(10, "a.mov")
	l.srv.cut()
	l.wait("trusted again without the file", func() bool {
		return l.state() == keyspaceEnabled && l.rc.store.LookupByPath("media/a.mov") == nil
	})
	if n := l.scans.Load(); n != 2 {
		t.Errorf("%d SCANs with the first one, want 2", n)
	}
}
