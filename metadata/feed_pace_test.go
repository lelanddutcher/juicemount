package metadata

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
)

// ---- a save that is not sent yet ----

// The server's version of a file does not reach its row while a save of this
// Mac waits for its upload, whoever reads the list: a SCAN, the folder reads of
// a SCAN that was overtaken, or a plain folder event. When the save is over
// without a change on the server, the row takes the server's version.
func TestUnsentEditSurvivesEveryRead(t *testing.T) {
	for _, by := range []string{"scan", "overtaken scan", "folder event"} {
		t.Run(by, func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
			var pending atomic.Bool
			l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
			l.start()
			l.sees("media/edited.mov", 50)
			st := l.rc.store
			pending.Store(true)
			if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
				t.Fatal(err)
			}
			l.tree.put(10, "a.mov", feedChild{inode: 11, size: 300, mtime: 1700000060})
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 70, mtime: 1700000061})
			if by == "overtaken scan" {
				i := int64(0)
				l.onScan(func(int32) {
					i++
					l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
					if err := l.rc.reconcileDir(20); err != nil {
						t.Error(err)
					}
				})
			}
			before := l.scans.Load()
			if by == "folder event" {
				l.srv.event("d10")
			} else {
				l.srv.cut()
				l.wait("the catch-up", func() bool { return l.scans.Load() > before && l.state() == keyspaceEnabled })
			}
			l.sees("media/a.mov", 300)
			time.Sleep(100 * time.Millisecond)
			var reads atomic.Int32
			l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) { reads.Add(1); return l.tree.readDir(d) }
			time.Sleep(attrRetryBase + 500*time.Millisecond) // many looks, and time for a read
			if n := reads.Load(); n != 0 {
				t.Errorf("%d folder reads while the save waits", n)
			}
			if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 || e.Mtime.Unix() != 1700000101 {
				t.Fatalf("the edit that is not sent yet: %+v", e)
			}
			pending.Store(false) // given up, or sent to a file of another name: no event
			l.sees("media/edited.mov", 70)
		})
	}
}

// ---- many folders on a volume in use ----

// More folders differ than one SCAN reads, and somebody publishes a row during
// every SCAN. The list converges, and no folder is read twice.
func TestManyFoldersOnABusyVolumeConverge(t *testing.T) {
	for _, stubborn := range []bool{false, true} { // folders that differ for every SCAN
		t.Run(fmt.Sprintf("stubborn=%v", stubborn), func(t *testing.T) {
			const folders = lateFolderMax + 50
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			for i := range folders {
				l.tree.put(1, fmt.Sprintf("p%03d", i), feedChild{inode: uint64(1000 + i), dir: true})
				l.tree.put(uint64(1000+i), "clip.mov", feedChild{inode: uint64(5000 + i), size: 1})
			}
			var reads [folders]atomic.Int32
			l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
				if d >= 1000 && d < 1000+folders {
					reads[d-1000].Add(1)
				}
				return l.tree.readDir(d)
			}
			l.start()
			l.sees(fmt.Sprintf("p%03d/clip.mov", folders-1), 1)
			i := int64(0)
			l.onScan(func(int32) {
				i++
				l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
				if err := l.rc.reconcileDir(20); err != nil {
					t.Error(err)
				}
				l.rc.catchUp.mu.Lock()
				defer l.rc.catchUp.mu.Unlock()
				if l.rc.catchUp.wasted != 0 {
					t.Error("a SCAN that brought 200 folders up to date was in vain")
				}
				if l.rc.catchUp.resumes {
					t.Error("it counts as one that the link ended, so a far link's pace does not hold")
				}
			})
			for i := range folders {
				if stubborn { // a row in the SCAN that no folder read brings
					l.tree.put(uint64(1000+i), "odd.mov", feedChild{inode: uint64(7000 + i), size: 2})
				}
				l.tree.put(uint64(1000+i), "clip.mov", feedChild{inode: uint64(5000 + i), size: 2, mtime: 1700000500})
			}
			if stubborn {
				l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
					if d >= 1000 && d < 1000+folders {
						reads[d-1000].Add(1)
					}
					m, err := l.tree.readDir(d)
					delete(m, "odd.mov")
					return m, err
				}
			}
			for i := range reads {
				reads[i].Store(0)
			}
			before := l.scans.Load()
			l.srv.cut()
			l.wait("trusted again", func() bool { return l.scans.Load() > before && l.state() == keyspaceEnabled })
			if n := l.scans.Load() - before; n != 2 {
				t.Errorf("%d SCANs, want 2", n)
			}
			for i := range folders {
				if e := l.rc.store.LookupByPath(fmt.Sprintf("p%03d/clip.mov", i)); e == nil || e.Size != 2 {
					t.Fatalf("p%03d is not right: %+v", i, e)
				}
				if n := reads[i].Load(); n != 1 {
					t.Fatalf("p%03d was read %d times", i, n)
				}
			}
		})
	}
}

// What was read for one gap says nothing about the next one.
func TestSettledFoldersAreOfOneGap(t *testing.T) {
	var s settledFolders
	gap := scanBaselineToken{session: 1, debt: 1, backend: 1, publication: 1}
	s.of(gap)[10] = struct{}{}
	gap.publication, gap.events = 2, 2 // rows were written, events came: the same gap
	if len(s.of(gap)) != 1 {
		t.Error("forgotten within one gap")
	}
	for _, next := range []scanBaselineToken{
		{session: 2, debt: 1, backend: 1}, {session: 1, debt: 2, backend: 1}, {session: 1, debt: 1, backend: 2},
	} {
		s.of(gap)[10] = struct{}{}
		if len(s.of(next)) != 0 {
			t.Errorf("kept over a gap: %+v", next)
		}
	}
}

// A folder that was read for one gap is read again when a later SCAN finds that
// it differs and the feed said nothing (a server without file events, an event
// for a folder that the list did not know). The feed's session is the same.
func TestTrustEndsTheGap(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "other", feedChild{inode: 20, dir: true})
	l.start()
	i := int64(0)
	l.onScan(func(int32) { // somebody saves during every SCAN
		i++
		l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
		if err := l.rc.reconcileDir(20); err != nil {
			t.Error(err)
		}
	})
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 200, mtime: 1700000060})
	before := l.scans.Load()
	l.srv.cut()
	l.wait("trusted again", func() bool {
		return l.scans.Load() > before && l.state() == keyspaceEnabled && !l.rc.catchUpPending()
	})
	l.sees("media/a.mov", 200)
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 300, mtime: 1700000120}) // no event
	if err := l.rc.syncMetadata(); err != nil {
		t.Fatal(err)
	}
	if e := l.rc.store.LookupByPath("media/a.mov"); e == nil || e.Size != 300 {
		t.Errorf("the next SCAN left the folder out: %+v", e)
	}
}

// A folder counts as read for a gap only when its read succeeded.
func TestFolderWhoseReadFailedIsReadAgain(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "other", feedChild{inode: 20, dir: true})
	l.start()
	i := int64(0)
	l.onScan(func(int32) {
		i++
		l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
		if err := l.rc.reconcileDir(20); err != nil {
			t.Error(err)
		}
	})
	var failed atomic.Bool
	l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		if d == 10 && !failed.Swap(true) {
			return nil, errors.New("the link is gone")
		}
		return l.tree.readDir(d)
	}
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 200, mtime: 1700000060})
	l.srv.cut()
	l.wait("the first read failed", failed.Load)
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if e := l.rc.store.LookupByPath("media/a.mov"); e == nil || e.Size != 200 {
		t.Errorf("trusted without the folder: %+v", e)
	}
}

// ---- one pace for all SCANs ----

// A periodic SCAN that waited for its turn is dropped when the one before it
// made the list whole; not when a new gap came since, and not when nothing was
// read meanwhile.
func TestNoSecondScanAfterTheListIsWhole(t *testing.T) {
	for _, c := range []struct {
		name          string
		read, trusted bool
		want          int32
	}{
		{"read and trusted", true, true, 0},
		{"read, then a new gap", true, false, 1},
		{"trusted, nothing read", false, true, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newFeedLab(t)
			l.start()
			before := l.scans.Load()
			l.rc.syncMu.Lock() // a SCAN runs
			done := make(chan struct{})
			go func() {
				defer close(done)
				failures, backoff := 0, 30*time.Second
				ticker := time.NewTicker(time.Hour)
				defer ticker.Stop()
				l.rc.doReconcile(&failures, &backoff, time.Minute, ticker)
			}()
			time.Sleep(100 * time.Millisecond) // the next one queues
			if c.read {
				l.rc.scansDone.Add(1)
			}
			if !c.trusted {
				l.rc.setEngagement(keyspaceDegraded)
			}
			l.rc.syncMu.Unlock()
			<-done
			if n := l.scans.Load() - before; n != c.want {
				t.Errorf("%d SCANs, want %d", n, c.want)
			}
		})
	}
}

// The same for the catch-up's own SCAN.
func TestCatchUpDropsItsScanWhenTheListIsWhole(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	_, runs := FeedGapCounters()
	before := l.scans.Load()
	l.rc.syncMu.Lock() // a SCAN runs
	l.srv.cut()
	l.wait("the catch-up", func() bool { _, n := FeedGapCounters(); return n > runs })
	time.Sleep(100 * time.Millisecond) // it queues
	l.rc.scansDone.Add(1)
	l.rc.setEngagement(keyspaceEnabled)
	l.rc.syncMu.Unlock()
	l.wait("the catch-up's end", func() bool { return !l.rc.catchUpPending() })
	if n := l.scans.Load() - before; n != 0 {
		t.Errorf("%d SCANs of a list that is whole", n)
	}
}

// Who sees that the feed is not trusted also sees the gap (feedWillAsk).
func TestGapIsNotedBeforeTheStateShowsIt(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	gaps, _ := FeedGapCounters()
	l.rc.catchUp.mu.Lock() // noteFeedGap waits here
	l.srv.cut()
	l.wait("the cut", func() bool { n, _ := FeedGapCounters(); return n > gaps })
	time.Sleep(100 * time.Millisecond)
	state := l.state()
	l.rc.catchUp.mu.Unlock()
	if state != keyspaceEnabled {
		t.Errorf("%s before the gap is noted", state)
	}
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
}

// While a catch-up waits, neither the periodic SCAN nor a network change scans
// beside it.
func TestOnlyTheCatchUpScansWhileItWaits(t *testing.T) {
	t.Setenv("JM_RECONCILE_BACKSTOP_SEC", "1")
	l := newFeedLab(t)
	catchUpSpread = func() time.Duration { return 3 * time.Second } // not for the first session
	l.start()
	l.srv.cut()
	l.wait("the catch-up waits", l.rc.catchUpPending)
	before := l.scans.Load()
	for range 5 {
		l.rc.qualifiedFollowUp.Store(true)
		l.rc.TriggerSync()
		time.Sleep(400 * time.Millisecond)
	}
	if n := l.scans.Load() - before; n != 0 || !l.rc.catchUpPending() {
		t.Errorf("%d SCANs beside the one that waits", n)
	}
	l.wait("the catch-up", func() bool { return l.state() == keyspaceEnabled })
}

// The server is back before the feed is: the next session asks for the SCAN,
// so the network change starts none.
func TestNetworkChangeLeavesTheScanToTheNextSession(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.srv.set(func(s *feedServer) { s.mute = true })
	l.wait("the feed is given up", func() bool { return l.state() == keyspaceDegraded })
	before := l.scans.Load()
	l.rc.TriggerSync()
	time.Sleep(300 * time.Millisecond)
	if n := l.scans.Load() - before; n != 0 {
		t.Errorf("%d SCANs before the feed is back", n)
	}
	l.srv.set(func(s *feedServer) { s.mute = false })
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	if n := l.scans.Load() - before; n != 1 {
		t.Errorf("%d SCANs, want 1", n)
	}
}

// Every gap but no first session has the random wait, and it stays in its
// limits.
func TestCatchUpsOfATeamAreSpread(t *testing.T) {
	settleNetprofileLAN(t)
	const limit = 10 * time.Second
	var all []time.Duration
	for range 2001 {
		all = append(all, catchUpSpread())
	}
	slices.Sort(all)
	if all[0] < 0 || all[0] > limit/10 || all[2000] > limit || all[2000] < limit*9/10 ||
		all[1000] < limit*4/10 || all[1000] > limit*6/10 {
		t.Errorf("from %s, median %s, to %s", all[0], all[1000], all[2000])
	}
	old := catchUpSpread
	defer func() { catchUpSpread = old }()
	catchUpSpread = func() time.Duration { return time.Hour }
	rc := &RedisClient{stopCh: make(chan struct{})}
	rc.catchUp.running = true // nothing scans here
	rc.requestCatchUp("test")
	if !rc.catchUp.notBefore.IsZero() {
		t.Error("the first session waits")
	}
	rc.catchUp.wanted = false
	rc.promoteToScan("test")
	at := rc.catchUp.notBefore
	if wait := time.Until(at); wait < 59*time.Minute {
		t.Errorf("a burst waits %s", wait)
	}
	rc.requestCatchUp("test")
	if !rc.catchUp.notBefore.Equal(at) {
		t.Error("a second request moves the SCAN that waits")
	}
	if rc.catchUp.series {
		t.Error("one burst is a series")
	}
	rc.catchUp.resumes = true
	rc.promoteToScan("test")
	if !rc.catchUp.series {
		t.Error("two bursts in a row are no series")
	}
	if rc.catchUp.resumes {
		t.Error("a SCAN from before a gap goes on after it")
	}
}

// On a far link the first gap after the start of the app is caught up at once:
// the SCAN at the start does not count for the pace.
func TestFirstGapOnAFarLinkDoesNotWait(t *testing.T) {
	t.Setenv("JM_WAN_MODE", "1")
	l := newFeedLab(t)
	l.start()
	wait := func() time.Duration {
		l.rc.catchUp.mu.Lock()
		defer l.rc.catchUp.mu.Unlock()
		return l.rc.catchUp.waitLocked(time.Now(), onFarLink())
	}
	before := l.scans.Load()
	l.srv.cut()
	l.wait("the catch-up", func() bool {
		return l.scans.Load() == before+1 && l.state() == keyspaceEnabled && !l.rc.catchUpPending()
	})
	l.rc.catchUp.mu.Lock()
	if l.rc.catchUp.farEvery != catchUpSettle {
		t.Errorf("SCANs of this small volume are %s apart", l.rc.catchUp.farEvery)
	}
	l.rc.catchUp.farEvery = 0 // as if nobody knew what a SCAN costs here
	l.rc.catchUp.mu.Unlock()
	if d := wait(); d < 9*time.Minute || d > catchUpFarEvery {
		t.Errorf("the next one waits %s", d)
	}
}

// A SCAN that a new cut ends was in vain, also when no session is open at that
// moment; one that made the list whole was not.
func TestScanThatACutEndsIsInVain(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	wasted := func() int {
		l.rc.catchUp.mu.Lock()
		defer l.rc.catchUp.mu.Unlock()
		return l.rc.catchUp.wasted
	}
	first := l.scans.Load() + 1
	l.onScan(func(n int32) {
		if n == first {
			l.srv.cut()
			for l.rc.sessionOpenForTest() {
				time.Sleep(time.Millisecond)
			}
		}
	})
	l.srv.cut()
	l.wait("the SCAN that the second cut ends", func() bool { return wasted() == 1 })
	l.wait("trusted again", func() bool { return l.state() == keyspaceEnabled })
	l.wait("the count starts again", func() bool { return wasted() == 0 })
	if n := l.scans.Load(); n != first+1 {
		t.Errorf("%d SCANs, want 2", n-first+1)
	}
}

// A gap that comes right after the end of a SCAN does not make that one a SCAN
// in vain.
func TestGapRightAfterAScanDoesNotCountAgainstIt(t *testing.T) {
	t.Setenv("JM_RECONCILE_BACKSTOP_SEC", "3600") // no look at rc.mu for the rhythm
	l := newFeedLab(t)
	l.start()
	l.rc.noteFeedSession(time.Now().Add(-time.Minute)) // no wait for the link to hold
	first := l.scans.Load() + 1
	var once sync.Once
	l.rc.testBeforePruneLadderPersist = func() {
		done := l.rc.scansDone.Load()
		once.Do(func() {
			l.rc.mu.Lock() // the SCAN is counted, and cannot return before the gap
			go func() {
				for l.rc.scansDone.Load() == done {
					time.Sleep(time.Millisecond)
				}
				l.rc.promoteToScan("test")
				l.rc.mu.Unlock()
			}()
		})
	}
	start := time.Now()
	l.rc.promoteToScan("test")
	l.wait("two SCANs", func() bool { return l.scans.Load() == first+1 && l.state() == keyspaceEnabled })
	if took := time.Since(start); took > catchUpSettle*3/4 {
		t.Errorf("the second one waited %s", took)
	}
}

func (rc *RedisClient) sessionOpenForTest() bool {
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	return rc.sessionActive
}

// What an hour of trouble costs. The catch-up, the periodic SCAN and the
// session bookkeeping are the real ones; time is simulated. One SCAN is that of
// 300,000 files: 1,212 requests, 4.8 s near and 194 s on a far link.
func TestAnHourOfTroubleHasABoundedCost(t *testing.T) {
	type trouble struct {
		name    string
		far     bool
		every   time.Duration // 0: once
		burst   bool
		maxRead float64 // whole SCANs' worth of requests
		trusted bool    // at the end of the hour
	}
	hour := func(name string, batches int, office bool, cases []trouble) {
		t.Run(name, func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) { hourOfTrouble(t, batches, office, c.far, c.every, c.burst, c.maxRead, c.trusted) })
			}
		})
	}
	all := []trouble{
		{"one cut, near", false, 0, false, 1, true},
		{"one cut, far", true, 0, false, 1, true},
		{"a cut a minute, near", false, time.Minute, false, 60, true},
		{"a cut a minute, far", true, time.Minute, false, 2.5, false},
		{"a cut every 10 s, near", false, 10 * time.Second, false, 60, false},
		{"a cut every 10 s, far", true, 10 * time.Second, false, 1, false},
		{"a burst a minute, near", false, time.Minute, true, 60, true},
		{"a burst a minute, far", true, time.Minute, true, 2.5, false},
	}
	hour("300,000 files", 1212, false, all)
	// The Mac was at the office when its last SCAN ran.
	hour("300,000 files, started at the office", 1212, true, []trouble{all[3], all[5], all[7]})
	// Small volumes on a far link have more SCANs, and each is small. A file is
	// 83 bytes, so these limits are 12 MB (farPace).
	hour("10,000 files", 41, false, []trouble{
		{"a cut a minute, far", true, time.Minute, false, 14.5, false},
		{"a cut every 10 s, far", true, 10 * time.Second, false, 14.5, false},
		{"a burst a minute, far", true, time.Minute, true, 14.5, false},
	})
	hour("1,000 files", 4, false, []trouble{
		{"a cut a minute, far", true, time.Minute, false, 145, true},
		{"a cut every 10 s, far", true, 10 * time.Second, false, 145, true},
		{"a burst a minute, far", true, time.Minute, true, 145, true},
	})
}

func hourOfTrouble(t *testing.T, batches int, office, far bool, every time.Duration, burst bool, maxRead float64, trusted bool) {
	settleNetprofileLAN(t)
	batch := 4 * time.Millisecond
	if far && !office {
		t.Setenv("JM_WAN_MODE", "1")
		batch = 160 * time.Millisecond
	}
	synctest.Test(t, func(t *testing.T) {
		store := openTestStore(t)
		rc := &RedisClient{store: store, stopCh: make(chan struct{}), syncNowCh: make(chan struct{}, 1), backstopChangedCh: make(chan struct{}, 1)}
		var read, whole atomic.Int64
		rc.testScanBatch = func(_ context.Context, cursor, _ string) ([]string, error) {
			time.Sleep(batch)
			read.Add(1)
			n, _ := strconv.Atoi(cursor)
			if n++; n == batches {
				whole.Add(1)
				return []string{"0"}, nil
			}
			return []string{strconv.Itoa(n)}, nil
		}
		if office { // and then the laptop goes home
			if err := rc.SyncOnce(); err != nil {
				t.Fatal(err)
			}
			read.Store(0)
			whole.Store(0)
			t.Setenv("JM_WAN_MODE", "1")
			batch = 160 * time.Millisecond
		}
		rc.lastSyncDuration = time.Duration(batches) * batch
		rc.setEngagement(keyspaceEnabled)
		open := func() uint64 {
			s, err := rc.openPushSession()
			if err != nil {
				t.Fatal(err)
			}
			rc.noteFeedSession(time.Now())
			return s
		}
		session := open()
		rc.background.Add(1)
		go func() { defer rc.background.Done(); rc.reconcileLoop() }()
		trouble := func() {
			if burst {
				rc.promoteToScan("a burst")
				return
			}
			rc.closePushSession(session, false)
			rc.setEngagement(keyspaceDegraded)
			rc.noteFeedGap(time.Now())
			time.Sleep(feedRetryPause)
			session = open()
			rc.requestCatchUp("new session")
		}
		start := time.Now()
		for trouble(); every > 0 && time.Since(start) < time.Hour-every; trouble() {
			time.Sleep(every - time.Since(start)%every)
		}
		time.Sleep(time.Hour - time.Since(start))
		scans := float64(read.Load()) / float64(batches)
		isTrusted := keyspaceEngagement(rc.engaged.Load()) == keyspaceEnabled
		t.Logf("COST %-24s %5.1f SCANs of requests, %2d whole, %3.0f %% of the time, trusted %v",
			path.Base(t.Name()), scans, whole.Load(), 100*float64(read.Load())*batch.Seconds()/3600, isTrusted)
		if scans > maxRead {
			t.Errorf("%.1f SCANs in the hour, want at most %.1f", scans, maxRead)
		}
		if trusted && whole.Load() == 0 {
			t.Error("no SCAN ended")
		}
		time.Sleep(20 * time.Minute) // and then the trouble is over
		if keyspaceEngagement(rc.engaged.Load()) != keyspaceEnabled {
			t.Error("not trusted 20 minutes after the last one")
		}
		close(rc.stopCh)
		rc.background.Wait()
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
}

// ---- what a person looks at ----

func TestListedFoldersKeepsTheLatest(t *testing.T) {
	var l listedFolders
	now := time.Unix(1700000000, 0)
	for i := range listedMax + 5 {
		l.note(fmt.Sprintf("f%02d", i), now.Add(time.Duration(i)*time.Second))
	}
	l.note("f10", now.Add(time.Minute))
	got := l.since(now)
	if len(got) != listedMax || got[0] != "f10" || got[1] != "f24" || slices.Contains(got, "f04") || !slices.Contains(got, "f05") {
		t.Errorf("%v", got)
	}
	if got := l.since(now.Add(30 * time.Second)); len(got) != 1 {
		t.Errorf("lately: %v", got)
	}
}

// The folder that somebody listed lately is right long before the SCAN runs,
// after a cut and after a dropped burst; and not more
// than listedLooks times in a row.
func TestListedFolderDoesNotWaitForTheScan(t *testing.T) {
	for _, by := range []string{"cut", "burst"} {
		t.Run(by, func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			catchUpSpread = func() time.Duration { return time.Hour } // not for the first session
			l.start()
			if _, err := l.rc.store.ListChildrenForReadDir("media"); err != nil {
				t.Fatal(err)
			}
			before := l.scans.Load()
			l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7})
			l.tree.put(20, "unseen.mov", feedChild{inode: 23, size: 7})
			if by == "cut" {
				l.srv.cut()
			} else {
				l.rc.promoteToScan("test")
			}
			l.sees("media/new.mov", 7)
			if l.scans.Load() != before || l.state() != keyspaceDegraded || l.rc.store.LookupByPath("other/unseen.mov") != nil {
				t.Errorf("scans %d, state %s", l.scans.Load()-before, l.state())
			}
			l.tree.put(10, "newer.mov", feedChild{inode: 14, size: 7})
			l.rc.readListedFolders()
			l.sees("media/newer.mov", 7)
			l.rc.readListedFolders()
			l.tree.put(10, "newest.mov", feedChild{inode: 15, size: 7})
			time.Sleep(time.Second) // the third look is over
			l.rc.store.Delete("media/newest.mov")
			l.rc.readListedFolders()
			time.Sleep(time.Second)
			if l.rc.store.LookupByPath("media/newest.mov") != nil {
				t.Errorf("read %d times in a row", listedLooks+1)
			}
		})
	}
}

// A gap that finds the looks used up gets its own look when the next one is
// paid back, once, and only while the feed is not trusted.
func TestSecondGapInAMinuteGetsItsLook(t *testing.T) {
	for _, trusted := range []bool{false, true} {
		t.Run(fmt.Sprintf("trusted=%v", trusted), func(t *testing.T) {
			l := newFeedLab(t)
			catchUpSpread = func() time.Duration { return time.Hour }
			testFeedSilence = time.Minute // a busy computer must not cut the feed: a cut is a gap
			l.start()
			if _, err := l.rc.store.ListChildrenForReadDir("media"); err != nil {
				t.Fatal(err)
			}
			var reads atomic.Int32
			l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) { reads.Add(1); return l.tree.readDir(d) }
			l.rc.catchUp.mu.Lock()
			l.rc.catchUp.looksPaid = wallClock(time.Now().Add(2*time.Second + (listedLooks-1)*catchUpRepeat))
			l.rc.catchUp.mu.Unlock()
			l.tree.put(10, "second.mov", feedChild{inode: 13, size: 7})
			if trusted {
				l.rc.readListedFolders()
			} else {
				l.rc.promoteToScan("one")
				l.rc.promoteToScan("two")
			}
			time.Sleep(time.Second)
			if n := reads.Load(); n != 0 {
				t.Errorf("%d reads before the minute is over", n)
			}
			time.Sleep(3 * time.Second)
			want := int32(1)
			if trusted {
				want = 0
			} else {
				l.sees("media/second.mov", 7)
			}
			if n := reads.Load(); n != want {
				t.Errorf("%d reads after the minute, want %d", n, want)
			}
		})
	}
}

// However many gaps come, listedLooks looks run at once and then one a minute.
func TestManyGapsGetFewLooks(t *testing.T) {
	settleNetprofileLAN(t)
	synctest.Test(t, func(t *testing.T) {
		rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
		if _, err := rc.openPushSession(); err != nil {
			t.Fatal(err)
		}
		rc.setEngagement(keyspaceDegraded)
		var looks atomic.Int32
		look := requeueFunc(func(uint64) { looks.Add(1) })
		rc.keyspaceRequeue.Store(&look)
		rc.store.listed.note("", time.Now()) // the volume's top folder
		for range 8 {
			rc.readListedFolders()
			time.Sleep(time.Second)
		}
		if n := looks.Load(); n != listedLooks {
			t.Errorf("%d looks at once, want %d", n, listedLooks)
		}
		time.Sleep(20 * time.Minute)
		if n := looks.Load(); n != listedLooks+1 {
			t.Errorf("%d looks, want %d: one more after the minute", n, listedLooks+1)
		}
		looks.Store(0)
		for range 360 { // an hour of cuts, one every 10 s
			rc.store.listed.note("", time.Now())
			rc.readListedFolders()
			time.Sleep(10 * time.Second)
		}
		if n := looks.Load(); n < 55 || n > 60+listedLooks {
			t.Errorf("%d looks in an hour of cuts", n)
		}
		close(rc.stopCh)
		rc.background.Wait()
		if err := rc.store.Close(); err != nil {
			t.Error(err)
		}
	})
}

// The four times that waits of minutes are measured from are times of the day.
// (Go leaves its own clock's reading out inside a synctest bubble, so this
// needs a real run.)
func TestPaceTimesAreTimesOfDay(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	if _, err := l.rc.store.ListChildrenForReadDir("media"); err != nil {
		t.Fatal(err)
	}
	before := l.scans.Load()
	l.srv.cut()
	l.wait("the catch-up", func() bool { return l.scans.Load() > before && l.state() == keyspaceEnabled && !l.rc.catchUpPending() })
	c := &l.rc.catchUp
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, at := range map[string]time.Time{"gap": c.lastGap, "start": c.lastStart, "end": c.lastEnd, "look": c.looksPaid} {
		if at.IsZero() || at != at.Round(0) {
			t.Errorf("%s is measured with the clock that stands still in sleep: %v", name, at)
		}
	}
}

// Minutes are minutes of the day, not minutes awake: Go's own clock and its
// timers stand still while a Mac sleeps.
func TestPaceCountsSleep(t *testing.T) {
	settleNetprofileLAN(t)
	t.Setenv("JM_WAN_MODE", "1")
	synctest.Test(t, func(t *testing.T) {
		rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), syncNowCh: make(chan struct{}, 1), backstopChangedCh: make(chan struct{}, 1)}
		var scans atomic.Int32
		rc.testScanBatch = func(context.Context, string, string) ([]string, error) {
			scans.Add(1)
			return []string{"0"}, nil
		}
		session, err := rc.openPushSession()
		if err != nil {
			t.Fatal(err)
		}
		cut := func() {
			rc.closePushSession(session, false)
			rc.setEngagement(keyspaceDegraded)
			rc.noteFeedGap(time.Now())
			if session, err = rc.openPushSession(); err != nil {
				t.Fatal(err)
			}
			rc.noteFeedSession(time.Now())
			rc.requestCatchUp("test")
		}
		cut()
		time.Sleep(2 * time.Minute)
		c := &rc.catchUp
		c.mu.Lock()
		c.farEvery = catchUpFarEvery // a large volume
		c.mu.Unlock()
		cut()
		time.Sleep(time.Minute)
		if n := scans.Load(); n != 1 {
			t.Fatalf("%d SCANs, want 1: a far link has one in ten minutes", n)
		}
		// The Mac slept for a night: the time of day moved, the timer did not.
		c.mu.Lock()
		c.lastStart, c.lastEnd = c.lastStart.Add(-8*time.Hour), c.lastEnd.Add(-8*time.Hour)
		c.mu.Unlock()
		time.Sleep(31 * time.Second)
		if n := scans.Load(); n != 2 {
			t.Errorf("%d SCANs half a minute after the night, want 2", n)
		}
		close(rc.stopCh)
		rc.background.Wait()
		if err := rc.store.Close(); err != nil {
			t.Error(err)
		}
	})
}

// ---- readFeed ----

// A process that stood still did not hear the server for longer than the
// silence limit. That is no cut. A child process reads the feed here, and is stopped for longer
// than the silence limit.
func TestProcessThatStoodStillKeepsItsFeed(t *testing.T) {
	const limit = 2 * time.Second
	if addr := os.Getenv("JM_TEST_FEED_CHILD"); addr != "" {
		testFeedSilence, testFeedPing = limit, 300*time.Millisecond
		ctx := context.Background()
		rdb := redis.NewClient(&redis.Options{Addr: addr})
		sub := rdb.PSubscribe(ctx, "__keyspace@0__:d*")
		if _, err := sub.ReceiveTimeout(ctx, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		fmt.Println("CHILD open")
		err := readFeed(ctx, sub, 0, func(m *redis.Message) bool {
			fmt.Println("CHILD event")
			return !strings.HasSuffix(m.Channel, "d2")
		}, nil)
		fmt.Println("CHILD end", err)
		return
	}
	s := newFeedServer(t)
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "JM_TEST_FEED_CHILD="+s.ln.Addr().String())
	var out lockedBuffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	wait := func(what string) {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); !strings.Contains(out.String(), what); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("no %q from the child: %s", what, out.String())
			}
		}
	}
	wait("CHILD open")
	// Nothing waits in the socket either: only the time says that the process
	// stood still.
	s.set(func(s *feedServer) { s.mute = true })
	if err := cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(limit + time.Second)
	if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // the read has ended by now
	s.set(func(s *feedServer) { s.mute = false })
	s.event("d1")
	wait("CHILD event")
	s.event("d2")
	wait("CHILD end")
	if !strings.Contains(out.String(), "CHILD end <nil>") {
		t.Errorf("the feed ended: %s", out.String())
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// Stopping ends a read that waits, long before the silence limit.
func TestStopEndsAFeedReadThatWaits(t *testing.T) {
	s := newFeedServer(t)
	old := testFeedSilence
	testFeedSilence = time.Minute
	defer func() { testFeedSilence = old }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rdb := redis.NewClient(&redis.Options{Addr: s.ln.Addr().String()})
	defer rdb.Close()
	sub := rdb.PSubscribe(ctx, "__keyspace@0__:d*")
	if _, err := sub.ReceiveTimeout(ctx, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- readFeed(ctx, sub, 0, func(*redis.Message) bool { return true }, nil) }()
	s.set(func(s *feedServer) { s.mute = true }) // no answer to a ping ends it either
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the read goes on")
	}
}

func TestFarLinkHasTheLongerSilenceLimit(t *testing.T) {
	settleNetprofileLAN(t)
	old := testFeedSilence
	testFeedSilence = 0
	defer func() { testFeedSilence = old }()
	if got := feedSilenceLimit(); got != 8*time.Second {
		t.Errorf("near: %s", got)
	}
	t.Setenv("JM_WAN_MODE", "1")
	if got := feedSilenceLimit(); got != 30*time.Second {
		t.Errorf("far: %s", got)
	}
}

// ---- when the feed may be trusted ----

// A folder with attributes that could not be read yet waits for a retry. The
// feed is not trusted until then.
func TestNoTrustWhileAttributesWaitForARetry(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.rc.setEngagement(keyspaceDegraded)
	l.rc.attrRetryMu.Lock()
	l.rc.attrRetries = map[uint64]*attrRetryState{10: {}}
	l.rc.attrRetryMu.Unlock()
	inRedis := map[string]struct{}{"media": {}, "media/a.mov": {}}
	if err := l.rc.settleByFolders(l.rc.scanToken(), nil, inRedis); !errors.Is(err, errScanOutdated) || l.state() == keyspaceEnabled {
		t.Errorf("with a retry open: %v, %s", err, l.state())
	}
	l.rc.attrRetryMu.Lock()
	l.rc.attrRetries = nil
	l.rc.attrRetryMu.Unlock()
	if err := l.rc.settleByFolders(l.rc.scanToken(), nil, inRedis); err != nil || l.state() != keyspaceEnabled {
		t.Errorf("without: %v, %s", err, l.state())
	}
}

// An overtaken SCAN that could not read every file's attributes does not know
// which folders differ, so it certifies nothing. A row can overtake it while it
// reads, and right before it writes its own.
func TestOvertakenScanWithUnreadAttributesCertifiesNothing(t *testing.T) {
	for _, when := range []string{"while it reads", "before it writes"} {
		t.Run(when, func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			l.start()
			l.rc.setEngagement(keyspaceDegraded)
			overtake := func() {
				l.tree.put(20, "busy.mov", feedChild{inode: 22, size: 1})
				if err := l.rc.reconcileDir(20); err != nil {
					t.Error(err)
				}
			}
			l.rc.testScanBatch = func(context.Context, string, string) ([]string, error) {
				if when == "while it reads" {
					overtake()
				}
				return append(l.tree.rows(), "v2:1:0:0:0:0:99:10:unread.mov"), nil
			}
			if when != "while it reads" {
				l.rc.testAfterScanTokenCheck = overtake
			}
			l.tree.put(10, "a.mov", feedChild{inode: 11, size: 300, mtime: 1700000060}) // there is something to write
			if err := l.rc.SyncOnce(); !errors.Is(err, errIncompleteInodeAttrs) {
				t.Errorf("%v, want errIncompleteInodeAttrs", err)
			}
			if l.state() == keyspaceEnabled {
				t.Error("trusted")
			}
		})
	}
}

// ---- which folders an overtaken SCAN reads ----

func TestFoldersThatDoNotDiffer(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	st := l.rc.store
	for _, e := range []*Entry{
		MakeEntry("lost", true, 0, time.Unix(1700000000, 0), 40),
		MakeEntry("lost/sub", true, 0, time.Unix(1700000000, 0), 41),
		MakeEntry("lost/sub/f.mov", false, 1, time.Unix(1700000000, 0), 42),
		MakeEntry("media/._a.mov", false, 1, time.Unix(1700000000, 0), 43),
	} {
		if err := st.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := st.AllPaths()
	if err != nil {
		t.Fatal(err)
	}
	inRedis := map[string]struct{}{"media": {}, "media/a.mov": {}}
	got := l.rc.foldersOfAbsentRows(rows, inRedis, nil)
	if _, top := got["."]; !top || len(got) != 1 {
		t.Errorf("a lost tree and a \"._\" file: folders %v, want only the one above the tree", got)
	}
	// A folder whose own date moved.
	var reads atomic.Int32
	l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) { reads.Add(1); return l.tree.readDir(d) }
	for p := range rows {
		inRedis[p] = struct{}{}
	}
	before := l.rc.LastSyncTime()
	moved := MakeEntry("media", true, 0, time.Unix(1700009999, 0), 10)
	if err := l.rc.settleByFolders(l.rc.scanToken(), []*Entry{moved}, inRedis); err != nil || reads.Load() != 0 {
		t.Errorf("a folder's own date: %d folder reads, %v", reads.Load(), err)
	}
	if !l.rc.LastSyncTime().After(before) {
		t.Error("the time of the last SCAN did not move")
	}
}

// ---- deletions that had to wait ----

// The last try waits longer; a folder that nobody asked for in half an hour
// has all its tries again.
func TestLateFolderTries(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	clock := newLateClock(rc)
	read := 0
	again := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&again)
	for try, rounds := range []int{1, 1, lateFolderRounds} {
		rc.readFolderLater(10)
		clock.pass(time.Duration(rounds)*lateFolderDelay - time.Second)
		if read != try {
			t.Fatalf("try %d: read too early", try+1)
		}
		clock.pass(time.Second)
		if read != try+1 {
			t.Fatalf("try %d: not read after %d delays", try+1, rounds)
		}
	}
	rc.readFolderLater(10)
	if clock.waiting() != 0 {
		t.Error("a fourth try")
	}
	clock.pass(lateFolderForget + time.Second)
	rc.readFolderLater(10)
	if clock.waiting() != 1 {
		t.Fatal("the tries never start again")
	}
	clock.pass(lateFolderDelay)
	if read != 4 {
		t.Errorf("read %d times", read)
	}
}

func TestManyLateFoldersGetOneScan(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	clock := newLateClock(rc)
	rc.catchUp.running = true // nothing scans here
	read := 0
	again := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&again)
	for i := range lateFolderMax + 1 {
		rc.readFolderLater(uint64(100 + i))
	}
	clock.pass(lateFolderDelay)
	if read != 0 || !rc.catchUp.wanted {
		t.Errorf("%d single reads, a SCAN wanted: %v", read, rc.catchUp.wanted)
	}
}

// ---- sessions ----

// Without a session a SCAN can certify nothing, so none runs.
func TestNoCatchUpWithoutASession(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
	scans := 0
	rc.testScanBatch = func(context.Context, string, string) ([]string, error) { scans++; return []string{"0"}, nil }
	rc.requestCatchUp("test")
	rc.background.Wait()
	if scans != 0 || rc.catchUpPending() {
		t.Errorf("%d SCANs, pending %v", scans, rc.catchUpPending())
	}
}

// The first subscription of the event channel missed nothing.
func TestFirstEventChannelAsksForNoScan(t *testing.T) {
	l := newFeedLab(t)
	l.rc.noAttrFeed.Store(true)
	before := l.rc.scanToken().debt
	done := make(chan struct{})
	go func() { defer close(done); l.rc.runSubscribe() }()
	<-l.rc.subscribeReady
	time.Sleep(100 * time.Millisecond)
	if l.rc.scanToken().debt != before || l.rc.catchUpPending() {
		t.Error("the first subscription counts as a gap")
	}
	l.srv.cut()
	<-done
}

// A server that is not the right one any more counts as an outage, although it
// answers.
func TestUnqualifiedServerCountsAsAnOutage(t *testing.T) {
	l := newFeedLab(t)
	l.rc.SetBackendQualified(true)
	l.start()
	if !l.rc.Connected() {
		t.Fatal("not connected")
	}
	l.rc.SetBackendQualified(false)
	l.wait("the outage is noted", func() bool { return !l.rc.Connected() })
}
