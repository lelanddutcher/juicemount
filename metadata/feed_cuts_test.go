package metadata

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// cutLab is a Mac that loses its whole link again and again in one run, as a
// laptop does in a day. It runs in simulated time with the product's own waits.
// The steps of a cut are those of keyspaceLoop and of the app's network owner.
type cutLab struct {
	t       *testing.T
	tree    *feedTree
	rc      *RedisClient
	co      *inodeCoalescer
	session uint64

	mu    sync.Mutex
	mount map[string]time.Time // names the local mount remembers, and until when
	scans int
	reads int
	seen  map[string]macList // what macOS holds of each folder

	unlisted bool // the app does not learn that the folders are looked at
}

// macList is a folder's list as macOS keeps it: it lists again only when the
// folder's date has moved.
type macList struct {
	at    time.Time
	names map[string]bool
}

// shows reports whether an ls on the Mac shows the name.
func (l *cutLab) shows(p string) bool {
	dir := parentKeyOf(p)
	date := time.Unix(1, 0) // nfs rootFileInfo: the top folder has no date of its own
	if e := l.rc.store.LookupByPath(dir); e != nil {
		date = e.Mtime
	}
	date = l.rc.store.DirectoryVisibilityMtime(dir, date)
	c, ok := l.seen[dir]
	if !ok || !c.at.Equal(date) {
		list := l.rc.store.ListChildrenForReadDir
		if l.unlisted {
			list = l.rc.store.ListChildren
		}
		rows, err := list(dir)
		if err != nil {
			l.t.Fatal(err)
		}
		c = macList{date, map[string]bool{}}
		for _, e := range rows {
			c.names[e.Name] = true
		}
		l.seen[dir] = c
	}
	return c.names[path.Base(p)]
}

const cutLabRoot = "/lab-mount"

type anyFile struct{ fs.FileInfo }

// Its server answers at once: a hook that sleeps under a lock would stop the
// simulated clock. What a slow link costs is measured in test/feed-lab.
func newCutLab(t *testing.T) *cutLab {
	l := &cutLab{t: t, tree: &feedTree{dirs: map[uint64]map[string]feedChild{}}, mount: map[string]time.Time{}, seen: map[string]macList{}}
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), syncNowCh: make(chan struct{}, 1),
		backstopChangedCh: make(chan struct{}, 1), fuseRoot: cutLabRoot, mountPoint: "/Volumes/lab", pruneAbsent: map[string]int{}}
	rc.connected = true
	rc.testScanBatch = func(context.Context, string, string) ([]string, error) {
		l.mu.Lock()
		l.scans++
		l.mu.Unlock()
		return l.tree.rows(), nil
	}
	rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		l.mu.Lock()
		l.reads++
		l.mu.Unlock()
		return l.tree.readDir(d)
	}
	rc.testReadAttrs = l.tree.readAttrs
	l.rc = rc
	return l
}

// lstat is the local mount: it remembers a name that it has shown for 60 s
// (health/fuse.go metaCacheTTLs), also when the name is gone on the server.
func (l *cutLab) lstat(p string) (os.FileInfo, error) {
	name := strings.TrimPrefix(p, cutLabRoot+"/")
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Now().Before(l.mount[name]) {
		return anyFile{}, nil
	}
	if !l.tree.has(name) {
		return nil, os.ErrNotExist
	}
	l.mount[name] = time.Now().Add(time.Minute)
	return anyFile{}, nil
}

func (tr *feedTree) has(name string) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	dir := uint64(1)
	parts := strings.Split(name, "/")
	for i, part := range parts {
		c, ok := tr.dirs[dir][part]
		if !ok || i < len(parts)-1 && !c.dir {
			return false
		}
		dir = c.inode
	}
	return true
}

func (l *cutLab) up() {
	l.rc.SetBackendQualified(true)
	l.rc.markKeyspaceConnected()
	l.co = newInodeCoalescer(l.rc)
	requeue := requeueFunc(l.co.add)
	l.rc.keyspaceRequeue.Store(&requeue)
	l.rc.resumeOwnedDeferrals()
	s, err := l.rc.openPushSession()
	if err != nil {
		l.t.Fatal(err)
	}
	l.session = s
	l.rc.noteFeedSession(time.Now())
	l.rc.requestCatchUp("new session")
	l.rc.readListedFolders()
}

func (l *cutLab) down() {
	l.rc.SetBackendQualified(false)
	l.rc.closePushSession(l.session, false)
	l.rc.keyspaceRequeue.Store(nil)
	l.co.stop()
	l.rc.noteFeedGap(time.Now())
	l.rc.setEngagement(keyspaceDegraded)
	l.rc.markKeyspaceDisconnected()
}

func (l *cutLab) end() {
	close(l.rc.stopCh)
	l.co.stop()
	l.rc.background.Wait()
	l.rc.lateFolders.mu.Lock()
	if l.rc.lateFolders.timer != nil {
		l.rc.lateFolders.timer.Stop()
	}
	l.rc.lateFolders.mu.Unlock()
	synctest.Wait()
	if err := l.rc.store.Close(); err != nil {
		l.t.Error(err)
	}
}

// TestDeletionsAfterEveryCut: a teammate changes the top folder and nine others
// in every one of 20 cuts, and an ls on this Mac is right in time after each.
func TestDeletionsAfterEveryCut(t *testing.T) {
	for _, c := range []struct {
		name    string
		far     bool
		trash   bool          // the volume keeps deleted files, so a deletion can be proven
		looked  bool          // this Mac had the folders open and asked about the names
		second  time.Duration // a cut before this one, this long ago
		deleted time.Duration // the limit for deleted names
	}{
		{name: "near", trash: true, looked: true, deleted: 63 * time.Second},
		{name: "far", far: true, trash: true, looked: true, deleted: 63 * time.Second},
		{name: "near, not looked at", trash: true, deleted: 30 * time.Second},
		{name: "far, not looked at", far: true, trash: true, deleted: 30 * time.Second},
		{name: "near, no trash", looked: true, deleted: 63 * time.Second},
		{name: "far, no trash", far: true, looked: true, deleted: 63 * time.Second},
		{name: "near, second cut", trash: true, looked: true, second: 20 * time.Second, deleted: 63 * time.Second},
		{name: "far, second cut", far: true, trash: true, looked: true, second: 20 * time.Second, deleted: 63 * time.Second},
		{name: "near, second cut, no trash", looked: true, second: 20 * time.Second, deleted: 63 * time.Second},
		{name: "near, second cut, not looked at", trash: true, second: 20 * time.Second, deleted: 30 * time.Second},
		{name: "far, second cut, not looked at", far: true, trash: true, second: 20 * time.Second, deleted: 30 * time.Second},
		{name: "far, not looked at, no trash", far: true, deleted: 63 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			settleNetprofileLAN(t)
			if c.far {
				driveNetprofileHighLatency(t)
			}
			synctest.Test(t, func(t *testing.T) {
				l := newCutLab(t)
				l.unlisted = !c.looked
				defer setLstatFn(setLstatFn(l.lstat))
				unsent := "shot0/unsent.mov"
				l.rc.SetSpoolGuard(func(p string) bool { return p == unsent })
				folders := map[string]uint64{"": 1}
				for i := range 9 {
					inode := uint64(100 + i)
					folders[fmt.Sprintf("shot%d/", i)] = inode
					l.tree.put(1, fmt.Sprintf("shot%d", i), feedChild{inode: inode, dir: true})
				}
				const every = 3 * time.Minute
				rounds := 20
				if raceEnabled {
					rounds = 6 // a try budget of 3 would be used up
				}
				next := uint64(1000)
				for _, inode := range folders {
					l.tree.put(inode, "stays.mov", feedChild{inode: inode + 500, size: 1})
					for r := range rounds {
						l.tree.put(inode, fmt.Sprintf("old%d.mov", r), feedChild{inode: next + 1, size: 5})
						l.tree.put(inode, fmt.Sprintf("olddir%d", r), feedChild{inode: next + 2, dir: true})
						l.tree.put(next+2, "in.mov", feedChild{inode: next + 3, size: 5})
						next += 3
					}
				}
				l.up()
				time.Sleep(time.Minute)
				if err := l.rc.store.Insert(MakeEntry(unsent, false, 9, time.Now(), 1<<40)); err != nil {
					t.Fatal(err)
				}
				remove := l.tree.del
				if c.trash {
					remove = l.tree.trash
				}
				var news, gone []time.Duration
				for r := range rounds {
					if c.looked { // Finder shows the folders and asks about each name
						for prefix := range folders {
							l.shows(prefix + "x")
							_, _ = l.lstat(cutLabRoot + "/" + prefix + fmt.Sprintf("old%d.mov", r))
							_, _ = l.lstat(cutLabRoot + "/" + prefix + fmt.Sprintf("olddir%d", r))
						}
					}
					if c.second > 0 {
						l.down()
						time.Sleep(5 * time.Second)
						l.up()
						time.Sleep(c.second)
					}
					l.down()
					time.Sleep(2 * time.Second)
					for _, inode := range folders {
						next++
						l.tree.put(inode, fmt.Sprintf("new%d.mov", r), feedChild{inode: next, size: 7})
						remove(inode, fmt.Sprintf("old%d.mov", r))
						remove(inode, fmt.Sprintf("olddir%d", r))
					}
					time.Sleep(3 * time.Second)
					back := time.Now()
					l.up()
					came, went := time.Duration(-1), time.Duration(-1)
					for time.Since(back) < every {
						if came < 0 || went < 0 {
							time.Sleep(100 * time.Millisecond)
						} else {
							time.Sleep(2 * time.Second) // nothing may leave the list later either
						}
						allNew, allGone := true, true
						for prefix := range folders {
							allNew = allNew && l.shows(prefix+fmt.Sprintf("new%d.mov", r))
							allGone = allGone && !l.shows(prefix+fmt.Sprintf("old%d.mov", r)) && !l.shows(prefix+fmt.Sprintf("olddir%d", r))
							if !l.shows(prefix + "stays.mov") {
								t.Fatalf("cut %d: %sstays.mov left the list", r+1, prefix)
							}
						}
						if l.rc.store.LookupByPath(unsent) == nil {
							t.Fatalf("cut %d: a file with an unsent save left the list", r+1)
						}
						if allNew && came < 0 {
							came = time.Since(back)
						}
						if allGone && went < 0 {
							went = time.Since(back)
						}
					}
					if came < 0 || came > 30*time.Second {
						t.Errorf("cut %d: new names after %s", r+1, came)
					}
					if went < 0 || went > c.deleted {
						t.Errorf("cut %d: deleted names after %s", r+1, went)
					}
					news, gone = append(news, came), append(gone, went)
				}
				l.mu.Lock()
				t.Logf("CUTS %-32s new %5.1f to %5.1f s, deleted %5.1f to %5.1f s, %d scans, %d folder reads", c.name,
					slices.Min(news).Seconds(), slices.Max(news).Seconds(), slices.Min(gone).Seconds(), slices.Max(gone).Seconds(), l.scans, l.reads)
				l.mu.Unlock()
				l.end()
			})
		})
	}
}

// ---- what may go in the minute after an outage ----

// justBack is a client whose server came back this moment, and a folder that
// the feed reads.
func justBack(t *testing.T) *feedLab {
	l := newFeedLab(t)
	l.start()
	newLateClock(l.rc)
	l.rc.mu.Lock()
	l.rc.lastDisconnect, l.rc.lastReconnect = time.Now().Add(-time.Second), time.Now()
	l.rc.mu.Unlock()
	return l
}

// A server that is half there empties no list: in the first minute only a
// statement of the server that the file is elsewhere removes a name.
func TestHalfAServerRemovesNothing(t *testing.T) {
	record := func(c feedChild, dir uint64) []interface{} { return []interface{}{string(encodeAttrIn(c, dir))} }
	file := feedChild{inode: 11, size: 100, mtime: 1700000000}
	for _, c := range []struct {
		name  string
		reply []interface{}
		err   error
		goes  bool
	}{
		{name: "no data at all", reply: []interface{}{nil}},
		{name: "no answer", err: errors.New("LOADING")},
		{name: "the record says it is here", reply: record(file, 10)},
		{name: "a file with several names", reply: record(file, 0)},
		{name: "the number belongs to a folder now", reply: record(feedChild{inode: 11, dir: true}, 20)},
		{name: "a short record", reply: []interface{}{string(encodeAttrIn(file, 20)[:70])}},
		{name: "too few answers", reply: nil},
		{name: "in the trash", reply: record(file, trashFolder), goes: true},
		{name: "moved to another folder", reply: record(file, 20), goes: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := justBack(t)
			l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
				if keys[0] != "i11" {
					return make([]interface{}, len(keys)), nil
				}
				return c.reply, c.err
			}
			l.rc.testReadDirRaw = func(uint64) (map[string]string, error) { return map[string]string{}, nil }
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			if there := l.rc.store.LookupByPath("media/a.mov") != nil; there == c.goes {
				t.Errorf("in the list: %v", there)
			}
			l.rc.lateFolders.mu.Lock()
			waits := !l.rc.lateFolders.due[10].IsZero()
			l.rc.lateFolders.mu.Unlock()
			if waits == c.goes {
				t.Errorf("read again: %v", waits)
			}
			// The whole volume is missing, and a SCAN says so.
			l.rc.testScanBatch = func(context.Context, string, string) ([]string, error) { return []string{"0"}, nil }
			if err := l.rc.SyncOnce(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(600 * time.Millisecond) // the reads that it asks for
			if l.rc.store.LookupByPath("media") == nil {
				t.Error("the SCAN of an empty server removed the folder")
			}
		})
	}
}

// While the server is away nothing is asked and nothing goes.
func TestNothingGoesWhileTheServerIsAway(t *testing.T) {
	l := justBack(t)
	l.tree.trash(10, "a.mov")
	asked := 0
	l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) { asked++; return l.tree.readAttrs(keys) }
	for _, c := range []struct {
		connected, reachable bool
	}{{false, true}, {true, false}} {
		l.rc.mu.Lock()
		l.rc.connected = c.connected
		l.rc.mu.Unlock()
		SetClassSignals(nil, func() bool { return c.reachable })
		l.rc.scopedPrune("media", map[string]struct{}{})
		SetClassSignals(nil, nil)
	}
	if asked != 0 || l.rc.store.LookupByPath("media/a.mov") == nil {
		t.Errorf("asked %d times, row %v", asked, l.rc.store.LookupByPath("media/a.mov"))
	}
}

// What this Mac holds stays, however well the server proves a deletion.
func TestProvenDeletionPassesEveryGuard(t *testing.T) {
	for _, by := range []string{"unsent save", "unsent save in the folder", "not published yet", "pinned", "the mount shows it"} {
		t.Run(by, func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(1, "shots", feedChild{inode: 30, dir: true})
			l.tree.put(30, "b.mov", feedChild{inode: 31, size: 3})
			l.start()
			l.sees("shots/b.mov", 3)
			newLateClock(l.rc)
			l.rc.mu.Lock()
			l.rc.lastDisconnect, l.rc.lastReconnect = time.Now().Add(-time.Second), time.Now()
			l.rc.mu.Unlock()
			l.rc.SetPathConfig("/Volumes/x", t.TempDir())
			here, err := os.Stat(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) {
				if by == "the mount shows it" {
					return here, nil
				}
				return nil, os.ErrNotExist
			}))
			dir, name, kept := uint64(1), "shots", "shots"
			switch by {
			case "unsent save":
				dir, name, kept = 30, "b.mov", "shots/b.mov"
				l.rc.SetSpoolGuard(func(p string) bool { return p == kept })
			case "unsent save in the folder":
				kept = "shots/b.mov"
				l.rc.SetSpoolGuard(func(p string) bool { return p == kept })
			case "not published yet":
				dir, name, kept = 30, "b.mov", "shots/b.mov"
				e := MakeEntry(kept, false, 3, time.Unix(1700000000, 0), 31)
				e.LocalOnly = true
				if err := l.rc.store.Insert(e); err != nil {
					t.Fatal(err)
				}
			case "pinned":
				dir, name, kept = 30, "b.mov", "shots/b.mov"
				l.rc.store.SetPinChecker(&fakePinChecker{paths: map[string]struct{}{"/Volumes/x/shots/b.mov": {}}})
			}
			l.tree.trash(dir, name)
			if err := l.rc.reconcileDir(dir); err != nil {
				t.Fatal(err)
			}
			if l.rc.store.LookupByPath(kept) == nil || l.rc.store.LookupByPath("shots") == nil {
				t.Errorf("%s left the list", kept)
			}
		})
	}
}

// ---- the second look ----

// A folder in which no name is missing is not put off, and an outage uses up
// none of the tries that a contradicting mount has.
func TestOutageUsesUpNoTries(t *testing.T) {
	l := justBack(t)
	if err := l.rc.reconcileDir(10); err != nil {
		t.Fatal(err)
	}
	due := func() int {
		l.rc.lateFolders.mu.Lock()
		defer l.rc.lateFolders.mu.Unlock()
		return len(l.rc.lateFolders.due)
	}
	if due() != 0 {
		t.Error("a folder with nothing missing is read again")
	}
	l.tree.del(10, "a.mov")
	for range 3 * lateFolderTries {
		if err := l.rc.reconcileDir(10); err != nil {
			t.Fatal(err)
		}
	}
	if due() != 1 || len(l.rc.lateFolders.tries) != 0 {
		t.Errorf("%d folders wait, tries %v", due(), l.rc.lateFolders.tries)
	}
}

// A folder that is right again has all its tries for the next time.
func TestDecidedFolderHasItsTriesAgain(t *testing.T) {
	for _, by := range []string{"the name goes", "the name is back"} {
		t.Run(by, func(t *testing.T) {
			l := newFeedLab(t)
			l.start()
			clock := newLateClock(l.rc)
			l.rc.SetPathConfig("/Volumes/x", t.TempDir())
			defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) { return nil, os.ErrNotExist }))
			l.rc.lateFolders.mu.Lock()
			l.rc.lateFolders.tries = map[uint64]lateTries{10: {n: lateFolderTries, at: clock.at}}
			l.rc.lateFolders.mu.Unlock()
			if by == "the name goes" {
				l.tree.del(10, "a.mov")
			}
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			l.rc.readFolderLater(10)
			if clock.waiting() != 1 {
				t.Error("no tries left")
			}
		})
	}
}

// On a far link the first seconds after an outage are for news: nobody is asked
// about missing names, and then they are.
func TestFarLinkFetchesNewsFirst(t *testing.T) {
	for _, far := range []bool{false, true} {
		t.Run(fmt.Sprintf("far=%v", far), func(t *testing.T) {
			l := justBack(t)
			if far {
				driveNetprofileHighLatency(t)
			}
			l.rc.SetPathConfig("/Volumes/x", t.TempDir())
			var asked atomic.Int32
			defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) { asked.Add(1); return nil, os.ErrNotExist }))
			l.tree.trash(10, "a.mov")
			l.tree.put(10, "new.mov", feedChild{inode: 12, size: 7})
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			l.sees("media/new.mov", 7)
			if gone := l.rc.store.LookupByPath("media/a.mov") == nil; gone == far || (asked.Load() == 0) != far {
				t.Fatalf("gone %v, the mount was asked %d times", gone, asked.Load())
			}
			if !far {
				return
			}
			l.rc.lateFolders.mu.Lock()
			wait := l.rc.lateFolders.due[10].Sub(l.rc.lateFolders.now())
			l.rc.lateFolders.mu.Unlock()
			if wait < farNewsFirst-5*time.Second || wait > farNewsFirst+time.Second {
				t.Errorf("read again after %s", wait)
			}
			l.rc.mu.Lock()
			l.rc.lastReconnect = l.rc.lastReconnect.Add(-farNewsFirst - time.Second)
			l.rc.lastDisconnect = l.rc.lastReconnect.Add(-time.Second)
			l.rc.mu.Unlock()
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			if l.rc.store.LookupByPath("media/a.mov") != nil {
				t.Error("a proven deletion waits after the news too")
			}
		})
	}
}

// More folders than are read one by one wait for the end of the minute: a SCAN
// before that decides nothing.
func TestManyFoldersWaitForTheEndOfTheMinute(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	rc.lastDisconnect, rc.lastReconnect = time.Now().Add(-time.Second), time.Now()
	rc.catchUp.running = true // nothing scans here
	clock := newLateClock(rc)
	read := 0
	look := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&look)
	for i := range lateFolderMax + 1 {
		rc.readFolderAfterNews(uint64(100+i), farNewsFirst)
	}
	clock.pass(farNewsFirst)
	if read != 0 || rc.catchUp.wanted || clock.waiting() != lateFolderMax+1 {
		t.Errorf("%d reads, a SCAN wanted: %v, %d wait", read, rc.catchUp.wanted, clock.waiting())
	}
	rc.lastReconnect = rc.lastReconnect.Add(-outageRest)
	rc.lastDisconnect = rc.lastDisconnect.Add(-outageRest)
	clock.pass(outageRest + time.Second)
	if !rc.catchUp.wanted {
		t.Error("no SCAN when the minute is over")
	}
}

// A folder that is due while the server is away keeps its place: a read then
// would fail, and nobody would ask again.
func TestSecondLookWaitsWhileTheServerIsAway(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	clock := newLateClock(rc)
	read := 0
	look := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&look)
	rc.readFolderLater(10)
	rc.connected = false
	clock.pass(lateFolderDelay)
	rc.connected = true
	SetClassSignals(nil, func() bool { return false })
	clock.pass(outageRest)
	SetClassSignals(nil, nil)
	if read != 0 || clock.waiting() != 1 {
		t.Fatalf("read %d times, %d wait", read, clock.waiting())
	}
	clock.pass(outageRest)
	if read != 1 {
		t.Errorf("read %d times when the server is back", read)
	}
}

// A clock that was set back a day does not take the looks away for a day.
func TestLooksAfterTheClockWasSetBack(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
	read := 0
	look := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&look)
	rc.store.listed.note("", time.Now())
	rc.catchUp.looksPaid = wallClock(time.Now().Add(24 * time.Hour))
	rc.readListedFolders()
	if read != 1 {
		t.Errorf("%d looks, want 1", read)
	}
	close(rc.stopCh)
	rc.background.Wait()
}

// The earlier of two times counts.
func TestSecondLookKeepsTheEarlierTime(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	clock := newLateClock(rc)
	read := 0
	look := requeueFunc(func(uint64) { read++ })
	rc.keyspaceRequeue.Store(&look)
	rc.readFolderAfterNews(10, 10*time.Minute)
	rc.readFolderAfterNews(10, 15*time.Second)
	rc.readFolderAfterNews(10, 10*time.Minute)
	clock.pass(15 * time.Second)
	if read != 1 {
		t.Errorf("read %d times", read)
	}
}

// The pace follows what the read of the whole server takes, not the folder
// reads after it, and a read that went on from an earlier one is no measure.
func TestPaceIsMeasuredOnALargeRead(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{})}
	fail := true
	rc.testScanBatch = func(_ context.Context, cursor, _ string) ([]string, error) {
		time.Sleep(20 * time.Millisecond)
		switch {
		case cursor == "0":
			return []string{"7", "v2:1:1:1700000000:0:1:42:1:a.mov"}, nil
		case fail:
			return nil, errors.New("the link failed")
		}
		return []string{"0"}, nil
	}
	_ = rc.SyncOnce()
	fail = false
	if err := rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	if took := time.Duration(rc.scanReadTook.Load()); took != 0 {
		t.Errorf("a read that went on counts: %s", took)
	}
	if err := rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	if took := time.Duration(rc.scanReadTook.Load()); took < 40*time.Millisecond {
		t.Errorf("a whole read took %s", took)
	}
}

// The second look comes when the minute is over: not a round of the timer
// later, also when another outage began in between, and also when the Mac
// slept meanwhile.
func TestSecondLookComesWhenTheMinuteIsOver(t *testing.T) {
	settleNetprofileLAN(t)
	synctest.Test(t, func(t *testing.T) {
		rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
		var readAt atomic.Int64
		read := func() time.Time { return time.Unix(0, readAt.Load()) }
		look := requeueFunc(func(uint64) {
			if rc.RecentlyDegraded(outageRest) { // as scopedPrune does
				rc.readFolderAfterOutage(10)
				return
			}
			readAt.Store(time.Now().UnixNano())
		})
		rc.keyspaceRequeue.Store(&look)
		outage := func(d time.Duration) {
			rc.markKeyspaceDisconnected()
			time.Sleep(d)
			rc.markKeyspaceConnected()
		}
		for _, c := range []struct {
			name          string
			second, sleep time.Duration
		}{{"one outage", 0, 0}, {"a second one after 50 s", 50 * time.Second, 0}, {"the server is away for 10 minutes", 0, 10 * time.Minute}} {
			outage(5 * time.Second)
			rc.readFolderAfterOutage(10)
			if c.second > 0 {
				time.Sleep(c.second)
				outage(5 * time.Second)
			}
			if c.sleep > 0 {
				outage(c.sleep)
			}
			back := time.Now()
			time.Sleep(2 * time.Minute)
			if d := read().Sub(back); d < outageRest || d > outageRest+2*time.Second {
				t.Errorf("%s: read %s after the server came back", c.name, d)
			}
		}
		// No session at that moment: a few seconds later.
		rc.keyspaceRequeue.Store(nil)
		rc.readFolderAfterOutage(10)
		time.Sleep(time.Minute)
		rc.keyspaceRequeue.Store(&look)
		at := time.Now()
		time.Sleep(6 * time.Second)
		if !read().After(at) {
			t.Error("not read when the feed is back")
		}
		if err := rc.store.Close(); err != nil {
			t.Error(err)
		}
	})
}

// The timer looks at the time of day often enough to notice a sleep, and a
// clock that was set back does not put the look off for a day.
func TestSecondLookIsATimeOfDay(t *testing.T) {
	rc := &RedisClient{store: openTestStore(t), stopCh: make(chan struct{}), connected: true}
	look := requeueFunc(func(uint64) {})
	rc.keyspaceRequeue.Store(&look)
	rc.readFolderLater(10)
	l := &rc.lateFolders
	l.mu.Lock()
	at, fires := l.due[10], l.fires
	l.timer.Stop()
	l.mu.Unlock()
	if at != at.Round(0) || time.Until(fires) > 30*time.Second {
		t.Errorf("due %v, the timer ends at %v", at, fires)
	}
	clock := newLateClock(rc)
	clock.pass(-24 * time.Hour)
	if clock.waiting() != 0 {
		t.Error("the clock was set back a day, and the folder waits a day")
	}
}

// A mount that does not answer is not asked about every name.
func TestDeadMountIsAskedAFewTimes(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.rc.SetPathConfig("/Volumes/x", t.TempDir())
	var asked atomic.Int32
	over := make(chan struct{})
	prev := setLstatFn(func(string) (os.FileInfo, error) { asked.Add(1); <-over; return nil, os.ErrNotExist })
	defer func() { close(over); setLstatFn(prev) }()
	for i := range 12 {
		if err := l.rc.store.Insert(MakeEntry(fmt.Sprintf("media/m%d", i), false, 1, time.Unix(1700000000, 0), uint64(900+i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.rc.reconcileDir(10); err != nil {
		t.Fatal(err)
	}
	if n := asked.Load(); n != 4 {
		t.Errorf("asked %d times, want 4", n)
	}
	if l.rc.store.LookupByPath("media/m0") == nil {
		t.Error("removed without an answer")
	}
}

// On a far link the mount answers a few questions at once.
func TestMountIsAskedAFewNamesAtOnce(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.rc.SetPathConfig("/Volumes/x", t.TempDir())
	var now, most atomic.Int32
	defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) {
		if n := now.Add(1); n > most.Load() {
			most.Store(n)
		}
		time.Sleep(50 * time.Millisecond)
		now.Add(-1)
		return nil, os.ErrNotExist
	}))
	for i := range 10 {
		if err := l.rc.store.Insert(MakeEntry(fmt.Sprintf("media/m%d", i), false, 1, time.Unix(1700000000, 0), uint64(900+i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.rc.reconcileDir(10); err != nil {
		t.Fatal(err)
	}
	if rows, _ := l.rc.store.ListChildren("media"); len(rows) != 1 {
		t.Errorf("%d rows left, want 1", len(rows))
	}
	if n := most.Load(); n < 2 || n > lstatsAtOnce {
		t.Errorf("%d questions at once", n)
	}
}

// No answer in time is not "the name is still there": it is asked again soon,
// and a far mount has more time for it.
func TestMountThatIsLateIsAskedAgainSoon(t *testing.T) {
	for _, far := range []bool{false, true} {
		t.Run(fmt.Sprintf("far=%v", far), func(t *testing.T) {
			l := newFeedLab(t)
			l.start()
			if far {
				driveNetprofileHighLatency(t)
			}
			l.rc.SetPathConfig("/Volumes/x", t.TempDir())
			var slow atomic.Bool
			slow.Store(true)
			defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) {
				if slow.Load() {
					time.Sleep(1300 * time.Millisecond)
				}
				return nil, os.ErrNotExist
			}))
			clock := newLateClock(l.rc)
			l.tree.del(10, "a.mov")
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			if gone := l.rc.store.LookupByPath("media/a.mov") == nil; gone != far {
				t.Fatalf("gone after an answer of 1.3 s: %v", gone)
			}
			if far {
				return
			}
			l.rc.lateFolders.mu.Lock()
			wait := l.rc.lateFolders.due[10].Sub(clock.at)
			l.rc.lateFolders.mu.Unlock()
			if wait != lateFolderNoAnswer {
				t.Fatalf("asked again after %s", wait)
			}
			slow.Store(false)
			clock.pass(lateFolderNoAnswer)
			l.wait("the deleted file is gone", func() bool { return l.rc.store.LookupByPath("media/a.mov") == nil })
		})
	}
}

// ---- a SCAN and macOS ----

// macOS lists a folder again only when its date moves. A SCAN that writes or
// removes names moves it, for the top folder too, and for no other folder.
func TestScanMovesTheDateOfAFolderItChanged(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "quiet", feedChild{inode: 40, dir: true})
	l.tree.put(40, "size.mov", feedChild{inode: 41, size: 1})
	l.start()
	l.rc.SetPathConfig("/Volumes/x", t.TempDir()) // so that a SCAN removes names
	defer setLstatFn(setLstatFn(func(string) (os.FileInfo, error) { return nil, os.ErrNotExist }))
	date := func(dir string) time.Time { return l.rc.store.DirectoryVisibilityMtime(dir, time.Time{}) }
	scan := func() {
		t.Helper()
		time.Sleep(time.Millisecond)
		if err := l.rc.SyncOnce(); err != nil {
			t.Fatal(err)
		}
	}
	top, media, quiet := date("."), date("media"), date("quiet")
	step := func(what string, topMoves, mediaMoves bool) {
		t.Helper()
		scan()
		nTop, nMedia, nQuiet := date("."), date("media"), date("quiet")
		if nTop.After(top) != topMoves || nMedia.After(media) != mediaMoves || nQuiet != quiet {
			t.Errorf("%s: top moved %v, media %v, quiet %v", what, nTop.After(top), nMedia.After(media), nQuiet != quiet)
		}
		top, media = nTop, nMedia
	}
	step("nothing new", false, false)
	l.tree.put(1, "new.mov", feedChild{inode: 50, size: 1})
	step("a new name in the top folder", true, false)
	l.tree.put(10, "a.mov", feedChild{inode: 51, size: 1})
	step("a replaced file", false, true)
	l.tree.put(40, "size.mov", feedChild{inode: 41, size: 2})
	step("a longer file", false, false)
	l.tree.del(1, "new.mov")
	step("a name gone from the top folder", true, false)
	l.tree.del(10, "a.mov")
	l.tree.del(1, "media")
	step("a folder gone", true, false)
	l.rc.store.mu.RLock()
	_, left := l.rc.store.dirVisibilityMtime["media"]
	l.rc.store.mu.RUnlock()
	if left {
		t.Error("the date of a removed folder is kept")
	}
}

// On a far link the SCANs of a small volume may follow each other sooner.
func TestFarPaceFollowsTheSizeOfTheVolume(t *testing.T) {
	for whole, want := range map[time.Duration]time.Duration{
		time.Millisecond: catchUpSettle, time.Second: 40 * time.Second, 194 * time.Second: catchUpFarEvery,
	} {
		if got := farPace(whole); got != want {
			t.Errorf("a SCAN takes %s: the next one after %s, want %s", whole, got, want)
		}
	}
}

// ---- a read that something overtook ----

// Somebody publishes rows more often than a folder can be read. The read loses
// once and then has its turn: the feed stays trusted and no SCAN is needed.
func TestFolderReadThatLostHasItsTurn(t *testing.T) {
	t.Run("near", func(t *testing.T) { testFolderTurn(t, false) })
	t.Run("far, it never loses", func(t *testing.T) { testFolderTurn(t, true) })
}

func testFolderTurn(t *testing.T, far bool) {
	l := newFeedLab(t)
	l.tree.put(1, "other", feedChild{inode: 20, dir: true})
	l.start()
	l.wait("the other folder", func() bool { return l.rc.store.LookupByPath("other") != nil })
	l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		if d == 10 {
			time.Sleep(60 * time.Millisecond) // a far server
		}
		return l.tree.readDir(d)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(1); ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			l.tree.put(20, "busy.mov", feedChild{inode: 22, size: i})
			_ = l.rc.reconcileDir(20)
		}
	}()
	defer func() { close(stop); wg.Wait() }()
	if far {
		driveNetprofileHighLatency(t)
		time.Sleep(300 * time.Millisecond) // the reads that began before
	}
	scans := l.scans.Load()
	l.rc.lifecycleMu.Lock()
	debt := l.rc.debtGeneration
	l.rc.lifecycleMu.Unlock()
	lost := publicationRaceRequeues.Load()
	for i := range 3 {
		l.tree.put(10, "new.mov", feedChild{inode: 12, size: int64(7 + i)})
		l.srv.event("d10")
		l.sees("media/new.mov", int64(7+i))
	}
	if n := publicationRaceRequeues.Load() - lost; (n == 0) != far {
		t.Errorf("far %v: %d reads lost", far, n)
	}
	l.rc.lifecycleMu.Lock()
	defer l.rc.lifecycleMu.Unlock()
	if l.rc.debtGeneration != debt || l.state() != keyspaceEnabled || l.scans.Load() != scans {
		t.Errorf("the feed counts as cut: debt %d, state %s, %d SCANs", l.rc.debtGeneration-debt, l.state(), l.scans.Load()-scans)
	}
}

// The refresh of files waits for that turn too.
func TestFileRefreshWaitsForTheTurn(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	q := &l.rc.ownedDeferrals
	q.mu.Lock()
	q.races = map[uint64]int{10: 1}
	q.mu.Unlock()
	release := l.rc.takeTurn(10)
	done := make(chan struct{})
	generation, _, _ := l.rc.backendAdmission()
	go func() { _, _ = l.rc.reconcileFileAttrs([]uint64{11}, generation); close(done) }()
	select {
	case <-done:
		t.Error("the refresh did not wait")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	<-done
}

// A SCAN whose folder reads were overtaken did not fail: a failure would count
// as an outage, and deletions would wait another minute.
func TestOvertakenFolderReadIsNoFailure(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	q := &l.rc.ownedDeferrals
	q.mu.Lock()
	q.races = map[uint64]int{10: publicationRaceBudget} // its budget is used up
	q.mu.Unlock()
	l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		token := l.rc.scanToken()
		_ = l.rc.fencedScanMutation(&token, func() error { return nil })
		return l.tree.readDir(d)
	}
	differs := []*Entry{MakeEntry("media/b.mov", false, 1, time.Unix(1700000000, 0), 12)}
	err := l.rc.settleByFolders(l.rc.scanToken(), differs, map[string]struct{}{"media": {}, "media/a.mov": {}})
	if !errors.Is(err, errScanOutdated) {
		t.Errorf("%v, want errScanOutdated", err)
	}
}
