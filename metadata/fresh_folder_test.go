package metadata

import (
	"maps"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

// freshRig is a coalescer of changed folders whose reads the test sees. The
// debounce is an hour: only a request can have a folder read.
type freshRig struct {
	rc    *RedisClient
	co    *inodeCoalescer
	reads chan []uint64
	hold  chan struct{} // a read waits for it when it is not nil
}

func newFreshRig(t *testing.T) *freshRig {
	t.Helper()
	r := &freshRig{rc: &RedisClient{stopCh: make(chan struct{})}, reads: make(chan []uint64, 16)}
	r.co = newInodeCoalescer(r.rc)
	r.co.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 200}
	}
	hold := make(chan struct{})
	close(hold)
	r.hold = hold
	r.co.apply = func(batch []uint64) {
		r.reads <- batch
		<-r.hold
	}
	r.rc.folderWaits.one, r.rc.folderWaits.all = 10*time.Second, 10*time.Second // folder_waits_test.go has the limits
	r.rc.dirFeed.Store(r.co)
	t.Cleanup(func() {
		r.rc.dirFeed.Store(nil)
		r.co.stop()
		close(r.rc.stopCh)
	})
	return r
}

func (r *freshRig) noRead(t *testing.T, why string) {
	t.Helper()
	select {
	case b := <-r.reads:
		t.Fatalf("%s: folders %v were read", why, b)
	case <-time.After(50 * time.Millisecond):
	}
}

// A request about a folder that the feed has a change of waits until the
// folder is read, and that read comes at once, not after the debounce.
func TestARequestWaitsForAChangedFolder(t *testing.T) {
	r := newFreshRig(t)
	r.co.event(7)
	if !r.rc.AnyFolderUnread() {
		t.Fatal("the feed has a change, and AnyFolderUnread says no")
	}
	began := time.Now()
	if !r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("the request did not get the read of its folder")
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("the read took %v: it waited for the debounce", took)
	}
	if got := <-r.reads; len(got) != 1 || got[0] != 7 {
		t.Fatalf("read %v, want folder 7", got)
	}
	if r.rc.AnyFolderUnread() {
		t.Fatal("after the read a folder still counts as not read")
	}
}

// Nothing is read, and nobody waits, for a folder that the feed has no change
// of: a user who works alone sends no request more.
func TestNoChangeNoRead(t *testing.T) {
	r := newFreshRig(t)
	began := time.Now()
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("a folder without a change was read")
	}
	r.co.event(8) // another folder's change is not this one's
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("a folder without a change was read")
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the request waited %v for nothing", took)
	}
	r.noRead(t, "no request asked for folder 8")
}

// The app reads a folder again for itself (a ghost file, a folder below a new
// one). That is no news from a teammate: no request waits for it or hurries
// it, also when the read hangs, and the cheap look says that nothing is unread.
func TestNoRequestWaitsForAFolderTheAppReadsForItself(t *testing.T) {
	r := newFreshRig(t)
	r.co.add(7)
	if r.rc.AnyFolderUnread() {
		t.Fatal("a folder that the app reads for itself counts as a teammate's change")
	}
	began := time.Now()
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("a request got a read that it must not wait for")
	}
	r.noRead(t, "the app's own read waits for the debounce")

	// The same while that read runs and hangs, beside a teammate's change of
	// another folder.
	hold := make(chan struct{})
	r.hold = hold
	defer close(hold)
	r.co.addNow(7)
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("setup: the app's own read did not start")
	}
	r.co.event(8)
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("a request got a read that it must not wait for")
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("the request stood still for %v behind the app's own read", took)
	}
}

// A request that does not wait still has the folder read at once.
func TestARequestThatDoesNotWaitHurriesTheRead(t *testing.T) {
	r := newFreshRig(t)
	r.co.event(7)
	if r.rc.HurryFolder(7, 0) {
		t.Fatal("a request that does not wait cannot have seen the read")
	}
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("the folder waits for the debounce")
	}
}

// A folder that changes the whole time is read for requests twice in two
// seconds: a save is more than one change. The third request gets the list as
// it is, at once.
func TestAFolderIsNotReadForEachRequest(t *testing.T) {
	r := newFreshRig(t)
	for range freshFolderBurst {
		r.co.event(7)
		if !r.rc.HurryFolder(7, 5*time.Second) {
			t.Fatal("no read")
		}
		<-r.reads
	}
	r.co.event(7) // the teammate's next file
	began := time.Now()
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("the folder was read again for the next request")
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the second request waited %v", took)
	}
	r.noRead(t, "second request within urgentRepeat")
}

// A slow read buys a longer pause: at most one part in freshFolderShare of
// the time goes to reads for requests.
func TestASlowFolderIsReadLessOften(t *testing.T) {
	r := newFreshRig(t)
	r.co.event(7)
	r.rc.HurryFolder(7, 5*time.Second)
	<-r.reads
	r.rc.folderWaits.read(7, time.Hour, nil)
	r.co.mu.Lock()
	long := time.Now().Add(-2 * freshFolderBurst * urgentRepeat) // urgentRepeat alone would allow it
	r.co.hurried[7] = [freshFolderBurst]time.Time{long, long}
	r.co.mu.Unlock()
	r.co.event(7)
	if r.rc.HurryFolder(7, time.Second) {
		t.Fatal("a folder whose read takes an hour was read again at once")
	}
	r.noRead(t, "the read took an hour")
}

// While a folder is read, a request about it waits for the end of that read.
func TestARequestWaitsForTheReadThatRuns(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	r.co.event(7)
	r.rc.HurryFolder(7, 0)
	<-r.reads // the read runs now
	done := make(chan bool, 1)
	go func() { done <- r.rc.HurryFolder(7, 5*time.Second) }()
	select {
	case <-done:
		t.Fatal("the request did not wait for the read that runs")
	case <-time.After(100 * time.Millisecond):
	}
	close(hold)
	select {
	case read := <-done:
		if !read {
			t.Fatal("the request did not see the end of the read")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the request waits for ever")
	}
}

// A request waits no longer than its limit, and after one such wait no request
// waits for any folder: Redis does not answer. The end of a read ends that.
func TestTheWaitHasALimit(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	defer close(hold)
	r.co.event(7)
	began := time.Now()
	if r.rc.HurryFolder(7, 100*time.Millisecond) {
		t.Fatal("a read that never ends counts as read")
	}
	if took := time.Since(began); took < 100*time.Millisecond || took > 3*time.Second {
		t.Fatalf("waited %v, want the limit of 100 ms", took)
	}
	began = time.Now()
	r.co.event(8)
	for _, inode := range []uint64{7, 8} {
		if r.rc.HurryFolder(inode, 5*time.Second) {
			t.Fatal("read")
		}
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the next requests waited %v", took)
	}
}

// When the folder that a request waited for in vain is read at last, the next
// change of it is waited for again.
func TestAfterTheLateReadRequestsWaitAgain(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	r.co.event(7)
	if r.rc.HurryFolder(7, 50*time.Millisecond) {
		t.Fatal("read")
	}
	<-r.reads
	close(hold) // the read ends
	for end := time.Now().Add(5 * time.Second); r.rc.AnyFolderUnread(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the read does not end")
		}
	}
	r.co.mu.Lock()
	delete(r.co.hurried, 7) // not read a moment ago
	r.co.mu.Unlock()
	r.co.event(7)
	if !r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("after the late read a request did not wait for the next change")
	}
}

// Without a feed (offline, or before the first session) nothing waits.
func TestNoFeedNoWait(t *testing.T) {
	rc := &RedisClient{stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	if rc.AnyFolderUnread() || rc.HurryFolder(7, time.Hour) {
		t.Fatal("a client without a feed waits for a folder")
	}
}

// A flush reads folders 2 to 5, one after the other. A request asks for folder
// 4, and for folder 9, which changed since the flush began. Both are read next.
// Folder 8 changed too, nobody asks for it, and it waits for the pause.
func TestTheAskedFolderJumpsTheQueue(t *testing.T) {
	r := newFreshRig(t)
	r.co.mu.Lock()
	r.co.running = map[uint64]struct{}{1: {}, 2: {}, 3: {}, 4: {}, 5: {}}
	r.co.toldRunning = maps.Clone(r.co.running)
	r.co.mu.Unlock()
	r.co.beginRead(1)
	queue := []uint64{2, 3, 4, 5}
	if got, asked := r.co.jumpTheQueue(queue); len(got) != 4 || asked != 0 {
		t.Fatalf("nobody asked, and the queue is %v, %d asked", got, asked)
	}
	r.co.event(4) // changed again: its read is still to begin and has that too
	r.co.event(8)
	r.co.event(9)
	for _, inode := range []uint64{4, 9} {
		if r.co.hurry(inode, new(uint64)) == nil {
			t.Fatalf("the request cannot wait for folder %d", inode)
		}
	}
	got, asked := r.co.jumpTheQueue(queue)
	if !slices.Equal(got, []uint64{4, 9, 2, 3, 5}) || asked != 2 {
		t.Fatalf("the queue is %v, %d asked, want 4 and 9 before the others", got, asked)
	}
	if r.co.hurry(9, new(uint64)) == nil {
		t.Fatal("in the queue of the flush, folder 9 no longer counts as a teammate's change")
	}
	r.co.mu.Lock()
	dirty := slices.Collect(maps.Keys(r.co.dirty))
	_, taken := r.co.running[9]
	r.co.mu.Unlock()
	if !slices.Equal(dirty, []uint64{8}) || !taken {
		t.Fatalf("folders %v wait for the next flush, want 8; folder 9 taken: %v", dirty, taken)
	}
	r.co.beginRead(4, 9)
	if len(r.co.wanted) != 0 {
		t.Fatal("a folder whose read began still counts as asked for")
	}
	r.co.allRead()
}

// slowFeed is the folder feed itself with a read that the test sees: it takes
// the time that took says, and is written down.
func slowFeed(t *testing.T, tuning coalescerTuning, took func(inode uint64) time.Duration) (rc *RedisClient, co *inodeCoalescer, reads func() []uint64) {
	t.Helper()
	rc = &RedisClient{stopCh: make(chan struct{})}
	rc.folderWaits.one, rc.folderWaits.all = 10*time.Second, 10*time.Second
	var mu sync.Mutex
	var order []uint64
	rc.testReconcileDir = func(inode uint64) error {
		mu.Lock()
		order = append(order, inode)
		mu.Unlock()
		time.Sleep(took(inode))
		return nil
	}
	co = newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning { return tuning }
	rc.dirFeed.Store(co)
	t.Cleanup(func() {
		rc.dirFeed.Store(nil)
		close(rc.stopCh)
		co.stop()
	})
	return rc, co, func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(order)
	}
}

func eventually(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !is(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// A request for a small folder has that folder read, and not the large one that
// changes the whole time beside it. The large one is read when its pause ends.
func TestARequestHasOnlyItsOwnFolderRead(t *testing.T) {
	rc, co, reads := slowFeed(t, coalescerTuning{debounce: 400 * time.Millisecond, maxWait: 400 * time.Millisecond, burstCeiling: 200},
		func(uint64) time.Duration { return 0 })
	co.event(100)
	co.event(1)
	if !rc.HurryFolder(1, 5*time.Second) {
		t.Fatal("the small folder was not read")
	}
	if got := reads(); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("read %v for a request about folder 1", got)
	}
	eventually(t, "the large folder is never read", func() bool { return len(reads()) == 2 })
	if got := reads(); got[1] != 100 {
		t.Fatalf("read %v, want 1 and then 100", got)
	}
}

// A flush reads 30 folders one after the other. The folder that a request asks
// for is the next one, wherever it was in the queue.
func TestAQueuedFolderIsReadNext(t *testing.T) {
	rc, co, reads := slowFeed(t, coalescerTuning{debounce: time.Millisecond, maxWait: time.Millisecond, burstCeiling: 200},
		func(uint64) time.Duration { return 20 * time.Millisecond })
	co.runMu.Lock() // all 30 in one flush
	for inode := uint64(1); inode <= 30; inode++ {
		co.event(inode)
	}
	co.runMu.Unlock()
	eventually(t, "the flush does not begin", func() bool { return len(reads()) > 0 })
	seen := reads()
	for inode := uint64(1); inode <= 30; inode++ {
		if slices.Contains(seen, inode) {
			continue
		}
		before := len(reads())
		if !rc.HurryFolder(inode, 5*time.Second) {
			t.Fatalf("folder %d was not read", inode)
		}
		if at := slices.Index(reads(), inode); at > before+1 {
			t.Fatalf("%d folders were read before the one that a request waits for", at-before)
		}
		break
	}
}

// Folders that requests ask for the whole time do not keep the others of a
// flush from being read.
func TestTheOtherFoldersGetTheirTurn(t *testing.T) {
	_, co, reads := slowFeed(t, coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 200},
		func(uint64) time.Duration { return 0 })
	for inode := uint64(1); inode <= 20; inode++ {
		co.event(inode)
	}
	co.mu.Lock()
	for inode := uint64(1); inode <= 18; inode++ {
		co.wantLocked(inode) // 19 and 20: nobody asks
	}
	co.quietAt = time.Now()
	co.mu.Unlock()
	co.flush()
	if at := slices.IndexFunc(reads(), func(inode uint64) bool { return inode > 18 }); at != freshFolderRow {
		t.Fatalf("the first folder that nobody asked for is read after %d others, want %d", at, freshFolderRow)
	}
}

// A save changes its folder several times. A request is owed one read that
// began after it came: that read has all that Redis had at that moment. A
// change that comes during the read is later news, and the request does not
// stand still for a second read.
func TestARequestWaitsForOneRead(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	r.co.event(7)
	got := make(chan bool, 1)
	go func() { got <- r.rc.HurryFolder(7, 10*time.Second) }()
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("the folder was not read for the request")
	}
	r.co.event(7) // the save's next change, while the read runs
	hold <- struct{}{}
	select {
	case read := <-got:
		if !read {
			t.Fatal("the request did not get its read")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the request waits for a second read")
	}
	r.noRead(t, "the later change waits for the debounce, or for the next request")
	if !r.rc.AnyFolderUnread() {
		t.Fatal("the later change is forgotten")
	}
	// The next request is owed that change.
	go func() { got <- r.rc.HurryFolder(7, 10*time.Second) }()
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("the next request did not have the folder read")
	}
	hold <- struct{}{}
	if !<-got {
		t.Fatal("the next request did not get its read")
	}
}

// A request that comes while its folder is read, after Redis reported one more
// change of it, is owed the next read: the one that runs began before that
// change.
func TestARequestAfterAChangeDuringARead(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	r.co.event(7)
	r.rc.HurryFolder(7, 0)
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("setup: the folder was not read")
	}
	r.co.event(7) // during the read, before the request
	got := make(chan bool, 1)
	go func() { got <- r.rc.HurryFolder(7, 10*time.Second) }()
	time.Sleep(50 * time.Millisecond)
	hold <- struct{}{} // the first read ends
	select {
	case <-r.reads: // the second read began
	case <-time.After(5 * time.Second):
		t.Fatal("the folder was not read again for the request")
	}
	select {
	case <-got:
		t.Fatal("the request took a read that began before the change")
	case <-time.After(200 * time.Millisecond):
	}
	hold <- struct{}{}
	if !<-got {
		t.Fatal("the request did not get its read")
	}
}

// A request that comes while its folder is read, with nothing reported since
// that read began, takes that read. A change that comes after the request is
// later news.
func TestARequestDuringAReadTakesThatRead(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	r.hold = hold
	r.co.event(7)
	r.rc.HurryFolder(7, 0)
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("setup: the folder was not read")
	}
	got := make(chan bool, 1)
	go func() { got <- r.rc.HurryFolder(7, 10*time.Second) }()
	time.Sleep(50 * time.Millisecond)
	r.co.event(7) // after the request
	hold <- struct{}{}
	select {
	case read := <-got:
		if !read {
			t.Fatal("the request did not get the read that ran")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the request waits for a second read")
	}
	r.noRead(t, "the later change waits for the debounce, or for the next request")
}

// A teammate changes some folders without an end, and programs look at files in them. A
// changed folder that nobody looks at is read all the same, and only one flush waits for
// the one that runs.
func TestAFolderThatNobodyAsksForIsReadInALongCopy(t *testing.T) {
	const busy, quiet = 4, uint64(100)
	rc := &RedisClient{stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	var mu sync.Mutex
	reads := map[uint64]int{}
	rc.testReconcileDir = func(inode uint64) error {
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		reads[inode]++
		return nil
	}
	co := newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: 50 * time.Millisecond, maxWait: 200 * time.Millisecond, burstCeiling: 200}
	}
	rc.dirFeed.Store(co)
	defer co.stop()
	before, most := runtime.NumGoroutine(), 0
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		co.event(quiet)
		for i := uint64(1); i <= busy; i++ {
			co.event(i)
			// These programs look at the folders again and again: the limit for one folder
			// (urgentRepeat) is not what this test is about.
			co.mu.Lock()
			co.hurried = nil
			co.mu.Unlock()
			rc.HurryFolder(i, 0)
		}
		most = max(most, runtime.NumGoroutine()-before)
	}
	mu.Lock()
	defer mu.Unlock()
	if reads[quiet] < 5 || reads[1] < 5 {
		t.Errorf("in 3 s the folder that nobody asked for was read %d times, one that a program looks at %d times", reads[quiet], reads[1])
	}
	// Without the rule there are more than 600. A busy computer under the race detector had 21.
	if most > 100 {
		t.Errorf("%d goroutines more than before: a flush waits for each event", most)
	}
}

// When the pause of the other changed folders is over they join the queue at its end. Too
// many for one flush: it takes none, so that it ends.
func TestTheOthersJoinTheQueueAfterTheirPause(t *testing.T) {
	for _, tc := range []struct {
		what    string
		quiet   time.Duration
		ceiling int
		want    []uint64
		left    int
	}{
		{"in the pause", time.Hour, 200, []uint64{1, 7}, 2},
		{"after it", -time.Second, 200, []uint64{1, 7, 2, 3}, 0},
		{"after it, too many", -time.Second, 3, []uint64{7}, 3},
	} {
		c := newInodeCoalescer(&RedisClient{})
		c.tuningFn = func() coalescerTuning { return coalescerTuning{burstCeiling: tc.ceiling} }
		c.quietAt = time.Now().Add(tc.quiet)
		c.running = map[uint64]struct{}{7: {}}
		for inode := uint64(1); inode <= 3; inode++ {
			c.dirty[inode] = struct{}{}
		}
		c.wantLocked(1)
		got, _ := c.jumpTheQueue([]uint64{7})
		if len(got) == 4 {
			slices.Sort(got[2:]) // the two come in any order
		}
		if !slices.Equal(got, tc.want) || len(c.dirty) != tc.left {
			t.Errorf("%s: the queue is %v and %d wait, want %v and %d", tc.what, got, len(c.dirty), tc.want, tc.left)
		}
	}
}

// A request waits no longer than what folderWaits has left for it.
func TestARequestWaitsNoLongerThanWhatIsLeft(t *testing.T) {
	r := newFreshRig(t)
	hold := make(chan struct{})
	defer close(hold)
	r.hold = hold
	r.rc.folderWaits.one = 100 * time.Millisecond
	r.co.event(7)
	began := time.Now()
	if r.rc.HurryFolder(7, 8*time.Second) {
		t.Error("the folder counts as read")
	}
	if took := time.Since(began); took > 4*time.Second {
		t.Errorf("the request waited %v, with 100 ms left", took)
	}
}
