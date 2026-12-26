package metadata

import (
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
	r.co.mu.Lock()
	r.co.took = map[uint64]time.Duration{7: time.Hour}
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

// A request waits no longer than its limit, and after one such wait no
// request waits for that folder for freshFolderQuiet.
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
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("read")
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the next request waited %v for the same folder", took)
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
	_, late := r.co.late[7]
	delete(r.co.hurried, 7) // not read a moment ago
	r.co.mu.Unlock()
	if late {
		t.Fatal("the folder was read, and still nobody may wait for it")
	}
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

// The folder that a request waits for is read first of its batch.
func TestTheAskedFolderIsReadFirst(t *testing.T) {
	r := newFreshRig(t)
	r.co.apply = nil // the order is that of the folder feed
	for inode := uint64(100); inode < 140; inode++ {
		r.co.event(inode)
	}
	r.co.mu.Lock()
	r.co.asked = map[uint64]time.Time{117: time.Now()}
	batch := r.co.dirty
	order := r.co.wantedFirstLocked(batch)
	r.co.dirty = map[uint64]struct{}{}
	r.co.countLocked()
	r.co.mu.Unlock()
	if len(order) != 40 || order[0] != 117 {
		t.Fatalf("order begins with %d of %d folders, want 117 of 40", order[0], len(order))
	}
}

// A flush reads five folders, one after the other. A request asks for a sixth
// one meanwhile. That folder is read next, not after the five.
func TestTheAskedFolderJumpsTheQueue(t *testing.T) {
	r := newFreshRig(t)
	r.co.mu.Lock()
	r.co.running = map[uint64]struct{}{1: {}, 2: {}, 3: {}}
	r.co.mu.Unlock()
	queue := []uint64{2, 3} // folder 1 is being read
	if got := r.co.jumpTheQueue(queue); len(got) != 2 {
		t.Fatalf("nobody asked, and the queue is %v", got)
	}
	r.co.event(8) // changed, and nobody asks
	r.co.event(9)
	if r.co.hurry(9, new(uint64)) == nil {
		t.Fatal("the request cannot wait for folder 9")
	}
	got := r.co.jumpTheQueue(queue)
	if len(got) != 3 || got[0] != 9 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("the queue is %v, want 9 before 2 and 3, and 8 left for the debounce", got)
	}
	if r.co.hurry(9, new(uint64)) == nil {
		t.Fatal("in the queue of the flush, folder 9 no longer counts as a teammate's change")
	}
	r.co.mu.Lock()
	_, waits := r.co.dirty[8]
	_, taken := r.co.running[9]
	_, twice := r.co.dirty[9]
	r.co.mu.Unlock()
	if !waits || !taken || twice {
		t.Fatalf("folder 8 waits: %v, folder 9 taken: %v, still in the next batch: %v", waits, taken, twice)
	}
	if !r.rc.AnyFolderUnread() {
		t.Fatal("folders are queued, and none counts as not read")
	}
	r.co.allRead()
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
