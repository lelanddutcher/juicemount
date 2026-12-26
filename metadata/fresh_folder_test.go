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
	r.co.add(7)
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
	r.co.add(8) // another folder's change is not this one's
	if r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("a folder without a change was read")
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the request waited %v for nothing", took)
	}
	r.noRead(t, "no request asked for folder 8")
}

// A request that does not wait still has the folder read at once.
func TestARequestThatDoesNotWaitHurriesTheRead(t *testing.T) {
	r := newFreshRig(t)
	r.co.add(7)
	if r.rc.HurryFolder(7, 0) {
		t.Fatal("a request that does not wait cannot have seen the read")
	}
	select {
	case <-r.reads:
	case <-time.After(5 * time.Second):
		t.Fatal("the folder waits for the debounce")
	}
}

// A folder that changes the whole time is read for a request once in
// urgentRepeat. The next request gets the list as it is, at once.
func TestAFolderIsNotReadForEachRequest(t *testing.T) {
	r := newFreshRig(t)
	r.co.add(7)
	if !r.rc.HurryFolder(7, 5*time.Second) {
		t.Fatal("no read")
	}
	<-r.reads
	r.co.add(7) // the teammate's next file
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
	r.co.add(7)
	r.rc.HurryFolder(7, 5*time.Second)
	<-r.reads
	r.co.mu.Lock()
	r.co.took = map[uint64]time.Duration{7: time.Hour}
	r.co.hurried[7] = time.Now().Add(-2 * urgentRepeat) // urgentRepeat alone would allow it
	r.co.mu.Unlock()
	r.co.add(7)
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
	r.co.add(7)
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
	r.co.add(7)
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
		r.co.add(inode)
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
