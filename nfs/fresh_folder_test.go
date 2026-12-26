package nfs

import (
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// freshFixture is a mirror with the folder proj (inode 50) and the file
// proj/old.mov, and a feed that a test tells of a teammate's change. The read
// of the folder puts proj/new.mov into the mirror, as a read of Redis would.
type freshFixture struct {
	jfs    *juiceFS
	change func(inode uint64)
	reads  atomic.Int64
	hold   chan struct{} // a read waits for it
	began  chan struct{} // gets one value for each read that began
}

func newFreshFixture(t *testing.T) *freshFixture {
	t.Helper()
	wasOffline := pin.IsOffline()
	pin.SetOffline(false)
	t.Cleanup(func() { pin.SetOffline(wasOffline) })
	wait := freshFolderWait
	freshFolderWait = 5 * time.Second
	t.Cleanup(func() { freshFolderWait = wait })
	h, store := engineHandler(t, newPoolMockEngine(), t.TempDir())
	for _, e := range []*metadata.Entry{
		metadata.MakeEntry("proj", true, 0, time.Now(), 50),
		metadata.MakeEntry("proj/old.mov", false, 3, time.Now(), 51),
	} {
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	f := &freshFixture{jfs: &juiceFS{handler: h}, hold: make(chan struct{}), began: make(chan struct{}, 16)}
	close(f.hold)
	rc := &metadata.RedisClient{}
	var stop func()
	f.change, stop = rc.FolderFeedForTest(func([]uint64) {
		f.began <- struct{}{}
		<-f.hold
		if err := store.Insert(metadata.MakeEntry("proj/new.mov", false, 3, time.Now(), 52)); err != nil {
			t.Error(err)
		}
		f.reads.Add(1)
	})
	h.redisClient.Store(rc)
	t.Cleanup(func() { h.redisClient.Store(nil); stop() })
	return f
}

func (f *freshFixture) has(name string) bool {
	_, found := f.jfs.StatCacheOnly(name)
	return found
}

// A teammate made a file, and Redis has said that the folder changed. A LOOKUP
// of the new name waits for the read of the folder, and finds the file.
func TestLookupOfANewNameWaitsForTheFolder(t *testing.T) {
	f := newFreshFixture(t)
	if f.has("proj/new.mov") {
		t.Fatal("the mirror has the file before the folder was read")
	}
	f.change(50)
	if !f.jfs.FolderChanged("proj") {
		t.Fatal("the folder has a change, and the LOOKUP did not get its read")
	}
	if !f.has("proj/new.mov") {
		t.Fatal("after the wait the mirror still lacks the teammate's file")
	}
}

// The folder's own attributes tell the client whether its names are still
// good. They wait for the read.
func TestFolderAttributesWaitForTheFolder(t *testing.T) {
	f := newFreshFixture(t)
	f.change(50)
	if _, err := f.jfs.Lstat("proj"); err != nil {
		t.Fatal(err)
	}
	if f.reads.Load() != 1 {
		t.Fatal("the folder's attributes were answered before the folder was read")
	}
}

// The list waits for the read, and has the new file.
func TestFolderListWaitsForTheFolder(t *testing.T) {
	f := newFreshFixture(t)
	f.change(50)
	infos, err := f.jfs.ReadDir("proj")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, fi := range infos {
		names[fi.Name()] = true
	}
	if !names["new.mov"] || !names["old.mov"] {
		t.Fatalf("the list has %v, want old.mov and new.mov", names)
	}
}

// A request about a file in the folder does not wait: the file as it was is a
// right answer. It has the folder read at once all the same.
func TestAFileInTheFolderDoesNotWait(t *testing.T) {
	f := newFreshFixture(t)
	hold := make(chan struct{})
	f.hold = hold
	defer close(hold)
	f.change(50)
	done := make(chan error, 1)
	go func() { _, err := f.jfs.Lstat("proj/old.mov"); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the attributes of a file waited for the read of its folder")
	}
	select {
	case <-f.began:
	case <-time.After(3 * time.Second):
		t.Fatal("the request did not have the folder read")
	}
}

// A found name has the folder read too: the name can have another file now.
func TestAFoundNameHurriesTheFolder(t *testing.T) {
	f := newFreshFixture(t)
	f.change(50)
	f.jfs.LookupFound("proj/old.mov")
	select {
	case <-f.began:
	case <-time.After(3 * time.Second):
		t.Fatal("the folder waits for the debounce")
	}
}

// While this Mac changes names itself, or uploads, the news of a folder is
// its own. No request waits, and nothing is read before the debounce.
func TestOwnWorkSwitchesTheWaitOff(t *testing.T) {
	f := newFreshFixture(t)
	h := f.jfs.handler
	op := h.namespace.begin([]string{"proj/mine.mov"})
	if op == nil {
		t.Fatal("no operation")
	}
	f.change(50)
	began := time.Now()
	if f.jfs.FolderChanged("proj") {
		t.Fatal("a LOOKUP waited for the folder during this Mac's own change")
	}
	op.finish(nil)
	if h.own.running.Load() != 0 {
		t.Fatalf("%d operations count as under way after the end", h.own.running.Load())
	}
	if f.jfs.FolderChanged("proj") { // its echo comes a moment later
		t.Fatal("a LOOKUP waited for the folder just after this Mac's own change")
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("the requests took %v", took)
	}
	if f.reads.Load() != 0 {
		t.Fatal("the folder was read for a request during own work")
	}
	h.own.ended.Store(time.Now().Add(-2 * ownEcho).UnixNano())
	if !f.jfs.FolderChanged("proj") {
		t.Fatal("after the echo time the wait is still off")
	}
}

// An upload counts as own work for as long as it runs.
func TestAnUploadCountsAsOwnWork(t *testing.T) {
	var o ownWork
	if o.busy() {
		t.Fatal("busy without work")
	}
	o.begin()
	o.begin()
	o.end()
	if !o.busy() || o.running.Load() != 1 {
		t.Fatal("one of two uploads ended, and the Mac does not count as busy")
	}
	o.end()
	if !o.busy() {
		t.Fatal("the echo of the last change is still on its way")
	}
	o.ended.Store(time.Now().Add(-2 * ownEcho).UnixNano())
	if o.busy() {
		t.Fatal("busy for ever")
	}
}

// Offline nothing waits and nothing is read.
func TestOfflineNothingWaits(t *testing.T) {
	f := newFreshFixture(t)
	f.change(50)
	pin.SetOffline(true)
	began := time.Now()
	if f.jfs.FolderChanged("proj") {
		t.Fatal("a LOOKUP waited offline")
	}
	if _, err := f.jfs.Lstat("proj"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > time.Second || f.reads.Load() != 0 {
		t.Fatalf("offline: %v, %d reads", took, f.reads.Load())
	}
}

// A folder that the feed has no change of costs nothing: no read, no wait.
func TestAQuietFolderIsNotRead(t *testing.T) {
	f := newFreshFixture(t)
	began := time.Now()
	if f.jfs.FolderChanged("proj") {
		t.Fatal("read")
	}
	if _, err := f.jfs.Lstat("proj"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.jfs.ReadDir("proj"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > time.Second || f.reads.Load() != 0 {
		t.Fatalf("a quiet folder: %v, %d reads", took, f.reads.Load())
	}
}

// The wait ends at its limit, and the request is answered from the list as
// it is.
func TestTheLookupWaitEnds(t *testing.T) {
	f := newFreshFixture(t)
	freshFolderWait = 100 * time.Millisecond
	hold := make(chan struct{})
	f.hold = hold
	defer close(hold)
	f.change(50)
	began := time.Now()
	if f.jfs.FolderChanged("proj") {
		t.Fatal("a read that did not end counts as read")
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("the LOOKUP waited %v, the limit is 100 ms", took)
	}
}

// An upload is this Mac's own change of a folder. It counts from its start to
// its end, and the end is noted, because the news of it comes a moment later.
func TestTheDrainerCountsItsUploads(t *testing.T) {
	jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
	jfs.handler.drainer.Store(d)
	d.ns = jfs.handler // as SetDrainer does
	writeSpoolEntry(t, spool, "mine.mov", []byte("a save"))
	own := &jfs.handler.own
	if own.ended.Load() != 0 || own.running.Load() != 0 {
		t.Fatal("own work is counted before the upload")
	}
	atBegin := int64(-1)
	testUploadStep = func(step string, _ *metadata.SpoolRow) {
		if step == "begin" {
			atBegin = own.running.Load()
		}
	}
	t.Cleanup(func() { testUploadStep = nil })
	drainAllForTest(t, d)
	if atBegin != 1 {
		t.Fatalf("at the start of the upload %d uploads count as under way, want 1", atBegin)
	}
	if own.ended.Load() == 0 || own.running.Load() != 0 {
		t.Fatalf("after the upload: %d under way, end noted: %v", own.running.Load(), own.ended.Load() != 0)
	}
}

// A teammate's change reaches this Mac as an event of Redis. That event is what
// a request waits for: the first LOOKUP of the teammate's new file finds it,
// on a link where the feed by itself reads the folder seconds later.
func TestALookupWaitsForAnEventOfRedis(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	if _, _, err := c.v.Lookup("/new.txt"); err == nil {
		t.Fatal("setup: the file is there before the teammate made it")
	}
	if err := os.WriteFile(p.volume("/new.txt"), []byte("a teammate's file"), 0o644); err != nil {
		t.Fatal(err)
	}
	p.redis.changed("d", "/")
	if !pollUntil(t, 10*time.Second, p.rc.AnyFolderUnread) {
		t.Fatal("an event of Redis does not count as a change that a request waits for")
	}
	if _, _, err := c.v.Lookup("/new.txt"); err != nil {
		t.Fatalf("the first LOOKUP after the event: %v", err)
	}
}
