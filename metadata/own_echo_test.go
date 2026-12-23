package metadata

import (
	"testing"
	"time"
)

// Only this client's own events are known already. The same event from another
// client, or from a version that does not name itself, still applies.
func TestOnlyTheOwnEchoIsIgnored(t *testing.T) {
	for origin, stays := range map[string]bool{"me": true, "other": false, "": false} {
		for _, evt := range []MetadataEvent{
			{Op: "delete", Path: "x", Origin: origin},
			{Op: "rename", OldPath: "x", Path: "y", Inode: 9, Origin: origin},
		} {
			s := openTestStore(t)
			if err := s.Insert(MakeEntry("x", false, 5, time.Now(), 9)); err != nil {
				t.Fatal(err)
			}
			rc := &RedisClient{store: s, origin: "me"}
			rc.applyEvent(evt)
			if got := s.LookupByPath("x") != nil; got != stays {
				t.Errorf("%s from %q: x stays %v, want %v", evt.Op, origin, got, stays)
			}
		}
	}
}

// We deleted x, and another client's older create of x arrives before the echo
// of our delete. The row is wrong: the echo makes the app read the folder.
func TestOwnDeleteEchoReadsTheFolderAgain(t *testing.T) {
	s := openTestStore(t)
	rc := &RedisClient{store: s, origin: "me", stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	read := make(chan uint64, 4)
	requeue := requeueFunc(func(dir uint64) { read <- dir })
	rc.keyspaceRequeue.Store(&requeue)
	rc.applyEvent(MetadataEvent{Op: "create", Path: "x", Inode: 9, Origin: "other"})
	rc.applyEvent(MetadataEvent{Op: "delete", Path: "x", Origin: "me"})
	select {
	case dir := <-read:
		if dir != 1 {
			t.Errorf("read folder %d, want the root", dir)
		}
	case <-time.After(10 * time.Second):
		t.Error("the folder was not read again")
	}
}
