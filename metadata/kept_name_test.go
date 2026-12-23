package metadata

import (
	"testing"
	"time"
)

// A teammate deletes or renames a file while this Mac has a save for it that
// waits. The save keeps its row; without one it could not upload any more.
func TestTeammateEventKeepsTheRowOfAWaitingSave(t *testing.T) {
	mtime := time.Unix(1700000000, 0)
	for _, evt := range []MetadataEvent{
		{Op: "delete", Path: "m/take.mov"},
		{Op: "rename", OldPath: "m/take.mov", Path: "m/moved.mov", Inode: 77},
	} {
		s := newTestStore(t)
		rc := &RedisClient{store: s}
		rc.SetSpoolGuard(func(p string) bool { return p == "m/take.mov" })
		if err := s.Insert(MakeEntry("m/take.mov", false, 100, mtime, 42)); err != nil {
			t.Fatal(err)
		}
		dropped := 0
		s.SetOnContentInvalidated(func(string, bool) { dropped++ })
		rc.applyEvent(evt)
		if s.LookupByPath("m/take.mov") == nil {
			t.Fatalf("%s: the save lost its row", evt.Op)
		}
		if dropped == 0 {
			t.Fatalf("%s: the former version's cached bytes stay", evt.Op)
		}
		rc.SetSpoolGuard(nil)
		rc.applyEvent(evt)
		if s.LookupByPath("m/take.mov") != nil {
			t.Fatalf("%s: a name without a save stays listed", evt.Op)
		}
	}
}

// A save that is blocked uploads nothing: a change of its name is a teammate's,
// and the cached version must be refreshed.
func TestBlockedSaveHearsATeammatesChange(t *testing.T) {
	mtime := time.Unix(1700000000, 0)
	s := newTestStore(t)
	rc := &RedisClient{store: s}
	rc.SetSpoolGuard(func(string) bool { return true })
	rc.SetUploadProbe(func(string) bool { return false })
	s.InsertToCache(MakeEntry("m/a.mov", false, 100, mtime, 42))
	changed := 0
	s.SetOnContentChanged(func(string, uint64) { changed++ })
	rc.applyEvent(MetadataEvent{Op: "update", Path: "m/a.mov", Size: 200, Mtime: mtime.Unix() + 5, Inode: 42})
	if changed != 1 {
		t.Fatalf("a teammate's change was reported %d times, want once", changed)
	}
}
