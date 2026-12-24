package metadata

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A teammate saves a file, or renames another one to its name, while a save of
// it waits on this Mac. The row keeps this Mac's save. When the save is over the
// folder is read, so the teammate's file shows when the upload was given up.
func TestTeammatesEventLeavesAnUnsentSave(t *testing.T) {
	for _, op := range []string{"update", "create", "rename"} {
		for _, size := range []int64{70, 9999} { // smaller and larger than this Mac's
			t.Run(fmt.Sprintf("%s to %d bytes", op, size), func(t *testing.T) {
				l := newFeedLab(t)
				const p, mine = "media/edited.mov", 5555
				l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
				l.tree.put(10, "other.mov", feedChild{inode: 17, size: size})
				var pending atomic.Bool
				l.rc.SetSpoolGuard(func(q string) bool { return q == p && pending.Load() })
				l.start()
				l.sees(p, 50)
				st := l.rc.store
				pending.Store(true)
				if err := st.SetSizeExact(p, mine, time.Unix(1700000101, 0)); err != nil {
					t.Fatal(err)
				}
				evt := MetadataEvent{Op: op, Path: p, Size: size, Mtime: 1700000200, Inode: 16}
				if op == "rename" {
					evt.OldPath, evt.Inode = "media/other.mov", 17
					l.tree.del(10, "other.mov")
				}
				l.tree.put(10, "edited.mov", feedChild{inode: evt.Inode, size: size, mtime: 1700000200})
				l.rc.applyEvent(evt)
				for end := time.Now().Add(attrRetryBase + 500*time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
					if e := st.LookupByPath(p); e == nil || e.Size != mine || e.Mtime.Unix() != 1700000101 {
						t.Fatalf("the save that waits: %+v", e)
					}
				}
				if e := st.LookupByPath("media/other.mov"); (e == nil) != (op == "rename") {
					t.Errorf("the other file: %+v", e)
				}
				pending.Store(false) // given up: the server says nothing more
				l.sees(p, size)
			})
		}
	}
}

// A save that failed is kept on this Mac but sends nothing. The name shows the
// server's file, for an event and for a read of the folder.
func TestTeammatesEventShowsOverAFailedSave(t *testing.T) {
	l := newFeedLab(t)
	const p = "media/edited.mov"
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	var failed atomic.Bool
	l.rc.SetSpoolGuard(func(q string) bool { return q == p && failed.Load() })
	l.rc.SetUploadProbe(func(string) bool { return false })
	l.start()
	l.sees(p, 50)
	failed.Store(true)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 9999, mtime: 1700000200})
	l.rc.applyEvent(MetadataEvent{Op: "update", Path: p, Size: 9999, Mtime: 1700000200, Inode: 16})
	if e := l.rc.store.LookupByPath(p); e == nil || e.Size != 9999 {
		t.Errorf("after the event: %+v", e)
	}
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 120, mtime: 1700000300})
	if err := l.rc.reconcileDir(10); err != nil {
		t.Fatal(err)
	}
	if e := l.rc.store.LookupByPath(p); e == nil || e.Size != 120 {
		t.Errorf("after the folder was read: %+v", e)
	}
}
