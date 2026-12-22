package metadata

import (
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// The event is lost, or its sender publishes none: the read of the parent
// folder finds the inode at its new name.
func TestFolderReadFollowsARenamedFolder(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.list(1, "Day1_selects", 10, true, 0)
	r.list(1, "Day10.mov", 15, false, 1)
	if err := r.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	r.want(t, ".", "Day10.mov", "Day1_selects")
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "Day1_selects/sub", "clip3.mov")
	r.want(t, "Day1")
}

func TestFolderReadDropsTheFormerNameOfAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	r := newPeerRig(t, s)
	r.put(t, MakeEntry("old.mov", false, 4096, peerMtime, 42))
	r.put(t, MakeEntry("a.mov", false, 7, peerMtime, 43))
	r.list(1, "new.mov", 42, false, 4096)
	r.list(1, "a.mov", 43, false, 7)
	r.list(1, "b.mov", 43, false, 7) // a second link of a.mov: both names exist
	r.nlink["i43"] = 2
	if err := r.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	var got []string
	kids, _ := again.ListChildren(".")
	for _, k := range kids {
		got = append(got, k.Name)
	}
	if slices.Contains(got, "old.mov") || !slices.Contains(got, "new.mov") {
		t.Errorf("after a restart the folder lists %v, want new.mov and no old.mov", got)
	}
	var links int
	if err := again.db.QueryRow(`SELECT COUNT(*) FROM entries WHERE inode=43`).Scan(&links); err != nil || links != 2 {
		t.Errorf("a file with two links has %d rows (%v), want 2", links, err)
	}
}

func TestShadowNeverReplacesANewFile(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	r.put(t, MakeEntry("exports", true, 0, peerMtime, 50))
	r.put(t, MakeEntry("exports/final.mov", false, 1000, peerMtime, 100))
	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "exports/final.mov"})
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "exports/final.mov", Inode: 200, Size: 5000, Mtime: peerMtime.Unix() + 9999})
	shadow, ok := r.s.LookupRecentlyEvicted(100)
	if !ok {
		t.Fatal("fixture: the deleted row left no shadow")
	}
	if e := r.s.RecoverShadow(shadow, 100); e != nil {
		t.Errorf("the deleted file came back: %+v", e)
	}
	for _, e := range []*Entry{r.s.LookupByPath("exports/final.mov"), r.s.LookupByInode(200)} {
		if e == nil || e.Inode != 200 || e.Size != 5000 {
			t.Errorf("the new file is %+v, want inode 200, 5000 bytes", e)
		}
	}
}

// A Mac that saves all the time still shows what a teammate adds: a folder
// read does not lose to the saves, and does not mark the feed as broken.
func TestFolderReadsWhileThisClientSaves(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	stop := make(chan struct{})
	var saving sync.WaitGroup
	for w := range 4 {
		saving.Add(1)
		go func() {
			defer saving.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := r.s.Insert(MakeEntry(fmt.Sprintf("mine/%d-%d", w, i%8), false, int64(i), peerMtime, uint64(1000+100*w+i%8))); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := range 60 {
		r.list(1, fmt.Sprintf("theirs%02d", i), uint64(100+i), true, 0)
		if err := r.rc.reconcileDir(1); err != nil {
			t.Errorf("folder read %d: %v", i, err)
			break
		}
	}
	close(stop)
	saving.Wait()
	if got := r.names(t, "."); len(got) != 60 {
		t.Errorf("%d of 60 new folders are listed", len(got))
	}
}

// While a save of this Mac is being accepted, the Store takes no change of a
// folder it has. What a teammate added next to it is shown all the same.
func TestFolderReadDuringAnAcceptedSave(t *testing.T) {
	f, _, _ := acceptedPublicationFixture(t)
	r := newPeerRig(t, f.store)
	r.put(t, MakeEntry("known", true, 0, peerMtime.Add(-time.Hour), 704))
	kids, err := f.store.ListChildren(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range kids {
		r.list(1, k.Name, k.Inode, k.IsDir, k.Size)
	}
	r.list(1, "new folder", 705, true, 0)
	r.list(1, "new.mov", 706, false, 9)
	if err := r.rc.reconcileDir(1); err != nil {
		t.Fatalf("folder read: %v", err)
	}
	for _, name := range []string{"new folder", "new.mov"} {
		if f.store.LookupByPath(name) == nil {
			t.Errorf("%q is not listed", name)
		}
	}
	for end := time.Now().Add(20 * time.Second); !r.wasRequeued(1); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the folder is not read again")
		}
	}
}

// A rename is applied while the folder's older listing is on the way: the
// listing must not undo it.
func TestFolderReadDoesNotUndoAFreshRename(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	r.put(t, MakeEntry("a.mov", false, 7, peerMtime, 40))
	r.list(1, "a.mov", 40, false, 7)
	read, reads := r.rc.testReadDirRaw, 0
	r.rc.testReadDirRaw = func(inode uint64) (map[string]string, error) {
		listing, err := read(inode)
		if reads++; reads == 1 {
			r.mu.Lock()
			delete(r.dirs[1], "a.mov")
			r.mu.Unlock()
			r.list(1, "b.mov", 40, false, 7)
			r.rename("a.mov", "b.mov", 40, false)
		}
		return listing, err
	}
	if err := r.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	r.want(t, ".", "b.mov")
	if reads != 2 {
		t.Errorf("the folder was read %d times, want 2", reads)
	}
}
