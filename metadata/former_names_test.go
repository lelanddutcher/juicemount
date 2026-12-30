package metadata

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	for range 3 { // both names are listed, now and after the next read
		if err := r.rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		r.want(t, ".", "a.mov", "b.mov", "new.mov")
	}
	if e := s.LookupByPath("b.mov"); e.Size != 7 {
		t.Errorf("the second link has %d bytes, want 7", e.Size)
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
	if !slices.Contains(got, "a.mov") || !slices.Contains(got, "b.mov") {
		t.Errorf("after a restart the folder lists %v, want both links", got)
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

// A file with links in two folders: each folder lists it, also after a full
// SCAN, and after one of the names is renamed or removed.
func TestEveryLinkOfAFileIsListed(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	r.put(t, MakeEntry("in", true, 0, peerMtime, 20))
	r.put(t, MakeEntry("out", true, 0, peerMtime, 21))
	r.list(20, "take.mov", 43, false, 7)
	r.list(21, "best.mov", 43, false, 7)
	r.nlink["i43"] = 2
	r.read(t, 20, 21, 20)
	r.want(t, "in", "take.mov")
	r.want(t, "out", "best.mov")
	r.wantHandle(t, 43, "in/take.mov", 7)

	epoch, err := r.s.CaptureStoreEpoch()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.ScanUpsertBatch([]*Entry{MakeEntry("out/best.mov", false, 9, peerMtime, 43)}, epoch, nil); err != nil {
		t.Fatal(err)
	}
	r.want(t, "in", "take.mov")
	r.want(t, "out", "best.mov")
	if e := r.s.LookupByPath("out/best.mov"); e.Size != 9 {
		t.Errorf("the SCAN's size did not land: %d", e.Size)
	}

	// The name that holds the inode is renamed, and then removed.
	r.mu.Lock()
	r.dirs[20] = map[string]string{}
	r.mu.Unlock()
	r.list(20, "take0.mov", 43, false, 7)
	r.read(t, 20) // by a client without events: the folder read alone
	r.want(t, "in", "take0.mov")
	r.wantHandle(t, 43, "in/take0.mov", 7)
	r.rename("in/take0.mov", "in/take1.mov", 43, false)
	r.want(t, "in", "take1.mov")
	r.want(t, "out", "best.mov")
	r.mu.Lock()
	r.dirs[20] = map[string]string{}
	r.nlink["i43"] = 1
	r.mu.Unlock()
	r.read(t, 20, 21)
	r.want(t, "in")
	r.want(t, "out", "best.mov")
	r.wantHandle(t, 43, "out/best.mov", 7)
}

// JuiceFS does not give an inode twice, but a restore can bring one back, and
// the mirror must not mix two files up over it.
func TestAnInodeThatComesBackAsAnotherFile(t *testing.T) {
	for name, events := range map[string]bool{"by events": true, "by folder reads": false} {
		r := newPeerRig(t, openTestStore(t))
		for _, e := range []*Entry{
			MakeEntry("in", true, 0, peerMtime, 20),
			MakeEntry("in/old.mov", false, 1000, peerMtime, 50),
			MakeEntry("in/same.mov", false, 1000, peerMtime, 51),
		} {
			r.put(t, e)
		}
		r.list(1, "in", 20, true, 0)
		r.list(20, "new.mov", 50, false, 4)
		r.list(20, "same.mov", 51, false, 9)
		if events { // the create overtakes the delete
			r.rc.applyEvent(MetadataEvent{Op: "create", Path: "in/new.mov", Inode: 50, Size: 4, Mtime: peerMtime.Unix()})
			r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/old.mov"})
			r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/same.mov"})
			r.rc.applyEvent(MetadataEvent{Op: "create", Path: "in/same.mov", Inode: 51, Size: 9, Mtime: peerMtime.Unix()})
			if !r.wasRequeued(20) {
				t.Errorf("%s: the folder is not read again", name)
			}
		}
		r.read(t, 20, 1, 20, 1)
		r.want(t, ".", "in")
		r.want(t, "in", "new.mov", "same.mov")
		r.wantHandle(t, 50, "in/new.mov", 4)
		r.wantHandle(t, 51, "in/same.mov", 9)
		if shadow, ok := r.s.LookupRecentlyEvicted(50); ok {
			if e := r.s.RecoverShadow(shadow, 50); e != nil && e.Path == "in/old.mov" {
				t.Errorf("%s: the deleted file came back: %+v", name, e)
			}
		}
		r.want(t, "in", "new.mov", "same.mov")
	}
}

// A request that waits for a folder has it read at once, and what others add
// meanwhile does not put that off. Those others keep their pause. The folder is
// not read again for each request.
func TestAFolderARequestWaitsForIsReadAtOnce(t *testing.T) {
	batches := make(chan []uint64, 10)
	r := newPeerRig(t, openTestStore(t))
	c := newInodeCoalescer(r.rc)
	c.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 200}
	}
	c.apply = func(batch []uint64) { batches <- batch }
	defer c.stop()
	c.add(1)
	for range 5 {
		c.addNow(2)
		c.add(3)
	}
	select {
	case got := <-batches:
		if !slices.Equal(got, []uint64{2}) {
			t.Errorf("read %v, want folder 2", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the folder waits for the debounce")
	}
	c.addNow(2)
	select {
	case got := <-batches:
		t.Errorf("read again at once: %v", got)
	case <-time.After(100 * time.Millisecond):
	}
}

// A plain client's folder rename arrives as a folder read, which gives the
// folder its new name before its files. A listing in between must know that.
func TestARenamedFolderIsNeverListedEmptyAfterAFolderRead(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	volumeAfterRename(r)
	looks := 0
	look := requeueFunc(func(uint64) {
		mark, there := r.s.MovesEnded(), r.s.LookupByPath("Day1_selects") != nil
		looks++
		if len(r.names(t, "Day1_selects")) == 0 && there && !r.s.MovedSince(mark, "Day1_selects") {
			t.Error("the renamed folder is listed empty, and nothing says that its files are on their way")
		}
	})
	r.rc.keyspaceRequeue.Store(&look)
	r.read(t, 1)
	if looks == 0 {
		t.Fatal("nobody looked during the read")
	}
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	if r.s.subtreeMoves.Load() != nil {
		t.Error("requests still wait for a folder that has moved")
	}
}

// The mirror refuses the renamed folder's new row, as in a moment without a
// connection. A save that waits below it must not cost the folder its rows.
func TestAFolderReadThatFailsAfterTheStandIn(t *testing.T) {
	fastRetries(t)
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	for _, p := range []string{"Day1/clip1.mov", "Day1/sub/clip3.mov"} {
		mine := MakeEntry(p, false, 4242, time.Now(), r.s.LookupByPath(p).Inode)
		mine.LocalOnly = true
		r.put(t, mine)
	}
	pending := atomic.Bool{}
	pending.Store(true)
	r.rc.SetSpoolGuard(func(p string) bool {
		return pending.Load() && strings.Contains(p, "/clip") && !strings.Contains(p, "clip2")
	})
	volumeAfterRename(r)
	if _, err := r.s.db.Exec(`CREATE TRIGGER refuse BEFORE INSERT ON entries WHEN NEW.path='Day1_selects' BEGIN SELECT RAISE(ABORT,'refused'); END`); err != nil {
		t.Fatal(err)
	}
	if err := r.rc.reconcileDir(1); err == nil {
		t.Fatal("the read did not fail")
	}
	if r.s.subtreeMoves.Load() != nil {
		t.Error("requests wait for a rename that is not applied")
	}
	r.want(t, "Day1", "clip1.mov", "clip2.mov", "sub")
	r.wantHandle(t, 10, "Day1", 0)
	r.wantHandle(t, 13, "Day1/sub", 0)
	time.Sleep(5 * attrRetryBase) // the cleanup looks for leftovers
	r.want(t, "Day1", "clip1.mov", "clip2.mov", "sub")
	if _, err := r.s.db.Exec(`DROP TRIGGER refuse`); err != nil {
		t.Fatal(err)
	}
	r.read(t, 1, 10, 13)
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "Day1", "clip1.mov", "sub")
	r.want(t, "Day1/sub", "clip3.mov")
}

// A plain client moves a folder to another one, and the folder it left is read
// first. The files stay listed until the other folder is read, and move then.
func TestAMovedFolderIsReadAtItsNewPlaceBeforeItGoes(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.put(t, MakeEntry("out", true, 0, peerMtime, 20))
	r.list(1, "out", 20, true, 0)
	r.list(20, "Day1", 10, true, 0)
	r.list(1, "Day10.mov", 15, false, 1)
	r.read(t, 1)
	r.want(t, "Day1", "clip1.mov", "clip2.mov", "sub")
	if r.mu.Lock(); !slices.Contains(r.requeued, 20) {
		t.Errorf("folders %v are read next, want 20, which has the folder now", r.requeued)
	}
	r.mu.Unlock()
	r.read(t, 20)
	r.want(t, "out/Day1", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "out/Day1/sub", "clip3.mov")
	r.read(t, 1)
	r.want(t, ".", "Day10.mov", "out")
	r.mu.Lock()
	delete(r.dirs[20], "Day1") // and then it is deleted
	r.mu.Unlock()
	r.read(t, 20)
	r.want(t, "out")
}

// This client renames a folder in which one of its saves waits. The folder read
// that its own rename causes must leave the rows to the rename, or the rename
// cannot be recorded and both names answer with errors.
func TestAFolderReadDuringThisClientsOwnRename(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
	mine.LocalOnly = true
	r.put(t, mine)
	r.rc.SetSpoolGuard(func(p string) bool { return strings.HasSuffix(p, "/clip1.mov") })
	r.s.SetForegroundOwner(func(p string) bool { return pathWithin(p, "Day1") || pathWithin(p, "Day1_selects") })
	source, destination, err := r.s.CaptureRename("Day1", "Day1_selects")
	if err != nil {
		t.Fatal(err)
	}
	volumeAfterRename(r)
	_ = r.rc.reconcileDir(1) // what the rename holds is read again later
	if r.s.Moving("Day1") {
		t.Error("requests wait for a rename that this client makes itself")
	}
	if _, err := r.s.RenameExpectedWithParent(source, destination, MirrorToken{}); err != nil {
		t.Fatalf("the rename is not recorded: %v", err)
	}
	r.s.SetForegroundOwner(nil)
	r.read(t, 1, 10, 13)
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	if e := r.s.LookupByPath("Day1"); e != nil {
		t.Errorf("the old name is still there: %+v", e)
	}
}

// B lists the folder a file was moved to before the event comes, and B's own
// WRITE to the file is announced under its former name after the event.
func TestALateEventDoesNotBringAFormerNameBack(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	for _, e := range []*Entry{MakeEntry("in", true, 0, peerMtime, 20), MakeEntry("out", true, 0, peerMtime, 21),
		MakeEntry("in/a.mov", false, 1000, peerMtime, 22), MakeEntry("in/gone.mov", false, 1000, peerMtime, 24)} {
		r.put(t, e)
	}
	early := MakeEntry("out/a.mov", false, 1000, peerMtime, NewSyntheticInode())
	r.put(t, early)
	r.rename("in/a.mov", "out/a.mov", 22, false)
	if e := r.s.LookupByInode(22); e == nil || e.Path != "out/a.mov" {
		t.Errorf("the file's handle leads to %+v, want out/a.mov", e)
	}
	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/gone.mov"})
	for name, inode := range map[string]uint64{"in/a.mov": 22, "in/gone.mov": 24} {
		r.rc.applyEvent(MetadataEvent{Op: "create", Path: name, Inode: inode, Size: 1000, Mtime: peerMtime.Unix()})
	}
	r.want(t, "in")
	r.want(t, "out", "a.mov")
	if !r.wasRequeued(20) {
		t.Error("the former folder is not read again")
	}
}

// A request waits for a file below a folder that a teammate renamed. The change
// shows only in the folder above it, so that one is read.
func TestAWaitForAFileReadsTheFolderThatChanged(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.list(1, "Day1_selects", 10, true, 0)
	r.list(10, "sub", 13, true, 0)
	r.rc.RereadFile(context.Background(), 14, 13, "Day1/sub/clip3.mov")
	if r.mu.Lock(); !slices.Equal(r.requeued, []uint64{1}) {
		t.Errorf("folders %v are read, want 1, which lists the renamed folder", r.requeued)
	}
	r.mu.Unlock()
}
