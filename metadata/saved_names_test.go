package metadata

import (
	"io/fs"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// volumeAfterRename is day1's volume once a teammate renamed Day1.
func volumeAfterRename(r *peerRig) {
	r.list(1, "Day1_selects", 10, true, 0)
	r.list(1, "Day10.mov", 15, false, 1)
	r.list(10, "clip1.mov", 11, false, 1000)
	r.list(10, "clip2.mov", 12, false, 2000)
	r.list(10, "sub", 13, true, 0)
	r.list(13, "clip3.mov", 14, false, 3000)
}

func (r *peerRig) read(t *testing.T, inodes ...uint64) {
	t.Helper()
	for _, inode := range inodes {
		if err := r.rc.reconcileDir(inode); err != nil {
			t.Fatal(err)
		}
		r.drainMoves(t)
	}
}

func (r *peerRig) wantHandle(t *testing.T, inode uint64, path string, size int64) {
	t.Helper()
	if e := r.s.LookupByInode(inode); e == nil || e.Path != path || e.Size != size {
		t.Errorf("handle %d resolves to %+v, want %s with %d bytes", inode, e, path, size)
	}
}

func fastRetries(t *testing.T) {
	old := attrRetryBase
	oldQuiet := StandInQuiet
	attrRetryBase = 20 * time.Millisecond
	StandInQuiet = 50 * time.Millisecond
	t.Cleanup(func() {
		attrRetryBase = old
		StandInQuiet = oldQuiet
	})
}

// The upload of a save over a file is in its last step when a teammate's rename
// of the folder arrives, or when the renamed folder is read. Until the step is
// over, what the volume says of the held names waits, and is asked for again.
func TestAFolderRenameDuringAnUploadsLastStep(t *testing.T) {
	for _, before := range []string{"rename", "folder read"} {
		t.Run("ends its wait before the "+before, func(t *testing.T) {
			fastRetries(t)
			s, sp := openStoreWithSpool(t)
			r := newPeerRig(t, s)
			day1(t, r)
			mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
			mine.LocalOnly = before != "rename"
			r.put(t, mine)
			id, err := sp.Insert("Day1/clip1.mov", "/spool/files/clip1.mov")
			if err == nil {
				err = sp.MarkReady(id, 4242, nil)
			}
			if err == nil {
				_, err = sp.MarkDraining(id)
			}
			if err != nil {
				t.Fatal(err)
			}
			var pending atomic.Bool // the reads of a folder ask from their own goroutines
			pending.Store(before != "rename")
			r.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "Day1/clip1.mov" })
			hold := func() {
				pending.Store(false)
				if err := sp.HoldDrainCompletion(DrainCommitItem{SpoolID: id, NFSPath: "Day1/clip1.mov", SpoolFile: "/spool/files/clip1.mov", Size: 4242}); err != nil {
					t.Fatal(err)
				}
			}
			volumeAfterRename(r)
			if before == "rename" {
				hold()
			}
			r.rename("Day1", "Day1_selects", 10, true)
			if before != "rename" {
				hold()
			}
			r.list(1, "Day1", 20, true, 0)
			r.list(20, "clip1.mov", 21, false, 4242)
			r.read(t, 10)
			if before != "rename" {
				r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
				r.wantHandle(t, 11, "Day1/clip1.mov", 4242)
			}
			r.read(t, 1)
			if _, err := s.DB().Exec(`DELETE FROM spool_completion_holds`); err != nil {
				t.Fatal(err)
			}
			for end := time.Now().Add(5 * time.Second); !r.wasRequeued(1); time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("a folder read that left a held name out is not repeated")
				}
			}
			r.read(t, 1, 20, 10)
			r.want(t, "Day1", "clip1.mov")
			r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
			if e := s.LookupByPath("Day1/clip1.mov"); e == nil || e.Inode != 21 {
				t.Errorf("the uploaded save is %+v, want the volume's file", e)
			}
		})
	}
}

// This client saved over Day1/clip1.mov and the save waits for its upload. A
// teammate renames the folder. The save stays listed with its own size, the
// application's handle reads the save, and the renamed folder is whole.
func TestAWaitingSaveSurvivesATeammatesFolderRename(t *testing.T) {
	for _, localOnly := range []bool{true, false} {
		r := newPeerRig(t, openTestStore(t))
		day1(t, r)
		mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
		mine.LocalOnly = localOnly
		r.put(t, mine)
		var pending atomic.Bool
		pending.Store(true)
		r.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "Day1/clip1.mov" })
		volumeAfterRename(r)
		r.rename("Day1", "Day1_selects", 10, true)
		if localOnly { // a listing that waits for the rename has the former version
			if _, settled := r.s.AwaitSubtreeMove("Day1_selects", 0, WaitName, time.Minute); !settled {
				t.Fatal("the rename did not end")
			}
			r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
		}
		for range 3 { // the reads the move asked for, and later ones
			r.read(t, 10, 13, 1)
			r.want(t, ".", "Day1", "Day10.mov", "Day1_selects")
			r.want(t, "Day1", "clip1.mov")
			r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
			r.wantHandle(t, 11, "Day1/clip1.mov", 4242)
			if e := r.s.LookupByPath("Day1_selects/clip1.mov"); e.Size != 1000 {
				t.Errorf("the former version has %d bytes, want 1000", e.Size)
			}
		}
		former := r.s.LookupByPath("Day1_selects/clip1.mov").Inode
		r.read(t, 10)
		if again := r.s.LookupByPath("Day1_selects/clip1.mov").Inode; again != former {
			t.Errorf("the former version's handle changed from %#x to %#x", former, again)
		}

		// The upload made Day1 again on the volume, with a new file in it.
		pending.Store(false)
		r.list(1, "Day1", 20, true, 0)
		r.list(20, "clip1.mov", 21, false, 4242)
		r.read(t, 1, 20, 10, 1)
		r.want(t, "Day1", "clip1.mov")
		r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
		if e := r.s.LookupByPath("Day1/clip1.mov"); e.Inode != 21 || e.Size != 4242 {
			t.Errorf("the uploaded save is %+v", e)
		}
		if e := r.s.LookupByInode(11); e == nil || e.Path != "Day1/clip1.mov" {
			t.Errorf("the application's handle resolves to %+v, want the save", e)
		}
	}
}

// The same for the file itself: renamed, or deleted with its folder.
func TestAWaitingSaveSurvivesATeammatesRenameAndDelete(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
	mine.LocalOnly = true
	r.put(t, mine)
	r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/clip1.mov" })
	r.rename("Day1/clip1.mov", "Day1/clip1_v1.mov", 11, false)
	r.want(t, "Day1", "clip1.mov", "clip1_v1.mov", "clip2.mov", "sub")
	r.wantHandle(t, 11, "Day1/clip1.mov", 4242)

	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "Day1/clip1.mov"})
	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "Day1", IsDir: true})
	r.wantHandle(t, 11, "Day1/clip1.mov", 4242)
	if !slices.Contains(r.names(t, "Day1"), "clip1.mov") || !slices.Contains(r.names(t, "."), "Day1") {
		t.Errorf("the save is not listed: root %v, Day1 %v", r.names(t, "."), r.names(t, "Day1"))
	}
	if !r.wasRequeued(1) {
		t.Error("the volume is not asked what is left")
	}
}

// A full SCAN sees the same volume and must leave the save alone too.
func TestAWaitingSaveSurvivesAFullScan(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
	mine.LocalOnly = true
	r.put(t, mine)
	epoch, err := r.s.CaptureStoreEpoch()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.ScanUpsertBatch([]*Entry{MakeEntry("Final/clip1.mov", false, 1000, peerMtime, 11)}, epoch, nil); err != nil {
		t.Fatal(err)
	}
	r.wantHandle(t, 11, "Day1/clip1.mov", 4242)
	if e := r.s.LookupByPath("Final/clip1.mov"); e == nil || e.Size != 1000 {
		t.Errorf("the volume's name is %+v", e)
	}
}

// waitGone polls until dir does not list name.
func (r *peerRig) waitGone(t *testing.T, dir, name string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); slices.Contains(r.names(t, dir), name); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s still lists %s: %+v", dir, name, r.s.LookupByPath(name))
		}
	}
}

// A teammate renames Day1 while this client has a file in it in hand. When
// that ends, the old name goes, and the file's handle follows the folder.
func TestNoEmptyFolderStaysUnderTheOldName(t *testing.T) {
	fastRetries(t)
	for _, reread := range []bool{true, false} {
		r := newPeerRig(t, openTestStore(t))
		day1(t, r)
		owned := make(chan struct{})
		r.s.SetForegroundOwner(func(p string) bool {
			select {
			case <-owned:
				return false
			default:
				return p == "Day1/sub/clip3.mov"
			}
		})
		volumeAfterRename(r)
		r.rename("Day1", "Day1_selects", 10, true)
		r.want(t, "Day1/sub", "clip3.mov")
		if reread {
			r.read(t, 10, 13, 1)
			r.wantHandle(t, 14, "Day1/sub/clip3.mov", 3000)
		}
		close(owned)
		r.waitGone(t, ".", "Day1")
		r.want(t, ".", "Day10.mov", "Day1_selects")
		r.want(t, "Day1")
		r.want(t, "Day1/sub")
		r.wantHandle(t, 14, "Day1_selects/sub/clip3.mov", 3000)
		r.read(t, 10, 13, 1)
		r.want(t, "Day1_selects/sub", "clip3.mov")
	}
}

// The user deletes the save before its upload: nothing makes the folder again.
// The client that made the stand-in folder can be gone by then.
func TestNoEmptyFolderStaysAfterACancelledSave(t *testing.T) {
	fastRetries(t)
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	upload := MakeEntry("Day1/mine.mov", false, 77, peerMtime, NewSyntheticInode())
	upload.LocalOnly = true
	r.put(t, upload)
	r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/mine.mov" })
	volumeAfterRename(r)
	r.rename("Day1", "Day1_selects", 10, true)
	r.want(t, "Day1", "mine.mov")

	next := newPeerRig(t, r.s) // the process after a restart
	volumeAfterRename(next)
	next.rc.SetSpoolGuard(nil)
	next.rc.resumeLeftovers()
	time.Sleep(5 * attrRetryBase) // the saves are not known yet: nothing goes
	next.want(t, "Day1", "mine.mov")
	r.s.DeleteFromCache("Day1/mine.mov")
	if err := r.s.Delete("Day1/mine.mov"); err != nil {
		t.Fatal(err)
	}
	next.rc.SetSpoolGuard(func(string) bool { return false })
	next.waitGone(t, ".", "Day1")
	next.want(t, ".", "Day10.mov", "Day1_selects")
	if raw, _, _ := r.s.GetMeta(metaKeyLeftoverMoves); raw != "[]" && raw != "null" {
		// The first client may still write its own list; both settle.
		time.Sleep(10 * attrRetryBase)
		if raw, _, _ = r.s.GetMeta(metaKeyLeftoverMoves); raw != "[]" && raw != "null" {
			t.Errorf("still recorded: %s", raw)
		}
	}
}

// A folder this client made in the stand-in is its own and stays.
func TestAStandInFolderWithALocalFolderStays(t *testing.T) {
	fastRetries(t)
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	mine := MakeEntry("Day1/new", true, 0, peerMtime, NewSyntheticInode())
	mine.LocalOnly = true
	r.put(t, mine)
	volumeAfterRename(r)
	r.rename("Day1", "Day1_selects", 10, true)
	time.Sleep(10 * attrRetryBase)
	r.want(t, "Day1", "new")
}

// The save is listed at every moment of the rename, whether the rename comes as
// an event or is found by reading the parent folder.
func TestAWaitingSaveIsNeverUnlisted(t *testing.T) {
	for how, event := range map[string]bool{"event": true, "folder read": false} {
		r := newPeerRig(t, openTestStore(t))
		day1(t, r)
		mine := MakeEntry("Day1/sub/clip3.mov", false, 4242, time.Now(), 14)
		mine.LocalOnly = true
		r.put(t, mine)
		r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/sub/clip3.mov" })
		// A folder read from before the save lands after it.
		epoch, err := r.s.CaptureStoreEpoch()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.ReconcileUpsertBatch([]*Entry{MakeEntry("Day1/sub/clip3.mov", false, 3000, peerMtime, 14)}, epoch); err != nil {
			t.Fatal(err)
		}
		volumeAfterRename(r)
		stop, polled := make(chan struct{}), make(chan int)
		go func() {
			n := 0
			for ; ; n++ {
				select {
				case <-stop:
					polled <- n
					return
				default:
				}
				for _, at := range [][2]string{{".", "Day1"}, {"Day1", "sub"}, {"Day1/sub", "clip3.mov"}} {
					kids, err := r.s.ListChildren(at[0])
					if err != nil || !slices.ContainsFunc(kids, func(e *Entry) bool { return e.Name == at[1] }) {
						t.Errorf("%s: %s does not list %s for a moment (%v)", how, at[0], at[1], err)
						<-stop
						polled <- n
						return
					}
				}
			}
		}()
		time.Sleep(10 * time.Millisecond)
		if event {
			r.rename("Day1", "Day1_selects", 10, true)
			r.drainMoves(t)
		} else {
			r.read(t, 1)
		}
		r.read(t, 10, 13, 1)
		close(stop)
		if n := <-polled; n == 0 {
			t.Errorf("%s: fixture: nothing was polled", how)
		}
		r.want(t, "Day1", "sub")
		r.want(t, "Day1/sub", "clip3.mov")
		r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
		r.want(t, "Day1_selects/sub", "clip3.mov")
		if e := r.s.LookupByInode(13); e == nil || e.Path != "Day1_selects/sub" {
			t.Errorf("%s: the subfolder's handle resolves to %+v", how, e)
		}
	}
}

// The upload of the save ends while the cleanup of the old name asks Redis for
// that name: the answer is an old one, and the save must stay listed.
func TestAnUploadThatEndsDuringTheCleanupStays(t *testing.T) {
	fastRetries(t)
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
	mine.LocalOnly = true
	r.put(t, mine)
	var asked, uploaded atomic.Bool
	r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/clip1.mov" && !uploaded.Load() })
	volumeAfterRename(r)
	read := r.rc.testReadDirRaw
	r.rc.testReadDirRaw = func(inode uint64) (map[string]string, error) {
		listing, err := read(inode)
		if at := r.s.LookupByPath("Day1"); inode == 1 && at != nil && syntheticInode(at.Inode) && asked.CompareAndSwap(false, true) {
			r.list(1, "Day1", 20, true, 0)
			r.list(20, "clip1.mov", 21, false, 4242)
			if err := r.s.ClearLocalOnly("Day1/clip1.mov"); err != nil {
				t.Error(err)
			}
			uploaded.Store(true) // last, as the uploader does
		}
		return listing, err
	}
	r.rename("Day1", "Day1_selects", 10, true)
	for end := time.Now().Add(20 * attrRetryBase); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if !slices.Contains(r.names(t, "."), "Day1") || !slices.Contains(r.names(t, "Day1"), "clip1.mov") {
			t.Fatalf("the uploaded save is not listed: root %v, Day1 %v", r.names(t, "."), r.names(t, "Day1"))
		}
	}
	if !uploaded.Load() {
		t.Error("fixture: the cleanup did not ask")
	}
	r.read(t, 1, 20)
	r.want(t, "Day1", "clip1.mov")
}

// An operation on a file under the old name can end between any two looks of
// the cleanup. The open file keeps its handle whenever that is.
func TestAHandleSurvivesTheCleanupOfTheOldName(t *testing.T) {
	fastRetries(t)
	for k := int64(1); k <= 4; k++ {
		r := newPeerRig(t, openTestStore(t))
		day1(t, r)
		var left atomic.Int64
		left.Store(1 << 40)
		r.s.SetForegroundOwner(func(p string) bool { return p == "Day1/sub/clip3.mov" && left.Add(-1) >= 0 })
		volumeAfterRename(r)
		r.rename("Day1", "Day1_selects", 10, true)
		r.drainMoves(t)
		left.Store(k) // it ends after k more questions
		for end := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Microsecond) {
			e := r.s.LookupByInode(14)
			if e == nil {
				t.Errorf("ended at question %d: the handle of a file that exists resolves to nothing", k)
				break
			}
			if e.Path == "Day1_selects/sub/clip3.mov" && !slices.Contains(r.names(t, "."), "Day1") {
				break
			}
			if time.Now().After(end) {
				t.Errorf("ended at question %d: the handle resolves to %+v, root %v", k, e, r.names(t, "."))
				break
			}
		}
	}
}

// The upload of the save ends before the renamed folder is read again. The
// save's row still has the inode of the version it replaced: that inode must not
// lead a read of the save to the former bytes.
func TestAnUploadBeforeTheRenamedFolderIsReadIsNotTheFormerVersion(t *testing.T) {
	for how, event := range map[string]bool{"event": true, "folder read": false} {
		r := newPeerRig(t, openTestStore(t))
		day1(t, r)
		mine := MakeEntry("Day1/clip1.mov", false, 4242, time.Now(), 11)
		mine.LocalOnly = true
		r.put(t, mine)
		var pending atomic.Bool
		pending.Store(true)
		r.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "Day1/clip1.mov" })
		volumeAfterRename(r)
		if event {
			r.rename("Day1", "Day1_selects", 10, true)
		} else {
			r.read(t, 1)
		}
		r.drainMoves(t)
		if err := r.s.ClearLocalOnly("Day1/clip1.mov"); err != nil {
			t.Fatal(err)
		}
		pending.Store(false)
		if e := r.s.LookupByPath("Day1/clip1.mov"); e == nil || e.Inode != 11 || !r.s.SavedOver(e.Inode, e.Path) {
			t.Errorf("%s: a read of the uploaded save goes to the former version: %+v", how, e)
		}
		r.read(t, 10) // the former version is listed under the new name
		r.want(t, "Day1", "clip1.mov")
		r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	}
}

// A WRITE of this client runs while a teammate's rename of the folder arrives.
// Its row waits at the old path, and nobody may see the new folder without it.
func TestAFolderRenameDuringAWrite(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.list(10, "clip1.mov", 11, false, 1000)
	r.list(10, "clip2.mov", 12, false, 2000)
	r.list(10, "sub", 13, true, 0)
	read, met := r.rc.testReadAttrs, 0
	r.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		if met < 25 { // these reads meet another publication, and bring nothing
			met++
			r.rc.lifecycleMu.Lock()
			r.rc.publicationGeneration++
			r.rc.lifecycleMu.Unlock()
			if met == 5 { // and the connection is checked again
				r.rc.SetBackendQualified(false)
				time.AfterFunc(50*time.Millisecond, func() { r.rc.SetBackendQualified(true) })
			}
		}
		return read(keys)
	}
	var writing atomic.Bool
	writing.Store(true)
	r.s.SetForegroundOwner(func(p string) bool { return writing.Load() && p == "Day1/clip1.mov" })
	r.rename("Day1", "Day1_selects", 10, true)
	r.drainMoves(t)
	if _, whole := r.s.AwaitSubtreeMove("Day1_selects", 0, WaitName, 50*time.Millisecond); whole {
		t.Errorf("the folder is served as %v while a WRITE holds clip1.mov", r.names(t, "Day1_selects"))
	}
	if _, free := r.s.AwaitSubtreeMove("Day1_selects/clip2.mov", 12, WaitRead, 0); !free {
		t.Error("a READ of another file waits for the WRITE")
	}
	writing.Store(false)
	if _, whole := r.s.AwaitSubtreeMove("Day1_selects", 0, WaitName, 5*time.Second); !whole {
		t.Fatal("the rename did not end")
	}
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
}

// Round-4 regression (#3): stand-ins must persist their own synthetic identity so a
// newly created pending directory at the same path cannot inherit an old stand-in or be
// deleted by settlement, and replaced/undone stand-ins must drop stale mappings.
func TestReplacedOrRecreatedStandInDropsStaleMappingsAndKeepsNewPendingDir(t *testing.T) {
	for _, action := range []string{"undo", "replaced", "expired", "recreated-local"} {
		t.Run(action, func(t *testing.T) {
			oldDelay := attrRetryBase
			attrRetryBase = time.Hour
			t.Cleanup(func() { attrRetryBase = oldDelay })
			s, q := newFolderStore(t)
			r := newPeerRig(t, s)
			rc := r.rc
			rc.leftovers.armed = true
			for i, d := range []string{"a", "a/b", "a/b/c"} {
				r.put(t, MakeEntry(d, true, 0, time.Now(), uint64(10+i)))
			}
			e := MakeEntry("a/b/c/l", false, 0, time.Now(), NewSyntheticInode())
			e.LocalOnly = true
			e.Mode = fs.ModeSymlink
			r.put(t, e)
			rc.SetSpoolGuard(func(string) bool { return false })
			rc.standIn("a/b/c", "a/b/z", 12)
			rc.standIn("a/b", "a/y", 11)
			former := rc.standIn("a", "x", 10)
			for i, d := range []string{"a", "a/b", "a/b/c"} {
				if s.FolderBehindStandIn(d) != uint64(10+i) {
					t.Fatalf("not bound %s", d)
				}
			}
			old := s.LookupByPath("a").Inode
			if action == "undo" {
				rc.undoStandIn("a", "x", former)
				if s.FolderNumberQuiet("a") != 10 || s.FolderBehindStandIn("a/b/c") != 12 {
					t.Fatal("undo corrupted inner")
				}
				if f := s.folderOfStandIn(old, false); f != 0 {
					t.Errorf("undo leaves retired synthetic inode %d mapped to %d", old, f)
				}
				return
			}
			if er := s.Delete("a/b/c/l"); er != nil {
				t.Fatal(er)
			}
			if action == "replaced" {
				for i, d := range []string{"a", "a/b", "a/b/c"} {
					r.put(t, MakeEntry(d, true, 0, time.Now(), uint64(40+i)))
				}
			}
			if action == "recreated-local" {
				if er := s.Delete("a/b/c"); er != nil {
					t.Fatal(er)
				}
				fresh := MakeEntry("a/b/c", true, 0, time.Now(), NewSyntheticInode())
				fresh.LocalOnly = true
				if _, er := q.PutPendingDir("a/b/c", fresh.Inode, false); er != nil {
					t.Fatal(er)
				}
				r.put(t, fresh)
				// Restore persisted stand-ins into a fresh cache as on restart.
				s.standsFor.Clear()
				rc.leftovers.loaded = false
				rc.leftovers.list = nil
				rc.loadLeftoversLocked()
				if f := s.FolderBehindStandIn("a/b/c"); f != 0 {
					t.Errorf("new pending directory rebound to old inode %d; fresh=%d", f, fresh.Inode)
				}
			}
			s.standsFor.Range(func(_, v any) bool { v.(*standIn).used.Store(1); return true })
			for i := 0; i < 3; i++ {
				rc.leftovers.armed = true
				rc.settleLeftovers()
			}
			n := 0
			s.standsFor.Range(func(_, v any) bool { n++; return true })
			if action == "recreated-local" {
				dirs, _ := q.ListPendingDirs()
				if s.LookupByPath("a/b/c") == nil {
					t.Errorf("new pending directory removed from mirror, queue=%v", dirs)
				}
				return
			}
			if n != 0 || len(rc.leftovers.list) != 0 {
				t.Errorf("after settlement synthetic mappings=%d leftovers=%+v", n, rc.leftovers.list)
			}
		})
	}
}
