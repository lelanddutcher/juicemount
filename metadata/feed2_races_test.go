package metadata

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- O1: Stale folder reads must never resurrect removed folders or files ----

// Baseline check: removing a RAM-cached folder during try 1 of
// reconcileDir(1) must not resurrect it.
func TestFeed2_O1_RemovedFolderDuringFirstRead(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "gone", feedChild{inode: 30, dir: true})
	l.tree.put(30, "x.mov", feedChild{inode: 31, size: 5})
	l.start()
	l.sees("gone/x.mov", 5)
	st := l.rc.store
	var reads atomic.Int32
	l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		out, err := l.tree.readAttrs(keys)
		if reads.Add(1) == 1 {
			l.tree.del(1, "gone")
			st.DeleteFromCache("gone/x.mov")
			_ = st.Delete("gone/x.mov")
			st.DeleteFromCache("gone")
			if err := st.Delete("gone"); err != nil {
				t.Error(err)
			}
		}
		return out, err
	}
	if err := l.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("gone"); e != nil {
		t.Fatalf("removed folder came back on try 1: %+v (reads=%d)", e, reads.Load())
	}
}

// O1-A: On a busy folder where sibling writes exhaust strict retries
// (folderReadTries=3), the 4th attempt (strict=false) must STILL never
// resurrect a folder removed while the read was in flight.
func TestFeed2_O1_RemovedFolderDoesNotReappearOnFourthTry(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "gone", feedChild{inode: 30, dir: true})
	l.tree.put(30, "x.mov", feedChild{inode: 31, size: 5})
	l.tree.put(1, "sib.mov", feedChild{inode: 32, size: 10})
	l.start()
	l.sees("gone/x.mov", 5)
	l.sees("sib.mov", 10)
	st := l.rc.store
	var reads atomic.Int32
	l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		out, err := l.tree.readAttrs(keys)
		n := reads.Add(1)
		if n <= folderReadTries {
			if err := st.SetSizeExact("sib.mov", 10+int64(n), time.Unix(1700000100+int64(n), 0)); err != nil {
				t.Error(err)
			}
		} else if n == folderReadTries+1 {
			l.tree.del(1, "gone")
			st.DeleteFromCache("gone/x.mov")
			_ = st.Delete("gone/x.mov")
			st.DeleteFromCache("gone")
			if err := st.Delete("gone"); err != nil {
				t.Error(err)
			}
		}
		return out, err
	}
	if err := l.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("gone"); e != nil {
		t.Fatalf("removed folder came back on 4th try (strict=false): %+v (reads=%d)", e, reads.Load())
	}
}

// O1-A2: Even on the 4th try (strict=false) where dirFence is disabled and the
// entry did not exist before the read (from[path] is zero), an ABA create and
// delete during that read must be caught by deleteFence and never resurrected.
func TestFeed2_O1_CreatedAndRemovedOnFourthTry(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "sib.mov", feedChild{inode: 32, size: 10})
	l.start()
	l.sees("sib.mov", 10)
	st := l.rc.store
	var dirReads atomic.Int32
	l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		if d == 1 && dirReads.Add(1) == folderReadTries+1 {
			// On try 4 (strict=false), create "ephemeral" right after CaptureDirFence.
			l.tree.put(1, "ephemeral", feedChild{inode: 41, dir: true})
			if err := st.Insert(MakeEntry("ephemeral", true, 0, time.Unix(1700000100, 0), 41)); err != nil {
				t.Error(err)
			}
		}
		return l.tree.readDir(d)
	}
	var attrReads atomic.Int32
	l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		out, err := l.tree.readAttrs(keys)
		n := attrReads.Add(1)
		if n <= folderReadTries {
			if err := st.SetSizeExact("sib.mov", 10+int64(n), time.Unix(1700000100+int64(n), 0)); err != nil {
				t.Error(err)
			}
		} else if n == folderReadTries+1 {
			// Delete "ephemeral" before upsert on try 4 (ABA with zero from[path]).
			l.tree.del(1, "ephemeral")
			st.DeleteFromCache("ephemeral")
			if err := st.Delete("ephemeral"); err != nil {
				t.Error(err)
			}
		}
		return out, err
	}
	if err := l.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("ephemeral"); e != nil {
		t.Fatalf("created-and-removed folder came back on 4th try (strict=false): %+v (reads=%d)", e, attrReads.Load())
	}
}

// O1-B: A folder or file created and deleted while a single reconcileDir is in
// flight (ABA) must not be resurrected even on try 1.
func TestFeed2_O1_CreatedAndRemovedDuringFolderRead(t *testing.T) {
	for _, isDir := range []bool{true, false} {
		name := "file"
		if isDir {
			name = "dir"
		}
		t.Run(name, func(t *testing.T) {
			l := newFeedLab(t)
			l.start()
			st := l.rc.store
			var dirReads atomic.Int32
			l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
				if d == 1 && dirReads.Add(1) == 1 {
					l.tree.put(1, "ephemeral", feedChild{inode: 40, dir: isDir, size: 7})
					if err := st.Insert(MakeEntry("ephemeral", isDir, 7, time.Unix(1700000100, 0), 40)); err != nil {
						t.Error(err)
					}
				}
				return l.tree.readDir(d)
			}
			var attrReads atomic.Int32
			l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
				out, err := l.tree.readAttrs(keys)
				if attrReads.Add(1) == 1 {
					l.tree.del(1, "ephemeral")
					st.DeleteFromCache("ephemeral")
					if err := st.Delete("ephemeral"); err != nil {
						t.Error(err)
					}
				}
				return out, err
			}
			if err := l.rc.reconcileDir(1); err != nil {
				t.Fatal(err)
			}
			if e := st.LookupByPath("ephemeral"); e != nil {
				t.Fatalf("created-and-removed %s came back: %+v (dirReads=%d)", name, e, dirReads.Load())
			}
		})
	}
}

// O1-C: A folder evicted from the RAM cache and deleted from SQLite during a
// folder read must not be resurrected.
func TestFeed2_O1_EvictedRemovedFolderDoesNotComeBack(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(1, "gone", feedChild{inode: 30, dir: true})
	l.start()
	l.sees("gone", 0)
	st := l.rc.store
	st.DeleteFromCache("gone")
	var reads atomic.Int32
	l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		out, err := l.tree.readAttrs(keys)
		if reads.Add(1) == 1 {
			l.tree.del(1, "gone")
			if err := st.Delete("gone"); err != nil {
				t.Error(err)
			}
		}
		return out, err
	}
	if err := l.rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("gone"); e != nil {
		t.Fatalf("RAM-evicted removed folder came back: %+v (reads=%d)", e, reads.Load())
	}
}

// ---- O2: A save that finishes during a folder read or SCAN must never revert ----

// O2-A: A save finishes while reconcileDir is reading its folder. Both with and
// without attr push (file events), the row must never revert to the server's
// pre-upload size.
func TestFeed2_O2_SaveEndsDuringFolderRead(t *testing.T) {
	for _, attrPush := range []bool{true, false} {
		t.Run(fmt.Sprintf("attr_push=%v", attrPush), func(t *testing.T) {
			if !attrPush {
				t.Setenv("JM_METADATA_ATTR_PUSH", "0")
			}
			l := newFeedLab(t)
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
			var pending atomic.Bool
			l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
			l.start()
			l.sees("media/edited.mov", 50)
			st := l.rc.store
			pending.Store(true)
			if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
				t.Fatal(err)
			}
			var reads atomic.Int32
			l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
				out, err := l.tree.readAttrs(keys) // reads server's old size=50
				if reads.Add(1) == 1 {
					// Upload finishes now: server has 5555, pending clears.
					l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 5555, mtime: 1700000101})
					pending.Store(false)
				}
				return out, err
			}
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 {
				t.Fatalf("right after reconcileDir: size=%d, want 5555", e.Size)
			}
			time.Sleep(attrRetryBase + 200*time.Millisecond)
			if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 {
				t.Fatalf("after follow-up window: size=%d, want 5555", e.Size)
			}
		})
	}
}

// O2-B: If a save is cancelled/abandoned during reconcileDir while the server
// has a teammate's newer version (777), the stale pre-read (50) must not land
// immediately, and the follow-up refresh must converge to the server's 777.
func TestFeed2_O2_SaveAbandonedDuringFolderReadConverges(t *testing.T) {
	for _, attrPush := range []bool{true, false} {
		t.Run(fmt.Sprintf("attr_push=%v", attrPush), func(t *testing.T) {
			if !attrPush {
				t.Setenv("JM_METADATA_ATTR_PUSH", "0")
			}
			l := newFeedLab(t)
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
			var pending atomic.Bool
			l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
			l.start()
			l.sees("media/edited.mov", 50)
			st := l.rc.store
			pending.Store(true)
			if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
				t.Fatal(err)
			}
			var reads atomic.Int32
			l.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
				out, err := l.tree.readAttrs(keys) // old 50
				if reads.Add(1) == 1 {
					// Save given up; server holds teammate's 777.
					l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 777, mtime: 1700000200})
					pending.Store(false)
				}
				return out, err
			}
			if err := l.rc.reconcileDir(10); err != nil {
				t.Fatal(err)
			}
			if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size == 50 {
				t.Fatalf("stale pre-upload size 50 landed right after reconcileDir: %+v", e)
			}
			l.sees("media/edited.mov", 777)
		})
	}
}

// O2-C: A save finishes while a full SCAN (syncMetadata) is reading Redis.
func TestFeed2_O2_SaveEndsDuringFullScan(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	var pending atomic.Bool
	l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
	l.start()
	l.sees("media/edited.mov", 50)
	st := l.rc.store
	pending.Store(true)
	if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	var tripped atomic.Bool
	l.onScan(func(int32) {
		if tripped.CompareAndSwap(false, true) {
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 5555, mtime: 1700000101})
			pending.Store(false)
		}
	})
	if err := l.rc.syncMetadata(); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 {
		t.Fatalf("right after full SCAN: size=%d, want 5555", e.Size)
	}
}

// ---- O3: Teammate renames a folder holding an unsent save ----

// O3-A: A local_only=0 unsent save (edit of an existing file) must keep its
// stand-in folder listed continuously during a peer folder rename and record
// SavedOver before the renamed folder is read.
func TestFeed2_O3_LocalOnlyFalseStandInAndSavedOver(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	var pending atomic.Bool
	l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
	l.start()
	l.sees("media/edited.mov", 50)
	st := l.rc.store
	pending.Store(true)
	if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	l.tree.del(1, "media")
	l.tree.put(1, "renamed", feedChild{inode: 10, dir: true})
	l.rc.lifecycleMu.Lock()
	l.rc.store.replacementObservationMu.Lock()
	former := l.rc.standIn("media", "renamed", 10)
	l.rc.store.replacementObservationMu.Unlock()
	l.rc.lifecycleMu.Unlock()
	if len(former) == 0 {
		t.Fatal("standIn missed local_only=0 unsent save: folder media would vanish during move")
	}
	if !st.SavedOver(16, "media/edited.mov") {
		t.Fatal("standIn did not mark SavedOver for local_only=0 unsent save")
	}
	if got := st.FolderNumberQuiet("media"); got != 10 {
		t.Fatalf("FolderNumberQuiet(media)=%d, want 10", got)
	}
}

// O3-B: A full SCAN discovering a peer folder rename while an unsent save waits
// inside the folder must keep a stand-in folder at the old path (pointing to
// the renamed folder inode) so the unsent save stays reachable and follows.
func TestFeed2_O3_UnsentSaveInRenamedFolderFullScan(t *testing.T) {
	for _, localOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("local_only=%v", localOnly), func(t *testing.T) {
			l := newFeedLab(t)
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
			var pending atomic.Bool
			l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
			l.start()
			l.sees("media/edited.mov", 50)
			st := l.rc.store
			pending.Store(true)
			if localOnly {
				e := MakeEntry("media/edited.mov", false, 5555, time.Unix(1700000101, 0), 16)
				e.LocalOnly = true
				if err := st.Insert(e); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
					t.Fatal(err)
				}
			}
			l.tree.del(1, "media")
			l.tree.put(1, "renamed", feedChild{inode: 10, dir: true})
			if err := l.rc.syncMetadata(); err != nil {
				t.Fatal(err)
			}
			kids, err := st.ListChildren(".")
			if err != nil {
				t.Fatal(err)
			}
			var rootNames []string
			for _, k := range kids {
				rootNames = append(rootNames, k.Name)
			}
			if !slices.Contains(rootNames, "media") || !slices.Contains(rootNames, "renamed") {
				t.Fatalf("root children = %v, want both media (stand-in) and renamed", rootNames)
			}
			if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 || e.Inode != 16 {
				t.Fatalf("media/edited.mov = %+v, want size=5555 inode=16", e)
			}
			if got := st.FolderNumberQuiet("media"); got != 10 {
				t.Fatalf("FolderNumberQuiet(media) = %d, want 10 (for folder_follow)", got)
			}
			if !st.SavedOver(16, "media/edited.mov") {
				t.Fatal("SavedOver(16, media/edited.mov) = false, want true")
			}
			if e := st.LookupByPath("renamed/edited.mov"); e == nil || e.Size != 50 || !syntheticInode(e.Inode) {
				t.Fatalf("renamed/edited.mov = %+v, want former version size=50 with synthetic inode", e)
			}
		})
	}
}

// O3-C: An unsent save whose mirror row was evicted from RAM (only in SQLite)
// must still keep its inode when the renamed folder is read (saveHolds must not
// let the renamed path steal inode 16).
func TestFeed2_O3_EvictedUnsentSaveKeepsInodeOnRenamedFolderRead(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	var pending atomic.Bool
	l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
	l.start()
	l.sees("media/edited.mov", 50)
	st := l.rc.store
	pending.Store(true)
	if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	// Simulate RAM cache pressure eviction of media/edited.mov (row stays in SQLite).
	st.cacheEvicted.Store(true)
	st.mu.Lock()
	if e := st.pathCache["media/edited.mov"]; e != nil {
		st.removeFromChildrenIdx(e)
		if st.inodeCache[e.Inode] == e {
			delete(st.inodeCache, e.Inode)
		}
		delete(st.pathCache, "media/edited.mov")
	}
	st.mu.Unlock()

	if !st.saveHolds(16, "renamed/edited.mov") {
		t.Fatal("saveHolds returned false for RAM-evicted unsent save: renamed path would steal inode 16")
	}
}

// O3-D: leaveUnsentSaves must also guard by inode/identity when an entry with
// a real inode matching a pending save at another path arrives directly.
func TestFeed2_O3_LeaveUnsentSavesGuardsByInode(t *testing.T) {
	st := openTestStore(t)
	rc := &RedisClient{store: st, stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	defer rc.unsentRows.stop()
	rc.unsentRows.every = time.Hour

	if err := st.Insert(MakeEntry("media", true, 0, time.Unix(1700000000, 0), 10)); err != nil {
		t.Fatal(err)
	}
	if err := st.Insert(MakeEntry("media/edited.mov", false, 5555, time.Unix(1700000101, 0), 16)); err != nil {
		t.Fatal(err)
	}
	rc.SetUploadProbe(func(p string) bool { return p == "media/edited.mov" })

	incoming := []*Entry{
		MakeEntry("renamed/edited.mov", false, 50, time.Unix(1700000000, 0), 16),
		MakeEntry("renamed/other.mov", false, 100, time.Unix(1700000000, 0), 17),
	}
	kept := rc.leaveUnsentSaves(incoming)
	if len(kept) != 1 || kept[0].Path != "renamed/other.mov" {
		t.Fatalf("leaveUnsentSaves kept %+v, want only renamed/other.mov (must leave out real-inode collision with unsent save)", kept)
	}
}

// O3-E: A local_only=0 unsent save is never unlisted at any instant during a
// teammate's folder rename (via either event channel or folder read).
func TestFeed2_O3_LocalOnlyFalseNeverUnlistedDuringRename(t *testing.T) {
	for how, viaEvent := range map[string]bool{"event": true, "folder_read": false} {
		t.Run(how, func(t *testing.T) {
			r := newPeerRig(t, openTestStore(t))
			day1(t, r)
			if err := r.s.SetSizeExact("Day1/sub/clip3.mov", 4242, time.Now()); err != nil {
				t.Fatal(err)
			}
			r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/sub/clip3.mov" })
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
							t.Errorf("%s: %s did not list %s during rename (%v)", how, at[0], at[1], err)
							<-stop
							polled <- n
							return
						}
					}
				}
			}()
			time.Sleep(10 * time.Millisecond)
			if viaEvent {
				r.rename("Day1", "Day1_selects", 10, true)
				r.drainMoves(t)
			} else {
				r.read(t, 1)
			}
			r.read(t, 10, 13, 1)
			close(stop)
			if n := <-polled; n == 0 {
				t.Fatalf("%s: poller ran 0 iterations", how)
			}
			r.wantHandle(t, 14, "Day1/sub/clip3.mov", 4242)
		})
	}
}

// O2-D: Full SCAN with SetUploadList wired (the production O(active uploads)
// path) must protect a save that ends mid-SCAN without scanning all mirror rows.
func TestFeed2_O2_SaveEndsDuringFullScanWithUploadList(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 50})
	var pending atomic.Bool
	l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
	l.rc.SetUploadProbe(func(p string) bool { return pending.Load() && p == "media/edited.mov" })
	l.rc.SetUploadList(func() []string {
		if pending.Load() {
			return []string{"media/edited.mov"}
		}
		return nil
	})
	l.start()
	l.sees("media/edited.mov", 50)
	st := l.rc.store
	pending.Store(true)
	if err := st.SetSizeExact("media/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	var tripped atomic.Bool
	l.onScan(func(int32) {
		if tripped.CompareAndSwap(false, true) {
			l.tree.put(10, "edited.mov", feedChild{inode: 16, size: 5555, mtime: 1700000101})
			pending.Store(false)
		}
	})
	if err := l.rc.syncMetadata(); err != nil {
		t.Fatal(err)
	}
	if e := st.LookupByPath("media/edited.mov"); e == nil || e.Size != 5555 {
		t.Fatalf("right after full SCAN (with SetUploadList): size=%d, want 5555", e.Size)
	}
}

// O3-F: Nested renamed folder during full SCAN keeps both stand-in ancestors
// and survives subsequent SCAN prune cycles.
func TestFeed2_O3_NestedRenamedFolderSurvivesFullScanAndPrune(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "sub", feedChild{inode: 12, dir: true})
	l.tree.put(12, "edited.mov", feedChild{inode: 16, size: 50})
	var pending atomic.Bool
	l.rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "media/sub/edited.mov" })
	l.start()
	l.sees("media/sub/edited.mov", 50)
	st := l.rc.store
	pending.Store(true)
	if err := st.SetSizeExact("media/sub/edited.mov", 5555, time.Unix(1700000101, 0)); err != nil {
		t.Fatal(err)
	}
	l.tree.del(1, "media")
	l.tree.put(1, "renamed", feedChild{inode: 10, dir: true})
	for i := 0; i < PruneThreshold+2; i++ {
		if err := l.rc.syncMetadata(); err != nil {
			t.Fatalf("syncMetadata %d: %v", i, err)
		}
	}
	if e := st.LookupByPath("media/sub/edited.mov"); e == nil || e.Size != 5555 || e.Inode != 16 {
		t.Fatalf("after %d SCANs: media/sub/edited.mov = %+v, want size=5555 inode=16", PruneThreshold+2, e)
	}
	if got := st.FolderNumberQuiet("media"); got != 10 {
		t.Fatalf("FolderNumberQuiet(media) = %d, want 10", got)
	}
	if got := st.FolderNumberQuiet("media/sub"); got != 12 {
		t.Fatalf("FolderNumberQuiet(media/sub) = %d, want 12", got)
	}
	if e := st.LookupByPath("renamed/sub/edited.mov"); e == nil || e.Size != 50 || !syntheticInode(e.Inode) {
		t.Fatalf("renamed/sub/edited.mov = %+v, want former version size=50 with synthetic inode", e)
	}
}

// ---- Busy-volume re-read measurement ----

// Measures total Redis readDir calls for reconciling "media" repeatedly while
// an unrelated folder "other" is continuously mutated, for both a small folder
// and a multi-chunk (>500 files) folder. Disables background attr push so only
// the folder-read fence's interaction with unrelated volume traffic is measured.
func TestFeed2_BusyVolumeReReadCount(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files int
		calls int
	}{
		{"small_folder_10", 10, 25},
		{"multichunk_folder_650", 650, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JM_METADATA_ATTR_PUSH", "0")
			l := newFeedLab(t)
			l.tree.put(1, "other", feedChild{inode: 20, dir: true})
			for i := 0; i < tc.files; i++ {
				l.tree.put(10, fmt.Sprintf("f%04d.mov", i), feedChild{inode: uint64(1000 + i), size: 100})
			}
			l.start()
			l.sees("media/f0000.mov", 100)

			var dirReads atomic.Int32
			l.rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
				if d == 10 {
					dirReads.Add(1)
					time.Sleep(time.Millisecond)
				}
				return l.tree.readDir(d)
			}

			// Hammer an unrelated folder ("other") continuously while reconciling "media".
			stop := make(chan struct{})
			var wg sync.WaitGroup
			var otherWrites atomic.Int64
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := int64(1); ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					p := fmt.Sprintf("other/w%d.mov", i%20)
					_ = l.rc.store.Insert(MakeEntry(p, false, i, time.Unix(1700000000+i, 0), uint64(50000+i%20)))
					otherWrites.Add(1)
				}
			}()

			wantCalls := int32(tc.calls)
			for i := 0; i < tc.calls; i++ {
				// Change 1 file (or 521 files on multichunk) so upserts actually run.
				l.tree.put(10, "f0000.mov", feedChild{inode: 1000, size: int64(200 + i), mtime: 1700000100 + int64(i)})
				if tc.files > 500 {
					// Touch >500 entries so applyReconcileUpsertsOwnedDir executes 2 chunks.
					for j := 1; j <= 520; j++ {
						l.tree.put(10, fmt.Sprintf("f%04d.mov", j), feedChild{inode: uint64(1000 + j), size: int64(200 + i), mtime: 1700000100 + int64(i)})
					}
				}
				if err := l.rc.reconcileDir(10); err != nil {
					close(stop)
					wg.Wait()
					t.Fatalf("reconcileDir call %d: %v", i, err)
				}
			}
			close(stop)
			wg.Wait()

			gotReads := dirReads.Load()
			extra := gotReads - wantCalls
			t.Logf("%s: reconcile_calls=%d total_dir_reads=%d extra_rereads=%d other_writes=%d",
				tc.name, wantCalls, gotReads, extra, otherWrites.Load())
			if extra > 0 {
				t.Errorf("%s: excessive extra folder re-reads on busy volume: got %d extra reads (%d total for %d calls)",
					tc.name, extra, gotReads, wantCalls)
			}
		})
	}
}
