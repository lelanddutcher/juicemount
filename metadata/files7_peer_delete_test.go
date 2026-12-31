package metadata

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// FILES-7: an uploaded regular file keeps LocalOnly=true until a folder read
// observes it on Redis. If a peer deletes the file before that listing runs,
// scopedPrune must prune the row once the spool no longer keeps the name and
// the row has not changed since before the listing was requested. Pending
// saves, LocalOnly directories, LocalOnly symlinks, rows changed during the
// listing, and stores without a spool guard must still be preserved.
func TestScopedPruneRemovesUploadedLocalOnlyRegularFile(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "in"), 0o755); err != nil {
		t.Fatal(err)
	}
	rc := &RedisClient{store: store, fuseRoot: root, connected: true}
	add := func(name string, isDir bool, mode os.FileMode, ino uint64, localOnly bool) {
		t.Helper()
		e := MakeEntry("in/"+name, isDir, 16384, time.Now(), ino)
		e.Mode = mode
		e.LocalOnly = localOnly
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	add("kept.mov", false, 0o644, 10, false)
	add("f0020", false, 0o644, 1<<63|11, true)       // uploaded, LocalOnly still set, peer deleted
	add("waits.mov", false, 0o644, 1<<63|12, true)   // still waiting in spool
	add("written.mov", false, 0o644, 1<<63|13, true) // changes while listing is in flight
	add("pending_dir", true, 0o755|os.ModeDir, 1<<63|14, true)
	add("pending_link", false, 0o644|os.ModeSymlink, 1<<63|15, true)

	rows, err := store.ListChildren("in")
	if err != nil {
		t.Fatal(err)
	}
	from := make(map[string]MirrorToken, len(rows))
	for _, e := range rows {
		from[e.Path] = e.Version
	}
	// Simulate an upload finishing and a new file being created while HGETALL was in flight.
	if err := store.SetSizeExact("in/written.mov", 32768, time.Now()); err != nil {
		t.Fatal(err)
	}
	add("new.mov", false, 0o644, 1<<63|16, true)

	listing := map[string]struct{}{"kept.mov": {}}
	checkLeft := func(when string, want ...string) {
		t.Helper()
		token := rc.scanToken()
		if _, _, err := rc.scopedPruneOwned("in", listing, &token, from); err != nil {
			t.Fatal(err)
		}
		kids, err := store.ListChildren("in")
		if err != nil {
			t.Fatal(err)
		}
		got := make(map[string]bool, len(kids))
		for _, e := range kids {
			got[e.Name] = true
		}
		if len(got) != len(want) {
			t.Errorf("%s: rows %v, want %v", when, got, want)
		}
		for _, n := range want {
			if !got[n] {
				t.Errorf("%s: %s was wrongly dropped", when, n)
			}
		}
	}

	// Without a spool guard nobody knows which local rows still wait.
	checkLeft("no spool guard", "kept.mov", "f0020", "waits.mov", "written.mov", "pending_dir", "pending_link", "new.mov")

	// With the spool guard wired, only f0020 is an uploaded, unchanged regular
	// file absent from Redis and FUSE — it must be pruned while everything else stays.
	rc.SetSpoolGuard(func(p string) bool { return p == "in/waits.mov" })
	checkLeft("with spool guard", "kept.mov", "waits.mov", "written.mov", "pending_dir", "pending_link", "new.mov")
}

// Regular file uploads that finish while an older HGETALL listing is in flight
// must NEVER be pruned, even on a mountless/direct engine where Layer A FUSE
// Lstat does not run (fuseRoot == "").
func TestRegularUploadsThatEndUnderAnOldListingKeepTheirRows(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// Empty fuseRoot mimics direct engine (no FUSE Lstat safety net).
	rc := &RedisClient{store: store, connected: true}
	var mu sync.Mutex
	waits, server := map[string]bool{}, map[string]struct{}{}
	rc.SetSpoolGuard(func(p string) bool { mu.Lock(); defer mu.Unlock(); return waits[p] })

	const files = 80
	judged, underOldListing := 0, 0
	for round := 0; judged < 2000; round++ {
		dir := "d" + strconv.Itoa(round)
		clear(server)
		names := make([]string, files)
		for i := range names {
			names[i] = "f" + strconv.Itoa(i)
			e := MakeEntry(dir+"/"+names[i], false, 0, time.Now(), uint64(1<<63|uint64(round*files+i+1)))
			e.LocalOnly = true
			mu.Lock()
			waits[e.Path] = true
			mu.Unlock()
			if err := store.Insert(e); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, n := range names {
				mu.Lock()
				server[n] = struct{}{}
				mu.Unlock()
				if err := store.SetSizeExact(dir+"/"+n, 4096, time.Now()); err != nil {
					t.Error(err)
				}
				mu.Lock()
				delete(waits, dir+"/"+n)
				mu.Unlock()
			}
		}()
		for ended := false; !ended; {
			select {
			case <-done:
				ended = true
			default:
			}
			rows, err := store.ListChildren(dir)
			if err != nil {
				t.Fatal(err)
			}
			from := make(map[string]MirrorToken, len(rows))
			for _, e := range rows {
				from[e.Path] = e.Version
			}
			mu.Lock()
			listing := maps.Clone(server)
			mu.Unlock()
			judged += len(rows) - len(listing)
			time.Sleep(100 * time.Microsecond)
			mu.Lock()
			underOldListing += len(server) - len(listing)
			mu.Unlock()
			token := rc.scanToken()
			if _, _, err := rc.scopedPruneOwned(dir, listing, &token, from); err != nil && !errors.Is(err, ErrMirrorConflict) {
				t.Fatal(err)
			}
		}
		if rows, _ := store.ListChildren(dir); len(rows) != files {
			t.Fatalf("round %d: %d of %d rows dropped under stale listing", round, files-len(rows), files)
		}
	}
	if underOldListing == 0 {
		t.Fatal("test did not exercise uploads ending under an old listing")
	}
}

// FILES-7 subtree case: peer deletes folder `proj/in` right after `proj/in/f0020`
// finished uploading (LocalOnly=true, !guard). If reconcileDir runs on `proj`
// before `proj/in`, `proj/in` is spared on pass 1 while requeuing `proj/in` and
// `proj`; reconciling `proj/in` prunes `f0020`, and reconciling `proj` prunes `in`.
func TestScopedPruneSubtreeRequeuesUploadedLocalOnlyDescendant(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now()
	proj := MakeEntry("proj", true, 0, now, 57432)
	inDir := MakeEntry("proj/in", true, 0, now, 57433)
	f20 := MakeEntry("proj/in/f0020", false, 16384, now, 1<<63|20)
	f20.LocalOnly = true
	for _, e := range []*Entry{proj, inDir, f20} {
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}

	rc := &RedisClient{
		store:     store,
		connected: true,
		stopCh:    make(chan struct{}),
		testReadDirRaw: func(uint64) (map[string]string, error) {
			return map[string]string{}, nil // peer deleted proj/in and its children
		},
		testReadAttrs: func(keys []string) ([]interface{}, error) {
			return make([]interface{}, len(keys)), nil
		},
	}
	defer close(rc.stopCh)
	rc.SetSpoolGuard(func(string) bool { return false })

	oldBase := attrRetryBase
	attrRetryBase = 10 * time.Millisecond
	defer func() { attrRetryBase = oldBase }()

	var mu sync.Mutex
	requeued := map[uint64]int{}
	dirFn := requeueFunc(func(ino uint64) {
		mu.Lock()
		requeued[ino]++
		mu.Unlock()
	})
	rc.keyspaceRequeue.Store(&dirFn)

	if err := rc.reconcileDir(57432); err != nil {
		t.Fatalf("reconcileDir(proj): %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		hasIn, hasProj := requeued[57433] > 0, requeued[57432] > 0
		mu.Unlock()
		if hasIn && hasProj {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			t.Fatalf("expected requeue of both proj/in (57433) and proj (57432), got %v", requeued)
			mu.Unlock()
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := rc.reconcileDir(57433); err != nil {
		t.Fatalf("reconcileDir(proj/in): %v", err)
	}
	if got := store.LookupByPath("proj/in/f0020"); got != nil {
		t.Fatalf("ghost proj/in/f0020 survived reconcileDir(proj/in): %+v", got)
	}
	if err := rc.reconcileDir(57432); err != nil {
		t.Fatalf("second reconcileDir(proj): %v", err)
	}
	if got := store.LookupByPath("proj/in"); got != nil {
		t.Fatalf("deleted folder proj/in survived second reconcileDir(proj): %+v", got)
	}
}

// FILES-7 pub/sub and upsert-race coverage:
//  1. A peer delete dropped while ForegroundOwned (even with attrRequeue live)
//     must requeue its parent folder so reconcileDir prunes it after release.
//  2. A peer delete dropped while savePending must schedule readAfterSave so
//     once the upload finishes, the folder is re-read and the deleted file is pruned.
//  3. A stale reconcileDir that observed the upload before the peer delete must
//     NOT resurrect the file after applyEvent("delete") removed it.
func TestPeerDeleteDuringUploadBookkeepingWins(t *testing.T) {
	t.Run("foreground_owned_delete_requeues_folder_with_attr_push_live", func(t *testing.T) {
		store, err := Open(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		now := time.Now()
		if err := store.Insert(MakeEntry("in", true, 0, now, 70)); err != nil {
			t.Fatal(err)
		}
		f := MakeEntry("in/f0020", false, 16384, now, 1<<63|71)
		f.LocalOnly = true
		if err := store.Insert(f); err != nil {
			t.Fatal(err)
		}

		rc := &RedisClient{store: store, stopCh: make(chan struct{})}
		defer close(rc.stopCh)
		oldBase := attrRetryBase
		attrRetryBase = 10 * time.Millisecond
		defer func() { attrRetryBase = oldBase }()

		var mu sync.Mutex
		var dirs []uint64
		dirFn := requeueFunc(func(ino uint64) { mu.Lock(); dirs = append(dirs, ino); mu.Unlock() })
		attrFn := requeueFunc(func(uint64) {})
		rc.keyspaceRequeue.Store(&dirFn)
		rc.attrRequeue.Store(&attrFn) // production: both d-key and i-key feeds are live

		store.SetForegroundOwner(func(p string) bool { return p == "in/f0020" })
		rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/f0020", Inode: 71})

		deadline := time.Now().Add(2 * time.Second)
		for {
			mu.Lock()
			n := len(dirs)
			mu.Unlock()
			if n > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("peer delete dropped under ForegroundOwned with attrRequeue live did not requeue parent folder")
			}
			time.Sleep(5 * time.Millisecond)
		}
	})

	t.Run("save_pending_delete_triggers_read_after_save", func(t *testing.T) {
		pin.ResetFUSEIdentityForTest()
		store, err := Open(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		now := time.Now()
		if err := store.Insert(MakeEntry("in", true, 0, now, 80)); err != nil {
			t.Fatal(err)
		}
		f := MakeEntry("in/f0020", false, 16384, now, 1<<63|81)
		f.LocalOnly = true
		if err := store.Insert(f); err != nil {
			t.Fatal(err)
		}

		var pending atomic.Bool
		pending.Store(true)
		rc := &RedisClient{
			store:      store,
			connected:  true,
			stopCh:     make(chan struct{}),
			unsentRows: unsentRows{every: 15 * time.Millisecond},
			testReadDirRaw: func(uint64) (map[string]string, error) {
				return map[string]string{}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				return make([]interface{}, len(keys)), nil
			},
		}
		defer func() {
			rc.unsentRows.stop()
			close(rc.stopCh)
		}()
		rc.SetSpoolGuard(func(p string) bool { return pending.Load() && p == "in/f0020" })
		oldBase := attrRetryBase
		attrRetryBase = 10 * time.Millisecond
		defer func() { attrRetryBase = oldBase }()

		var mu sync.Mutex
		var requeuedAfterDone bool
		dirFn := requeueFunc(func(ino uint64) {
			if ino == 80 && !pending.Load() {
				mu.Lock()
				requeuedAfterDone = true
				mu.Unlock()
			}
		})
		rc.keyspaceRequeue.Store(&dirFn)

		// Peer delete arrives while the save is still pending in spool.
		rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/f0020", Inode: 81})
		// A reconcileDir that runs before the save finishes must spare it.
		if err := rc.reconcileDir(80); err != nil {
			t.Fatal(err)
		}
		if store.LookupByPath("in/f0020") == nil {
			t.Fatal("pending save was prematurely pruned")
		}

		// Now the upload finishes: spool guard drops, LocalOnly is still true.
		pending.Store(false)
		deadline := time.Now().Add(2 * time.Second)
		for {
			mu.Lock()
			ok := requeuedAfterDone
			mu.Unlock()
			if ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("parent folder was not re-read after pending save finished following a peer delete")
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := rc.reconcileDir(80); err != nil {
			t.Fatal(err)
		}
		if got := store.LookupByPath("in/f0020"); got != nil {
			t.Fatalf("ghost in/f0020 survived reconcileDir after upload finished: %+v", got)
		}
	})

	t.Run("stale_upload_reconcile_does_not_resurrect_peer_delete", func(t *testing.T) {
		store, err := Open(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		now := time.Now()
		if err := store.Insert(MakeEntry("in", true, 0, now, 90)); err != nil {
			t.Fatal(err)
		}
		f := MakeEntry("in/f0020", false, 16384, now, 91)
		f.LocalOnly = true
		if err := store.Insert(f); err != nil {
			t.Fatal(err)
		}

		var rc *RedisClient
		var deletedOnce atomic.Bool
		rc = &RedisClient{
			store:     store,
			connected: true,
			stopCh:    make(chan struct{}),
			testReadDirRaw: func(uint64) (map[string]string, error) {
				if deletedOnce.CompareAndSwap(false, true) {
					// First read saw the upload's own HSET just before peer deleted it.
					return map[string]string{"f0020": dirChildValue(91)}, nil
				}
				return map[string]string{}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				// Peer delete arrives right after HGETALL, before reconcileDir upserts!
				rc.applyEvent(MetadataEvent{Op: "delete", Path: "in/f0020", Inode: 91})
				out := make([]interface{}, len(keys))
				for i, k := range keys {
					if k == "i91" {
						out[i] = string(encodeTestAttr(now.Unix(), 16384))
					}
				}
				return out, nil
			},
		}
		defer close(rc.stopCh)
		rc.SetSpoolGuard(func(string) bool { return false })

		if err := rc.reconcileDir(90); err != nil {
			t.Fatalf("reconcileDir: %v", err)
		}
		if got := store.LookupByPath("in/f0020"); got != nil {
			t.Fatalf("stale upload reconcileDir resurrected peer-deleted in/f0020: %+v", got)
		}
	})
}

// FILES-7 full-SCAN coverage: localFileMayGo includes uploaded LocalOnly regular
// files in the SCAN prune candidate pool when the spool guard is wired, while
// excluding pending saves, directories, symlinks, and guard-less stores.
func TestLocalFileMayGoClassification(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store}
	now := time.Now()
	uploaded := MakeEntry("in/f0020", false, 16384, now, 1<<63|1)
	uploaded.LocalOnly = true
	pending := MakeEntry("in/waits", false, 16384, now, 1<<63|2)
	pending.LocalOnly = true
	dir := MakeEntry("in/sub", true, 0, now, 1<<63|3)
	dir.LocalOnly = true
	link := MakeEntry("in/lnk", false, 0, now, 1<<63|4)
	link.Mode = 0o644 | os.ModeSymlink
	link.LocalOnly = true

	// Without spool guard: never prune LocalOnly regular files.
	if rc.localFileMayGo(uploaded) {
		t.Fatal("localFileMayGo returned true without a spool guard")
	}
	rc.SetSpoolGuard(func(p string) bool { return p == "in/waits" })
	if !rc.localFileMayGo(uploaded) {
		t.Error("localFileMayGo returned false for uploaded, non-pending LocalOnly regular file")
	}
	if rc.localFileMayGo(pending) {
		t.Error("localFileMayGo returned true for spool-pending file")
	}
	if rc.localFileMayGo(dir) {
		t.Error("localFileMayGo returned true for LocalOnly directory")
	}
	if rc.localFileMayGo(link) {
		t.Error("localFileMayGo returned true for LocalOnly symlink")
	}
}

// FILES-7 review regression: SCAN-ladder pruning in syncMetadata must still
// prune deleted non-LocalOnly "._" directories and symlinks (localFileMayGo
// only gates LocalOnly entries and regular AppleDouble files, never
// non-LocalOnly dirs/symlinks).
func TestFullScanPrunesNonLocalOnlyAppleDoubleDirAndSymlink(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	l := newFeedLab(t)
	l.start()
	store := l.rc.store

	now := time.Now()
	adFile := MakeEntry("._file", false, 128, now, 301)
	adDir := MakeEntry("._dir", true, 0, now, 302)
	adLnk := MakeEntry("._lnk", false, 0, now, 303)
	adLnk.Mode = os.ModeSymlink | 0o777
	localAdDir := MakeEntry("._localdir", true, 0, now, 1<<63|304)
	localAdDir.LocalOnly = true
	localAdLnk := MakeEntry("._locallnk", false, 0, now, 1<<63|305)
	localAdLnk.Mode = os.ModeSymlink | 0o777
	localAdLnk.LocalOnly = true
	pendingAdFile := MakeEntry("._pending", false, 64, now, 1<<63|306)
	pendingAdFile.LocalOnly = true

	for _, e := range []*Entry{adFile, adDir, adLnk, localAdDir, localAdLnk, pendingAdFile} {
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}

	l.rc.SetSpoolGuard(func(p string) bool { return p == "._pending" })

	// Drive PruneThreshold consecutive SCAN cycles (no FUSE mount, direct-engine style)
	// where none of the ._ entries exist on Redis.
	for i := 0; i < PruneThreshold; i++ {
		if err := l.rc.syncMetadata(); err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
	}

	for _, gone := range []string{"._file", "._dir", "._lnk"} {
		if e := store.LookupByPath(gone); e != nil {
			t.Errorf("deleted non-LocalOnly %q survived SCAN ladder: %+v", gone, e)
		}
	}
	for _, keep := range []string{"._localdir", "._locallnk", "._pending"} {
		if e := store.LookupByPath(keep); e == nil {
			t.Errorf("protected %q was prematurely pruned by SCAN ladder", keep)
		}
	}
}

// FILES-7 review regression: when a peer deletes a directory while a child file
// inside it is still pending upload under production SetUploadProbe(HasPending),
// readAfterSave must watch the pending child file path (not the directory path)
// so it does NOT fire prematurely while pending, and DOES requeue both the
// child folder and the deleted directory's parent once the child upload completes.
func TestPeerDirDeleteReadAfterSaveWaitsForChildUpload(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	now := time.Now()
	for _, e := range []*Entry{
		MakeEntry("proj", true, 0, now, 700),
		MakeEntry("proj/in", true, 0, now, 701),
	} {
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	child := MakeEntry("proj/in/f0020", false, 16384, now, 1<<63|702)
	child.LocalOnly = true
	if err := store.Insert(child); err != nil {
		t.Fatal(err)
	}

	var pending atomic.Bool
	pending.Store(true)
	probe := func(p string) bool { return pending.Load() && p == "proj/in/f0020" }

	rc := &RedisClient{
		store:      store,
		connected:  true,
		stopCh:     make(chan struct{}),
		unsentRows: unsentRows{every: 15 * time.Millisecond},
	}
	defer func() {
		rc.unsentRows.stop()
		close(rc.stopCh)
	}()
	rc.SetSpoolGuard(probe)
	rc.SetUploadProbe(probe)

	oldBase := attrRetryBase
	attrRetryBase = 10 * time.Millisecond
	defer func() { attrRetryBase = oldBase }()

	var mu sync.Mutex
	requeuedWhilePending := 0
	requeuedAfterDone := map[uint64]int{}
	dirFn := requeueFunc(func(ino uint64) {
		mu.Lock()
		defer mu.Unlock()
		if pending.Load() {
			requeuedWhilePending++
		} else {
			requeuedAfterDone[ino]++
		}
	})
	rc.keyspaceRequeue.Store(&dirFn)

	// Peer deletes directory proj/in while child proj/in/f0020 is still pending.
	rc.applyEvent(MetadataEvent{Op: "delete", Path: "proj/in", Inode: 701, IsDir: true})

	// Let several unsentSaveLook ticks elapse while the child is still pending;
	// only the immediate requeueFolderOf(proj/in) may fire (at most 1 for proj=700).
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	premature := requeuedWhilePending
	mu.Unlock()
	if premature > 1 {
		t.Fatalf("dir delete readAfterSave fired prematurely while child upload still pending: %d requeues", premature)
	}

	// Now child upload completes: both proj/in (701) and proj (700) must be requeued.
	pending.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		gotChildDir := requeuedAfterDone[701] > 0
		gotParentDir := requeuedAfterDone[700] > 0
		mu.Unlock()
		if gotChildDir && gotParentDir {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			t.Fatalf("after child upload completed, expected requeue of both proj/in (701) and proj (700), got %v", requeuedAfterDone)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
