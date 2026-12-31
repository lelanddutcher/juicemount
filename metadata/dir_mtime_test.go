package metadata

import (
	"encoding/binary"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

func TestShownDateWithChangeIncludesDirectories(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	target := time.Unix(1600000000, 123456000)
	recorded := time.Unix(1700000005, 987654000)
	if err := store.ChangeWaitingAttrs(42, func(w *WaitingAttrs) {
		w.Path = "peer-dir"
		w.Dir = true
		w.SetsDate = true
		w.Date = target.UnixNano()
		w.DateAt = recorded.UnixNano()
		w.Ours = true
	}); err != nil {
		t.Fatal(err)
	}

	gotMtime, gotChanged, ok := store.ShownDateWithChange(42)
	if !ok {
		t.Fatal("ShownDateWithChange(42) = false, want true for waiting directory date")
	}
	if !gotMtime.Equal(target) {
		t.Fatalf("ShownDateWithChange mtime = %v, want %v", gotMtime, target)
	}
	if !gotChanged.Equal(recorded) {
		t.Fatalf("ShownDateWithChange changedAt = %v, want %v", gotChanged, recorded)
	}
	gotShown, ok := store.ShownDate(42)
	if !ok || !gotShown.Equal(target) {
		t.Fatalf("ShownDate(42) = (%v, %v), want (%v, true)", gotShown, ok, target)
	}

	// Clearing SetsDate drops the waiting date even if SetsMode stays true.
	if err := store.ChangeWaitingAttrs(42, func(w *WaitingAttrs) {
		w.SetsDate = false
		w.SetsMode = true
		w.Mode = 0o700
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := store.ShownDateWithChange(42); ok {
		t.Fatal("ShownDateWithChange(42) = true after SetsDate cleared, want false")
	}
}

func TestSetOwnDirMtimePersistsClearsVisibilityAndResetsGetAttrCache(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	created := time.Unix(1700000000, 0)
	dir := MakeEntry("d-dated", true, 0, created, 77)
	if err := store.Insert(dir); err != nil {
		t.Fatal(err)
	}
	// Seed cached GETATTR bytes and a newer directory visibility overlay.
	if e := store.LookupByPath("d-dated"); e == nil {
		t.Fatal("missing d-dated")
	} else {
		e.CacheGetAttr([]byte("stale-getattr"))
	}
	store.NoteDirectoryChanged("d-dated")
	if vis := store.DirectoryVisibilityMtime("d-dated", created); !vis.After(created) {
		t.Fatalf("expected NoteDirectoryChanged to advance visibility mtime past %v, got %v", created, vis)
	}

	want := time.Unix(1600000000, 250000000)

	// Wrong inode must be a no-op.
	if err := store.SetOwnDirMtime(999, "d-dated", want); err != nil {
		t.Fatalf("SetOwnDirMtime wrong inode: %v", err)
	}
	if got := store.LookupByPath("d-dated"); got == nil || !got.Mtime.Equal(created) {
		t.Fatalf("wrong inode mutated mtime: %+v", got)
	}

	// Matching inode updates SQLite, RAM entry, GETATTR cache, and clears dirVisibilityMtime.
	if err := store.SetOwnDirMtime(77, "d-dated", want); err != nil {
		t.Fatalf("SetOwnDirMtime: %v", err)
	}
	got := store.LookupByPath("d-dated")
	if got == nil || !got.Mtime.Equal(want) || !got.MtimeNsecKnown {
		t.Fatalf("in-memory row = %+v, want mtime=%v exact=true", got, want)
	}
	if cached := got.CachedGetAttr(); cached != nil {
		t.Fatalf("CachedGetAttr = %q after SetOwnDirMtime, want nil", cached)
	}
	if vis := store.DirectoryVisibilityMtime("d-dated", got.Mtime); !vis.Equal(want) {
		t.Fatalf("DirectoryVisibilityMtime = %v after SetOwnDirMtime, want %v", vis, want)
	}

	// Must survive restart.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	afterRestart := reopened.LookupByPath("d-dated")
	if afterRestart == nil || !afterRestart.Mtime.Equal(want) || !afterRestart.MtimeNsecKnown {
		t.Fatalf("after restart row = %+v, want mtime=%v exact=true", afterRestart, want)
	}
}

func TestReconcileDirEmptyDoesNotClobberHistoricalDirMtime(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	historical := time.Unix(1600000000, 0)
	if err := store.Insert(MakeEntry("d-dated", true, 0, historical, 40)); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	raw := map[string]string{}
	attrs := map[string][]byte{}
	rc := &RedisClient{
		store:     store,
		connected: true,
		stopCh:    make(chan struct{}),
		testReadDirRaw: func(ino uint64) (map[string]string, error) {
			if ino != 40 {
				return map[string]string{}, nil
			}
			mu.Lock()
			defer mu.Unlock()
			out := make(map[string]string, len(raw))
			for k, v := range raw {
				out[k] = v
			}
			return out, nil
		},
		testReadAttrs: func(keys []string) ([]interface{}, error) {
			mu.Lock()
			defer mu.Unlock()
			out := make([]interface{}, len(keys))
			for i, k := range keys {
				if v, ok := attrs[k]; ok {
					out[i] = string(v)
				}
			}
			return out, nil
		},
	}
	defer close(rc.stopCh)

	// 1. Empty directory reconcile with zero upserts and zero prunes must NOT
	// clobber the historical directory mtime with time.Now().
	if err := rc.reconcileDir(40); err != nil {
		t.Fatalf("empty reconcileDir(40): %v", err)
	}
	if got := store.DirectoryVisibilityMtime("d-dated", historical); !got.Equal(historical) {
		t.Fatalf("empty reconcileDir clobbered historical mtime: got %v, want %v", got, historical)
	}

	// 2. Adding a child inside d-dated MUST advance DirectoryVisibilityMtime.
	childVal := make([]byte, 9)
	childVal[0] = jfsTypeFile
	binary.BigEndian.PutUint32(childVal[5:], 41)
	mu.Lock()
	raw["clip.mov"] = string(childVal)
	attrs["i41"] = encodeTestAttr(1700000100, 128)
	mu.Unlock()
	if err := rc.reconcileDir(40); err != nil {
		t.Fatalf("reconcileDir(40) after child add: %v", err)
	}
	afterAdd := store.DirectoryVisibilityMtime("d-dated", historical)
	if !afterAdd.After(historical) {
		t.Fatalf("child add did not advance DirectoryVisibilityMtime: got %v, want > %v", afterAdd, historical)
	}
	if store.LookupByPath("d-dated/clip.mov") == nil {
		t.Fatal("d-dated/clip.mov not mirrored")
	}

	// 3. Re-dating the folder clears visibility; a subsequent unchanged
	// reconcileDir with identical children must NOT clobber the historical mtime.
	if err := store.SetOwnDirMtime(40, "d-dated", historical); err != nil {
		t.Fatalf("SetOwnDirMtime: %v", err)
	}
	if err := rc.reconcileDir(40); err != nil {
		t.Fatalf("unchanged reconcileDir(40): %v", err)
	}
	if got := store.DirectoryVisibilityMtime("d-dated", historical); !got.Equal(historical) {
		t.Fatalf("unchanged reconcileDir clobbered historical mtime: got %v, want %v", got, historical)
	}

	// 4. Removing the child inside d-dated MUST advance DirectoryVisibilityMtime.
	mu.Lock()
	delete(raw, "clip.mov")
	mu.Unlock()
	if err := rc.reconcileDir(40); err != nil {
		t.Fatalf("reconcileDir(40) after child delete: %v", err)
	}
	if store.LookupByPath("d-dated/clip.mov") != nil {
		t.Fatal("d-dated/clip.mov was not pruned")
	}
	afterDel := store.DirectoryVisibilityMtime("d-dated", historical)
	if !afterDel.After(historical) {
		t.Fatalf("child delete did not advance DirectoryVisibilityMtime: got %v, want > %v", afterDel, historical)
	}
}

func TestNoteDirectoryChangedAdvancesPastFutureAndBackwardClockWaitingDates(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Case A: Settled future explicit directory mtime (e.g. +1h) followed by an
	// immediate first NoteDirectoryChanged must strictly advance visibility mtime.
	future := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := store.Insert(MakeEntry("d-future", true, 0, time.Unix(1700000000, 0), 80)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetOwnDirMtime(80, "d-future", future); err != nil {
		t.Fatalf("SetOwnDirMtime future: %v", err)
	}
	store.NoteDirectoryChanged("d-future")
	if got := store.DirectoryVisibilityMtime("d-future", future); !got.After(future) {
		t.Fatalf("first NoteDirectoryChanged after future SetOwnDirMtime = %v, want strictly > %v", got, future)
	}

	// Case B: Backward wall-clock / future DateAt while waiting directory date is
	// queued (simulating NTP step back or same-tick NoteDirectoryChanged with no sleep).
	if err := store.Insert(MakeEntry("d-skew", true, 0, time.Unix(1700000000, 0), 81)); err != nil {
		t.Fatal(err)
	}
	historical := time.Unix(1600000000, 0)
	skewedDateAt := time.Now().Add(10 * time.Second)
	if err := store.ChangeWaitingAttrs(81, func(w *WaitingAttrs) {
		w.Path = "d-skew"
		w.Dir = true
		w.SetsDate = true
		w.Date = historical.UnixNano()
		w.DateAt = skewedDateAt.UnixNano()
		w.Ours = true
	}); err != nil {
		t.Fatal(err)
	}
	store.ClearDirectoryVisibilityMtime("d-skew")
	store.NoteDirectoryChanged("d-skew")
	vis := store.DirectoryVisibilityMtime("d-skew", time.Time{})
	if !vis.After(skewedDateAt) {
		t.Fatalf("NoteDirectoryChanged under backward clock = %v, want strictly > DateAt %v", vis, skewedDateAt)
	}

	// Case C: Waiting future explicit mtime (at > now) while e.Mtime is in the
	// past: NoteDirectoryChanged must advance strictly past both ct and at.
	if err := store.Insert(MakeEntry("d-wait-future", true, 0, time.Unix(1700000000, 0), 82)); err != nil {
		t.Fatal(err)
	}
	recorded := time.Now()
	if err := store.ChangeWaitingAttrs(82, func(w *WaitingAttrs) {
		w.Path = "d-wait-future"
		w.Dir = true
		w.SetsDate = true
		w.Date = future.UnixNano()
		w.DateAt = recorded.UnixNano()
		w.Ours = true
	}); err != nil {
		t.Fatal(err)
	}
	store.ClearDirectoryVisibilityMtime("d-wait-future")
	store.NoteDirectoryChanged("d-wait-future")
	visFuture := store.DirectoryVisibilityMtime("d-wait-future", time.Time{})
	if !visFuture.After(future) || !visFuture.After(recorded) {
		t.Fatalf("NoteDirectoryChanged while future date waits = %v, want strictly > future=%v and ct=%v", visFuture, future, recorded)
	}
}

func TestSetOwnDirMtimeFollowsConcurrentDirectoryRename(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	created := time.Unix(1700000000, 0)
	if err := store.Insert(MakeEntry("d-old", true, 0, created, 77)); err != nil {
		t.Fatal(err)
	}
	// Simulate a peer rename moving d-old -> d-new (preserving inode 77) and
	// advancing/preserving dirVisibilityMtime at d-new plus caching GETATTR.
	src, dst, err := store.CaptureRename("d-old", "d-new")
	if err != nil {
		t.Fatalf("CaptureRename: %v", err)
	}
	if _, err := store.RenameExpected(src, dst); err != nil {
		t.Fatalf("RenameExpected: %v", err)
	}
	if e := store.LookupByPath("d-new"); e == nil {
		t.Fatal("d-new missing after rename")
	} else {
		e.CacheGetAttr([]byte("stale-moved-dir"))
	}
	store.NoteDirectoryChanged("d-new")
	if vis := store.DirectoryVisibilityMtime("d-new", created); !vis.After(created) {
		t.Fatalf("expected NoteDirectoryChanged on d-new to advance visibility past %v, got %v", created, vis)
	}

	// SetOwnDirMtime called with the pre-rename path ("d-old") must resolve the
	// live row by inode 77 ("d-new"), update SQLite & RAM, reset GETATTR cache,
	// and clear dirVisibilityMtime["d-new"].
	want := time.Unix(1600000000, 500000000)
	if err := store.SetOwnDirMtime(77, "d-old", want); err != nil {
		t.Fatalf("SetOwnDirMtime after rename: %v", err)
	}
	moved := store.LookupByPath("d-new")
	if moved == nil || !moved.Mtime.Equal(want) || !moved.MtimeNsecKnown {
		t.Fatalf("in-memory d-new = %+v, want mtime=%v exact=true", moved, want)
	}
	if cached := moved.CachedGetAttr(); cached != nil {
		t.Fatalf("d-new CachedGetAttr = %q after SetOwnDirMtime, want nil", cached)
	}
	if vis := store.DirectoryVisibilityMtime("d-new", moved.Mtime); !vis.Equal(want) {
		t.Fatalf("d-new DirectoryVisibilityMtime = %v after SetOwnDirMtime, want %v", vis, want)
	}

	// Replacing a deleted directory's inode with a regular file must NOT be
	// touched by SetOwnDirMtime (is_dir=1 guard).
	if err := store.Insert(MakeEntry("f-regular", false, 12, created, 99)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetOwnDirMtime(99, "f-regular", want); err != nil {
		t.Fatalf("SetOwnDirMtime on regular file: %v", err)
	}
	if f := store.LookupByPath("f-regular"); f == nil || !f.Mtime.Equal(created) {
		t.Fatalf("regular file mtime mutated by SetOwnDirMtime: %+v", f)
	}

	// Persisted mtime on d-new must survive SQLite reopen.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	afterRestart := reopened.LookupByPath("d-new")
	if afterRestart == nil || !afterRestart.Mtime.Equal(want) || !afterRestart.MtimeNsecKnown {
		t.Fatalf("after restart d-new = %+v, want mtime=%v exact=true", afterRestart, want)
	}
}
