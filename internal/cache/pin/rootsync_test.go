package pin

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTree(t *testing.T, root string, files ...string) {
	t.Helper()
	for _, f := range files {
		p := filepath.Join(root, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("xx"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func rootSummary(t *testing.T, s *Store, root string) RootSummary {
	t.Helper()
	roots, err := s.PinRoots()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range roots {
		if r.Root == root {
			return r
		}
	}
	t.Fatalf("root %q not in %+v", root, roots)
	return RootSummary{}
}

func fsWalker(ctx context.Context, root string, needSize func(string) bool) ([]Entry, error) {
	return WalkPinRoot(ctx, root, needSize)
}

// A pinned folder gets the files that arrive later, shows the subfolders it
// could not read, and keeps the rows (and generations) it already had.
func TestPinRootFollowsItsFolder(t *testing.T) {
	root := filepath.Join(t.TempDir(), "Project")
	writeTree(t, root, "Day1/a.mov", "Day1/b.mov", "Day2/c.mov", ".Trashes/x", "Day1/._a.mov")
	day2 := filepath.Join(root, "Day2")
	if err := os.Chmod(day2, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(day2, 0o755) })

	entries, err := CountFilesUnder(root)
	var werr *WalkError
	if !errors.As(err, &werr) || werr.Count != 1 || werr.Failed[0] != day2 || len(entries) != 2 {
		t.Fatalf("walk = %d files, %v; want 2 files and Day2 unreadable", len(entries), err)
	}
	s := newTestStore(t)
	if err := s.PinMany(entries); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordRootWalk(root, WalkResult(err, time.Now())); err != nil {
		t.Fatal(err)
	}
	r := rootSummary(t, s, root)
	if r.TotalFiles != 2 || r.UnreadableFolders != 1 || r.WalkError == "" || r.LastWalkAt == 0 {
		t.Fatalf("root after a partial walk = %+v; want the unreadable folder shown", r)
	}
	a0, _ := s.Get(filepath.Join(root, "Day1/a.mov"))

	// A teammate adds a clip; Day2 becomes readable.
	writeTree(t, root, "Day1/new.mov")
	if err := os.Chmod(day2, 0o755); err != nil {
		t.Fatal(err)
	}
	pf := NewPrefetcher(s, "", "", 1)
	t.Cleanup(func() { pf.StopWithin(time.Second) })
	rep := pf.SyncPinRoots(context.Background(), fsWalker)
	if rep.Walked != 1 || rep.Added != 2 || rep.Removed != 0 || rep.Failed != 0 {
		t.Fatalf("sync = %+v; want 2 added", rep)
	}
	for _, f := range []string{"Day1/new.mov", "Day2/c.mov"} {
		if e, ok := s.Get(filepath.Join(root, f)); !ok || e.Status != StatusPending || e.Size != 2 || e.PinRoot != root {
			t.Fatalf("%s after sync = %+v, %v; want pending under the root", f, e, ok)
		}
	}
	if a1, _ := s.Get(filepath.Join(root, "Day1/a.mov")); a1.Generation != a0.Generation {
		t.Fatal("a sync re-pinned a file it already had")
	}
	if r := rootSummary(t, s, root); r.TotalFiles != 4 || r.UnreadableFolders != 0 || r.WalkError != "" {
		t.Fatalf("root after a clean walk = %+v", r)
	}
}

// A pinned file two clean walks a minute apart no longer find is unpinned.
// A walk that missed a folder, found nothing, or could not read the root
// never unpins anything.
func TestPinRootUnpinsOnlyAfterTwoCleanWalks(t *testing.T) {
	old := rootPruneAfter
	rootPruneAfter = 50 * time.Millisecond
	t.Cleanup(func() { rootPruneAfter = old })
	root := filepath.Join(t.TempDir(), "Reel")
	writeTree(t, root, "A/a.mov", "A/b.mov", "B/c.mov")
	entries, _ := CountFilesUnder(root)
	s := newTestStore(t)
	if err := s.PinMany(entries); err != nil {
		t.Fatal(err)
	}
	pf := NewPrefetcher(s, "", "", 1)
	t.Cleanup(func() { pf.StopWithin(time.Second) })
	sync := func() RootSyncReport { return pf.SyncPinRoots(context.Background(), fsWalker) }
	gone := filepath.Join(root, "A/b.mov")
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	if rep := sync(); rep.Removed != 0 {
		t.Fatalf("first walk that missed the file unpinned it: %+v", rep)
	}
	time.Sleep(60 * time.Millisecond) //tier0:allow test-sleep: advance wall clock past 50ms rootPruneAfter window

	// A walk that could not read B must not unpin A/b.mov.
	b := filepath.Join(root, "B")
	if err := os.Chmod(b, 0); err != nil {
		t.Fatal(err)
	}
	if rep := sync(); rep.Removed != 0 || rep.Failed != 1 {
		t.Fatalf("partial walk = %+v; want a failure and no unpin", rep)
	}
	_ = os.Chmod(b, 0o755)
	if rep := sync(); rep.Removed != 1 {
		t.Fatalf("second clean walk = %+v; want the deleted file unpinned", rep)
	}
	if _, ok := s.Get(gone); ok {
		t.Fatal("deleted file still pinned")
	}

	// The folder empties (or the mount point is bare): nothing is unpinned.
	for _, f := range []string{"A/a.mov", "B/c.mov"} {
		_ = os.Remove(filepath.Join(root, f))
	}
	sync()
	time.Sleep(60 * time.Millisecond) //tier0:allow test-sleep: advance wall clock past 50ms rootPruneAfter window
	if rep := sync(); rep.Removed != 0 {
		t.Fatalf("empty walk unpinned %d files", rep.Removed)
	}
	// The root is gone: every pin stays and the root says why.
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if rep := sync(); rep.Removed != 0 || rep.Failed != 1 {
		t.Fatalf("walk of a missing root = %+v", rep)
	}
	if r := rootSummary(t, s, root); r.TotalFiles != 2 || r.WalkError == "" {
		t.Fatalf("missing root = %+v; want both pins and an error", r)
	}
}

// A walk that ends after its root was unpinned (or moved) changes nothing.
func TestRootSyncAfterUnpinIsANoop(t *testing.T) {
	s := newTestStore(t)
	root := "/Volumes/zpool/gone"
	if err := s.Pin(root+"/a.mov", 1, root); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Unpin(root); err != nil {
		t.Fatal(err)
	}
	added, removed, err := s.ApplyRootSync(root, []Entry{{Path: root + "/b.mov", Size: 1}}, nil, RootWalk{At: time.Now()})
	if err != nil || added != 0 || removed != 0 {
		t.Fatalf("apply after unpin = %d, %d, %v", added, removed, err)
	}
	if _, ok := s.Get(root + "/b.mov"); ok {
		t.Fatal("a late walk pinned into an unpinned root")
	}
	// Never unpin a root's last file: the root would stop being walked.
	if err := s.Pin(root+"/a.mov", 1, root); err != nil {
		t.Fatal(err)
	}
	if _, removed, _ := s.ApplyRootSync(root, nil, []string{root + "/a.mov"}, RootWalk{At: time.Now()}); removed != 0 {
		t.Fatal("sync removed the root's last file")
	}
}

// A pin database written before the walk columns opens, keeps its rows, and
// reports walks.
func TestRootWalkColumnsMigrate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pins.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE pinned_roots (root_path TEXT PRIMARY KEY, root_inode INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL DEFAULT 0);
		INSERT INTO pinned_roots VALUES ('/Volumes/zpool/r', 7, 1)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Pin("/Volumes/zpool/r/a.mov", 1, "/Volumes/zpool/r"); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordRootWalk("/Volumes/zpool/r", RootWalk{Err: "x", UnreadableFolders: 3, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	roots, _ := s.TrackedRoots()
	if r := rootSummary(t, s, "/Volumes/zpool/r"); r.UnreadableFolders != 3 || len(roots) != 1 || roots[0].RootInode != 7 {
		t.Fatalf("migrated root = %+v, tracked %+v", r, roots)
	}
}

// A walk that ends as the app stops, or after the FUSE mount dropped, changes
// nothing: no unpin, no walk report, no "first missed" time.
func TestRootSyncDropsAWalkThatEndedStale(t *testing.T) {
	old, oldProbe := rootPruneAfter, statfsIdentityProbe
	rootPruneAfter = 0 // one clean walk unpins
	mountUp := true
	statfsIdentityProbe = func(string) (bool, string) { return mountUp, "probe" }
	SetFUSEIdentityPath(t.TempDir())
	t.Cleanup(func() { rootPruneAfter, statfsIdentityProbe = old, oldProbe; ResetFUSEIdentityForTest() })
	root := filepath.Join(t.TempDir(), "Reel")
	writeTree(t, root, "A/a.mov", "B/b.mov")
	entries, _ := CountFilesUnder(root)
	s := newTestStore(t)
	if err := s.PinMany(entries); err != nil {
		t.Fatal(err)
	}
	pf := NewPrefetcher(s, "", "", 1)
	t.Cleanup(func() { pf.StopWithin(time.Second) })
	if err := os.RemoveAll(filepath.Join(root, "B")); err != nil {
		t.Fatal(err)
	}
	for _, stop := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		rep := pf.SyncPinRoots(ctx, func(ctx context.Context, root string, need func(string) bool) ([]Entry, error) {
			defer func() {
				if stop {
					cancel()
				} else {
					mountUp = false
				}
			}()
			return WalkPinRoot(ctx, root, need)
		})
		cancel()
		if r := rootSummary(t, s, root); rep.Removed != 0 || r.TotalFiles != 2 || r.LastWalkAt != 0 || len(pf.rootMissing) != 0 {
			t.Fatalf("stop=%v: sync = %+v, root %+v, missing %v; want nothing changed", stop, rep, r, pf.rootMissing)
		}
		mountUp = true
	}
	ctx, cancel := context.WithCancel(context.Background())
	if _, err := WalkPinRoot(ctx, root, nil); err != nil {
		t.Fatal(err)
	}
	cancel()
	if got, err := WalkPinRoot(ctx, root, nil); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("walk after stop = %v, %v; want it to end at once", got, err)
	}
	SetFUSEIdentityPath(t.TempDir()) // drop the cached "mount down"
	if rep := pf.SyncPinRoots(context.Background(), fsWalker); rep.Removed != 1 {
		t.Fatalf("control: a current walk = %+v; want B/b.mov unpinned", rep)
	}
}
