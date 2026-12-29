package pin

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestPinnedRootsMigrationAndInodeTracking(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy-pin.db")
	// Create a legacy pin.db without the pinned_roots table.
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		CREATE TABLE pinned_files (
			path             TEXT PRIMARY KEY,
			size             INTEGER NOT NULL,
			status           INTEGER NOT NULL,
			bytes_cached     INTEGER NOT NULL DEFAULT 0,
			last_prefetched  INTEGER NOT NULL DEFAULT 0,
			last_error       TEXT NOT NULL DEFAULT '',
			pinned_at        INTEGER NOT NULL,
			pin_root         TEXT NOT NULL DEFAULT '',
			pin_generation   TEXT NOT NULL DEFAULT '',
			authority        BLOB NOT NULL DEFAULT X'',
			pin_inode        INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO pinned_files (path, size, status, pinned_at, pin_root, pin_generation, authority, pin_inode)
		VALUES ('/Volumes/zpool/proj/a.mov', 100, 3, 1000, '/Volumes/zpool/proj', 'gen1', X'01', 501);
	`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open migrated legacy DB: %v", err)
	}
	defer s.Close()

	roots, err := s.TrackedRoots()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 || roots[0].RootPath != "/Volumes/zpool/proj" || roots[0].RootInode != 0 {
		t.Fatalf("migrated roots = %+v", roots)
	}
	if err := s.EnsureRootInode("/Volumes/zpool/proj", 42); err != nil {
		t.Fatal(err)
	}
	// Repeat EnsureRootInode is a fast idempotent no-op.
	if err := s.EnsureRootInode("/Volumes/zpool/proj", 42); err != nil {
		t.Fatal(err)
	}
	roots, err = s.TrackedRoots()
	if err != nil || len(roots) != 1 || roots[0].RootInode != 42 {
		t.Fatalf("after EnsureRootInode: %+v, err=%v", roots, err)
	}
	if _, err := s.Unpin("/Volumes/zpool/proj"); err != nil {
		t.Fatal(err)
	}
	roots, err = s.TrackedRoots()
	if err != nil || len(roots) != 0 {
		t.Fatalf("after Unpin, roots = %+v, err=%v", roots, err)
	}
}

func TestMoveSubtreePreservesPinInodeAndFencesOldGeneration(t *testing.T) {
	s := newTestStore(t)
	if err := s.Pin("/vol/media/clip.mov", 1024, "/vol/media"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRootInode("/vol/media", 20); err != nil {
		t.Fatal(err)
	}
	if err := s.SetPinInode("/vol/media/clip.mov", 500); err != nil {
		t.Fatal(err)
	}
	ready := markTestPinReady(t, s, "/vol/media/clip.mov")

	moved, err := s.MoveSubtree("/vol/media", "/vol/media-renamed")
	if err != nil {
		t.Fatal(err)
	}
	if len(moved) != 1 {
		t.Fatalf("moved = %d, want 1", len(moved))
	}
	m := moved[0]
	if m.OldPath != "/vol/media/clip.mov" || m.NewPath != "/vol/media-renamed/clip.mov" ||
		m.OldRoot != "/vol/media" || m.NewRoot != "/vol/media-renamed" || !m.WasReady ||
		m.Entry.Generation == ready.Generation {
		t.Fatalf("unexpected moved record: %+v", m)
	}
	// Old path admission must be revoked immediately.
	if s.IsPinnedReady("/vol/media/clip.mov") {
		t.Fatal("old path remained admitted after MoveSubtree")
	}
	// Old worker generation must be fenced.
	if ok, err := s.UpdateStatusForEntry(ready, StatusFailed, 0, "stale"); err != nil || ok {
		t.Fatalf("stale generation updated moved row: ok=%v err=%v", ok, err)
	}
	// pin_inode must survive intact at the new path.
	pinInos, err := s.PinInodes()
	if err != nil || pinInos["/vol/media-renamed/clip.mov"] != 500 || pinInos["/vol/media/clip.mov"] != 0 {
		t.Fatalf("pin_inodes after move = %+v, err=%v", pinInos, err)
	}
	// Tracked root must move with root_inode preserved.
	roots, err := s.TrackedRoots()
	if err != nil || len(roots) != 1 || roots[0].RootPath != "/vol/media-renamed" || roots[0].RootInode != 20 {
		t.Fatalf("tracked roots after move = %+v, err=%v", roots, err)
	}
	// Fast-reprove commits and admits under the moved generation.
	newAuth := []byte("reproved-witness")
	ok, err := s.CompleteMovedReady(m.Entry, newAuth)
	if err != nil || !ok {
		t.Fatalf("CompleteMovedReady: ok=%v err=%v", ok, err)
	}
	admittedEntry := m.Entry
	admittedEntry.Status = StatusReady
	admittedEntry.Authority = newAuth
	admitted, err := s.AdmitReady(admittedEntry)
	if err != nil || !admitted || !s.IsPinnedReady("/vol/media-renamed/clip.mov") {
		t.Fatalf("AdmitReady after move: admitted=%v err=%v", admitted, err)
	}
}

func TestMoveSubtreesHandlesSwapAtomically(t *testing.T) {
	s := newTestStore(t)
	if err := s.Pin("/vol/alpha/a.mov", 10, "/vol/alpha"); err != nil {
		t.Fatal(err)
	}
	if err := s.Pin("/vol/beta/b.mov", 20, "/vol/beta"); err != nil {
		t.Fatal(err)
	}
	_ = s.SetRootInode("/vol/alpha", 10)
	_ = s.SetRootInode("/vol/beta", 20)
	_ = s.SetPinInode("/vol/alpha/a.mov", 100)
	_ = s.SetPinInode("/vol/beta/b.mov", 200)

	moved, err := s.MoveSubtrees([]SubtreeMove{
		{OldPrefix: "/vol/alpha", NewPrefix: "/vol/beta", RootInode: 10},
		{OldPrefix: "/vol/beta", NewPrefix: "/vol/alpha", RootInode: 20},
	})
	if err != nil {
		t.Fatalf("MoveSubtrees swap failed: %v", err)
	}
	if len(moved) != 2 {
		t.Fatalf("moved = %d, want 2", len(moved))
	}
	if _, ok := s.Get("/vol/beta/a.mov"); !ok {
		t.Fatal("alpha/a.mov did not move to beta/a.mov")
	}
	if _, ok := s.Get("/vol/alpha/b.mov"); !ok {
		t.Fatal("beta/b.mov did not move to alpha/b.mov")
	}
	pinInos, err := s.PinInodes()
	if err != nil || pinInos["/vol/beta/a.mov"] != 100 || pinInos["/vol/alpha/b.mov"] != 200 {
		t.Fatalf("swapped pin_inodes = %+v, err=%v", pinInos, err)
	}
	roots, err := s.TrackedRoots()
	if err != nil || len(roots) != 2 {
		t.Fatalf("swapped roots = %+v, err=%v", roots, err)
	}
	got := map[string]uint64{}
	for _, r := range roots {
		got[r.RootPath] = r.RootInode
	}
	if got["/vol/beta"] != 10 || got["/vol/alpha"] != 20 {
		t.Fatalf("swapped root inodes = %+v", got)
	}
}
