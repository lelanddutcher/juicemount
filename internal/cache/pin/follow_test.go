package pin

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// Prefix-overlapping two-step reorganizations (wrapping /vol/shoot ->
// /vol/shoot/day1 or promoting /vol/proj/sub -> /vol/proj) must succeed using
// the two-phase park/place transaction rather than being silently dropped.
func TestMoveSubtreesPrefixOverlapWrapAndPromote(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "overlap.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Pin("/vol/shoot/clip.mov", 100, "/vol/shoot"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRootInode("/vol/shoot", 10); err != nil {
		t.Fatal(err)
	}
	moved, err := s.MoveSubtrees([]SubtreeMove{{
		OldPrefix: "/vol/shoot",
		NewPrefix: "/vol/shoot/day1",
		RootInode: 10,
	}})
	if err != nil || len(moved) != 1 || moved[0].NewPath != "/vol/shoot/day1/clip.mov" {
		t.Fatalf("wrap move failed: moved=%+v err=%v", moved, err)
	}
	if e, ok := s.Get("/vol/shoot/day1/clip.mov"); !ok || e.PinRoot != "/vol/shoot/day1" {
		t.Fatalf("wrapped entry = %+v (ok=%v)", e, ok)
	}

	if err := s.Pin("/vol/proj/sub/a.mov", 100, "/vol/proj/sub"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRootInode("/vol/proj/sub", 20); err != nil {
		t.Fatal(err)
	}
	moved2, err := s.MoveSubtrees([]SubtreeMove{{
		OldPrefix: "/vol/proj/sub",
		NewPrefix: "/vol/proj",
		RootInode: 20,
	}})
	if err != nil || len(moved2) != 1 || moved2[0].NewPath != "/vol/proj/a.mov" {
		t.Fatalf("promote move failed: moved=%+v err=%v", moved2, err)
	}
	if e, ok := s.Get("/vol/proj/a.mov"); !ok || e.PinRoot != "/vol/proj" {
		t.Fatalf("promoted entry = %+v (ok=%v)", e, ok)
	}
}

// Swaps and displaced destinations must keep the in-memory s.rootInodes cache
// consistent with SQLite.
func TestMoveSubtreesSwapAndDisplacedRootInodesCache(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "cache-sync.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_ = s.Pin("/vol/alpha/a.mov", 10, "/vol/alpha")
	_ = s.Pin("/vol/beta/b.mov", 20, "/vol/beta")
	_ = s.SetRootInode("/vol/alpha", 10)
	_ = s.SetRootInode("/vol/beta", 20)

	if _, err := s.MoveSubtrees([]SubtreeMove{
		{OldPrefix: "/vol/alpha", NewPrefix: "/vol/beta", RootInode: 10},
		{OldPrefix: "/vol/beta", NewPrefix: "/vol/alpha", RootInode: 20},
	}); err != nil {
		t.Fatal(err)
	}
	s.mu.RLock()
	alphaCache := s.rootInodes["/vol/alpha"]
	betaCache := s.rootInodes["/vol/beta"]
	s.mu.RUnlock()
	if alphaCache != 20 || betaCache != 10 {
		t.Fatalf("in-memory rootInodes after swap: alpha=%d (want 20), beta=%d (want 10)", alphaCache, betaCache)
	}

	// Displaced destination: C (inode 0) moves onto D (had cached inode 40).
	_ = s.Pin("/vol/c/c.mov", 10, "/vol/c")
	_ = s.Pin("/vol/d/d.mov", 10, "/vol/d")
	_ = s.SetRootInode("/vol/d", 40)
	if _, err := s.MoveSubtrees([]SubtreeMove{
		{OldPrefix: "/vol/c", NewPrefix: "/vol/d", RootInode: 0},
	}); err != nil {
		t.Fatal(err)
	}
	s.mu.RLock()
	dCache := s.rootInodes["/vol/d"]
	s.mu.RUnlock()
	if dCache != 0 {
		t.Fatalf("displaced destination kept stale rootInodes[/vol/d]=%d, want 0", dCache)
	}
}

// EnsureRootInode must never resurrect an unpinned root or create ghost rows
// for empty folders, and trailing slashes must normalize to one canonical root.
func TestEnsureRootInodeNoResurrectionAndTrailingSlashNormalized(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "hygiene.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Unpinned root must not be resurrected by late EnsureRootInode.
	if err := s.Pin("/vol/media/clip.mov", 10, "/vol/media"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Unpin("/vol/media"); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureRootInode("/vol/media", 42); err != nil {
		t.Fatal(err)
	}
	// Empty folder (never inserted into pinned_files) must not create a ghost row.
	if err := s.EnsureRootInode("/vol/empty", 77); err != nil {
		t.Fatal(err)
	}
	roots, err := s.TrackedRoots()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 0 {
		t.Fatalf("TrackedRoots after Unpin + empty EnsureRootInode = %+v, want empty", roots)
	}
	var rawRootCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM pinned_roots`).Scan(&rawRootCount); err != nil {
		t.Fatal(err)
	}
	if rawRootCount != 0 {
		t.Fatalf("pinned_roots SQLite table has %d ghost rows after Unpin + empty EnsureRootInode, want 0", rawRootCount)
	}

	// Trailing slash in Pin / PinMany / EnsureRootInode / Unpin normalizes cleanly.
	if err := s.Pin("/vol/trail/clip.mov", 10, "/vol/trail/"); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureRootInode("/vol/trail/", 99); err != nil {
		t.Fatal(err)
	}
	roots, err = s.TrackedRoots()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 || roots[0].RootPath != "/vol/trail" || roots[0].RootInode != 99 {
		t.Fatalf("TrackedRoots with trailing slash = %+v, want single canonical /vol/trail (inode 99)", roots)
	}
	if n, err := s.Unpin("/vol/trail/"); err != nil || n != 1 {
		t.Fatalf("Unpin with trailing slash removed %d (err=%v), want 1", n, err)
	}
	roots, _ = s.TrackedRoots()
	if len(roots) != 0 {
		t.Fatalf("TrackedRoots after trailing-slash Unpin = %+v, want empty", roots)
	}
}

func TestMoveSubtreesUnicodeCaseNestedAndRace(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "stress.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetReadyValidator(func(Entry) bool { return true }); err != nil {
		t.Fatal(err)
	}
	var revokes atomic.Int64
	if err := s.SetReadyRevoker(func(string, string) { revokes.Add(1) }); err != nil {
		t.Fatal(err)
	}

	// Unicode + spaces + emoji + CJK
	_ = s.Pin("/vol/Café 🎬/日本語.mov", 100, "/vol/Café 🎬")
	_ = s.SetRootInode("/vol/Café 🎬", 701)
	_ = s.SetPinInode("/vol/Café 🎬/日本語.mov", 702)
	moved, err := s.MoveSubtree("/vol/Café 🎬", "/vol/Café 🎬 v2")
	if err != nil || len(moved) != 1 || moved[0].NewPath != "/vol/Café 🎬 v2/日本語.mov" {
		t.Fatalf("unicode move failed: moved=%+v err=%v", moved, err)
	}

	// Case-only rename (/vol/Media -> /vol/media)
	_ = s.Pin("/vol/Media/clip.mov", 100, "/vol/Media")
	_ = s.SetRootInode("/vol/Media", 801)
	movedCase, err := s.MoveSubtree("/vol/Media", "/vol/media")
	if err != nil || len(movedCase) != 1 || movedCase[0].NewPath != "/vol/media/clip.mov" {
		t.Fatalf("case-only move failed: moved=%+v err=%v", movedCase, err)
	}

	// Nested roots A + A/B when A -> C
	_ = s.Pin("/vol/A/top.mov", 10, "/vol/A")
	_ = s.Pin("/vol/A/B/sub.mov", 20, "/vol/A/B")
	_ = s.SetRootInode("/vol/A", 901)
	_ = s.SetRootInode("/vol/A/B", 902)
	movedNested, err := s.MoveSubtrees([]SubtreeMove{
		{OldPrefix: "/vol/A", NewPrefix: "/vol/C", RootInode: 901},
		{OldPrefix: "/vol/A/B", NewPrefix: "/vol/C/B", RootInode: 902},
	})
	if err != nil || len(movedNested) != 2 {
		t.Fatalf("nested move failed: moved=%+v err=%v", movedNested, err)
	}
	eTop, okTop := s.Get("/vol/C/top.mov")
	eSub, okSub := s.Get("/vol/C/B/sub.mov")
	if !okTop || eTop.PinRoot != "/vol/C" || !okSub || eSub.PinRoot != "/vol/C/B" {
		t.Fatalf("nested move rows: top=%+v(%v) sub=%+v(%v)", eTop, okTop, eSub, okSub)
	}

	// Concurrent -race stress: swaps, reprove holds, pins, unpins, ready checks
	_ = s.Pin("/vol/sw1/f.mov", 10, "/vol/sw1")
	_ = s.Pin("/vol/sw2/g.mov", 10, "/vol/sw2")
	_ = s.SetRootInode("/vol/sw1", 1001)
	_ = s.SetRootInode("/vol/sw2", 1002)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			mv, rel, _ := s.MoveSubtreesForReprove([]SubtreeMove{
				{OldPrefix: "/vol/sw1", NewPrefix: "/vol/sw2", RootInode: 1001},
				{OldPrefix: "/vol/sw2", NewPrefix: "/vol/sw1", RootInode: 1002},
			})
			for _, m := range mv {
				if ok, _ := s.CompleteMovedReady(m.Entry, []byte("auth")); ok {
					e := m.Entry
					e.Status = StatusReady
					e.Authority = []byte("auth")
					_, _ = s.AdmitReady(e)
				}
			}
			rel()
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = s.IsPinnedReady("/vol/sw1/f.mov")
			_ = s.IsPinnedReady("/vol/sw2/f.mov")
			_, _ = s.Pending(10)
			_, _ = s.TrackedRoots()
			_, _ = s.PinInodes()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			p := fmt.Sprintf("/vol/dyn%d/x.mov", i%5)
			_ = s.Pin(p, 10, fmt.Sprintf("/vol/dyn%d", i%5))
			_ = s.EnsureRootInode(fmt.Sprintf("/vol/dyn%d", i%5), uint64(2000+i%5))
			if i%3 == 0 {
				_, _ = s.Unpin(fmt.Sprintf("/vol/dyn%d", i%5))
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if e, ok := s.Get("/vol/sw1/f.mov"); ok {
				_, _, _ = s.ClaimPrefetch(*e)
			}
		}
	}()
	time.Sleep(250 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// Store.Pending must hold s.mu.RLock() continuously across its query and
// ClaimPrefetch must reject held generations so MoveSubtreesForReprove never
// leaks a fast-reprove candidate to PullPending under contention.
func TestPendingAndClaimPrefetchNeverLeakReproveHeldGeneration(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "reprove-hold.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SetReadyValidator(func(Entry) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if err := s.Pin("/vol/a/clip.mov", 1024, "/vol/a"); err != nil {
		t.Fatal(err)
	}
	e, _ := s.Get("/vol/a/clip.mov")
	claimed, ok, err := s.ClaimPrefetch(*e)
	if err != nil || !ok {
		t.Fatalf("ClaimPrefetch: ok=%v err=%v", ok, err)
	}
	if ok, err := s.CompleteReady(claimed, []byte("init")); err != nil || !ok {
		t.Fatalf("CompleteReady: ok=%v err=%v", ok, err)
	}
	claimed.Status = StatusReady
	claimed.Authority = []byte("init")
	if admitted, err := s.AdmitReady(claimed); err != nil || !admitted {
		t.Fatalf("AdmitReady: admitted=%v err=%v", admitted, err)
	}

	// Verify ClaimPrefetch directly refuses a held generation.
	moved0, rel0, err := s.MoveSubtreesForReprove([]SubtreeMove{{OldPrefix: "/vol/a", NewPrefix: "/vol/b"}})
	if err != nil || len(moved0) != 1 || !moved0[0].WasReady {
		rel0()
		t.Fatalf("initial MoveSubtreesForReprove: moved=%+v err=%v", moved0, err)
	}
	if _, stole, err := s.ClaimPrefetch(moved0[0].Entry); err != nil || stole {
		rel0()
		t.Fatalf("ClaimPrefetch stole held generation: stole=%v err=%v", stole, err)
	}
	if ok, err := s.CompleteMovedReady(moved0[0].Entry, []byte("witness")); err != nil || !ok {
		rel0()
		t.Fatalf("CompleteMovedReady: ok=%v err=%v", ok, err)
	}
	eReady := moved0[0].Entry
	eReady.Status = StatusReady
	eReady.Authority = []byte("witness")
	if admitted, err := s.AdmitReady(eReady); err != nil || !admitted {
		rel0()
		t.Fatalf("AdmitReady: admitted=%v err=%v", admitted, err)
	}
	rel0()

	var leaked atomic.Int64
	var activeMu sync.Mutex
	activeHeld := map[string]struct{}{}
	stop := make(chan struct{})

	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				pend, err := s.Pending(10)
				if err != nil {
					continue
				}
				if len(pend) > 0 {
					activeMu.Lock()
					for _, pe := range pend {
						if _, isHeld := activeHeld[pe.Generation]; isHeld {
							leaked.Add(1)
						}
					}
					activeMu.Unlock()
				}
			}
		}()
	}

	from, to := "/vol/b", "/vol/a"
	for range 200 {
		moved, rel, err := s.MoveSubtreesForReprove([]SubtreeMove{{OldPrefix: from, NewPrefix: to}})
		if err != nil || len(moved) != 1 || !moved[0].WasReady {
			rel()
			t.Fatalf("MoveSubtreesForReprove: moved=%+v err=%v", moved, err)
		}
		gen := moved[0].Entry.Generation
		activeMu.Lock()
		activeHeld[gen] = struct{}{}
		activeMu.Unlock()

		time.Sleep(200 * time.Microsecond)

		ok, err := s.CompleteMovedReady(moved[0].Entry, []byte("witness"))
		if err != nil || !ok {
			rel()
			t.Fatalf("CompleteMovedReady: ok=%v err=%v", ok, err)
		}
		re := moved[0].Entry
		re.Status = StatusReady
		re.Authority = []byte("witness")
		if admitted, err := s.AdmitReady(re); err != nil || !admitted {
			rel()
			t.Fatalf("AdmitReady: admitted=%v err=%v", admitted, err)
		}
		activeMu.Lock()
		delete(activeHeld, gen)
		activeMu.Unlock()
		rel()
		from, to = to, from
	}
	close(stop)
	wg.Wait()

	if n := leaked.Load(); n > 0 {
		t.Fatalf("Store.Pending leaked a MoveSubtreesForReprove-held generation %d times", n)
	}
}
