package metadata

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func newFolderStore(t *testing.T) (*Store, *SpoolStore) {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	s := NewSpoolStore(store.DB())
	store.SetSpoolStore(s)
	return store, s
}

// A save knows the number of its folder, whatever a program of this Mac renames.
func TestASaveKnowsItsFolder(t *testing.T) {
	store, s := newFolderStore(t)
	for dir, inode := range map[string]uint64{"in": 10, "in/sub": 11, "else": 12} {
		if err := store.Insert(MakeEntry(dir, true, 0, time.Now(), inode)); err != nil {
			t.Fatal(err)
		}
	}
	id, err := s.Insert("in/sub/f", "/spool/1")
	if err != nil {
		t.Fatal(err)
	}
	want := func(when string, folder uint64) {
		t.Helper()
		if got, err := s.SaveFolder(id); err != nil || got != folder {
			t.Errorf("%s: folder %d, %v, want %d", when, got, err, folder)
		}
	}
	move := func(from, to string) {
		t.Helper()
		m, err := s.MigrateActivePaths(from, to)
		if err != nil || len(m) != 1 {
			t.Fatalf("%v, %v", m, err)
		}
		id = m[0].NewID
	}
	want("made", 11)
	move("in/sub/f", "in/sub/g")
	want("renamed in its folder", 11)
	move("in", "in2")
	want("the folder above is renamed", 11)
	move("in2/sub/g", "else/g")
	want("moved to another folder", 12)
	if err := s.MarkReady(id, 1, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.MarkDraining(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	move("else/g", "else/h")
	want("renamed during its upload", 12)
	move("else/h", "nowhere/h")
	want("moved to a folder that is not known", 0)
	move("nowhere/h", "else/h")
	// An older app changes the path and not the number.
	if _, err := s.db.Exec(`UPDATE spool_entries SET nfs_path='in/h' WHERE id=?`, id); err != nil {
		t.Fatal(err)
	}
	want("moved by an older app", 0)
	if _, err := s.Insert("f", "/spool/2"); err != nil { // the volume itself has no number that counts
		t.Fatal(err)
	}
}

// A database of an older app gets the columns, and its rows go by their names.
func TestRowsOfAnOlderAppHaveNoFolder(t *testing.T) {
	store, s := newFolderStore(t)
	for _, table := range []string{"spool_entries", "pending_dirs", "pending_symlinks"} {
		for _, column := range []string{"folder_ino", "folder_path", "folder_ancestors", "followed_from"} {
			if column == "followed_from" && table != "spool_entries" {
				continue
			}
			if _, err := s.db.Exec(`ALTER TABLE ` + table + ` DROP COLUMN ` + column); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.db.Exec(`INSERT INTO spool_entries(nfs_path,spool_file,drain_state,created_at,updated_at) VALUES('in/f','/spool/1','ready',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO pending_dirs(dir_path,inode,created_at) VALUES('in/new',77,1)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.ListAll()
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if folder, err := s.SaveFolder(rows[0].ID); err != nil || folder != 0 {
		t.Errorf("folder %d, %v", folder, err)
	}
	if dirs, err := s.ListPendingDirs(); err != nil || len(dirs) != 1 || dirs[0].Folder != 0 {
		t.Errorf("%+v, %v", dirs, err)
	}
	// What the older app writes afterwards fits too.
	if _, err := s.db.Exec(`INSERT INTO spool_entries(nfs_path,spool_file,drain_state,created_at,updated_at) VALUES('in/g','/spool/2','ready',1,1)`); err != nil {
		t.Error(err)
	}
	// It gives a save another path and does not know of the number: that counts no more.
	if err := s.FolderMade("in", 20); err != nil {
		t.Fatal(err)
	}
	if folder, err := s.SaveFolder(rows[0].ID); err != nil || folder != 20 {
		t.Errorf("folder %d, %v, want 20", folder, err)
	}
	if _, err := s.db.Exec(`UPDATE spool_entries SET nfs_path='other/f' WHERE id=?`, rows[0].ID); err != nil {
		t.Fatal(err)
	}
	if folder, err := s.SaveFolder(rows[0].ID); err != nil || folder != 0 {
		t.Errorf("after a rename by the older app: folder %d, %v, want 0", folder, err)
	}
}

// What waits in a new folder learns the number that the folder got on the server.
func TestAMadeFolderTellsItsSaves(t *testing.T) {
	_, s := newFolderStore(t)
	ids := map[string]int64{}
	for i, name := range []string{"new/a", "new/b/c", "newer/d"} {
		id, err := s.Insert(name, string(rune('1'+i)))
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = id
	}
	if _, err := s.PutPendingDir("new/b", 21, false); err != nil {
		t.Fatal(err)
	}
	if err := s.FolderMade("new", 20); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]uint64{"new/a": 20, "new/b/c": 0, "newer/d": 0} {
		if got, err := s.SaveFolder(ids[name]); err != nil || got != want {
			t.Errorf("%s: folder %d, %v, want %d", name, got, err, want)
		}
	}
	if dirs, err := s.ListPendingDirs(); err != nil || dirs[0].Folder != 20 {
		t.Errorf("%+v, %v", dirs, err)
	}
}

// Where the server has a folder now, and what this Mac lists then.
func TestWhereAFolderIs(t *testing.T) {
	store, _ := newFolderStore(t)
	r := newPeerRig(t, store)
	day1(t, r)
	r.list(1, "Day1_selects", 10, true, 0) // renamed; the feed has not said it
	r.list(10, "clip1.mov", 11, false, 1000)
	r.list(10, "sub", 13, true, 0)
	ctx := context.Background()
	at, err := r.rc.WhereIsFolder(ctx, 13)
	if err != nil || at.Path != "Day1_selects/sub" {
		t.Fatalf("%q, %v", at.Path, err)
	}
	if !r.rc.ShowFolderAt(at) {
		t.Error("the folder is not listed at its new path")
	}
	r.want(t, "Day1")
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "Day1_selects/sub", "clip3.mov")
	if !r.rc.ShowFolderAt(at) {
		t.Error("the second time")
	}
	if _, err := r.rc.WhereIsFolder(ctx, NewSyntheticInode()); !errors.Is(err, ErrMirrorConflict) {
		t.Errorf("a temporary number: %v", err)
	}
	r.rc.testReadAttrs = func([]string) ([]interface{}, error) { return []interface{}{nil}, nil }
	if _, err := r.rc.WhereIsFolder(ctx, 13); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a deleted folder: %v", err)
	}
	lost := errors.New("no answer")
	r.rc.testReadAttrs = func([]string) ([]interface{}, error) { return nil, lost }
	if _, err := r.rc.WhereIsFolder(ctx, 13); !errors.Is(err, lost) {
		t.Errorf("no answer: %v", err)
	}
}

// Both drain workers of a swapped pair show the swap at once. The mirror ends with
// each folder at its place, and no folder stays under a temporary name.
func TestTwoShowsOfOneSwap(t *testing.T) {
	store, _ := newFolderStore(t)
	r := newPeerRig(t, store)
	for _, e := range []*Entry{MakeEntry("in", true, 0, peerMtime, 10), MakeEntry("in/f", false, 4, peerMtime, 11),
		MakeEntry("out", true, 0, peerMtime, 20), MakeEntry("out/f", false, 5, peerMtime, 21)} {
		r.put(t, e)
	}
	r.list(1, "out", 10, true, 0) // a teammate swapped the two
	r.list(1, "in", 20, true, 0)
	r.list(10, "f", 11, false, 4)
	r.list(20, "f", 21, false, 5)
	places := make([]FolderPlace, 2)
	for i, ino := range []uint64{10, 20} {
		at, err := r.rc.WhereIsFolder(context.Background(), ino)
		if err != nil {
			t.Fatal(err)
		}
		places[i] = at
	}
	// The second show starts once the first parked a folder. It must not change
	// the mirror before the first ends: their temporary names would cross.
	inMirror := func() (n int) {
		buf := make([]byte, 1<<20)
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			if strings.Contains(g, ").ShowFoldersAt(") && strings.Contains(g, ").applyEvent(") {
				n++
			}
		}
		return n
	}
	var wg sync.WaitGroup
	var once sync.Once
	store.SetOnPeerSubtreeMoved(func(_, newDir string) {
		once.Do(func() {
			if !strings.HasPrefix(newDir, ".jm-swap-") || inMirror() != 1 {
				t.Fatalf("the probe does not see the first show parking a folder (%q)", newDir)
			}
			wg.Go(func() { r.rc.ShowFoldersAt([]FolderPlace{places[1], places[0]}) })
			for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
				if inMirror() > 1 {
					t.Error("the second show changes the mirror while the first is showing")
					return
				}
			}
		})
	})
	r.rc.ShowFoldersAt(places)
	wg.Wait()
	r.want(t, ".", "in", "out")
	r.wantHandle(t, 11, "out/f", 4)
	r.wantHandle(t, 21, "in/f", 5)
}

// The save expects in the renamed folder the same file as before, in every detail.
func TestAFollowedSaveExpectsTheSameFile(t *testing.T) {
	_, s := newFolderStore(t)
	want := SpoolBase{Kind: SpoolBaseReplace, Ino: 77, MtimeNs: 5, CtimeNs: 6, Len: 7, Blocks: strings.Repeat("b", sha256.Size), BlocksCtimeNs: 8}
	id, err := s.InsertWithBase("in/f", "/spool/1", want, 3)
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.SaveFollows(id, "in/f", "out/f", 11, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got, epoch, err := s.DrainBase(m.NewID); err != nil || epoch != 3 || got != want {
		t.Errorf("it expects %+v with epoch %d (%v), want %+v", got, epoch, err, want)
	}
	if from, err := s.FollowedFrom(m.NewID); err != nil || from != "in/f" {
		t.Errorf("former path %q, %v", from, err)
	}
	// With its complete upload in the folder it expects that file, and no list of blocks.
	if m, err = s.SaveFollows(m.NewID, "out/f", "last/f", 11, 88, 3); err != nil {
		t.Fatal(err)
	}
	if got, _, err := s.DrainBase(m.NewID); err != nil || got.Kind != SpoolBaseClaimed || got.Ino != 88 || !got.Staged || got.Blocks != "" {
		t.Errorf("it expects %+v (%v), want its own stage 88", got, err)
	}
}

// Bound spool insert paths record the parent folder number alongside the new row.
func TestBoundSpoolInsertsRecordSaveFolder(t *testing.T) {
	s, q := newFolderStore(t)
	if err := s.Insert(MakeEntry("in", true, 0, time.Now(), 33)); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(MakeEntry("in/f", false, 0, time.Now(), 34)); err != nil {
		t.Fatal(err)
	}
	token, err := s.CaptureMirror("in/f")
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.InsertBoundSpool(token, filepath.Join(t.TempDir(), "spool"))
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := birthRequest(t, s, MakeEntry("in/g", false, 0, time.Now(), 35), filepath.Join(t.TempDir(), "seed"))
	if err != nil {
		t.Fatal(err)
	}
	for i, key := range []int64{id, born.SpoolID} {
		n, err := q.SaveFolder(key)
		if err != nil {
			t.Fatal(err)
		}
		if n != 33 {
			t.Errorf("%s stored parent %d, want 33", []string{"InsertBoundSpool", "InsertBoundSpoolBirth"}[i], n)
		}
	}
}

// Rotating a cycle of draining saves must pick a verified-unused temporary path inside
// the transaction so an unrelated queued save at a colliding path is never retired.
func TestRotateFollowedSavesSkipsOccupiedTempPath(t *testing.T) {
	_, s := newFolderStore(t)
	add := func(p string) int64 {
		local := filepath.Join(t.TempDir(), "local")
		b := []byte(p)
		digest := sha256.Sum256(b)
		if err := os.WriteFile(local, b, 0o600); err != nil {
			t.Fatal(err)
		}
		id, err := s.Insert(p, local)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.MarkReady(id, int64(len(b)), digest[:]); err != nil {
			t.Fatal(err)
		}
		return id
	}
	for i, p := range []string{"a", "b"} {
		if err := s.Owner().Insert(MakeEntry(p, true, 0, time.Now(), uint64(i+10))); err != nil {
			t.Fatal(err)
		}
	}
	ts := time.Now().Unix()
	var victims []int64
	// Occupy both legacy (.jm-rotate-<sec>-0-<id>) and nonce-0 (.jm-rotate-<sec>-0-<id>-0)
	// candidate names across three seconds so a collision is guaranteed without a DB check.
	for k := int64(0); k < 3; k++ {
		victims = append(victims, add(fmt.Sprintf(".jm-rotate-%d-0-7", ts+k)))
		victims = append(victims, add(fmt.Sprintf(".jm-rotate-%d-0-7-0", ts+k)))
	}
	a, b := add("a/f"), add("b/f")
	if a != 7 {
		t.Fatalf("expected row id 7, got %d", a)
	}
	for _, id := range []int64{a, b} {
		if ok, err := s.MarkDraining(id); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	m, err := s.RotateFollowedSaves([]FollowedSaveMove{
		{ID: a, From: "a/f", To: "b/f", Folder: 10},
		{ID: b, From: "b/f", To: "a/f", Folder: 11},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, mv := range m {
		if row, err := s.LookupByPath(mv.NewPath); err != nil || row.ID != mv.NewID || row.RetiredBy != 0 {
			t.Fatalf("cycle member gone: %+v %v", row, err)
		}
	}
	for _, id := range victims {
		row, err := s.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.LookupByPath(row.NFSPath)
		if row.RetiredBy != 0 || err != nil {
			t.Errorf("unrelated %s row %d (%q) retired_by=%d, active lookup missing=%v",
				row.DrainState, id, row.NFSPath, row.RetiredBy, errors.Is(err, sql.ErrNoRows))
		}
	}
}

// A leaf rotation in Store.RotateSubtrees must reject type conflicts (targeting or moving
// a directory without IncludeSubtree) before deleting any row so SQLite and RAM stay intact.
func TestRotateSubtreesRejectsLeafOverDirectory(t *testing.T) {
	store, _ := newFolderStore(t)
	for i, p := range []string{"a", "b", "a/f", "b/f", "b/f/child"} {
		e := MakeEntry(p, i < 2 || i == 3, 0, time.Now(), uint64(i+10))
		e.LocalOnly = i >= 2
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	for name, moves := range map[string][]MirrorRotateMove{
		"two-way-leaf-swap": {{OldPath: "a/f", NewPath: "b/f"}, {OldPath: "b/f", NewPath: "a/f"}},
		"one-way-leaf-dir":  {{OldPath: "a/f", NewPath: "b/f"}},
	} {
		t.Run(name, func(t *testing.T) {
			n, err := store.RotateSubtrees(moves)
			if !errors.Is(err, ErrMirrorConflict) {
				t.Fatalf("RotateSubtrees = (%d, %v), want ErrMirrorConflict", n, err)
			}
			var nd int
			if err := store.DB().QueryRow(`SELECT COUNT(*) FROM entries WHERE path='b/f' AND is_dir=1`).Scan(&nd); err != nil {
				t.Fatal(err)
			}
			if nd != 1 {
				t.Errorf("SQL dir count at b/f = %d, want 1", nd)
			}
			if got := store.LookupByPath("b/f"); got == nil || !got.IsDir {
				t.Errorf("RAM cache b/f = %+v, want dir", got)
			}
			if got := store.LookupByPath("a/f"); got == nil || got.IsDir {
				t.Errorf("RAM cache a/f = %+v, want file", got)
			}
			if got := store.LookupByPath("b/f/child"); got == nil {
				t.Errorf("RAM cache b/f/child missing")
			}
		})
	}
}

// RotatePendingCycle with rotateMirror=true must commit queue and mirror rotations in one
// SQLite transaction so a mirror write failure rolls back the queue cleanly, and retrying
// succeeds for mixed dir/file and dir/link swaps.
func TestRotatePendingCycleRollsBackOnMirrorFailure(t *testing.T) {
	store, q := newFolderStore(t)
	for i, p := range []string{"a", "b", "a/sub", "a/sub/f", "b/sub"} {
		e := MakeEntry(p, i < 3, 0, time.Now(), uint64(i+20))
		e.LocalOnly = i >= 2
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	dirID, err := q.PutPendingDir("a/sub", 22, false)
	if err != nil {
		t.Fatal(err)
	}
	fileInDirID, err := q.Insert("a/sub/f", "spool-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.MarkReady(fileInDirID, 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := q.PutPendingSymlink("b/sub", "where"); err != nil {
		t.Fatal(err)
	}
	linkRow, err := q.LookupPendingSymlink("b/sub")
	if err != nil {
		t.Fatal(err)
	}
	moves := []PendingCycleMove{
		{Kind: PendingCycleDir, ID: dirID, From: "a/sub", To: "b/sub", Folder: 20, Ancestors: []uint64{20}},
		{Kind: PendingCycleLink, ID: linkRow.ID, From: "b/sub", To: "a/sub", Target: "where", Folder: 21, Ancestors: []uint64{21}},
	}
	if _, err := store.DB().Exec(`CREATE TRIGGER abort_mirror BEFORE INSERT ON entries WHEN NEW.path='b/sub/f' BEGIN SELECT RAISE(ABORT,'mirror failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.RotatePendingCycle(moves, true); err == nil {
		t.Fatal("expected mirror trigger failure")
	}
	// Both queue and mirror must still reflect the pre-rotation state.
	if _, err := q.LookupByPath("a/sub/f"); err != nil {
		t.Fatalf("queue rolled back failed: a/sub/f missing: %v", err)
	}
	if got, err := q.LookupPendingSymlink("b/sub"); err != nil || got.Folder != 21 {
		t.Fatalf("pending symlink not rolled back: %+v %v", got, err)
	}
	if store.LookupByPath("a/sub/f") == nil || store.LookupByPath("b/sub/f") != nil {
		t.Fatalf("mirror not rolled back cleanly")
	}
	if _, err := store.DB().Exec(`DROP TRIGGER abort_mirror`); err != nil {
		t.Fatal(err)
	}
	migs, dirs, err := q.RotatePendingCycle(moves, true)
	if err != nil {
		t.Fatalf("retry RotatePendingCycle: %v", err)
	}
	if len(migs) != 1 || migs[0].NewPath != "b/sub/f" || len(dirs) != 1 || dirs[0].Path != "b/sub" {
		t.Fatalf("unexpected rotation result: migs=%+v dirs=%+v", migs, dirs)
	}
	if got, err := q.LookupPendingSymlink("a/sub"); err != nil || got.Folder != 21 || got.Target != "where" {
		t.Fatalf("rotated symlink: %+v %v", got, err)
	}
	if store.LookupByPath("b/sub/f") == nil || store.LookupByPath("a/sub") == nil || store.LookupByPath("a/sub").IsDir {
		t.Fatalf("mirror did not rotate atomically: b/sub/f=%v a/sub=%+v", store.LookupByPath("b/sub/f"), store.LookupByPath("a/sub"))
	}
}

// Round-4 regression (#2, #5): RotatePendingCycle must reject any live overlap between
// rotated descendants and non-participating rows across all three queues, and must reject
// rotating a pending directory root whose mirror entry is a non-directory leaf, leaving
// SQLite and RAM completely unchanged.
func TestRotatePendingCycleRejectsDescendantQueueOverlapAndLeafAtDir(t *testing.T) {
	for _, kind := range []string{"leafAtDir", "leafAtDirNoMirrorChild", "extraActive", "extraLink", "extraDir", "clean"} {
		t.Run(kind, func(t *testing.T) {
			st, q := newFolderStore(t)
			for i, p := range []string{"a", "b", "a/p", "a/p/f", "b/p"} {
				if kind == "leafAtDirNoMirrorChild" && p == "a/p/f" {
					continue
				}
				e := MakeEntry(p, i < 2 || (i == 2 && kind != "leafAtDir" && kind != "leafAtDirNoMirrorChild"), 0, time.Now(), uint64(20+i))
				e.LocalOnly = i >= 2
				if err := st.Insert(e); err != nil {
					t.Fatal(err)
				}
			}
			dir, err := q.PutPendingDir("a/p", 22, false)
			if err != nil {
				t.Fatal(err)
			}
			add := func(p string) int64 {
				id, e := q.Insert(p, "spool-"+p)
				if e != nil {
					t.Fatal(e)
				}
				if e = q.MarkReady(id, 1, nil); e != nil {
					t.Fatal(e)
				}
				return id
			}
			fileInDir := add("a/p/f")
			if err = q.PutPendingSymlink("b/p", "where"); err != nil {
				t.Fatal(err)
			}
			l, err := q.LookupPendingSymlink("b/p")
			if err != nil {
				t.Fatal(err)
			}
			var victim int64
			switch kind {
			case "extraActive":
				victim = add("b/p/f")
			case "extraLink":
				if err := q.PutPendingSymlink("b/p/f", "original"); err != nil {
					t.Fatal(err)
				}
			case "extraDir":
				if _, err := q.PutPendingDir("b/p/f", 45, false); err != nil {
					t.Fatal(err)
				}
			}
			moves := []PendingCycleMove{
				{Kind: PendingCycleDir, ID: dir, From: "a/p", To: "b/p", Folder: 20, Ancestors: []uint64{20}},
				{Kind: PendingCycleLink, ID: l.ID, From: "b/p", To: "a/p", Target: "where", Folder: 21, Ancestors: []uint64{21}},
			}
			_, _, err = q.RotatePendingCycle(moves, true)
			if kind == "clean" {
				if err != nil {
					t.Fatal(err)
				}
				if got := st.LookupByPath("b/p"); got == nil || !got.IsDir {
					t.Fatalf("clean: b/p = %+v, want dir", got)
				}
				if got := st.LookupByPath("b/p/f"); got == nil {
					t.Fatalf("clean: b/p/f missing")
				}
				return
			}
			if !errors.Is(err, ErrMirrorConflict) {
				var n int
				_ = st.DB().QueryRow("SELECT (SELECT count(*) FROM pending_dirs WHERE dir_path='b/p/f')+(SELECT count(*) FROM pending_symlinks WHERE link_path='b/p/f')+(SELECT count(*) FROM spool_entries WHERE nfs_path='b/p/f' AND retired_by=0)").Scan(&n)
				var retired int64
				if victim != 0 {
					if r, e := q.Get(victim); e == nil {
						retired = r.RetiredBy
					}
				}
				t.Fatalf("err=%v (want ErrMirrorConflict) b/p dir=%v b/p/f present=%v live claims at b/p/f=%d victim=%d retiredBy=%d",
					err, st.LookupByPath("b/p") != nil && st.LookupByPath("b/p").IsDir, st.LookupByPath("b/p/f") != nil, n, victim, retired)
			}
			// Assert SQLite and RAM remain completely unchanged after conflict rejection.
			if got, e := q.Get(fileInDir); e != nil || got.NFSPath != "a/p/f" || got.RetiredBy != 0 {
				t.Errorf("participant spool row mutated on conflict: %+v %v", got, e)
			}
			if victim != 0 {
				if got, e := q.Get(victim); e != nil || got.NFSPath != "b/p/f" || got.RetiredBy != 0 {
					t.Errorf("unrelated spool row mutated on conflict: %+v %v", got, e)
				}
			}
			if got, e := q.LookupPendingSymlink("b/p"); e != nil || got.ID != l.ID {
				t.Errorf("participant link mutated on conflict: %+v %v", got, e)
			}
			if kind != "leafAtDirNoMirrorChild" {
				if got := st.LookupByPath("a/p/f"); got == nil {
					t.Errorf("mirror RAM a/p/f lost on conflict")
				}
			}
			if got := st.LookupByPath("b/p/f"); got != nil {
				t.Errorf("mirror RAM b/p/f unexpectedly created on conflict: %+v", got)
			}
		})
	}
}

// Round-4 regression (#5): Store.RotateSubtrees must validate resulting ancestry so no
// rotated entry can land beneath a regular file (including a file moved in the same batch).
func TestRotateSubtreesRejectsChildUnderFile(t *testing.T) {
	st, _ := newFolderStore(t)
	for i, p := range []string{"a", "b"} {
		if e := st.Insert(MakeEntry(p, false, 0, time.Now(), uint64(i+20))); e != nil {
			t.Fatal(e)
		}
	}
	n, err := st.RotateSubtrees([]MirrorRotateMove{
		{OldPath: "a", NewPath: "c"},
		{OldPath: "b", NewPath: "c/child"},
	})
	if !errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("RotateSubtrees = (%d, %v), want ErrMirrorConflict (c=%+v c/child=%+v)",
			n, err, st.LookupByPath("c"), st.LookupByPath("c/child"))
	}
	if st.LookupByPath("a") == nil || st.LookupByPath("b") == nil || st.LookupByPath("c") != nil || st.LookupByPath("c/child") != nil {
		t.Errorf("mirror mutated after conflict: a=%v b=%v c=%v c/child=%v",
			st.LookupByPath("a"), st.LookupByPath("b"), st.LookupByPath("c"), st.LookupByPath("c/child"))
	}
}
