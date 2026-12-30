package metadata

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
)

func openConflicts(t *testing.T, s *SpoolStore) []FileConflict {
	t.Helper()
	list, err := s.UnseenFileConflicts()
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// The save gets its new name and the conflict its record in one step.
func TestSaveBesideMovesTheSaveAndRecordsTheConflict(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	id, err := s.Insert("a/plan.prproj", "/spool/files/1")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.MarkReady(id, 700, []byte("sum")); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.MarkDraining(id); !ok || err != nil {
		t.Fatal(ok, err)
	}
	c := FileConflict{Path: "a/plan.prproj", Copy: "a/plan (conflict mac).prproj", There: 1<<63 + 5, Unseen: true, RowID: id}

	// The record cannot be written: the save keeps its name.
	if _, err := s.db.Exec(`ALTER TABLE file_conflicts RENAME TO away`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveBeside(c, SpoolBase{Kind: SpoolBaseAbsent}, 4); err == nil {
		t.Fatal("a save went beside without a record")
	}
	if row, err := s.LookupByPath(c.Path); err != nil || row.ID != id || row.DrainState != DrainDraining {
		t.Fatalf("the save is not where it was: %+v %v", row, err)
	}
	if _, err := s.db.Exec(`ALTER TABLE away RENAME TO file_conflicts`); err != nil {
		t.Fatal(err)
	}

	m, err := s.SaveBeside(c, SpoolBase{Kind: SpoolBaseAbsent}, 4)
	if err != nil {
		t.Fatal(err)
	}
	row, err := s.Get(m.NewID)
	if err != nil || row.NFSPath != c.Copy || row.DrainState != DrainReady || row.Size != 700 || row.SpoolFile != "/spool/files/1" || row.DrainAttempts != 0 || row.LastError != "" {
		t.Errorf("the save at its new name: %+v %v", row, err)
	}
	if list := openConflicts(t, s); len(list) != 1 || list[0].RowID != m.NewID || list[0].There != c.There || list[0].Copy != c.Copy || list[0].CreatedAt.IsZero() {
		t.Errorf("the record: %+v", list)
	}
	// The same row again: it is not there any more.
	if _, err := s.SaveBeside(c, SpoolBase{Kind: SpoolBaseAbsent}, 4); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("a save that is gone from the name: %v", err)
	}
	if list := openConflicts(t, s); len(list) != 1 {
		t.Errorf("%d records", len(list))
	}
}

func TestFileConflictRecords(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	note := func(path, copied string) {
		t.Helper()
		if err := s.NoteFileConflict(FileConflict{Path: path, Copy: copied, Unseen: true, RowID: 9}); err != nil {
			t.Fatal(err)
		}
	}
	note("x", "x (conflict 1)")
	note("x", "x (conflict 1)") // the copy took the place of the one before
	note("x", "x (conflict 2)")
	note("y", "y (conflict 1)")
	if list := openConflicts(t, s); len(list) != 2 || list[0].Copy != "x (conflict 2)" || list[1].Path != "y" {
		t.Errorf("one name has one open conflict: %+v", list)
	}
	if list, err := s.ListFileConflicts(20); err != nil || len(list) != 3 || list[0].Path != "y" || list[2].Copy != "x (conflict 1)" || list[2].Unseen {
		t.Errorf("newest first, one for each copy: %+v %v", list, err)
	}
	if err := s.FileConflictOver("y"); err != nil {
		t.Fatal(err)
	}
	if err := s.MoveFileConflict(openConflicts(t, s)[0].ID, "z", "z (conflict 2)"); err != nil {
		t.Fatal(err)
	}
	if list := openConflicts(t, s); len(list) != 1 || list[0].Path != "z" || list[0].Copy != "z (conflict 2)" {
		t.Errorf("after the rename: %+v", list)
	}
	// The list stays short, and an open conflict stays in it.
	for n := range fileConflictsKept + 20 {
		name := fmt.Sprintf("f%d", n)
		note(name, name+" (conflict)")
		if err := s.FileConflictOver(name); err != nil {
			t.Fatal(err)
		}
	}
	if list, err := s.ListFileConflicts(1000); err != nil || len(list) > fileConflictsKept+2 || list[len(list)-1].Path != "z" {
		t.Errorf("%d records, the last %+v, %v", len(list), list[len(list)-1], err)
	}
}

// An older version left a failed row for a save that it had published as a
// conflict copy. Only such rows end.
func TestRetireConflictCopies(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	fail := func(path, why string) {
		t.Helper()
		id, err := s.Insert(path, "/spool/files/"+path)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkReady(id, 1, nil); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.MarkDraining(id); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if ok, err := s.MarkFailed(id, why); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	fail("a", `changed; published as conflict copy "a (conflict)"`)
	fail("b", "the disk is full")
	if n, err := s.RetireConflictCopies("published as conflict copy"); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	var left string
	if err := s.db.QueryRow(`SELECT group_concat(nfs_path) FROM spool_entries WHERE drain_state='failed' AND retired_by=0`).Scan(&left); err != nil || left != "b" {
		t.Errorf("failed saves: %q %v", left, err)
	}
}

// An unread teammate file with no conflict copy yet is stored in unread_files
// (separate from file_conflicts), so it never appears in ListFileConflicts,
// never pollutes or evicts real conflict history, follows renames, and is
// atomically superseded when a real conflict is recorded.
func TestUnreadFileWithoutCopyIsUnseenAndNotListed(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	if err := s.NoteUnreadFile("d/x", 42); err != nil {
		t.Fatal(err)
	}
	if list, err := s.ListUnreadFiles(); err != nil || len(list) != 1 || list[0].Path != "d/x" || list[0].There != 42 {
		t.Fatalf("ListUnreadFiles = %+v, %v; want one unread marker for d/x", list, err)
	}
	if list := openConflicts(t, s); len(list) != 0 {
		t.Fatalf("UnseenFileConflicts = %+v, want empty (separate table)", list)
	}
	if listed, err := s.ListFileConflicts(20); err != nil || len(listed) != 0 {
		t.Fatalf("ListFileConflicts = %+v, %v; want empty", listed, err)
	}
	// Moving follows parent/file rename cleanly.
	if err := s.MoveUnreadFile("d/x", "e/x"); err != nil {
		t.Fatal(err)
	}
	if list, err := s.ListUnreadFiles(); err != nil || len(list) != 1 || list[0].Path != "e/x" || list[0].There != 42 {
		t.Fatalf("ListUnreadFiles after move = %+v, %v", list, err)
	}
	// A real conflict atomically supersedes the unread marker and appears in the menu.
	if err := s.NoteFileConflict(FileConflict{Path: "e/x", Copy: "e/x (conflict 1)", There: 42, Unseen: true, RowID: 7}); err != nil {
		t.Fatal(err)
	}
	if list, err := s.ListUnreadFiles(); err != nil || len(list) != 0 {
		t.Fatalf("ListUnreadFiles after real conflict = %+v, %v; want empty", list, err)
	}
	if list := openConflicts(t, s); len(list) != 1 || list[0].Copy != "e/x (conflict 1)" {
		t.Fatalf("unseen after real conflict = %+v", list)
	}
	if listed, err := s.ListFileConflicts(20); err != nil || len(listed) != 1 || listed[0].Copy != "e/x (conflict 1)" {
		t.Fatalf("ListFileConflicts after real conflict = %+v, %v", listed, err)
	}
	if err := s.FileConflictOver("e/x"); err != nil {
		t.Fatal(err)
	}
	if list := openConflicts(t, s); len(list) != 0 {
		t.Fatalf("unseen after FileConflictOver = %+v, want empty", list)
	}
}

// Many unread-file mark/clear cycles must never pollute file_conflicts or evict
// real conflict history from the 200-row retention window.
func TestUnreadFilesNeverEvictRealConflictHistory(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	if err := s.NoteFileConflict(FileConflict{Path: "real.txt", Copy: "real (conflict 1).txt", There: 99, Unseen: false, RowID: 1}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < fileConflictsKept+10; i++ {
		p := fmt.Sprintf("u%d.txt", i)
		if err := s.NoteUnreadFile(p, uint64(1000+i)); err != nil {
			t.Fatal(err)
		}
		if err := s.UnreadFileOver(p); err != nil {
			t.Fatal(err)
		}
	}
	listed, err := s.ListFileConflicts(20)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Path != "real.txt" {
		t.Fatalf("ListFileConflicts = %+v, want [real.txt]", listed)
	}
	if unread, err := s.ListUnreadFiles(); err != nil || len(unread) != 0 {
		t.Fatalf("ListUnreadFiles = %+v, %v; want empty", unread, err)
	}
	var emptyRows int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM file_conflicts WHERE copy=''`).Scan(&emptyRows); err != nil {
		t.Fatal(err)
	}
	if emptyRows != 0 {
		t.Fatalf("empty-copy rows in file_conflicts = %d, want 0", emptyRows)
	}
}
