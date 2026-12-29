package metadata

import (
	"errors"
	"path/filepath"
	"testing"
)

// SAVE-81: RenameOver must record every deleted destination spool_file in
// spool_replaced_files inside the same SQLite transaction as the migration,
// roll it back if the transaction fails, and allow listing + clearing markers.
func TestRenameOverRecordsReplacedSpoolFilesAtomically(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(store.DB())

	oldFile := "/spool/files/old-copy"
	newFile := "/spool/files/new-copy"
	if _, err := sp.Insert("x.json", oldFile); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.Insert("x.json.tmp", newFile); err != nil {
		t.Fatal(err)
	}

	moved, replaced, err := sp.RenameOver("x.json.tmp", "x.json", nil)
	if err != nil {
		t.Fatalf("RenameOver: %v", err)
	}
	if len(moved) != 1 || len(replaced) != 1 || replaced[0].SpoolFile != oldFile {
		t.Fatalf("unexpected RenameOver result: moved=%+v replaced=%+v", moved, replaced)
	}

	listed, err := sp.ListReplacedSpoolFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0] != oldFile {
		t.Fatalf("ListReplacedSpoolFiles = %v, want [%s]", listed, oldFile)
	}

	if err := sp.ClearReplacedSpoolFiles(listed); err != nil {
		t.Fatal(err)
	}
	listed, err = sp.ListReplacedSpoolFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Fatalf("after ClearReplacedSpoolFiles: %v, want empty", listed)
	}
}

func TestRenameOverRollbackLeavesNoReplacedMarker(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(store.DB())

	destFile := "/spool/files/dest-copy"
	srcFile := "/spool/files/src-copy"
	if _, err := sp.Insert("x.json", destFile); err != nil {
		t.Fatal(err)
	}
	srcID, err := sp.Insert("x.json.tmp", srcFile)
	if err != nil {
		t.Fatal(err)
	}
	// Mark source with birth custody so migrateActive rejects the transaction
	// AFTER deleteActiveRows + spool_replaced_files insert, proving full rollback.
	if _, err := store.DB().Exec(
		`INSERT INTO spool_bindings(spool_id, incarnation, phase, birth_id) VALUES (?, 'inc-1', 'bound', 'birth-1')`,
		srcID,
	); err != nil {
		t.Fatal(err)
	}

	_, _, err = sp.RenameOver("x.json.tmp", "x.json", nil)
	if !errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("RenameOver on birth-bound source = %v, want ErrMirrorConflict", err)
	}
	// Neither the destination row deletion nor the replaced marker may survive rollback.
	if row, err := sp.LookupByPath("x.json"); err != nil || row == nil || row.SpoolFile != destFile {
		t.Fatalf("destination row lost on rollback: row=%+v err=%v", row, err)
	}
	listed, err := sp.ListReplacedSpoolFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Fatalf("rolled-back RenameOver left replaced markers: %v", listed)
	}
}

func TestInsertClearsStaleReplacedMarker(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(store.DB())

	reused := "/spool/files/reused-name"
	if _, err := store.DB().Exec(`INSERT INTO spool_replaced_files(spool_file) VALUES (?)`, reused); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.Insert("fresh.json", reused); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	listed, err := sp.ListReplacedSpoolFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Fatalf("Insert left stale replaced marker: %v", listed)
	}
}
