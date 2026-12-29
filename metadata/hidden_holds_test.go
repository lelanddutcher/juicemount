package metadata

import (
	"testing"
	"time"
)

// OwnNameChange updates negative upper-bound ctime_ns rows in hidden_holds
// without clobbering positive exact ctime_ns values.
func TestOwnNameChangePreservesExactCtimeInHiddenHolds(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	exact := int64(1700000000_123456789)
	olderBound := -int64(1700000000_000000000)
	now := time.Now().UnixNano()

	recs := []HiddenHold{
		{
			Hidden: ".nfs.exact", Name: "exact",
			File: SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: exact, CtimeNs: exact, Len: 100},
		},
		{
			Hidden: ".nfs.bound", Name: "bound",
			File: SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: exact, CtimeNs: olderBound, Len: 100},
		},
	}
	for _, r := range recs {
		if err := s.PutHiddenHold(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.OwnNameChange(42, now); err != nil {
		t.Fatal(err)
	}
	list, err := s.HiddenHolds()
	if err != nil {
		t.Fatal(err)
	}
	byHidden := map[string]HiddenHold{}
	for _, r := range list {
		byHidden[r.Hidden] = r
	}
	if got := byHidden[".nfs.exact"].File.CtimeNs; got != exact {
		t.Errorf("exact ctime_ns was clobbered: got %d, want %d", got, exact)
	}
	if got := byHidden[".nfs.bound"].File.CtimeNs; got != -now {
		t.Errorf("negative bound ctime_ns was not advanced: got %d, want %d", got, -now)
	}
}

func TestHiddenHoldAtomicConflictPersistenceAndMigration(t *testing.T) {
	db := openTestDB(t)
	s := NewSpoolStore(db)
	olderBound := -int64(1700000000_000000000)
	now := time.Now().UnixNano()

	if err := s.PutHiddenHold(HiddenHold{
		Hidden: ".nfs.theirs", Name: "late1.txt",
		File:   SpoolBase{Kind: SpoolBaseAtomicConflict, Ino: 77, CtimeNs: olderBound},
		Linked: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutHiddenHold(HiddenHold{
		Hidden: ".nfs.own", Name: "late4.txt",
		File:   SpoolBase{Kind: SpoolBaseReplace, Ino: 77, MtimeNs: 123, CtimeNs: olderBound, Len: 4},
		Linked: true,
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.OwnNameChange(77, now); err != nil {
		t.Fatal(err)
	}

	list, err := s.HiddenHolds()
	if err != nil {
		t.Fatal(err)
	}
	byHidden := map[string]HiddenHold{}
	for _, r := range list {
		byHidden[r.Hidden] = r
	}
	gotTheirs := byHidden[".nfs.theirs"]
	if gotTheirs.File.Kind != SpoolBaseAtomicConflict || gotTheirs.File.Ino != 77 {
		t.Fatalf("atomic-conflict hold did not round-trip: %+v", gotTheirs)
	}
	if gotTheirs.File.CtimeNs != olderBound {
		t.Errorf("OwnNameChange mutated atomic-conflict hold ctime_ns: got %d, want %d", gotTheirs.File.CtimeNs, olderBound)
	}
	gotOwn := byHidden[".nfs.own"]
	if gotOwn.File.Kind != SpoolBaseReplace || gotOwn.File.CtimeNs != -now {
		t.Errorf("normal hold after OwnNameChange: %+v, want SpoolBaseReplace with CtimeNs=%d", gotOwn, -now)
	}

	// Verify legacy table migration (missing theirs column) preserves existing rows as SpoolBaseReplace.
	if _, err := db.Exec(`DROP TABLE hidden_holds`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE hidden_holds (
		hidden TEXT PRIMARY KEY, name TEXT NOT NULL, inode INTEGER NOT NULL,
		mtime_ns INTEGER NOT NULL, ctime_ns INTEGER NOT NULL, size INTEGER NOT NULL,
		folder INTEGER NOT NULL, linked INTEGER NOT NULL, taken INTEGER NOT NULL,
		at_mtime_ns INTEGER NOT NULL, at_size INTEGER NOT NULL, epoch INTEGER NOT NULL,
		created_at INTEGER NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO hidden_holds VALUES('.nfs.legacy','doc.txt',99,10,20,30,1,1,0,10,30,0,1)`); err != nil {
		t.Fatal(err)
	}
	if err := InitSpoolSchema(db); err != nil {
		t.Fatalf("InitSpoolSchema migration failed: %v", err)
	}
	migrated, err := s.HiddenHolds()
	if err != nil {
		t.Fatal(err)
	}
	if len(migrated) != 1 || migrated[0].File.Kind != SpoolBaseReplace || migrated[0].File.Ino != 99 {
		t.Fatalf("migrated legacy hidden_holds = %+v, want 1 SpoolBaseReplace row with Ino=99", migrated)
	}
}
