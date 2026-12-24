package metadata

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

// A save that is taken back from its upload keeps all that its row knows, but gets a
// number that no row had, and what is not a begun upload stays as it is.
func TestTakeBackDraining(t *testing.T) {
	_, s := openStoreWithSpool(t)
	sum := sha256.Sum256([]byte("first"))
	add := func(name string, base SpoolBase) int64 {
		t.Helper()
		id, err := s.InsertWithBase(name, "/spool/"+name, base, 7)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkReady(id, 5, sum[:]); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.MarkDraining(id); err != nil || !ok {
			t.Fatal(ok, err)
		}
		return id
	}

	id := add("a", SpoolBase{Kind: SpoolBaseAbsent})
	if err := s.IncrementAttempts(id, "once"); err != nil {
		t.Fatal(err)
	}
	if err := s.ClaimDrainBaseStaged(id, 40); err != nil {
		t.Fatal(err)
	}
	if err := s.execConflict(`INSERT INTO file_conflicts(path, copy, there_ino, unseen, row_id, copy_ino, created_at) VALUES('x','a',0,0,?,0,0)`, id); err != nil {
		t.Fatal(err)
	}
	high, _ := s.HighestRowID()
	now, err := s.TakeBackDraining(id)
	if err != nil || now <= high {
		t.Fatalf("number %d after %d, %v", now, high, err)
	}
	if _, err := s.Get(id); err == nil {
		t.Error("the row is there twice")
	}
	row, err := s.Get(now)
	if err != nil || row.DrainState != DrainWriting || row.NFSPath != "a" || row.SpoolFile != "/spool/a" || row.DrainAttempts != 1 || !bytes.Equal(row.SHA256, sum[:]) {
		t.Fatalf("%+v, %v", row, err)
	}
	base, epoch, err := s.DrainBase(now)
	if err != nil || base.Kind != SpoolBaseClaimed || base.Ino != 40 || base.Staged || !base.Carried(5, sum[:]) || epoch != 7 {
		t.Errorf("base %+v, epoch %d, %v; want the claim of 40 that is not complete any more", base, epoch, err)
	}
	if c, err := s.FileConflictOfRow(now); err != nil || c == nil {
		t.Errorf("the conflict of the save: %v, %v", c, err)
	}
	if again, err := s.TakeBackDraining(id); again != 0 || err != nil {
		t.Errorf("the old number: %d, %v", again, err)
	}
	if again, err := s.TakeBackDraining(now); again != 0 || err != nil {
		t.Errorf("a save that is written: %d, %v", again, err)
	}
	next, err := s.InsertWithBase("b", "/spool/b", SpoolBase{}, 0)
	if err != nil || next <= now {
		t.Errorf("the next row has number %d, after %d, %v", next, now, err)
	}

	held := add("held", SpoolBase{Kind: SpoolBaseAbsent})
	if _, err := s.db.Exec(`INSERT INTO spool_completion_holds(completion_id, spool_id, nfs_path, spool_file, size) VALUES('c',?,'held','/spool/held',5)`, held); err != nil {
		t.Fatal(err)
	}
	if n, err := s.TakeBackDraining(held); n != 0 || err == nil {
		t.Errorf("an upload whose last step may have worked: %d, %v; want an error", n, err)
	}
	for what, change := range map[string]string{"punched": "punched_end=1", "retired": "retired_by=99"} {
		id := add(what, SpoolBase{Kind: SpoolBaseAbsent})
		if _, err := s.db.Exec(`UPDATE spool_entries SET `+change+` WHERE id=?`, id); err != nil {
			t.Fatal(err)
		}
		if n, err := s.TakeBackDraining(id); n != 0 || err != nil {
			t.Errorf("%s: %d, %v; want 0", what, n, err)
		}
		if row, err := s.Get(id); err != nil || row.DrainState != DrainDraining {
			t.Errorf("%s: %+v, %v", what, row, err)
		}
	}
}
