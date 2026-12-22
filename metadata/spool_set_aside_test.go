package metadata

import (
	"path/filepath"
	"testing"
)

// requireSetAside runs the start-up check and wants one row held with a
// reason, no error, and the same result when it runs again.
func requireSetAside(t *testing.T, s *Store, id int64) {
	t.Helper()
	for range 2 {
		if err := s.CheckSpoolRecovery(); err != nil {
			t.Fatalf("one row refused the volume: %v", err)
		}
		row, err := NewSpoolStore(s.DB()).Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if row.DrainState != DrainFailed || row.QualificationHold == "" || row.LastError != row.QualificationHold {
			t.Fatalf("row is not set aside with a reason: %+v", row)
		}
	}
}

func setAsideStore(t *testing.T) (*Store, *SpoolStore) {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := InitSpoolSchema(s.DB()); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(s.DB())
	s.SetSpoolStore(sp)
	return s, sp
}

func TestStartupCheckHoldsOnlyTheRowWithAProblem(t *testing.T) {
	s, sp := setAsideStore(t)
	var ids []int64
	for _, name := range []string{"good.mov", "freed.mov", "running.mov", "done.mov"} {
		id, err := sp.Insert(name, filepath.Join(t.TempDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		if err := sp.MarkReady(id, 8, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, q := range []string{
		`UPDATE spool_entries SET punched_end=4 WHERE nfs_path='freed.mov'`,
		`UPDATE spool_entries SET drain_state='draining' WHERE nfs_path='running.mov'`,
		`UPDATE spool_entries SET drain_state='done' WHERE nfs_path='done.mov'`,
		`INSERT INTO spool_completion_holds(completion_id,spool_id,nfs_path,spool_file,size)
 SELECT 'c'||id,id,nfs_path,spool_file,size FROM spool_entries WHERE nfs_path IN ('running.mov','done.mov')`,
	} {
		if _, err := s.DB().Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	requireSetAside(t, s, ids[1])
	for i, want := range map[int]DrainState{0: DrainReady, 2: DrainDraining, 3: DrainDone} {
		row, err := sp.Get(ids[i])
		if err != nil || row.DrainState != want || row.QualificationHold != "" {
			t.Fatalf("healthy row changed: %+v %v", row, err)
		}
	}
	if err := rejectCompletionHold(sp.db, ids[2]); err != nil {
		t.Fatalf("an uncommitted completion still holds the upload: %v", err)
	}
	if held, err := sp.HeldCompletions(); err != nil || len(held) != 1 || held[0] != ids[3] {
		t.Fatalf("held completions = %v %v", held, err)
	}
}

func TestSetAsideFileListKeepsReasonAndPlace(t *testing.T) {
	_, sp := setAsideStore(t)
	f := SetAsideFile{Path: "a/clip.mov", File: "/spool/quarantine/x", Size: 7, Reason: "why"}
	for range 2 {
		if err := sp.RecordSetAsideFile(f); err != nil {
			t.Fatal(err)
		}
	}
	got, err := sp.ListSetAsideFiles(10)
	if err != nil || len(got) != 1 || got[0].Path != f.Path || got[0].File != f.File || got[0].Size != 7 || got[0].Reason != "why" {
		t.Fatalf("list = %+v %v", got, err)
	}
}
