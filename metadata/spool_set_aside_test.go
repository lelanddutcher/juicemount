package metadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"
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

// requireStaysUploaded runs the start-up check on a done row with an unfinished
// record: the volume starts and the row stays done.
func requireStaysUploaded(t *testing.T, s *Store, id int64) {
	t.Helper()
	if err := s.CheckSpoolRecovery(); err != nil {
		t.Fatalf("one row refused the volume: %v", err)
	}
	if row, err := NewSpoolStore(s.DB()).Get(id); err != nil || row.DrainState != DrainDone || row.QualificationHold != "" {
		t.Fatalf("uploaded row = %+v %v", row, err)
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

func TestSettleOnlineMutationTakesTheServerLength(t *testing.T) {
	s, _ := setAsideStore(t)
	if err := s.Insert(MakeEntry("reel.mov", false, 100, time.Now(), 91)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`INSERT INTO online_mutations VALUES('damaged','write','reel.mov','','',0,'','',100,200,0,200)`); err != nil {
		t.Fatal(err)
	}
	if names, err := s.UnsettledOnlineWrites(); err != nil || len(names) != 1 || names[0] != "reel.mov" {
		t.Fatalf("unsettled = %v %v", names, err)
	}
	file := filepath.Join(t.TempDir(), "reel.mov")
	if err := os.WriteFile(file, make([]byte, 150), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if settled, err := s.SettleOnlineMutations("reel.mov", fi); err != nil || !settled {
		t.Fatalf("settle = %v %v", settled, err)
	}
	if e := s.LookupByPath("reel.mov"); e.Size != 150 {
		t.Fatalf("mirror length = %d, want the server's 150", e.Size)
	}
	if settled, err := s.SettleOnlineMutations("reel.mov", fi); err != nil || settled {
		t.Fatalf("second settle = %v %v", settled, err)
	}
}

// Only a journal row lets the server's file change the mirror, and then its
// time counts too: an interrupted write can leave the length as it was.
func TestSettleOnlineMutationNeedsARow(t *testing.T) {
	s, _ := setAsideStore(t)
	if err := s.Insert(MakeEntry("reel.mov", false, 100, time.Unix(1_700_000_000, 0), 91)); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "reel.mov")
	look := func(size int, mtime int64) os.FileInfo {
		t.Helper()
		if err := os.WriteFile(file, make([]byte, size), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(file, time.Unix(mtime, 0), time.Unix(mtime, 0)); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		return fi
	}
	if settled, err := s.SettleOnlineMutations("reel.mov", look(150, 1_800_000_000)); err != nil || settled {
		t.Fatalf("settle without a row = %v %v", settled, err)
	}
	if e := s.LookupByPath("reel.mov"); e.Size != 100 || e.Mtime.Unix() != 1_700_000_000 {
		t.Fatalf("the mirror changed without a row: %d bytes, %v", e.Size, e.Mtime)
	}
	if _, err := s.DB().Exec(`INSERT INTO online_mutations VALUES('damaged','write','reel.mov','','',0,'','',100,100,0,50)`); err != nil {
		t.Fatal(err)
	}
	if settled, err := s.SettleOnlineMutations("reel.mov", look(100, 1_800_000_000)); err != nil || !settled {
		t.Fatalf("settle = %v %v", settled, err)
	}
	if e := s.LookupByPath("reel.mov"); e.Size != 100 || e.Mtime.Unix() != 1_800_000_000 {
		t.Fatalf("after an equal length: %d bytes, %v; want the server's time", e.Size, e.Mtime)
	}
}

func TestSetAsideFileListKeepsReasonAndPlace(t *testing.T) {
	_, sp := setAsideStore(t)
	f := SetAsideFile{Path: "a/clip.mov", File: "/spool/quarantine/x", Size: 7, Reason: "why"}
	for range 2 {
		if err := sp.RecordSetAsideFiles([]SetAsideFile{f}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := sp.ListSetAsideFiles(10)
	if err != nil || len(got) != 1 || got[0].Path != f.Path || got[0].File != f.File || got[0].Size != 7 || got[0].Reason != "why" {
		t.Fatalf("list = %+v %v", got, err)
	}
}

// A file that is met again, at another size or under another name, is listed
// as it is now.
func TestSetAsideFileListFollowsTheFile(t *testing.T) {
	_, sp := setAsideStore(t)
	for _, f := range []SetAsideFile{
		{Path: "", File: "/spool/files/x", Size: 7, Reason: "first"},
		{Path: "a/clip.mov", File: "/spool/files/x", Size: 9, Reason: "second"},
	} {
		if err := sp.RecordSetAsideFiles([]SetAsideFile{f}); err != nil {
			t.Fatal(err)
		}
		got, err := sp.ListSetAsideFiles(10)
		if err != nil || len(got) != 1 || got[0].Path != f.Path || got[0].Size != f.Size || got[0].Reason != f.Reason {
			t.Fatalf("list = %+v %v, want %+v", got, err, f)
		}
	}
}

// An uploaded row never becomes a failed save, and keeps the receipt that the
// drainer needs to remove the local copy.
func TestSetAsideLeavesUploadedRowsAlone(t *testing.T) {
	s, sp := setAsideStore(t)
	id, err := sp.Insert("done.mov", "/spool/files/done")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`UPDATE spool_entries SET drain_state='done'`,
		`INSERT INTO spool_completion_holds(completion_id,spool_id,nfs_path,spool_file,size)
 SELECT 'c',id,nfs_path,spool_file,size FROM spool_entries`,
	} {
		if _, err := s.DB().Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := sp.SetAside(id, "a reason"); err != nil {
		t.Fatal(err)
	}
	if row, err := sp.Get(id); err != nil || row.DrainState != DrainDone || row.QualificationHold != "" {
		t.Fatalf("uploaded row = %+v %v", row, err)
	}
	if held, err := sp.HeldCompletions(); err != nil || len(held) != 1 {
		t.Fatalf("receipts = %v %v", held, err)
	}
}

// A held row follows a renamed folder and does not refuse it. A failed row that
// a retry can still upload does.
func TestHeldRowsFollowARenamedFolder(t *testing.T) {
	_, sp := setAsideStore(t)
	insert := func(name string) int64 {
		t.Helper()
		id, err := sp.Insert(name, "/spool/files/"+filepath.Base(name))
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	held, beside := insert("ünïcode/day1/a.mov"), insert("ünïcode/day10/b.mov")
	for _, id := range []int64{held, beside} {
		if err := sp.SetAside(id, "why"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sp.MigrateActivePathsWithBase("ünïcode/day1", "ünïcode/other", nil); err != nil {
		t.Fatal(err)
	}
	at := func(when, want string) {
		t.Helper()
		for id, want := range map[int64]string{held: want, beside: "ünïcode/day10/b.mov"} {
			if row, err := sp.Get(id); err != nil || row.NFSPath != want {
				t.Fatalf("%s: row %d = %+v %v, want %q", when, id, row, err, want)
			}
		}
	}
	at("before the server renamed the folder", "ünïcode/day1/a.mov")
	if n, err := sp.MoveHeldRows("ünïcode/day1", "ünïcode/other"); err != nil || n != 1 {
		t.Fatalf("moved %d held rows, %v", n, err)
	}
	at("after it", "ünïcode/other/a.mov")
	if _, err := sp.MigrateActivePathsWithBase("ünïcode/other/a.mov", "ünïcode/c.mov", nil); err != nil {
		t.Fatalf("a rename of the server's file under a held name: %v", err)
	}
	at("after a rename of the server's file with its name", "ünïcode/other/a.mov")
	if _, err := sp.MarkFailed(insert("p/c.mov"), "link down"); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.MigrateActivePathsWithBase("p", "q", nil); err == nil {
		t.Fatal("a folder with a save that can still upload was renamed")
	}
}

// DeleteFailed takes a row only as it was listed.
func TestDeleteFailedTakesOnlyTheListedRow(t *testing.T) {
	s := newTestStore(t)
	if err := InitSpoolSchema(s.db); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(s.db)
	for _, tc := range []struct {
		name   string
		change func(id int64) error
		took   bool
	}{
		{"unchanged", func(int64) error { return nil }, true},
		{"queued again", func(id int64) error { _, err := sp.ResetForRetry(id); return err }, false},
		{"held meanwhile", func(id int64) error { return sp.SetAside(id, "the bytes differ") }, false},
		{"gone", sp.Delete, false},
	} {
		id, err := sp.Insert(tc.name+".mov", "/spool/"+tc.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sp.MarkFailed(id, "link down"); err != nil {
			t.Fatal(err)
		}
		listed, err := sp.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if err := tc.change(id); err != nil {
			t.Fatal(err)
		}
		if took, err := sp.DeleteFailed(listed); err != nil || took != tc.took {
			t.Errorf("%s: took=%v %v, want %v", tc.name, took, err, tc.took)
		}
	}
}
