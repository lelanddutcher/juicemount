package metadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// What the mirror knows only in memory about the handles it gave out is there
// again after a crash, and is not after an orderly stop.
func TestHandleLogBringsLocalNumbersBack(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "handles.log")
	open := func(replay bool) *Store {
		t.Helper()
		s, err := Open(filepath.Join(dir, "m.db"))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.OpenHandleLog(log, replay); err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := open(false)
	local, gone := NewSyntheticInode(), NewSyntheticInode()
	first.RecordSyntheticHandle(local, "clips/a.mov")
	first.RecordSyntheticHandle(gone, "clips/b.mov")
	first.NoteFileInode("clips/a.mov", local, 4711)
	_ = first.Close() // the service dies here: the log stays

	second := open(true)
	if p, ok := second.SyntheticHandlePath(local); !ok || p != "clips/a.mov" {
		t.Fatalf("the local number of a.mov leads to %q, %v", p, ok)
	}
	if p, ok := second.SyntheticHandlePath(gone); !ok || p != "clips/b.mov" {
		t.Fatalf("the local number of b.mov leads to %q, %v", p, ok)
	}
	second.CloseHandleLog() // an orderly stop
	_ = second.Close()

	third := open(true)
	if p, ok := third.SyntheticHandlePath(local); ok {
		t.Fatalf("after an orderly stop the old number still leads to %q", p)
	}
	_ = third.Close()
}

// An upload gives the file at x a new number. The service dies after the database has it
// and before the maps in memory do: a program that has x open still holds the old number.
func TestFormerNumberIsLoggedBeforeTheRowHasTheNewOne(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "handles.log")
	open := func(log string, replay bool) *Store {
		t.Helper()
		s, err := Open(filepath.Join(dir, "m.db"))
		if err != nil {
			t.Fatal(err)
		}
		if err := InitSpoolSchema(s.DB()); err != nil {
			t.Fatal(err)
		}
		s.SetSpoolStore(NewSpoolStore(s.DB()))
		if err := s.OpenHandleLog(log, replay); err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open(log, false)
	if err := s.Insert(MakeEntry("x", false, 10, time.Now(), 100)); err != nil {
		t.Fatal(err)
	}
	meta := s.spoolStore
	id, err := meta.InsertWithBase("x", "/spool/files/x", SpoolBase{Kind: SpoolBaseReplace, Keep: true, Ino: 100, Len: 10}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := meta.MarkReady(id, 20, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if ok, err := meta.MarkDraining(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	atCommit := filepath.Join(dir, "at-commit.log")
	s.SetOnScanContentInvalidated(func(string, uint64) { // runs between the two
		raw, err := os.ReadFile(log)
		if err != nil {
			t.Error(err)
		}
		if err := os.WriteFile(atCommit, raw, 0o600); err != nil {
			t.Error(err)
		}
	})
	res, err := s.DrainComplete(DrainCommitItem{SpoolID: id, NFSPath: "x", SpoolFile: "/spool/files/x", Size: 20, Mtime: time.Now(), BackingIdentity: "1:200", Inode: 100})
	if err != nil || !res.Done || res.Inode != 200 {
		t.Fatal(res, err)
	}
	_ = s.Close()

	s = open(atCommit, true)
	defer s.Close()
	if e := s.LookupByInode(100); e == nil || e.Path != "x" || e.Inode != 200 {
		t.Errorf("the open file leads to %+v", e)
	}
	if shown := s.ShownInode(200); shown != 100 || !s.SameFile(100, 200) {
		t.Errorf("the file is shown as %d", shown)
	}
}
