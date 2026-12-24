package metadata

import (
	"path/filepath"
	"testing"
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
