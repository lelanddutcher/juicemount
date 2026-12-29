package metadata

import (
	"reflect"
	"testing"
)

// A save that a waiting move replaced: its line in the list of failed saves shows when no
// record names it, and only then.
func TestKeptSaveIsListedWithoutItsMove(t *testing.T) {
	_, spool := openStoreWithSpool(t)
	listed := func(when string, want ...string) {
		t.Helper()
		files, err := spool.ListSetAsideFiles(10)
		var got []string
		for _, f := range files {
			got = append(got, f.Path)
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: listed %q, %v; want %q", when, got, err, want)
		}
	}
	keep := func(rows []*SpoolRow) (files []SetAsideFile) {
		for _, r := range rows {
			files = append(files, SetAsideFile{Path: r.NFSPath, File: r.SpoolFile, Size: 1, Reason: "kept"})
		}
		return files
	}
	save := func(name string) {
		t.Helper()
		if _, err := spool.Insert(name, "/spool/"+name); err != nil {
			t.Fatal(err)
		}
	}
	m := WaitingMove{File: oldFile(77), Shown: "f", Places: []string{"f"}, To: "née/x"}
	if err := spool.PutWaitingMoves([]WaitingMove{m}); err != nil {
		t.Fatal(err)
	}
	save("née/x")
	if _, _, err := spool.KeepReplaced("née/x", 78, keep); err == nil {
		t.Error("kept behind a move that is not there")
	}
	if row, err := spool.LookupByPath("née/x"); err != nil || row == nil {
		t.Errorf("after the error the save is %v, %v", row, err)
	}
	listed("after the error")
	rows, kept, err := spool.KeepReplaced("née/x", 77, keep)
	if err != nil || len(rows) != 1 || len(kept) != 1 {
		t.Fatal(rows, kept, err)
	}
	if row, _ := spool.LookupByPath("née/x"); row != nil {
		t.Error("the save still waits")
	}
	save("y")
	if _, _, err := spool.KeepReplaced("y", 77, keep); err != nil {
		t.Fatal(err)
	}
	moves, err := spool.WaitingMoves()
	if m.Kept = []string{"/spool/née/x", "/spool/y"}; err != nil || !reflect.DeepEqual(moves, []WaitingMove{m}) {
		t.Errorf("the record is %+v, %v", moves, err)
	}
	listed("while the move waits")
	if err := spool.RenameKept("née", "later"); err != nil {
		t.Fatal(err)
	}
	// The record goes on without them, and then ends with them.
	m.Kept = nil
	if err := spool.PutWaitingMoves([]WaitingMove{m}); err != nil {
		t.Fatal(err)
	}
	listed("without the names", "later/x", "y")
	m.Kept = []string{"/spool/née/x"}
	if err := spool.PutWaitingMoves([]WaitingMove{m}); err != nil {
		t.Fatal(err)
	}
	listed("with one name", "y")
	if err := spool.ForgetKept(77); err != nil {
		t.Fatal(err)
	}
	if err := spool.WaitingMoveDone(77, 0); err != nil {
		t.Fatal(err)
	}
	listed("at the end", "y")
}
