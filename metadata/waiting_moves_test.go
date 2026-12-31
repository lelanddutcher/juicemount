package metadata

import (
	"reflect"
	"testing"
)

func oldFile(ino uint64) SpoolBase {
	return SpoolBase{Kind: SpoolBaseReplace, Ino: ino, MtimeNs: 5, CtimeNs: -6, Len: 7}
}

// The record of a file whose name the server still has to change: one for each file,
// with all the names that it can have there.
func TestWaitingMoveRecord(t *testing.T) {
	_, spool := openStoreWithSpool(t)
	want := func(moves ...WaitingMove) {
		t.Helper()
		got, err := spool.WaitingMoves()
		if err != nil || len(got) != len(moves) || len(moves) > 0 && !reflect.DeepEqual(got, moves) {
			t.Fatalf("the records are %+v, %v; want %+v", got, err, moves)
		}
	}
	want()
	x := WaitingMove{File: oldFile(77), Shown: "x", Places: []string{"x"}, To: "x.old"}
	y := WaitingMove{File: oldFile(78), Shown: "y", Places: []string{"y", "a, \"b\""}, To: ""}
	d := WaitingMove{File: oldFile(80), Shown: "tmp.sb-1", Places: []string{"tmp.sb-1"}, To: "", IsDir: true}
	dBack := WaitingMove{File: oldFile(82), Shown: "tmp.sb-2", Places: []string{".nfs.aside"}, Home: "tmp.sb-2", To: "tmp.sb-2", IsDir: true}
	if err := spool.PutWaitingMoves([]WaitingMove{x, y, d, dBack}); err != nil {
		t.Fatal(err)
	}
	want(x, y, d, dBack)
	x.To, x.Places = "z", []string{"x", "x.old"}
	if err := spool.PutWaitingMoves([]WaitingMove{x}, 78, 80, 82); err != nil {
		t.Fatal(err)
	}
	want(x)
	// One bad record writes nothing.
	for name, bad := range map[string]WaitingMove{
		"no number":               {File: oldFile(0), Shown: "n", Places: []string{"n"}},
		"this Mac's own number":   {File: oldFile(1<<63 | 5), Shown: "n", Places: []string{"n"}},
		"no name":                 {File: oldFile(79), Shown: "n"},
		"dir with target no home": {File: oldFile(81), Shown: "d", Places: []string{"d"}, To: "e", IsDir: true},
		"dir with non-home to":    {File: oldFile(83), Shown: "d", Places: []string{".nfs.a"}, Home: "d", To: "e", IsDir: true},
	} {
		if err := spool.PutWaitingMoves([]WaitingMove{y, bad}, 77); err == nil {
			t.Errorf("%s: written", name)
		}
		want(x)
	}
	// A copy of this Mac's data on another Mac must not change the server's names.
	if _, err := spool.HoldRowsCopiedFromOtherMac(); err != nil {
		t.Fatal(err)
	}
	want()
}

// The end of a record and the base of the save beside it change in one step.
func TestWaitingMoveAndTheSave(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	base := func(id int64) SpoolBase {
		t.Helper()
		b, _, err := spool.DrainBase(id)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	records := func() int {
		t.Helper()
		m, err := spool.WaitingMoves()
		if err != nil {
			t.Fatal(err)
		}
		return len(m)
	}
	set := func(id int64, b SpoolBase) {
		t.Helper()
		ino, mtime, ctime, length := b.columns()
		if _, err := s.db.Exec(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?, drain_state='ready' WHERE id=?`,
			ino, mtime, ctime, length, b.CtimeNs, id); err != nil {
			t.Fatal(err)
		}
	}
	put := func() {
		t.Helper()
		if err := spool.PutWaitingMoves([]WaitingMove{{File: oldFile(77), Shown: "x", Places: []string{"x"}}}); err != nil {
			t.Fatal(err)
		}
	}

	// Moved: the save over the file expects it with the time of the rename.
	over, other := seedReadyRow(t, s, spool, "over", 10), seedReadyRow(t, s, spool, "other", 10)
	set(over, oldFile(77))
	set(other, oldFile(78))
	put()
	if err := spool.WaitingMoveDone(77, 99); err != nil {
		t.Fatal(err)
	}
	if a, b := base(over).CtimeNs, base(other).CtimeNs; a != 99 || b != -6 || records() != 0 {
		t.Errorf("the save over it: %d, the other one: %d, %d records", a, b, records())
	}

	// Moved away and deleted: the save at its name replaces it, if that name was free.
	x := seedReadyRow(t, s, spool, "x", 10)
	set(x, SpoolBase{Kind: SpoolBaseAbsent})
	put()
	now := SpoolBase{Kind: SpoolBaseReplace, Ino: 77, MtimeNs: 5, CtimeNs: 100, Len: 7}
	if done, err := spool.WaitingMoveReplaced("nobody", now); done || err != nil || records() != 1 {
		t.Fatalf("no save there: %v, %v, %d records", done, err, records())
	}
	if done, err := spool.WaitingMoveReplaced("x", now); !done || err != nil || records() != 0 {
		t.Fatalf("%v, %v, %d records", done, err, records())
	}
	if b := base(x); b.Kind != SpoolBaseReplace || b.Ino != 77 || b.CtimeNs != 100 || b.MtimeNs != 5 || b.Len != 7 {
		t.Errorf("the base of the save is %+v", b)
	}
	put()
	now.CtimeNs = 200
	if done, err := spool.WaitingMoveReplaced("x", now); done || err != nil || records() != 1 || base(x).CtimeNs != 100 {
		t.Errorf("a save that replaces a file already: %v, %v, %d records, %+v", done, err, records(), base(x))
	}
}
