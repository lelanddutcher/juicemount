package metadata

import (
	"slices"
	"testing"
)

// The record of a half-written file: which claims start it and what ends it.
func TestHalfWrittenRecord(t *testing.T) {
	db := openTestDB(t)
	s := NewSpoolStore(db)
	half := func(when string, want ...int64) {
		t.Helper()
		got, err := s.HalfWrittenFiles()
		slices.Sort(got)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("%s: %v %v, want %v", when, got, err, want)
		}
	}
	row := func(name string) int64 {
		t.Helper()
		id, err := s.Insert(name, "/spool/"+name)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkReady(id, 4, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.MarkDraining(id); err != nil || !ok {
			t.Fatal(ok, err)
		}
		return id
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	a := row("a")
	must(s.ClaimDrainBaseNew(a, 10))
	must(s.ClaimDrainBaseStaged(a, 11))
	half("a file that appears whole")
	must(s.ClaimDrainBaseOver(a, 12, 1, 1, 1))
	half("a rewrite", 12)
	must(s.ClaimUploaded(a, 12, 2, 2, 4))
	half("the rewrite is whole")
	must(s.ClaimDrainBaseOver(a, 12, 2, 2, 4))
	b := row("b")
	must(s.ClaimDrainBaseOver(b, 13, 1, 1, 1))
	if ok, err := s.MarkDone(a); err != nil || !ok {
		t.Fatal(ok, err)
	}
	half("the upload ended", 13)

	// A save takes the name of b: the row goes, the fact stays, also when the
	// upload claims the file after that.
	if _, err := s.DeleteActiveByPath("b"); err != nil {
		t.Fatal(err)
	}
	must(s.ClaimDrainBaseOver(b, 13, 1, 1, 1))
	half("the row is gone", 13)

	// The first look records the file. Another length or date is another writer.
	for _, c := range []struct {
		size, mtime int64
		want        bool
	}{{4, 100, true}, {4, 100, true}, {4, 101, false}, {4, 100, false}} {
		if got, err := s.StillHalfWritten(13, c.size, c.mtime); err != nil || got != c.want {
			t.Fatalf("%+v: %v %v", c, got, err)
		}
	}
	half("written again")

	// A person decides about the save that shows the file.
	c, other := row("c"), row("other")
	must(s.ClaimDrainBaseOver(c, 14, 1, 1, 1))
	must(s.ClaimDrainBaseOver(other, 15, 1, 1, 1))
	d := row("d")
	must(s.TellHalfWritten(15, d))
	for _, id := range []int64{c, d} {
		if ok, err := s.MarkFailed(id, "x"); err != nil || !ok {
			t.Fatal(ok, err)
		}
		r, err := s.Get(id)
		must(err)
		if ok, err := s.DeleteFailed(r); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	half("the person was told")

	// An older failed save of the name goes. The newer one still shows the file.
	older := row("g")
	must(s.ClaimDrainBaseOver(older, 20, 1, 1, 1))
	if ok, err := s.MarkFailed(older, "x"); err != nil || !ok {
		t.Fatal(ok, err)
	}
	newer, err := s.Insert("g", "/spool/g newer")
	must(err)
	must(s.MarkReady(newer, 4, make([]byte, 32)))
	r, err := s.Get(older)
	must(err)
	if ok, err := s.DeleteFailed(r); err != nil || !ok || r.RetiredBy == 0 {
		t.Fatal(ok, err, r.RetiredBy)
	}
	half("an older save of the name is gone", 20)
	if _, err := s.StillHalfWritten(20, 1, 1); err != nil {
		t.Fatal(err)
	}
	if got, err := s.StillHalfWritten(20, 2, 1); err != nil || got {
		t.Fatal(got, err)
	}
	if _, err := s.DeleteActiveByPath("g"); err != nil {
		t.Fatal(err)
	}

	// No unfinished save is left, so nothing could end the record any more.
	must(s.ClaimDrainBaseOver(other, 16, 1, 1, 1))
	must(s.DropHalfWritten())
	half("a save is left", 16)
	if _, err := s.DeleteActiveByPath("other"); err != nil {
		t.Fatal(err)
	}
	must(s.DropHalfWritten())
	half("no save is left")

	// An earlier version left an upload in the middle, and no record of it.
	e, f := row("e"), row("f")
	must(s.ClaimDrainBaseOver(e, 17, 1, 1, 1))
	must(s.ClaimDrainBaseStaged(f, 18))
	if _, err := db.Exec(`DROP TRIGGER half_written_whole; DROP TRIGGER half_written_told; DROP TABLE server_half_written`); err != nil {
		t.Fatal(err)
	}
	must(InitSpoolSchema(db))
	half("after the update", 17)
	if got, err := s.StillHalfWritten(17, 4, 100); err != nil || !got {
		t.Fatal(got, err)
	}
	if got, err := s.StillHalfWritten(17, 5, 100); err != nil || got {
		t.Fatal(got, err)
	}
	must(InitSpoolSchema(db))
	half("an ended record does not come back at the next start")
}
