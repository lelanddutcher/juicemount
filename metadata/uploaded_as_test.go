package metadata

import (
	"path/filepath"
	"testing"
	"time"
)

// The note of a finished upload proves only the file as the upload left it: at its name,
// with its length and its date, and for as long as the row of the upload lives.
func TestUploadedAs(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	s := &Store{}
	s.uploaded.now = func() time.Time { return now }
	date := time.Unix(1_700_000_000, 123_456_789)
	s.uploaded.note(1, uploadedFile{name: "x", size: 7, mtime: date, exact: true}) // no number
	s.uploaded.note(40, uploadedFile{name: "x", size: 7, mtime: date, exact: true})
	s.uploaded.note(41, uploadedFile{name: "y", size: 7, mtime: date})
	for _, c := range []struct {
		what  string
		name  string
		inode uint64
		size  int64
		mtime time.Time
		exact bool
		want  bool
	}{
		{"the file as it went up", "x", 40, 7, date, true, true},
		{"this Mac's note of it, a second off", "x", 40, 7, date.Add(time.Second), false, true},
		{"this Mac's note of it, three seconds off", "x", 40, 7, date.Add(3 * time.Second), false, false},
		{"a teammate wrote into it a millisecond later", "x", 40, 7, date.Add(time.Millisecond), true, false},
		{"a teammate wrote into it an hour later", "x", 40, 7, date.Add(time.Hour), true, false},
		{"another length", "x", 40, 8, date, true, false},
		{"another file", "x", 42, 7, date, true, false},
		{"a teammate moved it to another name", "z", 40, 7, date, true, false},
		{"no number", "x", 1, 7, date, true, false},
		{"an upload whose date the server did not take (1s off)", "y", 41, 7, date.Add(time.Second), true, false},
		{"an upload whose date the server did not take (250ms off)", "y", 41, 7, date.Add(250 * time.Millisecond), true, false},
		{"an upload whose date the server did not take (same time)", "y", 41, 7, date, true, false},
		{"the same, three seconds off", "y", 41, 7, date.Add(3 * time.Second), true, false},
	} {
		if got := s.UploadedAs(c.name, c.inode, c.size, c.mtime, c.exact); got != c.want {
			t.Errorf("%s: %v, want %v", c.what, got, c.want)
		}
	}
	// Divergence or local modification invalidates a previously exact upload note.
	s.uploaded.forgetIfChanged(40, "x", 7, date, true)
	if !s.UploadedAs("x", 40, 7, date, true) {
		t.Error("matching observation invalidated exact upload note")
	}
	s.uploaded.forgetIfChanged(40, "x", 7, date.Add(time.Hour), true)
	if s.UploadedAs("x", 40, 7, date, true) {
		t.Error("divergent observation did not invalidate upload note")
	}
	s.uploaded.note(40, uploadedFile{name: "x", size: 7, mtime: date, exact: true})
	now = now.Add(uploadedKept)
	if s.UploadedAs("x", 40, 7, date, true) {
		t.Error("the note outlives the row of its upload")
	}
	for i := range uploadedMax + 10 {
		s.uploaded.note(uint64(100+i), uploadedFile{name: "n", size: 1, mtime: date, exact: true})
	}
	if n := len(s.uploaded.m); n != uploadedMax {
		t.Errorf("%d notes are kept, want %d", n, uploadedMax)
	}
	if !s.UploadedAs("n", uint64(100+uploadedMax+9), 1, date, false) {
		t.Error("the newest upload has no note")
	}
	seq := s.UploadSeq()
	if s.UploadedAsAfter("n", uint64(100+uploadedMax+9), 1, date, false, seq) {
		t.Error("upload note recorded at or before afterSeq cleared a newer latch")
	}
	s.uploaded.note(uint64(100+uploadedMax+9), uploadedFile{name: "n", size: 1, mtime: date, exact: true})
	if !s.UploadedAsAfter("n", uint64(100+uploadedMax+9), 1, date, false, seq) {
		t.Error("newer upload note did not satisfy UploadedAsAfter")
	}
}

// TestUploadedAsStoreLifecycle verifies that publishEntryLocked (via BulkInsert,
// PublishExpected, and Insert) forgets stale upload notes when a row changes,
// CompleteOnlineMutationDated forgets upload notes on in-place edits, and
// FeedTouchSeq advances on non-local feed updates but not on local mutations.
func TestUploadedAsStoreLifecycle(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	t0 := time.Unix(1_700_000_000, 123_456_789)
	seed := MakeEntry("x", false, 100, t0, 40)
	seed.MtimeNsecKnown = true
	if err := s.Insert(seed); err != nil {
		t.Fatal(err)
	}
	seq0 := s.FeedTouchSeq(40)
	if seq0 == 0 {
		t.Fatal("non-local Insert did not advance FeedTouchSeq")
	}

	// BulkInsert (publishEntryLocked) with changed mtime must forget the upload note.
	s.uploaded.note(40, uploadedFile{name: "x", size: 100, mtime: t0, exact: true})
	if !s.UploadedAs("x", 40, 100, t0, true) {
		t.Fatal("note missing before BulkInsert")
	}
	peer := MakeEntry("x", false, 100, t0.Add(time.Hour), 40)
	peer.MtimeNsecKnown = true
	if err := s.BulkInsert([]*Entry{peer}, 10); err != nil {
		t.Fatal(err)
	}
	if s.UploadedAs("x", 40, 100, t0, true) {
		t.Fatal("BulkInsert/publishEntryLocked did not forget stale upload note")
	}
	seq1 := s.FeedTouchSeq(40)
	if seq1 <= seq0 {
		t.Fatalf("BulkInsert did not advance FeedTouchSeq: before=%d after=%d", seq0, seq1)
	}

	// PublishExpected (publishEntryLocked) with changed size must forget the upload note.
	tok, err := s.CaptureMirror("x")
	if err != nil {
		t.Fatal(err)
	}
	s.uploaded.note(40, uploadedFile{name: "x", size: 100, mtime: t0.Add(time.Hour), exact: true})
	grown := MakeEntry("x", false, 200, t0.Add(time.Hour), 40)
	grown.MtimeNsecKnown = true
	if _, err := s.PublishExpected(tok, grown); err != nil {
		t.Fatal(err)
	}
	if s.UploadedAs("x", 40, 100, t0.Add(time.Hour), true) {
		t.Fatal("PublishExpected/publishEntryLocked did not forget stale upload note")
	}

	// CompleteOnlineMutationDated must forget the upload note even if size/mtime match,
	// and must not advance FeedTouchSeq (it is a local mutation, not a feed event).
	tok, err = s.CaptureMirror("x")
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.BeginOnlineMutation(tok, OnlineMutation{
		Kind:            "write",
		Path:            "x",
		BackingIdentity: "0:40",
		MountGeneration: "test",
		OldEOF:          200,
		TargetEOF:       200,
		WriteOffset:     0,
		WriteLength:     10,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.uploaded.note(40, uploadedFile{name: "x", size: 200, mtime: t0.Add(time.Hour), exact: true})
	seqBeforeLocal := s.FeedTouchSeq(40)
	if _, err := s.CompleteOnlineMutationDated(m, t0.Add(time.Hour), true); err != nil {
		t.Fatal(err)
	}
	if s.UploadedAs("x", 40, 200, t0.Add(time.Hour), true) {
		t.Fatal("CompleteOnlineMutationDated did not forget upload note")
	}
	if got := s.FeedTouchSeq(40); got != seqBeforeLocal {
		t.Fatalf("local CompleteOnlineMutationDated bumped FeedTouchSeq: before=%d after=%d", seqBeforeLocal, got)
	}
}
