package metadata

import (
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
}
