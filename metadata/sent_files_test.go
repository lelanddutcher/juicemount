package metadata

import (
	"crypto/sha256"
	"testing"
)

// The record of a file that a begun upload left stays with the file: it keeps the
// name that the file has on the server, and all bytes that it can have.
func TestSentFileRecord(t *testing.T) {
	_, spool := openStoreWithSpool(t)
	sum := func(body string) []byte { h := sha256.Sum256([]byte(body)); return h[:] }
	note := func(f SentFile) string {
		t.Helper()
		former, err := spool.NoteSentFile(f)
		if err != nil {
			t.Fatal(err)
		}
		return former
	}
	first := SpoolBase{Kind: SpoolBaseClaimed, Ino: 77, MtimeNs: 5, CtimeNs: 6, Len: 7, SentSHA: string(sum("one")), SentLen: 3}
	if former := note(SentFile{Name: "x", Moved: true, Claim: first, Copy: "/sent/1"}); former != "" {
		t.Errorf("a former copy %q", former)
	}
	second := SpoolBase{Kind: SpoolBaseReplace, Ino: 77}
	second.AddSent(sum("second"), 6)
	if former := note(SentFile{Name: "y", Claim: second, Copy: "/sent/2"}); former != "/sent/1" {
		t.Errorf("the former copy is %q", former)
	}
	f, err := spool.SentFile(77)
	if err != nil || f == nil {
		t.Fatal(f, err)
	}
	if f.Name != "x" || !f.Moved || f.Copy != "/sent/2" {
		t.Errorf("the record is %+v; the file is still at x", f)
	}
	if !f.Claim.Carried(3, sum("one")) || !f.Claim.Carried(6, sum("second")) || f.Claim.Carried(3, sum("two")) {
		t.Error("the record has other checksums than the two that were sent")
	}
	if none, err := spool.SentFile(78); none != nil || err != nil {
		t.Errorf("another file: %+v, %v", none, err)
	}
	if _, err := spool.NoteSentFile(SentFile{Name: "x"}); err == nil {
		t.Error("a record without a file")
	}
	// A copy of this Mac's data on another Mac must not touch the server's files.
	if _, err := spool.HoldRowsCopiedFromOtherMac(); err != nil {
		t.Fatal(err)
	}
	if files, err := spool.SentFiles(); err != nil || len(files) != 0 {
		t.Errorf("on another Mac: %d records, %v", len(files), err)
	}
}

// The row of a finished upload knows the server's number of its file, as long as the
// file has the size of that save and no later save of the name says otherwise.
func TestUploadedInode(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	id := seedReadyRow(t, s, spool, "clip.mov", 4096)
	if err := spool.ClaimDrainBase(id, 77); err != nil {
		t.Fatal(err)
	}
	is := func(what string, size int64, want uint64) {
		t.Helper()
		if got, err := spool.UploadedInode("clip.mov", size); err != nil || got != want {
			t.Errorf("%s: %d, %v; want %d", what, got, err, want)
		}
	}
	is("the upload runs", 4096, 0)
	if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='done' WHERE id=?`, id); err != nil {
		t.Fatal(err)
	}
	is("uploaded", 4096, 77)
	is("another size", 4097, 0)
	if _, err := spool.Insert("clip.mov", "/spool/files/later"); err != nil {
		t.Fatal(err)
	}
	is("a later save", 4096, 0)
}
