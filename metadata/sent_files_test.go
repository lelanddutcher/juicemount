package metadata

import (
	"crypto/sha256"
	"errors"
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

// The record of a save that replaces the server's file holds only texts that an upload was
// about to give the name: the others cannot be there, and there is room for 64.
func TestOnlySentTextsAreRecorded(t *testing.T) {
	store, s := openStoreWithSpool(t)
	sum := func(body string) []byte { h := sha256.Sum256([]byte(body)); return h[:] }
	must := func(ok bool, err error) {
		t.Helper()
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	id, err := s.InsertWithBase("x", "/spool/x", SpoolBase{Kind: SpoolBaseReplace, Ino: 77, MtimeNs: 5, CtimeNs: 6, Len: 7}, 0)
	must(true, err)
	ends := func(text string) {
		t.Helper()
		must(true, s.MarkReady(id, int64(len(text)), sum(text)))
	}
	recorded := func(want ...string) {
		t.Helper()
		f, err := s.SentFile(77)
		if err != nil {
			t.Fatal(err)
		}
		var got int
		if f != nil {
			got = len(f.Claim.Earlier) / sentRecord
		}
		if got != len(want) {
			t.Errorf("%d texts recorded, want %q", got, want)
		}
		for _, text := range want {
			if f == nil || !f.Claim.Carried(int64(len(text)), sum(text)) {
				t.Errorf("%q is not recorded", text)
			}
		}
	}
	ends("never uploaded")
	must(s.ReopenReady(id))
	recorded()

	ends("stopped before its last step")
	must(s.MarkDraining(id))
	now, err := s.TakeBackDraining(id)
	must(now != 0, err)
	id = now
	ends("ended once more, and goes on")
	must(s.ReopenReady(id))
	recorded()

	ends("lost answer")
	must(s.MarkDraining(id))
	s.NoteSending(id)
	must(true, s.ResetToReady(id))
	must(s.ReopenReady(id))
	recorded("lost answer")

	ends("moved during its upload")
	must(s.MarkDraining(id))
	moved, err := s.MigrateActivePathsWithBase("x", "y", nil)
	must(len(moved) == 1 && moved[0].Requeued, err)
	id = moved[0].NewID
	must(s.ReopenReady(id))
	recorded("lost answer")

	ends("before a restart")
	s = NewSpoolStore(store.DB()) // it does not know which upload came how far
	must(s.ReopenReady(id))
	recorded("lost answer", "before a restart")
}

// A save that goes on during its upload gets a new number. Whoever asks for the save of the
// file at that moment must find it: the record of the file is thrown away without one.
func TestTheSaveOfAFileIsAlwaysFound(t *testing.T) {
	_, s := openStoreWithSpool(t)
	id, err := s.InsertWithBase("x", "/spool/x", SpoolBase{Kind: SpoolBaseReplace, Ino: 77}, 0)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for range 300 {
			err := s.MarkReady(id, 1, nil)
			if err == nil {
				_, err = s.MarkDraining(id)
			}
			if err == nil {
				id, err = s.TakeBackDraining(id)
			}
			if err != nil || id == 0 {
				done <- errors.Join(err, errors.New("the save was not taken back"))
				return
			}
		}
		done <- nil
	}()
	for asked := 1; ; asked++ {
		if row, err := s.SaveOfFile(77); err != nil || row == nil {
			t.Fatalf("question %d: %v, %v", asked, row, err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			return
		default:
		}
	}
}
