package metadata

import (
	"crypto/sha256"
	"testing"
)

// An upload gave the name its finished file, but could not end. The application
// then writes into the same row: the finished file is no longer this save.
func TestReopenedRowForgetsThatItsFileIsComplete(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	id := seedReadyRow(t, s, spool, "clip.mov", 4096) // its upload runs
	if err := spool.ClaimDrainBaseStaged(id, 77); err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.RequeueUnadmittedDrain(DrainCommitItem{SpoolID: id, NFSPath: "clip.mov", SpoolFile: "/spool/files/clip.mov", Size: 4096}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if base, _, err := spool.DrainBase(id); err != nil || !base.Staged {
		t.Fatalf("precondition: %+v, %v", base, err)
	}
	if ok, err := spool.ReopenReady(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if base, _, err := spool.DrainBase(id); err != nil || base.Kind != SpoolBaseClaimed || base.Ino != 77 || base.Staged {
		t.Errorf("the base is %+v, %v, want the claim of file 77 without the mark", base, err)
	}
}

// The record of a finished upload is worth something only for the bytes that it
// sent. It ends by itself when the row holds other ones.
func TestUploadedRecordIsOfTheSentBytes(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	sum := func(body string) []byte { h := sha256.Sum256([]byte(body)); return h[:] }
	id := seedReadyRow(t, s, spool, "clip.mov", 4096)
	set := func(state string, sha []byte) {
		t.Helper()
		if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state=?,sha256=? WHERE id=?`, state, sha, id); err != nil {
			t.Fatal(err)
		}
	}
	base := func() SpoolBase {
		t.Helper()
		b, _, err := spool.DrainBase(id)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	set("draining", sum("one"))
	if err := spool.ClaimUploaded(id, 77, 1000, 2000, 4096); err != nil {
		t.Fatal(err)
	}
	want := SpoolBase{Kind: SpoolBaseClaimed, Ino: 77, MtimeNs: 1000, CtimeNs: 2000, Len: 4096, SentSHA: string(sum("one")), SentLen: 4096, Uploaded: true, Finished: true}
	if got := base(); got != want {
		t.Fatalf("record %+v, want %+v", got, want)
	}
	set("ready", sum("two")) // the application saved again
	want.Uploaded = false
	if got := base(); got != want {
		t.Errorf("with other bytes in the row: %+v, want %+v", got, want)
	}
	set("ready", nil)
	if base().Uploaded {
		t.Error("a row without a checksum has a record")
	}
	set("ready", sum("one")) // the same bytes again
	want.Uploaded = true
	if got := base(); got != want {
		t.Errorf("with the sent bytes: %+v, want %+v", got, want)
	}

	// A rename while the last step runs makes a new row of it.
	set("draining", sum("one"))
	migs, err := spool.MigrateActivePaths("clip.mov", "final.mov")
	if err != nil || len(migs) != 1 || !migs[0].Requeued {
		t.Fatalf("%+v, %v", migs, err)
	}
	id = migs[0].NewID
	if got := base(); got != want {
		t.Errorf("after a rename: %+v, want %+v", got, want)
	}
	// Our rename of the file gives it another change time. Only the record that
	// was right before follows it.
	if ok, err := spool.MoveUploaded(id, 77, 1999, 3000); err != nil || ok || base() != want {
		t.Errorf("a file that was not as recorded: moved %v, %v, %+v", ok, err, base())
	}
	want.CtimeNs = 3000
	if ok, err := spool.MoveUploaded(id, 77, 2000, 3000); err != nil || !ok || base() != want {
		t.Errorf("moved %v, %v, %+v, want %+v", ok, err, base(), want)
	}
	// Any other claim is no record.
	set("draining", sum("one"))
	if err := spool.ClaimDrainBaseOver(id, 77, 1000, 3000, 4096); err != nil || base().Uploaded {
		t.Errorf("the file before the first write is called uploaded: %+v, %v", base(), err)
	}
	if err := spool.ClaimUploaded(id, 77, 1000, 3000, 4096); err != nil {
		t.Fatal(err)
	}
	if err := spool.DoubtUploaded(id); err != nil {
		t.Fatal(err)
	}
	want = SpoolBase{Kind: SpoolBaseClaimed, Ino: 77, SentSHA: string(sum("one")), SentLen: 4096}
	if got := base(); got != want {
		t.Errorf("after a doubt: %+v, want %+v", got, want)
	}
	// A rename of a stage that did not land puts the claim before it back.
	if err := spool.ClaimUploaded(id, 77, 1000, 3000, 4096); err != nil {
		t.Fatal(err)
	}
	was := base()
	set("draining", sum("two"))
	if err := spool.ClaimDrainBaseStaged(id, 88); err != nil {
		t.Fatal(err)
	}
	if err := spool.RestoreDrainBase(id, 88, was); err != nil {
		t.Fatal(err)
	}
	was.Uploaded = false // the row has other bytes now
	if got := base(); got != was {
		t.Errorf("put back: %+v, want %+v", got, was)
	}
}

// An upload whose bytes are all on the server says so, also when its claim is of
// an earlier send with other bytes.
func TestRefusedUploadRemembersItsBytes(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	id := seedReadyRow(t, s, spool, "clip.mov", 4096)
	one, two := sha256.Sum256([]byte("one")), sha256.Sum256([]byte("two"))
	for _, sha := range [][]byte{one[:], two[:]} {
		if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='draining',sha256=? WHERE id=?`, sha, id); err != nil {
			t.Fatal(err)
		}
		if b, _, _ := spool.DrainBase(id); b.Kind != SpoolBaseClaimed {
			if err := spool.ClaimDrainBase(id, 77); err != nil {
				t.Fatal(err)
			}
		}
	}
	if ok, err := spool.RequeueUnadmittedDrain(DrainCommitItem{SpoolID: id, NFSPath: "clip.mov", SpoolFile: "/spool/files/clip.mov", Size: 4096}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if b, _, err := spool.DrainBase(id); err != nil || b.SentSHA != string(two[:]) {
		t.Errorf("the row remembers other bytes than the upload sent: %+v, %v", b, err)
	}
}

// Sends with one number that carried different bytes all stay on record, until
// another claim says what the file holds.
func TestResendKeepsWhatEarlierOnesCarried(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	sum := func(body string) []byte { h := sha256.Sum256([]byte(body)); return h[:] }
	id := seedReadyRow(t, s, spool, "clip.mov", 4096)
	send := func(body string, note bool) SpoolBase {
		t.Helper()
		if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='draining',sha256=?,size=? WHERE id=?`, sum(body), len(body), id); err != nil {
			t.Fatal(err)
		}
		var err error
		if note {
			err = spool.NoteResend(id, 77)
		} else {
			err = spool.ClaimDrainBase(id, 77)
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _, err := spool.DrainBase(id)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if b := send("one", false); !b.CarriedOnly(sum("one")) || b.CarriedOnly(sum("two")) || !b.Carried(3, sum("one")) {
		t.Errorf("one send: %+v", b)
	}
	if b := send("one", true); !b.CarriedOnly(sum("one")) {
		t.Errorf("the same bytes again: %+v", b)
	}
	b := send("three", true)
	if b.CarriedOnly(sum("three")) || !b.Carried(5, sum("three")) || !b.Carried(3, sum("one")) || b.Carried(5, sum("one")) ||
		b.Carried(3, sum("three")) || !b.Carried(3, nil) || b.Carried(4, nil) {
		t.Errorf("two sends: %+v", b)
	}
	if b = send("one", true); b.CarriedOnly(sum("one")) || !b.Carried(5, sum("three")) {
		t.Errorf("back to the first bytes: %+v", b)
	}
	// A rename while the message runs, and a stage that did not land, keep it.
	migs, err := spool.MigrateActivePaths("clip.mov", "final.mov")
	if err != nil || len(migs) != 1 {
		t.Fatal(migs, err)
	}
	id = migs[0].NewID
	if got, _, _ := spool.DrainBase(id); got != b {
		t.Errorf("after a rename: %+v, want %+v", got, b)
	}
	if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='draining' WHERE id=?`, id); err != nil {
		t.Fatal(err)
	}
	if err := spool.ClaimDrainBaseStaged(id, 88); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := spool.DrainBase(id); got.Earlier != "" || !got.CarriedOnly(sum("one")) {
		t.Errorf("another claim: %+v", got)
	}
	if err := spool.RestoreDrainBase(id, 88, b); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := spool.DrainBase(id); got != b {
		t.Errorf("put back: %+v, want %+v", got, b)
	}
	// All its bytes are on the server: nothing older counts.
	if ok, err := spool.RequeueUnadmittedDrain(DrainCommitItem{SpoolID: id, NFSPath: "final.mov", SpoolFile: "/spool/files/clip.mov", Size: 3}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if got, _, _ := spool.DrainBase(id); !got.CarriedOnly(sum("one")) {
		t.Errorf("a finished upload: %+v", got)
	}
	// A claim from before the checksums: what it carried stays unknown.
	if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='draining',claim_sha256=NULL,claim_size=0 WHERE id=?`, id); err != nil {
		t.Fatal(err)
	}
	if b, _, _ := spool.DrainBase(id); b.CarriedOnly(sum("one")) || b.CarriedOnly(nil) {
		t.Errorf("an unknown send: %+v", b)
	}
	if b := send("one", true); b.CarriedOnly(sum("one")) || !b.Carried(3, sum("one")) || b.Carried(0, nil) {
		t.Errorf("after an unknown send: %+v", b)
	}
	if err := spool.NoteResend(id, 78); err == nil {
		t.Error("a number that the row did not claim was noted")
	}
	for i := 0; i < 200; i++ {
		b = send(string(make([]byte, i)), true)
	}
	if len(b.Earlier) != sentRecordsMax*sentRecord || b.CarriedOnly(sum(string(make([]byte, 199)))) {
		t.Errorf("%d bytes of records", len(b.Earlier))
	}
	// The oldest go, not the newest.
	if !b.Carried(198, nil) || !b.Carried(199-sentRecordsMax, nil) || b.Carried(198-sentRecordsMax, nil) {
		t.Error("the list does not hold the newest sends")
	}
}

// A rewrite in place keeps the record: until its first byte, the file still holds
// what an earlier send carried. Another file starts a new record.
func TestClaimOfARewriteKeepsTheRecord(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	sum := func(body string) []byte { h := sha256.Sum256([]byte(body)); return h[:] }
	id := seedReadyRow(t, s, spool, "clip.mov", 3)
	holds := func(body string) {
		t.Helper()
		if _, err := s.DB().Exec(`UPDATE spool_entries SET drain_state='draining',sha256=?,size=? WHERE id=?`, sum(body), len(body), id); err != nil {
			t.Fatal(err)
		}
	}
	over := func(ino uint64) SpoolBase {
		t.Helper()
		if err := spool.ClaimDrainBaseOver(id, ino, 11, 12, 3); err != nil {
			t.Fatal(err)
		}
		b, _, err := spool.DrainBase(id)
		if err != nil || b.MtimeNs != 11 || b.CtimeNs != 12 || b.Len != 3 {
			t.Fatalf("%+v, %v", b, err)
		}
		return b
	}
	holds("one")
	if b := over(77); !b.CarriedOnly(sum("one")) { // a file that no send of this row made
		t.Errorf("the first claim: %+v", b)
	}
	holds("two")
	for range 2 { // the second try carries the same
		if b := over(77); b.CarriedOnly(sum("two")) || !b.Carried(3, sum("one")) || !b.Carried(3, sum("two")) || len(b.Earlier) != sentRecord {
			t.Errorf("the rewrite: %+v", b)
		}
	}
	holds("six")
	if b := over(78); !b.CarriedOnly(sum("six")) {
		t.Errorf("another file: %+v", b)
	}
}
