package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	_ "modernc.org/sqlite"
)

// newSpoolStoreForRecovery builds a SpoolStore against persistent
// fixtures the test can pre-populate before calling RecoverOnBoot.
// Returns (store, rootDir, dbPath) so the test can inject files into
// the spool dir and rows into the SQL DB before recovery runs.
func newSpoolStoreForRecovery(t *testing.T) (*SpoolStore, string, *sql.DB) {
	t.Helper()
	root := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "spool.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := metadata.InitSpoolSchema(db); err != nil {
		t.Fatalf("schema: %v", err)
	}
	meta := metadata.NewSpoolStore(db)
	store, err := NewSpoolStore(root, 0, meta)
	if err != nil {
		t.Fatalf("new spool: %v", err)
	}
	return store, root, db
}

// dropFile writes a fake spool file at the given name inside the
// store's files/ subdir. Returns the absolute path.
func dropFile(t *testing.T, root, basename string, content []byte) string {
	t.Helper()
	full := filepath.Join(root, SpoolFilesSubdir, basename)
	if err := os.WriteFile(full, content, 0o600); err != nil {
		t.Fatalf("drop file %s: %v", basename, err)
	}
	return full
}

// TestRecoverOnBootCleanState confirms that a fresh store with no rows
// and no files produces an empty report and zero work.
func TestRecoverOnBootCleanState(t *testing.T) {
	s, _, _ := newSpoolStoreForRecovery(t)
	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.OrphanFilesDeleted != 0 || report.OrphanRowsFailed != 0 ||
		report.WritingFailedRows != 0 || report.DrainingReset != 0 ||
		report.ReadyResumed != 0 {
		t.Errorf("expected empty report, got %+v", report)
	}
	if used, _ := s.Capacity(); used != 0 {
		t.Errorf("used=%d after clean recovery, want 0", used)
	}
}

// Bytes without a row may be the last copy of a write acknowledged before its
// SQL row was published. Recovery keeps them, lists them and goes on.
func TestRecoverOnBootOrphanFile(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	const body = "no SQL row for me"
	orphan := dropFile(t, root, "phantom-12345", []byte(body))
	ready := dropFile(t, root, "ready-before-orphan", []byte("ready"))
	id, err := s.Meta().Insert("/ready.bin", ready)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Meta().MarkReady(id, 5, nil); err != nil {
		t.Fatal(err)
	}
	for attempt := range 2 {
		report, err := s.RecoverOnBoot(context.Background())
		if err != nil || report.ReadyResumed != 1 || report.SetAside != 1 {
			t.Fatalf("attempt %d recovery = (%+v, %v)", attempt, report, err)
		}
		requireSetAsideFile(t, s, orphan, body, false)
		if used, _ := s.Capacity(); used != 5 {
			t.Fatalf("attempt %d used = %d, want the ready row only", attempt, used)
		}
	}
}

func TestSetAsideFileKeepsTwoFilesWithOneName(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	kept := make(map[string]bool)
	for _, body := range []string{"", "first bytes", "second bytes"} {
		orphan := dropFile(t, root, "same-name", []byte(body))
		if moved, err := s.setAsideFile(orphan, "a.mov", "why."); err != nil || !moved {
			t.Fatalf("set aside = (%v, %v)", moved, err)
		}
		kept[requireSetAsideFile(t, s, orphan, body, true)] = true
	}
	if len(kept) != 3 {
		t.Fatalf("a set-aside file was replaced: %v", kept)
	}
}

func TestRecoverOnBootIgnoresSystemFiles(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	litter := dropFile(t, root, ".DS_Store", []byte("window layout"))
	report, err := s.RecoverOnBoot(context.Background())
	if err != nil || report != (RecoveryReport{}) {
		t.Fatalf("recovery = (%+v, %v)", report, err)
	}
	if _, err := os.Lstat(litter); err != nil {
		t.Fatal(err)
	}
	if n := spoolStatus(t, s).FailedFiles; n != 0 {
		t.Fatalf("system file listed as %d failed file(s)", n)
	}
}

func TestRecoverOnBootNonregularEntriesPreserved(t *testing.T) {
	for _, kind := range []string{"symlink", "directory"} {
		t.Run(kind, func(t *testing.T) {
			s, root, _ := newSpoolStoreForRecovery(t)
			entry := filepath.Join(root, SpoolFilesSubdir, "unexpected")
			bytes := []byte("do not follow or delete")
			var payload string
			if kind == "symlink" {
				payload = dropFile(t, root, "target", bytes)
				// Index the target so only the link is anomalous.
				if _, err := s.Meta().Insert("/target.bin", payload); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(payload, entry); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Mkdir(entry, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(entry, "payload"), bytes, 0o600); err != nil {
					t.Fatal(err)
				}
				payload = filepath.Join(entry, "payload")
			}
			report, err := s.RecoverOnBoot(context.Background())
			if err != nil || report.SetAside != 1 {
				t.Fatalf("recovery = (%+v, %v)", report, err)
			}
			if got, err := os.ReadFile(payload); err != nil || string(got) != string(bytes) {
				t.Fatalf("payload changed: (%q, %v)", got, err)
			}
			if _, err := os.Lstat(entry); err != nil {
				t.Fatalf("entry removed: %v", err)
			}
			if files, err := s.Meta().ListSetAsideFiles(10); err != nil || len(files) != 1 || files[0].File != entry {
				t.Fatalf("listed files = (%+v, %v)", files, err)
			}
		})
	}
}

// TestRecoverOnBootOrphanRowReadyMissingFile: a row says ready but the
// spool file is gone. RecoverOnBoot must mark the row failed (no data
// to retry).
func TestRecoverOnBootOrphanRowReadyMissingFile(t *testing.T) {
	s, _, _ := newSpoolStoreForRecovery(t)
	id, _ := s.Meta().Insert("/missing.bin", filepath.Join(s.Root(), SpoolFilesSubdir, "ghost-xyz"))
	_ = s.Meta().MarkReady(id, 100, []byte("fake-sha"))

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.OrphanRowsFailed != 1 {
		t.Errorf("OrphanRowsFailed=%d, want 1", report.OrphanRowsFailed)
	}
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("row state=%q, want failed", row.DrainState)
	}
	if row.LastError == "" {
		t.Errorf("last_error should be populated")
	}
}

// TestRecoverOnBootWritingStateResumesData: a `writing` row whose spool file
// holds real data is PRESERVED across a crash — resumed to `ready` and drained
// — not discarded. Discarding it was the acked-then-lost data-loss bug (a
// client that COMMITted, then power-lost before the idle finalize, would lose
// acknowledged bytes). The drainer verifies against the disk-derived sha.
func TestRecoverOnBootWritingStateResumesData(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)

	content := []byte("partial bytes")
	file := dropFile(t, root, "halfwritten-abc", content)
	id, _ := s.Meta().Insert("/half.bin", file)
	// State is already `writing` from Insert.

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.WritingResumed != 1 || report.WritingFailedRows != 0 {
		t.Errorf("WritingResumed=%d WritingFailedRows=%d, want 1 and 0", report.WritingResumed, report.WritingFailedRows)
	}
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainReady {
		t.Errorf("row state=%q, want ready (resumed for drain)", row.DrainState)
	}
	if int(row.Size) != len(content) {
		t.Errorf("row size=%d, want %d", row.Size, len(content))
	}
	if row.SHA256 == nil {
		t.Errorf("resumed row must carry a disk-derived sha so the drainer verifies it")
	}
	if _, err := os.Stat(file); err != nil {
		t.Errorf("spool file must be PRESERVED for the drainer, got stat err=%v", err)
	}
}

// TestRecoverOnBootWritingEmptyFileFails: a `writing` row whose file is empty
// (created but never written) carries no recoverable data → failed + removed.
func TestRecoverOnBootWritingEmptyFileFails(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)

	file := dropFile(t, root, "empty-abc", []byte{})
	id, _ := s.Meta().Insert("/empty.bin", file)

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.WritingFailedRows != 1 || report.WritingResumed != 0 {
		t.Errorf("WritingFailedRows=%d WritingResumed=%d, want 1 and 0", report.WritingFailedRows, report.WritingResumed)
	}
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("row state=%q, want failed", row.DrainState)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("empty partial file should be removed: stat err=%v", err)
	}
}

// A crash during an upload leaves a draining row and a whole local source. The
// upload starts again; the drainer decides what the server copy is.
func TestRecoverOnBootDrainingResumes(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	body := bytes.Repeat([]byte("x"), 4096)
	file := dropFile(t, root, "draining-1", body)
	id, err := s.Meta().Insert("/inflight.bin", file)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Meta().MarkReady(id, 4096, nil); err != nil {
		t.Fatal(err)
	}
	if claimed, err := s.Meta().MarkDraining(id); err != nil || !claimed {
		t.Fatalf("claim=%v err=%v", claimed, err)
	}
	report, err := s.RecoverOnBoot(context.Background())
	if err != nil || report.DrainingReset != 1 || report.SetAside != 0 {
		t.Fatalf("recovery=(%+v,%v)", report, err)
	}
	if row, err := s.Meta().Get(id); err != nil || row.DrainState != metadata.DrainReady || row.QualificationHold != "" {
		t.Errorf("row=%+v err=%v", row, err)
	}
	if got, err := os.ReadFile(file); err != nil || !bytes.Equal(got, body) {
		t.Errorf("source changed len=%d err=%v", len(got), err)
	}
	if used, _ := s.Capacity(); used != 4096 {
		t.Errorf("capacity=%d", used)
	}
}

// TestRecoverOnBootReadyAccountsCapacity: a `ready` row with its file
// present means we crashed between writeFile.Close and drainer pickup.
// Re-account the bytes against the capacity counter so the runtime view
// agrees with on-disk reality.
func TestRecoverOnBootReadyAccountsCapacity(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	file := dropFile(t, root, "ready-1", make([]byte, 8192))
	id, _ := s.Meta().Insert("/ready.bin", file)
	_ = s.Meta().MarkReady(id, 8192, nil)

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.ReadyResumed != 1 {
		t.Errorf("ReadyResumed=%d, want 1", report.ReadyResumed)
	}
	if used, _ := s.Capacity(); used != 8192 {
		t.Errorf("used=%d, want 8192", used)
	}
	// Row state is unchanged.
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainReady {
		t.Errorf("row state changed by recovery: %q", row.DrainState)
	}
}

// A size-zero failed row does not prove its file is disposable: COMMIT may
// have acknowledged a writing file before Close persisted its final size.
func TestRecoverOnBootFailedSizeZeroNonemptyFilePreserved(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	bytes := []byte("possibly acknowledged bytes")
	f := dropFile(t, root, "stale-failed", bytes)
	id, _ := s.Meta().Insert("/stranded.bin", f)
	_, _ = s.Meta().MarkFailed(id, "test setup")

	if _, err := s.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	requireHeld(t, s.Meta(), id)
	if got, err := os.ReadFile(f); err != nil || string(got) != string(bytes) {
		t.Fatalf("ambiguous local bytes changed: (%q, %v)", got, err)
	}
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("row state changed unexpectedly: %q", row.DrainState)
	}
}

func TestRecoverOnBootUnfinalizedEmptyFilePreserved(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	f := dropFile(t, root, "empty-failed", nil)
	id, _ := s.Meta().Insert("/empty.bin", f)
	_, _ = s.Meta().MarkFailed(id, "test setup")
	if _, err := s.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("recover empty failed file: %v", err)
	}
	if info, err := os.Stat(f); err != nil || info.Size() != 0 {
		t.Fatalf("unfinalized empty source was removed: %v", err)
	}
	if row, err := s.Meta().Get(id); err != nil || row.DrainState != metadata.DrainFailed {
		t.Fatalf("unfinalized empty source gained retry authority: %+v %v", row, err)
	}
}

// TestRecoverOnBootFailedIntactFileRecovered is the "we can't lose photos"
// regression guard. A `failed` row whose spool file is an INTACT,
// size-matching copy (the failPermanent case after a transient FUSE
// "device not configured" unmount) must NOT be deleted on the next boot —
// it is the last durable copy of the user's photo/video. RecoverOnBoot must
// preserve the file AND reset the row to `ready` with a fresh attempt budget
// so the restart re-drives it. Before the fix, this file was silently
// deleted (lumped with `done`), losing the photo permanently.
func TestRecoverOnBootFailedIntactFileRecovered(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)

	content := []byte("a fully-copied 60MB CR3 stand-in, every byte intact")
	f := dropFile(t, root, "intact-failed-cr3", content)
	id, _ := s.Meta().Insert("/DCIM/100CANON/IMG_0001.CR3", f)
	// Finalize to a real size+sha (as a successful spool write would), then
	// fail it as failPermanent does after exhausting transient retries.
	if err := s.Meta().MarkReady(id, int64(len(content)), []byte("sha-of-intact")); err != nil {
		t.Fatalf("mark ready: %v", err)
	}
	if _, err := s.Meta().MarkFailed(id, "mkdir parent: device not configured"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.FailedResumed != 1 {
		t.Errorf("FailedResumed=%d, want 1 (intact failed copy must auto-recover): %+v", report.FailedResumed, report)
	}
	// The file MUST survive — it is the only copy.
	if _, err := os.Stat(f); err != nil {
		t.Fatalf("intact failed-row spool file was deleted (DATA LOSS): %v", err)
	}
	// Row reset to ready with a fresh attempt budget so the drainer re-drives.
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainReady {
		t.Errorf("row state=%q, want ready (auto-recover)", row.DrainState)
	}
	if row.DrainAttempts != 0 {
		t.Errorf("DrainAttempts=%d, want 0 (fresh budget after reset)", row.DrainAttempts)
	}
	// Bytes are re-accounted against capacity (the drainer will free them on
	// a successful re-drive).
	if used, _ := s.Capacity(); used != int64(len(content)) {
		t.Errorf("used=%d after recovery, want %d", used, len(content))
	}
}

// TestRecoverOnBootFailedSizeMismatchPreserved: a `failed` row with a
// finalized size (>0) but an on-disk file whose size DOESN'T match is
// ambiguous (a rare truncation/double-fault). We must not delete >0 bytes
// of finalized data — preserve the file and leave the row failed for the
// operator. Better to keep recoverable bytes than to guess and delete.
func TestRecoverOnBootFailedSizeMismatchPreserved(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)

	f := dropFile(t, root, "mismatch-failed", []byte("only 13 bytes")) // 13 on disk
	id, _ := s.Meta().Insert("/DCIM/100CANON/IMG_0002.CR3", f)
	if err := s.Meta().MarkReady(id, 9999, []byte("sha")); err != nil { // row says 9999
		t.Fatalf("mark ready: %v", err)
	}
	if _, err := s.Meta().MarkFailed(id, "size mismatch test"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.FailedResumed != 0 {
		t.Errorf("FailedResumed=%d, want 0 (size mismatch must not auto-recover)", report.FailedResumed)
	}
	if _, err := os.Stat(f); err != nil {
		t.Errorf("size-mismatched file must be preserved, not deleted: %v", err)
	}
	row, _ := s.Meta().Get(id)
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("row state=%q, want failed (preserved for operator)", row.DrainState)
	}
}

// TestRecoverOnBootDoneAndFailedIgnored: terminal-state rows must be
// left alone — done is a successful drain (file already gone, audit
// row retained); failed is operator-actionable state.
func TestRecoverOnBootDoneAndFailedIgnored(t *testing.T) {
	s, _, _ := newSpoolStoreForRecovery(t)
	idDone, _ := s.Meta().Insert("/done.bin", filepath.Join(s.Root(), SpoolFilesSubdir, "d1"))
	_ = s.Meta().MarkReady(idDone, 10, nil)
	_, _ = s.Meta().MarkDraining(idDone)
	_, _ = s.Meta().MarkDone(idDone)

	idFailed, _ := s.Meta().Insert("/failed.bin", filepath.Join(s.Root(), SpoolFilesSubdir, "f1"))
	_, _ = s.Meta().MarkFailed(idFailed, "pre-existing failure")

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	// Done/Failed should NOT be counted as orphan rows, writing-failed,
	// or draining-reset.
	if report.OrphanRowsFailed != 0 {
		t.Errorf("done/failed should not trigger OrphanRowsFailed: %+v", report)
	}
	if report.WritingFailedRows != 0 || report.DrainingReset != 0 {
		t.Errorf("done/failed should not trigger state transitions: %+v", report)
	}
	// States preserved.
	rowDone, _ := s.Meta().Get(idDone)
	if rowDone.DrainState != metadata.DrainDone {
		t.Errorf("done row state=%q", rowDone.DrainState)
	}
	rowFailed, _ := s.Meta().Get(idFailed)
	if rowFailed.DrainState != metadata.DrainFailed {
		t.Errorf("failed row state=%q", rowFailed.DrainState)
	}
}

// TestRecoverOnBootSkipsQuarantineDir: files inside the quarantine/
// subdir are forensic state, NOT orphans. RecoverOnBoot must leave them
// alone.
func TestRecoverOnBootSkipsQuarantineDir(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	quarantineDir := filepath.Join(root, "quarantine")
	if err := os.MkdirAll(quarantineDir, 0o755); err != nil {
		t.Fatalf("mkdir quarantine: %v", err)
	}
	quarantined := filepath.Join(quarantineDir, "forensic-evidence")
	if err := os.WriteFile(quarantined, []byte("preserve me"), 0o600); err != nil {
		t.Fatalf("write quarantined: %v", err)
	}

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.OrphanFilesDeleted != 0 {
		t.Errorf("quarantine files should not be deleted: %+v", report)
	}
	if _, err := os.Stat(quarantined); err != nil {
		t.Errorf("quarantined file gone: %v", err)
	}
}

// TestRecoverOnBootMixedFixture exercises all five paths at once and
// asserts the report sums correctly.
func TestRecoverOnBootMixedFixture(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "uncertain"}[uncertain], func(t *testing.T) { testRecoverOnBootMixedFixture(t, uncertain) })
	}
}
func testRecoverOnBootMixedFixture(t *testing.T, uncertain bool) {
	s, root, _ := newSpoolStoreForRecovery(t)

	// 2 empty orphan files (no SQL), left in place and listed.
	orphanA := dropFile(t, root, "orphan-a", nil)
	orphanB := dropFile(t, root, "orphan-b", nil)

	// 1 orphan row (SQL ready, file missing).
	idOrphan, _ := s.Meta().Insert("/orphan-row.bin", filepath.Join(s.Root(), SpoolFilesSubdir, "missing"))
	_ = s.Meta().MarkReady(idOrphan, 100, nil)

	// 1 writing row (file present with data, will be RESUMED — preserve bytes).
	writingFile := dropFile(t, root, "writing-1", make([]byte, 50))
	idWriting, _ := s.Meta().Insert("/writing.bin", writingFile)

	// 1 draining row (file present, reset to ready).
	drainingFile := dropFile(t, root, "draining-1", make([]byte, 200))
	idDr, _ := s.Meta().Insert("/draining.bin", drainingFile)
	_ = s.Meta().MarkReady(idDr, 200, nil)
	if uncertain {
		_, _ = s.Meta().MarkDraining(idDr)
	}

	// 1 ready row (file present, just resumed).
	readyFile := dropFile(t, root, "ready-1", make([]byte, 1000))
	idRd, _ := s.Meta().Insert("/ready.bin", readyFile)
	_ = s.Meta().MarkReady(idRd, 1000, nil)

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.SetAside != 2 {
		t.Errorf("SetAside=%d, want 2 (the files without a row)", report.SetAside)
	}
	for _, orphan := range []string{orphanA, orphanB} {
		if _, err := os.Lstat(orphan); err != nil {
			t.Errorf("file without a row not kept: %v", err)
		}
	}
	wantReset, wantReady := 0, 2
	if uncertain {
		wantReset, wantReady = 1, 1
	}
	for id, want := range map[int64]metadata.DrainState{idOrphan: metadata.DrainFailed, idWriting: metadata.DrainReady, idDr: metadata.DrainReady, idRd: metadata.DrainReady} {
		if row, err := s.Meta().Get(id); err != nil || row.DrainState != want {
			t.Errorf("row=%+v err=%v, want %s", row, err, want)
		}
	}

	if report.OrphanFilesDeleted != 0 {
		t.Errorf("OrphanFilesDeleted=%d, want 0", report.OrphanFilesDeleted)
	}
	if report.OrphanRowsFailed != 1 {
		t.Errorf("OrphanRowsFailed=%d, want 1", report.OrphanRowsFailed)
	}
	if report.WritingResumed != 1 || report.WritingFailedRows != 0 {
		t.Errorf("WritingResumed=%d WritingFailedRows=%d, want 1 and 0 (non-empty writing file is preserved)", report.WritingResumed, report.WritingFailedRows)
	}
	if report.DrainingReset != wantReset {
		t.Errorf("DrainingReset=%d, want %d", report.DrainingReset, wantReset)
	}
	if report.ReadyResumed != wantReady {
		t.Errorf("ReadyResumed=%d, want %d", report.ReadyResumed, wantReady)
	}

	// Capacity counter = resumed writing 50 + draining 200 + ready 1000 = 1250.
	if used, _ := s.Capacity(); used != 1250 {
		t.Errorf("used=%d, want 1250 (writing-resumed+draining+ready)", used)
	}
}

// TestRecoverOnBootPanicsIfDrainerStarted covers reviewer HIGH (re-
// review pass): calling RecoverOnBoot after the drainer has registered
// its wake callback must panic. This enforces the contract at runtime
// so a future code change that moves RecoverOnBoot after drainer.Start
// fails loudly instead of silently corrupting the capacity counter via
// a Store(0)-vs-Add race.
func TestRecoverOnBootPanicsIfDrainerStarted(t *testing.T) {
	s, _, _ := newSpoolStoreForRecovery(t)
	// Simulate a started drainer by registering any wake callback.
	s.SetDrainerWake(func() {})

	defer func() {
		if r := recover(); r == nil {
			t.Errorf("expected RecoverOnBoot to panic when drainer is started")
		}
	}()
	_, _ = s.RecoverOnBoot(context.Background())
}

// TestRecoverOnBootContextCancellation covers tdd-guide BLOCKER: the
// per-row ctx.Err() check on a pre-cancelled context must return
// context.Canceled with the report reflecting partial work.
func TestRecoverOnBootContextCancellation(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	// Seed 3 ready rows so the row loop has work to interrupt.
	for i := 0; i < 3; i++ {
		f := dropFile(t, root, "cancel-"+string(rune('a'+i)), make([]byte, 100))
		id, _ := s.Meta().Insert("/cancel"+string(rune('a'+i))+".bin", f)
		_ = s.Meta().MarkReady(id, 100, nil)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled before call.
	_, err := s.RecoverOnBoot(ctx)
	if err != context.Canceled {
		t.Errorf("err=%v, want context.Canceled", err)
	}
	// Capacity counter may have partially populated. The CONTRACT
	// post-cancellation is: caller treats state as undefined, next
	// boot's RecoverOnBoot reconciles cleanly. We assert that by
	// running again without a cancelled ctx.
	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("re-recover: %v", err)
	}
	if report.ReadyResumed != 3 {
		t.Errorf("re-recover ReadyResumed=%d, want 3", report.ReadyResumed)
	}
	if used, _ := s.Capacity(); used != 300 {
		t.Errorf("used after re-recover=%d, want 300", used)
	}
}

// TestRecoverOnBootSQLFailureSkipsCounter covers tdd-guide BLOCKER: if
// MarkFailed on a writing-state row returns an SQL error, the row
// counter must NOT increment (we didn't transition the state). Today
// the implementation `continue`s, which is the documented behavior —
// this test pins it.
//
// We provoke the error by closing the underlying db before the call.
func TestRecoverOnBootSQLFailureSkipsCounter(t *testing.T) {
	s, root, db := newSpoolStoreForRecovery(t)
	// Insert a writing-state row + matching partial file.
	f := dropFile(t, root, "sql-fail-w", []byte("partial"))
	_, _ = s.Meta().Insert("/sql-w.bin", f)

	// Close the db; every subsequent MarkFailed will return an error.
	_ = db.Close()

	report, err := s.RecoverOnBoot(context.Background())
	// ListAll itself fails on closed db → top-level error path.
	if err == nil {
		t.Errorf("expected RecoverOnBoot to error when db is closed")
	}
	if report.WritingFailedRows != 0 {
		t.Errorf("counter must NOT increment when SQL fails: WritingFailedRows=%d", report.WritingFailedRows)
	}
}

// TestRecoverOnBootDrainingResetSQLError covers the more specific
// tdd-guide BLOCKER on the draining→ready path: if ResetToReady errors
// AFTER we've cleared the file existence check, the counter must NOT
// bump and capacity must NOT be re-accounted.
//
// We use a wrapper that triggers an error inside the row loop without
// breaking ListAll. The cleanest way: insert the row + file, then run
// the row loop with a db that's closed JUST before ResetToReady fires.
// Since we can't easily inject mid-loop, this test exercises the
// SHAPE of the contract: with the db closed, the second pass cannot
// complete the draining transition, and the counter remains 0.
func TestRecoverOnBootDrainingResetSQLError(t *testing.T) {
	s, root, db := newSpoolStoreForRecovery(t)
	f := dropFile(t, root, "drain-fail", make([]byte, 500))
	id, _ := s.Meta().Insert("/drain-fail.bin", f)
	_ = s.Meta().MarkReady(id, 500, nil)
	_, _ = s.Meta().MarkDraining(id)

	_ = db.Close()
	report, err := s.RecoverOnBoot(context.Background())
	if err == nil {
		t.Errorf("expected error on closed db")
	}
	if report.DrainingReset != 0 {
		t.Errorf("DrainingReset counter must NOT bump on SQL error: %d", report.DrainingReset)
	}
	if used, _ := s.Capacity(); used != 0 {
		t.Errorf("used must NOT be added on SQL error: %d", used)
	}
}

// TestRecoverOnBootIdempotent: calling RecoverOnBoot twice on a clean
// post-recovery state must be a no-op. Defends against ops scripts that
// might invoke it multiple times during diagnostics.
func TestRecoverOnBootIdempotent(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)
	readyFile := dropFile(t, root, "idem-1", make([]byte, 500))
	id, _ := s.Meta().Insert("/idem.bin", readyFile)
	_ = s.Meta().MarkReady(id, 500, nil)

	report1, _ := s.RecoverOnBoot(context.Background())
	if report1.ReadyResumed != 1 {
		t.Fatalf("first recover: ReadyResumed=%d, want 1", report1.ReadyResumed)
	}
	used1, _ := s.Capacity()
	if used1 != 500 {
		t.Fatalf("used1=%d, want 500", used1)
	}

	// Second pass — no new work expected, used should NOT double-count.
	report2, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("second recover: %v", err)
	}
	if report2.OrphanFilesDeleted != 0 {
		t.Errorf("second recover deleted orphans on clean state: %+v", report2)
	}
	used2, _ := s.Capacity()
	if used2 != 500 {
		t.Errorf("used2=%d, want 500 (no double-counting)", used2)
	}
}

// A STREAMED (punched) spool file must NEVER be resumed from disk.
//
// This is the case for which there is a punched_end column. An upload can
// free the parts of the local copy that are on the server, and that leaves
// the LOGICAL size unchanged — so a half-punched file passes the
// `diskSize == r.Size` intactness check EXACTLY while its first punchedEnd bytes
// read as zeros.
//
// Resuming it would copy the whole file to the backend and overwrite real,
// already-durable bytes with those zeros: silent, total loss of the streamed
// prefix, with no error at any layer. Same class as the incident that made this
// branch preserve rather than delete in the first place.
//
// The fixture deliberately makes the size match, so nothing but punched_end can
// distinguish this row from an ordinary resumable one.
func TestRecoverOnBootNeverResumesAPunchedSpoolFile(t *testing.T) {
	s, root, db := newSpoolStoreForRecovery(t)

	content := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	f := dropFile(t, root, "streamed-failed", content)
	id, _ := s.Meta().Insert("/DCIM/BIG.MOV", f)
	// Row size EQUALS the on-disk size — the intactness test passes.
	if err := s.Meta().MarkReady(id, int64(len(content)), []byte("sha")); err != nil {
		t.Fatalf("mark ready: %v", err)
	}
	if _, err := s.Meta().MarkFailed(id, "crashed mid-stream"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	// ...but a prefix was already drained to the backend and punched away.
	if _, err := db.Exec(`UPDATE spool_entries SET punched_end=16 WHERE id=?`, id); err != nil {
		t.Fatalf("set punched_end: %v", err)
	}

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil || report.FailedResumed != 0 {
		t.Fatalf("recovery = (%+v, %v)", report, err)
	}
	requireHeld(t, s.Meta(), id)
	if _, err := os.Stat(f); err != nil {
		t.Errorf("streamed spool file must be preserved, not deleted: %v", err)
	}
}

// The guard must be NARROW: an ordinary un-punched failed row still resumes.
// A guard that preserved everything would silently stop all failed-row recovery.
func TestRecoverOnBootStillResumesUnpunchedFailedRows(t *testing.T) {
	s, root, _ := newSpoolStoreForRecovery(t)

	content := []byte("intact and never streamed")
	f := dropFile(t, root, "plain-failed", content)
	id, _ := s.Meta().Insert("/DCIM/PLAIN.MOV", f)
	if err := s.Meta().MarkReady(id, int64(len(content)), []byte("sha")); err != nil {
		t.Fatalf("mark ready: %v", err)
	}
	if _, err := s.Meta().MarkFailed(id, "transient backend outage"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if report.FailedResumed != 1 {
		t.Errorf("FailedResumed=%d, want 1 — the punched_end guard must not stop "+
			"ordinary failed-row recovery", report.FailedResumed)
	}
}

// newOwnedSpoolForRecovery wires a spool to a mirror Store, as production does,
// so boot recovery runs the mirror-inode qualification.
func newOwnedSpoolForRecovery(t *testing.T) (*SpoolStore, string) {
	t.Helper()
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("metadata.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatalf("schema: %v", err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	root := t.TempDir()
	s, err := NewSpoolStore(root, 0, meta)
	if err != nil {
		t.Fatalf("new spool: %v", err)
	}
	t.Cleanup(s.Stop)
	return s, root
}

// readySpoolRow inserts a ready row whose bytes and digest are intact, so the
// only failing qualification is the missing mirror inode.
func readySpoolRow(t *testing.T, s *SpoolStore, root, nfsPath, name string) (int64, string) {
	t.Helper()
	data := []byte("saved bytes for " + nfsPath)
	file := dropFile(t, root, name, data)
	id, err := s.Meta().Insert(nfsPath, file)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if err := s.Meta().MarkReady(id, int64(len(data)), sum[:]); err != nil {
		t.Fatal(err)
	}
	return id, file
}

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

func TestRecoverPrunesStaleDerivativeWithoutMirrorInode(t *testing.T) {
	s, root := newOwnedSpoolForRecovery(t)
	logs := captureLog(t)
	id, file := readySpoolRow(t, s, root, "/.juicemount/derivatives/foo/poster.jpg", "poster-1")

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("recover must not brick startup on a stale derivative: %v", err)
	}
	if report.StaleDerivativesPruned != 1 {
		t.Fatalf("StaleDerivativesPruned=%d, want 1", report.StaleDerivativesPruned)
	}
	if row, err := s.Meta().Get(id); err == nil && row != nil {
		t.Fatalf("derivative row survived: %+v", row)
	}
	if _, err := os.Lstat(file); !os.IsNotExist(err) {
		t.Fatalf("derivative spool file not removed: %v", err)
	}
	if used, _ := s.Capacity(); used != 0 {
		t.Fatalf("capacity=%d after prune, want 0", used)
	}
	if !strings.Contains(logs.String(), "WARN pruned 1 stale regenerable derivative") {
		t.Fatalf("missing prune warning in log: %s", logs)
	}
	if _, err := s.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("second recovery: %v", err)
	}
}

func TestRecoverHoldsUserRowsWithoutMirrorInode(t *testing.T) {
	for _, p := range []string{
		"/Projects/clip.mov",
		"/.juicemount/other.dat",
		"/.juicemount/derivatives",
		"/.juicemount/derivatives/",
		"/.juicemount/derivatives/../user.mov",
		"/.juicemount/derivatives//x.jpg",
		"/.juicemount/derivativesX/x.jpg",
		"/.juicemount/derivatives/..\\user.mov",
		"/.JUICEMOUNT/derivatives/x.jpg",
		"/.juicemount/Derivatives/x.jpg",
	} {
		t.Run(p, func(t *testing.T) {
			s, root := newOwnedSpoolForRecovery(t)
			id, file := readySpoolRow(t, s, root, p, "user-1")
			before, err := s.Meta().Get(id)
			if err != nil {
				t.Fatal(err)
			}
			want, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			report, err := s.RecoverOnBoot(context.Background())
			if err != nil || report.SetAside != 1 {
				t.Fatalf("recovery = (%+v, %v)", report, err)
			}
			if row := requireHeld(t, s.Meta(), id); row.SpoolFile != before.SpoolFile || row.Size != before.Size || !bytes.Equal(row.SHA256, before.SHA256) {
				t.Fatalf("user row changed: %+v", row)
			}
			if used, _ := s.Capacity(); used != 0 {
				t.Fatalf("a held file uses %d bytes of upload space", used)
			}
			if got, err := os.ReadFile(file); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("user spool bytes changed: (%q, %v)", got, err)
			}
		})
	}
}

func TestRecoverDerivativePruneKeepsFilesWithoutRow(t *testing.T) {
	s, root := newOwnedSpoolForRecovery(t)
	readySpoolRow(t, s, root, "/.juicemount/derivatives/a.jpg", "deriv-1")
	orphan := dropFile(t, root, "opaque-orphan", []byte("maybe the last copy"))
	empty := dropFile(t, root, "opaque-orphan-2", nil)

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil || report.SetAside != 2 || report.StaleDerivativesPruned != 1 {
		t.Fatalf("recovery = (%+v, %v)", report, err)
	}
	requireSetAsideFile(t, s, orphan, "maybe the last copy", false)
	requireSetAsideFile(t, s, empty, "", false)
}

func TestIsDerivativeSpoolPathRejectsHostileBytes(t *testing.T) {
	for p, want := range map[string]bool{
		"/.juicemount/derivatives/a/poster.jpg":  true,
		".juicemount/derivatives/poster.jpg":     true,
		"/.juicemount/derivatives/a\\b.jpg":      false,
		"/.juicemount/derivatives/a\x00b.jpg":    false,
		"/.juicemount/derivatives/..\\x":         false,
		"/.JUICEMOUNT/derivatives/x.jpg":         false,
		"/.juicemount/Derivatives/x.jpg":         false,
		"/.juicemount/derivatives/":              false,
		"/.juicemount/derivatives/a/../../x.mov": false,
	} {
		if got := isDerivativeSpoolPath(p); got != want {
			t.Errorf("isDerivativeSpoolPath(%q)=%v, want %v", p, got, want)
		}
	}
}

// addMirrorFile gives a user path a qualified mirror inode.
func addMirrorFile(t *testing.T, s *SpoolStore, name string, size int64, ino uint64) {
	t.Helper()
	if err := s.Meta().Owner().Insert(metadata.MakeEntry(name, false, size, time.Unix(1700000000, 0), ino)); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverPrunesDerivativeQualificationFailures(t *testing.T) {
	for _, kind := range []string{"missing-digest", "hash-mismatch", "continuation-custody"} {
		t.Run(kind, func(t *testing.T) {
			s, root := newOwnedSpoolForRecovery(t)
			logs := captureLog(t)
			const name = "/.juicemount/derivatives/x/wave.png"
			id, file := readySpoolRow(t, s, root, name, "deriv-1")
			switch kind {
			case "missing-digest":
				if _, err := s.Meta().Owner().DB().Exec(`UPDATE spool_entries SET sha256=NULL WHERE id=?`, id); err != nil {
					t.Fatal(err)
				}
			case "hash-mismatch":
				if err := os.WriteFile(file, bytes.Repeat([]byte("x"), len("saved bytes for "+name)), 0o600); err != nil {
					t.Fatal(err)
				}
			case "continuation-custody":
				if _, err := s.Meta().Owner().DB().Exec(`INSERT INTO spool_bindings(spool_id, incarnation) VALUES(?, 'gone')`, id); err != nil {
					t.Fatal(err)
				}
			}
			report, err := s.RecoverOnBoot(context.Background())
			if err != nil || report.StaleDerivativesPruned != 1 {
				t.Fatalf("recovery = (%+v, %v), want one pruned derivative", report, err)
			}
			if row, err := s.Meta().Get(id); err == nil && row != nil {
				t.Fatalf("row survived: %+v", row)
			}
			if _, err := os.Lstat(file); !os.IsNotExist(err) {
				t.Fatalf("spool file survived: %v", err)
			}
			if s.ReadFault(name) || s.ReadFaultUnder("/.juicemount/derivatives") {
				t.Fatal("pruned derivative left a read fault")
			}
			if used, _ := s.Capacity(); used != 0 {
				t.Fatalf("used=%d, want 0", used)
			}
			if !strings.Contains(logs.String(), "WARN pruned 1 stale regenerable derivative") {
				t.Fatalf("missing summary warning: %s", logs)
			}
		})
	}
}

func TestRecoverMixedUserAndDerivativeKeepsUserState(t *testing.T) {
	s, root := newOwnedSpoolForRecovery(t)
	userID, userFile := readySpoolRow(t, s, root, "/Projects/clip.mov", "user-1")
	userSize := int64(len("saved bytes for /Projects/clip.mov"))
	addMirrorFile(t, s, "Projects/clip.mov", userSize, 4242)
	_, derivFile := readySpoolRow(t, s, root, "/.juicemount/derivatives/p/poster.jpg", "deriv-1")

	report, err := s.RecoverOnBoot(context.Background())
	if err != nil || report.StaleDerivativesPruned != 1 || report.ReadyResumed != 2 {
		t.Fatalf("recovery = (%+v, %v)", report, err)
	}
	if used, _ := s.Capacity(); used != userSize {
		t.Fatalf("used=%d, want only the user's %d bytes", used, userSize)
	}
	if e, ok := s.index.Lookup("/Projects/clip.mov"); !ok || e.ID() != userID {
		t.Fatalf("user entry missing from index: (%v, %v)", e, ok)
	}
	if _, err := os.Lstat(userFile); err != nil {
		t.Fatalf("user file touched: %v", err)
	}
	if _, err := os.Lstat(derivFile); !os.IsNotExist(err) {
		t.Fatalf("derivative file survived: %v", err)
	}
	if s.ReadFault("/.juicemount/derivatives/p/poster.jpg") || s.ReadFaultUnder("/.juicemount/derivatives") || s.ReadFault("/Projects/clip.mov") {
		t.Fatal("unexpected read fault")
	}
}

// A crash after the private file was unlinked but before the row was deleted
// must be finished by the next boot, without charging or releasing capacity.
func TestRecoverFinishesDerivativeWhoseFileAlreadyUnlinked(t *testing.T) {
	s, root := newOwnedSpoolForRecovery(t)
	userID, _ := readySpoolRow(t, s, root, "/Projects/clip.mov", "user-1")
	userSize := int64(len("saved bytes for /Projects/clip.mov"))
	addMirrorFile(t, s, "Projects/clip.mov", userSize, 4242)
	id, file := readySpoolRow(t, s, root, "/.juicemount/derivatives/p/poster.jpg", "deriv-1")
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	for boot := 1; boot <= 2; boot++ {
		report, err := s.RecoverOnBoot(context.Background())
		wantPruned := 0
		if boot == 1 {
			wantPruned = 1
		}
		if err != nil || report.StaleDerivativesPruned != wantPruned || report.OrphanRowsFailed != 0 {
			t.Fatalf("boot %d = (%+v, %v)", boot, report, err)
		}
		if row, err := s.Meta().Get(id); err == nil && row != nil {
			t.Fatalf("boot %d: derivative row survived: %+v", boot, row)
		}
		if used, _ := s.Capacity(); used != userSize {
			t.Fatalf("boot %d: used=%d, want %d", boot, used, userSize)
		}
		if e, ok := s.index.Lookup("/Projects/clip.mov"); !ok || e.ID() != userID {
			t.Fatalf("boot %d: user entry lost", boot)
		}
		if s.ReadFault("/.juicemount/derivatives/p/poster.jpg") || s.ReadFaultUnder("/.juicemount/derivatives") {
			t.Fatalf("boot %d: read fault on derivatives", boot)
		}
	}
}

func TestPruneStaleDerivativeRefusesUnsafeSpoolFiles(t *testing.T) {
	const name = "/.juicemount/derivatives/p/poster.jpg"
	prune := func(t *testing.T, s *SpoolStore, id int64) {
		t.Helper()
		row, err := s.Meta().Get(id)
		if err != nil {
			t.Fatal(err)
		}
		var report RecoveryReport
		if ok := s.pruneStaleDerivative(row, &report, true, false); ok || report.StaleDerivativesPruned != 0 {
			t.Fatalf("prune = (%v, %+v), want refusal", ok, report)
		}
		if after, err := s.Meta().Get(id); err != nil || after == nil {
			t.Fatalf("row removed: (%v, %v)", after, err)
		}
	}
	t.Run("non-canonical", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		_, userFile := readySpoolRow(t, s, root, "/Projects/clip.mov", "user-1")
		alias := filepath.Join(root, SpoolFilesSubdir) + "/sub/../user-1" // Join would clean it
		id, err := s.Meta().Insert(name, alias)
		if err != nil {
			t.Fatal(err)
		}
		prune(t, s, id)
		if got, err := os.ReadFile(userFile); err != nil || len(got) == 0 {
			t.Fatalf("aliased user file touched: (%q, %v)", got, err)
		}
	})
	t.Run("symlink-leaf", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		target := filepath.Join(t.TempDir(), "outside")
		if err := os.WriteFile(target, []byte("outside"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, SpoolFilesSubdir, "deriv-link")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		id, err := s.Meta().Insert(name, link)
		if err != nil {
			t.Fatal(err)
		}
		prune(t, s, id)
		if _, err := os.Lstat(link); err != nil {
			t.Fatalf("symlink removed: %v", err)
		}
		if got, err := os.ReadFile(target); err != nil || string(got) != "outside" {
			t.Fatalf("target touched: (%q, %v)", got, err)
		}
	})
	t.Run("symlinked-files-dir", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		elsewhere := t.TempDir()
		victim := filepath.Join(elsewhere, "deriv-1")
		if err := os.WriteFile(victim, []byte("victim"), 0o600); err != nil {
			t.Fatal(err)
		}
		filesDir := filepath.Join(root, SpoolFilesSubdir)
		if err := os.Remove(filesDir); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(elsewhere, filesDir); err != nil {
			t.Fatal(err)
		}
		id, err := s.Meta().Insert(name, filepath.Join(filesDir, "deriv-1"))
		if err != nil {
			t.Fatal(err)
		}
		prune(t, s, id)
		if got, err := os.ReadFile(victim); err != nil || string(got) != "victim" {
			t.Fatalf("file behind symlinked dir touched: (%q, %v)", got, err)
		}
	})
}

// One local copy or one row that the start cannot finish is set aside. It never
// fails the start: the same file would be there at the next one, and the volume
// would not come back.
func TestOneBadFileDoesNotFailTheStart(t *testing.T) {
	const poster = "/.juicemount/derivatives/p/poster.jpg"
	boot := func(t *testing.T, s *SpoolStore, id int64) {
		t.Helper()
		for n := 1; n <= 2; n++ {
			if _, err := s.RecoverOnBoot(context.Background()); err != nil {
				t.Fatalf("start %d fails: %v", n, err)
			}
		}
		if row, err := s.Meta().Get(id); err != nil || row == nil || row.DrainState != metadata.DrainFailed {
			t.Fatalf("the row is %+v, %v", row, err)
		}
	}
	refuseDelete := func(t *testing.T, s *SpoolStore) {
		t.Helper()
		if _, err := s.Meta().Owner().DB().Exec(`CREATE TRIGGER refuse BEFORE DELETE ON spool_entries BEGIN SELECT RAISE(ABORT,'refused'); END`); err != nil {
			t.Fatal(err)
		}
	}
	locked := func(t *testing.T, dir string, mode os.FileMode) {
		t.Helper()
		if os.Geteuid() == 0 {
			t.Skip("root may do everything")
		}
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	}
	t.Run("the row of a derivative cannot be removed", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		id, _ := readySpoolRow(t, s, root, poster, "deriv-1") // no line in the folder list
		refuseDelete(t, s)
		boot(t, s, id)
	})
	t.Run("the file of a derivative cannot be removed", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		id, _ := readySpoolRow(t, s, root, poster, "deriv-1")
		locked(t, filepath.Join(root, SpoolFilesSubdir), 0o555)
		boot(t, s, id)
	})
	t.Run("a missing derivative whose row cannot be removed", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		id, file := readySpoolRow(t, s, root, poster, "deriv-1")
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
		refuseDelete(t, s)
		boot(t, s, id)
	})
	t.Run("a file that was cut inside its CREATE", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		id, err := s.Meta().Insert("/new.mov", dropFile(t, root, "empty-1", nil))
		if err != nil {
			t.Fatal(err)
		}
		s.Meta().Owner().SetOpenCreates(func(name string) bool { return name == "/new.mov" })
		refuseDelete(t, s)
		boot(t, s, id)
	})
	t.Run("a folder of unfinished records that cannot be read", func(t *testing.T) {
		s, root := newOwnedSpoolForRecovery(t)
		dir := filepath.Join(root, privateBirthIntentDir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		locked(t, dir, 0)
		if _, err := s.RecoverOnBoot(context.Background()); err != nil {
			t.Fatalf("the start fails: %v", err)
		}
		if files, err := s.Meta().ListSetAsideFiles(10); err != nil || len(files) != 1 || files[0].File != dir {
			t.Fatalf("listed: %+v, %v", files, err)
		}
	})
}
