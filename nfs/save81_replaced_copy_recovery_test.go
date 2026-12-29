package nfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

func copyFileIfPresent(t *testing.T, src, dst string) bool {
	t.Helper()
	b, err := os.ReadFile(src)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, b, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
	return true
}

type crashDBSnapshot struct {
	db     string
	wal    string
	hasWAL bool
}

func captureDBSnapshot(t *testing.T, dbPath, snapDir string) crashDBSnapshot {
	t.Helper()
	s := crashDBSnapshot{
		db:  filepath.Join(snapDir, "meta.db"),
		wal: filepath.Join(snapDir, "meta.db-wal"),
	}
	copyFileIfPresent(t, dbPath, s.db)
	s.hasWAL = copyFileIfPresent(t, dbPath+"-wal", s.wal)
	return s
}

func stopRestoreCrashState(t *testing.T, a *offlineApp, snap crashDBSnapshot, keepFile, replacedPath string) {
	t.Helper()
	_ = a.srv.Stop()
	a.srv.Handler().spoolSweeperStop()
	a.drainer.Stop(5 * time.Second)
	a.spool.ended.die()
	if err := a.store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	dbPath := filepath.Join(a.dir, "meta.db")
	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")
	copyFileIfPresent(t, snap.db, dbPath)
	if snap.hasWAL {
		copyFileIfPresent(t, snap.wal, dbPath+"-wal")
	}
	_ = os.Remove(replacedPath)
	if err := os.Link(keepFile, replacedPath); err != nil {
		t.Fatalf("restore replaced spool file: %v", err)
	}
}

// SAVE-81: crashing in the 10-50 ms window between flushing a rename-over WAL
// transaction and removing the replaced spool file must not surface the old
// copy as an unnamed failed save ("no record of its save"). Recovery must
// recognize the proven-replaced copy, remove it cleanly, clear its marker, and
// preserve any genuine unrecorded orphan copy.
func TestCrashBetweenRenameFlushAndReplacedRemoval(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.uploads(false)
	a.saveByRename("x.json", []byte("notes "))
	row, err := a.spool.Meta().LookupByPath("x.json")
	if err != nil || row == nil {
		t.Fatalf("lookup replaced row: row=%v err=%v", row, err)
	}
	if !a.c.save("/x.json.tmp", teamMine) {
		t.Fatal(a.c.log)
	}

	snapDir := t.TempDir()
	keepFile := filepath.Join(a.dir, "replaced-at-crash")
	origFlush := testFlushLog
	t.Cleanup(func() { testFlushLog = origFlush })
	var snap crashDBSnapshot
	snapped := false
	testFlushLog = func(s *metadata.Store) error {
		err := origFlush(s)
		if err == nil && !snapped {
			snapped = true
			snap = captureDBSnapshot(t, filepath.Join(a.dir, "meta.db"), snapDir)
			if lerr := os.Link(row.SpoolFile, keepFile); lerr != nil {
				t.Errorf("hardlink replaced copy: %v", lerr)
			}
		}
		return err
	}

	a.move("x.json.tmp", "x.json")
	testFlushLog = origFlush
	if !snapped {
		t.Fatal("setup: testFlushLog did not fire during rename-over")
	}
	// On the normal non-crash path, removeReplaced must have cleared the marker.
	if liveReplaced, err := a.spool.Meta().ListReplacedSpoolFiles(); err != nil || len(liveReplaced) != 0 {
		t.Errorf("steady-state rename-over left replaced markers: %v (%v)", liveReplaced, err)
	}

	// Place a genuine unrecorded orphan copy in filesDir too; recovery must
	// NEVER delete an unrecorded copy while cleaning up the proven-replaced one.
	genuineOrphan := filepath.Join(a.spool.root, SpoolFilesSubdir, "genuine-orphan.spool")
	if err := os.WriteFile(genuineOrphan, []byte("precious unrecorded user bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	stopRestoreCrashState(t, a, snap, keepFile, row.SpoolFile)
	a.link(true)
	a.run()

	// The replaced copy must have been removed cleanly and its marker cleared.
	if _, err := os.Stat(row.SpoolFile); !os.IsNotExist(err) {
		t.Errorf("replaced spool copy %s still exists after recovery (err=%v)", row.SpoolFile, err)
	}
	if left, err := a.spool.Meta().ListReplacedSpoolFiles(); err != nil || len(left) != 0 {
		t.Errorf("replaced markers not cleared after recovery: %v (%v)", left, err)
	}
	// The genuine unrecorded orphan must still be intact on disk.
	if got, err := os.ReadFile(genuineOrphan); err != nil || string(got) != "precious unrecorded user bytes" {
		t.Errorf("genuine unrecorded orphan damaged or deleted: got=%q err=%v", got, err)
	}

	files, err := a.spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		t.Fatal(err)
	}
	var sawReplacedAside, sawGenuineAside bool
	for _, f := range files {
		if f.File == row.SpoolFile {
			sawReplacedAside = true
			t.Errorf("replaced copy listed as set-aside: path=%q reason=%q", f.Path, f.Reason)
		}
		if f.File == genuineOrphan {
			sawGenuineAside = true
			if !strings.Contains(f.Reason, "no record of its save") {
				t.Errorf("genuine orphan reason = %q, want 'no record of its save'", f.Reason)
			}
		}
	}
	if sawReplacedAside {
		t.Errorf("replaced copy should not be set aside")
	}
	if !sawGenuineAside {
		t.Errorf("genuine unrecorded orphan should still be listed as set-aside; got %+v", files)
	}

	want := map[string][]byte{"x.json": teamMine}
	a.showsSoon("after crash recovery", want)
	a.uploads(true)
	a.ends(want)
}

// SAVE-81: if flushing the rename-over WAL fails, the replaced local copy must
// NOT be unlinked immediately (otherwise a power cut rolling back the WAL would
// resurrect the old row without its file).
func TestFlushFailurePreservesReplacedCopyUntilRecovery(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.uploads(false)
	a.saveByRename("x.json", []byte("old-important"))
	row, err := a.spool.Meta().LookupByPath("x.json")
	if err != nil || row == nil {
		t.Fatalf("lookup replaced row: row=%v err=%v", row, err)
	}
	if !a.c.save("/x.json.tmp", teamMine) {
		t.Fatal(a.c.log)
	}

	origFlush := testFlushLog
	t.Cleanup(func() { testFlushLog = origFlush })
	testFlushLog = func(s *metadata.Store) error {
		return errors.New("simulated flush failure")
	}
	a.move("x.json.tmp", "x.json")
	testFlushLog = origFlush

	// Because flushNames failed, the replaced file must still be on disk right now.
	if _, err := os.Stat(row.SpoolFile); err != nil {
		t.Fatalf("replaced spool file was removed despite flushNames failure: %v", err)
	}

	// If the WAL did survive onto disk across a restart, recovery cleans up the
	// proven-replaced copy cleanly without surfacing an unnamed failed save.
	a.kill()
	if _, err := os.Stat(row.SpoolFile); !os.IsNotExist(err) {
		t.Errorf("after reboot with committed WAL, replaced copy still exists: %v", err)
	}
	files, err := a.spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Errorf("expected 0 set-aside files after clean recovery, got %+v", files)
	}
	want := map[string][]byte{"x.json": teamMine}
	a.uploads(true)
	a.ends(want)
}

// SAVE-81: if a proven-replaced copy cannot be removed at boot (e.g. directory
// permissions / EACCES), recovery must NOT call it "no record of its save"; it
// labels it clearly as a replaced save, keeps its marker, and removes + forgets
// it once permissions allow on a later boot.
func TestUnremovableReplacedCopyClearlyLabeledAndCleanedLater(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink for root")
	}
	a := startOfflineDirectApp(t)
	a.uploads(false)
	a.saveByRename("x.json", []byte("notes "))
	row, err := a.spool.Meta().LookupByPath("x.json")
	if err != nil || row == nil {
		t.Fatalf("lookup replaced row: row=%v err=%v", row, err)
	}
	if !a.c.save("/x.json.tmp", teamMine) {
		t.Fatal(a.c.log)
	}

	snapDir := t.TempDir()
	keepFile := filepath.Join(a.dir, "replaced-at-crash")
	origFlush := testFlushLog
	t.Cleanup(func() { testFlushLog = origFlush })
	var snap crashDBSnapshot
	snapped := false
	testFlushLog = func(s *metadata.Store) error {
		err := origFlush(s)
		if err == nil && !snapped {
			snapped = true
			snap = captureDBSnapshot(t, filepath.Join(a.dir, "meta.db"), snapDir)
			if lerr := os.Link(row.SpoolFile, keepFile); lerr != nil {
				t.Errorf("hardlink replaced copy: %v", lerr)
			}
		}
		return err
	}
	a.move("x.json.tmp", "x.json")
	testFlushLog = origFlush

	stopRestoreCrashState(t, a, snap, keepFile, row.SpoolFile)
	filesDir := filepath.Join(a.spool.root, SpoolFilesSubdir)
	if err := os.Chmod(filesDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filesDir, 0o700) })

	a.link(true)
	a.run()

	files, err := a.spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].File != row.SpoolFile {
		t.Fatalf("expected 1 set-aside entry for unremovable replaced copy, got %+v", files)
	}
	if strings.Contains(files[0].Reason, "no record of its save") {
		t.Errorf("unremovable replaced copy misleadingly labeled %q", files[0].Reason)
	}
	if !strings.Contains(strings.ToLower(files[0].Reason), "replaced") {
		t.Errorf("unremovable replaced copy reason %q should explain it was replaced", files[0].Reason)
	}

	// Restore write permission on filesDir and reboot: recovery removes it and
	// forgets the stale set-aside entry.
	if err := os.Chmod(filesDir, 0o700); err != nil {
		t.Fatal(err)
	}
	a.kill()
	if _, err := os.Stat(row.SpoolFile); !os.IsNotExist(err) {
		t.Errorf("replaced copy still exists after permission restored and reboot: %v", err)
	}
	files, err = a.spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Errorf("expected 0 set-aside entries after subsequent cleanup, got %+v", files)
	}
	if left, err := a.spool.Meta().ListReplacedSpoolFiles(); err != nil || len(left) != 0 {
		t.Errorf("expected 0 replaced markers after cleanup, got %v (%v)", left, err)
	}
}

// SAVE-81 safety invariant: expectedFiles takes strict precedence over
// spool_replaced_files, so recovery can NEVER delete a file still referenced by
// any spool_entries row even if a stale marker exists.
func TestReplacedMarkerNeverDeletesReferencedSpoolFile(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "active.json", "keep these bytes")
	row, err := spool.Meta().LookupByPath("active.json")
	if err != nil || row == nil {
		t.Fatalf("lookup active.json: row=%v err=%v", row, err)
	}
	if _, err := jfs.handler.store.DB().Exec(`INSERT OR IGNORE INTO spool_replaced_files(spool_file) VALUES (?)`, row.SpoolFile); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("RecoverOnBoot: %v", err)
	}
	if _, err := os.Stat(row.SpoolFile); err != nil {
		t.Fatalf("referenced spool file was deleted by stale replaced marker: %v", err)
	}
	if left, err := spool.Meta().ListReplacedSpoolFiles(); err != nil || len(left) != 0 {
		t.Fatalf("stale replaced marker on referenced spool file was not cleared: %v (%v)", left, err)
	}
}

// SAVE-81: if the process crashed AFTER os.Remove unlinked the replaced copy
// and BEFORE ClearReplacedSpoolFiles deleted its marker, RecoverOnBoot must
// clean up the stale marker so spool_replaced_files never accumulates.
func TestStaleReplacedMarkerCleanedWhenFileAlreadyGone(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	gone := filepath.Join(spool.root, SpoolFilesSubdir, "already-removed.spool")
	if _, err := jfs.handler.store.DB().Exec(`INSERT INTO spool_replaced_files(spool_file) VALUES (?)`, gone); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("RecoverOnBoot: %v", err)
	}
	left, err := spool.Meta().ListReplacedSpoolFiles()
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Fatalf("stale replaced marker not cleared on boot: %v", left)
	}
}
