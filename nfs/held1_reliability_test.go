package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// HELD-1 (fault 5): If deleting spool_completion_holds fails after dispose()
// removed the local copy, retrying cleanup must NOT release capacity a second
// time and drive used-bytes accounting below the remaining queued files.
func TestHeld1FailedCleanupDoesNotDoubleFreeCapacity(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler

	bodyA := patternedPayload(64<<10, 11)
	bodyB := patternedPayload(128<<10, 22)
	// Keep B active/un-swept so it holds 128 KiB of capacity while A drains.
	simulateNFSCreateThenWrite(t, jfs, "a.mov", bodyA, 32<<10)
	eB, err := spool.OpenWrite("b.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eB.WriteAt(bodyB, 0); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry("b.mov", false, int64(len(bodyB)), time.Now(), eB.Inode())); err != nil {
		t.Fatal(err)
	}
	// Sweep only a.mov (b.mov still has refcount=1).
	spool.sweepOnce(0)

	wantBoth := int64(len(bodyA) + len(bodyB))
	if used, _ := spool.Capacity(); used != wantBoth {
		t.Fatalf("precondition: used=%d, want %d", used, wantBoth)
	}

	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER held1_fail_delete BEFORE DELETE ON spool_completion_holds BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	drainAllForTest(t, d)

	// Hold is still present: capacity must NOT have been released before the
	// completion hold deletion committed.
	if used, _ := spool.Capacity(); used != wantBoth {
		t.Fatalf("after failed cleanup SQL delete: used=%d, want %d (must not release before hold deletes)", used, wantBoth)
	}

	if _, err := db.Exec(`DROP TRIGGER held1_fail_delete`); err != nil {
		t.Fatal(err)
	}
	// Finish the held completion for a.mov.
	for range 10 {
		d.heldMu.Lock()
		for _, h := range d.held {
			h.due = time.Time{}
		}
		d.heldMu.Unlock()
		d.finishHeldWork(d.nsRoute())
		if !anyHeld(d) {
			break
		}
	}
	if anyHeld(d) {
		t.Fatal("a.mov completion remained held after DB recovered")
	}
	wantB := int64(len(bodyB))
	if used, _ := spool.Capacity(); used != wantB {
		t.Fatalf("after retry cleanup of a.mov: used=%d, want %d (double-freed %d bytes)", used, wantB, wantB-used)
	}

	// Now let b.mov drain and verify capacity returns cleanly to 0.
	eB.ReleaseHandle()
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	if used, _ := spool.Capacity(); used != 0 {
		t.Fatalf("after b.mov drained: used=%d, want 0", used)
	}
	requireVolume(t, root, "a.mov", bodyA)
	requireVolume(t, root, "b.mov", bodyB)
}

// HELD-1 (fault 5, 1,000 uploads): 1,000 uploads whose completion cleanup fails
// once on SQLite DELETE while another file occupies spool capacity must never
// drift used-bytes accounting and must end at 0.
func TestHeld1ThousandFailingCleanupsEndAtZeroCapacity(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	db := store.DB()

	const bystanderSize = int64(64 << 10)
	bystander, err := spool.OpenWrite("bystander.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bystander.WriteAt(make([]byte, bystanderSize), 0); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`CREATE TABLE held1_flag(fail INTEGER NOT NULL); INSERT INTO held1_flag VALUES (0);
CREATE TRIGGER held1_once BEFORE DELETE ON spool_completion_holds WHEN (SELECT fail FROM held1_flag)=1 BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}

	uploads := 1000
	if testing.Short() {
		uploads = 100
	}
	const fileSize = int64(4096)
	payload := bytes.Repeat([]byte{'H'}, int(fileSize))
	for i := range uploads {
		name := fmt.Sprintf("clip-%04d.mov", i)
		e, err := spool.OpenWrite(name)
		if err != nil {
			t.Fatalf("upload %d OpenWrite: %v", i, err)
		}
		if _, err := e.WriteAt(payload, 0); err != nil {
			t.Fatalf("upload %d WriteAt: %v", i, err)
		}
		if err := e.Close(); err != nil {
			t.Fatalf("upload %d Close: %v", i, err)
		}
		row, err := spool.Meta().Get(e.ID())
		if err != nil {
			t.Fatalf("upload %d Get: %v", i, err)
		}
		if err := store.Insert(metadata.MakeEntry(name, false, fileSize, time.Now(), e.Inode())); err != nil {
			t.Fatalf("upload %d store.Insert: %v", i, err)
		}
		// Mark draining -> DrainComplete (inserts spool_completion_holds).
		if _, err := db.Exec(`UPDATE spool_entries SET drain_state='draining' WHERE id=?`, row.ID); err != nil {
			t.Fatalf("upload %d mark draining: %v", i, err)
		}
		item := metadata.DrainCommitItem{
			SpoolID:         row.ID,
			NFSPath:         name,
			SpoolFile:       row.SpoolFile,
			Size:            fileSize,
			Mtime:           time.Now().Truncate(time.Second),
			BackingIdentity: fmt.Sprintf("1:%d", 10000+i),
		}
		res, err := store.DrainComplete(item)
		if err != nil || !res.Done {
			t.Fatalf("upload %d DrainComplete: res=%+v err=%v", i, res, err)
		}

		// Fail the SQL delete once while dispose removes the local file.
		if _, err := db.Exec(`UPDATE held1_flag SET fail=1`); err != nil {
			t.Fatal(err)
		}
		if err := spool.CompleteAcknowledgedDrain(item, res); err == nil {
			t.Fatalf("upload %d: expected cleanup error under trigger", i)
		}
		if _, err := db.Exec(`UPDATE held1_flag SET fail=0`); err != nil {
			t.Fatal(err)
		}
		// Retry cleanup (file already removed, ignore ENOENT as finishHeldCompletion does).
		if err := spool.completeAcknowledged(item, res, func() error {
			if err := os.Remove(item.SpoolFile); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		}); err != nil {
			t.Fatalf("upload %d retry cleanup: %v", i, err)
		}
		if used, _ := spool.Capacity(); used != bystanderSize {
			t.Fatalf("after upload %d: used=%d, want exact bystanderSize=%d", i, used, bystanderSize)
		}
	}

	bystander.ReleaseHandle()
	if _, err := spool.cancelForDelete("bystander.mov"); err != nil {
		t.Fatal(err)
	}
	if used, _ := spool.Capacity(); used != 0 {
		t.Fatalf("final used=%d, want 0", used)
	}
}

// HELD-1 (fault 6): A last cleanup step that can never succeed must settle
// after bounded retries instead of repeating forever, releasing capacity and
// listing any retained local copy cleanly in GET /spool.
func TestHeld1PermanentLastStepSettlesAndListsCleanly(t *testing.T) {
	driveHeld := func(t *testing.T, d *Drainer, maxRounds int) int {
		t.Helper()
		for round := 1; round <= maxRounds; round++ {
			d.heldMu.Lock()
			for _, h := range d.held {
				h.due = time.Time{}
			}
			d.heldMu.Unlock()
			d.finishHeldWork(d.nsRoute())
			if !anyHeld(d) {
				return round
			}
		}
		return maxRounds + 1
	}

	t.Run("unremovable_local_copy", func(t *testing.T) {
		jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
		d.ns = jfs.handler
		body := patternedPayload(32<<10, 31)
		simulateNFSCreateThenWrite(t, jfs, "stuck-rm.mov", body, 32<<10)
		active, ok := spool.LookupActive("stuck-rm.mov")
		if !ok {
			t.Fatal("precondition: no active spool entry")
		}
		local := active.SpoolFilePath()
		filesDir := filepath.Dir(local)
		t.Cleanup(func() { _ = os.Chmod(filesDir, 0o700) })

		realEffects := d.onDrainEffects
		d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
			err := realEffects(i, r, f, b)
			// Make spool files directory read-only so os.Remove permanently fails.
			_ = os.Chmod(filesDir, 0o500)
			return err
		})
		spool.sweepOnce(0)
		drainAllForTest(t, d)

		if !anyHeld(d) {
			t.Fatal("precondition: upload should be held after unremovable local copy")
		}
		rounds := driveHeld(t, d, 20)
		if anyHeld(d) {
			t.Fatalf("unremovable local copy repeated forever (%d rounds)", rounds)
		}
		if used, _ := spool.Capacity(); used != 0 {
			t.Fatalf("used=%d after settling unremovable local copy, want 0", used)
		}
		var holds int
		if err := jfs.handler.store.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds`).Scan(&holds); err != nil || holds != 0 {
			t.Fatalf("spool_completion_holds=%d err=%v, want 0", holds, err)
		}
		// Local copy still exists on disk and must be listed in GET /spool.
		requireSetAsideFile(t, spool, local, string(body), false)
		requireVolume(t, root, "stuck-rm.mov", body)
		if fi, err := jfs.Stat("stuck-rm.mov"); err != nil || fi.Size() != int64(len(body)) {
			t.Fatalf("Stat(stuck-rm.mov) = (%v, %v), want listed file of %d bytes", fi, err, len(body))
		}
	})

	t.Run("unmovable_set_aside", func(t *testing.T) {
		jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
		d.ns = jfs.handler
		body := patternedPayload(16<<10, 41)
		// Block quarantine directory creation permanently by placing a regular file there.
		if err := os.WriteFile(filepath.Join(spool.Root(), "quarantine"), []byte("blocker"), 0o600); err != nil {
			t.Fatal(err)
		}
		failLastStepOnce(d, "stuck-mv.mov", func() {
			removeFile(t, filepath.Join(root, "stuck-mv.mov"))
		})
		simulateNFSCreateThenWrite(t, jfs, "stuck-mv.mov", body, 16<<10)
		active, ok := spool.LookupActive("stuck-mv.mov")
		if !ok {
			t.Fatal("precondition: no active spool entry")
		}
		local := active.SpoolFilePath()
		spool.sweepOnce(0)
		drainAllForTest(t, d)

		rounds := driveHeld(t, d, 25)
		if anyHeld(d) {
			t.Fatalf("unmovable set-aside repeated forever (%d rounds)", rounds)
		}
		if used, _ := spool.Capacity(); used != 0 {
			t.Fatalf("used=%d after settling unmovable set-aside, want 0", used)
		}
		var holds int
		if err := jfs.handler.store.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds`).Scan(&holds); err != nil || holds != 0 {
			t.Fatalf("spool_completion_holds=%d err=%v, want 0", holds, err)
		}
		// Local copy must stay intact in place and be listed in GET /spool.
		requireSetAsideFile(t, spool, local, string(body), false)
	})

	t.Run("permanent_effects_mirror_conflict", func(t *testing.T) {
		jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
		d.ns = jfs.handler
		body := patternedPayload(24<<10, 51)
		failLastStepOnce(d, "stuck-eff.mov", func() {})
		simulateNFSCreateThenWrite(t, jfs, "stuck-eff.mov", body, 24<<10)
		spool.sweepOnce(0)
		drainAllForTest(t, d)

		if !anyHeld(d) {
			t.Fatal("precondition: upload should be held")
		}
		// Evict from RAM cache while SQLite still holds the row so HeldCompletion
		// sees current=true but ApplyLegacyDrainEffects returns ErrMirrorConflict forever.
		jfs.handler.store.DeleteFromCache("stuck-eff.mov")

		rounds := driveHeld(t, d, 20)
		if anyHeld(d) {
			t.Fatalf("permanent mirror conflict in repeatDrainEffects repeated forever (%d rounds)", rounds)
		}
		if used, _ := spool.Capacity(); used != 0 {
			t.Fatalf("used=%d, want 0", used)
		}
		var holds int
		if err := jfs.handler.store.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds`).Scan(&holds); err != nil || holds != 0 {
			t.Fatalf("spool_completion_holds=%d err=%v, want 0", holds, err)
		}
		requireVolume(t, root, "stuck-eff.mov", body)
		if fi, err := jfs.Stat("stuck-eff.mov"); err != nil || fi.Size() != int64(len(body)) {
			t.Fatalf("Stat(stuck-eff.mov) = (%v, %v), want %d bytes", fi, err, len(body))
		}
	})

	t.Run("permanent_effects_eperm", func(t *testing.T) {
		jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
		d.ns = jfs.handler
		body := patternedPayload(24<<10, 61)
		d.SetOnDrainEffects(func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error {
			return &os.PathError{Op: "chmod", Path: "stuck-perm.mov", Err: syscall.EPERM}
		})
		simulateNFSCreateThenWrite(t, jfs, "stuck-perm.mov", body, 24<<10)
		spool.sweepOnce(0)
		drainAllForTest(t, d)

		if !anyHeld(d) {
			t.Fatal("precondition: upload should be held")
		}
		rounds := driveHeld(t, d, 20)
		if anyHeld(d) {
			t.Fatalf("permanent EPERM in repeatDrainEffects repeated forever (%d rounds)", rounds)
		}
		if used, _ := spool.Capacity(); used != 0 {
			t.Fatalf("used=%d, want 0", used)
		}
		var holds int
		if err := jfs.handler.store.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds`).Scan(&holds); err != nil || holds != 0 {
			t.Fatalf("spool_completion_holds=%d err=%v, want 0", holds, err)
		}
		requireVolume(t, root, "stuck-perm.mov", body)
		if fi, err := jfs.Stat("stuck-perm.mov"); err != nil || fi.Size() != int64(len(body)) {
			t.Fatalf("Stat(stuck-perm.mov) = (%v, %v), want %d bytes", fi, err, len(body))
		}
		// Ensure a subsequent rename over the file succeeds (not blocked).
		next := patternedPayload(12<<10, 62)
		simulateNFSCreateThenWrite(t, jfs, "stuck-perm.tmp", next, 12<<10)
		if err := jfs.Rename("stuck-perm.tmp", "stuck-perm.mov"); err != nil {
			t.Fatalf("subsequent rename after settling = %v", err)
		}
	})
}

// HELD-1 (review finding 1 — HIGH): If dispose() removed the local spool file
// before SQLite DELETE FROM spool_completion_holds failed and the process
// restarted, RecoverOnBoot did not count the missing file in used bytes. Post-
// boot finishHeldWork must NOT subtract that file's size from other queued files.
func TestHeld1CrossRestartCleanupDoesNotUnderflowCapacity(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler

	bodyA := patternedPayload(64<<10, 71)
	bodyB := patternedPayload(128<<10, 72)
	simulateNFSCreateThenWrite(t, jfs, "a.mov", bodyA, 32<<10)
	eA, ok := spool.LookupActive("a.mov")
	if !ok {
		t.Fatal("precondition: no active entry for a.mov")
	}
	spoolFileA := eA.SpoolFilePath()
	// Keep B un-swept during A's upload so only A drains first.
	eB, err := spool.OpenWrite("b.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eB.WriteAt(bodyB, 0); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry("b.mov", false, int64(len(bodyB)), time.Now(), eB.Inode())); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)

	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER held1_restart_fail BEFORE DELETE ON spool_completion_holds BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	drainAllForTest(t, d)
	if _, err := db.Exec(`DROP TRIGGER held1_restart_fail`); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(spoolFileA); !os.IsNotExist(err) {
		t.Fatalf("precondition: expected spoolFileA to be unlinked before restart, err=%v", err)
	}

	// Finalize B on disk as ready so RecoverOnBoot resumes B (128 KiB) while A
	// is DrainDone + held completion + missing local file.
	eB.ReleaseHandle()
	spool.sweepOnce(0)

	_, spool2, d2 := relaunch(t, jfs, spool, root)
	wantB := int64(len(bodyB))
	if used, _ := spool2.Capacity(); used != wantB {
		t.Fatalf("post-boot precondition: used=%d, want %d (B only)", used, wantB)
	}

	// Run ONLY finishHeldWork (not full drain of B) to settle A's held completion.
	for range 10 {
		d2.heldMu.Lock()
		for _, h := range d2.held {
			h.due = time.Time{}
		}
		d2.heldMu.Unlock()
		d2.finishHeldWork(d2.nsRoute())
		if !anyHeld(d2) {
			break
		}
	}
	if anyHeld(d2) {
		t.Fatal("A's held completion did not finish after restart")
	}
	if used, _ := spool2.Capacity(); used != wantB {
		t.Fatalf("cross-restart cleanup underflowed capacity: used=%d, want %d (stole %d bytes from B)", used, wantB, wantB-used)
	}
	spool2.copies.mu.Lock()
	_, leaked := spool2.copies.byFile[spoolFileA]
	spool2.copies.mu.Unlock()
	if leaked {
		t.Fatalf("copies.byFile retained leaked entry for %s", spoolFileA)
	}
}

// HELD-1 (review finding 2A — HIGH): A single transient ErrMirrorConflict in
// repeatDrainEffects must NOT abandon chmod/effects on try 0.
func TestHeld1ErrMirrorConflictSurvivesTransientBlip(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "exec.sh"
	body := []byte("#!/bin/sh\necho hi\n")

	realEffects := d.onDrainEffects
	calls := 0
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		calls++
		switch calls {
		case 1:
			// Initial finishAcknowledged fails, holding completion.
			return syscall.EIO
		case 2:
			// First retry hits transient ErrMirrorConflict (e.g. fd.Stat/SQLITE_BUSY).
			return metadata.ErrMirrorConflict
		default:
			return realEffects(i, r, f, b)
		}
	})

	simulateNFSCreateThenWrite(t, jfs, name, body, len(body))
	if err := jfs.handler.store.UpdateMode(name, 0o755); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	drainAllForTest(t, d)

	if !anyHeld(d) {
		t.Fatal("precondition: upload should be held after initial EIO")
	}
	// First finishHeldWork retry hits ErrMirrorConflict: must retry, NOT abandon.
	d.heldMu.Lock()
	for _, h := range d.held {
		h.due = time.Time{}
	}
	d.heldMu.Unlock()
	d.finishHeldWork(d.nsRoute())
	if !anyHeld(d) {
		t.Fatal("single transient ErrMirrorConflict abandoned repeatDrainEffects on try 0")
	}

	// Second retry succeeds and applies mode 0755.
	d.heldMu.Lock()
	for _, h := range d.held {
		h.due = time.Time{}
	}
	d.heldMu.Unlock()
	d.finishHeldWork(d.nsRoute())
	if anyHeld(d) {
		t.Fatal("upload remained held after recovery")
	}
	fi, err := os.Lstat(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o755 {
		t.Fatalf("mode on server = %04o, want 0755", fi.Mode().Perm())
	}
}

// HELD-1 (review finding 2B — HIGH): Transient retries (offline, timeout,
// EBUSY, EINTR, ETIMEDOUT, EIO, ENOSPC, deadline, SQLITE_BUSY) must NOT
// consume the permanent-failure budget.
func TestHeld1TransientErrorsDoNotPoisonPermanentBudget(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "script.sh"
	body := []byte("#!/bin/sh\necho ok\n")

	transients := []error{
		errFUSETimeout,
		errFUSETimeout,
		errFUSETimeout,
		syscall.EBUSY,
		syscall.EINTR,
		syscall.ETIMEDOUT,
		syscall.EIO,
		syscall.ENOSPC,
		os.ErrDeadlineExceeded,
		errors.New("database is locked (SQLITE_BUSY)"),
	}

	realEffects := d.onDrainEffects
	calls := 0
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		calls++
		if calls <= len(transients) {
			return transients[calls-1]
		}
		return realEffects(i, r, f, b)
	})

	simulateNFSCreateThenWrite(t, jfs, name, body, len(body))
	if err := jfs.handler.store.UpdateMode(name, 0o755); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	drainAllForTest(t, d)

	// Drive through all remaining transient failures (more than heldCompletionLimit=5).
	for i := 1; i < len(transients); i++ {
		if !anyHeld(d) {
			t.Fatalf("abandoned after transient failure #%d (%v)", i, transients[i-1])
		}
		d.heldMu.Lock()
		for _, h := range d.held {
			h.due = time.Time{}
		}
		d.heldMu.Unlock()
		d.finishHeldWork(d.nsRoute())
	}
	if !anyHeld(d) {
		t.Fatalf("transient errors poisoned permanent budget and abandoned repeatDrainEffects")
	}

	// Next retry succeeds and applies 0755.
	d.heldMu.Lock()
	for _, h := range d.held {
		h.due = time.Time{}
	}
	d.heldMu.Unlock()
	d.finishHeldWork(d.nsRoute())
	if anyHeld(d) {
		t.Fatal("upload remained held after transient errors cleared")
	}
	fi, err := os.Lstat(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o755 {
		t.Fatalf("mode on server = %04o, want 0755", fi.Mode().Perm())
	}
}

// HELD-1 (review finding 3 — MEDIUM): When an unmovable set-aside file settles
// after bounded retries, a subsequent RecoverOnBoot must preserve its recorded
// set_aside_files reason instead of overwriting it with "This file was uploaded".
func TestHeld1UnmovableSetAsidePreservesReasonAcrossRestart(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	body := patternedPayload(16<<10, 81)
	quarantinePath := filepath.Join(spool.Root(), "quarantine")
	if err := os.WriteFile(quarantinePath, []byte("blocker"), 0o600); err != nil {
		t.Fatal(err)
	}
	failLastStepOnce(d, "lost-mv.mov", func() {
		removeFile(t, filepath.Join(root, "lost-mv.mov"))
	})
	simulateNFSCreateThenWrite(t, jfs, "lost-mv.mov", body, 16<<10)
	active, ok := spool.LookupActive("lost-mv.mov")
	if !ok {
		t.Fatal("precondition: no active spool entry")
	}
	local := active.SpoolFilePath()
	spool.sweepOnce(0)
	drainAllForTest(t, d)

	for range 25 {
		d.heldMu.Lock()
		for _, h := range d.held {
			h.due = time.Time{}
		}
		d.heldMu.Unlock()
		d.finishHeldWork(d.nsRoute())
		if !anyHeld(d) {
			break
		}
	}
	if anyHeld(d) {
		t.Fatal("unmovable set-aside did not settle")
	}

	const wantSubstr = "changed or was removed before this Mac could confirm its upload"
	checkReason := func(t *testing.T, s *SpoolStore, phase string) {
		t.Helper()
		files, err := s.Meta().ListSetAsideFiles(SpoolStatusEntryCap)
		if err != nil {
			t.Fatal(err)
		}
		var live []metadata.SetAsideFile
		for _, f := range files {
			if _, err := os.Lstat(f.File); err == nil {
				live = append(live, f)
			}
		}
		if len(live) != 1 {
			t.Fatalf("%s: live set_aside_files count=%d, want 1 (all=%+v)", phase, len(live), files)
		}
		if !strings.Contains(live[0].Reason, wantSubstr) {
			t.Fatalf("%s: set_aside_files reason overwritten: got %q, want substring %q", phase, live[0].Reason, wantSubstr)
		}
		if strings.Contains(live[0].Reason, "no receipt for it") {
			t.Fatalf("%s: misleading uploaded/no-receipt reason: %q", phase, live[0].Reason)
		}
	}

	checkReason(t, spool, "before restart")

	// Restart 1: quarantine still blocked -> file stays in place, reason preserved.
	jfs2, spool2, _ := relaunch(t, jfs, spool, root)
	checkReason(t, spool2, "after restart with quarantine still blocked")
	requireSetAsideFile(t, spool2, local, string(body), false)

	// Restart 2: remove blocker so quarantine is writable -> file moves to
	// quarantine/ AND preserves the original true reason.
	if err := os.Remove(quarantinePath); err != nil {
		t.Fatal(err)
	}
	_, spool3, _ := relaunch(t, jfs2, spool2, root)
	checkReason(t, spool3, "after restart with quarantine unblocked")
	requireSetAsideFile(t, spool3, local, string(body), true)
}
