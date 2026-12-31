package nfs

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// TestAuditFinding1RetriedRemoveSQLitePersistence verifies that retried REMOVE
// observations (SAVE-93) are fully wired into SAVE-94 SQLite persistence:
//  1. A successful try-2 REMOVE deletes its persisted SQLite row (no stale-row resurrection).
//  2. A try-1 JUKEBOX REMOVE where captureTracked cannot run (offline) still persists to SQLite.
//  3. hadWaitingSave and waitingBase (including non-UTF-8 binary Blocks) round-trip cleanly.
//  4. latchTheirs on REMOVE syncs theirs=true to SQLite.
func TestAuditFinding1RetriedRemoveSQLitePersistence(t *testing.T) {
	t.Run("try2_success_clears_sqlite_and_never_resurrects", func(t *testing.T) {
		a := startStoppableApp(t, true)
		a.onServer("/x.json", stayOld)
		a.known("x.json")

		jfs := a.fs()
		// Try 1 returns JUKEBOX -> captureTracked runs and writes row to SQLite.
		if err := jfs.triesRemove("x.json", func() error { return errFUSETimeout }); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("try 1 = %v, want errFUSETimeout", err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("after try 1 JUKEBOX: CountLateRenames() = (%d, %v), want (1, nil)", n, err)
		}

		// Try 2 succeeds -> must delete the SQLite row too.
		if err := jfs.triesRemove("x.json", func() error { return nil }); err != nil {
			t.Fatalf("try 2 = %v, want nil", err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
			t.Fatalf("after try 2 success: CountLateRenames() = (%d, %v), want (0, nil)", n, err)
		}

		// Restart within 2 minutes: no stale REMOVE observation should resurrect.
		a.restart()
		if !a.srv.Handler().firstTries.none() {
			t.Fatal("stale REMOVE observation resurrected after restart")
		}
	})

	t.Run("offline_jukebox_persists_without_captureTracked", func(t *testing.T) {
		a := startStoppableApp(t, true)
		a.onServer("/x.json", stayOld)
		a.known("x.json")

		a.offline()
		jfs := a.fs()
		if err := jfs.triesRemove("x.json", func() error { return errFUSETimeout }); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("offline try 1 = %v, want errFUSETimeout", err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("after offline try 1 JUKEBOX: CountLateRenames() = (%d, %v), want (1, nil)", n, err)
		}

		// Restart and verify the REMOVE observation survived SQLite reload.
		a.restart()
		key := a.fs().lateRemoveKey("x.json")
		if _, ok := a.srv.Handler().firstTries.of(key); !ok {
			t.Fatal("offline JUKEBOX REMOVE observation lost across restart")
		}
		a.online()
	})

	t.Run("waiting_save_and_binary_blocks_roundtrip_and_latch_sync", func(t *testing.T) {
		a := startStoppableApp(t, true)
		a.onServer("/x.json", stayOld)
		a.known("x.json")

		// Seed a waiting save over /x.json with non-UTF-8 binary Blocks bytes.
		a.offline()
		a.saveByRename("x.json", stayNew)
		binaryBlocks := string([]byte{0xff, 0xfe, 0x00, 0x80, 0x01, 0x02, 0x03, 0x04,
			0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
			0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
			0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0xfe})
		if _, err := a.store.DB().Exec(`UPDATE spool_entries SET base_blocks=? WHERE nfs_path='x.json'`, []byte(binaryBlocks)); err != nil {
			t.Fatalf("seed binary blocks: %v", err)
		}

		// Encode/decode unit round-trip with binary Blocks.
		orig := firstTry{
			source: a.srv.Handler().shownRow("x.json"),
			sourceInfo: trackedInfo{
				hadWaitingSave: true,
				waitingBase: metadata.SpoolBase{
					Kind:          metadata.SpoolBaseReplace,
					Ino:           1001,
					MtimeNs:       123456789,
					CtimeNs:       -987654321,
					Len:           int64(len(stayOld)),
					Blocks:        binaryBlocks,
					BlocksCtimeNs: 555666777,
				},
				trackedAtNs: time.Now().UnixNano(),
			},
		}
		raw, err := encodeFirstTryPayload(orig)
		if err != nil {
			t.Fatalf("encodeFirstTryPayload: %v", err)
		}
		decoded, err := decodeFirstTryPayload(raw)
		if err != nil {
			t.Fatalf("decodeFirstTryPayload: %v", err)
		}
		if !decoded.sourceInfo.hadWaitingSave || decoded.sourceInfo.waitingBase != orig.sourceInfo.waitingBase {
			t.Fatalf("decoded waitingBase mismatch:\n got: had=%v %+v\nwant: had=true %+v",
				decoded.sourceInfo.hadWaitingSave, decoded.sourceInfo.waitingBase, orig.sourceInfo.waitingBase)
		}

		// End-to-end try 1 JUKEBOX over waiting save -> restart -> verify restored -> latch theirs syncs.
		jfs := a.fs()
		if err := jfs.triesRemove("x.json", func() error { return errFUSETimeout }); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("waiting-save try 1 = %v, want errFUSETimeout", err)
		}
		wantSave := a.srv.Handler().localSave("x.json")
		if !wantSave.waits {
			t.Fatal("precondition: expected waiting save for x.json")
		}

		a.restart()
		key := a.fs().lateRemoveKey("x.json")
		was, ok := a.srv.Handler().firstTries.of(key)
		if !ok {
			t.Fatal("waiting-save REMOVE observation lost after restart")
		}
		if !was.sourceInfo.hadWaitingSave || was.sourceInfo.waitingBase.Ino != wantSave.base.Ino ||
			was.sourceInfo.waitingBase.Kind != wantSave.base.Kind {
			t.Fatalf("waitingBase not restored after restart: got had=%v base=%+v want base=%+v",
				was.sourceInfo.hadWaitingSave, was.sourceInfo.waitingBase, wantSave.base)
		}

		// Teammate replaces /x.json on the server while we come back online (drainer paused).
		a.uploads(false)
		a.online()
		teammate := patternedPayload(len(stayOld)+19, 77)
		a.teammate("x.json", teammate)
		saveNow := a.srv.Handler().localSave("x.json")
		late, _, err := a.fs().teammateSinceRemove("x.json", saveNow)
		if err != nil || !late {
			t.Fatalf("teammateSinceRemove = (%v, %v), want (true, nil)", late, err)
		}

		// Verify latchTheirs synced theirs=true to SQLite.
		rows, err := a.spool.Meta().LoadLateRenames(time.Now().UnixNano())
		if err != nil || len(rows) != 1 {
			t.Fatalf("LoadLateRenames = (%d, %v), want 1 row", len(rows), err)
		}
		var payload persistedFirstTry
		if err := json.Unmarshal(rows[0].Payload, &payload); err != nil {
			t.Fatalf("unmarshal persisted payload: %v", err)
		}
		if !payload.SourceInfo.Theirs {
			t.Fatal("latchTheirs on REMOVE did not sync theirs=true to SQLite")
		}
	})
}

// TestBuild25IntegrationAuditFinding1UnanchoredAndSave41Wait verifies that:
//  1. Unanchored offline tracked REMOVE (trackedAtNs == 0) fails closed with
//     ctime bound -1 in both offlineCtimeBound and verifyWaitingBaseForRemove.
//  2. markWaited clears firstInFlight on lateRemoveKey so SAVE-41 upload waits
//     never suppress teammateSinceRemove checks.
func TestBuild25IntegrationAuditFinding1UnanchoredAndSave41Wait(t *testing.T) {
	t.Run("unanchored_offline_bounds_fail_closed", func(t *testing.T) {
		if got := (trackedInfo{wantEvidence: true, trackedAtNs: 0}).offlineCtimeBound(); got != -1 {
			t.Fatalf("unanchored offlineCtimeBound() = %d, want -1", got)
		}

		a := startStoppableApp(t, true)
		a.follows()
		a.onServer("/x.json", stayOld)
		a.known("x.json")
		a.offline()
		a.saveByRename("x.json", stayNew)
		save := a.srv.Handler().localSave("x.json")
		if !save.waits || save.base.Ino == 0 {
			t.Fatalf("precondition: want waiting save with Ino, got %+v", save)
		}

		key := a.fs().lateRemoveKey("x.json")
		info := trackedInfo{
			hadWaitingSave: true,
			waitingBase:    save.base,
			feedSeq:        a.store.FeedTouchSeq(save.base.Ino),
			trackedAtNs:    0, // unanchored server clock
		}
		late, bound, err := a.fs().verifyWaitingBaseForRemove(key, "x.json", info)
		if err != nil || late || bound != -1 {
			t.Fatalf("verifyWaitingBaseForRemove(unanchored offline) = (late=%v, bound=%d, err=%v), want (false, -1, nil)", late, bound, err)
		}
		a.online()
	})

	t.Run("markWaited_clears_firstInFlight_for_late_remove", func(t *testing.T) {
		a := startStoppableApp(t, true)
		a.onServer("/x.json", stayOld)
		a.known("x.json")

		h := a.srv.Handler()
		key := a.fs().lateRemoveKey("x.json")
		h.firstTries.put(key, firstTry{
			firstInFlight: true,
			source:        h.shownRow("x.json"),
			sourceInfo:    h.initialTrackedInfo("x.json", h.shownRow("x.json")),
		}, h.firstTries.words(), true)

		h.firstTries.markWaited(key)
		was, ok := h.firstTries.of(key)
		if !ok {
			t.Fatal("expected tracked remove entry")
		}
		if was.firstInFlight {
			t.Fatal("markWaited did not clear firstInFlight for lateRemoveKey")
		}
	})
}
