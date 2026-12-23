package nfs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// startUnread is the next start of the app over the files of spool. It reads
// none of the waiting saves that late names, for the reason cause.
func startUnread(t *testing.T, jfs *juiceFS, spool *SpoolStore, cause error, late ...string) (*SpoolStore, RecoveryReport) {
	t.Helper()
	files := map[string]bool{}
	for _, name := range late {
		files[spoolRow(t, spool, name).SpoolFile] = true
	}
	next, err := NewSpoolStore(spool.Root(), 0, spool.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(next.Stop)
	next.hashFileOnRecovery = func(p string) ([]byte, int64, error) {
		if files[p] {
			return nil, 0, cause
		}
		return next.hashSpoolFileWatched(p)
	}
	report, err := next.RecoverOnBoot(context.Background())
	if err != nil {
		t.Fatalf("the volume was refused: %v", err)
	}
	next.hashFileOnRecovery = next.hashSpoolFileWatched
	reattachSpoolForTest(t, jfs.handler, next, nil)
	return next, report
}

func spoolRow(t *testing.T, s *SpoolStore, name string) *metadata.SpoolRow {
	t.Helper()
	rows, err := s.Meta().ListAll()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.NFSPath == name && r.RetiredBy == 0 {
			return r
		}
	}
	t.Fatalf("no row for %s", name)
	return nil
}

// The start must not depend on what the database answers when it is told that a
// save waits: here it refuses the new state.
func TestWaitingSaveStartsWhenItsRowCannotChange(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(20<<10, 3)
	simulateNFSCreateThenWrite(t, jfs, "take.mov", body, len(body))
	spool.sweepOnce(0)
	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER no_fail BEFORE UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='failed' BEGIN SELECT RAISE(ABORT,'the state cannot change'); END`); err != nil {
		t.Fatal(err)
	}
	next, report := startUnread(t, jfs, spool, errSpoolNotRead, "take.mov")
	if used, _ := next.Capacity(); report.Unread != 1 || !next.ReadFault("take.mov") || used != 0 {
		t.Fatalf("unread=%d blocked=%v space=%d", report.Unread, next.ReadFault("take.mov"), used)
	}
	if st := spoolStatus(t, next); st.StalledFiles != 1 || st.PendingFiles != 1 || st.Entries[0].LastError != unreadLater {
		t.Fatalf("status of a save that waits: %+v", st)
	}

	// The row is still queued. The running drainer leaves it alone.
	d, err := NewDrainer(next, DrainerConfig{FuseRoot: root, BackoffBase: time.Millisecond, PollFallback: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	wireDrainerForTest(d, jfs)
	next.hashFileOnRecovery = func(string) ([]byte, int64, error) { return nil, 0, errSpoolNotRead }
	d.Start()
	time.Sleep(200 * time.Millisecond) // many looks at the queue
	if !d.Stop(5 * time.Second) {
		t.Fatal("the drainer did not stop")
	}
	next.hashFileOnRecovery = next.hashSpoolFileWatched
	if _, err := os.Stat(filepath.Join(root, "take.mov")); !os.IsNotExist(err) {
		t.Fatalf("a save was uploaded before its bytes were proven: %v", err)
	}

	if _, err := db.Exec(`DROP TRIGGER no_fail`); err != nil {
		t.Fatal(err)
	}
	next.checkUnread(make(chan struct{}))
	if used, _ := next.Capacity(); next.ReadFault("take.mov") || used != int64(len(body)) {
		t.Fatalf("after the check: blocked=%v space=%d", next.ReadFault("take.mov"), used)
	}
	d2, err := NewDrainer(next, DrainerConfig{FuseRoot: root, BackoffBase: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	wireDrainerForTest(d2, jfs)
	requireUploaded(t, jfs, next, d2, root, "take.mov", body)
}

// Finder looks at a folder, or an app opens a file, while the save waits for its
// check. The server does not have the file. It stays listed, and its save goes on.
func TestLookingAtAWaitingSaveKeepsItsName(t *testing.T) {
	for _, tc := range []struct {
		name string
		look func(*juiceFS)
	}{
		{"attributes", func(jfs *juiceFS) { _, _ = jfs.Stat("take.mov") }},
		{"open", func(jfs *juiceFS) { _, _ = jfs.Open("take.mov") }},
		{"handle", func(jfs *juiceFS) {
			// A save over a server file has that file's handle; a teammate then
			// deleted the server file.
			if err := jfs.handler.store.Insert(metadata.MakeEntry("take.mov", false, 20<<10, time.Now(), 4242)); err != nil {
				t.Fatal(err)
			}
			handle := jfs.handler.ToHandle(jfs, []string{"take.mov"})
			jfs.handler.store.DeleteFromCache("take.mov") // memory pressure
			_, _, _ = jfs.handler.FromHandle(handle)
			if jfs.handler.store.LookupByPath("take.mov") == nil {
				t.Error("the open handle of a waiting save is stale")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
			simulateNFSCreateThenWrite(t, jfs, "take.mov", patternedPayload(20<<10, 3), 20<<10)
			spool.sweepOnce(0)
			next, _ := startUnread(t, jfs, spool, errSpoolNotRead, "take.mov")
			for range 3 {
				tc.look(jfs)
				waitPurgesForTest(t, jfs.handler)
			}
			if jfs.handler.store.LookupByPath("take.mov") == nil {
				t.Fatal("the save left the file list")
			}
			next.checkUnread(make(chan struct{}))
			if r := spoolRow(t, next, "take.mov"); r.DrainState != metadata.DrainReady || next.ReadFault("take.mov") {
				t.Fatalf("the checked save does not go on: %+v", r)
			}
		})
	}
}

// waitPurgesForTest waits for the background look at the server that decides
// whether a name leaves the file list.
func waitPurgesForTest(t *testing.T, h *JuiceMountHandler) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		h.phantomPurgeMu.Lock()
		n := len(h.phantomPurgeInFlight)
		h.phantomPurgeMu.Unlock()
		if n == 0 {
			return
		}
	}
	t.Fatal("the look at the server did not end")
}

// A discard takes what it listed. A save whose check ends meanwhile goes on, and
// one that is held meanwhile for damage has a reason that the user did not see.
func TestDiscardLeavesASaveThatChangedMeanwhile(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
		body := patternedPayload(20<<10, 9)
		for _, name := range []string{"earlier.mov", "take.mov"} {
			simulateNFSCreateThenWrite(t, jfs, name, body, len(body))
		}
		if spool.pathShard("earlier.mov") == spool.pathShard("take.mov") {
			t.Fatal("the test needs names of two shards")
		}
		spool.sweepOnce(0)
		next, _ := startUnread(t, jfs, spool, errSpoolNotRead, "take.mov")
		if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET drain_state='failed', last_error='link down' WHERE nfs_path='earlier.mov'`); err != nil {
			t.Fatal(err)
		}
		take, old := spoolRow(t, next, "take.mov"), spoolRow(t, next, "earlier.mov")
		if damaged {
			body = append([]byte("bit rot"), body[7:]...)
			if err := os.WriteFile(take.SpoolFile, body, 0o600); err != nil {
				t.Fatal(err)
			}
		}

		// The discard has listed both rows and works on the first.
		shard := next.pathShard("earlier.mov")
		shard.Lock()
		type result struct {
			items []ClearFailedItem
			n     int
			err   error
		}
		done := make(chan result, 1)
		go func() {
			items, n, _, err := next.ClearFailed(true)
			done <- result{items, n, err}
		}()
		time.Sleep(200 * time.Millisecond)
		if runningGoroutines("(*SpoolStore).ClearFailed") != 1 {
			t.Fatal("the discard does not wait at the first row")
		}
		if err := next.settleUnread(take.ID); err != nil {
			t.Fatal(err)
		}
		shard.Unlock()
		got := <-done
		if got.err != nil || got.n != 1 || len(got.items) != 1 || got.items[0].Path != "earlier.mov" {
			t.Fatalf("damaged=%v: discarded %+v", damaged, got)
		}
		if kept, err := os.ReadFile(take.SpoolFile); err != nil || !bytes.Equal(kept, body) {
			t.Fatalf("damaged=%v: the discard removed a save that it did not list: %v", damaged, err)
		}
		if damaged {
			requireHeld(t, next.Meta(), take.ID)
		} else if r := spoolRow(t, next, "take.mov"); r.DrainState != metadata.DrainReady {
			t.Fatalf("the checked save does not go on: %+v", r)
		}
		if _, err := os.Stat(old.SpoolFile); !os.IsNotExist(err) {
			t.Fatalf("damaged=%v: the discarded file stays: %v", damaged, err)
		}
	}
}
