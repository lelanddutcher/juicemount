package nfs

import (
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
