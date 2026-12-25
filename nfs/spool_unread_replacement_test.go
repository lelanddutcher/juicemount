//go:build redisoptionsacceptance

package nfs

import (
	"bytes"
	"context"
	"os"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// A project saved offline over a file on the server waits as an accepted
// replacement, and the database refuses to mark it failed. When start-up cannot
// read it, the volume starts, the save waits, and after its check it is served
// and may upload.
func TestUnreadReplacementDoesNotStopTheVolume(t *testing.T) {
	for _, cause := range []error{nil, errSpoolNotRead, errSpoolReadStalled} {
		x, spool, root := newOfflineReplacementFixture(t, true)
		body := []byte("the project as saved offline")
		const temp = "media/.journal-save.tmp"
		simulateNFSCreateThenWrite(t, x.jfs, temp, body, len(body))
		x.session.SetOnline(false)
		pin.SetOffline(true)
		t.Cleanup(func() { pin.SetOffline(false) })
		if err := x.jfs.Rename(temp, "media/clip.mov"); err != nil {
			t.Fatal(err)
		}
		row, _ := assertOfflineReplacementRow(t, spool, body)

		_, next := reopenReplacementPublicationFixture(t, x, root)
		reads := 0
		next.hashFileOnRecovery = func(p string) ([]byte, int64, error) {
			reads++
			if cause != nil {
				return nil, 0, cause
			}
			return next.hashSpoolFileWatched(p)
		}
		report, err := next.RecoverOnBoot(context.Background())
		if err != nil {
			t.Fatalf("%v: the volume was refused: %v", cause, err)
		}
		if cause == nil {
			if reads != 1 || report.Unread != 0 || next.ReadFault(row.NFSPath) {
				t.Fatalf("a start with time read the save %d times, unread=%d", reads, report.Unread)
			}
		} else {
			if used, _ := next.Capacity(); report.Unread != 1 || !next.ReadFault(row.NFSPath) || used != 0 {
				t.Fatalf("%v: unread=%d blocked=%v space=%d", cause, report.Unread, next.ReadFault(row.NFSPath), used)
			}
			d := &Drainer{spool: next, replacementDispatch: &replacementDispatch{unavailable: map[int64]replacementUnavailable{},
				resume: func(context.Context, int64) error { t.Error("an unread save was dispatched"); return nil }}}
			pin.SetOffline(false)
			for _, local := range []bool{false, true} {
				if err := d.dispatchReplacement(context.Background(), row.ID, local); err != nil {
					t.Fatal(err)
				}
			}
			pin.SetOffline(true)
			next.hashFileOnRecovery = next.hashSpoolFileWatched
			next.checkUnread(make(chan struct{}))
		}
		e, ok := next.LookupActive(row.NFSPath)
		if !ok || e.replacement == nil || next.ReadFault(row.NFSPath) {
			t.Fatalf("%v: the save is not served after its check", cause)
		}
		if used, _ := next.Capacity(); used != int64(len(body)) {
			t.Fatalf("%v: %d bytes reserved", cause, used)
		}
		assertOfflineReplacementRow(t, next, body) // still queued, with its record
		if got, err := os.ReadFile(row.SpoolFile); err != nil || !bytes.Equal(got, body) {
			t.Fatalf("the saved bytes changed: %v", err)
		}
		next.Stop()
	}
}
