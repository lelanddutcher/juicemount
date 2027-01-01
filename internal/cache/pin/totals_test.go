package pin

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// The counters follow every kind of write, also a large batch that is counted
// at its end, and are rebuilt when the database is opened.
func TestPinTotalsFollowTheTable(t *testing.T) {
	db := filepath.Join(t.TempDir(), "pins.db")
	s, err := Open(db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	check := func(step string) {
		t.Helper()
		var want, got string
		for _, q := range []struct {
			into  *string
			query string
		}{
			{&want, `SELECT pin_root, status, COUNT(*), SUM(size), SUM(bytes_cached) FROM pinned_files GROUP BY 1, 2`},
			{&got, `SELECT pin_root, status, files, bytes, cached FROM pin_totals`},
		} {
			if err := s.db.QueryRow(`SELECT COALESCE(group_concat(t, ';'), '') FROM (
				SELECT printf('%s,%d,%d,%d,%d', pin_root, status, c1, c2, c3) t FROM (
				SELECT NULL pin_root, NULL status, NULL c1, NULL c2, NULL c3 WHERE 0 UNION ALL ` + q.query + `) ORDER BY 1)`).Scan(q.into); err != nil {
				t.Fatal(err)
			}
		}
		if got != want {
			t.Fatalf("%s: counters %q, table %q", step, got, want)
		}
	}
	batch := make([]Entry, totalsBatch)
	for i := range batch {
		batch[i] = Entry{Path: fmt.Sprintf("/big/f%d", i), Size: int64(i), PinRoot: "/big"}
	}
	if err := s.PinMany(batch); err != nil {
		t.Fatal(err)
	}
	check("large batch")
	if err := s.PinMany(batch); err != nil {
		t.Fatal(err)
	}
	check("the same batch again")
	if err := s.Pin("/small/a", 5, "/small"); err != nil {
		t.Fatal(err)
	}
	if err := s.PinMany([]Entry{{Path: "/big/f1", Size: 9, PinRoot: "/small"}}); err != nil {
		t.Fatal(err)
	}
	check("a file that changes its root")
	if err := s.UpdateStatus("/small/a", StatusFailed, 3, "no"); err != nil {
		t.Fatal(err)
	}
	check("a status change")
	if err := s.UnpinPath("/small/a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Unpin("/big"); err != nil {
		t.Fatal(err)
	}
	check("unpin")
	if bytes, err := s.PinnedBytes(); err != nil || bytes != 9 {
		t.Fatalf("pinned bytes = %d, %v", bytes, err)
	}
	if _, err := s.db.Exec(`UPDATE pin_totals SET bytes = 1000`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s, err = Open(db); err != nil {
		t.Fatal(err)
	}
	check("reopen")
}

// A report is of one moment. A file that becomes ready, or is pinned again,
// while the report is made is never counted both as it was and as it is.
func TestPinReportIsOfOneMoment(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "pins.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var change func()
	if err := s.SetReadyValidator(func(Entry) bool {
		if f := change; f != nil {
			change = nil
			f()
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	pinned := func(path string) Entry {
		if err := s.Pin(path, 100, "/r"); err != nil {
			t.Fatal(err)
		}
		e, ok := s.Get(path)
		if !ok {
			t.Fatal("no row")
		}
		claimed, ok, err := s.ClaimPrefetch(*e)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, err := s.UpdateProgress(claimed, 90); err != nil {
			t.Fatal(err)
		}
		return claimed
	}
	finish := func(e Entry) {
		e.Authority, e.BytesCached = []byte("w"), e.Size
		if ok, err := s.CompleteReady(e, e.Authority); err != nil || !ok {
			t.Error(ok, err)
		}
		if ok, err := s.AdmitReady(e); err != nil || !ok {
			t.Error(ok, err)
		}
	}

	// A file with 90 of 100 bytes becomes ready between the two reads. The
	// writer has to wait for the snapshot; the pause lets one that does not.
	for _, report := range []func() (int, int64){
		func() (int, int64) {
			a, err := s.AggregateStats()
			if err != nil {
				t.Fatal(err)
			}
			return a.ReadyFiles, a.CachedBytes
		},
		func() (int, int64) {
			roots, err := s.PinRoots()
			if err != nil || len(roots) != 1 {
				t.Fatal(roots, err)
			}
			return roots[0].ReadyFiles, roots[0].CachedBytes
		},
	} {
		e := pinned("/r/f")
		done := make(chan struct{})
		s.afterCounters = func() {
			s.afterCounters = nil
			go func() {
				defer close(done)
				finish(e)
			}()
			select {
			case <-done:
			case <-time.After(100 * time.Millisecond):
			}
		}
		ready, cached := report()
		<-done
		if ready != 0 || cached != 90 {
			t.Fatalf("completion during the report: %d ready, %d bytes cached", ready, cached)
		}
		if ready, cached = report(); ready != 1 || cached != 100 {
			t.Fatalf("after it: %d ready, %d bytes cached", ready, cached)
		}
	}

	// Pinned again between the snapshot and the validation: not ready, and
	// not the new row's admission on the old row's count.
	finish(pinned("/r/f"))
	change = func() { finish(pinned("/r/f")) }
	if a, err := s.AggregateStats(); err != nil || a.ReadyFiles != 0 || a.PendingFiles != 1 || a.CachedBytes != 0 {
		t.Fatalf("repinned during the report: %+v %v", a, err)
	}
}

// A repin that fails halfway changes nothing: the old row stays with the
// admission and the counts that belong to it.
func TestFailedRepinLeavesTheRowAndItsAdmission(t *testing.T) {
	s := newTestStore(t)
	if err := s.Pin("/r/f", 100, "/r"); err != nil {
		t.Fatal(err)
	}
	markTestPinReady(t, s, "/r/f")
	if _, err := s.db.Exec(`CREATE TRIGGER no_root BEFORE INSERT ON pinned_roots BEGIN SELECT RAISE(ABORT, 'no'); END`); err != nil {
		t.Fatal(err)
	}
	if err := s.Pin("/r/f", 7, "/other"); err == nil {
		t.Fatal("the repin did not fail")
	}
	a, err := s.AggregateStats()
	if err != nil || a.TotalBytes != 100 || a.CachedBytes != 100 || a.ReadyFiles != 1 || a.PendingFiles != 0 {
		t.Fatalf("after the failed repin: %+v %v", a, err)
	}
	if e, ok := s.Get("/r/f"); !ok || e.Size != 100 || e.PinRoot != "/r" || !s.IsPinnedReady("/r/f") {
		t.Fatalf("row %+v", e)
	}
}
