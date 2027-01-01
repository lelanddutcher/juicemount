package pin

import (
	"fmt"
	"path/filepath"
	"testing"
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
