package metadata

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// The connection that answers without a flush stays as it is after a statement
// that needs one: it is what keeps copies of small files fast.
func TestDurableStatementLeavesTheFastConnection(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.db.SetMaxOpenConns(1)
	for end := time.Now().Add(10 * time.Second); s.db.Stats().OpenConnections > 1; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the pool keeps more than one connection")
		}
	}
	level := func() (n int) {
		if err := s.db.QueryRowContext(context.Background(), `PRAGMA synchronous`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if _, err := s.db.Exec(`PRAGMA synchronous=NORMAL`); err != nil {
		t.Fatal(err)
	}
	before := level()
	if _, err := s.execDurable(`UPDATE entries SET mode=mode`); err != nil {
		t.Fatal(err)
	}
	if after := level(); after != before {
		t.Fatalf("synchronous is %d after a durable statement, was %d", after, before)
	}
	for range 2 {
		if err := s.FlushLog(); err != nil {
			t.Fatalf("the log: %v", err)
		}
	}
}

func TestFlushLogOfADatabaseInMemory(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.FlushLog(); err != nil {
		t.Fatal(err)
	}
}

// A mode that the row has already is no change: macOS sends one with each CREATE.
func TestSameModeCostsNothing(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Insert(MakeEntry("a.txt", false, 0, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	changes := func() (n int) {
		if err := s.db.QueryRow(`SELECT mode FROM entries WHERE path='a.txt'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n & 0o777
	}
	was := s.LookupByPath("a.txt").Mode.Perm()
	if _, err := s.db.Exec(`UPDATE entries SET mode=mode&~511 WHERE path='a.txt'`); err != nil { // to see a write
		t.Fatal(err)
	}
	if err := s.UpdateMode("a.txt", was); err != nil || changes() != 0 {
		t.Fatalf("the same mode was written: %o, %v", changes(), err)
	}
	if err := s.UpdateMode("a.txt", 0o600); err != nil || changes() != 0o600 || s.LookupByPath("a.txt").Mode.Perm() != 0o600 {
		t.Fatalf("a new mode: %o, %v", changes(), err)
	}
}
