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
