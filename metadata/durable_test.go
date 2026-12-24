package metadata

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// countLogFlushes counts the flushes of the log. hold, if not nil, runs before each.
func countLogFlushes(t *testing.T, hold func()) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	was := testLogSync
	testLogSync = func(f *os.File) error {
		n.Add(1)
		if hold != nil {
			hold()
		}
		return was(f)
	}
	t.Cleanup(func() { testLogSync = was })
	return &n
}

// A mode is on disk before the answer, by a flush that empties the cache of the
// disk on macOS too. SQLite's own commit does not.
func TestModeIsFlushed(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Insert(MakeEntry("a.txt", false, 0, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	written := func() (n int) {
		if err := s.db.QueryRow(`SELECT mode FROM entries WHERE path='a.txt'`).Scan(&n); err != nil {
			t.Error(err)
		}
		return n & 0o777
	}
	n := countLogFlushes(t, func() {
		if written() != 0o600 {
			t.Error("the flush came before the mode was in the log")
		}
	})
	if err := s.UpdateMode("a.txt", 0o600); err != nil || n.Load() != 1 {
		t.Fatalf("%d flushes, %v", n.Load(), err)
	}
	if err := s.UpdateMode("a.txt", 0o600); err != nil || n.Load() != 1 {
		t.Fatalf("the same mode again: %d flushes, %v", n.Load(), err)
	}
	testLogSync = func(*os.File) error { return errors.New("the disk is full") }
	for range 2 { // the client sends it again
		if err := s.UpdateMode("a.txt", 0o640); err == nil {
			t.Fatal("a mode that is not on disk was answered as done")
		}
	}
	n = countLogFlushes(t, nil)
	testLogSync = func(*os.File) error { n.Add(1); return nil }
	for range 2 {
		if err := s.UpdateMode("a.txt", 0o640); err != nil || n.Load() != 1 {
			t.Fatalf("the disk has room again: %d flushes, %v", n.Load(), err)
		}
	}
}

// Two requests for one mode: the second is not answered before the mode is on disk.
func TestSameModeWaitsForItsFlush(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Insert(MakeEntry("a.txt", false, 0, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	begun, goOn := make(chan struct{}, 10), make(chan struct{})
	countLogFlushes(t, func() { begun <- struct{}{}; <-goOn })
	done := make(chan error, 2)
	go func() { done <- s.UpdateMode("a.txt", 0o600) }()
	<-begun
	go func() { done <- s.UpdateMode("a.txt", 0o600) }()
	select {
	case <-done:
		close(goOn)
		<-done
		t.Fatal("a mode whose flush still runs was answered as done")
	case <-time.After(100 * time.Millisecond):
	}
	close(goOn)
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}

// Calls that come while a flush runs share the next one, and none of them returns
// before a flush that began after it was called.
func TestFlushesOfTheLogAreShared(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	begun, goOn := make(chan struct{}, 10), make(chan struct{})
	n := countLogFlushes(t, func() { begun <- struct{}{}; <-goOn })
	first := make(chan error, 1)
	go func() { first <- s.FlushLog() }()
	<-begun // the first flush runs; what comes now can be too late for it
	const others = 20
	rest := make(chan error, others)
	for range others {
		go func() { rest <- s.FlushLog() }()
	}
	time.Sleep(50 * time.Millisecond)
	goOn <- struct{}{}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	<-begun
	select {
	case <-rest:
		t.Fatal("a call returned before its flush had ended")
	case <-time.After(50 * time.Millisecond):
	}
	close(goOn)
	for range others {
		if err := <-rest; err != nil {
			t.Fatal(err)
		}
	}
	if n.Load() > 3 {
		t.Fatalf("%d flushes for one call and %d that came together", n.Load(), others)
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
