package nfs

import (
	"context"
	"testing"
)

// A WRITE that waits for its turn gives its place away, comes back only when a
// place is free, and never gives back a place that it does not have.
func TestAWaitingWriteGivesItsPlaceAway(t *testing.T) {
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	s := &writeSlot{sem: sem, held: true}
	s.track("a WRITE")
	s.leave()
	s.leave()
	inflightMu.Lock()
	_, tracked := inflightMap[s.id]
	inflightMu.Unlock()
	if len(sem) != 0 || tracked {
		t.Fatalf("it waits: %d places taken, counted as a request that may hang: %v", len(sem), tracked)
	}
	sem <- struct{}{} // a WRITE of another file
	gone, leave := context.WithCancel(context.Background())
	leave()
	if err := s.comeBack(gone); err == nil || s.held {
		t.Fatalf("no place is free and the client has gone: %v, held %v", err, s.held)
	}
	<-sem
	if err := s.comeBack(context.Background()); err != nil || len(sem) != 1 {
		t.Fatalf("a place is free: %v, %d places taken", err, len(sem))
	}
	s.leave()
	if len(sem) != 0 {
		t.Fatal("the place is still taken")
	}
	var none *writeSlot // a server without a limit
	none.leave()
	if err := none.comeBack(context.Background()); err != nil {
		t.Fatal(err)
	}
}
