package nfs

import (
	"sync"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// Readers of a name whose server version is not known yet wait for the answer. Each of
// them keeps one of the places for READs, so only a few wait: a READ of any other file
// must still get its bytes while the server is silent.
func TestReadersOfAListedNameLeavePlacesForOtherFiles(t *testing.T) {
	old := patternedPayload(4096, 2)
	a := startStoppableApp(t, false)
	a.onServer("/other", old)
	a.onServer("/x", old)
	_, fh := a.c.lookup("/x")
	_, other := a.c.lookup("/other")
	op := a.drainer.onDrainAdmission("x") // nobody can ask the server: as when it is silent
	if op == nil {
		t.Fatal("the name is held")
	}
	defer op.finish(nil)
	a.spool.blockHeld("x", 4711)
	a.spool.namesToShow.add("x", 4711)
	n := nfslib.DataReadRPCSemaphoreSize
	clients := make([]*macClient, n)
	for i := range clients {
		clients[i] = a.dial()
		clients[i].end = time.Now() // each call is sent once; macOS sends a refused one again after 4 s
	}
	status, took := make([]uint32, n), make([]time.Duration, n)
	var all sync.WaitGroup
	for i := range clients {
		all.Add(1)
		go func() {
			defer all.Done()
			began := time.Now()
			status[i], _ = clients[i].readBy(fh)
			took[i] = time.Since(began)
		}()
	}
	time.Sleep(500 * time.Millisecond)
	c := a.dial()
	c.end = time.Now()
	if st, _ := c.readBy(other); st != stOK {
		t.Errorf("a READ of another file while %d readers are at a listed name: status %d", n, st)
	}
	all.Wait()
	waited := 0
	for i := range status {
		if status[i] != stJukebox {
			t.Errorf("reader %d got status %d after %v, want \"come again\"", i, status[i], took[i])
		}
		if took[i] > shownWait/2 {
			waited++
		}
	}
	if waited == 0 || waited > shownWaiters {
		t.Errorf("%d readers waited for the answer, want 1 to %d", waited, shownWaiters)
	}
}

// A listed name is asked about for shownSoon, counted from the newest save that was set
// aside there. A rename of its folder does not start the time anew.
func TestHowLongAListedNameWaits(t *testing.T) {
	var n shownNames
	waited := func(name string, d time.Duration) { n.mu.Lock(); n.from[name] = time.Now().Add(-d); n.mu.Unlock() }
	is := func(when, name string, want bool) {
		t.Helper()
		if got := n.soon(name); got != want {
			t.Errorf("%s: soon(%q) = %v", when, name, got)
		}
	}
	n.add("d/x", 5)
	is("just listed", "d/x", true)
	is("another name", "d/y", false)
	waited("d/x", shownSoon-time.Second)
	is("19 s later", "d/x", true)
	n.add("d/x", 5)
	n.move("d", "e")
	is("the old folder", "d/x", false)
	is("the renamed folder", "e/x", true)
	waited("e/x", shownSoon+time.Second)
	is("21 s later", "e/x", false)
	n.add("e/x", 5)
	n.move("e", "f")
	is("the same save again, and a rename", "f/x", false)
	n.add("f/x", 6)
	is("a newer save", "f/x", true)
	n.drop("f/x", 6)
	is("the server has answered", "f/x", false)
}
