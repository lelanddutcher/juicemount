package nfs

import (
	"strings"
	"testing"
	"time"
)

// The calls that end with a dead link, together with the other rules of a save.

// askingApps are the two engines with a Redis that says what the server has, and with a
// juicefs that compares inside the rename. Without them the app skips such questions.
func askingApps(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.asks()
		run(t, a)
	})
}

// asks gives the app its Redis, also after a restart.
func (a *offlineApp) asks() {
	a.t.Helper()
	root := a.nas
	if a.cl != nil {
		root = a.t.TempDir() // the helper answers, but the app needs a client
	} else {
		startComparing(a.t)
	}
	truthfulRedis(a.t, &juiceFS{handler: a.srv.Handler()}, root, false)
}

// "Another file has the name" is an answer, and "no free place for the call" is none.
// Both are EBUSY. The first makes a conflict copy at once, the second a second try.
func TestTwoKindsOfBusy(t *testing.T) {
	theirs, mine := []byte("the teammate's version"), []byte("mine, written over a long time")
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", moveOld)
		a.known("x")
		a.onServer("/x.tmp", mine)
		a.known("x.tmp")
		a.teammate("x", theirs)
		a.c.log = nil
		began := time.Now()
		if !a.c.rename("/x.tmp", "/x") || a.c.triedAgain() {
			t.Fatalf("after %v:\n%s", time.Since(began), strings.Join(a.c.log, "\n"))
		}
		a.beside("x", theirs, mine)
	})
	t.Run("no place", func(t *testing.T) {
		a := startOfflineDirectApp(t)
		a.asks()
		a.onServer("/x", moveOld)
		a.known("x")
		a.onServer("/x.tmp", mine)
		a.known("x.tmp")
		a.c.log = nil
		a.busy.Store(6)
		if !a.c.rename("/x.tmp", "/x") || a.c.triedAgain() {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		if left := a.busy.Load(); left > 0 {
			t.Fatalf("%d calls less found no place than this test wants", left)
		}
		a.ends(map[string][]byte{"x": mine})
	})
}
