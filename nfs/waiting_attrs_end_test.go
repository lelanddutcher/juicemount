package nfs

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

var teammatesDate = time.Unix(1_500_000_000, 0)

// asTeammate gives name, a path of the server, rights and a date while this Mac has no link.
func (a *offlineApp) asTeammate(name string, mode os.FileMode, dir bool) {
	a.t.Helper()
	nextSecond()
	at := filepath.Join(a.nas, name)
	a.behindTheLink(func() error {
		if dir {
			if err := os.Mkdir(at, 0o700); err != nil {
				return err
			}
		}
		if err := os.Chmod(at, mode); err != nil {
			return err
		}
		return os.Chtimes(at, teammatesDate, teammatesDate)
	})
	nextSecond()
}

// What waits for a file or a folder ends with it. The next one at its name does not get it.
func TestRightsAndDatesEndWithWhatTheyWereFor(t *testing.T) {
	t.Run("a removed folder", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasFolder("trip")
		a.offline()
		a.asTeammate("trip/day1", 0o755, true)
		a.mkdir("trip/day1", 0o755)
		a.setMode("trip/day1", 0o500)
		a.setDate("trip/day1", chosenDate)
		a.soon("remove", func() error { return a.fs().RemoveDirectory("trip/day1") })
		if n := a.store.CountWaitingAttrs(); n != 0 {
			t.Errorf("something waits still for a folder that is gone: %+v", a.store.ListWaitingAttrs())
		}
		a.mkdir("trip/day1", 0o755)
		a.online()
		a.arrives()
		if mode, date, there := a.has("trip/day1"); !there || mode != 0o755 || !date.Equal(teammatesDate) {
			t.Errorf("the teammate's folder has %o and %v, want 755 and %v", mode, date, teammatesDate)
		}
	})
	t.Run("a file under a rename", func(t *testing.T) {
		a := startOfflineApp(t)
		for _, name := range []string{"/a", "/b"} { // this Mac sent both: their numbers are its own
			if !a.c.save(name, moveSaves[0]) {
				t.Fatal(a.c.log)
			}
		}
		a.arrives()
		a.offline()
		a.setMode("b", 0o600)
		a.setDate("b", chosenDate)
		a.steps(stepMove("a", "b"))
		if n := a.store.CountWaitingAttrs(); n != 0 {
			t.Errorf("something waits still for the file that was replaced: %+v", a.store.ListWaitingAttrs())
		}
		a.online()
		a.arrives()
		if mode, date, there := a.has("b"); !there || mode != 0o644 || date.Equal(chosenDate) {
			t.Errorf("the file that came from a has %o and %v: these were for the file before it", mode, date)
		}
	})
	t.Run("a file under a new save", func(t *testing.T) {
		a := startOfflineApp(t)
		a.onServer("/b", moveOld)
		a.known("b")
		a.offline()
		a.setMode("b", 0o600)
		a.setDate("b", chosenDate)
		if n := a.store.CountWaitingAttrs(); n != 1 {
			t.Fatalf("%d files wait for rights and a date", n)
		}
		a.steps(stepSave("b.new", moveSaves[0]), stepMove("b.new", "b"))
		if n := a.store.CountWaitingAttrs(); n != 0 {
			t.Errorf("something waits still for the file that was replaced: %+v", a.store.ListWaitingAttrs())
		}
		a.online()
		a.arrives()
		if mode, date, there := a.has("b"); !there || mode != 0o644 || date.Equal(chosenDate) {
			t.Errorf("the new save has %o and %v: these were for the file before it", mode, date)
		}
	})
	t.Run("an empty folder under a renamed one", func(t *testing.T) {
		a := startOfflineApp(t)
		a.hasFolder("trip")
		a.offline()
		a.mkdir("trip/day1", 0o755)
		a.setMode("trip/day1", 0o500)
		a.setDate("trip/day1", chosenDate)
		a.mkdir("trip/new", 0o755)
		a.steps(stepMove("trip/new", "trip/day1"))
		if n := a.store.CountWaitingAttrs(); n != 0 {
			t.Errorf("something waits still for the folder that was replaced: %+v", a.store.ListWaitingAttrs())
		}
		a.online()
		a.arrives()
		if mode, date, there := a.has("trip/day1"); !there || mode != 0o755 || date.Equal(chosenDate) {
			t.Errorf("the renamed folder has %o and %v: these were for the folder before it", mode, date)
		}
	})
}

// A teammate changes a file. Later the person changes the same things, and one more: that
// this Mac sends them one after the other must not make the teammate's change the last one.
func TestOwnStepsDoNotMakeATeammateTheLastOne(t *testing.T) {
	for _, tc := range []string{"nothing else", "a rename", "the link goes between the rights and the date"} {
		t.Run(tc, func(t *testing.T) {
			a := startOfflineApp(t)
			a.hasFolder("old")
			a.onServer("/old/clip.mov", moveOld)
			a.arrives()
			a.offline()
			a.asTeammate("old/clip.mov", 0o711, false)
			a.setMode("old/clip.mov", 0o750)
			a.setDate("old/clip.mov", chosenDate)
			final := "old/clip.mov"
			switch tc {
			case "a rename":
				final = "old/clip2.mov"
				a.steps(stepMove("old/clip.mov", final))
			case "the link goes between the rights and the date":
				looked := testOpenedInode
				t.Cleanup(func() { testOpenedInode = looked })
				var cut atomic.Bool
				testOpenedInode = func(at string, fi os.FileInfo) uint64 {
					if fi.Mode().IsRegular() && fi.Mode().Perm() == 0o750 && cut.CompareAndSwap(false, true) {
						a.link(false)
						pin.SetOffline(true)
						return 1 // the date is refused
					}
					return looked(at, fi)
				}
				a.link(true)
				pin.SetOffline(false)
				if !pollUntil(t, 10*time.Second, func() bool { a.send(); return cut.Load() }) {
					t.Fatal("the rights never went")
				}
				nextSecond()
			}
			a.online()
			a.arrives()
			if mode, date, there := a.has(final); !there || mode != 0o750 || !date.Equal(chosenDate) {
				t.Errorf("the server has %o and %v (there: %v); the person set 750 and %v after the teammate", mode, date, there, chosenDate)
			}
		})
	}
}

// The list says that the server may have a folder, because this Mac was going to ask for it.
// The app ends before that, and a teammate makes a folder with this name.
func TestFolderOfATeammateAfterAnEndBeforeTheRequest(t *testing.T) {
	for _, ends := range []bool{false, true} {
		t.Run(fmt.Sprintf("the app ends: %v", ends), func(t *testing.T) {
			a := startOfflineApp(t)
			a.hasFolder("trip")
			a.offline()
			a.mkdir("trip/day1", 0o755)
			a.asTeammate("trip/day1", 0o700, true)
			if ends {
				a.endsBeforeTheRequest("trip/day1")
			}
			a.online()
			a.arrives()
			if mode, _, there := a.has("trip/day1"); !there || mode != 0o700 {
				t.Errorf("the teammate's folder has %o, want 700", mode)
			}
		})
	}
	for _, tc := range []struct {
		perm, mode os.FileMode
		want       bool
	}{{0o755, 0o755, true}, {0o755, 0o775, true}, {0o775, 0o777, true}, {0o755, 0o777, true}, {0o700, 0o700, true},
		{0o700, 0o755, false}, {0o775, 0o755, false}, {0o750, 0o755, false}, {0o555, 0o755, false}} {
		if got := madeWith(tc.perm, tc.mode); got != tc.want {
			t.Errorf("a folder with %o after a request for %o is ours: %v, want %v", tc.perm, tc.mode, got, tc.want)
		}
	}
}

// endsBeforeTheRequest ends the app after it noted that it asks for the folder now.
func (a *offlineApp) endsBeforeTheRequest(name string) {
	a.t.Helper()
	p, ok := a.spool.pendingDir(name)
	if !ok {
		a.t.Fatal("the folder does not wait")
	}
	if err := a.spool.noteAsked(p); err != nil {
		a.t.Fatal(err)
	}
	a.kill()
	if err := a.spool.loadPendingDirs(); err != nil {
		a.t.Fatal(err)
	}
	if row, ok := a.spool.pendingDir(name); !ok || !row.Tried {
		a.t.Fatalf("after the start the folder waits: %v, %+v", ok, row)
	}
}

// The server refuses a folder. The person can take it away again, also after a start in
// which the list says that the server may have it.
func TestFolderThatTheServerRefusesCanGo(t *testing.T) {
	skipRoot(t)
	for _, then := range []string{"remove", "rename"} {
		t.Run(then, func(t *testing.T) {
			a := startOfflineApp(t)
			a.hasFolder("closed")
			a.hasFolder("open")
			a.offline()
			a.mkdir("closed/new", 0o755)
			above := filepath.Join(a.nas, "closed")
			a.behindTheLink(func() error { return os.Chmod(above, 0o555) })
			t.Cleanup(func() { _ = os.Chmod(above, 0o755) })
			a.endsBeforeTheRequest("closed/new")
			a.online()
			do := func() error { return a.fs().RemoveDirectory("closed/new") }
			if then == "rename" {
				do = func() error { return a.fs().Rename("closed/new", "open/new") }
			}
			err := error(syscall.EAGAIN)
			for try := 0; try < 20 && err != nil; try++ { // macOS asks again after "try later"
				a.drainer.dirRetry.reset()
				a.drainer.materializePendingDirs()
				if err = do(); err != nil {
					time.Sleep(20 * time.Millisecond)
				}
			}
			if err != nil {
				row, waits := a.spool.pendingDir("closed/new")
				t.Fatalf("%v; the folder waits: %v, %+v", err, waits, row)
			}
			a.arrives()
			if _, _, there := a.has("open/new"); there != (then == "rename") {
				t.Errorf("the server has the renamed folder: %v", there)
			}
		})
	}
}
