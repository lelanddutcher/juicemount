package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// THE LIST IS BEHIND THE SERVER.
//
// A teammate saved a file, and this Mac did not hear of it yet. A program here saves
// the file that this Mac still shows. Both versions must stay, whatever the row of the
// file rests on, and in each way that programs save.
//
// These apps ask a Redis, as the product does. Without one the app takes the volume for
// a folder of a test, and the server's file of now then counts as the one that it showed.

// askingEngines run the test on both engines, with a Redis that knows the volume.
func askingEngines(t *testing.T, run func(t *testing.T, a *offlineApp, restart func())) {
	for _, direct := range []bool{true, false} {
		t.Run(map[bool]string{true: "direct", false: "mount"}[direct], func(t *testing.T) {
			a := startOfflineAppOn(t, direct)
			root := a.nas
			if direct {
				root = t.TempDir() // the engine answers, and this Redis only has to be there
			}
			redis := func() { truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, root, false) }
			redis()
			if !direct {
				startComparing(t)
			}
			run(t, a, func() { a.restart(); redis() })
		})
	}
}

// rowStates are what the row of x can rest on.
var rowStates = map[string]func(t *testing.T, a *offlineApp, restart func()){
	"the server confirmed it": func(_ *testing.T, a *offlineApp, _ func()) { a.known("x") },
	"this Mac's note of its upload": func(t *testing.T, a *offlineApp, _ func()) {
		if e := a.store.LookupByPath("x"); !e.LocalOnly || syntheticInode(a.srv.Handler().fileOf(e.Inode)) {
			t.Fatalf("not a note with a number: %+v", e)
		}
	},
	"that note after a restart": func(t *testing.T, a *offlineApp, restart func()) {
		restart()
		if e := a.store.LookupByPath("x"); !e.LocalOnly || syntheticInode(a.srv.Handler().fileOf(e.Inode)) {
			t.Fatalf("persisted identity lost after restart: %+v", e)
		}
	},
	"that note without persisted identity": func(t *testing.T, a *offlineApp, restart func()) {
		if _, err := a.store.DB().Exec(`DELETE FROM file_identities`); err != nil {
			t.Fatalf("clear file_identities: %v", err)
		}
		restart()
		if e := a.store.LookupByPath("x"); !e.LocalOnly || !syntheticInode(a.srv.Handler().fileOf(e.Inode)) {
			t.Fatalf("not a note without a number: %+v", e)
		}
	},
}

// waysToSave are the calls of the programs. between runs before the first call that can
// change x on the server.
var waysToSave = map[string]func(a *offlineApp, mine []byte, between func()){
	"by rename": func(a *offlineApp, mine []byte, between func()) { between(); a.saveByRename("x", mine) },
	"in place":  func(a *offlineApp, mine []byte, between func()) { between(); a.saveOver("x", mine) },
	"the old file moved away": func(a *offlineApp, mine []byte, between func()) {
		between()
		a.steps(blenderSaves("x", mine)...)
	},
	"the old file moved away and deleted": func(a *offlineApp, mine []byte, between func()) {
		between()
		a.steps(textEditSaves("x", mine, false)...)
	},
	"by rename, after a long upload": func(a *offlineApp, mine []byte, between func()) {
		a.onServer("/x.tmp", mine)
		between()
		a.quick("rename", func() bool { return a.c.rename("/x.tmp", "/x") })
	},
}

// bothStay checks that the server has each of the versions, under names that a person
// finds, and nothing else.
func (a *offlineApp) bothStay(versions ...[]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	for _, body := range versions {
		if !slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), body) }) {
			a.t.Errorf("no file of the server has the version of %d bytes: %q; %s", len(body), names, a.rows())
		}
	}
	if len(names) != len(versions) {
		a.t.Errorf("the server has %q, want %d files", names, len(versions))
	}
	for _, n := range names {
		if n != "x" && n != "x1" && !strings.HasPrefix(n, "x (conflict ") {
			a.t.Errorf("nobody looks for a version at %q", n)
		}
	}
}

func TestSaveOverAVersionThatTheListDoesNotShow(t *testing.T) {
	for state, reach := range rowStates {
		for how, save := range waysToSave {
			t.Run(state+", "+how, func(t *testing.T) {
				askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
					a.onServer("/x", teamOld)
					reach(t, a, restart)
					save(a, teamMine, func() { a.teammate("x", teamTheirs) })
					a.bothStay(teamTheirs, teamMine)
				})
			})
		}
	}
}

// Without a teammate the same saves replace the file, and no conflict copy appears.
func TestSaveOverOurOwnLastUpload(t *testing.T) {
	for state, reach := range rowStates {
		for how, save := range waysToSave {
			t.Run(state+", "+how, func(t *testing.T) {
				askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
					a.onServer("/x", teamOld)
					reach(t, a, restart)
					save(a, teamMine, func() {})
					if how == "the old file moved away" {
						a.bothStay(teamOld, teamMine) // the program keeps the old one
						return
					}
					a.bothStay(teamMine)
					save(a, teamAgain, func() {}) // over the row that this save left
					a.bothStay(teamAgain)
				})
			})
		}
	}
}

// writesInto is a teammate's program that writes into the file itself: its number stays.
func (a *offlineApp) writesInto(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		overwrite(a.t, filepath.Join(a.nas, name), body, false)
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, _ := a.cl.resolveInoLocked(name)
	attr := a.cl.attrs[ino]
	attr.Mtime, attr.Ctime, attr.Size = time.Now().UnixNano(), time.Now().UnixNano(), uint64(len(body))
	a.cl.attrs[ino] = attr
	a.cl.data[ino] = bytes.Clone(body)
}

func TestSaveOverAVersionWithTheSameNumber(t *testing.T) {
	theirs := map[string][]byte{"another length": teamTheirs, "the same length": patternedPayload(len(teamOld), 11)}
	for what, body := range theirs {
		for state, reach := range rowStates {
			for _, how := range []string{"by rename", "in place", "by rename, after a long upload"} {
				t.Run(what+", "+state+", "+how, func(t *testing.T) {
					askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
						a.onServer("/x", teamOld)
						reach(t, a, restart)
						waysToSave[how](a, teamMine, func() { a.writesInto("x", body) })
						a.bothStay(body, teamMine)
					})
				})
			}
		}
	}
}

// copiesOver is a teammate's program that puts another file of the same length at name
// and gives it the date that the one before had. Only the number tells them apart.
func (a *offlineApp) copiesOver(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		at := filepath.Join(a.nas, name)
		was, err := os.Stat(at)
		if err != nil {
			a.t.Fatal(err)
		}
		swapFile(a.t, at, body)
		if err := os.Chtimes(at, was.ModTime(), was.ModTime()); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	was, _ := a.cl.fileAttr(name)
	a.teammate(name, body)
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, _ := a.cl.resolveInoLocked(name)
	attr := a.cl.attrs[ino]
	attr.Mtime = was.Mtime
	a.cl.attrs[ino] = attr
}

func TestSaveOverAVersionWithTheSameDate(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	inexact := func(t *testing.T, a *offlineApp) { // the server did not say what date it kept
		row := *a.store.LookupByPath("x")
		row.MtimeNsecKnown = false
		if err := a.store.Insert(&row); err != nil {
			t.Fatal(err)
		}
	}
	for state, reach := range rowStates {
		for how, save := range waysToSave {
			for _, exact := range []bool{true, false} {
				if exact && state == "that note without persisted identity" {
					continue // length and date are all that this Mac knows without persisted identity
				}
				t.Run(state+", "+how+map[bool]string{true: "", false: ", the date is not exact"}[exact], func(t *testing.T) {
					askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
						a.onServer("/x", teamOld)
						reach(t, a, restart)
						if !exact {
							inexact(t, a)
						}
						save(a, teamMine, func() { a.copiesOver("x", theirs) })
						a.bothStay(theirs, teamMine)
					})
				})
			}
		}
	}
}

// A save waits at a name that its program had freed, a teammate's file takes the name,
// and this Mac's list hears of it. The next save moves "the old file" away. The
// teammate's file keeps its name: under the program's own name nobody would find it.
func TestTeammateTakesANameThatASaveWaitsFor(t *testing.T) {
	for how, save := range waysToSave {
		for _, heard := range []bool{true, false} {
			t.Run(how+map[bool]string{true: ", heard", false: ""}[heard], func(t *testing.T) {
				a := startOfflineApp(t) // the other stand-in has no folders to read
				truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, a.nas, false)
				startComparing(t)
				if how == "by rename, after a long upload" {
					a.onServer("/x.long", teamAgain)
				}
				a.onServer("/x", teamOld)
				a.known("x")
				a.uploads(false)
				a.steps(textEditSaves("x", teamMine, false)...)
				a.teammate("x", teamTheirs)
				if heard {
					if err := a.srv.Handler().redisClient.Load().ReconcileSubtree(1, 1); err != nil {
						t.Fatal(err)
					}
					_, number := a.serverFile("x")
					untilTrue(t, "the list has the teammate's file", func() bool { return a.store.LookupByPath("x").Inode == number })
				}
				switch how {
				case "by rename, after a long upload":
					a.quick("rename", func() bool { return a.c.rename("/x.long", "/x") })
				default:
					save(a, teamAgain, func() {})
				}
				a.uploads(true)
				if how == "the old file moved away" { // the program keeps the save before as well
					a.bothStay(teamTheirs, teamAgain, teamMine)
					return
				}
				a.bothStay(teamTheirs, teamAgain)
			})
		}
	}
}

// The same, and the upload of the second save ends first. It puts the teammate's file
// back into the list at x. The save before it had come to x1 with that file's number: the
// list lost x1, and its upload could not end. That comes only when the list has the
// teammate's file before x1 ends; the number of the row decides, so the test looks at it.
func TestAMovedSaveHasANumberOfItsOwn(t *testing.T) {
	a := startOfflineApp(t)
	h := a.srv.Handler()
	truthfulRedis(t, &juiceFS{handler: h}, a.nas, false)
	startComparing(t)
	a.onServer("/x", teamOld)
	a.known("x")
	a.uploads(false)
	a.steps(textEditSaves("x", teamMine, false)...)
	a.teammate("x", teamTheirs)
	if err := h.redisClient.Load().ReconcileSubtree(1, 1); err != nil {
		t.Fatal(err)
	}
	_, number := a.serverFile("x")
	untilTrue(t, "the list has the teammate's file", func() bool { return a.store.LookupByPath("x").Inode == number })
	var told atomic.Bool
	hear := func(evt metadata.MetadataEvent) {
		if evt.Op == "rename" && evt.OldPath == "x" {
			told.Store(true)
		}
	}
	h.hearEvent.Store(&hear)
	a.steps(blenderSaves("x", teamAgain)...)
	if row := a.store.LookupByPath("x1"); row == nil || row.Inode == number || row.Size != int64(len(teamMine)) {
		t.Errorf("the row of x1 is %+v, and the teammate's file has the number %d", row, number)
	}
	if told.Load() {
		t.Error("the teammates heard that their file has a new name")
	}
	a.atStep("x1", "named", func() {
		untilTrue(t, "the other upload ends", func() bool {
			row, _ := a.spool.Meta().LookupUndrainedByPath("x")
			return row == nil
		})
	})
	a.uploads(true)
	a.bothStay(teamTheirs, teamAgain, teamMine)
	for name, size := range map[string]int{"x": len(teamTheirs), "x1": len(teamMine)} {
		if row := a.store.LookupByPath(name); row == nil || row.Size != int64(size) {
			t.Errorf("the list has %+v for %s, want %d bytes", row, name, size)
		}
	}
}

// A program moves the old version away without a link, and a teammate had written into
// that file meanwhile. The link comes back, and the server follows before the program
// goes on. Then the program deletes "the old version", which nobody here has seen.
func TestChangedFileMovedOfflineAndDeletedOnline(t *testing.T) {
	const away = "x.sb-1a2b"
	for _, saved := range []bool{false, true} {
		for _, theirs := range [][]byte{teamTheirs, nil} {
			t.Run(map[bool]string{true: "a save waits over it, ", false: ""}[saved]+map[bool]string{true: "a teammate wrote", false: "nobody wrote"}[theirs != nil], func(t *testing.T) {
				askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
					a.onServer("/x", teamOld)
					a.known("x")
					a.offline()
					if saved {
						a.saveByRename("x", teamAgain)
					}
					a.steps(stepSave("x.tmp", teamMine), stepMove("x", away))
					want := [][]byte{teamMine}
					if theirs != nil {
						a.link(true) // the teammate's
						a.writesInto("x", theirs)
						a.link(false)
						want = append(want, theirs)
					}
					a.online()
					untilTrue(t, "the server has followed", func() bool { a.send(); return a.waiting() == 0 })
					a.steps(stepMove("x.tmp", "x"), stepRemove(away))
					untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
					names, read := a.server()
					for _, body := range want {
						if !slices.ContainsFunc(names, func(n string) bool {
							return (n == "x" || strings.HasPrefix(n, "x (conflict ")) && bytes.Equal(read(n), body)
						}) {
							t.Errorf("the version of %d bytes is not on the server under a name of x: %q", len(body), names)
						}
					}
					if theirs == nil && len(names) != 1 {
						t.Errorf("the server has %q, want x only", names)
					}
				})
			})
		}
	}
}
