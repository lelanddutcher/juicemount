//go:build linux || darwin

package nfs

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// keepsTheDate is a teammate's program that writes into the file and sets its old date
// again. Only the change time and the blocks tell it from the old file.
func (a *offlineApp) keepsTheDate(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		a.behindTheLink(func() error { overwrite(a.t, filepath.Join(a.nas, name), body, true); return nil })
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, _ := a.cl.resolveInoLocked(name)
	attr := a.cl.attrs[ino]
	attr.Ctime = time.Now().UnixNano()
	a.cl.attrs[ino] = attr
	a.cl.data[ino] = bytes.Clone(body)
}

// startsWithoutALink ends the run of the app and starts the next one, while the link is
// gone. The new run has a client that never reaches the server.
func (a *offlineApp) startsWithoutALink(killed bool) {
	a.t.Helper()
	if killed {
		a.kill()
	} else {
		a.restart()
	}
	pin.SetOffline(false) // a new process knows nothing of the time before it
	pin.SetOffline(true)
	a.follows()
}

// follows says to the list of the app that it follows a server.
func (a *offlineApp) follows() {
	a.t.Helper()
	rc, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", a.store)
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(rc.Stop)
}

// The link is gone, a teammate changes a file that nobody read here and sets the old date
// again, and the app starts again. A save over that file must not count the start of the
// app as the last time that it heard from the server: both versions stay.
func TestSaveAfterAStartWithoutALink(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	for _, how := range []string{"by rename", "in place", "the old file moved away", "the old file moved away and deleted"} {
		for _, killed := range []bool{false, true} {
			for _, changed := range []bool{false, true} {
				name := how
				if killed {
					name += ", killed"
				}
				if changed {
					name += ", a teammate changed the file"
				}
				t.Run(name, func(t *testing.T) {
					for engine, direct := range map[string]bool{"fuse": false, "direct": true} {
						t.Run(engine, func(t *testing.T) {
							fixConflictClock(t)
							a := startStoppableApp(t, direct)
							a.onServer("/x", teamOld)
							a.known("x")
							a.store.NoteHeard(time.Now())
							time.Sleep(20 * time.Millisecond)
							a.offline()
							if changed {
								a.keepsTheDate("x", theirs)
							}
							a.startsWithoutALink(killed)
							waysToSave[how](a, teamMine, func() {})
							a.online()
							old := teamOld
							if changed {
								old = theirs
							}
							if changed || how == "the old file moved away" { // there the program keeps the old one
								a.bothStay(old, teamMine)
							} else {
								a.bothStay(teamMine)
							}
						})
					}
				})
			}
		}
	}
}

// The same app hears again. It sends a save, and loses the link before it has read the
// whole list. The next save goes over its own version: no second file.
func TestSaveOverAnUploadBeforeTheListIsWhole(t *testing.T) {
	a := startStoppableApp(t, false)
	a.onServer("/x", teamOld)
	a.known("x")
	a.store.NoteHeard(time.Now())
	a.offline()
	a.startsWithoutALink(false)
	a.link(true)
	a.online()
	a.saveByRename("x", teamMine)
	a.bothStay(teamMine)
	a.known("x")
	a.offline()
	a.saveByRename("x", teamAgain)
	a.online()
	a.bothStay(teamAgain)
}

// The Mac sleeps, and nothing arrives. A teammate changes a file that nobody read here and
// sets the old date again. The Mac wakes without a link, and only then the app notices. The
// last answer of the server counts, not the notice: both versions stay. And a file that
// this Mac sent after that answer is its own version: no second file.
func TestSaveAfterASleep(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	for _, how := range []string{"by rename", "in place"} {
		for engine, direct := range map[string]bool{"fuse": false, "direct": true} {
			for _, changed := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, %s, a teammate changed the file %v", how, engine, changed), func(t *testing.T) {
					fixConflictClock(t)
					a := startStoppableApp(t, direct)
					a.follows()
					a.onServer("/x", teamOld)
					a.known("x")
					a.store.NoteHeard(time.Now()) // the last answer
					time.Sleep(20 * time.Millisecond)
					versions := [][]byte{teamMine}
					if changed {
						a.link(false) // the lid closes, and the app notices nothing
						a.keepsTheDate("x", theirs)
						versions = append(versions, theirs)
					} else {
						a.saveByRename("x", teamAgain)
						a.bothStay(teamAgain)
						a.known("x")
						a.link(false)
					}
					time.Sleep(20 * time.Millisecond)
					pin.SetOffline(true) // the lid opens
					waysToSave[how](a, teamMine, func() {})
					a.online()
					a.bothStay(versions...)
				})
			}
		}
	}
}

// The same change at the last moment of a large save: after the app compared the file on
// the server, and before the save takes its name.
func TestTeammateKeepsTheDateAtTheEndOfALargeSave(t *testing.T) {
	old, body, theirs := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1), patternedPayload(3<<20, 8)
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.mov", old)
		fh := a.emptied("x.mov")
		a.put(fh, 0, body)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		came, _ := a.atStep("x.mov", "dated", func() {
			if a.cl == nil { // the link is there
				overwrite(t, filepath.Join(a.nas, "x.mov"), theirs, true)
				return
			}
			a.keepsTheDate("x.mov", theirs)
		})
		a.serverHasBoth("x.mov", theirs, body)
		if !came.Load() {
			t.Fatal("the step never came")
		}
	})
}

// What this Mac itself does to a file on the server moves the change time of the file. The
// link goes before the next answer of the feed, and the user saves the file without a link:
// nobody else changed anything, so there is one file.
func TestOwnChangesBeforeTheLinkGoes(t *testing.T) {
	for what, do := range map[string]func(a *offlineApp){
		"rights": func(a *offlineApp) { a.chmod("x", 0o600) },
		"a date": func(a *offlineApp) {
			h, at := a.srv.Handler(), time.Now().Add(-time.Hour).Truncate(time.Second)
			if err := h.Change(&juiceFS{handler: h}).Chtimes("x", at, at); err != nil {
				a.t.Fatal(err)
			}
		},
		"a new name": func(a *offlineApp) {
			if !a.c.rename("/x", "/w") || !a.c.rename("/w", "/x") {
				a.t.Fatal(a.c.log)
			}
		},
		"a write in place": func(a *offlineApp) {
			st, fh := a.c.lookup("/x")
			if st != stOK || a.c.writeOnceAt(fh, 3, []byte("in place")) != stOK || a.c.commit(fh) != stOK {
				a.t.Fatal(a.c.log)
			}
			untilTrue(a.t, "the write is on the server", func() bool {
				a.send()
				_, read := a.server()
				return a.waiting() == 0 && bytes.Contains(read("x"), []byte("in place"))
			})
		},
		"a save, and the app quits and starts": func(a *offlineApp) {
			a.saveByRename("x", teamAgain)
			a.bothStay(teamAgain)
			a.known("x")
			a.store.SaveHeard()
			a.offline()
			a.startsWithoutALink(false)
		},
	} {
		for _, how := range []string{"by rename", "in place"} {
			for engine, direct := range map[string]bool{"fuse": false, "direct": true} {
				t.Run(what+", then a save "+how+", "+engine, func(t *testing.T) {
					fixConflictClock(t)
					a := startStoppableApp(t, direct)
					a.follows()
					a.onServer("/x", teamOld)
					a.known("x")
					a.store.NoteHeard(time.Now()) // the last answer
					time.Sleep(20 * time.Millisecond)
					do(a)
					a.known("x")
					time.Sleep(20 * time.Millisecond)
					a.offline()
					waysToSave[how](a, teamMine, func() {})
					a.online()
					a.bothStay(teamMine)
				})
			}
		}
	}
}
