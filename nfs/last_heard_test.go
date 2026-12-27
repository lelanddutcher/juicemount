//go:build linux || darwin

package nfs

import (
	"bytes"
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
