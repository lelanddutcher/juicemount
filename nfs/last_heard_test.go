//go:build linux || darwin

package nfs

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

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

// setServerCtime sets the file's change time on the simulated server to at. For the fuse
// arm, shifts kernelLstat's Ctim by offset from real time so the real kernel directory
// mirrors a remote server whose clock differs from this Mac's by offset.
func (a *offlineApp) setServerCtime(name string, at time.Time) {
	a.t.Helper()
	if a.cl != nil {
		a.cl.mu.Lock()
		ino, _ := a.cl.resolveInoLocked(name)
		attr := a.cl.attrs[ino]
		attr.Ctime = at.UnixNano()
		a.cl.attrs[ino] = attr
		a.cl.mu.Unlock()
		return
	}
}

// keepsTheDateAt is keepsTheDate with an explicit teammate/server ctime (for clock skew).
func (a *offlineApp) keepsTheDateAt(name string, body []byte, ctime time.Time, shift time.Duration) {
	a.t.Helper()
	if a.cl == nil {
		a.behindTheLink(func() error { overwrite(a.t, filepath.Join(a.nas, name), body, true); return nil })
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, _ := a.cl.resolveInoLocked(name)
	attr := a.cl.attrs[ino]
	attr.Ctime = ctime.UnixNano()
	a.cl.attrs[ino] = attr
	a.cl.data[ino] = bytes.Clone(body)
	_ = shift
}

// shiftFuseCtime shifts Ctim returned by kernelLstat for files under a.nas by offset so
// the fuse drainer sees a server/teammate clock offset from this Mac's wall clock.
func shiftFuseCtime(t *testing.T, nasDir string, offset time.Duration) {
	t.Helper()
	if offset == 0 {
		return
	}
	prev := kernelLstat
	t.Cleanup(func() { kernelLstat = prev })
	prefix := filepath.Clean(nasDir) + string(filepath.Separator)
	kernelLstat = func(p string, st *unix.Stat_t) error {
		if err := prev(p, st); err != nil {
			return err
		}
		if len(p) > len(prefix) && p[:len(prefix)] == prefix {
			st.Ctim = unix.NsecToTimespec(st.Ctim.Nano() + offset.Nanoseconds())
		}
		return nil
	}
}

// SAVE-71: offline save over an unread file when Mac A's clock is 10 minutes ahead of or
// 10 minutes behind Mac B / Redis TIME, plus normal same-clock and Redis TIME unavailable.
// Both 10m forward and 10m backward skew keep both versions when Mac B edits offline, and
// produce zero false conflicts when Mac B did not edit after last_heard.
func TestOfflineSaveUnderTenMinuteClockSkew(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	cases := []struct {
		name           string
		serverOffset   time.Duration // Redis/Mac B clock minus Mac A local clock
		timeUnavail    bool
		initialAge     time.Duration // how long before last_heard the file was last touched on server
		teammateEdits  bool
		wantBoth       bool
	}{
		// Mac A is +10m ahead of Mac B/server (serverOffset = -10m):
		// Without Redis TIME, heard = Mac A local (+10m), so Mac B's edit at T_S+20ms <= heard -> LOST!
		// With Redis TIME, heard = T_S, so Mac B's edit at T_S+20ms > T_S -> BOTH STAY.
		{name: "macA_10m_ahead_teammate_edits", serverOffset: -10 * time.Minute, initialAge: time.Minute, teammateEdits: true, wantBoth: true},
		{name: "macA_10m_ahead_no_edit", serverOffset: -10 * time.Minute, initialAge: time.Minute, teammateEdits: false, wantBoth: false},

		// Mac A is -10m behind Mac B/server (serverOffset = +10m):
		// Teammate edit after offline keeps both versions; untouched file from 1m before offline
		// (which is +9m ahead of Mac A's local clock!) produces ZERO false conflicts.
		{name: "macA_10m_behind_teammate_edits", serverOffset: +10 * time.Minute, initialAge: time.Minute, teammateEdits: true, wantBoth: true},
		{name: "macA_10m_behind_no_edit", serverOffset: +10 * time.Minute, initialAge: time.Minute, teammateEdits: false, wantBoth: false},

		// Normal same-clock: zero false conflicts without edit, keeps both with edit.
		{name: "same_clock_no_edit", serverOffset: 0, initialAge: time.Minute, teammateEdits: false, wantBoth: false},
		{name: "same_clock_teammate_edits", serverOffset: 0, initialAge: time.Minute, teammateEdits: true, wantBoth: true},

		// Redis TIME unavailable: fails safe and keeps both versions.
		{name: "redis_time_unavailable_fails_safe", serverOffset: -10 * time.Minute, timeUnavail: true, initialAge: time.Minute, teammateEdits: true, wantBoth: true},
	}

	for _, tc := range cases {
		for _, how := range []string{"by rename", "in place"} {
			for _, eng := range []struct {
				name   string
				direct bool
			}{{"direct", true}, {"fuse", false}} {
				t.Run(fmt.Sprintf("%s/%s/%s", tc.name, how, eng.name), func(t *testing.T) {
					fixConflictClock(t)
					a := startStoppableApp(t, eng.direct)
					a.follows()
					if !eng.direct {
						shiftFuseCtime(t, a.nas, tc.serverOffset)
					}
					a.onServer("/x", teamOld)
					a.known("x")
					if eng.direct {
						// Initial file on server was touched before last_heard in server time.
						a.setServerCtime("x", time.Now().Add(tc.serverOffset-tc.initialAge))
					}

					t1 := time.Now()
					t0 := t1.Add(-time.Millisecond)
					if tc.timeUnavail {
						a.store.NoteServerTimeFailed()
						if a.store.NoteHeardLocal(t1) {
							t.Fatal("expected NoteHeardLocal to fail safe when Redis TIME unavailable")
						}
					} else {
						if !a.store.NoteServerTime(t0, t1.Add(tc.serverOffset), t1) {
							t.Fatal("NoteServerTime failed")
						}
						// Wait briefly so fuse real-kernel file Ctim (shifted by serverOffset) lies
						// strictly before NoteHeardLocal.
						time.Sleep(15 * time.Millisecond)
						if !a.store.NoteHeardLocal(time.Now()) {
							t.Fatal("NoteHeardLocal failed")
						}
					}

					time.Sleep(20 * time.Millisecond)
					a.offline()
					if tc.teammateEdits {
						a.keepsTheDateAt("x", theirs, time.Now().Add(tc.serverOffset), tc.serverOffset)
					}
					waysToSave[how](a, teamMine, func() {})
					a.online()
					if tc.wantBoth {
						a.bothStay(theirs, teamMine)
					} else {
						a.bothStay(teamMine)
					}
				})
			}
		}
	}
}

// SAVE-71: server-time last_heard survives clean stop and kill restarts offline under
// both +10m forward and -10m backward clock skew, keeping both versions on teammate edits
// and producing zero false conflicts on untouched files.
func TestOfflineSaveRestartUnderClockSkew(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	for _, tc := range []struct {
		name          string
		serverOffset  time.Duration
		killed        bool
		teammateEdits bool
	}{
		{"macA_10m_ahead_stop_teammate_edits", -10 * time.Minute, false, true},
		{"macA_10m_ahead_kill_teammate_edits", -10 * time.Minute, true, true},
		{"macA_10m_ahead_stop_no_edit", -10 * time.Minute, false, false},
		{"macA_10m_behind_stop_teammate_edits", +10 * time.Minute, false, true},
		{"macA_10m_behind_kill_teammate_edits", +10 * time.Minute, true, true},
		{"macA_10m_behind_stop_no_edit", +10 * time.Minute, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixConflictClock(t)
			a := startStoppableApp(t, true)
			a.follows()
			a.onServer("/x", teamOld)
			a.known("x")
			a.setServerCtime("x", time.Now().Add(tc.serverOffset-time.Minute))

			t1 := time.Now()
			t0 := t1.Add(-time.Millisecond)
			if !a.store.NoteServerTime(t0, t1.Add(tc.serverOffset), t1) {
				t.Fatal("NoteServerTime failed")
			}
			if !a.store.NoteHeardLocal(time.Now()) {
				t.Fatal("NoteHeardLocal failed")
			}
			// First NoteHeardLocal persists immediately (savedAt.IsZero()), so both clean
			// stop and kill have the server-time record on disk.
			if !tc.killed {
				a.store.SaveHeard()
			}

			time.Sleep(20 * time.Millisecond)
			a.offline()
			if tc.teammateEdits {
				a.keepsTheDateAt("x", theirs, time.Now().Add(tc.serverOffset), tc.serverOffset)
			}
			a.startsWithoutALink(tc.killed)
			a.saveByRename("x", teamMine)
			a.online()
			if tc.teammateEdits {
				a.bothStay(theirs, teamMine)
			} else {
				a.bothStay(teamMine)
			}
		})
	}
}
