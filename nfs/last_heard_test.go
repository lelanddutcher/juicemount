//go:build linux || darwin

package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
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
func (a *offlineApp) follows() *metadata.RedisClient {
	a.t.Helper()
	rc, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", a.store)
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(rc.Stop)
	return rc
}

// attachLiveRedisFileAt attaches rc to the handler and routes redisFileAt to
// live unix.Lstat on a.nas (bypassing any FUSE kernel attr cache) so FUSE tests
// can exercise showServersFile's real Redis FileAt path.
func attachLiveRedisFileAt(t *testing.T, a *offlineApp, rc *metadata.RedisClient) {
	t.Helper()
	a.srv.Handler().SetRedisClient(rc)
	prev := redisFileAt
	redisFileAt = func(_ *metadata.RedisClient, _ context.Context, _ uint64, name string, _ uint64) (metadata.FileNow, error) {
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(a.nas, name), &st); err != nil {
			if errors.Is(err, syscall.ENOENT) {
				return metadata.FileNow{}, os.ErrNotExist
			}
			return metadata.FileNow{}, err
		}
		return metadata.FileNow{
			Inode:   uint64(st.Ino), //nolint:unconvert // int types differ on Darwin
			Size:    st.Size,
			MtimeNs: st.Mtim.Nano(),
			CtimeNs: st.Ctim.Nano(),
			Nlink:   uint64(st.Nlink), //nolint:unconvert // int types differ on Darwin
			Owner:   st.Uid,
			Mode:    uint32(st.Mode & 0o7777), //nolint:unconvert // int types differ on Darwin
		}, nil
	}
	t.Cleanup(func() {
		a.stop()
		a.srv.Handler().SetRedisClient(nil)
		redisFileAt = prev
	})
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
// Stops a before restoring kernelLstat so background drainer goroutines never race cleanup.
func shiftFuseCtime(t *testing.T, a *offlineApp, offset time.Duration) {
	t.Helper()
	if offset == 0 {
		return
	}
	prev := kernelLstat
	t.Cleanup(func() {
		a.stop()
		kernelLstat = prev
	})
	prefix := filepath.Clean(a.nas) + string(filepath.Separator)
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

func clearOwnNamesForTest(t *testing.T) {
	t.Helper()
	ownNames.mu.Lock()
	ownNames.until = nil
	ownNames.mu.Unlock()
	t.Cleanup(func() {
		ownNames.mu.Lock()
		ownNames.until = nil
		ownNames.mu.Unlock()
	})
}

// SAVE-71: offline save over an unread file when Mac A's clock is 10 minutes ahead of or
// 10 minutes behind Mac B / Redis TIME, plus normal same-clock and Redis TIME unavailable.
// Both 10m forward and 10m backward skew keep both versions when Mac B edits offline, and
// produce zero false conflicts when Mac B did not edit after last_heard.
func TestOfflineSaveUnderTenMinuteClockSkew(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 11)
	cases := []struct {
		name          string
		serverOffset  time.Duration // Redis/Mac B clock minus Mac A local clock
		timeUnavail   bool
		initialAge    time.Duration // how long before last_heard the file was last touched on server
		teammateEdits bool
		wantBoth      bool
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
					clearOwnNamesForTest(t)
					fixConflictClock(t)
					a := startStoppableApp(t, eng.direct)
					a.follows()
					if !eng.direct {
						shiftFuseCtime(t, a, tc.serverOffset)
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
			clearOwnNamesForTest(t)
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

// SAVE-91 failing-first reproduction: a teammate replaces a file right after this
// SAVE-91: a teammate saves a new version of a file after this Mac's last 3s
// feed ping; this Mac refreshes that single file's mirror row from a live
// non-FUSE-cached server source (direct MetaEngine or FUSE+live Redis FileAt)
// and the link drops before the next feed ping. An offline save over it must
// NOT create a false conflict copy — while a teammate's subsequent change
// (keeping size & mtime) MUST still create one.
func TestOfflineSaveRightAfterReadingTeammatesFile(t *testing.T) {
	teammateV2 := patternedPayload(len(teamOld)+17, 23)
	teammateV3 := patternedPayload(len(teammateV2), 29)
	for _, how := range []string{"by rename", "in place"} {
		for _, mode := range []string{"direct_show", "direct_adopt", "fuse_redis_show"} {
			direct := mode != "fuse_redis_show"
			for _, changedAfter := range []bool{false, true} {
				name := fmt.Sprintf("%s, %s, changed_after=%v", how, mode, changedAfter)
				t.Run(name, func(t *testing.T) {
					fixConflictClock(t)
					a := startStoppableApp(t, direct)
					rc := a.follows()
					if !direct {
						attachLiveRedisFileAt(t, a, rc)
					}
					a.onServer("/x", teamOld)
					a.known("x")
					a.store.NoteHeard(time.Now()) // last feed ping BEFORE teammate's save
					time.Sleep(25 * time.Millisecond)

					// Teammate replaces /x on the server while this Mac's mirror still holds teamOld.
					a.teammate("x", teammateV2)
					time.Sleep(15 * time.Millisecond)

					// This Mac refreshes /x from a live server source without waiting for the next 3s feed ping.
					switch mode {
					case "direct_adopt":
						oldRow := a.store.LookupByPath("x")
						if oldRow == nil {
							t.Fatal("missing old row for x")
						}
						attr, asked, ok := a.srv.Handler().replacementOf(oldRow, "x", syscall.ESTALE, time.Second)
						if !ok || asked.IsZero() {
							t.Fatalf("direct replacementOf = (%+v, %v, %v); want fresh ok with non-zero asked", attr, asked, ok)
						}
						if err := a.srv.Handler().adoptReplacement(oldRow, "x", attr, asked); err != nil {
							t.Fatalf("adoptReplacement: %v", err)
						}
					default:
						if err := a.srv.Handler().showServersFile(a.drainer, a.drainer.nsRoute(), "x", a.drainer.backendPath("x")); err != nil {
							t.Fatalf("showServersFile: %v", err)
						}
					}
					if row := a.store.LookupByPath("x"); row == nil || row.Size != int64(len(teammateV2)) {
						t.Fatalf("mirror row not refreshed to teammateV2: %+v", row)
					}
					// Read teammateV2 through NFS so this Mac's opened/used version matches the
					// refreshed file (PR #314 SAVE-38 keeps both versions when saving over an
					// unread teammate replacement of a file this Mac previously saved/opened).
					if _, gotBody, err := a.c.read("/x"); err != nil || !bytes.Equal(gotBody, teammateV2) {
						t.Fatalf("read refreshed /x: err=%v len=%d want=%d", err, len(gotBody), len(teammateV2))
					}
					time.Sleep(25 * time.Millisecond)

					if changedAfter {
						// Teammate modifies /x AGAIN after our refresh, keeping size & mtime.
						a.keepsTheDate("x", teammateV3)
					}

					a.offline()
					waysToSave[how](a, teamMine, func() {})
					a.online()
					if changedAfter {
						a.bothStay(teammateV3, teamMine)
					} else {
						a.bothStay(teamMine)
					}
				})
			}
		}
	}
}

// SAVE-91 (91-1): on *FUSEEngine, h.metaEngine() is non-nil (FUSEEngine implements
// MetaEngine) while h.metaRoute() is nil (lstat runs on the kernel FUSE mount).
// ToHandle MUST check h.metaRoute() (NOT h.metaEngine()) and MUST NEVER advance
// HeardUntil from a FUSE kernel-cached lstat.
func TestFUSEToHandleDoesNotAdvanceHeardUntil(t *testing.T) {
	a := startStoppableApp(t, false)
	a.follows()
	h := a.srv.Handler()
	if h.metaEngine() == nil {
		t.Fatal("precondition: expected FUSEEngine to satisfy MetaEngine")
	}
	if h.metaRoute() != nil {
		t.Fatal("precondition: expected FUSEEngine metaRoute() == nil")
	}

	oldHeard := time.Now().Add(-5 * time.Second)
	a.store.NoteHeard(oldHeard)

	teammateV2 := patternedPayload(len(teamOld)+13, 41)
	a.teammate("x", teammateV2)
	if a.store.LookupByPath("x") != nil {
		t.Fatal("precondition: mirror should not have x yet")
	}

	jfs := &juiceFS{handler: h}
	if fh := h.ToHandle(jfs, []string{"x"}); len(fh) == 0 {
		t.Fatal("ToHandle(x) returned empty handle")
	}
	row := a.store.LookupByPath("x")
	if row == nil {
		t.Fatal("ToHandle(x) did not populate mirror row")
	}
	if got := a.store.HeardUntil(row.Inode, time.Now().Add(time.Hour)); !got.Equal(oldHeard) {
		t.Fatalf("FUSE ToHandle advanced HeardUntil(%d) to %v, want %v", row.Inode, got, oldHeard)
	}
}

// SAVE-91 (91-2): FUSE --attr-cache 10s can return stale V2 attributes on OpenRead
// (replacedNodeError) or FUSE lstat while a teammate has already modified the same
// inode in place to V3 keeping size & mtime (bumping ctime). Neither path may stamp
// NoteFileHeard, so an offline save MUST preserve BOTH V3 and this Mac's save with
// zero silent overwrite.
func TestFUSEOpenReadStaleAttrCacheDoesNotCauseSilentOverwrite(t *testing.T) {
	teammateV2 := patternedPayload(len(teamOld)+17, 51)
	teammateV3 := patternedPayload(len(teammateV2), 53)
	for _, how := range []string{"by rename", "in place"} {
		for _, fusePath := range []string{"open_read_replaced_node", "fuse_lstat"} {
			t.Run(how+", "+fusePath, func(t *testing.T) {
				fixConflictClock(t)
				a := startStoppableApp(t, false)
				a.follows()
				a.onServer("/x", teamOld)
				a.known("x")
				oldHeard := time.Now()
				a.store.NoteHeard(oldHeard)
				time.Sleep(25 * time.Millisecond)

				// 1. Teammate replaces /x with V2 (new inode v2Ino); FUSE kernel caches V2 attrs.
				a.teammate("x", teammateV2)
				fiV2, err := os.Lstat(filepath.Join(a.nas, "x"))
				if err != nil {
					t.Fatal(err)
				}
				v2Attr := EngineAttr{
					Ino:   statInode(fiV2),
					Mode:  fiV2.Mode(),
					Size:  fiV2.Size(),
					Mtime: fiV2.ModTime(),
				}
				time.Sleep(20 * time.Millisecond)

				// 2. Teammate edits v2Ino IN PLACE to V3 keeping size & mtime (bumping ctime).
				overwrite(t, filepath.Join(a.nas, "x"), teammateV3, true)
				var stV3 unix.Stat_t
				if err := unix.Lstat(filepath.Join(a.nas, "x"), &stV3); err != nil {
					t.Fatal(err)
				}
				v3Ctime := time.Unix(0, stV3.Ctim.Nano())
				time.Sleep(25 * time.Millisecond)

				// 3. FUSE OpenRead / replacementOf sees cached V2 (or kernel lstat) at time > v3Ctime.
				oldRow := a.store.LookupByPath("x")
				if oldRow == nil {
					t.Fatal("missing mirror row for x")
				}
				var cause error = syscall.ESTALE
				if fusePath == "open_read_replaced_node" {
					cause = &replacedNodeError{attr: v2Attr}
				}
				attr, asked, ok := a.srv.Handler().replacementOf(oldRow, "x", cause, time.Second)
				if !ok {
					t.Fatal("expected FUSE replacementOf to recognize new inode")
				}
				if !asked.IsZero() {
					t.Fatalf("FUSE replacementOf returned non-zero asked=%v (must be zero to prevent stale --attr-cache overwrite)", asked)
				}
				if err := a.srv.Handler().adoptReplacement(oldRow, "x", attr, asked); err != nil {
					t.Fatalf("adoptReplacement: %v", err)
				}
				if got := a.store.HeardUntil(v2Attr.Ino, time.Now().Add(time.Hour)); !got.Before(v3Ctime) {
					t.Fatalf("FUSE adoptReplacement advanced HeardUntil(%d)=%v >= v3Ctime=%v; would silently overwrite V3", v2Attr.Ino, got, v3Ctime)
				}

				// 4. Link drops; this Mac saves teamMine over x; reconnect must keep BOTH V3 and teamMine.
				a.offline()
				waysToSave[how](a, teamMine, func() {})
				a.online()
				a.bothStay(teammateV3, teamMine)
			})
		}
	}
}

// SAVE-91: on the direct engine, looking up a brand-new teammate file via ToHandle
// puts the server's answer into the mirror and notes the query time for that file.
func TestDirectToHandleSingleFileRefreshAdvancesHeardUntil(t *testing.T) {
	teammateV2 := patternedPayload(len(teamOld)+11, 31)
	teammateV3 := patternedPayload(len(teammateV2), 37)
	for _, changedAfter := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed_after=%v", changedAfter), func(t *testing.T) {
			fixConflictClock(t)
			a := startStoppableApp(t, true)
			a.follows()
			a.store.NoteHeard(time.Now())
			time.Sleep(25 * time.Millisecond)

			a.teammate("x", teammateV2)
			time.Sleep(15 * time.Millisecond)

			// Mirror has no row for "x" yet; ToHandle stats it on the direct engine and inserts it.
			if a.store.LookupByPath("x") != nil {
				t.Fatal("precondition: mirror should not have x yet")
			}
			jfs := &juiceFS{handler: a.srv.Handler()}
			if fh := a.srv.Handler().ToHandle(jfs, []string{"x"}); len(fh) == 0 {
				t.Fatal("ToHandle(x) returned empty handle")
			}
			if a.store.LookupByPath("x") == nil {
				t.Fatal("ToHandle(x) did not populate mirror row")
			}
			time.Sleep(25 * time.Millisecond)

			if changedAfter {
				a.keepsTheDate("x", teammateV3)
			}

			a.offline()
			a.saveByRename("x", teamMine)
			a.online()
			if changedAfter {
				a.bothStay(teammateV3, teamMine)
			} else {
				a.bothStay(teamMine)
			}
		})
	}
}

// SAVE-91 safety: when adoptReplacement refuses because a local mutation owns the
// row, HeardUntil must NOT advance.
func TestAdoptReplacementOwnedRowDoesNotAdvanceHeardUntil(t *testing.T) {
	a := startStoppableApp(t, false)
	a.follows()
	a.onServer("/x", teamOld)
	a.known("x")
	oldHeard := time.Now().Add(-5 * time.Second)
	a.store.NoteHeard(oldHeard)

	row := a.store.LookupByPath("x")
	if row == nil {
		t.Fatal("missing mirror row for x")
	}
	a.store.SetForegroundOwner(func(p string) bool { return p == "x" })
	defer a.store.SetForegroundOwner(nil)

	newAttr := EngineAttr{Ino: row.Inode + 100, Mode: 0o644, Size: 123, Mtime: time.Now()}
	if err := a.srv.Handler().adoptReplacement(row, "x", newAttr, time.Now()); err == nil {
		t.Fatal("expected adoptReplacement to refuse foreground-owned row")
	}
	if got := a.store.HeardUntil(newAttr.Ino, time.Now().Add(time.Hour)); !got.Equal(oldHeard) {
		t.Fatalf("owned adoptReplacement advanced HeardUntil to %v, want %v", got, oldHeard)
	}
}
