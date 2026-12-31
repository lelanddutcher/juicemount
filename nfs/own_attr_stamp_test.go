package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Tests for verifying the server file before recording an own attribute change
// (chmod, date change, or settled offline chmod) and preserving restart bounds
// when following a live server feed.

// anchorTestServerTime mirrors production RedisClient.Start() -> syncServerTime()
// at zero offset for local-clock test harnesses that call a.follows() without
// running a live Redis connection.
func anchorTestServerTime(a *offlineApp) {
	now := time.Now()
	a.store.NoteServerTime(now, now, now)
}

func attrStampModes(t *testing.T, run func(t *testing.T, a *offlineApp, mode string)) {
	for _, mode := range []string{"no-feed", "feed-not-whole", "feed-live", "feed-late"} {
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				switch mode {
				case "feed-not-whole":
					a.follows()
					anchorTestServerTime(a)
				case "feed-live":
					a.follows()
					anchorTestServerTime(a)
					a.store.NoteHeard(time.Now())
				case "feed-late":
					a.follows()
					anchorTestServerTime(a)
					a.store.NoteHeard(time.Now().Add(-11 * time.Second))
				}
				run(t, a, mode)
			})
		})
	}
}

func followedAttrModes(t *testing.T, run func(t *testing.T, a *offlineApp, mode string)) {
	for _, mode := range []string{"feed-not-whole", "feed-live", "feed-late"} {
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				switch mode {
				case "feed-not-whole":
					a.follows()
					anchorTestServerTime(a)
				case "feed-live":
					a.follows()
					anchorTestServerTime(a)
					a.store.NoteHeard(time.Now())
				case "feed-late":
					a.follows()
					anchorTestServerTime(a)
					a.store.NoteHeard(time.Now().Add(-11 * time.Second))
				}
				run(t, a, mode)
			})
		})
	}
}

func clearOwnNamesForRestart() {
	ownNames.mu.Lock()
	ownNames.until = nil
	ownNames.mu.Unlock()
}

// orderlyRestartForAttrTest persists the feed heard state (as RedisClient.Stop does
// on shutdown), restarts the app, and clears in-memory ownNames to model a fresh process.
func orderlyRestartForAttrTest(a *offlineApp) {
	a.t.Helper()
	a.store.SaveHeard()
	a.restart()
	clearOwnNamesForRestart()
}

func saveOverHeldOpenFile(a *offlineApp, body []byte) {
	a.t.Helper()
	a.uploads(false)
	a.ok("save tmp", a.c.save("/x.tmp", body))
	a.hides("x")
	a.ok("rename save over x", a.c.rename("/x.tmp", "/x"))
	a.noHold()
	a.closesOld()
	a.uploadsAll()
}

func saveOfflineByRename(a *offlineApp, body []byte) {
	a.t.Helper()
	a.offline()
	a.saveByRename("x", body)
	a.online()
	untilTrue(a.t, "uploads finish", func() bool { a.send(); return a.waiting() == 0 })
}

// A teammate edits x in place (same length, same date); this Mac then chmods x
// without having heard of the edit, goes offline, and saves x by rename.
// The teammate's bytes must be kept beside the save.
func TestOwnChmodDoesNotHideTeammateEditOnOfflineSave(t *testing.T) {
	followedAttrModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.onServer("/x", stayOld)
		a.known("x")
		peer := patternedPayload(len(stayOld), 53)
		peerEditInPlace(t, a, "x", peer, true)
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		saveOfflineByRename(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// A teammate edits x in place (same length, new date); this Mac then sets the
// date of x without having heard of the edit, goes offline, and saves x by rename.
// The teammate's bytes must be kept beside the save.
func TestOwnDateDoesNotHideTeammateEditOnOfflineSave(t *testing.T) {
	followedAttrModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.onServer("/x", stayOld)
		a.known("x")
		peer := patternedPayload(len(stayOld), 54)
		peerEditInPlace(t, a, "x", peer, false)
		a.setDate("x", time.Now().Add(-time.Hour).Truncate(time.Second))
		time.Sleep(30 * time.Millisecond)
		saveOfflineByRename(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// One Mac alone: own chmod followed by an offline save by rename must replace x
// cleanly with no conflict copy.
func TestOwnChmodAloneOnOfflineSaveHasNoFalseConflict(t *testing.T) {
	attrStampModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.onServer("/x", stayOld)
		a.known("x")
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		saveOfflineByRename(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// One Mac alone: own date change followed by an offline save by rename must
// replace x cleanly with no conflict copy.
func TestOwnDateAloneOnOfflineSaveHasNoFalseConflict(t *testing.T) {
	attrStampModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.onServer("/x", stayOld)
		a.known("x")
		a.setDate("x", time.Now().Add(-time.Hour).Truncate(time.Second))
		time.Sleep(30 * time.Millisecond)
		saveOfflineByRename(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// A teammate edits x in place (same length, same date); this Mac then chmods x
// and saves over the open x. The teammate's edit must stay in all feed states.
func TestOwnChmodDoesNotHideTeammateEditOverOpenFile(t *testing.T) {
	attrStampModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.openOld("x")
		peer := patternedPayload(len(stayOld), 41)
		peerEditInPlace(t, a, "x", peer, true)
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		saveOverHeldOpenFile(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// A teammate edits x in place (same length, new date); this Mac then sets the
// date of x and saves over the open x. The teammate's edit must stay in all feed states.
func TestOwnDateDoesNotHideTeammateEditOverOpenFile(t *testing.T) {
	attrStampModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.openOld("x")
		peer := patternedPayload(len(stayOld), 42)
		peerEditInPlace(t, a, "x", peer, false)
		a.setDate("x", time.Now().Add(-time.Hour).Truncate(time.Second))
		time.Sleep(30 * time.Millisecond)
		saveOverHeldOpenFile(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// A teammate edits x while the link is gone and this Mac queues an offline chmod.
// When the link returns and the drainer settles the chmod, it must not stamp x as
// known, so a subsequent save over the open x keeps the teammate's edit.
func TestSettledOfflineChmodDoesNotHideTeammateEdit(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.offline()
		peer := patternedPayload(len(stayOld), 43)
		if a.cl == nil {
			a.behindTheLink(func() error { peerEditInPlace(t, a, "x", peer, true); return nil })
		} else {
			peerEditInPlace(t, a, "x", peer, true)
		}
		a.setMode("x", 0o600)
		if n := a.store.CountWaitingAttrs(); n != 1 {
			t.Fatalf("waiting attrs: %d, want 1", n)
		}
		a.online()
		untilTrue(t, "offline chmod settles on server", func() bool {
			a.drainer.wakeNonBlocking()
			return a.store.CountWaitingAttrs() == 0
		})
		time.Sleep(30 * time.Millisecond)
		saveOverHeldOpenFile(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// One Mac alone: an offline chmod settles on the server once the link returns,
// and a subsequent save over the open x replaces it cleanly with no conflict copy.
func TestSettledOfflineChmodAloneHasNoFalseConflict(t *testing.T) {
	attrStampModes(t, func(t *testing.T, a *offlineApp, _ string) {
		a.openOld("x")
		time.Sleep(20 * time.Millisecond)
		a.offline()
		a.setMode("x", 0o600)
		if n := a.store.CountWaitingAttrs(); n != 1 {
			t.Fatalf("waiting attrs: %d, want 1", n)
		}
		a.online()
		untilTrue(t, "offline chmod settles on server", func() bool {
			a.drainer.wakeNonBlocking()
			return a.store.CountWaitingAttrs() == 0
		})
		time.Sleep(30 * time.Millisecond)
		saveOverHeldOpenFile(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// If the file at rel is replaced before or between the pre-change check and
// dateOnServer opening it (so listed is false), setServerDate must not stamp the
// mirror row's inode in ownNames or HeardUntil.
func TestSetServerDateDoesNotStampUnlistedRow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		swapAfterLstat bool
	}{
		{name: "replaced before call", swapAfterLstat: false},
		{name: "replaced after pre-change check", swapAfterLstat: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.follows()
			a.store.NoteHeard(time.Now().Add(-11 * time.Second))
			a.onServer("/x", stayOld)
			a.known("x")
			row := a.store.LookupByPath("x")
			if row == nil {
				t.Fatal("missing mirror row for x")
			}
			h := a.srv.Handler()
			oldIno := h.numberOnServer(row)

			otherPath := filepath.Join(a.nas, "other")
			if err := os.WriteFile(otherPath, stayTheirs, 0o644); err != nil {
				t.Fatal(err)
			}
			otherInfo, err := os.Stat(otherPath)
			if err != nil {
				t.Fatal(err)
			}
			otherIno := statInode(otherInfo)
			if otherIno == oldIno {
				t.Fatalf("expected distinct inodes, both are %d", oldIno)
			}

			swapped := false
			if tc.swapAfterLstat {
				// Swap x to other right after asKnown's lstat observes oldIno so known==true
				// while dateOnServer opens otherIno (listed==false).
				origLstat := kernelLstat
				t.Cleanup(func() { kernelLstat = origLstat })
				kernelLstat = func(p string, st *unix.Stat_t) error {
					err := origLstat(p, st)
					if err == nil && !swapped && filepath.Base(p) == "x" {
						swapped = true
						if rerr := os.Rename(otherPath, p); rerr != nil {
							t.Errorf("swap x: %v", rerr)
						}
					}
					return err
				}
			} else {
				if err := os.Rename(otherPath, filepath.Join(a.nas, "x")); err != nil {
					t.Fatal(err)
				}
				swapped = true
			}

			clearOwnNamesForRestart()
			heardBefore := a.store.HeardUntil(oldIno, time.Now().Add(time.Hour))
			targetDate := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
			op := &namespaceOperation{}
			if err := h.setServerDate(op, "x", targetDate, otherIno); err != nil {
				t.Fatalf("setServerDate: %v", err)
			}
			if !swapped {
				t.Fatal("expected pre-change lstat hook to fire")
			}
			if got := ownNames.of(oldIno); got != 0 {
				t.Errorf("unlisted setServerDate stamped ownNames for old inode %d: got %d, want 0", oldIno, got)
			}
			if got := a.store.HeardUntil(oldIno, time.Now().Add(time.Hour)); got.After(heardBefore) {
				t.Errorf("unlisted setServerDate advanced HeardUntil for old inode %d: got %v, before %v", oldIno, got, heardBefore)
			}
		})
	}
}

// One Mac alone: its feed is late, it chmods x, and the app restarts cleanly.
// Before the new run completes a SCAN, a save over the open x must not create a
// false conflict copy.
func TestLateFeedChmodThenRestartThenSaveHasNoFalseConflict(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.follows()
		anchorTestServerTime(a)
		a.store.NoteHeard(time.Now().Add(-11 * time.Second))
		a.openOld("x")
		time.Sleep(20 * time.Millisecond)
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		orderlyRestartForAttrTest(a)
		a.follows()
		anchorTestServerTime(a)
		if st, _ := a.c.lookup("/x"); st != stOK {
			t.Fatal(st)
		}
		saveOverHeldOpenFile(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// One Mac alone: its feed is late, it sets the date of x, and the app restarts
// cleanly. Before the new run completes a SCAN, a save over the open x must not
// create a false conflict copy.
func TestLateFeedDateThenRestartThenSaveHasNoFalseConflict(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.follows()
		anchorTestServerTime(a)
		a.store.NoteHeard(time.Now().Add(-11 * time.Second))
		a.openOld("x")
		time.Sleep(20 * time.Millisecond)
		a.setDate("x", time.Now().Add(-time.Hour).Truncate(time.Second))
		time.Sleep(30 * time.Millisecond)
		orderlyRestartForAttrTest(a)
		a.follows()
		anchorTestServerTime(a)
		if st, _ := a.c.lookup("/x"); st != stOK {
			t.Fatal(st)
		}
		saveOverHeldOpenFile(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// Control for restart persistence: if a teammate edited x before this Mac's chmod
// while the feed was late, restarting must still keep the teammate's edit.
func TestLateFeedTeammateEditThenChmodThenRestartKeepsEdit(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.follows()
		anchorTestServerTime(a)
		a.store.NoteHeard(time.Now().Add(-11 * time.Second))
		a.openOld("x")
		peer := patternedPayload(len(stayOld), 46)
		peerEditInPlace(t, a, "x", peer, true)
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		orderlyRestartForAttrTest(a)
		a.follows()
		anchorTestServerTime(a)
		if st, _ := a.c.lookup("/x"); st != stOK {
			t.Fatal(st)
		}
		saveOverHeldOpenFile(a, stayNew)
		assertServerHasBytes(t, a, peer)
	})
}

// A teammate edits x in place (same length, same date) while the app is stopped.
// On restart, when the store follows a server feed that has not yet finished its
// first SCAN, rows loaded from SQLite must be bounded by the previous run's
// persisted HeardUntil (not time.Now()), so a save over the open x keeps the
// teammate's edit.
func TestTeammateEditWhileDownWithFollowedFeedKeptBeforeFirstScan(t *testing.T) {
	a := startStoppableApp(t, true) // direct engine lets us backdate ctime to before restart
	a.follows()
	anchorTestServerTime(a)
	a.store.NoteHeard(time.Now())
	a.openOld("x")
	time.Sleep(50 * time.Millisecond)
	downAt := time.Now()
	orderlyRestartForAttrTest(a)

	peer := patternedPayload(len(stayOld), 45)
	peerEditInPlace(t, a, "x", peer, true)
	a.cl.mu.Lock()
	ino, ok := a.cl.resolveInoLocked("x")
	if !ok {
		a.cl.mu.Unlock()
		t.Fatal("resolve x failed")
	}
	st := a.cl.attrs[ino]
	st.Ctime = downAt.UnixNano()
	a.cl.attrs[ino] = st
	a.cl.mu.Unlock()

	a.follows() // feed not whole yet
	anchorTestServerTime(a)
	if status, _ := a.c.lookup("/x"); status != stOK {
		t.Fatal(status)
	}
	saveOverHeldOpenFile(a, stayNew)
	assertServerHasBytes(t, a, peer)

	// Sanity-check that the save's own bytes also survived on the server.
	names, read := a.server()
	foundSave := false
	for _, n := range names {
		if !drainStageName.MatchString(n) && bytes.Equal(read(n), stayNew) {
			foundSave = true
			break
		}
	}
	if !foundSave {
		t.Errorf("our save (%d bytes) missing from server; names=%q", len(stayNew), names)
	}
}

func runPeerWriteInPlaceAttrOfflineSave(t *testing.T, keepDate, doChmod, doTouch bool) {
	t.Helper()
	patch := []byte("in place")
	for _, mode := range []string{"feed-not-whole", "feed-late"} {
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.follows()
				if mode == "feed-late" {
					a.store.NoteHeard(time.Now().Add(-11 * time.Second))
				}
				a.onServer("/x", stayOld)
				a.known("x")
				peer := patternedPayload(len(stayOld), 73)
				peerEditInPlace(t, a, "x", peer, keepDate)

				st, fh := a.c.lookup("/x")
				if st != stOK || a.c.writeOnceAt(fh, 3, patch) != stOK || a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				var merged []byte
				untilTrue(t, "in-place write on server", func() bool {
					a.send()
					_, read := a.server()
					merged = read("x")
					return a.waiting() == 0 && bytes.Contains(merged, patch)
				})
				merged = bytes.Clone(merged)

				time.Sleep(20 * time.Millisecond)
				if doChmod {
					a.chmod("x", 0o600)
				}
				if doTouch {
					h, at := a.srv.Handler(), time.Now().Add(-time.Hour).Truncate(time.Second)
					if err := h.Change(&juiceFS{handler: h}).Chtimes("x", at, at); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(30 * time.Millisecond)

				a.offline()
				a.saveByRename("x", stayNew)
				a.online()
				untilTrue(t, "uploads finish", func() bool { a.send(); return a.waiting() == 0 })

				names, read := a.server()
				for _, n := range names {
					if bytes.Equal(read(n), peer) || bytes.Equal(read(n), merged) {
						return
					}
				}
				t.Errorf("LOST: teammate's bytes are nowhere on the server: x=%d names=%q", len(read("x")), names)
			})
		})
	}
}

func TestPeerEditThenWriteInPlaceThenOfflineSaveControl(t *testing.T) {
	runPeerWriteInPlaceAttrOfflineSave(t, false, false, false)
}

func TestPeerEditThenWriteInPlaceThenChmodThenOfflineSave(t *testing.T) {
	runPeerWriteInPlaceAttrOfflineSave(t, false, true, false)
}

func TestPeerEditThenWriteInPlaceThenDateThenOfflineSave(t *testing.T) {
	runPeerWriteInPlaceAttrOfflineSave(t, false, false, true)
}

func TestPeerSameDateEditThenWriteInPlaceThenChmodThenOfflineSave(t *testing.T) {
	runPeerWriteInPlaceAttrOfflineSave(t, true, true, false)
}

func TestPeerSameDateEditThenWriteInPlaceThenOfflineSaveControl(t *testing.T) {
	runPeerWriteInPlaceAttrOfflineSave(t, true, false, false)
}
