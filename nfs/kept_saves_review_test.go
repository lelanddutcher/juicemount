//go:build linux || darwin

package nfs

import (
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Two ways in which a kept save was lost (review of SAVE-83, F1 and F2).

// keptOnTheList: every failed save that the person sees, as "name=text", sorted.
func keptOnTheList(a *offlineApp) (out []string) {
	a.t.Helper()
	list, err := a.spool.FailedSaves()
	if err != nil {
		a.t.Fatal(err)
	}
	for _, f := range list {
		body, _ := os.ReadFile(f.file)
		out = append(out, f.Path+"="+string(body))
	}
	slices.Sort(out)
	return out
}

func savedByRename(name, body string) []moveStep {
	return []moveStep{stepSave(name+".tmp", []byte(body)), stepMove(name+".tmp", name)}
}

// The moved file goes on to a name at which an OLDER save is on the list of failed saves
// (set aside: it does not have the name, held_names.go). Then the file does not come.
func TestAMoveOnToAFailedSaveKeepsTheSave(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprintf("an older failed save at y=%v", held), func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				a.onServer("/f", moveOld)
				a.offline()
				want := []string{"x=notes "}
				if held {
					a.steps(savedByRename("y", "half of y")...)
					row, err := a.spool.Meta().LookupByPath("y")
					if err != nil {
						t.Fatal(err)
					}
					if err := a.spool.Meta().SetAside(row.ID, "This save did not end."); err != nil {
						t.Fatal(err)
					}
					a.kill() // the start shows what a set-aside save shows
					want = []string{"x=notes ", "y=half of y"}
					if got := keptOnTheList(a); !slices.Equal(got, []string{"y=half of y"}) {
						t.Fatalf("before: listed %q", got)
					}
				}
				a.steps(savedByRename("x", string(keptNotes))...)
				a.steps(stepMove("f", "x"), stepMove("x", "y"))
				a.removedThere("f")
				a.online()
				a.nothingWaits(20 * time.Second)
				if got := keptOnTheList(a); !slices.Equal(got, want) {
					t.Errorf("LOST: the list of failed saves is %q, want %q; %s", got, want, a.rows())
				}
			})
		})
	}
}

// A second file takes the name in a rename that ends without an answer (afterFailedRename),
// as the handler does it: record, keep, list. The offline twin is "a second file over it, gone"
// of TestStepsAfterAMoveOverASaveThatWaits, where the save comes back.
func TestASecondFileWithoutAnAnswerKeepsTheSave(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/f", moveOld)
	a.onServer("/g", moveBackup)
	a.offline()
	a.steps(savedByRename("x", string(keptNotes))...)
	a.steps(stepMove("f", "x"))
	h := a.srv.Handler()
	unlock, ok := h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}, h.localSave("x"), false)
	if !ok {
		t.Fatal("the rename does not go on alone")
	}
	err := h.keepReplaced("x")
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.renameInList("g", "x"); err != nil {
		t.Fatal(err)
	}
	a.removedThere("g")
	a.online()
	a.nothingWaits(20 * time.Second)
	names, _ := a.server()
	t.Logf("at the end: the server has %q, the list of failed saves %q", names, keptOnTheList(a))
	if got := keptOnTheList(a); !slices.Equal(got, []string{"x=notes "}) {
		t.Errorf("LOST: the list of failed saves is %q", got)
	}
}

// A second file taking the name via afterFailedRename must carry the kept save on
// its own WaitingMove record (not drop it from both): hidden while g waits (and
// across a crash), removed when g succeeds on the server, listed when g is gone.
func TestAfterFailedRenameCarriesKeptSave(t *testing.T) {
	for _, gone := range []bool{false, true} {
		for _, crash := range []bool{false, true} {
			t.Run(fmt.Sprintf("gone=%v,crash=%v", gone, crash), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/f", moveOld)
					a.onServer("/g", moveBackup)
					a.offline()
					a.steps(savedByRename("x", string(keptNotes))...)
					a.steps(stepMove("f", "x"))
					h := a.srv.Handler()
					unlock, ok := h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}, h.localSave("x"), false)
					if !ok {
						t.Fatal("afterFailedRename returned false")
					}
					err := h.keepReplaced("x")
					unlock()
					if err != nil {
						t.Fatal(err)
					}
					if err := h.renameInList("g", "x"); err != nil {
						t.Fatal(err)
					}
					a.keptIs("while g waits")
					a.spoolHas("while g waits", 1, int64(len(keptNotes)))
					if crash {
						a.kill()
						a.keptIs("after crash while g waits")
						a.spoolHas("after crash while g waits", 1, int64(len(keptNotes)))
					}
					if gone {
						a.removedThere("g")
					}
					a.online()
					if gone {
						a.nothingWaits(20 * time.Second)
						a.keptIs("after g is gone", "x", string(keptNotes))
						a.spoolHas("after g is gone", 1, 0)
					} else {
						a.ends(map[string][]byte{"x": moveBackup})
						a.showsSoon("at the end", map[string][]byte{"x": moveBackup})
						a.keptIs("after g succeeded")
						a.spoolHas("after g succeeded", 0, 0)
					}
				})
			})
		}
	}
}

// afterFailedRename must also accept a destination that is a waiting save over an
// absent file (synthetic mirror inode) or over a server file, keeping the save hidden
// behind the waiting move until the server settles.
func TestAfterFailedRenameOverWaitingSave(t *testing.T) {
	for _, over := range []bool{false, true} {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("over=%v,refused=%v", over, refused), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/theirs.json", teamTheirs)
					a.known("theirs.json")
					if over {
						a.onServer("/x.json", teamOld)
						a.known("x.json")
					}
					a.uploads(false)
					a.saveByRename("x.json", keptNotes)
					a.offline()
					h := a.srv.Handler()
					unlock, ok := h.afterFailedRename("theirs.json", "x.json", a.store.LookupByPath("theirs.json"), a.store.LookupByPath("x.json"), localSave{}, h.localSave("x.json"), false)
					if !ok {
						t.Fatalf("afterFailedRename returned false (over=%v, dest=%+v)", over, a.store.LookupByPath("x.json"))
					}
					err := h.keepReplaced("x.json")
					unlock()
					if err != nil {
						t.Fatal(err)
					}
					if err := h.renameInList("theirs.json", "x.json"); err != nil {
						t.Fatal(err)
					}
					a.keptIs("while move waits")
					a.spoolHas("while move waits", 1, int64(len(keptNotes)))
					a.kill()
					a.keptIs("after crash while move waits")
					a.spoolHas("after crash while move waits", 1, int64(len(keptNotes)))
					if refused {
						a.removedThere("theirs.json")
					}
					a.uploads(true)
					a.online()
					want := map[string][]byte{"x.json": teamTheirs}
					var kept []string
					if refused {
						want = map[string][]byte{}
						if over {
							want["x.json"] = teamOld
						}
						kept = []string{"x.json", string(keptNotes)}
					}
					a.ends(want)
					a.showsSoon("at the end", want)
					a.keptIs("at the end", kept...)
					a.spoolHas("at the end", len(kept)/2, 0)
				})
			})
		}
	}
}

// An in-place save over a moved file ends the save kept behind that file;
// when a second server file replaces x and is gone, only the newer save is listed.
func TestInPlaceSaveOverMovedFileEndsEarlierKeptSave(t *testing.T) {
	for _, viaFailed := range []bool{false, true} {
		t.Run(fmt.Sprintf("afterFailedRename=%v", viaFailed), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/f", moveOld)
				a.onServer("/g", moveBackup)
				a.offline()
				a.steps(savedByRename("x", string(keptNotes))...)
				a.steps(stepMove("f", "x"), stepSave("x", []byte("more notes")))
				if viaFailed {
					h := a.srv.Handler()
					unlock, ok := h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}, h.localSave("x"), false)
					if !ok {
						t.Fatal("afterFailedRename returned false")
					}
					err := h.keepReplaced("x")
					unlock()
					if err != nil {
						t.Fatal(err)
					}
					if err := h.renameInList("g", "x"); err != nil {
						t.Fatal(err)
					}
				} else {
					a.steps(stepMove("g", "x"))
				}
				a.keptIs("while g waits")
				a.kill()
				a.keptIs("after crash while g waits")
				a.removedThere("g")
				a.online()
				a.nothingWaits(20 * time.Second)
				want := []string{"x=more notes"}
				if got := keptOnTheList(a); !slices.Equal(got, want) {
					t.Errorf("failed saves = %q, want %q; %s", got, want, a.rows())
				}
				a.spoolHas("at the end", 1, 0)
			})
		})
	}
}

// Renaming a pending folder after a moved file has already left it must still
// update the kept save's recorded path to the new folder name.
func TestFolderRenamedAfterMovedFileLeftUpdatesKeptPath(t *testing.T) {
	for _, to := range []string{"d/y", "y"} {
		t.Run("moved_to="+to, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/f", moveOld)
				a.offline()
				a.mkdir("d", 0o755)
				a.steps(stepSave("d/x", keptNotes), stepMove("f", "d/x"), stepMove("d/x", to), stepMove("d", "e"))
				a.keptIs("offline")
				a.kill()
				a.keptIs("after crash")
				a.removedThere("f")
				a.online()
				a.nothingWaits(20 * time.Second)
				want := []string{"e/x=notes "}
				if got := keptOnTheList(a); !slices.Equal(got, want) {
					t.Errorf("failed saves = %q, want %q; %s", got, want, a.rows())
				}
			})
		})
	}
}

// When spool.renameOver has already migrated a waiting source save onto newpath
// before afterFailedRename runs, afterFailedRename must use the pre-rename destSave
// rather than re-reading newpath (which now holds the source's own migrated save).
func TestAfterFailedRenameAfterSpoolMigration(t *testing.T) {
	t.Run("source_save_over_server_dest", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/g", moveBackup)
			a.onServer("/x", moveOld)
			a.known("g")
			a.known("x")
			a.uploads(false)
			a.saveByRename("g", keptNotes)
			a.spool.sweepOnce(0)
			h := a.srv.Handler()
			oldEntry := a.store.LookupByPath("g")
			destEntry := a.store.LookupByPath("x")
			save := h.localSave("g")
			destSave := h.localSave("x")
			known := h.knownFile("x", destEntry, false)
			n, _, _, _, err := a.spool.renameOver("g", "x", known)
			if err != nil || n == 0 {
				t.Fatalf("renameOver: n=%d err=%v", n, err)
			}
			a.offline()
			unlock, ok := h.afterFailedRename("g", "x", oldEntry, destEntry, save, destSave, n > 0)
			unlock()
			if !ok {
				t.Fatal("afterFailedRename returned false")
			}
			if err := h.renameInList("g", "x"); err != nil {
				t.Fatal(err)
			}
			if got := a.spool.movesWaiting(); got != 2 {
				t.Errorf("waiting moves = %d, want 2 (both g->x and x->deleted)", got)
			}
			a.uploads(true)
			a.online()
			a.nothingWaits(20 * time.Second)
			names, _ := a.server()
			if !slices.Equal(names, []string{"x"}) {
				t.Errorf("server files = %q, want [\"x\"]", names)
			}
			if body, _ := a.serverFile("x"); string(body) != string(keptNotes) {
				t.Errorf("server x = %q, want %q", body, keptNotes)
			}
		})
	})

	t.Run("source_save_over_kept_save", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/f", moveOld)
			a.onServer("/g", moveBackup)
			a.known("g")
			a.uploads(false)
			a.saveByRename("g", []byte("g-save"))
			a.spool.sweepOnce(0)
			a.offline()
			a.steps(savedByRename("x", string(keptNotes))...)
			a.steps(stepMove("f", "x"))
			h := a.srv.Handler()
			oldEntry := a.store.LookupByPath("g")
			destEntry := a.store.LookupByPath("x")
			save := h.localSave("g")
			destSave := h.localSave("x")
			known := h.knownFile("x", destEntry, false)
			n, _, _, _, err := a.spool.renameOver("g", "x", known)
			if err != nil || n == 0 {
				t.Fatalf("renameOver: n=%d err=%v", n, err)
			}
			unlock, ok := h.afterFailedRename("g", "x", oldEntry, destEntry, save, destSave, n > 0)
			unlock()
			if !ok {
				t.Fatal("afterFailedRename returned false")
			}
			if err := h.renameInList("g", "x"); err != nil {
				t.Fatal(err)
			}
			// Verify g's WaitingMove carried the kept save from f (not dropped on f).
			if gm, ok := a.spool.movedTo("x"); !ok || len(gm.Kept) != 1 {
				t.Fatalf("movedTo(x) = %+v (ok=%v), want 1 kept save passed from f", gm, ok)
			}
			// If g's migrated save is set aside (e.g. crash mid-save) and g is gone
			// on the server, the kept save must still appear in FailedSaves.
			row, err := a.spool.Meta().LookupByPath("x")
			if err != nil || row == nil {
				t.Fatalf("lookup migrated x: %+v %v", row, err)
			}
			if err := a.spool.Meta().SetAside(row.ID, "interrupted"); err != nil {
				t.Fatal(err)
			}
			a.removedThere("g")
			a.uploads(true)
			a.online()
			a.nothingWaits(20 * time.Second)
			want := []string{"x=g-save", "x=notes "}
			if got := keptOnTheList(a); !slices.Equal(got, want) {
				t.Errorf("failed saves = %q, want %q; %s", got, want, a.rows())
			}
		})
	})

	t.Run("dest_claimed_sent_lock_and_migrated_flag", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/g", moveBackup)
			a.known("g")
			a.uploads(false)
			a.saveByRename("x", keptNotes)
			a.spool.sweepOnce(0)
			row, err := a.spool.Meta().LookupByPath("x")
			if err != nil || row == nil {
				t.Fatalf("lookup x: %+v %v", row, err)
			}
			const claimedIno = uint64(777777)
			if ok, err := a.spool.Meta().MarkDraining(row.ID); err != nil || !ok {
				t.Fatalf("MarkDraining: %v %v", ok, err)
			}
			if err := a.spool.Meta().ClaimDrainBase(row.ID, claimedIno); err != nil {
				t.Fatal(err)
			}
			if err := a.spool.Meta().ResetToReady(row.ID); err != nil {
				t.Fatal(err)
			}
			a.offline()
			h := a.srv.Handler()
			destSave := h.localSave("x")
			if !destSave.waits || destSave.base.Kind != metadata.SpoolBaseClaimed {
				t.Fatalf("setup destSave = %+v, want SpoolBaseClaimed", destSave)
			}
			// When migrated == false, afterFailedRename records sent (Moved: true)
			// and holds sent.mu until unlock() is called after keepReplaced.
			unlock, ok := h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}, destSave, false)
			if !ok {
				t.Fatal("afterFailedRename returned false")
			}
			if a.spool.sent.mu.TryLock() {
				a.spool.sent.mu.Unlock()
				t.Error("spool.sent.mu was unlocked before keepReplaced")
			}
			err = h.keepReplaced("x")
			unlock()
			if err != nil {
				t.Fatal(err)
			}
			if !a.spool.sent.mu.TryLock() {
				t.Fatal("spool.sent.mu remained locked after unlock()")
			}
			a.spool.sent.mu.Unlock()
			sf, err := a.spool.Meta().SentFile(claimedIno)
			if err != nil || sf == nil || !sf.Moved {
				t.Fatalf("SentFile(%d) = %+v, %v; want Moved=true", claimedIno, sf, err)
			}
		})
	})
}
