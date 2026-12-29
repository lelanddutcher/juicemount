//go:build linux || darwin

package nfs

import (
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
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
	if !h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}) {
		t.Fatal("the rename does not go on alone")
	}
	if err := h.keepReplaced("x"); err != nil {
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
					if !h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}) {
						t.Fatal("afterFailedRename returned false")
					}
					if err := h.keepReplaced("x"); err != nil {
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
					if !h.afterFailedRename("theirs.json", "x.json", a.store.LookupByPath("theirs.json"), a.store.LookupByPath("x.json"), localSave{}) {
						t.Fatalf("afterFailedRename returned false (over=%v, dest=%+v)", over, a.store.LookupByPath("x.json"))
					}
					if err := h.keepReplaced("x.json"); err != nil {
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
					if !h.afterFailedRename("g", "x", a.store.LookupByPath("g"), a.store.LookupByPath("x"), localSave{}) {
						t.Fatal("afterFailedRename returned false")
					}
					if err := h.keepReplaced("x"); err != nil {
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
