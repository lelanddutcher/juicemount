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
