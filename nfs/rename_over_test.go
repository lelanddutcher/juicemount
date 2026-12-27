package nfs

import (
	"fmt"
	"os"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The disk is full, or the app ends, inside the rename that ends an edit or the save of any
// program. The save that waited here is still there, and so is the program's temporary file.
func TestARenameOverASaveThatFailsInside(t *testing.T) {
	for name, step := range map[string]string{
		"the end of the save that waited": "BEFORE DELETE ON spool_entries WHEN OLD.nfs_path='x.json'",
		"the new name":                    "BEFORE UPDATE OF nfs_path ON spool_entries WHEN NEW.nfs_path='x.json'",
	} {
		for _, onServer := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, on the server=%v", name, onServer), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					if onServer {
						a.onServer("/x.json", teamOld)
						a.known("x.json")
					}
					a.uploads(false)
					a.saveByRename("x.json", []byte("notes "))
					if _, err := a.store.DB().Exec("CREATE TRIGGER fails " + step + " BEGIN SELECT RAISE(ABORT,'the disk is full'); END"); err != nil {
						t.Fatal(err)
					}
					if err := a.srv.Handler().EditFile([]string{"x.json"}, 1<<20, add("new")); err == nil {
						t.Error("the edit is made")
					}
					noTemporaries(t, a.fs(), "")
					if !a.c.save("/x.json.tmp", teamMine) || a.c.rename("/x.json.tmp", "/x.json") {
						t.Errorf("a program's rename: %v", a.c.log)
					}
					want := map[string][]byte{"x.json": []byte("notes "), "x.json.tmp": teamMine}
					a.shows("after the errors", want)
					if _, err := a.store.DB().Exec("DROP TRIGGER fails"); err != nil {
						t.Fatal(err)
					}
					a.uploads(true)
					a.kill()
					a.ends(want)
					a.move("x.json.tmp", "x.json")
					a.ends(map[string][]byte{"x.json": teamMine})
				})
			})
		}
	}
}

// A rename over a save that waits: the local copy of that save goes away only when the
// disk has the new name. After a power cut before that, the save waits again.
func TestARenameKeepsTheReplacedCopyUntilItIsOnDisk(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.uploads(false)
	a.saveByRename("x.json", []byte("notes "))
	row, err := a.spool.Meta().LookupByPath("x.json")
	if err != nil {
		t.Fatal(err)
	}
	flush, there := testFlushLog, []bool{}
	defer func() { testFlushLog = flush }()
	if !a.c.save("/x.json.tmp", teamMine) {
		t.Fatal(a.c.log)
	}
	testFlushLog = func(s *metadata.Store) error {
		_, err := os.Stat(row.SpoolFile)
		there = append(there, err == nil)
		return flush(s)
	}
	a.move("x.json.tmp", "x.json")
	if len(there) != 1 || !there[0] {
		t.Errorf("at the flushes the copy was there: %v", there)
	}
	if _, err := os.Stat(row.SpoolFile); !os.IsNotExist(err) {
		t.Errorf("the copy stays: %v", err)
	}
}

// A program saves by rename over a save that waits, again and again. At every moment the
// name has one of the two: a program that opens the file never hears that there is none.
func TestARenameOverASaveLeavesNoGap(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "x.json", "save 0")
	stop, gaps := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				gaps <- n
				return
			default:
				if _, there := spool.LookupActive("x.json"); !there {
					n++
				}
			}
		}
	}()
	for i := range 300 {
		saved(t, jfs, "x.json", fmt.Sprint("save ", i))
	}
	close(stop)
	if n := <-gaps; n != 0 {
		t.Errorf("%d looks found no save", n)
	}
}

// A program puts a file of the server in the place of a save that waits. Nothing is left of
// that save: it does not show, and it does not go up over the file, also after a crash.
func TestARenameOfAServerFileOverASaveThatWaits(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/theirs.json", teamTheirs)
		a.known("theirs.json")
		a.uploads(false)
		a.saveByRename("x.json", []byte("notes "))
		a.move("theirs.json", "x.json")
		if a.waiting() != 0 || a.spool.HasPending("x.json") {
			t.Errorf("the replaced save still waits: %s", a.rows())
		}
		want := map[string][]byte{"x.json": teamTheirs}
		a.shows("after the rename", want)
		a.uploads(true)
		a.kill()
		a.shows("after the crash", want)
		a.ends(want)
	})
}

// A rename of a file to the name that it has changes nothing.
func TestARenameToTheSameName(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.uploads(false)
		a.saveByRename("x.json", []byte("notes "))
		fh := a.created("open.json")
		a.write(fh, 0, []byte("half"), stOK)
		for _, name := range []string{"/x.json", "/open.json"} {
			if st := a.c.renameStatus(name, name); st != stOK {
				t.Errorf("%s: status %d", name, st)
			}
		}
		if st := a.c.renameStatus("/no.json", "/no.json"); st != stNoEnt {
			t.Errorf("no such file: status %d", st)
		}
		a.write(fh, 4, []byte(" and the rest"), stOK)
		a.uploads(true)
		a.ends(map[string][]byte{"x.json": []byte("notes "), "open.json": []byte("half and the rest")})
	})
}
