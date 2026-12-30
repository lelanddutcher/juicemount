package nfs

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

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

// A file of the server is renamed over a save that waits. The save is the only copy of its
// text, so it ends when the server has made the rename, and not before.
func TestARenameOfAServerFileThatDoesNotHappen(t *testing.T) {
	notes := []byte("notes ")
	for _, k := range []struct {
		name   string
		before func(a *offlineApp) error // just before the server renames
		both   map[string][]byte         // on the server at the end
	}{
		{"the server refuses", func(*offlineApp) error { return syscall.EACCES },
			map[string][]byte{"x.json": notes, "theirs.json": teamTheirs}},
		{"a teammate removes the file", func(a *offlineApp) error { a.gone("theirs.json"); return nil },
			map[string][]byte{"x.json": notes}},
	} {
		for _, over := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, over a version of the server=%v", k.name, over), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/theirs.json", teamTheirs)
					a.known("theirs.json")
					if over {
						a.onServer("/x.json", teamOld)
						a.known("x.json")
					}
					a.uploads(false)
					a.saveByRename("x.json", notes)
					asked := 0
					at := func() error { asked++; return k.before(a) }
					a.atRename.Store(&at)
					st := a.c.renameStatus("/theirs.json", "/x.json")
					a.atRename.Store(nil)
					if st == stOK || asked == 0 {
						t.Fatalf("setup: status %d, the server was asked %d times", st, asked)
					}
					if _, body, err := a.c.read("/x.json"); err != nil || string(body) != string(notes) {
						t.Errorf("x.json shows %q, %v; %s", body, err, a.rows())
					}
					a.uploads(true)
					a.ends(k.both)
				})
			})
		}
	}
}

// As before, and the version of the server that the save replaces looks like the renamed
// file: the same length, the same second. This Mac made both, so their rows can have this
// Mac's own numbers. The look after the error must not take the one for the other.
func TestARenameOfAServerFileThatIsGoneAndHasATwin(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("the server's number is in the row=%v", known), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				for time.Now().Nanosecond() > 500e6 {
					time.Sleep(5 * time.Millisecond)
				}
				a.onServer("/x.json", []byte("old 5"))
				a.onServer("/theirs.json", []byte("the 5"))
				a.known("x.json")
				if known {
					a.known("theirs.json")
				}
				if a.store.LookupByPath("x.json").Mtime.Unix() != a.store.LookupByPath("theirs.json").Mtime.Unix() {
					t.Skip("the machine is slow: not of one second")
				}
				a.uploads(false)
				a.saveByRename("x.json", []byte("notes "))
				at := func() error { a.gone("theirs.json"); return nil }
				a.atRename.Store(&at)
				st := a.c.renameStatus("/theirs.json", "/x.json")
				a.atRename.Store(nil)
				if st == stOK {
					t.Errorf("status %d for a file that is gone", st)
				}
				want := map[string][]byte{"x.json": []byte("notes ")}
				a.shows("after the error", want)
				a.uploads(true)
				a.ends(want)
			})
		})
	}
}

// The server has made the rename, and then the save that waited cannot end: the disk is
// full, or the app stops. The save is not lost: it goes beside the file that has its name.
func TestARenameOfAServerFileThatIsCutOff(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/theirs.json", teamTheirs)
		a.onServer("/x.json", teamOld)
		a.known("theirs.json")
		a.known("x.json")
		a.uploads(false)
		a.saveByRename("x.json", []byte("notes "))
		if _, err := a.store.DB().Exec("CREATE TRIGGER fails BEFORE DELETE ON spool_entries BEGIN SELECT RAISE(ABORT,'the disk is full'); END"); err != nil {
			t.Fatal(err)
		}
		if st := a.c.renameStatus("/theirs.json", "/x.json"); st == stOK {
			t.Errorf("status %d", st)
		}
		if _, err := a.store.DB().Exec("DROP TRIGGER fails"); err != nil {
			t.Fatal(err)
		}
		a.uploads(true)
		a.kill()
		a.beside("x.json", teamTheirs, []byte("notes "))
	})
}

// A teammate has put another file under the name of the save that waits, and this Mac has not
// heard of it. The renamed file goes beside it, and the save, which it replaces, ends.
func TestARenameOfAServerFileOverASaveBesideATeammate(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/mine.json", teamMine)
		a.onServer("/x.json", teamOld)
		a.known("mine.json")
		a.known("x.json")
		a.uploads(false)
		a.saveByRename("x.json", []byte("notes "))
		a.teammate("x.json", teamTheirs)
		asked := 0
		at := func() error { // the stand-in for the volume does not compare
			if asked++; asked == 1 {
				return errTheirs
			}
			return nil
		}
		a.atRename.Store(&at)
		defer a.atRename.Store(nil)
		if st := a.c.renameStatus("/mine.json", "/x.json"); st != stOK || asked == 0 {
			t.Fatal(st, asked, a.c.log)
		}
		a.uploads(true)
		a.beside("x.json", teamTheirs, teamMine)
	})
}

// The server's answer to the rename got lost, and a later look says what became of it. The
// save that waited ends when the file has its new name, and stays when a teammate has
// removed that file.
func TestARenameOfAServerFileWithoutAnAnswer(t *testing.T) {
	for _, k := range []struct{ made, known bool }{{true, true}, {true, false}, {false, true}} {
		made := k.made
		t.Run(fmt.Sprintf("made=%v, the server's number is in the row=%v", made, k.known), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/theirs.json", teamTheirs)
				if k.known {
					a.known("theirs.json")
				}
				a.uploads(false)
				a.saveByRename("x.json", []byte("notes "))
				row := *a.store.LookupByPath("theirs.json")
				want := map[string][]byte{"x.json": []byte("notes ")}
				switch {
				case !made:
					a.gone("theirs.json")
				case a.cl != nil:
					want["x.json"] = teamTheirs
					if err := a.cl.pubDoorClient.Rename(t.Context(), 1, "theirs.json", 1, "x.json", 0); err != nil {
						t.Fatal(err)
					}
				default:
					want["x.json"] = teamTheirs
					if err := os.Rename(filepath.Join(a.nas, "theirs.json"), filepath.Join(a.nas, "x.json")); err != nil {
						t.Fatal(err)
					}
				}
				source := row.Inode
				if moved, err := a.srv.Handler().settleRename(&row, "theirs.json", "x.json", false, &source); err != nil || moved != made {
					t.Fatalf("moved %v, %v", moved, err)
				}
				a.shows("after the look", want)
				a.uploads(true)
				a.ends(want)
			})
		})
	}
}
