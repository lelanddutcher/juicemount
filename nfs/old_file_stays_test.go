package nfs

import (
	"bytes"
	"context"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// A program has the old version of a file open, and another one saves the file by
// rename. The NFS client first gives the open file a hidden name, and then renames
// the save to the name (hidden_names.go). The server keeps the old file at its name
// until the upload replaces it, and the program reads its old bytes to the end.

var (
	stayOld    = patternedPayload(5000, 11)
	stayNew    = patternedPayload(4000, 12)
	stayTheirs = patternedPayload(3000, 13)
	stayOther  = patternedPayload(2000, 14)
)

const (
	macHidden   = ".nfs.2005111e.4617"
	linuxHidden = ".nfs000000000000abcd00000001"
)

// Link gives the file a second name, as JuiceFS does.
func (m *mutClient) Link(_ context.Context, ino, newParent uint64, newName string) (wire.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("link")
	if m.writeErr != nil {
		return wire.Attr{}, m.writeErr
	}
	a, ok := m.attrs[ino]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	if err := m.slot(newParent, newName, true); err != nil {
		return wire.Attr{}, err
	}
	a.Nlink++
	a.Ctime = time.Now().UnixNano()
	m.attrs[ino] = a
	m.children[newParent][newName] = ino
	return a, nil
}

// onServerNow is the server's file at name ("d/x"), nil when there is none.
func (a *offlineApp) onServerNow(name string) []byte {
	if a.cl != nil {
		b, ok := a.cl.fileBytes(name)
		if !ok {
			return nil
		}
		return b
	}
	b, err := os.ReadFile(filepath.Join(a.nas, name))
	if err != nil {
		return nil
	}
	return b
}

// serverNames lists a folder of the server ("" is the top).
func (a *offlineApp) serverNames(dir string) (names []string) {
	if a.cl != nil {
		return a.cl.listNames(dir)
	}
	entries, _ := os.ReadDir(filepath.Join(a.nas, dir))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func (a *offlineApp) serverAt(when, name string, want []byte) {
	a.t.Helper()
	if got := a.onServerNow(name); !bytes.Equal(got, want) {
		a.t.Errorf("%s: the server's %s has %d bytes (%v), want %d; it lists %q; %s", when, name, len(got), got != nil, len(want),
			a.serverNames(path.Dir(strings.TrimPrefix("/"+name, "/"))), a.rows())
	}
}

func (a *offlineApp) readsOld(when string, fh []byte) {
	a.t.Helper()
	if st, got := a.c.readBy(fh); st != stOK || !bytes.Equal(got, stayOld) {
		a.t.Errorf("%s: the program that holds the old version reads %d bytes, status %d; want the %d old ones", when, len(got), st, len(stayOld))
	}
}

// openOld puts name on the server with the old bytes, and opens it, as a program does.
func (a *offlineApp) openOld(name string) []byte {
	a.t.Helper()
	a.onServer("/"+name, stayOld)
	a.known(name)
	st, fh := a.c.lookup("/" + name)
	if st != stOK {
		a.t.Fatalf("lookup %s: %d", name, st)
	}
	return fh
}

func TestTheOldFileStaysUntilTheNewOneIsThere(t *testing.T) {
	for _, hidden := range []string{macHidden, linuxHidden} {
		t.Run(hidden, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				fh := a.openOld("x")
				a.uploads(false)
				if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+hidden) {
					t.Fatal(a.c.log)
				}
				a.serverAt("after the hidden rename", "x", stayOld)
				if !a.c.rename("/x.tmp", "/x") {
					t.Fatal(a.c.log)
				}
				a.serverAt("before the upload", "x", stayOld)
				a.readsOld("before the upload", fh)
				a.uploads(true)
				untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
				a.serverAt("after the upload", "x", stayNew)
				a.readsOld("after the upload", fh)
				if st := a.c.remove("/" + hidden); st != stOK {
					t.Errorf("the close of the old file: %d", st)
				}
				a.ends(map[string][]byte{"x": stayNew})
			})
		})
	}
}

// The program closes the old version before the upload.
func TestTheOldFileClosedBeforeTheUpload(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.uploads(false)
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) || !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.readsOld("before the close", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.serverAt("after the close", "x", stayOld)
		time.Sleep(2 * hiddenHoldFor) // nothing ends what the save holds
		a.serverAt("a moment later", "x", stayOld)
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// rm of a file that a program has open: the client gives it a hidden name, and no save
// takes the name. A teammate does not see the file for long; the program reads on.
func TestAnOpenFileThatIsDeleted(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		start := time.Now()
		if !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
		if took := time.Since(start); took > 2*time.Second {
			t.Errorf("x was on the server for %v after its delete", took)
		}
		a.readsOld("after the delete", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.ends(map[string][]byte{})
	})
}

// The program closes the deleted file at once.
func TestAnOpenFileThatIsDeletedAndClosedAtOnce(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		if !a.c.rename("/x", "/"+macHidden) || a.c.remove("/"+macHidden) != stOK {
			t.Fatal(a.c.log)
		}
		a.serverAt("at once", "x", nil)
		a.ends(map[string][]byte{})
	})
}

// A teammate saves between the two renames. That version stays, and the save goes
// beside it: nobody here read it.
func TestATeammateSavesBetweenTheTwoRenames(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.uploads(false)
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		a.teammate("x", stayTheirs)
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.uploads(true)
		untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
		a.readsOld("after the upload", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.beside("x", stayTheirs, stayNew)
	})
}

// A change of this Mac that needs the name, or its folder, comes before the save.
func TestTheNameIsWantedBeforeTheSave(t *testing.T) {
	t.Run("another file takes the name", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/q", stayOther)
			a.known("q")
			fh := a.openOld("x")
			if !a.c.rename("/x", "/"+macHidden) || !a.c.rename("/q", "/x") {
				t.Fatal(a.c.log)
			}
			a.readsOld("after the move", fh)
			a.serverAt("after the move", "x", stayOther)
			if st := a.c.remove("/" + macHidden); st != stOK {
				t.Errorf("the close of the old file: %d", st)
			}
			a.ends(map[string][]byte{"x": stayOther})
		})
	})
	t.Run("the hidden file gets its name back", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			fh := a.openOld("x")
			if !a.c.rename("/x", "/"+macHidden) || !a.c.rename("/"+macHidden, "/x") {
				t.Fatal(a.c.log)
			}
			a.readsOld("after the way back", fh)
			a.ends(map[string][]byte{"x": stayOld})
		})
	})
	t.Run("the folder gets another name", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			if st := a.c.mkdir("/d"); st != stOK {
				t.Fatal(st)
			}
			fh := a.openOld("d/x")
			if !a.c.rename("/d/x", "/d/"+macHidden) || !a.c.rename("/d", "/e") {
				t.Fatal(a.c.log)
			}
			a.readsOld("after the folder rename", fh)
			if names := a.serverNames("e"); !slices.Equal(names, []string{macHidden}) {
				t.Errorf("the server's folder e has %q, want only the hidden file", names)
			}
			if st := a.c.remove("/e/" + macHidden); st != stOK {
				t.Errorf("the close of the old file: %d", st)
			}
			a.ends(map[string][]byte{"e": nil})
			if names := a.serverNames("e"); len(names) != 0 {
				t.Errorf("the server's folder e has %q", names)
			}
		})
	})
}

// The app stops while the server keeps the name of a deleted open file.
func TestAnOpenFileThatIsDeletedWhenTheAppStops(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		if !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		a.restart()
		a.serverAt("after the stop", "x", nil)
		a.serverAt("after the stop", macHidden, stayOld)
	})
}

// A teammate saves over the name while the server keeps it for a deleted open file.
// That version stays.
func TestATeammateSavesOverTheNameOfADeletedOpenFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		if !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		a.teammate("x", stayTheirs)
		time.Sleep(2 * hiddenHoldFor)
		a.serverAt("after the hold", "x", stayTheirs)
		a.readsOld("after the hold", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.serverAt("after the close", "x", stayTheirs)
		if names := a.serverNames(""); !slices.Equal(names, []string{"x"}) {
			t.Errorf("the server has %q", names)
		}
	})
}

// A look at the name between the two renames brings the server's file back into this
// Mac's list, as a folder read does. The save still replaces it, and the close of the
// old version before the upload does not make it a teammate's.
func TestTheNameIsListedAgainBetweenTheTwoRenames(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.uploads(false)
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		h := a.srv.Handler()
		fi, ok := h.lstatRel(metrics.FUSESrcForeground, "x", 2*time.Second)
		if !ok || fi == nil {
			t.Fatal("the server has no x")
		}
		if applied, err := h.store.InsertFromFeed(h.volumeEntry("x", fi)); !applied || err != nil {
			t.Fatalf("x is not listed again: %v %v", applied, err)
		}
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.serverAt("before the upload", "x", stayOld)
		a.readsOld("before the close", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// A program saves again and again, and another one holds the version before each save,
// which waits for its upload. The server keeps its file at the name all the time.
func TestSavedAgainWhileTheSaveBeforeIsOpen(t *testing.T) {
	second := patternedPayload(3500, 15)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.uploads(false)
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) || !a.c.rename("/x.tmp", "/x") || a.c.remove("/"+macHidden) != stOK {
			t.Fatal(a.c.log)
		}
		st, fh := a.c.lookup("/x") // the first save, open
		if st != stOK {
			t.Fatal(st)
		}
		const hidden2 = ".nfs.2005111f.4617"
		if !a.c.save("/x.tmp", second) || !a.c.rename("/x", "/"+hidden2) {
			t.Fatal(a.c.log)
		}
		a.serverAt("after the second hidden rename", "x", stayOld)
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.serverAt("after the second save", "x", stayOld)
		if got, body := a.c.readBy(fh); got != stOK || !bytes.Equal(body, stayNew) {
			t.Errorf("the program that holds the first save reads %d bytes, status %d", len(body), got)
		}
		if st := a.c.remove("/" + hidden2); st != stOK {
			t.Errorf("the close of the first save: %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x": second})
	})
}

// The rename of the save waits longer than the hold, behind another change of its own
// name, and the client is told to try later. The hold waits for the save.
func TestTheSaveComesAfterATryLater(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.uploads(false)
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		h := a.srv.Handler()
		busy := h.namespace.begin([]string{"x.tmp"})
		if busy == nil {
			t.Fatal("x.tmp is busy already")
		}
		renamed := make(chan bool, 1)
		go func() { renamed <- a.c.rename("/x.tmp", "/x") }()
		time.Sleep(3 * hiddenHoldFor)
		a.serverAt("while the save waits", "x", stayOld)
		busy.finish(nil)
		if !<-renamed {
			t.Fatal(a.c.log)
		}
		a.serverAt("after the save", "x", stayOld)
		a.readsOld("after the save", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The save is uploaded under its temporary name before its rename comes. Its rename
// replaces the held file on the server in one step.
func TestTheSaveIsUploadedBeforeItsRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) {
			t.Fatal(a.c.log)
		}
		a.srv.Handler().saveComes("x.tmp", "x") // its first try was told to come back
		untilTrue(t, "x.tmp is uploaded", func() bool { a.send(); return a.waiting() <= 1 && a.onServerNow("x.tmp") != nil })
		a.known("x.tmp")
		a.serverAt("while the rename waits", "x", stayOld)
		var removed atomic.Int32 // a delete of x first leaves the name empty for a moment
		onRemove := func(name string) {
			if name == "x" {
				removed.Add(1)
			}
		}
		a.onRemove.Store(&onRemove)
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.onRemove.Store(nil)
		if n := removed.Load(); n != 0 {
			t.Errorf("x was deleted on the server %d times before the rename", n)
		}
		a.serverAt("after the rename", "x", stayNew)
		a.readsOld("after the rename", fh)
		if st := a.c.remove("/" + macHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The upload of the save that the program holds has put its file at the name, and its
// end is not recorded yet, when the program saves again. That file keeps the name.
func TestTheSaveBeforeIsUploadedWithoutAWord(t *testing.T) {
	second := patternedPayload(3500, 16)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		if !a.c.save("/x.tmp", stayNew) || !a.c.rename("/x", "/"+macHidden) || !a.c.rename("/x.tmp", "/x") || a.c.remove("/"+macHidden) != stOK {
			t.Fatal(a.c.log)
		}
		a.begunUpload("x", nil)
		a.uploads(false)
		a.link(true)
		pin.SetOffline(false)
		a.serverAt("after the upload without a word", "x", stayNew)
		st, fh := a.c.lookup("/x") // the first save, open
		if st != stOK {
			t.Fatal(st)
		}
		const hidden2 = ".nfs.2005111f.4617"
		if !a.c.save("/x.tmp", second) || !a.c.rename("/x", "/"+hidden2) {
			t.Fatal(a.c.log)
		}
		a.serverAt("after the second hidden rename", "x", stayNew)
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.serverAt("after the second save", "x", stayNew)
		if got, body := a.c.readBy(fh); got != stOK || !bytes.Equal(body, stayNew) {
			t.Errorf("the program that holds the first save reads %d bytes, status %d", len(body), got)
		}
		if st := a.c.remove("/" + hidden2); st != stOK {
			t.Errorf("the close of the first save: %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x": second})
	})
}
