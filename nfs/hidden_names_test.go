package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/metadata"
)

// One file has two names on the server for a while: its own, and the hidden one that
// the NFS client gave it (hidden_names.go). These are the ways in which that goes wrong.

var stayLate = patternedPayload(6000, 21) // what the program writes into its open old file

// dies is a crash: what the app had in memory is lost, and no orderly stop runs.
func (a *offlineApp) dies() {
	h := &a.srv.Handler().hidden
	h.mu.Lock()
	for _, k := range h.by {
		k.timer.Stop()
	}
	h.by, h.shared, h.stopped = nil, nil, true
	h.n.Store(0)
	h.sharedN.Store(0)
	h.mu.Unlock()
	ownNames.mu.Lock()
	ownNames.until = nil
	ownNames.mu.Unlock()
	a.kill()
}

func (a *offlineApp) ok(what string, done bool) {
	a.t.Helper()
	if !done {
		a.t.Fatalf("%s failed:\n%s", what, strings.Join(a.c.log[max(0, len(a.c.log)-12):], "\n"))
	}
}

// hides gives name its hidden name, as the NFS client does for an open file.
func (a *offlineApp) hides(name string) {
	a.t.Helper()
	a.ok("the hidden rename", a.c.rename("/"+name, "/"+filepath.Join(filepath.Dir(name), macHidden)))
}

// savedOverOpen is a save of x by rename while a program has the old x open. The save
// waits for its upload.
func (a *offlineApp) savedOverOpen() (fh []byte) {
	a.t.Helper()
	fh = a.openOld("x")
	a.uploads(false)
	a.ok("the save", a.c.save("/x.tmp", stayNew))
	a.hides("x")
	a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
	return fh
}

func (a *offlineApp) closesOld() {
	a.t.Helper()
	if st := a.c.remove("/" + macHidden); st != stOK {
		a.t.Errorf("the close of the old file: %d", st)
	}
}

func (a *offlineApp) uploadsAll() {
	a.t.Helper()
	a.uploads(true)
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
}

func (a *offlineApp) noHold() {
	a.t.Helper()
	untilTrue(a.t, "no name is held any more", func() bool { return a.srv.Handler().hidden.n.Load() == 0 })
}

func (a *offlineApp) holdRecords() (names []string) {
	a.t.Helper()
	list, err := a.spool.Meta().HiddenHolds()
	if err != nil {
		a.t.Fatal(err)
	}
	for _, k := range list {
		names = append(names, k.Name)
	}
	return names
}

func (a *offlineApp) hearsEvents() func() []metadata.MetadataEvent {
	var mu sync.Mutex
	var heard []metadata.MetadataEvent
	hear := func(evt metadata.MetadataEvent) { mu.Lock(); heard = append(heard, evt); mu.Unlock() }
	a.srv.Handler().hearEvent.Store(&hear)
	return func() []metadata.MetadataEvent { mu.Lock(); defer mu.Unlock(); return slices.Clone(heard) }
}

// A program deletes a file that another one has open, and the app dies or stops before it
// has told the server. The next start does.
func TestADeletedOpenFileDoesNotComeBack(t *testing.T) {
	for name, ends := range map[string]func(a *offlineApp){
		"the app dies": (*offlineApp).dies,
		"the app stops, and does not know that the link is cut": func(a *offlineApp) { a.link(false); a.restart(); a.online() },
		"the app stops without a link":                          func(a *offlineApp) { a.offline(); a.restart(); a.online() },
	} {
		t.Run(name, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				a.hides("x")
				if got := a.holdRecords(); !slices.Equal(got, []string{"x"}) {
					t.Errorf("written down: %q", got)
				}
				ends(a)
				untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
				a.serverAt("after the start", macHidden, stayOld)
				a.closesOld()
				a.ends(map[string][]byte{})
				if got := a.holdRecords(); len(got) != 0 {
					t.Errorf("still written down: %q", got)
				}
			})
		})
	}
}

// The app dies after it wrote the record and before the server has the second name.
// The file has one name, and keeps it.
func TestAKillBeforeTheSecondName(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		h := a.srv.Handler()
		row := h.store.LookupByPath("x")
		base := h.knownFile("x", row, false).base
		if h.prepareHold("x", macHidden, base, 0, true) == nil {
			t.Fatal("no record")
		}
		a.dies()
		a.noHold()
		a.ends(map[string][]byte{"x": stayOld})
		if got := a.holdRecords(); len(got) != 0 {
			t.Errorf("still written down: %q", got)
		}
	})
}

// The app dies between the two renames of a save. The client sends the second one again.
func TestAKillBetweenTheTwoRenames(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.uploads(false)
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.hides("x")
		a.dies()
		a.uploads(false)
		a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
		a.serverAt("after the save", "x", stayOld)
		a.closesOld()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The hold of a save that got the hidden name itself (the program saved again) survives
// a kill as well: x goes when no save comes.
func TestASaveThatIsDeletedWhileOpenAndAKill(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		a.closesOld()
		a.ok("the second hidden rename", a.c.rename("/x", "/.nfs.2005111f.4617"))
		a.serverAt("in the hold", "x", stayOld)
		a.dies()
		untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
		if st := a.c.remove("/.nfs.2005111f.4617"); st != stOK {
			t.Errorf("the close: %d", st)
		}
		a.ends(map[string][]byte{})
	})
}

// A teammate's save lands between the look at the end of a hold and the delete.
func TestATeammateSavesJustBeforeTheDelete(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		heard := a.hearsEvents()
		var once sync.Once
		onRemove := func(name string) {
			if name == "x" {
				once.Do(func() { a.teammate("x", stayTheirs) })
			}
		}
		a.onRemove.Store(&onRemove)
		a.hides("x")
		a.noHold()
		a.onRemove.Store(nil)
		a.serverAt("after the hold", "x", stayTheirs)
		a.readsOld("after the hold", fh)
		for _, evt := range heard() {
			if evt.Op == "delete" && evt.Path == "x" {
				t.Errorf("teammates hear that x is deleted: %+v", evt)
			}
		}
	})
}

// juicefs does not confirm what the delete may remove. Nothing is deleted then, and the
// next try is.
func TestTheDeleteWaitsForTheWordOfJuicefs(t *testing.T) {
	a := startOfflineApp(t)
	a.openOld("x")
	no := error(errControlLost)
	a.noWord.Store(&no)
	a.hides("x")
	time.Sleep(3 * hiddenHoldFor)
	a.serverAt("without a word of juicefs", "x", stayOld)
	a.noWord.Store(nil)
	untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
}

// The program that has the old file open changes it after the save. That is for the old
// file alone: not a byte, right or date of it may reach x.
func TestAChangeOfTheOldFileStaysInTheOldFile(t *testing.T) {
	changes := map[string]func(a *offlineApp, fh []byte){
		"writes":  func(a *offlineApp, fh []byte) { a.ok("the late write", a.c.fill(fh, stayLate)) },
		"empties": func(a *offlineApp, fh []byte) { a.ok("the cut", a.c.cutAt(fh, 0)) },
		"cuts":    func(a *offlineApp, fh []byte) { a.ok("the cut", a.c.cutAt(fh, 100)) },
		"rights":  func(a *offlineApp, _ []byte) { a.chmod(macHidden, 0o600) },
		"date":    func(a *offlineApp, _ []byte) { a.setDate(macHidden, time.Unix(1_600_000_000, 0)) },
	}
	for name, change := range changes {
		for when, before := range map[string]func(a *offlineApp){
			"":                      func(*offlineApp) {},
			", after a kill":        func(a *offlineApp) { a.dies(); a.uploads(false) },
			", after the uploads":   (*offlineApp).uploadsAll,
			", closed before those": nil,
		} {
			if when != "" && name != "writes" {
				continue
			}
			t.Run(name+when, func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					fh := a.savedOverOpen()
					if before != nil {
						before(a)
					}
					if strings.Contains(when, "kill") { // the new mount gives out new handles
						var st uint32
						if st, fh = a.c.lookup("/" + macHidden); st != stOK {
							t.Fatal(st)
						}
					}
					change(a, fh)
					if got := a.onServerNow("x"); got != nil && !bytes.Equal(got, stayNew) {
						t.Errorf("a teammate reads %d bytes at x: neither the save (%d) nor nothing", len(got), len(stayNew))
					}
					if before == nil {
						a.closesOld()
					}
					a.uploadsAll()
					a.serverAt("after the uploads", "x", stayNew)
					if before != nil {
						if name == "writes" {
							if st, got := a.c.readBy(fh); st != stOK || !bytes.Equal(got, stayLate) {
								t.Errorf("the program reads %d bytes of its file, status %d; it wrote %d", len(got), st, len(stayLate))
							}
						}
						a.closesOld()
					}
					a.ends(map[string][]byte{"x": stayNew})
				})
			})
		}
	}
}

// The same in the half second of a hold: a deleted file is written into.
func TestAWriteIntoADeletedOpenFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.hides("x")
		a.ok("the late write", a.c.fill(fh, stayLate))
		a.serverAt("after the write", "x", nil)
		if st, got := a.c.readBy(fh); st != stOK || !bytes.Equal(got, stayLate) {
			t.Errorf("the program reads %d bytes, status %d", len(got), st)
		}
		a.closesOld()
		a.ends(map[string][]byte{})
	})
}

// A program writes into x in place, and at once another one saves x by rename. The write
// is this Mac's own: no conflict copy.
func TestAWriteInPlaceJustBeforeTheSave(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		if st := a.c.writeOnceAt(fh, 100, []byte("of this Mac")); st != stOK {
			t.Fatal(st)
		}
		a.uploads(false)
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.hides("x")
		a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
		a.closesOld()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The program closes the old file, or a delete of it that waited is done, while the
// upload of the save is about to take the name. The close waits for that step of the
// upload (removeHiddenName), so it runs beside it here.
func TestTheOldFileIsClosedDuringTheUpload(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		var once sync.Once
		was := drainPreReplaceHook
		t.Cleanup(func() { drainPreReplaceHook = was })
		st := make(chan uint32, 1)
		drainPreReplaceHook = func(string) {
			once.Do(func() { go func() { st <- a.c.remove("/" + macHidden) }() })
		}
		a.uploads(true)
		a.send()
		if got := <-st; got != stOK {
			t.Errorf("the close: %d", got)
		}
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The program closes the old file after the upload of the save has looked at it, and
// before the rename that takes its name. The close moves the change time, and juicefs
// compares that inside the rename: the save became a conflict copy of this Mac's own
// close. The close waits for that step of the upload now. A teammate's change in the
// same moment, which keeps the number, the length and the date, still stays. (The
// folder that stands for the mount in these tests does not compare inside a rename.)
func TestTheCloseOfTheOldFileWaitsForTheInstall(t *testing.T) {
	theirs := patternedPayload(len(stayOld), 31)
	for name, tc := range map[string]struct {
		start    func(*testing.T) *offlineApp
		teammate bool
	}{
		"mount":                       {startOfflineApp, false},
		"direct":                      {startOfflineDirectApp, false},
		"direct, a teammate's change": {startOfflineDirectApp, true},
	} {
		t.Run(name, func(t *testing.T) {
			a := tc.start(t)
			a.savedOverOpen()
			t.Cleanup(func() { betweenLookAndRename = nil })
			closed := make(chan uint32, 1)
			var looks, inside atomic.Int32
			betweenLookAndRename = func(metadata.FileNow) {
				if looks.Add(1) != 1 {
					return
				}
				if tc.teammate {
					a.cl.mu.Lock()
					ino, _ := a.cl.resolveInoLocked("x")
					attr := a.cl.attrs[ino]
					attr.Ctime = time.Now().UnixNano()
					a.cl.attrs[ino], a.cl.data[ino] = attr, bytes.Clone(theirs)
					a.cl.mu.Unlock()
				}
				go func() { closed <- a.c.remove("/" + macHidden) }()
				for end := time.Now().Add(150 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) { // less than drainFinishWait
					if !slices.Contains(a.serverNames(""), macHidden) {
						inside.Add(1)
						break
					}
				}
			}
			a.uploads(true)
			a.send()
			select {
			case st := <-closed:
				if later := strings.Count(strings.Join(a.c.log, "\n"), fmt.Sprintf("-> %d ", stJukebox)); st != stOK || later != 0 {
					t.Errorf("the close of the old file: %d, and %d times \"try later\": %s", st, later, a.c.log)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the close of the old file does not end")
			}
			if tc.teammate {
				a.beside("x", theirs, stayNew)
			} else {
				a.ends(map[string][]byte{"x": stayNew})
			}
			if inside.Load() != 0 {
				t.Error("the close changed the file between the look and the rename")
			}
			if n := looks.Load(); n == 0 || !tc.teammate && a.cl != nil && n != 1 {
				t.Errorf("%d renames over a file that was looked at", n)
			}
			if names := a.holdRecords(); len(names) != 0 {
				t.Errorf("records are left of %q", names)
			}
		})
	}
}

// An operation on the name failed, and nobody knows its outcome: the name is refused for
// good. The close of the old file is done all the same.
func TestTheCloseOfTheOldFileAtARefusedName(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		c := &a.srv.Handler().namespace
		op := c.begin([]string{"x"})
		if op == nil {
			t.Fatal("the name is not free")
		}
		op.poison, op.settle = true, func() error { return errors.New("the server does not answer") }
		op.finish(errors.New("the answer of the server was lost"))
		op.fails(2 * settleGrace)
		if err := c.refusal("x"); !errors.Is(err, syscall.EIO) {
			t.Fatalf("the name is refused with %v", err)
		}
		a.c.log = nil
		a.closesOld()
		if names := a.serverNames(""); slices.Contains(names, macHidden) || strings.Contains(strings.Join(a.c.log, "\n"), fmt.Sprintf("-> %d ", stJukebox)) {
			t.Errorf("the server has %q after the close: %s", names, a.c.log)
		}
		a.serverAt("after the close", "x", stayOld)
		c.mu.Lock()
		delete(c.active, op)
		c.signalLocked()
		c.mu.Unlock()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The other way round: the upload comes while the close has the name. It goes back, and
// is tried again after the close.
func TestTheUploadWaitsForTheCloseOfTheOldFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		was := tellUnlink
		t.Cleanup(func() { tellUnlink = was })
		var asked atomic.Int32
		tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
			if name == macHidden && asked.Add(1) == 1 {
				a.uploads(true)
				for end := time.Now().Add(150 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
					a.send()
				}
				if !bytes.Equal(a.onServerNow("x"), stayOld) {
					t.Error("the upload took the name while the close changed the file")
				}
			}
			return was(h, what, parent, name, fields...)
		}
		a.closesOld()
		if asked.Load() == 0 {
			t.Error("the close did not ask juicefs")
		}
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// A file is deleted while it is open, the link goes, and something new gets its name on
// this Mac. When the link is back that is what the server has there.
func TestSomethingNewWithoutALinkAtAHeldName(t *testing.T) {
	jfs := func(a *offlineApp) *juiceFS { return &juiceFS{handler: a.srv.Handler()} }
	for name, tc := range map[string]struct {
		makes func(a *offlineApp)
		want  []byte
	}{
		"a new file":                 {func(a *offlineApp) { a.steps(stepSave("x", stayNew)) }, stayNew},
		"a save by rename":           {func(a *offlineApp) { a.steps(stepSave("x.tmp", stayNew), stepMove("x.tmp", "x")) }, stayNew},
		"another file of the server": {func(a *offlineApp) { a.steps(stepMove("q", "x")) }, stayOther},
		"a folder": {func(a *offlineApp) {
			if st := a.c.mkdir("/x"); st != stOK {
				a.t.Fatal(st)
			}
		}, nil},
		"a link": {func(a *offlineApp) {
			if err := jfs(a).Symlink("target", "x"); err != nil {
				a.t.Fatal(err)
			}
		}, nil},
	} {
		for _, killed := range []bool{false, true} {
			what := name
			if killed {
				what += ", and the app dies"
			}
			t.Run(what, func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					want := map[string][]byte{"x": tc.want}
					if name == "another file of the server" {
						a.onServer("/q", stayOther)
						a.known("q")
					}
					a.openOld("x")
					a.hides("x")
					a.offline()
					tc.makes(a)
					if killed {
						a.dies()
					}
					var deleted atomic.Int32
					onRemove := func(name string) {
						if name == "x" {
							deleted.Add(1)
						}
					}
					a.onRemove.Store(&onRemove)
					a.online()
					a.noHold()
					if save := strings.HasSuffix(name, "file") || strings.HasPrefix(name, "a save"); save && deleted.Load() != 0 {
						t.Error("x is deleted first: teammates have no x until the upload")
					}
					a.closesOld()
					if tc.want != nil {
						a.ends(want)
						return
					}
					// ends reads files. The name has to be the folder or the link, alone.
					untilTrue(t, "the server has the new one alone", func() bool {
						a.send()
						return slices.Equal(a.serverNames(""), []string{"x"}) && !bytes.Equal(a.onServerNow("x"), stayOld)
					})
				})
			})
		}
	}
}

// No call goes to a server that is not there, however long the hold waits.
func TestAHoldWithoutALinkAsksNobody(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		a.offline()
		time.Sleep(20 * time.Millisecond) // a call that was on its way
		calls, asked := a.calls.Load(), a.asked.Load()
		time.Sleep(3 * hiddenHoldFor)
		if n := a.calls.Load() - calls; n != 0 {
			t.Errorf("%d calls to the dead server", n)
		}
		if n := a.asked.Load() - asked; n != 0 {
			t.Errorf("the dead server was asked %d times", n)
		}
		a.online()
		untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
	})
}

// The server does not answer for some seconds, and the app does not know. The delete is
// tried again, and this Mac does not list the file meanwhile.
func TestADeletedOpenFileAndAShortCut(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		a.link(false)
		for end := time.Now().Add(3 * hiddenHoldFor); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			if a.store.LookupByPath("x") != nil {
				t.Fatal("this Mac lists the deleted x")
			}
		}
		a.link(true)
		untilTrue(t, "x is gone on the server", func() bool { return a.onServerNow("x") == nil })
	})
}

// A folder read brings the name back into this Mac's list in the hold. It goes with the
// file.
func TestTheRowOfADeletedOpenFileGoes(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		h := a.srv.Handler()
		fi, ok := h.lstatRel(metrics.FUSESrcForeground, "x", 2*time.Second)
		if !ok || fi == nil {
			t.Fatal("the server has no x")
		}
		if applied, err := h.store.InsertFromFeed(h.volumeEntry("x", fi)); err != nil || !applied {
			t.Fatalf("x is not listed again: %v %v", applied, err)
		}
		a.noHold()
		if a.store.LookupByPath("x") != nil {
			t.Error("this Mac lists the deleted x")
		}
	})
}

// A teammate gives the folder above another name in the hold.
func TestATeammateRenamesTheFolderOfADeletedOpenFile(t *testing.T) {
	t.Run("nobody has told this Mac", func(t *testing.T) {
		a := startOfflineApp(t)
		if st := a.c.mkdir("/d"); st != stOK {
			t.Fatal(st)
		}
		a.openOld("d/x")
		a.hides("d/x")
		if err := os.Rename(filepath.Join(a.nas, "d"), filepath.Join(a.nas, "e")); err != nil {
			t.Fatal(err)
		}
		a.noHold()
		if names := a.serverNames("e"); !slices.Equal(names, []string{macHidden}) {
			t.Errorf("the server's folder e has %q, want only the hidden file", names)
		}
	})
	t.Run("the folder is gone", func(t *testing.T) {
		a := startOfflineApp(t)
		if st := a.c.mkdir("/d"); st != stOK {
			t.Fatal(st)
		}
		a.openOld("d/x")
		a.hides("d/x")
		k := a.srv.Handler().heldName("d/x")
		h := &a.srv.Handler().hidden
		h.mu.Lock()
		k.lost = time.Now().Add(-hiddenFolderFor) // it was looked for long enough
		h.mu.Unlock()
		if err := os.RemoveAll(filepath.Join(a.nas, "d")); err != nil {
			t.Fatal(err)
		}
		a.noHold()
	})
}

// A teammate changes the file inside after it got its hidden name, and keeps the length
// and the date. Nobody here has seen that: the version stays.
func TestATeammateChangesTheFileOfAnOpenProgram(t *testing.T) {
	theirs := patternedPayload(len(stayOld), 31)
	change := func(a *offlineApp) {
		time.Sleep(20 * time.Millisecond) // the clock of file times has steps
		overwrite(a.t, filepath.Join(a.nas, "x"), theirs, true)
	}
	t.Run("a save waits", func(t *testing.T) {
		a := startOfflineApp(t)
		a.savedOverOpen()
		change(a)
		a.closesOld()
		a.uploads(true)
		a.beside("x", theirs, stayNew)
	})
	t.Run("a save waits, and the file is open until the end", func(t *testing.T) {
		a := startOfflineApp(t)
		a.savedOverOpen()
		change(a)
		a.uploadsAll()
		a.closesOld()
		a.beside("x", theirs, stayNew)
	})
	t.Run("no save comes", func(t *testing.T) {
		a := startOfflineApp(t)
		a.openOld("x")
		a.hides("x")
		change(a)
		a.noHold()
		a.serverAt("after the hold", "x", theirs)
		a.closesOld()
		a.serverAt("after the close", "x", theirs)
		if names := a.serverNames(""); !slices.Equal(names, []string{"x"}) {
			t.Errorf("the server has %q", names)
		}
	})
}

// The save's upload replaces the old file before the server hears that the program has
// closed it, without a link. Only this Mac changed anything.
func TestTheUploadComesBeforeTheWaitingClose(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		a.offline()
		a.steps(stepRemove(macHidden))
		moves, _ := a.spool.Meta().WaitingMoves()
		if len(moves) != 1 {
			t.Fatalf("%d records of the close", len(moves))
		}
		if err := a.spool.putMoves(nil, moves[0].File.Ino); err != nil { // it is known a moment later
			t.Fatal(err)
		}
		a.uploads(true)
		a.online()
		untilTrue(t, "the upload ends", func() bool { a.send(); return bytes.Equal(a.onServerNow("x"), stayNew) })
		if err := a.spool.putMoves(moves); err != nil {
			t.Fatal(err)
		}
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// What teammates hear. The hidden rename is none of theirs: it would take x from their
// lists. The end of a hold without a save is a delete.
func TestWhatTeammatesHearOfAHiddenName(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		heard := a.hearsEvents()
		a.hides("x")
		for _, evt := range heard() {
			if evt.Path == "x" || evt.OldPath == "x" {
				t.Errorf("in the hold teammates hear %s of x (%q -> %q)", evt.Op, evt.OldPath, evt.Path)
			}
		}
		a.noHold()
		if !slices.ContainsFunc(heard(), func(evt metadata.MetadataEvent) bool { return evt.Op == "delete" && evt.Path == "x" }) {
			t.Error("nobody tells the teammates that x is deleted")
		}
	})
}

// Something is created at the name in the hold, with a link: the name is free first.
func TestANewFileRightAfterTheDeleteOfAnOpenFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.hides("x")
		a.uploads(true)
		f, err := (&juiceFS{handler: a.srv.Handler()}).Create("x")
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
		a.serverAt("after the create", "x", nil)
		a.ok("the new file", a.c.save("/x", stayNew))
		a.readsOld("after the new file", fh)
		a.closesOld()
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The server makes the second name, and its answer is lost.
func TestTheAnswerOfTheSecondNameIsLost(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		link := mountLink
		t.Cleanup(func() { mountLink = link })
		mountLink = func(from, to string) error { return errors.Join(syscall.EIO, link(from, to)) }
		if a.cl != nil {
			a.cl.linkAnswer.Store(true)
		}
		fh := a.openOld("x")
		a.uploads(false)
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.hides("x")
		if a.srv.Handler().heldName("x") == nil {
			t.Fatal("x is not held")
		}
		a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
		a.readsOld("after the save", fh)
		a.closesOld()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// Link loses its answer when the test asks for it.
func (c *cutClient) Link(ctx context.Context, ino, parent uint64, name string) (wire.Attr, error) {
	attr, err := c.pubDoorClient.Link(ctx, ino, parent, name)
	if c.linkAnswer.Load() {
		return wire.Attr{}, syscall.EIO
	}
	return attr, err
}

// Another file has the hidden name on the server, left by a client that died. The
// rename takes it, as it always did.
func TestTheHiddenNameIsTaken(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.teammate(macHidden, stayTheirs)
		a.hides("x")
		a.serverAt("after the hidden rename", "x", nil)
		a.readsOld("after the hidden rename", fh)
	})
}

// A file gets a name that looks like a hidden one in another folder. No NFS client does
// that for an open file: it is a rename.
func TestAHiddenNameInAnotherFolderIsARename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		if st := a.c.mkdir("/d"); st != stOK {
			t.Fatal(st)
		}
		a.openOld("d/x")
		a.ok("the rename", a.c.rename("/d/x", "/"+macHidden))
		if names := a.serverNames("d"); len(names) != 0 {
			t.Errorf("the server's folder d has %q", names)
		}
		a.serverAt("after the rename", macHidden, stayOld)
	})
}

// The save's rename comes, and has to wait for something that the server still does with
// its names. It is answered "try later", and the hold waits for it.
func TestTheHoldWaitsForASaveThatIsToldToComeBack(t *testing.T) {
	for name, rename := range map[string]func(a *offlineApp) error{
		"NFS": func(a *offlineApp) error {
			if st := a.c.renameStatus("/x.tmp", "/x"); st != stOK {
				return syscall.Errno(st)
			}
			return nil
		},
		"in the app": func(a *offlineApp) error { return (&juiceFS{handler: a.srv.Handler()}).Rename("x.tmp", "x") },
	} {
		t.Run(name, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				a.uploads(false)
				a.ok("the save", a.c.save("/x.tmp", stayNew))
				a.hides("x")
				waits := metadata.WaitingMove{File: metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: 987654, MtimeNs: 1, Len: 1},
					Shown: "x.tmp", Places: []string{"x.tmp"}, To: "other"}
				busy := a.srv.Handler().namespace.begin([]string{"other"}) // the uploader cannot settle it
				if busy == nil {
					t.Fatal("the name is busy already")
				}
				if err := a.spool.putMoves([]metadata.WaitingMove{waits}); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- rename(a) }()
				time.Sleep(3 * hiddenHoldFor)
				a.serverAt("while the rename waits", "x", stayOld)
				if err := a.spool.putMoves(nil, waits.File.Ino); err != nil {
					t.Fatal(err)
				}
				busy.finish(nil)
				if err := <-done; err != nil {
					a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
				}
				a.serverAt("after the rename", "x", stayOld)
				a.closesOld()
				a.uploads(true)
				a.ends(map[string][]byte{"x": stayNew})
			})
		})
	}
}

// The upload of the save under its temporary name has put its file on the server, and
// nobody has heard it yet, when the save's rename comes. The held file goes first, and
// the rename takes the file along.
func TestTheUploadOfTheSaveBeganBeforeItsRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.begunUpload("x.tmp", nil)
		a.uploads(false)
		a.online()
		a.hides("x")
		a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
		a.readsOld("after the save", fh)
		a.closesOld()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The same, and the upload begins in the moment between the look before the rename and the
// rename itself.
func TestTheUploadOfTheSaveBeginsInsideItsRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.begunUpload("x.tmp", nil)
		a.uploads(false)
		a.online()
		a.hides("x")
		h := a.srv.Handler()
		jfs := &juiceFS{handler: h}
		if _, err := runNamespaceOperation(h, []string{"x.tmp", "x"}, func(op *namespaceOperation) (struct{}, error) {
			return struct{}{}, jfs.renameOnce("x.tmp", "x", op)
		}, nil); err != nil {
			t.Fatal(err)
		}
		a.closesOld()
		a.uploads(true)
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// The program closes the old file, and the app dies before the upload of the save. The
// close moved the change time of the file that the save replaces; that is still known.
func TestTheCloseOfTheOldFileIsKnownAfterAKill(t *testing.T) {
	for name, closes := range map[string]func(a *offlineApp){
		"with a link": (*offlineApp).closesOld,
		"without a link": func(a *offlineApp) {
			a.offline()
			a.steps(stepRemove(macHidden))
			a.online()
			untilTrue(a.t, "the hidden name goes", func() bool { a.send(); return a.spool.movesWaiting() == 0 })
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.savedOverOpen()
				time.Sleep(20 * time.Millisecond) // the clock of file times has steps
				closes(a)
				a.dies()
				a.ends(map[string][]byte{"x": stayNew})
			})
		})
	}
}

// A date that a program gives the old file without a link is for the old file. Dates and
// rights wait for the names of the Linux client only (attrsWait).
func TestADateOfTheOldFileWithoutALink(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.uploads(false)
		a.ok("the save", a.c.save("/x.tmp", stayNew) && a.c.rename("/x", "/"+linuxHidden) && a.c.rename("/x.tmp", "/x"))
		a.offline()
		a.setDate(linuxHidden, time.Unix(1_600_000_000, 0))
		a.online()
		a.uploads(true)
		untilTrue(t, "the server has the date", func() bool { a.send(); return a.store.CountWaitingAttrs() == 0 })
		if st := a.c.remove("/" + linuxHidden); st != stOK {
			t.Errorf("the close of the old file: %d", st)
		}
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// This Mac's list has a date for x that is some moments behind the server's, as after its
// own writes in place. The delete of the open file still goes through.
func TestADeletedOpenFileWithADateThatIsBehind(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		row := *a.store.LookupByPath("x")
		row.Mtime = row.Mtime.Add(-10 * time.Second)
		if err := a.store.Insert(&row); err != nil {
			t.Fatal(err)
		}
		a.hides("x")
		a.noHold()
		a.serverAt("after the hold", "x", nil)
	})
}

// The unlink is refused once, for a change of the file that nobody sees at the next look.
// It is made then.
func TestTheDeleteIsMadeAgainAfterARefusal(t *testing.T) {
	a := startOfflineApp(t)
	a.openOld("x")
	remove := mountRemove
	t.Cleanup(func() { mountRemove = remove })
	var once sync.Once
	mountRemove = func(name string) (err error) {
		if filepath.Base(name) == "x" {
			once.Do(func() { err = &os.PathError{Op: "remove", Path: name, Err: syscall.EBUSY} })
		}
		if err != nil {
			return err
		}
		return remove(name)
	}
	a.hides("x")
	a.noHold()
	a.serverAt("after the hold", "x", nil)
}

// A teammate changes the file in the hold, and the app dies before the hold ends.
func TestATeammateChangesAHeldFileAndTheAppDies(t *testing.T) {
	a := startOfflineApp(t)
	a.openOld("x")
	a.hides("x")
	time.Sleep(20 * time.Millisecond) // the clock of file times has steps
	theirs := patternedPayload(len(stayOld), 31)
	overwrite(t, filepath.Join(a.nas, "x"), theirs, true)
	a.dies()
	a.noHold()
	a.serverAt("after the hold", "x", theirs)
}

// The hold comes while the upload of a save at its name is about to look at the server.
// The upload goes back, and takes the held file at the next round.
func TestAnUploadGoesBackForAHold(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		h := a.srv.Handler()
		k := h.heldName("x")
		h.hidden.mu.Lock()
		h.endLocked(k)
		h.hidden.mu.Unlock()
		a.offline()
		a.steps(stepSave("x", stayNew))
		var once sync.Once
		drainPreOpenHook = func(row *metadata.SpoolRow) {
			if row.NFSPath == "x" {
				once.Do(func() { h.addHold(k, time.Hour) })
			}
		}
		t.Cleanup(func() { drainPreOpenHook = nil })
		a.online()
		a.uploadsAll()
		a.closesOld()
		a.ends(map[string][]byte{"x": stayNew})
	})
}

// A teammate's file at the name ends everything that this Mac knows of the two names.
func TestNothingIsLeftOfAHoldAfterATeammatesSave(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		a.teammate("x", stayTheirs)
		a.noHold()
		if got := a.holdRecords(); len(got) != 0 {
			t.Errorf("still written down: %q", got)
		}
	})
}

// The server refuses the delete for good. The hold ends so it does not keep the uploads,
// while shared tracking stays until the program closes the hidden name.
func TestTheServerRefusesTheDeleteOfAHeldFile(t *testing.T) {
	a := startOfflineApp(t)
	a.openOld("x")
	remove := mountRemove
	t.Cleanup(func() { mountRemove = remove })
	var asked atomic.Int32
	mountRemove = func(name string) error {
		if filepath.Base(name) == "x" {
			asked.Add(1)
			return &os.PathError{Op: "remove", Path: name, Err: unix.EPERM}
		}
		return remove(name)
	}
	a.hides("x")
	a.noHold()
	if n := asked.Load(); n != sentTries {
		t.Errorf("the server was asked %d times", n)
	}
	if got := a.holdRecords(); !slices.Equal(got, []string{"x"}) {
		t.Errorf("shared record while open: %q, want [\"x\"]", got)
	}
	a.closesOld()
	if got := a.holdRecords(); len(got) != 0 {
		t.Errorf("still written down after close: %q", got)
	}
}

func peerEditInPlace(t *testing.T, a *offlineApp, rel string, b []byte, keepMtime bool) {
	t.Helper()
	time.Sleep(20 * time.Millisecond)
	if a.cl == nil {
		overwrite(t, filepath.Join(a.nas, rel), b, keepMtime)
		return
	}
	c := a.cl
	c.mu.Lock()
	defer c.mu.Unlock()
	ino, ok := c.resolveInoLocked(rel)
	if !ok {
		t.Fatalf("resolve %s failed", rel)
	}
	st := c.attrs[ino]
	st.Ctime = time.Now().UnixNano()
	if !keepMtime {
		st.Mtime = st.Ctime
	}
	st.Size = uint64(len(b))
	c.attrs[ino] = st
	c.data[ino] = bytes.Clone(b)
}

func assertServerHasBytes(t *testing.T, a *offlineApp, b []byte) {
	t.Helper()
	names, read := a.server()
	for _, n := range names {
		if bytes.Equal(read(n), b) {
			return
		}
	}
	t.Errorf("lost %d peer bytes: x=%d names=%q", len(b), len(a.onServerNow("x")), names)
}

type unlinkWireBridge struct {
	*dClient
	v *vfs.VFS
}

func (b *unlinkWireBridge) Control(ctx context.Context, cmd uint32, body []byte) ([]byte, error) {
	reply, s := b.v.HandleJMControl(ctx, cmd, body)
	if s != 0 {
		return nil, s
	}
	return reply, nil
}

// Atomic conditional unlink (message 1112 what=3) end-to-end against real JuiceFS VFS + Redis:
// matching file is removed, while changed, replaced, and helper-restart cases fail closed with EBUSY.
func TestUnlinkIfWireEndToEnd(t *testing.T) {
	addr := os.Getenv("JM_UNLINK_TEST_REDIS_URL")
	if addr == "" {
		addr = os.Getenv("REVIEW_REDIS")
	}
	if addr == "" {
		t.Skip("JM_UNLINK_TEST_REDIS_URL not set")
	}
	ctx := meta.Background()
	m := meta.NewClient(addr, meta.DefaultConf())
	if err := m.Init(&meta.Format{Name: "unlinkif309", UUID: "unlinkif309", BlockSize: 4096}, true); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Load(false); err != nil {
		t.Fatal(err)
	}
	must := func(st syscall.Errno) {
		if st != 0 {
			t.Fatal(st)
		}
	}
	for i, mode := range []string{"match", "changed", "new-file", "restart"} {
		t.Run(mode, func(t *testing.T) {
			name := fmt.Sprintf("cut %d.mov", i)
			var x, other meta.Ino
			var a meta.Attr
			must(m.Mknod(ctx, 1, name, meta.TypeFile, 0644, 0, 0, "", &x, &a))
			must(m.Truncate(ctx, x, 0, 5678, &a, true))
			must(m.Link(ctx, x, 1, fmt.Sprintf(".nfs.2005111e.%04d", i), &a))
			must(m.SetAttr(ctx, x, meta.SetAttrMtime, 0, &meta.Attr{Mtime: 1700000000, Mtimensec: 345678912}))
			must(m.GetAttr(ctx, x, &a))
			st := engineUnixStat(wireAttrToEngineMetaAttr(wire.Attr{
				Type: 1, Inode: uint64(x), Mode: 0644, Nlink: a.Nlink, Size: a.Length,
				Mtime: a.Mtime*1e9 + int64(a.Mtimensec), Ctime: a.Ctime*1e9 + int64(a.Ctimensec),
			}))
			b := &unlinkWireBridge{&dClient{control: true, writes: true}, &vfs.VFS{Meta: m}}
			src := newDSource(b, enginehost.Status{})
			e := newDirectEngine(src)
			defer e.Close()
			h := &JuiceMountHandler{engine: e}
			switch mode {
			case "new-file", "restart":
				must(m.Mknod(ctx, 1, "other", meta.TypeFile, 0644, 0, 0, "", &other, &meta.Attr{}))
				must(m.Rename(ctx, 1, "other", 1, name, 0, new(meta.Ino), new(meta.Attr)))
				if mode == "restart" {
					fresh := meta.NewClient(addr, meta.DefaultConf())
					if _, err := fresh.Load(false); err != nil {
						t.Fatal(err)
					}
					src.mu.Lock()
					src.cl = &unlinkWireBridge{&dClient{control: true, writes: true}, &vfs.VFS{Meta: fresh}}
					src.mu.Unlock()
					e.bump()
				}
			case "changed":
				must(m.SetAttr(ctx, x, meta.SetAttrMode, 0, &meta.Attr{Mode: 0600}))
			}
			err := h.unlinkOnly(1, name, fileNow(&st))
			var at meta.Ino
			lookup := m.Lookup(ctx, 1, name, &at, &meta.Attr{}, false)
			t.Logf("unlink=%v lookup=%v inode=%d peer=%d", err, lookup, at, other)
			if mode == "match" {
				if err != nil || lookup != syscall.ENOENT {
					t.Error("valid unlink failed")
				}
			} else if !errors.Is(err, syscall.EBUSY) || lookup != 0 || (other != 0 && at != other) {
				t.Error("changed/replaced file was NOT protected")
			}
		})
	}
}

// Teammate edits x in place BEFORE the hard link (both delete and save).
func TestTeammateEditsBeforeHiddenLink(t *testing.T) {
	for _, save := range []bool{false, true} {
		name := "delete"
		if save {
			name = "save"
		}
		t.Run(name, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				a.uploads(false)
				if save {
					a.ok("new", a.c.save("/x.tmp", stayNew))
				}
				peer := stayTheirs
				if save {
					peer = patternedPayload(len(stayOld), 31)
				}
				peerEditInPlace(t, a, "x", peer, save)
				a.hides("x")
				if save {
					a.ok("new rename", a.c.rename("/x.tmp", "/x"))
				}
				a.noHold()
				a.closesOld()
				a.uploadsAll()
				assertServerHasBytes(t, a, peer)
			})
		})
	}
}

// Teammate edits x in place DURING removeHiddenName (between lookNow and unlink of .nfs...).
func TestTeammateEditsInsideHiddenClose(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		peer := patternedPayload(len(stayOld), 31)
		var once sync.Once
		f := func(n string) {
			if n == macHidden {
				once.Do(func() { peerEditInPlace(t, a, "x", peer, true) })
			}
		}
		a.onRemove.Store(&f)
		a.closesOld()
		a.onRemove.Store(nil)
		a.serverAt("right after close", "x", peer)
		a.uploadsAll()
		assertServerHasBytes(t, a, peer)
	})
}

// Already-uploaded save over a held open file preserves upper-bound ctime check.
func TestUploadedSaveOverHeldOpenFileKeepsTeammateEdit(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.ok("save tmp", a.c.save("/x.tmp", stayNew))
		a.uploadsAll() // x.tmp is now a server file (save.waits == false)
		a.hides("x")   // heldFile created with negative CtimeNs
		peer := patternedPayload(len(stayOld), 33)
		peerEditInPlace(t, a, "x", peer, true) // same length and mtime, newer ctime
		a.ok("rename uploaded tmp over x", a.c.rename("/x.tmp", "/x"))
		a.closesOld()
		assertServerHasBytes(t, a, peer)
	})
}

// A transient tellUnlink failure on close (.nfs...) retries instead of dropping the hold
// and resurrecting deleted x forever.
func TestHiddenFirstTransientFailureOnCloseDoesNotResurrectFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.hides("x")
		var failedOnce atomic.Bool
		orig := tellUnlink
		t.Cleanup(func() { tellUnlink = orig })
		tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
			if name == "x" && what == unlinkExpectNow && failedOnce.CompareAndSwap(false, true) {
				return errControlLost
			}
			return orig(h, what, parent, name, fields...)
		}
		a.closesOld()
		a.noHold()
		time.Sleep(700 * time.Millisecond)
		a.serverAt("after close with 1 transient tellUnlink failure", "x", nil)
	})
}

// Folder renamed and recreated with teammate's d/x (both after-control on FUSE and before-look on both engines).
func TestReusedFolderAfterRenameProtectsTeammateAndRemovesOld(t *testing.T) {
	t.Run("after-control-fuse", func(t *testing.T) {
		a := startOfflineApp(t)
		if st := a.c.mkdir("/d"); st != stOK {
			t.Fatal(st)
		}
		a.openOld("d/x")
		a.hides("d/x")
		var once sync.Once
		swap := func(n string) {
			if n == "x" {
				once.Do(func() {
					d := filepath.Join(a.nas, "d")
					if err := os.Rename(d, filepath.Join(a.nas, "e")); err != nil {
						t.Error(err)
					}
					if err := os.Mkdir(d, 0755); err != nil {
						t.Error(err)
					}
					if err := os.WriteFile(filepath.Join(d, "x"), stayTheirs, 0644); err != nil {
						t.Error(err)
					}
				})
			}
		}
		a.onRemove.Store(&swap)
		a.noHold()
		a.onRemove.Store(nil)
		a.serverAt("peer", "d/x", stayTheirs)
		a.serverAt("old", "e/x", nil)
	})
	t.Run("before-look", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			if st := a.c.mkdir("/d"); st != stOK {
				t.Fatal(st)
			}
			a.openOld("d/x")
			a.hides("d/x")
			if a.cl == nil {
				d := filepath.Join(a.nas, "d")
				if err := os.Rename(d, filepath.Join(a.nas, "e")); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(d, 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(d, "x"), stayTheirs, 0644); err != nil {
					t.Fatal(err)
				}
			} else {
				c := a.cl
				c.mu.Lock()
				dIno := c.children[1]["d"]
				delete(c.children[1], "d")
				c.children[1]["e"] = dIno
				c.next++
				newD := c.next
				c.attrs[newD] = wire.Attr{Type: 2, Inode: newD, Mode: 0755, Nlink: 2}
				c.children[1]["d"] = newD
				c.children[newD] = map[string]uint64{}
				c.next++
				newX := c.next
				now := time.Now().UnixNano()
				c.attrs[newX] = wire.Attr{Type: 1, Inode: newX, Mode: 0644, Nlink: 1, Size: uint64(len(stayTheirs)), Mtime: now, Ctime: now}
				c.data[newX] = bytes.Clone(stayTheirs)
				c.children[newD]["x"] = newX
				c.mu.Unlock()
			}
			a.noHold()
			a.serverAt("peer", "d/x", stayTheirs)
			a.serverAt("old", "e/x", nil)
		})
	})
}

// Late write into hidden handle AFTER teammate edits x in place never overwrites teammate's x
// and never spins on JUKEBOX when shrunk.
func TestLateWriteAfterTeammateInPlaceEdit(t *testing.T) {
	for _, sameSize := range []bool{false, true} {
		label := "diff-size"
		if sameSize {
			label = "same-size"
		}
		t.Run(label, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				fh := a.savedOverOpen()
				peer := stayTheirs
				if sameSize {
					peer = patternedPayload(len(stayOld), 37)
				}
				peerEditInPlace(t, a, "x", peer, false)
				start := time.Now()
				a.c.end = start.Add(2 * time.Second)
				wrote := a.c.fill(fh, stayLate)
				elapsed := time.Since(start)
				a.c.end = time.Time{}
				if wrote {
					t.Errorf("late write into shared inode succeeded after teammate edit; x_len=%d", len(a.onServerNow("x")))
				}
				if elapsed >= 1500*time.Millisecond {
					t.Errorf("late write spun for %v instead of failing cleanly", elapsed)
				}
				a.closesOld()
				a.uploadsAll()
				assertServerHasBytes(t, a, peer)
			})
		})
	}
}

// Giving up after repeated refusals keeps k in shared while x and .nfs... remain linked,
// so late writes cannot bypass ownFileFirst and expose bytes at x.
func TestRefusalsKeepSharedTracking(t *testing.T) {
	was := hiddenRefuseFor
	hiddenRefuseFor = 0 // test giving up on ENOSPC without waiting a minute
	t.Cleanup(func() { hiddenRefuseFor = was })
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		var block atomic.Bool
		block.Store(true)
		if a.cl == nil {
			remove := mountRemove
			t.Cleanup(func() { mountRemove = remove })
			mountRemove = func(n string) error {
				if filepath.Base(n) == "x" && block.Load() {
					return &os.PathError{Op: "remove", Path: n, Err: syscall.ENOSPC}
				}
				return remove(n)
			}
		} else {
			f := func(n string) {
				if n == "x" && block.Load() {
					a.cl.mu.Lock()
					a.cl.writeErr = syscall.ENOSPC
					a.cl.mu.Unlock()
				}
			}
			a.onRemove.Store(&f)
			t.Cleanup(func() {
				block.Store(false)
				a.onRemove.Store(nil)
				a.cl.mu.Lock()
				a.cl.writeErr = nil
				a.cl.mu.Unlock()
			})
		}
		a.hides("x")
		a.noHold()
		// While server still refuses, a late write must be refused and must NOT corrupt x.
		a.c.end = time.Now().Add(time.Second)
		if a.c.fill(fh, stayLate) {
			t.Errorf("late write succeeded while x is still linked under ENOSPC")
		}
		a.c.end = time.Time{}
		if bytes.Equal(a.onServerNow("x"), stayLate) {
			t.Errorf("x exposes %d late bytes while ENOSPC persists, records=%v", len(stayLate), a.holdRecords())
		}
		// Once ENOSPC clears, ownFileFirst unlinks x first and the late write succeeds safely.
		block.Store(false)
		if a.cl != nil {
			a.cl.mu.Lock()
			a.cl.writeErr = nil
			a.cl.mu.Unlock()
		}
		a.ok("late after recovery", a.c.fill(fh, stayLate))
		if a.onServerNow("x") != nil {
			t.Errorf("x still exists after ownFileFirst separated it (%d bytes)", len(a.onServerNow("x")))
		}
		a.closesOld()
	})
}

// errControlUnsupported fails closed instead of falling back to unconditional unlink.
func TestUnsupportedControlFailsClosed(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		no := error(errControlUnsupported)
		a.noWord.Store(&no)
		var once sync.Once
		f := func(n string) {
			if n == "x" {
				once.Do(func() { a.teammate("x", stayTheirs) })
			}
		}
		a.onRemove.Store(&f)
		a.hides("x")
		time.Sleep(800 * time.Millisecond)
		// While unsupported, x is left untouched (neither old nor teammate deleted).
		a.teammate("x", stayTheirs)
		a.onRemove.Store(nil)
		a.noWord.Store(nil)
		a.noHold()
		a.serverAt("peer", "x", stayTheirs)
	})
}

func thirdAlone(t *testing.T, a *offlineApp, want []byte) {
	t.Helper()
	names, read := a.server()
	var kept []string
	for _, n := range names {
		if !drainStageName.MatchString(n) {
			kept = append(kept, n)
		}
	}
	got := read("x")
	if want == nil {
		if a.onServerNow("x") != nil {
			t.Errorf("FALSE KEEP: the deleted x is on the server with %d bytes; names=%q", len(got), kept)
		}
		return
	}
	if !bytes.Equal(got, want) || len(kept) != 1 {
		t.Errorf("FALSE CONFLICT: x has %d bytes (want %d), names=%q", len(got), len(want), kept)
	}
}

func thirdModes(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	for _, mode := range []string{"no-feed", "feed-not-whole", "feed-live", "feed-late"} {
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				switch mode {
				case "feed-not-whole":
					a.follows()
				case "feed-live":
					a.follows()
					a.store.NoteHeard(time.Now())
				case "feed-late":
					a.follows()
					a.store.NoteHeard(time.Now().Add(-11 * time.Second))
				}
				run(t, a)
			})
		})
	}
}

func thirdSaveOverOpen(a *offlineApp, body []byte) {
	a.t.Helper()
	a.ok("the save", a.c.save("/x.tmp", body))
	a.hides("x")
	a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
	a.uploadsAll()
	a.closesOld()
	a.uploadsAll()
}

// Chmod of x by this Mac, then a save over the open x.
func TestThirdChmodThenSave(t *testing.T) {
	thirdModes(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		thirdSaveOverOpen(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// Chmod of x by this Mac, then a delete of the open x.
func TestThirdChmodThenDelete(t *testing.T) {
	thirdModes(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		a.hides("x")
		a.noHold()
		thirdAlone(t, a, nil)
		a.closesOld()
	})
}

// This Mac sets the date of x, then a save over the open x.
func TestThirdDateThenSave(t *testing.T) {
	thirdModes(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.setDate("x", time.Now().Add(-time.Hour).Truncate(time.Second))
		time.Sleep(30 * time.Millisecond)
		thirdSaveOverOpen(a, stayNew)
		thirdAlone(t, a, stayNew)
	})
}

// This Mac changes the rights of x, another program saves x by rename, and the
// program that has the old x open writes into it. One Mac: the write must succeed.
func TestThirdChmodThenLateWrite(t *testing.T) {
	thirdModes(t, func(t *testing.T, a *offlineApp) {
		fh := a.openOld("x")
		a.chmod("x", 0o600)
		time.Sleep(30 * time.Millisecond)
		a.uploads(false)
		a.ok("the save", a.c.save("/x.tmp", stayNew))
		a.hides("x")
		a.ok("the rename of the save", a.c.rename("/x.tmp", "/x"))
		a.uploads(true)
		a.c.end = time.Now().Add(3 * time.Second)
		wrote := a.c.fill(fh, stayLate)
		a.c.end = time.Time{}
		if !wrote {
			t.Errorf("FALSE REFUSAL: the write into the open old file failed: %s", strings.Join(a.c.log[max(0, len(a.c.log)-3):], " | "))
		}
		a.closesOld()
		a.uploadsAll()
	})
}

// The app restarts (its rows come from SQLite with ObservedAt==0), a teammate edits
// x in place with the same length and date, and then a save comes over the open x.
func TestThirdTeammateEditAfterRestart(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.restart()
		if st, _ := a.c.lookup("/x"); st != stOK {
			t.Fatal(st)
		}
		a.uploads(false)
		a.ok("new", a.c.save("/x.tmp", stayNew))
		peer := patternedPayload(len(stayOld), 31)
		peerEditInPlace(t, a, "x", peer, true)
		a.hides("x")
		a.ok("new rename", a.c.rename("/x.tmp", "/x"))
		a.noHold()
		a.closesOld()
		a.uploadsAll()
		assertServerHasBytes(t, a, peer)
	})
}

// A teammate edits x in place (same length, new date). The feed has answered ahead
// of the row refresh, then a save comes over the open x.
func TestThirdTeammateEditHeardRowBehind(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.follows()
		a.openOld("x")
		a.uploads(false)
		a.ok("new", a.c.save("/x.tmp", stayNew))
		peer := patternedPayload(len(stayOld), 31)
		peerEditInPlace(t, a, "x", peer, false)
		time.Sleep(5 * time.Millisecond)
		a.store.NoteHeard(time.Now())
		a.hides("x")
		a.ok("new rename", a.c.rename("/x.tmp", "/x"))
		a.noHold()
		a.closesOld()
		a.uploadsAll()
		assertServerHasBytes(t, a, peer)
	})
}

// Transient resource refusals (EROFS, ENOSPC) keep retrying for hiddenRefuseFor (1 min)
// instead of giving up immediately after sentTries attempts.
func TestHiddenRefuseForTransientResourceErrorsWaitsFullWindow(t *testing.T) {
	if hiddenRefuseFor < 30*time.Second {
		t.Fatalf("unexpected hiddenRefuseFor=%v", hiddenRefuseFor)
	}
	for name, refusal := range map[string]syscall.Errno{"ENOSPC": syscall.ENOSPC, "EROFS": syscall.EROFS} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.openOld("x")
			remove := mountRemove
			t.Cleanup(func() { mountRemove = remove })
			var block atomic.Bool
			block.Store(true)
			mountRemove = func(n string) error {
				if filepath.Base(n) == "x" && block.Load() {
					return &os.PathError{Op: "remove", Path: n, Err: refusal}
				}
				return remove(n)
			}
			a.hides("x")
			h := a.srv.Handler()
			k := h.heldName("x")
			if k == nil {
				t.Fatal("hold not registered")
			}
			for range sentTries + 1 {
				h.endHidden(k)
			}
			if !h.isHeld(k) {
				t.Fatalf("hold gave up on %s before hiddenRefuseFor (%v) elapsed", name, hiddenRefuseFor)
			}
			h.hidden.mu.Lock()
			if k.refused < sentTries || k.refusedAt.IsZero() {
				h.hidden.mu.Unlock()
				t.Fatalf("unexpected refusal tracking: refused=%d refusedAt=%v", k.refused, k.refusedAt)
			}
			k.refusedAt = time.Now().Add(-hiddenRefuseFor - time.Second)
			h.hidden.mu.Unlock()
			h.endHidden(k)
			if h.isHeld(k) {
				t.Fatalf("hold stayed active after hiddenRefuseFor elapsed on %s", name)
			}
			if h.sharedByNumber(k.file) != k {
				t.Fatalf("shared tracking dropped after %s refusal give-up", name)
			}
			block.Store(false)
			a.closesOld()
		})
	}
}

// A lost what=3 control reply wraps errExpectNotSaid so ownNameChange restores ownNames
// and removeHiddenName retries with errNotSent instead of failing with a raw control error.
func TestLostUnlinkControlCountsAsNotSaid(t *testing.T) {
	a := startOfflineApp(t)
	a.savedOverOpen()
	h := a.srv.Handler()
	k, _ := h.sharedFile(macHidden)
	if k == nil {
		t.Fatal("expected shared hidden hold")
	}
	orig := tellUnlink
	t.Cleanup(func() { tellUnlink = orig })
	tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
		if what == unlinkExpectNow {
			return errControlLost
		}
		return orig(h, what, parent, name, fields...)
	}
	err := h.unlinkOnly(1, "x", metadata.FileNow{Inode: k.file})
	if !errors.Is(err, errExpectNotSaid) || !errors.Is(err, errControlLost) {
		t.Fatalf("unlinkOnly err=%v, want errExpectNotSaid wrapping errControlLost", err)
	}
	before := ownNames.of(k.file)
	_ = h.ownNameChange(k.file, func() error {
		return h.unlinkOnly(1, "x", metadata.FileNow{Inode: k.file})
	})
	if got := ownNames.of(k.file); got != before {
		t.Fatalf("ownNames advanced on lost control reply: got %d, want %d", got, before)
	}
	done, rmErr := h.removeHiddenName(macHidden)
	if !done || !errors.Is(rmErr, errNotSent) {
		t.Fatalf("removeHiddenName on lost control reply: done=%v err=%v, want done=true errNotSent", done, rmErr)
	}
	if h.sharedByNumber(k.file) != k {
		t.Fatal("shared hold dropped after lost control reply")
	}
	tellUnlink = orig
	a.closesOld()
	a.uploadsAll()
}

// When an already-uploaded save hits errTheirs over a held open file, handler.go calls
// takeHidden(heldFile) immediately so the hold ends while shared tracking stays.
func TestUploadedSaveOverTeammateTakesHoldImmediately(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.ok("save tmp", a.c.save("/x.tmp", stayNew))
		a.uploadsAll()
		a.hides("x")
		h := a.srv.Handler()
		k := h.heldName("x")
		if k == nil {
			t.Fatal("expected active hold on x")
		}
		peer := patternedPayload(len(stayOld), 35)
		peerEditInPlace(t, a, "x", peer, true)
		a.ok("rename uploaded tmp over x", a.c.rename("/x.tmp", "/x"))
		if h.heldName("x") != nil {
			t.Fatalf("hold on x was not ended immediately by takeHidden on errTheirs")
		}
		if h.sharedByNumber(k.file) != k {
			t.Fatalf("shared tracking was dropped instead of kept as Taken=true")
		}
		holds, err := a.spool.Meta().HiddenHolds()
		if err != nil {
			t.Fatal(err)
		}
		if len(holds) != 1 || !holds[0].Taken {
			t.Fatalf("SQLite hidden_holds after errTheirs: %+v, want 1 row with Taken=true", holds)
		}
		a.closesOld()
		assertServerHasBytes(t, a, peer)
	})
}

// When a teammate edits x in place while an offline date change waits for the hidden
// handle, settleAttr drops the waiting attr instead of spinning forever on EIO.
func TestSettleAttrDropsWaitingChangeAfterTeammateEdit(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.openOld("x")
		a.uploads(false)
		a.ok("save over open", a.c.save("/x.tmp", stayNew) && a.c.rename("/x", "/"+linuxHidden) && a.c.rename("/x.tmp", "/x"))
		a.offline()
		a.setDate(linuxHidden, time.Unix(1_600_000_000, 0))
		if n := a.store.CountWaitingAttrs(); n != 1 {
			t.Fatalf("expected 1 waiting attr, got %d", n)
		}
		peer := patternedPayload(len(stayOld), 39)
		if a.cl == nil {
			a.behindTheLink(func() error { peerEditInPlace(t, a, "x", peer, false); return nil })
		} else {
			peerEditInPlace(t, a, "x", peer, false)
		}
		a.online()
		untilTrue(t, "waiting attr dropped after teammate edit", func() bool {
			a.drainer.wakeNonBlocking()
			return a.store.CountWaitingAttrs() == 0
		})
		a.uploads(true)
		if st := a.c.remove("/" + linuxHidden); st != stOK {
			t.Errorf("close old file: %d", st)
		}
		a.uploadsAll()
		assertServerHasBytes(t, a, peer)
	})
}

// When x has an unseen conflict, hiding the open x creates a SpoolBaseAtomicConflict
// hold (persisted across restart), skips Store.NoteOwnChange so the teammate's file is
// never stamped as this Mac's own change, and preserves both versions whether the
// replacement tmp is already drained or still waiting.
func TestHiddenHoldUnseenConflictPreservesBothVersionsAndSkipsNoteOwnChange(t *testing.T) {
	noteUnseen := func(t *testing.T, a *offlineApp, name string) uint64 {
		t.Helper()
		row := a.store.LookupByPath(name)
		if row == nil {
			t.Fatalf("missing mirror row for %s", name)
		}
		ino := a.srv.Handler().numberOnServer(row)
		if err := a.spool.Meta().NoteFileConflict(metadata.FileConflict{
			Path:   name,
			Copy:   name + " (conflict copy)",
			There:  ino,
			Unseen: true,
		}); err != nil {
			t.Fatalf("NoteFileConflict(%s): %v", name, err)
		}
		a.spool.conflicts.reload(a.spool.Meta())
		return ino
	}

	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				ino := noteUnseen(t, a, "x")
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}

				a.follows()
				a.store.NoteHeard(time.Now())
				if !a.store.Followed() {
					t.Fatal("expected followed store")
				}
				heardBefore := a.store.HeardUntil(ino, time.Now().Add(time.Hour))
				for !time.Now().After(heardBefore) {
					time.Sleep(time.Millisecond)
				}

				a.hides("x")

				h := a.srv.Handler()
				k := h.heldName("x")
				if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
					t.Fatalf("held x = %+v, want SpoolBaseAtomicConflict", k)
				}
				if got := a.store.HeardUntil(ino, time.Now().Add(time.Hour)); got.After(heardBefore) {
					t.Fatalf("atomic-conflict hidden link stamped NoteOwnChange for inode %d: HeardUntil=%v, want <= %v",
						ino, got, heardBefore)
				}

				a.ok("rename tmp over x", a.c.rename("/x.tmp", "/x"))
				a.uploadsAll()
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 2 || !bytes.Equal(read("x"), stayOld) {
					t.Fatalf("server state: names=%v x=%d wantOld=%d", names, len(read("x")), len(stayOld))
				}
				assertServerHasBytes(t, a, stayNew)
			})
		})
	}

	t.Run("restart_keeps_atomic_conflict_hold", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.openOld("x")
			noteUnseen(t, a, "x")
			a.ok("save tmp", a.c.save("/x.tmp", stayNew))
			a.uploadsAll()
			a.hides("x")
			a.dies()

			h := a.srv.Handler()
			k := h.heldName("x")
			if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
				t.Fatalf("recovered held x = %+v, want SpoolBaseAtomicConflict", k)
			}
			a.ok("rename tmp over x after restart", a.c.rename("/x.tmp", "/x"))
			a.uploadsAll()
			a.closesOld()
			a.uploadsAll()

			names, read := a.server()
			if len(names) != 2 || !bytes.Equal(read("x"), stayOld) {
				t.Fatalf("server state after restart: names=%v x=%d wantOld=%d", names, len(read("x")), len(stayOld))
			}
			assertServerHasBytes(t, a, stayNew)
		})
	})

	t.Run("normal_hold_still_notes_own_change", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.openOld("x")
			row := a.store.LookupByPath("x")
			if row == nil {
				t.Fatal("missing mirror row for x")
			}
			ino := a.srv.Handler().numberOnServer(row)
			a.follows()
			a.store.NoteHeard(time.Now())
			if !a.store.Followed() {
				t.Fatal("expected followed store")
			}
			heardBefore := a.store.HeardUntil(ino, time.Now().Add(time.Hour))
			for !time.Now().After(heardBefore) {
				time.Sleep(time.Millisecond)
			}

			a.hides("x")

			k := a.srv.Handler().heldName("x")
			if k == nil || k.base.Kind != metadata.SpoolBaseReplace {
				t.Fatalf("control held x = %+v, want SpoolBaseReplace", k)
			}
			if got := a.store.HeardUntil(ino, time.Now().Add(time.Hour)); !got.After(heardBefore) {
				t.Fatalf("normal hidden link did not stamp NoteOwnChange for inode %d: HeardUntil=%v, want > %v",
					ino, got, heardBefore)
			}
			a.closesOld()
			a.uploadsAll()
		})
	})
}

// SAVE-38 + SAVE-87 regression: an open file replaced by a teammate (unopened on this Mac)
// gets a hidden name before the app renames its saved tmp file into place. Whether the tmp
// file already drained (save.waits == false) or is still waiting (save.waits == true), the
// teammate keeps x on both server and mirror, our save lands in a conflict copy beside x,
// and closing the hidden name leaves x intact.
func TestHiddenHoldOverUnopenedTeammatePreservesBothVersions(t *testing.T) {
	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				if _, _, err := a.c.read("/x"); err != nil {
					t.Fatalf("read initial /x: %v", err)
				}
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				peer := patternedPayload(len(stayOld)+17, 41)
				a.teammateEdit("x", peer, false)
				h := a.srv.Handler()
				if !h.unopened(a.store.LookupByPath("x")) {
					t.Fatal("precondition: expected teammate's x to be unopened")
				}
				a.hides("x")
				k := h.heldName("x")
				if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
					t.Fatalf("held x = %+v, want SpoolBaseAtomicConflict hold", k)
				}
				a.ok("rename tmp over x", a.c.rename("/x.tmp", "/x"))
				a.uploadsAll()
				if h.heldName("x") != nil {
					t.Fatal("hold on x was not ended after rename")
				}
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 2 || !bytes.Equal(read("x"), peer) {
					t.Fatalf("server state after close: names=%v x=%d wantPeer=%d",
						names, len(read("x")), len(peer))
				}
				assertServerHasBytes(t, a, stayNew)
				_, gotMirror, err := a.c.read("/x")
				if err != nil || !bytes.Equal(gotMirror, peer) {
					t.Fatalf("mirror /x: len=%d err=%v, want peer len=%d", len(gotMirror), err, len(peer))
				}
			})
		})
	}
}

// SAVE-38 + SAVE-87 regression: atomic-conflict hidden holds from an unopened teammate
// file survive an app restart, and the no-teammate-edit control still replaces x cleanly
// with zero conflict copies.
func TestHiddenHoldAtomicConflictRestartAndCleanControl(t *testing.T) {
	t.Run("restart_keeps_atomic_conflict_hold", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.openOld("x")
			if _, _, err := a.c.read("/x"); err != nil {
				t.Fatalf("read initial /x: %v", err)
			}
			a.ok("save tmp", a.c.save("/x.tmp", stayNew))
			a.uploadsAll()
			peer := patternedPayload(len(stayOld)+31, 53)
			a.teammateEdit("x", peer, false)
			a.hides("x")
			a.dies()

			h := a.srv.Handler()
			k := h.heldName("x")
			if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
				t.Fatalf("recovered held x = %+v, want SpoolBaseAtomicConflict", k)
			}
			a.ok("rename tmp over x after restart", a.c.rename("/x.tmp", "/x"))
			a.uploadsAll()
			a.closesOld()
			a.uploadsAll()

			names, read := a.server()
			if len(names) != 2 || !bytes.Equal(read("x"), peer) {
				t.Fatalf("server state after restart: names=%v x=%d wantPeer=%d",
					names, len(read("x")), len(peer))
			}
			assertServerHasBytes(t, a, stayNew)
		})
	})

	for _, drained := range []bool{true, false} {
		mode := "control_waiting_tmp"
		if drained {
			mode = "control_drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				if _, _, err := a.c.read("/x"); err != nil {
					t.Fatalf("read initial /x: %v", err)
				}
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				a.hides("x")
				k := a.srv.Handler().heldName("x")
				if k == nil || k.base.Kind != metadata.SpoolBaseReplace {
					t.Fatalf("control held x = %+v, want SpoolBaseReplace", k)
				}
				a.ok("rename tmp over x", a.c.rename("/x.tmp", "/x"))
				a.uploadsAll()
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 1 || !bytes.Equal(read("x"), stayNew) {
					t.Fatalf("control server state: names=%v x=%d want=%d", names, len(read("x")), len(stayNew))
				}
				_, gotMirror, err := a.c.read("/x")
				if err != nil || !bytes.Equal(gotMirror, stayNew) {
					t.Fatalf("control mirror /x: len=%d err=%v, want %d", len(gotMirror), err, len(stayNew))
				}
			})
		})
	}
}
