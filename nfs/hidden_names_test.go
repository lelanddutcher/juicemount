package nfs

import (
	"bytes"
	"context"
	"errors"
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

func (a *offlineApp) hears() func() []metadata.MetadataEvent {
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
		heard := a.hears()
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
// upload of the save is about to take the name. The change time that this gives the old
// file is this Mac's own.
func TestTheOldFileIsClosedDuringTheUpload(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.savedOverOpen()
		var once sync.Once
		was := drainPreReplaceHook
		t.Cleanup(func() { drainPreReplaceHook = was })
		var st atomic.Uint32
		drainPreReplaceHook = func(string) { once.Do(func() { st.Store(a.c.remove("/" + macHidden)) }) }
		a.uploadsAll()
		if st.Load() != stOK {
			t.Errorf("the close: %d", st.Load())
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
		heard := a.hears()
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

// The server refuses the delete for good. The hold ends: it must not keep the uploads.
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
	if got := a.holdRecords(); len(got) != 0 {
		t.Errorf("still written down: %q", got)
	}
}
