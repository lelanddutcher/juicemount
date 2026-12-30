package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

var (
	sentOld   = patternedPayload(5000, 1)
	sentFirst = patternedPayload(6000, 2)
	sentNext  = patternedPayload(4000, 3)
	sentLast  = patternedPayload(3500, 4)
	sentTheir = patternedPayload(2500, 7)
)

// startSentApp is an offlineApp that tries an upload again soon after the link is back.
func startSentApp(t *testing.T, start func(*testing.T) *offlineApp) *offlineApp {
	t.Helper()
	pause := infraUnavailableBackoff
	t.Cleanup(func() { infraUnavailableBackoff = pause }) // after the app has stopped
	infraUnavailableBackoff = 20 * time.Millisecond
	return start(t)
}

// begunUpload brings the link back until the waiting saves are sent, and cuts it
// before the last step of the upload of name. onServer changes what is there then.
func (a *offlineApp) begunUpload(name string, onServer func(file string)) {
	a.t.Helper()
	commit, sent := a.drainer.onDrainCommit, &atomic.Bool{}
	a.drainer.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		if item.NFSPath != name || sent.Load() {
			return commit(item)
		}
		row, err := a.spool.Meta().Get(item.SpoolID)
		if err != nil {
			a.t.Error(err)
		}
		if onServer != nil {
			onServer(filepath.Join(a.nas, name))
		}
		a.link(false)
		pin.SetOffline(true)
		a.drainer.failTransient(row, unix.EIO)
		sent.Store(true)
		return metadata.DrainCommitResult{SpoolID: item.SpoolID}, nil
	}
	a.online()
	untilTrue(a.t, "the upload of "+name+" has sent its bytes", sent.Load)
}

// known gives the row of name the server's number, as its events do soon after an
// upload. Until then the row has this Mac's own number.
func (a *offlineApp) known(name string) {
	a.t.Helper()
	row := *a.store.LookupByPath(name)
	row.Inode, row.LocalOnly = a.srv.Handler().fileOf(row.Inode), false
	if err := a.store.Insert(&row); err != nil || syntheticInode(row.Inode) {
		a.t.Fatal(row.Inode, err)
	}
}

func (a *offlineApp) saveByRename(name string, body []byte) {
	a.t.Helper()
	a.quick("save "+name, func() bool { return a.c.save("/"+name+".tmp", body) && a.c.rename("/"+name+".tmp", "/"+name) })
}

func (a *offlineApp) move(from, to string) {
	a.t.Helper()
	a.quick("mv "+from+" "+to, func() bool { return a.c.rename("/"+from, "/"+to) })
}

// admission decides from now on whether an upload gets a name; admit is the app's answer.
func (a *offlineApp) admission(at func(admit func(string) *namespaceOperation, name string) *namespaceOperation) {
	a.atAdmission.Store(&at)
}

// noneKept checks that no record of a begun upload is left, and no copy.
func (a *offlineApp) noneKept() {
	a.t.Helper()
	// A change that failed is settled a moment after its answer.
	untilTrue(a.t, "the failed operations are settled", func() bool { return len(heldNames(a.srv.Handler())) == 0 })
	untilTrue(a.t, "the records of begun uploads are gone", func() bool {
		a.drainer.wakeNonBlocking()
		files, err := a.spool.Meta().SentFiles()
		copies, _ := os.ReadDir(filepath.Join(a.dir, "spool", sentCopiesDir))
		return err == nil && len(files) == 0 && len(copies) == 0
	})
}

// twoNames gives the server's file a second name, outside the volume. The upload of a
// save in place then writes into the file, so it can be half there. Any other file
// gets the whole new one in one step (save_in_place.go).
func (a *offlineApp) twoNames(name string) {
	a.t.Helper()
	if err := os.Link(filepath.Join(a.nas, name), filepath.Join(a.dir, "second-"+name)); err != nil {
		a.t.Fatal(err)
	}
}

func firstPart(t *testing.T) func(string) {
	return func(file string) {
		if err := os.Truncate(file, 3000); err != nil {
			t.Error(err)
		}
	}
}

// The link dies during an upload and comes back later. Meanwhile the user goes on:
// saves again, or gives the file another name. The server ends with the last save
// under the last name, and with nothing else.
func TestSavesAroundABegunUpload(t *testing.T) {
	type app = *offlineApp
	inPlace := func(a app) { a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) }) }
	byRename := func(a app) { a.saveByRename("x", sentFirst) }
	tmp := func(a app) { a.quick("save x.tmp", func() bool { return a.c.save("/x.tmp", sentFirst) }) }
	for name, tc := range map[string]struct {
		direct bool // on the engine without a mount too
		before func(a app)
		upload string
		half   bool
		then   func(a app)
		want   map[string][]byte
	}{
		"saved in place, then by rename":           {true, inPlace, "x", false, func(a app) { a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentNext}},
		"half sent, then saved by rename":          {false, inPlace, "x", true, func(a app) { a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentNext}},
		"saved by rename twice":                    {true, byRename, "x", false, func(a app) { a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentNext}},
		"half sent, then saved by rename twice":    {false, inPlace, "x", true, func(a app) { a.saveByRename("x", sentNext); a.saveByRename("x", sentLast) }, map[string][]byte{"x": sentLast}},
		"the tmp file is sent, then renamed":       {true, tmp, "x.tmp", false, func(a app) { a.move("x.tmp", "x") }, map[string][]byte{"x": sentFirst}},
		"the tmp file is sent, renamed, and again": {true, tmp, "x.tmp", false, func(a app) { a.move("x.tmp", "x"); a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentNext}},
		"the tmp file is sent, then a new name":    {true, tmp, "x.tmp", false, func(a app) { a.move("x.tmp", "y") }, map[string][]byte{"x": sentOld, "y": sentFirst}},
		"half sent, then another name":             {false, inPlace, "x", true, func(a app) { a.move("x", "y") }, map[string][]byte{"y": sentFirst}},
		"half sent, then two other names":          {false, inPlace, "x", true, func(a app) { a.move("x", "y"); a.move("y", "z") }, map[string][]byte{"z": sentFirst}},
		"half sent, another name and back":         {false, inPlace, "x", true, func(a app) { a.move("x", "y"); a.move("y", "x") }, map[string][]byte{"x": sentFirst}},
		"half sent, another name, and saved there": {false, inPlace, "x", true, func(a app) { a.move("x", "y"); a.saveByRename("y", sentNext) }, map[string][]byte{"y": sentNext}},
		"half sent, another name, and a new file": {false, inPlace, "x", true, func(a app) { a.move("x", "y"); a.quick("save x", func() bool { return a.c.save("/x", sentNext) }) },
			map[string][]byte{"x": sentNext, "y": sentFirst}},
		"half sent, then over another file": {false, func(a app) { a.online(); a.onServer("/z", sentLast); a.offline(); inPlace(a) }, "x", true, func(a app) { a.move("x", "z") }, map[string][]byte{"z": sentFirst}},
	} {
		starts := map[string]func(*testing.T) *offlineApp{"": startOfflineApp}
		if tc.direct {
			starts[", without a mount"] = startOfflineDirectApp
		}
		for engine, start := range starts {
			t.Run(name+engine, func(t *testing.T) {
				a := startSentApp(t, start)
				a.onServer("/x", sentOld)
				a.known("x")
				if tc.half {
					a.twoNames("x")
				}
				a.offline()
				tc.before(a)
				var cut func(string)
				if tc.half {
					cut = firstPart(t)
				}
				a.begunUpload(tc.upload, cut)
				tc.then(a)
				if len(name)%2 == 0 { // the records outlive the app
					stray := filepath.Join(a.dir, "spool", sentCopiesDir, "1-1") // of a stopped app
					if err := errors.Join(os.MkdirAll(filepath.Dir(stray), 0o700), os.WriteFile(stray, sentOld, 0o600)); err != nil {
						t.Fatal(err)
					}
					a.restart()
				}
				a.online()
				a.ends(tc.want)
				a.noneKept()
				if held := a.held(); len(held) > 0 {
					t.Errorf("names are still held: %q", held)
				}
			})
		}
	}
}

// A teammate writes into the file that a begun upload left. That is never replaced
// or removed, whatever this Mac does with its save.
func TestTeammateWritesIntoABegunUpload(t *testing.T) {
	for name, tc := range map[string]struct {
		upload string
		then   func(a *offlineApp)
		want   map[string][]byte // and one conflict copy, when copied is set
		copied []byte
	}{
		"saved by rename": {"x", func(a *offlineApp) { a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentTheir}, sentNext},
		"another name":    {"x", func(a *offlineApp) { a.move("x", "y") }, map[string][]byte{"y": sentTheir}, sentFirst},
		"the tmp file":    {"x.tmp", func(a *offlineApp) { a.move("x.tmp", "x") }, map[string][]byte{"x": sentFirst, "x.tmp": sentTheir}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a := startSentApp(t, startOfflineApp)
			a.onServer("/x", sentOld)
			a.known("x")
			if tc.upload == "x" {
				a.twoNames("x")
			}
			a.offline()
			a.quick("save", func() bool { return a.c.save("/"+tc.upload, sentFirst) })
			a.begunUpload(tc.upload, func(file string) { overwrite(t, file, sentTheir, false) })
			tc.then(a)
			a.online()
			untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
			a.noneKept()
			names, read := a.server()
			copies := 0
			for _, n := range names {
				if want, ok := tc.want[n]; ok {
					if !bytes.Equal(read(n), want) {
						t.Errorf("%s has %d bytes, want %d", n, len(read(n)), len(want))
					}
				} else if copies++; !bytes.Equal(read(n), tc.copied) {
					t.Errorf("%s has %d bytes", n, len(read(n)))
				}
			}
			if copied := tc.copied != nil; len(names) != len(tc.want)+copies || copies > 1 || copied != (copies == 1) {
				t.Errorf("the server has %q", names)
			}
		})
	}
}

// Another client has a file at the new name of a save whose upload began. It stays,
// the save becomes a conflict copy, and the former name goes.
func TestNewNameOfABegunUploadIsTaken(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.twoNames("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", func(file string) {
		firstPart(t)(file)
		if err := os.WriteFile(filepath.Join(a.nas, "y"), sentTheir, 0o644); err != nil {
			t.Error(err)
		}
	})
	a.move("x", "y")
	a.online()
	untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
	a.noneKept()
	names, read := a.server()
	copies, _ := filepath.Glob(filepath.Join(a.nas, "y (conflict*"))
	if len(names) != 2 || len(copies) != 1 || !bytes.Equal(read("y"), sentTheir) || !bytes.Equal(read(filepath.Base(copies[0])), sentFirst) {
		t.Errorf("the server has %q", names)
	}
}

// The link dies after the upload has recorded which file it writes into, and before
// the first byte: the server has the version from before the save. It is known by its
// times, also after it got the new name.
func TestLinkDiesBeforeTheFirstByte(t *testing.T) {
	for name, tc := range map[string]struct {
		then func(a *offlineApp)
		want map[string][]byte
	}{
		"saved by rename":             {func(a *offlineApp) { a.saveByRename("x", sentNext) }, map[string][]byte{"x": sentNext}},
		"another name":                {func(a *offlineApp) { a.move("x", "y") }, map[string][]byte{"y": sentFirst}},
		"another name, saved there":   {func(a *offlineApp) { a.move("x", "y"); a.saveByRename("y", sentNext) }, map[string][]byte{"y": sentNext}},
		"another name, then replaced": {func(a *offlineApp) { a.saveByRename("z", sentNext); a.move("x", "z") }, map[string][]byte{"z": sentFirst}},
	} {
		t.Run(name, func(t *testing.T) {
			var cut atomic.Bool
			checked := drainCheckedHook
			t.Cleanup(func() { drainCheckedHook = checked })
			drainCheckedHook = func(dest string) {
				a := offlineAppNow.Load()
				if a == nil || filepath.Base(dest) != "x" || !cut.CompareAndSwap(false, true) {
					return
				}
				var st unix.Stat_t
				err := unix.Lstat(dest, &st)
				row, rerr := a.spool.Meta().LookupByPath("x")
				if err = errors.Join(err, rerr); err == nil {
					err = a.spool.Meta().ClaimDrainBaseOver(row.ID, st.Ino, st.Mtim.Nano(), st.Ctim.Nano(), st.Size)
				}
				if err != nil {
					t.Error(err)
				}
				a.link(false)
				pin.SetOffline(true)
			}
			a := startSentApp(t, startOfflineApp)
			a.hang = 50 * time.Millisecond
			a.onServer("/x", sentOld)
			a.known("x")
			a.twoNames("x")
			a.offline()
			a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
			a.online()
			untilTrue(t, "the upload has stopped", func() bool {
				row, err := a.spool.Meta().LookupByPath("x")
				return cut.Load() && err == nil && row != nil && row.DrainState == metadata.DrainReady && len(a.held()) == 0
			})
			tc.then(a)
			a.online()
			a.ends(tc.want)
			a.noneKept()
		})
	}
}

// Two saves, by rename or in place, wait, the first one finished, as behind a long queue. This Mac
// has not written into the server's file. When a teammate writes into it, it is
// theirs, also while it is empty or has only the part that all versions begin with.
func TestTeammatesFileBeginsLikeOurSave(t *testing.T) {
	with := func(head, tail []byte) []byte { return append(append([]byte{}, head...), tail...) }
	head := patternedPayload(3000, 9)
	first, next := with(head, sentFirst), with(head, sentNext)
	for name, theirs := range map[string][]byte{"empty": {}, "the common beginning": head, "no teammate": nil} {
		for _, way := range []struct{ late, inPlace bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
			t.Run(fmt.Sprintf("%s, after both saves %v, in place %v", name, way.late, way.inPlace), func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x", with(head, sentOld))
				a.known("x")
				var hold atomic.Bool
				a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
					if hold.Load() && name == "x" {
						return nil
					}
					return admit(name)
				})
				hold.Store(true)
				teammate := func(now bool) {
					if now && theirs != nil {
						overwrite(t, filepath.Join(a.nas, "x"), theirs, false)
					}
				}
				save := func(body []byte) {
					if way.inPlace {
						a.saveOver("x", body)
						return
					}
					if !a.c.save("/x.tmp", body) || !a.c.rename("/x.tmp", "/x") {
						t.Fatal(a.c.log)
					}
				}
				save(first)
				untilTrue(t, "the first save is finished", func() bool {
					a.send()
					row, err := a.spool.Meta().LookupByPath("x")
					return err == nil && row != nil && len(row.SHA256) > 0
				})
				teammate(!way.late)
				save(next)
				teammate(way.late)
				hold.Store(false)
				untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				copies, _ := filepath.Glob(filepath.Join(a.nas, "x (conflict*"))
				if theirs == nil {
					if len(names) != 1 || !bytes.Equal(read("x"), next) {
						t.Errorf("no teammate, and the server has %q", names)
					}
				} else if len(names) != 2 || len(copies) != 1 || !bytes.Equal(read("x"), theirs) || !bytes.Equal(read(filepath.Base(copies[0])), next) {
					t.Errorf("the server has %q, and x has %d bytes; want the teammate's x and the save beside it", names, len(read("x")))
				}
			})
		}
	}
}

// Three saves: the first is half sent, and the second is finished when the third
// takes its name. The half file is still known as ours.
func TestThirdSaveAfterAHalfSentUpload(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.hang = 50 * time.Millisecond
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", firstPart(t))
	a.saveByRename("x", sentNext)
	pin.SetOffline(false) // the link is still away, and the app does not know it
	untilTrue(t, "the second save is finished", func() bool {
		a.spool.sweepOnce(0)
		row, err := a.spool.Meta().LookupByPath("x")
		return err == nil && row != nil && len(row.SHA256) > 0 && row.DrainState == metadata.DrainReady
	})
	pin.SetOffline(true)
	a.saveByRename("x", sentLast)
	a.online()
	a.ends(map[string][]byte{"x": sentLast})
	a.noneKept()
}

// A teammate saves by rename under the former name of a begun upload. Their file is
// not ours to move or to remove, whatever its bytes are: only its number says so.
func TestTeammatesNewFileUnderTheFormerName(t *testing.T) {
	theirs := sentFirst[:3000] // as a half-sent upload of this Mac looks
	replace := func(t *testing.T, a *offlineApp) {
		file := filepath.Join(a.nas, "x")
		if err := errors.Join(os.WriteFile(file+".theirs", theirs, 0o644), os.Rename(file+".theirs", file)); err != nil {
			t.Error(err)
		}
	}
	for name, tc := range map[string]struct {
		late bool // after the first look, before the last one
		then func(a *offlineApp)
		want map[string][]byte
	}{
		"the save has another name": {false, func(a *offlineApp) { a.move("x", "y") }, map[string][]byte{"x": theirs, "y": sentFirst}},
		"the save replaced a file":  {false, func(a *offlineApp) { a.move("x", "z") }, map[string][]byte{"x": theirs, "z": sentFirst}},
		"in the last moment":        {true, func(a *offlineApp) { a.move("x", "z") }, map[string][]byte{"x": theirs, "z": sentFirst}},
	} {
		t.Run(name, func(t *testing.T) {
			a := startSentApp(t, startOfflineApp)
			for _, name := range []string{"x", "z"} {
				if _, ok := tc.want[name]; ok {
					a.onServer("/"+name, sentOld)
					a.known(name)
				}
			}
			a.offline()
			a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
			a.begunUpload("x", func(file string) {
				firstPart(t)(file)
				if !tc.late {
					replace(t, a)
				}
			})
			tc.then(a)
			var once atomic.Bool
			a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
				op := admit(name)
				if tc.late && name == "x" && op != nil && once.CompareAndSwap(false, true) {
					replace(t, a)
				}
				return op
			})
			a.online()
			a.ends(tc.want)
			a.noneKept()
			if tc.late && !once.Load() {
				t.Error("the last moment was not reached")
			}
		})
	}
}

// The beginning of our bytes makes a file ours only when it is the file that our
// upload wrote into. A teammate's new file with the same beginning is theirs.
func TestTeammatesNewFileBeginsLikeOurUpload(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", func(file string) {
		if err := errors.Join(os.WriteFile(file+".theirs", sentFirst[:2000], 0o644), os.Rename(file+".theirs", file)); err != nil {
			t.Error(err)
		}
	})
	a.saveByRename("x", sentNext)
	a.online()
	untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
	a.noneKept()
	names, read := a.server()
	copies, _ := filepath.Glob(filepath.Join(a.nas, "x (conflict*"))
	if len(names) != 2 || len(copies) != 1 || !bytes.Equal(read("x"), sentFirst[:2000]) || !bytes.Equal(read(filepath.Base(copies[0])), sentNext) {
		t.Errorf("the server has %q, and x has %d bytes", names, len(read("x")))
	}
}

// The user renames the save once more while its file on the server gets the first
// new name.
func TestBegunUploadGetsAnotherNameDuringTheMove(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", firstPart(t))
	a.move("x", "y")
	var once atomic.Bool
	a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
		if name == "y" && once.CompareAndSwap(false, true) {
			a.offline()
			a.move("y", "w")
			a.online()
		}
		return admit(name)
	})
	a.online()
	untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
	a.noneKept() // the upload to w did not have to wait for it
	a.ends(map[string][]byte{"w": sentFirst})
	if !once.Load() {
		t.Error("the file was not moved")
	}
}

// A server that does not answer for longer than some tries take costs the file under
// the former name nothing: it still gets its new name.
func TestFormerNameWaitsForTheServer(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", firstPart(t))
	a.move("x", "y")
	var looks atomic.Int32
	lstat, file := kernelLstat, filepath.Join(a.nas, "x")
	t.Cleanup(func() { kernelLstat = lstat })
	kernelLstat = func(name string, st *unix.Stat_t) error {
		if name == file && looks.Add(1) <= 2*sentTries {
			return unix.ENXIO
		}
		return lstat(name, st)
	}
	a.online()
	untilTrue(t, "the file was looked for more often than its tries", func() bool {
		a.drainer.wakeNonBlocking()
		return looks.Load() > 2*sentTries
	})
	a.ends(map[string][]byte{"y": sentFirst})
	a.noneKept()
}

// The save of a begun upload got another name, and was set aside before it was sent.
// The server's file stays under the former name: it is the only version there.
func TestSetAsideSaveKeepsTheServersFile(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", nil)
	a.move("x", "y")
	row, err := a.spool.Meta().LookupByPath("y")
	if err != nil || row == nil {
		t.Fatal(row, err)
	}
	// As after a kill: such a save is not tried again by itself.
	if _, err := a.store.DB().Exec(`UPDATE spool_entries SET drain_state='failed', qualification_hold='test' WHERE id=?`, row.ID); err != nil {
		t.Fatal(err)
	}
	a.online()
	a.noneKept()
	if names, read := a.server(); len(names) != 1 || !bytes.Equal(read("x"), sentFirst) {
		t.Errorf("the server has %q", names)
	}
}

// While the file of a begun upload waits for its new name, no upload goes to either
// name: a new file at the former one would meet it.
func TestUploadsWaitForTheFormerName(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.twoNames("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", firstPart(t))
	a.move("x", "y")
	a.quick("save x", func() bool { return a.c.save("/x", sentNext) })
	busy := a.srv.Handler().namespace.begin([]string{"y"}) // an application uses the name
	a.online()
	time.Sleep(300 * time.Millisecond)
	if n := a.waiting(); n != 2 {
		t.Errorf("%d saves wait, want both: %s", n, a.rows())
	}
	busy.finish(nil)
	a.ends(map[string][]byte{"x": sentNext, "y": sentFirst})
	a.noneKept()
}

// What a save by rename replaces when another save waits at the name.
func TestBaseOverAWaitingSave(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	e := metadata.MakeEntry("x", false, 50, time.Unix(900, 0), 7)
	known := metadata.SpoolBase{Ino: 9, MtimeNs: 5, CtimeNs: 6, Len: 40}
	for kind, want := range map[metadata.SpoolBaseKind]metadata.SpoolBaseKind{
		metadata.SpoolBasePresent:        metadata.SpoolBasePresent,
		metadata.SpoolBaseMoved:          metadata.SpoolBaseReplace, // this Mac renamed it on the server
		metadata.SpoolBaseClaimed:        metadata.SpoolBaseReplace,
		metadata.SpoolBaseReplace:        metadata.SpoolBaseReplace,
		metadata.SpoolBaseAtomicConflict: metadata.SpoolBaseAtomicConflict, // not known then, not known now
	} {
		there := known
		there.Kind = kind
		wanted := known
		wanted.Kind = want
		if got := jfs.handler.knownBase(e, localSave{waits: true, base: there}); got != wanted {
			t.Errorf("over a save with the base %v: %+v", kind, got)
		}
	}
}

// The upload that waited for the link still runs when it is back, and writes the rest
// of its bytes. The upload of the next save waits for it, and takes the name then.
func TestSaveWhileAnOlderUploadStillWrites(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.twoNames("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	sent, goOn := make(chan struct{}), make(chan struct{})
	file, ask := filepath.Join(a.nas, "x"), a.drainer.onDrainAdmission
	var asked atomic.Int32
	a.drainer.onDrainAdmission = func(name string) *namespaceOperation {
		if name == "x" && asked.Add(1) == 2 { // first for the open, then for the end
			firstPart(t)(file)
			close(sent)
			<-goOn
			if err := os.WriteFile(file, sentFirst, 0o644); err != nil {
				t.Error(err)
			}
		}
		return ask(name)
	}
	a.online()
	<-sent
	a.offline()
	a.saveByRename("x", sentNext)
	a.online()
	time.Sleep(300 * time.Millisecond)
	if fi, err := os.Stat(file); err != nil || fi.Size() != 3000 {
		t.Errorf("the next save did not wait: %v, %v", fi, err)
	}
	close(goOn)
	a.ends(map[string][]byte{"x": sentNext})
	a.noneKept()
}

// JuiceFS writes the rest of an earlier upload while the next save is on its way. The
// save compares again; it is no conflict.
func TestSentFileGrowsBeforeItIsReplaced(t *testing.T) {
	var grown atomic.Bool
	hook := drainPreReplaceHook
	t.Cleanup(func() { drainPreReplaceHook = hook })
	drainPreReplaceHook = func(dest string) {
		if offlineAppNow.Load() != nil && grown.CompareAndSwap(false, true) {
			overwrite(t, dest, sentFirst, false)
		}
	}
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.twoNames("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", sentFirst) })
	a.begunUpload("x", firstPart(t))
	a.saveByRename("x", sentNext)
	a.online()
	a.ends(map[string][]byte{"x": sentNext})
	if !grown.Load() {
		t.Error("the file did not grow")
	}
	a.noneKept()
}

// An upload whose save is gone ends at its next checkpoint.
func TestSupersededUploadStops(t *testing.T) {
	t.Setenv("JM_DRAIN_SYNC_BYTES", "1") // the least there is
	checked := drainCheckedHook
	t.Cleanup(func() { drainCheckedHook = checked })
	var gone atomic.Bool
	drainCheckedHook = func(dest string) {
		if a := offlineAppNow.Load(); a != nil && gone.CompareAndSwap(false, true) {
			if _, err := a.store.DB().Exec(`DELETE FROM spool_entries WHERE drain_state='draining'`); err != nil {
				t.Error(err)
			}
		}
	}
	a := startOfflineApp(t)
	a.onServer("/x", sentOld)
	a.known("x")
	a.twoNames("x")
	a.offline()
	a.quick("save in place", func() bool { return a.c.save("/x", make([]byte, 2*drainSyncMinBytes)) })
	a.online()
	var size int64
	untilTrue(t, "the upload has ended", func() bool {
		fi, err := os.Stat(filepath.Join(a.nas, "x"))
		if err != nil || fi.Size() < drainSyncMinBytes || !gone.Load() {
			return false
		}
		size = fi.Size()
		return !a.drainer.writers.another(0, statInode(fi))
	})
	if size != drainSyncMinBytes {
		t.Errorf("the server's file has %d bytes, want the first %d", size, drainSyncMinBytes)
	}
}

// The upload of a save by rename lands and its answer is lost. The next save by
// rename knows the file by its bytes: it has another number than the replaced one.
func TestSaveOverAnUploadWithALostAnswer(t *testing.T) {
	var landed atomic.Bool
	replace := drainRenameReplace
	t.Cleanup(func() { drainRenameReplace = replace })
	drainRenameReplace = func(from, to string) error {
		err := replace(from, to)
		if a := offlineAppNow.Load(); a != nil && landed.CompareAndSwap(false, true) {
			a.link(false)
			pin.SetOffline(true)
			return unix.EIO
		}
		return err
	}
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", sentOld)
	a.offline()
	a.saveByRename("x", sentFirst)
	a.online()
	untilTrue(t, "the upload has landed", func() bool {
		row, err := a.spool.Meta().LookupByPath("x")
		return landed.Load() && err == nil && row != nil && row.DrainState == metadata.DrainReady
	})
	a.saveByRename("x", sentNext)
	a.online()
	a.ends(map[string][]byte{"x": sentNext})
	a.noneKept()
}

// The app starts without a link soon after an upload. The row of the file still has
// this Mac's own number for it; the row of the upload knows the server's.
func TestOfflineSaveOverOurOwnUploadAfterARestart(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", sentOld)
	if e := a.store.LookupByPath("x"); !syntheticInode(e.Inode) {
		t.Fatalf("the row has the server's number %d already", e.Inode)
	}
	a.offline()
	a.restart()
	a.saveByRename("x", sentNext)
	a.online()
	a.ends(map[string][]byte{"x": sentNext})
}

// Online, a file gets another name before its save by rename is uploaded. The file
// that the save replaces must not stay under the former name.
func TestMoveOfASaveThatIsNotUploaded(t *testing.T) {
	const hidden = ".nfs.2005111e.4617"
	for name, tc := range map[string]struct {
		run    func(t *testing.T, a *offlineApp) bool
		want   map[string][]byte
		copied bool
	}{
		"to a free name": {func(_ *testing.T, a *offlineApp) bool { return a.c.rename("/x", "/y") }, map[string][]byte{"y": sentFirst}, false},
		// A program has the file open: macOS first gives it a hidden name.
		"the open file is saved again": {func(_ *testing.T, a *offlineApp) bool {
			return a.c.save("/x.tmp", sentNext) && a.c.rename("/x", "/"+hidden) && a.c.rename("/x.tmp", "/x") && a.c.remove("/"+hidden) == stOK
		}, map[string][]byte{"x": sentNext}, false},
		"to a name that only the server knows": {func(t *testing.T, a *offlineApp) bool {
			if err := os.WriteFile(filepath.Join(a.nas, "y"), sentTheir, 0o644); err != nil {
				t.Error(err)
			}
			return a.c.rename("/x", "/y")
		}, map[string][]byte{"x": sentOld, "y": sentTheir}, true},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", sentOld)
			a.known("x")
			if !a.c.save("/x.tmp", sentFirst) || !a.c.rename("/x.tmp", "/x") || !tc.run(t, a) {
				t.Fatal(a.c.log)
			}
			if !tc.copied {
				a.ends(tc.want)
				return
			}
			a.send()
			untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
			names, read := a.server()
			for n, body := range tc.want {
				if !bytes.Equal(read(n), body) {
					t.Errorf("%s has %d bytes", n, len(read(n)))
				}
			}
			if len(names) != len(tc.want)+1 {
				t.Errorf("the server has %q, want a conflict copy of our save too", names)
			}
		})
	}
}

// Online, a teammate changes a file between two saves of this Mac, before any
// upload. This Mac showed its own save, so nobody saw the change here.
func TestTwoSavesAroundATeammatesChange(t *testing.T) {
	for what, first := range map[string]func(a *offlineApp) bool{
		"by rename": func(a *offlineApp) bool { return a.c.save("/x.tmp", sentFirst) && a.c.rename("/x.tmp", "/x") },
		"offline, in place": func(a *offlineApp) bool {
			a.offline()
			defer a.link(true)
			defer pin.SetOffline(false)
			return a.c.save("/x", sentFirst)
		},
	} {
		for _, theirs := range [][]byte{nil, sentTheir, patternedPayload(len(sentOld), 7)} {
			t.Run(fmt.Sprintf("%s, %d bytes", what, len(theirs)), func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x", sentOld)
				if !first(a) {
					t.Fatal(a.c.log)
				}
				file := filepath.Join(a.nas, "x")
				if theirs != nil {
					if what != "by rename" {
						time.Sleep(1100 * time.Millisecond) // that row has whole seconds
					}
					overwrite(t, file, theirs, true)
				}
				if !a.c.save("/x.tmp", sentNext) || !a.c.rename("/x.tmp", "/x") {
					t.Fatal(a.c.log)
				}
				a.send()
				untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
				want, copies := theirs, 1
				if theirs == nil {
					want, copies = sentNext, 0
				}
				got, _ := os.ReadFile(file)
				if found, _ := filepath.Glob(filepath.Join(a.nas, "x (conflict*")); !bytes.Equal(got, want) || len(found) != copies {
					t.Errorf("the server's x has %d bytes, want %d; conflict copies: %q; %s", len(got), len(want), found, a.rows())
				}
			})
		}
	}
}

// A teammate changes the file after the link went and before the save, and keeps
// the length and the date. Only the time when this Mac last heard of it tells.
func TestTeammateChangesTheFileBeforeTheOfflineSave(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", sentOld)
	time.Sleep(20 * time.Millisecond) // the clock of file times has steps
	a.offline()
	time.Sleep(20 * time.Millisecond)
	a.link(true)
	theirs := patternedPayload(len(sentOld), 7)
	overwrite(t, filepath.Join(a.nas, "x"), theirs, true)
	a.link(false)
	time.Sleep(20 * time.Millisecond)
	a.saveByRename("x", sentNext)
	a.online()
	untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
	if got, err := os.ReadFile(filepath.Join(a.nas, "x")); err != nil || !bytes.Equal(got, theirs) {
		t.Errorf("the teammate's change is gone: %d bytes, %v", len(got), err)
	}
}

// Each thing that this Mac knows of the file must be true for the server's.
func TestReplacedFileIsTheKnownOne(t *testing.T) {
	const second = int64(time.Second)
	heard := 1000 * second
	base := func(mtime int64) metadata.SpoolBase {
		return metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: 7, MtimeNs: mtime, Len: 50, CtimeNs: -heard}
	}
	file := func(ino uint64, size, mtime, ctime int64) *unix.Stat_t {
		st := &unix.Stat_t{Mode: unix.S_IFREG, Ino: ino, Size: size}
		st.Mtim, st.Ctim = unix.NsecToTimespec(mtime), unix.NsecToTimespec(ctime)
		return st
	}
	exact, whole := 900*second+5, 900*second
	for what, tc := range map[string]struct {
		base metadata.SpoolBase
		st   *unix.Stat_t
		want bool
	}{
		"the same file":                     {base(exact), file(7, 50, exact, heard), true},
		"another number":                    {base(exact), file(8, 50, exact, heard), false},
		"another length":                    {base(exact), file(7, 51, exact, heard), false},
		"another date":                      {base(exact), file(7, 50, exact+1, heard), false},
		"changed after this Mac heard":      {base(exact), file(7, 50, exact, heard+1), false},
		"a note in whole seconds, near":     {base(whole), file(7, 50, whole+2*second, heard), true},
		"a note in whole seconds, too late": {base(whole), file(7, 50, whole+2*second+1, heard), false},
	} {
		if got := expectOf(tc.base).matches(tc.st); got != tc.want {
			t.Errorf("%s: %v", what, got)
		}
	}
}

// silentLookup is a helper whose looks run out of time.
type silentLookup struct{ *pubDoorClient }

func (silentLookup) Lookup(ctx context.Context, _ uint64, _ string) (a wire.Attr, _ error) {
	<-ctx.Done()
	return a, ctx.Err()
}

// A rename or delete whose look for the folder ran out of time was never sent, so
// it has no later effect, and the save can go on without the server.
func TestLookThatRunsOutOfTimeIsNoChange(t *testing.T) {
	was := retainedWriteTimeout
	retainedWriteTimeout = func() time.Duration { return 50 * time.Millisecond }
	defer func() { retainedWriteTimeout = was }()
	direct := newDirectEngine(newDSource(silentLookup{newPubDoorClient()}, enginehost.Status{State: enginehost.StateReady}))
	defer direct.Close()
	h := &JuiceMountHandler{engine: direct}
	for what, err := range map[string]error{"rename": h.fsRename("d/x", "d/y"), "remove": h.fsRemove("d/x")} {
		if !errors.Is(err, errCallEnded) {
			t.Errorf("%s: %v", what, err)
		}
	}
}

// SAVE-15: a large waiting save whose upload already finished (ClaimUploaded) is
// renamed while offline (to a free name or over an existing server file, with or
// without an offline crash/restart). Once back online, only the new name stays on
// the server on both FUSE and direct engines, with no duplicate old name left behind.
func TestOfflineRenameOfUploadedLargeSaveCleansOldName(t *testing.T) {
	largeBody := patternedPayload(largeFile, 5)
	for _, over := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			name := fmt.Sprintf("over=%v/restart=%v", over, restart)
			t.Run(name, func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					pause := infraUnavailableBackoff
					t.Cleanup(func() { infraUnavailableBackoff = pause })
					infraUnavailableBackoff = 20 * time.Millisecond

					want := map[string][]byte{"final.mov": largeBody}
					if over {
						a.onServer("/final.mov", sentOld)
						a.known("final.mov")
					}
					a.offline()
					a.quick("save clip.mov", func() bool { return a.c.save("/clip.mov", largeBody) })
					a.begunUpload("clip.mov", nil)

					row, err := a.spool.Meta().LookupByPath("clip.mov")
					if err != nil || row == nil {
						t.Fatalf("waiting row missing: %v %v", row, err)
					}
					base, _, err := a.spool.Meta().DrainBase(row.ID)
					if err != nil || base.Kind != metadata.SpoolBaseClaimed {
						t.Fatalf("precondition: expected Claimed base after upload, got %+v (%v)", base, err)
					}

					a.move("clip.mov", "final.mov")
					if restart {
						a.restart()
					}
					a.online()
					a.ends(want)
					a.noneKept()
				})
			})
		}
	}
}

// SAVE-15 TOCTOU: when settleSentFile is about to unlink the old server name of an
// offline-renamed upload, a teammate replaces that name in the window between lookNow
// and unlink. Atomic conditional unlink (patch 0058) must reject with EBUSY and
// preserve the teammate's file on both FUSE and direct engines.
func TestSentFileUnlinkPreservesTeammateReplacementInTOCTOU(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		pause := infraUnavailableBackoff
		t.Cleanup(func() { infraUnavailableBackoff = pause })
		infraUnavailableBackoff = 20 * time.Millisecond

		a.onServer("/x", sentOld)
		a.known("x")
		a.offline()
		a.quick("save x.tmp", func() bool { return a.c.save("/x.tmp", sentFirst) })
		a.begunUpload("x.tmp", nil)
		// Offline rename over an existing file leaves x.tmp to be unlinked when back online.
		a.move("x.tmp", "x")

		var replaced atomic.Bool
		onRem := func(name string) {
			if filepath.Base(name) == "x.tmp" && replaced.CompareAndSwap(false, true) {
				a.teammate("x.tmp", sentTheir)
			}
		}
		a.onRemove.Store(&onRem)
		defer a.onRemove.Store(nil)

		a.online()
		a.ends(map[string][]byte{"x": sentFirst, "x.tmp": sentTheir})
		a.noneKept()
		if !replaced.Load() {
			t.Fatal("TOCTOU hook did not fire before unlink of x.tmp")
		}
	})
}

// SAVE-15 TOCTOU: when moveSentFile is about to rename the old server name to the
// new name after acquiring both reservations, a teammate replaces the old name with
// a new file (new inode). moveSentFile must re-verify under reservation and leave
// the teammate's file untouched on both FUSE and direct engines.
func TestSentFileMovePreservesTeammateReplacementAfterReserve(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		pause := infraUnavailableBackoff
		t.Cleanup(func() { infraUnavailableBackoff = pause })
		infraUnavailableBackoff = 20 * time.Millisecond

		a.offline()
		a.quick("save x.tmp", func() bool { return a.c.save("/x.tmp", sentFirst) })
		a.begunUpload("x.tmp", nil)
		a.move("x.tmp", "y")

		var replaced atomic.Bool
		a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
			op := admit(name)
			if name == "y" && op != nil && replaced.CompareAndSwap(false, true) {
				a.teammate("x.tmp", sentTheir)
			}
			return op
		})

		a.online()
		a.ends(map[string][]byte{"x.tmp": sentTheir, "y": sentFirst})
		a.noneKept()
		if !replaced.Load() {
			t.Fatal("TOCTOU hook did not fire before moveSentFile rename")
		}
	})
}

// SAVE-15 review fix: repeated transient enginehost.ErrNoPlace replies from a
// saturated direct-engine helper (> sentTries) must retry cleanly inside
// unlinkSentFile without burning sentTries and permanently leaking the old name.
func TestSentFileUnlinkDirectRetriesOnErrNoPlace(t *testing.T) {
	a := startSentApp(t, startOfflineDirectApp)
	a.onServer("/x", sentOld)
	a.known("x")
	a.offline()
	a.quick("save x.tmp", func() bool { return a.c.save("/x.tmp", sentFirst) })
	a.begunUpload("x.tmp", nil)
	// Offline rename over an existing file leaves x.tmp to be unlinked when back online.
	a.move("x.tmp", "x")

	var busyCount atomic.Int32
	origTell := tellUnlink
	tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
		if what == unlinkExpectNow && name == "x.tmp" && busyCount.Add(1) <= sentTries+3 {
			return enginehost.ErrNoPlace
		}
		return origTell(h, what, parent, name, fields...)
	}
	t.Cleanup(func() { tellUnlink = origTell })

	a.online()
	a.ends(map[string][]byte{"x": sentFirst})
	a.noneKept()
	if got := busyCount.Load(); got <= sentTries+3 {
		t.Fatalf("expected >%d unlinkExpectNow attempts (retried past sentTries), got %d", sentTries+3, got)
	}
}
