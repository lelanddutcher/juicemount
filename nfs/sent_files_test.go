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

func (a *offlineApp) saveByRename(name string, body []byte) {
	a.t.Helper()
	a.quick("save "+name, func() bool { return a.c.save("/"+name+".tmp", body) && a.c.rename("/"+name+".tmp", "/"+name) })
}

func (a *offlineApp) move(from, to string) {
	a.t.Helper()
	a.quick("mv "+from+" "+to, func() bool { return a.c.rename("/"+from, "/"+to) })
}

// noneKept checks that no record of a begun upload is left, and no copy.
func (a *offlineApp) noneKept() {
	a.t.Helper()
	untilTrue(a.t, "the records of begun uploads are gone", func() bool {
		a.drainer.wakeNonBlocking()
		files, err := a.spool.Meta().SentFiles()
		copies, _ := os.ReadDir(filepath.Join(a.dir, "spool", sentCopiesDir))
		return err == nil && len(files) == 0 && len(copies) == 0
	})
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
		"half sent, then over another file": {false, func(a app) { a.saveByRename("z", sentLast); inPlace(a) }, "x", true, func(a app) { a.move("x", "z") }, map[string][]byte{"z": sentFirst}},
	} {
		starts := map[string]func(*testing.T) *offlineApp{"": startOfflineApp}
		if tc.direct {
			starts[", without a mount"] = startOfflineDirectApp
		}
		for engine, start := range starts {
			t.Run(name+engine, func(t *testing.T) {
				a := startSentApp(t, start)
				a.onServer("/x", sentOld)
				a.offline()
				tc.before(a)
				var cut func(string)
				if tc.half {
					cut = firstPart(t)
				}
				a.begunUpload(tc.upload, cut)
				tc.then(a)
				if len(name)%2 == 0 { // the records outlive the app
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
