package nfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A save in place gives the name a new file, and that file belongs to this user. A
// teammate's file must keep its owner, so the save goes into it. The mount shows every
// file as this user's (juicefs patch 0049): only Redis knows the owner. The kernel's
// word must not be taken for it, also not while Redis is silent.
func TestSaveInPlaceAsksRedisForTheOwner(t *testing.T) {
	skipRoot(t)
	me := uint32(os.Geteuid())
	for _, c := range []struct {
		what    string
		owner   uint32
		silent  bool
		newFile bool
	}{
		{"mine", me, false, true},
		{"a teammate's", me + 1, false, false},
		{"root's", 0, false, false},
		{"no answer", me, true, false},
	} {
		for _, when := range []string{"at the save", "at the upload"} {
			t.Run(c.what+", "+when, func(t *testing.T) {
				jfs, spool, d, root, _ := startStaleVolume(t)
				h, dest := jfs.handler, filepath.Join(root, "x")
				putListed(t, jfs, dest, "x", teamOld)
				silent := c.silent
				redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, name string, inode uint64) (metadata.FileNow, error) {
					if silent {
						return metadata.FileNow{}, context.DeadlineExceeded
					}
					now, err := rc.FileAt(ctx, folder, name, inode)
					now.Owner = c.owner
					return now, err
				}
				t.Cleanup(func() { redisFileAt = (*metadata.RedisClient).FileAt })
				if when == "at the save" {
					base, _, ok, err := h.baseOver("x", h.store.LookupByPath("x"))
					if err != nil || ok != c.newFile {
						t.Fatalf("a new file takes its place: %v, %v; base %+v", ok, err, base)
					}
					return
				}
				// Without a link nobody can say whose the file is, and the save is taken.
				pin.SetOffline(true)
				t.Cleanup(func() { pin.SetOffline(false) })
				base, epoch, ok, err := h.baseOver("x", h.store.LookupByPath("x"))
				if err != nil || !ok || base.Kind != metadata.SpoolBaseReplace || !base.Keep {
					t.Fatalf("offline: %+v, %v, %v", base, ok, err)
				}
				e, err := spool.openOver("x", base, epoch)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := e.WriteAt(teamMine, 0); err != nil {
					t.Fatal(err)
				}
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
				before := inodeAt(t, dest)
				pin.SetOffline(false)
				drainAllForTest(t, d)
				if c.silent { // nothing is decided, and nothing has changed
					wantFiles(t, dest, teamOld)
					if row, err := spool.Meta().Get(e.ID()); err != nil || row.DrainState != metadata.DrainReady {
						t.Errorf("the save is %s, %v", row.DrainState, err)
					}
					return
				}
				wantFiles(t, dest, teamMine)
				if after := inodeAt(t, dest); (after != before) != c.newFile {
					t.Errorf("the server's file had the number %d and has %d", before, after)
				}
			})
		}
	}
}

func inodeAt(t *testing.T, name string) uint64 {
	t.Helper()
	fi, err := os.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	return statInode(fi)
}

// closesTo waits until the folder at name has the rights 0555 on the server and nothing
// waits for it any more.
func (a *offlineApp) closesTo(name string) {
	a.t.Helper()
	at := filepath.Join(a.nas, name)
	a.t.Cleanup(func() { _ = os.Chmod(at, 0o755) }) // the test's own clean-up
	untilTrue(a.t, name+" is closed", func() bool {
		a.send()
		fi, err := os.Stat(at)
		return err == nil && fi.Mode().Perm() == 0o555 && len(a.store.ListFolderRights()) == 0
	})
	if e := a.store.LookupByPath(name); e == nil || e.Mode.Perm() != 0o555 {
		a.t.Errorf("this Mac shows %s as %+v", name, e)
	}
}

func (a *offlineApp) chmod(name string, mode os.FileMode) {
	a.t.Helper()
	h := a.srv.Handler()
	if err := h.Change(&juiceFS{handler: h}).Chmod(name, mode); err != nil {
		a.t.Fatalf("chmod %o %s: %v", mode, name, err)
	}
}

func (a *offlineApp) folder(name string) {
	a.t.Helper()
	if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll(name, 0o755); err != nil {
		a.t.Fatal(err)
	}
	if a.cut.Load() {
		return
	}
	untilTrue(a.t, name+" is there", func() bool { _, err := os.Stat(filepath.Join(a.nas, name)); return err == nil })
}

// The server can close a folder only after it has done in it what this Mac did without a
// link. Else it refuses the new name, and the file keeps the old one.
func TestFolderIsClosedAfterTheNamesInIt(t *testing.T) {
	for name, steps := range map[string][]moveStep{
		"a file gets another name": {stepMove("d/x", "d/y")},
		"a file goes out":          {stepMove("d/x", "e/y")},
		"a file comes in":          {stepMove("e/x", "d/y")},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.folder("d")
			a.folder("e")
			a.onServer("/d/x", moveOld)
			a.onServer("/e/x", moveBackup)
			a.uploads(false)
			a.steps(stepSave("d/z", moveSaves[2]))
			a.chmod("d", 0o555)
			if n := len(a.store.ListFolderRights()); n != 1 {
				t.Fatalf("%d folders wait", n)
			}
			a.offline()
			a.steps(steps...)
			a.uploads(true)
			a.online()
			a.closesTo("d")
			want := map[string][]byte{"d/": nil, "e/": nil, "d/x": moveOld, "d/z": moveSaves[2], "e/x": moveBackup}
			switch name {
			case "a file gets another name":
				delete(want, "d/x")
				want["d/y"] = moveOld
			case "a file goes out":
				delete(want, "d/x")
				want["e/y"] = moveOld
			case "a file comes in":
				delete(want, "e/x")
				want["d/y"] = moveBackup
			}
			a.treeIs(want)
		})
	}
}

// What becomes of a save must not keep its folder open for ever, and a save that goes on
// must not find it closed.
func TestFolderIsClosedAfterItsSaves(t *testing.T) {
	t.Run("a conflict copy", func(t *testing.T) {
		a := startOfflineApp(t)
		a.folder("d")
		a.onServer("/d/x", teamOld)
		a.known("d/x")
		a.uploads(false)
		a.saveOver("d/x", teamMine)
		a.teammate("d/x", teamTheirs)
		a.chmod("d", 0o555)
		if n := len(a.store.ListFolderRights()); n != 1 {
			t.Fatalf("%d folders wait", n)
		}
		a.uploads(true)
		a.closesTo("d")
		tree := a.tree()
		copies := a.conflictCopies("d/x")
		if len(copies) != 1 || len(tree) != 3 {
			t.Fatalf("the server has %d names, copies %q", len(tree), copies)
		}
		if got, err := os.ReadFile(copies[0]); err != nil || string(got) != string(teamMine) || string(tree["d/x"]) != string(teamTheirs) {
			t.Errorf("the copy has %d bytes, the name has %d, %v", len(got), len(tree["d/x"]), err)
		}
	})
	t.Run("a save that a stop cut", func(t *testing.T) {
		eachStop(t, func(t *testing.T, a *offlineApp, how theStop) {
			if how.kept {
				t.Skip("the program goes on")
			}
			a.folder("d")
			a.onServer("/d/x", teamOld)
			fh := a.emptied("d/x")
			a.write(fh, 0, teamMine, stOK)
			if st := a.c.commit(fh); st != stOK {
				t.Fatal(st)
			}
			a.chmod("d", 0o555)
			if fi, err := os.Stat(filepath.Join(a.nas, "d")); err != nil || fi.Mode().Perm() != 0o755 {
				t.Fatalf("closed before the save is sent: %v, %v", fi.Mode(), err)
			}
			a.stopAndStart(how) // half a save in place is set aside
			a.closesTo("d")
			a.treeIs(map[string][]byte{"d/": nil, "d/x": teamOld})
			if saves, err := a.spool.FailedSaves(); err != nil || len(saves) != 1 {
				t.Errorf("%d failed saves, %v", len(saves), err)
			}
		})
	})
	t.Run("a save that had no room", func(t *testing.T) {
		a := startStoppableApp(t, false)
		a.folder("d")
		a.onServer("/d/x", teamOld)
		fh := a.emptied("d/x")
		a.write(fh, 0, teamMine, stOK)
		a.full(func() { a.write(fh, len(teamMine), teamMine, stNoSpace) })
		a.chmod("d", 0o555)
		a.idle()
		a.closesTo("d")
		a.treeIs(map[string][]byte{"d/": nil, "d/x": teamOld})
	})
}

// The link goes away before the server has a new folder. The folder is filled, closed and
// renamed here, and the server gets it under the new name, with all files, and closed.
func TestClosedFolderThatIsRenamedOffline(t *testing.T) {
	for _, stop := range []bool{false, true} {
		a := startOfflineApp(t)
		a.onServer("/x", moveOld)
		dir := metadata.MakeEntry("n", true, 0, time.Now(), 1<<63|9)
		dir.LocalOnly = true
		if err := errors.Join(a.spool.loadPendingDirs(), a.spool.addPendingDir("n", dir.Inode), a.store.Insert(dir)); err != nil {
			t.Fatal(err)
		}
		a.offline()
		a.steps(stepSave("n/a", moveSaves[0]), stepSave("n/b", moveSaves[1]), stepMove("x", "n/x"))
		a.chmod("n", 0o555)
		a.steps(stepMove("n", "m"))
		if stop {
			a.restart()
		}
		a.online()
		a.closesTo("m")
		a.treeIs(map[string][]byte{"m/": nil, "m/a": moveSaves[0], "m/b": moveSaves[1], "m/x": moveOld})
	}
}
