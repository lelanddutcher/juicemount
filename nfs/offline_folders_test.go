package nfs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// Folders, rights and dates that a person sets without a link (waiting_attrs.go,
// spooled_mkdir.go). The teammate changes the server while the link of this Mac is cut.

func (a *offlineApp) fs() *juiceFS { return &juiceFS{handler: a.srv.Handler()} }

// soon runs one call of a program. Without a link it needs nobody.
func (a *offlineApp) soon(what string, do func() error) {
	a.t.Helper()
	calls, start := a.calls.Load(), time.Now()
	if err := do(); err != nil {
		a.t.Fatalf("%s: %v", what, err)
	}
	if took := time.Since(start); took > time.Second || a.calls.Load() != calls {
		a.t.Fatalf("%s took %v and called the server %d times", what, took, a.calls.Load()-calls)
	}
}

func (a *offlineApp) mkdir(name string, mode os.FileMode) {
	a.t.Helper()
	a.soon("mkdir "+name, func() error { return a.fs().MkdirAll(name, mode) })
}

// asksAgain does what a client does when the drainer had the name just then.
func (a *offlineApp) asksAgain(do func() error) error {
	err := do()
	for try := 0; errors.Is(err, errFUSETimeout) && try < 20; try++ {
		time.Sleep(10 * time.Millisecond)
		err = do()
	}
	return err
}

func (a *offlineApp) setMode(name string, mode os.FileMode) {
	a.t.Helper()
	a.soon("chmod "+name, func() error {
		return a.asksAgain(func() error { return a.srv.Handler().Change(a.fs()).Chmod(name, mode) })
	})
	if fi, err := a.fs().Lstat(name); err != nil || fi.Mode().Perm() != mode {
		a.t.Errorf("after chmod %o this Mac shows %s as %v, %v", mode, name, fi, err)
	}
}

func (a *offlineApp) setDate(name string, at time.Time) {
	a.t.Helper()
	a.soon("date of "+name, func() error {
		return a.asksAgain(func() error { return a.srv.Handler().Change(a.fs()).Chtimes(name, at, at) })
	})
	if fi, err := a.fs().Lstat(name); err != nil || !fi.IsDir() && !fi.ModTime().Equal(at) {
		a.t.Errorf("after the change of its date this Mac shows %s as %v, %v", name, fi, err)
	}
}

// hasFolder makes a folder that the server has too.
func (a *offlineApp) hasFolder(name string) {
	a.t.Helper()
	if err := a.fs().MkdirAll(name, 0o755); err != nil {
		a.t.Fatal(err)
	}
	untilTrue(a.t, name+" is there", func() bool { a.drainer.wakeNonBlocking(); _, _, there := a.has(name); return there })
}

// has is the rights and the date that the server has for name.
func (a *offlineApp) has(name string) (mode os.FileMode, date time.Time, there bool) {
	if a.cl != nil {
		at, ok := a.cl.fileAttr(name)
		return os.FileMode(at.Mode & 0o777), time.Unix(0, at.Mtime), ok
	}
	fi, err := os.Lstat(filepath.Join(a.nas, name))
	if err != nil {
		return 0, date, false
	}
	return fi.Mode().Perm(), fi.ModTime(), true
}

func (a *offlineApp) folders(dir string) (names []string) {
	if a.cl != nil {
		for _, n := range a.cl.listNames(dir) {
			if at, ok := a.cl.fileAttr(path.Join(dir, n)); ok && at.Type == 2 {
				names = append(names, path.Join(dir, n))
				names = append(names, a.folders(path.Join(dir, n))...)
			}
		}
		return names
	}
	for name := range a.tree() {
		if strings.HasSuffix(name, "/") {
			names = append(names, strings.TrimSuffix(name, "/"))
		}
	}
	return names
}

// arrives waits until nothing waits any more: folders, saves, rights and dates.
func (a *offlineApp) arrives() {
	a.t.Helper()
	a.send()
	if !pollUntil(a.t, 25*time.Second, func() bool {
		return a.spool.pendingDirCount() == 0 && a.waiting() == 0 && a.store.CountWaitingAttrs() == 0
	}) {
		a.t.Fatalf("still waiting: folders %+v, saves %s, rights and dates %+v", a.spool.listPendingDirs(), a.rows(), a.store.ListWaitingAttrs())
	}
}

// Rule 1: a tree of empty folders gets to the server, whatever the app does meanwhile.
func TestFoldersMadeOfflineReachTheServer(t *testing.T) {
	for _, then := range []string{"", "restart", "kill"} {
		t.Run("then "+then, func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				a.hasFolder("trip")
				a.offline()
				want := map[string]bool{"trip": true}
				for i := range 12 {
					at := "trip"
					for depth := range 5 {
						at = path.Join(at, fmt.Sprintf("d%d-%d", i, depth))
						a.mkdir(at, 0o755)
						want[at] = true
					}
				}
				a.mkdir("trip/private", 0o700)
				want["trip/private"] = true
				a.setDate("trip/private", chosenDate)
				switch then {
				case "restart":
					a.restart()
				case "kill":
					a.kill()
				}
				a.online()
				a.arrives()
				got := a.folders("")
				for _, name := range got {
					if !want[name] {
						t.Errorf("the server also has %s", name)
					}
					delete(want, name)
				}
				if len(want) != 0 {
					t.Errorf("%d folders are not on the server: %v", len(want), want)
				}
				if mode, date, _ := a.has("trip/private"); mode != 0o700 || !date.Equal(chosenDate) {
					t.Errorf("the private folder has %o and the date %v", mode, date)
				}
				for _, name := range got {
					if name != "trip" && !pollUntil(t, 5*time.Second, func() bool {
						e := a.store.LookupByPath(name)
						return e != nil && !e.LocalOnly && !syntheticInode(e.Inode)
					}) {
						t.Errorf("this Mac has %s as %+v", name, a.store.LookupByPath(name))
					}
				}
			})
		})
	}
}

// Rule 2: only the last names appear.
func TestFoldersThatChangeBeforeTheyArrive(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.hasFolder("trip")
		a.offline()
		for _, name := range []string{"trip/gone", "trip/a", "trip/a/in", "trip/empty", "trip/full", "trip/full/x"} {
			a.mkdir(name, 0o755)
		}
		if !a.c.save("/trip/a/in/note.txt", moveSaves[0]) {
			t.Fatal(a.c.log)
		}
		rename := func(from, to string) error { return a.fs().Rename(from, to) }
		a.soon("remove", func() error { return a.fs().RemoveDirectory("trip/gone") })
		a.soon("rename", func() error { return rename("trip/a", "trip/b") })
		a.soon("rename back and forth", func() error { return errors.Join(rename("trip/b", "trip/c"), rename("trip/c", "trip/b")) })
		if err := rename("trip/b", "trip/full"); !errors.Is(err, syscall.ENOTEMPTY) {
			t.Errorf("a rename over a folder with something in it: %v", err)
		}
		a.soon("rename over an empty folder", func() error { return rename("trip/b", "trip/empty") })
		if err := a.fs().RemoveDirectory("trip/full"); !errors.Is(err, syscall.ENOTEMPTY) {
			t.Errorf("a folder with something in it was removed: %v", err)
		}
		a.mkdir("trip/gone", 0o750) // made again
		a.online()
		a.arrives()
		want := map[string]bool{"trip": true, "trip/gone": true, "trip/empty": true, "trip/empty/in": true, "trip/full": true, "trip/full/x": true}
		for _, name := range a.folders("") {
			if !want[name] {
				t.Errorf("the server also has %s", name)
			}
			delete(want, name)
		}
		if len(want) != 0 {
			t.Errorf("the server does not have %v", want)
		}
		if mode, _, _ := a.has("trip/gone"); mode != 0o750 {
			t.Errorf("the folder that was made again has %o", mode)
		}
		if _, _, there := a.has("trip/empty/in/note.txt"); !there {
			t.Error("the file in the renamed folder is not on the server")
		}
	})
}

// Rules 3 and 4: what a teammate did with the name, or with the folder above.
func TestFolderNamesThatATeammateTook(t *testing.T) {
	setup := func(t *testing.T) *offlineApp {
		a := startOfflineApp(t)
		a.hasFolder("trip")
		a.onServer("/trip/clip.mov", moveOld)
		a.offline()
		return a
	}
	at := func(a *offlineApp, name string) string { return filepath.Join(a.nas, name) }
	t.Run("the same folder", func(t *testing.T) {
		a := setup(t)
		a.behindTheLink(func() error {
			return errors.Join(os.Mkdir(at(a, "trip/day1"), 0o755), os.WriteFile(at(a, "trip/day1/theirs.txt"), teamTheirs, 0o644))
		})
		a.mkdir("trip/day1", 0o755)
		if !a.c.save("/trip/day1/ours.txt", teamMine) {
			t.Fatal(a.c.log)
		}
		a.online()
		a.arrives()
		a.treeIs(map[string][]byte{"trip/": nil, "trip/clip.mov": moveOld, "trip/day1/": nil, "trip/day1/theirs.txt": teamTheirs, "trip/day1/ours.txt": teamMine})
	})
	t.Run("a file", func(t *testing.T) {
		a := setup(t)
		a.behindTheLink(func() error { return os.WriteFile(at(a, "trip/day1"), teamTheirs, 0o644) })
		a.mkdir("trip/day1", 0o755)
		a.mkdir("trip/day1/in", 0o755)
		a.online()
		a.arrives()
		var kept string
		for name := range a.tree() {
			if strings.HasPrefix(name, "trip/day1 (conflict") && strings.Count(name, "/") == 2 {
				kept = name
			}
		}
		if got, err := os.ReadFile(at(a, "trip/day1")); err != nil || string(got) != string(teamTheirs) {
			t.Errorf("the teammate's file has %d bytes, %v", len(got), err)
		}
		if fi, err := os.Stat(at(a, kept+"in")); kept == "" || err != nil || !fi.IsDir() {
			t.Errorf("our folder is %q, and what was in it: %v", kept, err)
		}
		if told, err := a.spool.Meta().ListFolderConflicts(5); err != nil || len(told) != 1 || told[0].OriginalPath != "trip/day1" {
			t.Errorf("the person is told %+v, %v", told, err)
		}
	})
	t.Run("the folder above is deleted", func(t *testing.T) {
		a := setup(t)
		a.behindTheLink(func() error { return os.RemoveAll(at(a, "trip")) })
		a.mkdir("trip/day1", 0o755)
		a.mkdir("trip/day1/in", 0o755)
		a.online()
		a.arrives() // the folder comes back with ours in it, and without their files
		if got := a.tree(); len(got) != 3 {
			t.Errorf("the server has %d names", len(got))
		}
		if _, _, there := a.has("trip/day1/in"); !there {
			t.Error("our folders are not on the server")
		}
	})
}

// Rule 5: the last one wins, for each kind of thing and each order of the changes.
func TestRightsAndDatesThatWereSetOffline(t *testing.T) {
	theirDate := time.Unix(1_500_000_000, 0)
	for _, then := range []string{"", "restart", "kill"} {
		for _, teammate := range []string{"nobody", "before", "after"} {
			t.Run(teammate+" "+then, func(t *testing.T) {
				a := startOfflineApp(t)
				for _, dir := range []string{"old", "old/in"} {
					a.hasFolder(dir)
				}
				a.onServer("/old/clip.mov", moveOld)
				a.arrives()
				a.offline()
				theirs := func() {
					time.Sleep(20 * time.Millisecond)
					a.behindTheLink(func() (err error) {
						for _, name := range []string{"old/in", "old/clip.mov"} {
							at := filepath.Join(a.nas, name)
							err = errors.Join(err, os.Chmod(at, 0o711), os.Chtimes(at, theirDate, theirDate))
						}
						return err
					})
					time.Sleep(20 * time.Millisecond)
				}
				if teammate == "before" {
					theirs()
				}
				a.mkdir("old/new", 0o755)
				for _, name := range []string{"old/in", "old/clip.mov", "old/new"} {
					a.setMode(name, 0o775) // the last ones count
					a.setMode(name, 0o750)
					a.setDate(name, time.Unix(1_400_000_000, 0))
					a.setDate(name, chosenDate)
				}
				if teammate == "after" {
					theirs()
				}
				switch then {
				case "restart":
					a.restart()
				case "kill":
					a.kill()
				}
				if fi, err := a.fs().Lstat("old/clip.mov"); err != nil || fi.Mode().Perm() != 0o750 || !fi.ModTime().Equal(chosenDate) {
					t.Errorf("offline this Mac shows %v, %v", fi, err)
				}
				a.online()
				a.arrives()
				for _, name := range []string{"old/in", "old/clip.mov", "old/new"} {
					wantMode, wantDate := os.FileMode(0o750), chosenDate
					if teammate == "after" && name != "old/new" {
						wantMode, wantDate = 0o711, theirDate
					}
					if mode, date, _ := a.has(name); mode != wantMode || !date.Equal(wantDate) {
						t.Errorf("the server has %s with %o and %v, want %o and %v", name, mode, date, wantMode, wantDate)
					}
					if e := a.store.LookupByPath(name); e == nil || e.Mode.Perm() != wantMode && teammate != "after" {
						t.Errorf("this Mac has %s as %+v, want %o", name, e, wantMode)
					}
				}
			})
		}
	}
}

// Rule 6: uploads into a folder move its date, so it comes after them. And a folder
// that was opened offline is open before they come, one that was closed is closed
// after them.
func TestFolderAttributesAndTheFilesInIt(t *testing.T) {
	skipRoot(t)
	a := startOfflineApp(t)
	for _, dir := range []string{"locked", "open"} {
		a.hasFolder(dir)
	}
	a.chmod("locked", 0o555)
	t.Cleanup(func() {
		_ = os.Chmod(filepath.Join(a.nas, "open"), 0o755)
		_ = os.Chmod(filepath.Join(a.nas, "new"), 0o755)
	})
	untilTrue(t, "locked", func() bool { mode, _, _ := a.has("locked"); return mode == 0o555 })
	a.offline()
	a.setMode("locked", 0o755)
	a.mkdir("new", 0o755)
	want := map[string][]byte{"locked/": nil, "open/": nil, "new/": nil}
	for _, dir := range []string{"locked", "open", "new"} {
		a.mkdir(dir+"/empty", 0o755)
		want[dir+"/empty/"] = nil
		for i := range 5 {
			name := fmt.Sprintf("%s/%d.mov", dir, i)
			if !a.c.save("/"+name, patternedPayload(3000, byte(i))) {
				t.Fatal(a.c.log)
			}
			want[name] = patternedPayload(3000, byte(i))
		}
		a.setDate(dir, chosenDate)
	}
	a.setMode("open", 0o555)
	a.setMode("new", 0o555)
	a.online()
	a.arrives()
	for dir, wantMode := range map[string]os.FileMode{"locked": 0o755, "open": 0o555, "new": 0o555} {
		if mode, date, _ := a.has(dir); mode != wantMode || !date.Equal(chosenDate) {
			t.Errorf("the server has %s with %o and %v, want %o and %v", dir, mode, date, wantMode, chosenDate)
		}
	}
	a.treeIs(want)
}

// A name that changed offline changes the server's folder too, and with that the date of
// the folder: the date that was set here comes after it.
func TestDateOfAFolderWhoseNamesChanged(t *testing.T) {
	a := startOfflineApp(t)
	for _, dir := range []string{"from", "to", "less", "link"} {
		a.hasFolder(dir)
	}
	a.onServer("/from/x", moveOld)
	a.onServer("/from/stays", moveOld)
	a.onServer("/less/y", moveOld)
	nextSecond()
	a.offline()
	a.steps(stepMove("from/x", "to/x"), stepMove("less/y", "less/z"), stepRemove("less/z"))
	if err := (&juiceFS{handler: a.srv.Handler()}).Symlink("x", "link/l"); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"from", "to", "less", "link"} {
		a.setDate(dir, chosenDate)
	}
	a.looksLate()
	a.online()
	a.arrives()
	for _, dir := range []string{"from", "to", "less", "link"} {
		if _, date, _ := a.has(dir); !date.Equal(chosenDate) {
			t.Errorf("the server has %s with %v, want %v", dir, date, chosenDate)
		}
	}
}

// nextSecond waits for it. This Mac knows a date by its second only: a change by the app in
// the second in which the folder was made would look like the date that it knew.
func nextSecond() { time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second))) }

// looksLate holds back the look at everything that waits, so that a change of a folder on
// the server finds only the look that it makes itself.
func (a *offlineApp) looksLate() {
	a.drainer.attrsNotBefore.Store(time.Now().Add(700 * time.Millisecond).UnixNano())
}

// A stop in the middle of an upload leaves a hidden file on the server. The app removes it
// after the next start, and that moves the date of its folder.
func TestDateOfAFolderWithTheRestOfAnUpload(t *testing.T) {
	a := startOfflineApp(t)
	a.hasFolder("d")
	a.onServer("/d/x", moveOld)
	instance, _ := a.drainer.instanceID()
	rest := filepath.Join(a.nas, "d", fmt.Sprintf("%s%s-1-%x-1-x", drainStagePrefix, instance, time.Now().Add(-time.Hour).UnixNano()))
	if err := errors.Join(os.WriteFile(rest, moveTag, 0o644), a.spool.Meta().NoteStageDir("d", time.Now().UnixNano())); err != nil {
		t.Fatal(err)
	}
	nextSecond()
	a.offline()
	a.setDate("d", chosenDate)
	a.restart()
	a.looksLate()
	a.online()
	untilTrue(t, "the rest of the upload goes away", func() bool { a.send(); _, err := os.Lstat(rest); return os.IsNotExist(err) })
	a.arrives()
	if _, date, _ := a.has("d"); !date.Equal(chosenDate) {
		t.Errorf("the server has the folder with %v, want %v", date, chosenDate)
	}
}

// An upload into the folder runs when the link goes, and the date is set before the link is
// back. The upload ends after that: its change is older than the date for the person, and
// newer for the server.
func TestDateOfAFolderWithAnUploadOnItsWay(t *testing.T) {
	for _, ended := range []bool{false, true} { // the app has got an error, and juicefs goes on
		t.Run(fmt.Sprint("with an error ", ended), func(t *testing.T) {
			noUploadSteps(t)
			a := startOfflineApp(t)
			a.hasFolder("d")
			a.onServer("/d/x", moveOld)
			goOn := make(chan struct{})
			came, _ := a.atStep("d/y", "begin", func() { <-goOn })
			a.steps(stepSave("d/y", moveSaves[0]))
			untilTrue(t, "the upload runs", func() bool { a.send(); return came.Load() })
			if ended {
				a.drainer.ownChanges.begin("d/z")(syscall.EIO)
			}
			nextSecond()
			a.offline()
			if ended {
				close(goOn)
				a.idle()
			}
			a.setDate("d", chosenDate)
			nextSecond()
			a.behindTheLink(func() error { return os.WriteFile(filepath.Join(a.nas, "d", "z"), moveOld, 0o644) })
			a.online()
			if !ended {
				close(goOn)
			}
			a.arrives()
			if _, date, _ := a.has("d"); !date.Equal(chosenDate) {
				t.Errorf("the server has the folder with %v, want %v", date, chosenDate)
			}
		})
	}
}

// The server was asked to make a folder, and the link went before the answer. It can have
// the folder under this name, so a rename or a removal here alone would leave that there
// for everyone. Also after a restart.
func TestFolderThatTheServerMayHave(t *testing.T) {
	jfs, root, spool, drainer, fake := newSpooledMkdirFixture(t)
	names := []string{"w/renamed", "w/removed"}
	t.Cleanup(func() { pin.SetOffline(false) })
	for i, name := range names {
		pin.SetOffline(i == 1) // one is made with a link, and one without
		if err := jfs.MkdirAll(name, 0o775); err != nil {
			t.Fatal(err)
		}
	}
	pin.SetOffline(false)
	drainer.dirInodes.ctl.testExchange = func(msg []byte, n int) ([]byte, error) {
		answer, err := fake.exchange(msg, n)
		if binary.BigEndian.Uint32(msg) == jfsMsgMkdirInode {
			answer = []byte{byte(syscall.EIO)}
		}
		return answer, err
	}
	for _, name := range names {
		p, _ := spool.pendingDir(name)
		drainer.materializeDir(p)
	}
	drainer.dirInodes.ctl.testExchange = fake.exchange
	pin.SetOffline(true)
	if err := jfs.MkdirAll("w/new", 0o755); err != nil {
		t.Fatal(err)
	}
	spool.dirs.mu.Lock()
	spool.dirs.byPath = nil // as after a restart
	spool.dirs.mu.Unlock()
	if err := spool.loadPendingDirs(); err != nil {
		t.Fatal(err)
	}
	rename, remove := func() error { return jfs.Rename(names[0], "w/other") }, func() error { return jfs.RemoveDirectory(names[1]) }
	for i, do := range []func() error{rename, remove} {
		if err := do(); !errors.Is(err, pin.ErrOfflineNotAvailable) {
			t.Errorf("the change of %s without a link: %v", names[i], err)
		}
	}
	if err := jfs.Rename("w/new", "w/newer"); err != nil { // nobody asked for this one
		t.Error(err)
	}
	pin.SetOffline(false)
	for i, do := range []func() error{rename, remove} {
		if err := do(); !errors.Is(err, errFUSETimeout) {
			t.Errorf("the change of %s before it is made: %v", names[i], err)
		}
	}
	drainer.dirRetry.reset()
	drainer.materializePendingDirs()
	for i, do := range []func() error{rename, remove} {
		if err := do(); err != nil {
			t.Errorf("the change of %s: %v", names[i], err)
		}
	}
	there, err := os.ReadDir(filepath.Join(root, "w"))
	if err != nil || len(there) != 2 || there[0].Name() != "newer" || there[1].Name() != "other" {
		t.Errorf("the server has %v, %v", there, err)
	}
	if fi, err := os.Lstat(filepath.Join(root, "w/other")); err != nil || fi.Mode().Perm() != 0o775 {
		t.Errorf("the renamed folder on the server: %v, %v", fi, err)
	}
}

// The name of the folder is in use when the link is back, so nobody can look at its date yet.
// A new folder in it waits for the look, as an upload does.
func TestDateOfAFolderThatIsInUse(t *testing.T) {
	a := startOfflineApp(t)
	a.hasFolder("d")
	nextSecond()
	a.offline()
	a.mkdir("d/new", 0o755)
	a.setDate("d", chosenDate)
	var free atomic.Int64
	free.Store(math.MaxInt64)
	a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
		if name == "d" && time.Now().UnixNano() < free.Load() {
			return nil
		}
		return admit(name)
	})
	nextSecond()
	a.online()
	free.Store(time.Now().Add(700 * time.Millisecond).UnixNano())
	a.arrives()
	if _, date, _ := a.has("d"); !date.Equal(chosenDate) {
		t.Errorf("the server has the folder with %v, want %v", date, chosenDate)
	}
	if _, _, there := a.has("d/new"); !there {
		t.Error("the new folder is not there")
	}
}

// A restart set a save over the file aside, and it stays in the person's list. What is set
// after that is for the file that the server has.
func TestDateBesideASaveThatWasSetAside(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart before it %v", again), func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.onServer("/x", moveOld)
			a.offline()
			fh := a.emptied("x")
			a.write(fh, 0, moveSaves[0], stOK)
			if st := a.c.commit(fh); st != stOK {
				t.Fatal(st)
			}
			a.stopAndStart(theStop{})
			a.online()
			if saves, err := a.spool.FailedSaves(); err != nil || len(saves) != 1 {
				t.Fatalf("%d failed saves, %v", len(saves), err)
			}
			early := chosenDate.Add(-time.Hour)
			a.setDate("x", early)
			untilTrue(t, "the first date", func() bool { a.send(); _, date, _ := a.has("x"); return date.Equal(early) })
			a.offline()
			if again {
				a.stopAndStart(theStop{})
			}
			a.setDate("x", chosenDate)
			a.setMode("x", 0o600)
			a.online()
			a.arrives()
			if mode, date, _ := a.has("x"); mode != 0o600 || !date.Equal(chosenDate) {
				t.Errorf("the server has x with %o and %v", mode, date)
			}
			a.treeIs(map[string][]byte{"x": moveOld})
		})
	}
}

// A file that was made here has a number of this Mac only. After a restart its record on the
// server is known by the name that it had before a rename without a link.
func TestDateOfAFileThatWasRenamedBeforeARestart(t *testing.T) {
	a := startStoppableApp(t, false)
	a.hasFolder("d")
	if !a.c.save("/x", moveOld) {
		t.Fatal(a.c.log)
	}
	untilTrue(t, "x is there", func() bool { a.send(); _, _, there := a.has("x"); return there && a.waiting() == 0 })
	a.offline()
	a.steps(stepMove("x", "d/y"))
	a.stopAndStart(theStop{})
	a.setDate("d/y", chosenDate)
	a.setMode("d/y", 0o600)
	a.online()
	a.arrives()
	if mode, date, _ := a.has("d/y"); mode != 0o600 || !date.Equal(chosenDate) {
		t.Errorf("the server has d/y with %o and %v", mode, date)
	}
}

// A save over the file ends, and a rename keeps what waits for it.
func TestWhatEndsAWaitingDate(t *testing.T) {
	a := startOfflineApp(t)
	for _, name := range []string{"saved", "moved", "replaced"} {
		a.onServer("/"+name, moveOld)
	}
	a.offline()
	for _, name := range []string{"saved", "moved", "replaced"} {
		a.setDate(name, chosenDate)
		a.setMode(name, 0o600)
	}
	a.saveOver("saved", moveSaves[1])
	if a.c.renameStatus("/moved", "/moved2") != stOK || !a.c.save("/new.tmp", moveSaves[2]) || a.c.renameStatus("/new.tmp", "/replaced") != stOK {
		t.Fatal(a.c.log)
	}
	a.online()
	a.arrives()
	a.treeIs(map[string][]byte{"saved": moveSaves[1], "moved2": moveOld, "replaced": moveSaves[2]})
	if mode, date, _ := a.has("moved2"); mode != 0o600 || !date.Equal(chosenDate) {
		t.Errorf("the renamed file has %o and %v", mode, date)
	}
	if mode, date, _ := a.has("saved"); mode != 0o600 || date.Equal(chosenDate) {
		t.Errorf("the file that was saved again has %o and %v: the date was for the bytes before", mode, date)
	}
	if mode, date, _ := a.has("replaced"); mode == 0o600 || date.Equal(chosenDate) {
		t.Errorf("the new file has %o and %v of the one that it replaced", mode, date)
	}
}

// Rule 9: macOS's own files do not fill the list.
func TestMacOSFilesLeaveNothingWaiting(t *testing.T) {
	a := startOfflineApp(t)
	for _, name := range []string{"clip.mov", "._clip.mov", ".DS_Store"} {
		a.onServer("/"+name, moveOld)
	}
	a.offline()
	h := a.srv.Handler()
	for _, name := range []string{"._clip.mov", ".DS_Store"} {
		if err := errors.Join(h.Change(a.fs()).Chmod(name, 0o600), h.Change(a.fs()).Chtimes(name, chosenDate, chosenDate)); err != nil {
			t.Error(err)
		}
	}
	if n := a.store.CountWaitingAttrs(); n != 0 {
		t.Errorf("%d wait: %+v", n, a.store.ListWaitingAttrs())
	}
}

// Rule 8: thousands of folders wait, and a save goes first, also one in the last folder.
func TestSavesGoBeforeWaitingFolders(t *testing.T) {
	jfs, root, spool, d, fake := newSpooledMkdirFixture(t)
	reservedNumbers(t, jfs, root, fake)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	const folders = 1500
	last := ""
	for i := range folders {
		last = fmt.Sprintf("w/d%04d", i)
		if err := jfs.MkdirAll(last, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	last += "/in"
	if err := jfs.MkdirAll(last, 0o755); err != nil {
		t.Fatal(err)
	}
	// The server is far away: after w it makes no more folders until go on. The order is
	// counted and not timed, because the machine of a test can be slow.
	var mu sync.Mutex
	var order []string
	goOn := make(chan struct{})
	made := d.onDirMaterialized
	d.SetOnDirMaterialized(func(name string, inode uint64) {
		made(name, inode)
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
		if name != "w" {
			<-goOn
		}
	})
	save := func(name string) {
		simulateNFSCreateThenWrite(t, jfs, name, moveOld, 1<<20)
		spool.sweepOnce(0)
	}
	arrives := func(name string) {
		if !pollUntil(t, 20*time.Second, func() bool { _, err := os.Stat(filepath.Join(root, name)); return err == nil }) {
			t.Errorf("%s did not arrive, %d folders wait", name, spool.pendingDirCount())
		}
	}
	pin.SetOffline(false)
	d.Start()
	defer d.Stop(20 * time.Second)
	save("w/beside.mov")
	arrives("w/beside.mov") // while every folder that is on its way hangs
	save(last + "/deep.mov")
	mu.Lock()
	before := len(order)
	mu.Unlock()
	close(goOn)
	arrives(last + "/deep.mov")
	mu.Lock()
	after := slices.Index(order, last) - before
	mu.Unlock()
	// The ones that are on their way, and the ones that were chosen before the save came.
	if after < 0 || after > 4*foldersAtOnce {
		t.Errorf("%d folders were made before the one that the save needs", after)
	}
	if !pollUntil(t, 60*time.Second, func() bool { return spool.pendingDirCount() == 0 }) {
		t.Errorf("%d folders are left", spool.pendingDirCount())
	}
}

// The judge, alone: every order of the three clocks.
func TestWhoseDateIsTheLastOne(t *testing.T) {
	for _, c := range []struct {
		now, was int64
		same     bool
	}{{5e9 + 7, 5e9 + 7, true}, {5e9 + 7, 5e9, true}, {5e9 + 7, 5e9 + 8, false}, {6e9, 5e9, false}, {5, noDate, false}} {
		if knownDate(c.now, c.was) != c.same {
			t.Errorf("%d against %d: not %v", c.now, c.was, c.same)
		}
	}
}
