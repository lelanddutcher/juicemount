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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

const stNxio = 6 // NFS3ERR_NXIO: not available offline

// offlineApp is a timeoutApp whose link to the server can be cut. The mount then
// answers nothing for hang, and after it an I/O error, as macFUSE does on a Mac.
type offlineApp struct {
	*timeoutApp
	c     *macClient
	nas   string
	cut   atomic.Bool
	calls atomic.Int64 // changes of names that went to the mount without a link
	hang  time.Duration
	cl    *cutClient // the engine without a mount, or nil
}

// cutClient is the helper of the engine without a mount, behind the same link.
type cutClient struct {
	*pubDoorClient
	a *offlineApp
}

func (c *cutClient) dead(change bool) bool {
	if !c.a.cut.Load() {
		return false
	}
	if change {
		return c.a.dead()
	}
	time.Sleep(c.a.hang)
	return true
}

func (c *cutClient) Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error) {
	if c.dead(false) {
		return wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.Lookup(ctx, parent, name)
}

func (c *cutClient) GetAttr(ino uint64, d time.Duration) (wire.Attr, error) {
	if c.dead(false) {
		return wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.GetAttr(ino, d)
}

func (c *cutClient) Unlink(ctx context.Context, parent uint64, name string) error {
	if c.dead(true) {
		return syscall.EIO
	}
	return c.pubDoorClient.Unlink(ctx, parent, name)
}

func (c *cutClient) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	if c.dead(true) {
		return syscall.EIO
	}
	return c.pubDoorClient.Rename(ctx, parent, name, newParent, newName, flags)
}

// run starts the app on the engine that the test is for.
func (a *offlineApp) run() {
	var eng Engine
	if a.cl != nil {
		direct := newDirectEngine(newDSource(a.cl, enginehost.Status{State: enginehost.StateReady}))
		a.t.Cleanup(func() { _ = direct.Close() })
		eng = direct
	}
	a.timeoutApp = startTimeoutAppOn(a.t, a.dir, eng)
	a.c = a.dial()
}

// startOfflineDirectApp is startOfflineApp on the engine without a mount.
func startOfflineDirectApp(t *testing.T) *offlineApp { return startOfflineAppOn(t, true) }

func startOfflineApp(t *testing.T) *offlineApp { return startOfflineAppOn(t, false) }

func startOfflineAppOn(t *testing.T, direct bool) *offlineApp {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	was := pin.IsUserOffline()
	a := &offlineApp{timeoutApp: &timeoutApp{t: t, dir: t.TempDir()}, hang: 1500 * time.Millisecond}
	a.nas = filepath.Join(a.dir, "nas")
	if direct {
		a.cl = &cutClient{newPubDoorClient(), a}
		a.cl.children[1] = map[string]uint64{} // an empty volume
	}
	a.run()
	ren, rem, lst := mountRename, mountRemove, kernelLstat
	kernelLstat = func(name string, st *unix.Stat_t) error {
		if a.cut.Load() {
			time.Sleep(a.hang)
			return unix.EIO
		}
		return lst(name, st)
	}
	mountRename = func(from, to string) error {
		if a.dead() {
			return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		}
		return ren(from, to)
	}
	mountRemove = func(name string) error {
		if a.dead() {
			return &os.PathError{Op: "remove", Path: name, Err: syscall.EIO}
		}
		return rem(name)
	}
	t.Cleanup(func() {
		a.link(true)
		pin.SetOffline(was)
		a.stop()
		mountRename, mountRemove, kernelLstat = ren, rem, lst
	})
	return a
}

func (a *offlineApp) dead() bool {
	if !a.cut.Load() {
		return false
	}
	a.calls.Add(1)
	time.Sleep(a.hang)
	return true
}

// link cuts the link, or brings it back. The app knows it only through offline.
func (a *offlineApp) link(up bool) {
	a.t.Helper()
	mode := os.FileMode(0o755)
	if !up {
		mode = 0 // any other call to the mount gets an error
	}
	a.cut.Store(!up)
	if err := os.Chmod(a.nas, mode); err != nil {
		a.t.Fatal(err)
	}
}

func (a *offlineApp) offline() {
	a.link(false)
	pin.SetOffline(true)
}

func (a *offlineApp) online() {
	a.link(true)
	pin.SetOffline(false)
	a.drainer.wakeNonBlocking()
}

func (a *offlineApp) restart() {
	a.t.Helper()
	a.stop()
	mode, cut := os.FileMode(0o755), a.cut.Load()
	if cut { // startTimeoutApp makes the folder
		mode = 0
	}
	a.link(true)
	a.run()
	if mode == 0 {
		a.link(false)
	}
}

// quick runs one step of an application and fails the test when it takes a
// second, needs "try later", or calls the mount without a link.
func (a *offlineApp) quick(what string, step func() bool) {
	a.t.Helper()
	calls, start := a.calls.Load(), time.Now()
	a.c.log, a.c.end = nil, start.Add(2*time.Second)
	defer func() { a.c.end = time.Time{} }()
	ok := step()
	took := time.Since(start)
	if !ok || took >= time.Second || a.calls.Load() != calls {
		a.t.Fatalf("%s: ok %v after %v, %d calls to the dead mount\n%s", what, ok, took.Round(time.Millisecond),
			a.calls.Load()-calls, strings.Join(a.c.log[max(0, len(a.c.log)-12):], "\n"))
	}
}

// onServer makes name with body through the app and waits for the upload.
func (a *offlineApp) onServer(name string, body []byte) {
	a.t.Helper()
	if !a.c.save(name, body) || a.uploaded(20*time.Second) != 0 {
		a.t.Fatalf("setup %s: %s", name, strings.Join(a.c.log, "\n"))
	}
}

// ends waits for the uploads and compares the server's folder with want.
func (a *offlineApp) ends(want map[string][]byte) {
	a.t.Helper()
	for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if n := a.uploaded(100 * time.Millisecond); n != 0 {
		a.t.Errorf("%d uploads left: %s", n, a.rows())
	}
	names, read := a.server()
	for _, name := range names {
		if _, ok := want[name]; !ok {
			a.t.Errorf("the server also has %q", name)
		}
	}
	for name, body := range want {
		if got := read(name); !bytes.Equal(got, body) {
			a.t.Errorf("the server's %s has %d bytes, want %d (of %q); %s", name, len(got), len(body), names, a.rows())
		}
	}
}

// server lists the volume, and reads a file of it.
func (a *offlineApp) server() (names []string, read func(name string) []byte) {
	if a.cl != nil {
		return a.cl.listNames(""), func(name string) []byte { b, _ := a.cl.fileBytes(name); return b }
	}
	entries, err := os.ReadDir(a.nas)
	if err != nil {
		a.t.Fatal(err)
	}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names, func(name string) []byte { b, _ := os.ReadFile(filepath.Join(a.nas, name)); return b }
}

// waiting counts the saves whose upload is still tried.
func (a *offlineApp) waiting() (n int) {
	if err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE drain_state NOT IN ('done','failed') AND retired_by=0)+
 (SELECT count(*) FROM spool_completion_holds)`).Scan(&n); err != nil {
		a.t.Fatal(err)
	}
	return n
}

func (a *offlineApp) rows() string {
	rows, err := a.spool.Meta().ListAll()
	if err != nil {
		return err.Error()
	}
	var out []string
	for _, r := range rows {
		base, _, _ := a.spool.Meta().DrainBase(r.ID)
		out = append(out, r.NFSPath+" "+string(r.DrainState)+" "+base.Kind.String()+" "+r.LastError)
	}
	return strings.Join(out, "; ")
}

func (a *offlineApp) shows(when string, want map[string][]byte) {
	a.t.Helper()
	for name, body := range want {
		if _, ok := a.spool.LookupActive(name); !ok && a.cut.Load() {
			if a.store.LookupByPath(name) == nil {
				a.t.Errorf("%s: %s is gone", when, name)
			}
			continue // its bytes are on the server only
		}
		a.holds(a.c, when, "/"+name, body, false)
	}
	infos, err := (&juiceFS{handler: a.srv.Handler()}).ReadDir("")
	if err != nil {
		a.t.Fatal(err)
	}
	for _, fi := range infos {
		if _, ok := want[fi.Name()]; !ok {
			a.t.Errorf("%s: the folder also lists %q", when, fi.Name())
		}
	}
}

// An editor on a plane saves: X.tmp is written and renamed to X. The calls are
// the ones of macOS in the log of the gate run (cp, then mv).
func TestOfflineSaveByRename(t *testing.T) { offlineSaves(t, startOfflineApp) }

func TestOfflineSaveByRenameWithoutAMount(t *testing.T) { offlineSaves(t, startOfflineDirectApp) }

func offlineSaves(t *testing.T, start func(t *testing.T) *offlineApp) {
	old, tag := patternedPayload(5000, 1), patternedPayload(4096, 2)
	first, second, newTag := patternedPayload(4000, 3), patternedPayload(3000, 4), patternedPayload(4096, 5)
	const hidden = ".nfs.2005111e.4617"
	type step struct {
		what string
		run  func(a *offlineApp) bool
	}
	save := func(name string, body []byte) step {
		return step{"save " + name, func(a *offlineApp) bool { return a.c.save("/"+name, body) }}
	}
	remove := func(name string) step {
		return step{"remove " + name, func(a *offlineApp) bool {
			st := a.c.remove("/" + name)
			return st == stOK || (st == stNoEnt && name[0] == '.') // the kernel removes a ".nfs." file and takes any answer
		}}
	}
	rename := func(from, to string) step {
		return step{"rename " + from + " " + to, func(a *offlineApp) bool { return a.c.rename("/"+from, "/"+to) }}
	}
	for name, tc := range map[string]struct {
		server map[string][]byte
		steps  []step
		want   map[string][]byte
	}{
		"plain": {map[string][]byte{"x": old},
			[]step{save("x.tmp", first), rename("x.tmp", "x")},
			map[string][]byte{"x": first}},
		"cp makes and removes the ._ file of the tmp name": {map[string][]byte{"x": old, "._x": tag},
			[]step{save("._x.tmp", newTag), save("x.tmp", first), remove("._x.tmp"), rename("x.tmp", "x")},
			map[string][]byte{"x": first, "._x": tag}},
		"with a tag": {map[string][]byte{"x": old, "._x": tag},
			[]step{save("x.tmp", first), save("._x.tmp", newTag), rename("x.tmp", "x"), rename("._x.tmp", "._x")},
			map[string][]byte{"x": first, "._x": newTag}},
		"a tag for the first time": {map[string][]byte{"x": old},
			[]step{save("x.tmp", first), save("._x.tmp", newTag), rename("x.tmp", "x"), rename("._x.tmp", "._x")},
			map[string][]byte{"x": first, "._x": newTag}},
		"twice": {map[string][]byte{"x": old, "._x": tag},
			[]step{save("x.tmp", first), save("._x.tmp", tag), rename("x.tmp", "x"), rename("._x.tmp", "._x"),
				save("x.tmp", second), save("._x.tmp", newTag), rename("x.tmp", "x"), rename("._x.tmp", "._x")},
			map[string][]byte{"x": second, "._x": newTag}},
		"twice, a new file": {nil,
			[]step{save("x.tmp", first), rename("x.tmp", "x"), save("x.tmp", second), rename("x.tmp", "x")},
			map[string][]byte{"x": second}},
		"over a file that was saved in place": {map[string][]byte{"x": old},
			[]step{save("x", first), save("x.tmp", second), rename("x.tmp", "x")},
			map[string][]byte{"x": second}},
		"in place over a save by rename": {map[string][]byte{"x": old},
			[]step{save("x.tmp", first), rename("x.tmp", "x"), save("x", second)},
			map[string][]byte{"x": second}},
		"in place": {map[string][]byte{"x": old},
			[]step{save("x", first)},
			map[string][]byte{"x": first}},
		"the old file is open": {map[string][]byte{"x": old},
			[]step{save("x.tmp", first), rename("x", hidden), rename("x.tmp", "x"), remove(hidden)},
			map[string][]byte{"x": first}},
		"the old file is open, twice": {map[string][]byte{"x": old},
			[]step{save("x.tmp", first), rename("x", hidden), rename("x.tmp", "x"),
				save("x.tmp", second), rename("x", ".nfs.2005111f.4617"), rename("x.tmp", "x"), remove(hidden), remove(".nfs.2005111f.4617")},
			map[string][]byte{"x": second}},
		"the old file is open and only here": {nil,
			[]step{save("x", old), save("x.tmp", first), rename("x", hidden), rename("x.tmp", "x"), remove(hidden)},
			map[string][]byte{"x": first}},
		"delete and rename what is only here": {nil,
			[]step{save("a", first), save("._a", tag), save("b", second), remove("a"), remove("._a"), rename("b", "c")},
			map[string][]byte{"c": second}},
	} {
		t.Run(name, func(t *testing.T) {
			a := start(t)
			for name, body := range tc.server {
				a.onServer("/"+name, body)
			}
			a.offline()
			for _, s := range tc.steps {
				a.quick(s.what, func() bool { return s.run(a) })
			}
			a.shows("offline", tc.want)
			a.restart()
			a.shows("after a restart", tc.want)
			a.online()
			a.ends(tc.want)
			if held := a.held(); len(held) > 0 {
				t.Errorf("names are still held: %q", held)
			}
		})
	}
}

// held are the names of failed operations.
func (a *offlineApp) held() (names []string) {
	c := &a.srv.Handler().namespace
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, held := range c.active {
		names = append(names, held...)
	}
	slices.Sort(names)
	return names
}

// A teammate changes the file while this Mac is offline. The save never goes over
// it: it becomes a conflict copy beside it.
func TestOfflineSaveKeepsATeammatesChange(t *testing.T) {
	old, mine, theirs := patternedPayload(5000, 1), patternedPayload(4000, 3), patternedPayload(5000, 7)
	for name, change := range map[string]func(t *testing.T, dest string){
		"longer":                 func(t *testing.T, dest string) { overwrite(t, dest, append(theirs, 1), false) },
		"same length":            func(t *testing.T, dest string) { overwrite(t, dest, theirs, false) },
		"same length, date kept": func(t *testing.T, dest string) { overwrite(t, dest, theirs, true) },
		"another file":           func(t *testing.T, dest string) { swapFile(t, dest, theirs) },
	} {
		for _, inPlaceFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, a save in place first: %v", name, inPlaceFirst), func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x", old)
				a.offline()
				if inPlaceFirst {
					a.quick("save in place", func() bool { return a.c.save("/x", patternedPayload(4500, 8)) })
				}
				a.quick("save", func() bool { return a.c.save("/x.tmp", mine) && a.c.rename("/x.tmp", "/x") })
				a.quick("save again", func() bool { return a.c.save("/x.tmp", mine) && a.c.rename("/x.tmp", "/x") })
				a.link(true)
				time.Sleep(20 * time.Millisecond) // the clock of file times has steps
				change(t, filepath.Join(a.nas, "x"))
				want, err := os.ReadFile(filepath.Join(a.nas, "x"))
				if err != nil {
					t.Fatal(err)
				}
				a.online()
				untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
				if got, err := os.ReadFile(filepath.Join(a.nas, "x")); err != nil || !bytes.Equal(got, want) {
					t.Errorf("the teammate's file is gone: %d bytes, %v", len(got), err)
				}
				copies, _ := filepath.Glob(filepath.Join(a.nas, "x (conflict*"))
				if len(copies) != 1 {
					t.Fatalf("conflict copies: %q, want our save; %s", copies, a.rows())
				}
				if got, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(got, mine) {
					t.Errorf("our save's copy: %d bytes, %v", len(got), err)
				}
			})
		}
	}
}

// What is on the server only cannot change without it. The answer comes at once,
// is not "try later", and nothing has changed.
func TestOfflineChangeOfAServersFileIsRefused(t *testing.T) {
	a := startOfflineApp(t)
	body := patternedPayload(5000, 1)
	a.onServer("/x", body)
	if err := os.Mkdir(filepath.Join(a.nas, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := a.store.Insert(metadata.MakeEntry("d", true, 0, time.Now(), 77)); err != nil {
		t.Fatal(err)
	}
	mine := patternedPayload(400, 2)
	a.offline()
	jfs := &juiceFS{handler: a.srv.Handler()}
	refused := func(what string, err error) bool {
		if !errors.Is(err, pin.ErrOfflineNotAvailable) {
			t.Errorf("%s: %v", what, err)
		}
		return true
	}
	a.quick("remove", func() bool { return a.c.remove("/x") == stNxio })
	a.quick("rename", func() bool { return a.c.renameStatus("/x", "/y") == stNxio })
	a.quick("rmdir", func() bool { return refused("rmdir", jfs.RemoveDirectory("d")) })
	a.quick("rename of a folder", func() bool { return refused("rename d", jfs.Rename("d", "e")) })
	a.quick("remove of a name that is not there", func() bool { return a.c.remove("/z") == stNoEnt })
	a.quick("rename of a name that is not there", func() bool { return a.c.renameStatus("/z", "/y") == stNoEnt })
	a.quick("hidden name", func() bool { return a.c.renameStatus("/x", "/.nfs.2005111e.4617") == stNoEnt })
	a.quick("another name that begins like it", func() bool { return a.c.renameStatus("/x", "/.nfs.x") == stNxio })
	// The same for a save that waits over it: the server's file would stay.
	a.quick("save", func() bool { return a.c.save("/x.tmp", mine) && a.c.rename("/x.tmp", "/x") })
	a.quick("remove a save over it", func() bool { return a.c.remove("/x") == stNxio })
	a.quick("rename a save over it", func() bool { return a.c.renameStatus("/x", "/y") == stNxio })
	want := map[string][]byte{"x": mine, "d": nil}
	delete(want, "d")
	a.holds(a.c, "offline", "/x", mine, false)
	if held := a.held(); len(held) > 0 {
		t.Errorf("names are held: %q", held)
	}
	a.online()
	if err := os.Remove(filepath.Join(a.nas, "d")); err != nil {
		t.Fatal(err)
	}
	a.ends(want)
}

// A folder that was made without a link has no file on the server.
func TestOfflineSaveInAFolderMadeOffline(t *testing.T) {
	a := startOfflineApp(t)
	first, second := patternedPayload(4000, 3), patternedPayload(3000, 4)
	a.offline()
	jfs := &juiceFS{handler: a.srv.Handler()}
	a.quick("mkdir", func() bool { return jfs.MkdirAll("new", 0o755) == nil && jfs.MkdirAll("new/sub", 0o755) == nil })
	for _, body := range [][]byte{first, second} {
		a.quick("save", func() bool {
			return a.c.save("/new/sub/x.tmp", body) && a.c.rename("/new/sub/x.tmp", "/new/sub/x")
		})
	}
	a.quick("move", func() bool { return a.c.rename("/new/sub/x", "/new/y") })
	a.holds(a.c, "offline", "/new/y", second, false)
	a.restart()
	a.holds(a.c, "after a restart", "/new/y", second, false)
	a.online()
	untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
	a.holds(a.c, "online", "/new/y", second, true)
	if names, _ := os.ReadDir(filepath.Join(a.nas, "new", "sub")); len(names) != 0 {
		t.Errorf("the server's folder also has %v", names)
	}
}

// The link is gone and the app does not know it yet: it asks the server about the
// file that is saved over, waits for one call, and then goes on alone.
func TestSaveByRenameBeforeTheAppIsOffline(t *testing.T) {
	old, first, second := patternedPayload(5000, 1), patternedPayload(4000, 3), patternedPayload(3000, 4)
	a := startOfflineApp(t)
	a.onServer("/x", old)
	a.link(false)
	step := func(what string, run func() bool) {
		t.Helper()
		calls, start := a.calls.Load(), time.Now()
		a.c.log, a.c.end = nil, start.Add(10*time.Second)
		if ok, took := run(), time.Since(start); !ok || took > 6*time.Second || a.calls.Load() != calls {
			t.Fatalf("%s: ok %v after %v, %d calls to the dead mount\n%s", what, ok, took, a.calls.Load()-calls, strings.Join(a.c.log, "\n"))
		}
	}
	step("save", func() bool { return a.c.save("/x.tmp", first) })
	step("save the tag", func() bool { return a.c.save("/._x.tmp", second) })
	step("remove the tag", func() bool { return a.c.remove("/._x.tmp") == stOK })
	step("rename", func() bool { return a.c.rename("/x.tmp", "/x") })
	step("save again", func() bool { return a.c.save("/x.tmp", second) && a.c.rename("/x.tmp", "/x") })
	pin.SetOffline(true)
	a.shows("offline", map[string][]byte{"x": second})
	a.online()
	a.ends(map[string][]byte{"x": second})
}

// The link dies while macOS gives the open file its hidden name. That call waits
// for the mount. Then the save goes on, and no name stays held.
func TestLinkDiesDuringTheHiddenRename(t *testing.T) {
	const hidden = "/.nfs.2005111e.4617"
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	for _, landed := range []bool{false, true} {
		t.Run(fmt.Sprintf("the server did it: %v", landed), func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", old)
			if !a.c.save("/x.tmp", mine) {
				t.Fatal(a.c.log)
			}
			if landed { // and the answer is lost
				ren := mountRename
				mountRename = func(from, to string) error {
					if a.cut.Load() && strings.HasSuffix(to, hidden) {
						a.link(true)
						err := os.Rename(from, to)
						a.link(false)
						if err != nil {
							t.Error(err)
						}
					}
					return ren(from, to)
				}
			}
			a.link(false)
			time.AfterFunc(300*time.Millisecond, func() { pin.SetOffline(true) })
			a.c.end = time.Now().Add(10 * time.Second)
			if st := a.c.renameStatus("/x", hidden); st != stNoEnt {
				t.Fatalf("the hidden rename: %d\n%s", st, strings.Join(a.c.log, "\n"))
			}
			a.quick("rename", func() bool { return a.c.rename("/x.tmp", "/x") })
			a.shows("offline", map[string][]byte{"x": mine})
			a.online()
			untilTrue(t, "the upload ends", func() bool { return a.waiting() == 0 })
			a.c.end = time.Time{}
			a.c.remove(hidden) // the program closes the old file
			a.ends(map[string][]byte{"x": mine})
		})
	}
}

// A program goes on writing to the file that an offline save replaced. Its bytes do
// not reach the save.
func TestWriteToAFileThatAnOfflineSaveReplaced(t *testing.T) {
	for _, twice := range []bool{false, true} {
		a := startOfflineApp(t)
		old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
		a.onServer("/x", old)
		_, fh := a.c.lookup("/x")
		a.offline()
		a.quick("save", func() bool {
			return a.c.save("/x.tmp", mine) && a.c.rename("/x", "/.nfs.2005111e.4617") && a.c.rename("/x.tmp", "/x")
		})
		if twice {
			a.quick("save again", func() bool { return a.c.save("/x.tmp", mine) && a.c.rename("/x.tmp", "/x") })
		}
		a.quick("write to the old file", func() bool {
			st := a.c.writeOnce(fh, []byte("old"))
			t.Logf("WRITE through the old handle: %d", st)
			return st != stOK && st != stJukebox
		})
		a.quick("close the old file", func() bool { return a.c.remove("/.nfs.2005111e.4617") == stNoEnt })
		a.shows("offline", map[string][]byte{"x": mine})
		a.online()
		a.ends(map[string][]byte{"x": mine})
	}
}

// The upload of the tmp file began and has no end when the link goes away.
func TestOfflineRenameOfAnUploadWithoutAnEnd(t *testing.T) {
	u := startEndless(t, "refused", smallFile, false, nil)
	old := patternedPayload(900, 9)
	if err := os.WriteFile(filepath.Join(u.root, "x"), old, 0o644); err != nil {
		t.Fatal(err)
	}
	listAsFeed(t, u.jfs, filepath.Join(u.root, "x"), "x")
	was := pin.IsUserOffline()
	t.Cleanup(func() { pin.SetOffline(was) })
	pin.SetOffline(true)
	if err := u.jfs.Rename(u.name, "x"); err != nil {
		t.Fatal(err)
	}
	pin.SetOffline(false)
	u.drain(3)
	if got, err := os.ReadFile(filepath.Join(u.root, "x")); err != nil || !bytes.Equal(got, u.first) {
		t.Errorf("the server's x has %d bytes, %v; want our save", len(got), err)
	}
	if copies, _ := filepath.Glob(filepath.Join(u.root, "*conflict*")); len(copies) != 0 {
		t.Errorf("conflict copies: %q", copies)
	}
}
