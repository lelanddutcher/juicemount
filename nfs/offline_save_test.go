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

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/liveness"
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
	looks atomic.Int64 // looks (lstat) that went to the mount without a link
	hang  time.Duration
	cl    *cutClient // the engine without a mount, or nil
	// sendMu holds a send of untilStep, and came says that the step of the last atStep
	// has come: from then on untilStep sends no more (take_back_test.go).
	sendMu sync.Mutex
	came   *atomic.Bool
	// late, when set, is what the engine without a mount says to a rename at the
	// deadline of the call.
	late error
	// didIt: a change that is sent to the dead server takes effect, and the answer is
	// lost.
	didIt atomic.Bool
	// looksWork: the link dies between the look and the change (the engine without a
	// mount).
	looksWork atomic.Bool
	// busy: so many calls find no free place in the helper, and are not sent.
	busy atomic.Int32
	// callsEnd: as juicefs does it, a call without an answer ends when the app is offline,
	// and a new one at once.
	callsEnd atomic.Bool
	// bytesDie: writes into a file of the helper get no answer either. On the mount an
	// open file goes on.
	bytesDie atomic.Bool
	// onBytes, when set, runs inside each write ("write") and flush ("fsync") of the helper.
	onBytes atomic.Pointer[func(op string)]
	// onRename, when set, is the mount's rename.
	onRename atomic.Pointer[func(from, to string) error]
	// atRename, when set, runs just before the server renames. Its error is the server's.
	atRename atomic.Pointer[func() error]
	// onRemove, when set, runs before each delete that reaches the server.
	onRemove atomic.Pointer[func(name string)]
	// atRemove, when set, runs just before the mount deletes the file at its path. Its
	// error is the server's.
	atRemove atomic.Pointer[func(name string) error]
	// unlinks is what the app said about the next unlink of a name (folder/name). The
	// mount compares, as juicefs with patch 0058 does. noWord is the answer to that
	// message instead.
	unlinks     sync.Map
	asked       atomic.Int64 // looks and changes that got no answer
	noWord      atomic.Pointer[error]
	inUnlinkNow atomic.Bool
	cfg         Config // of the next start
	forced      bool   // a restart ejects the volume by force
	untold      bool   // a restart does not say how the volume went away
}

func (a *offlineApp) removes(name string) {
	if f := a.onRemove.Load(); f != nil && !a.cut.Load() {
		(*f)(name)
	}
}

func (a *offlineApp) mayUnlink(full string) bool {
	var st, dir unix.Stat_t
	if unix.Lstat(full, &st) != nil || unix.Lstat(filepath.Dir(full), &dir) != nil {
		return true
	}
	said, known := a.unlinks.LoadAndDelete(fmt.Sprintf("%d/%s", dir.Ino, filepath.Base(full)))
	if !known {
		return true
	}
	want := said.([]uint64) //nolint:forcetypeassert // see tellUnlink
	return st.Ino == want[0] && uint64(st.Mtim.Nano()) == want[1] && (want[2] == 0 || uint64(st.Ctim.Nano()) == want[2]) && uint64(st.Size) == want[3]
}

// cutClient is the helper of the engine without a mount, behind the same link.
type cutClient struct {
	*pubDoorClient
	a          *offlineApp
	linkAnswer atomic.Bool // the answers of Link are lost
}

func (c *cutClient) dead(change bool) bool {
	if !c.a.cut.Load() || c.a.late != nil {
		return false
	}
	if change {
		return c.a.dead()
	}
	if c.a.looksWork.Load() {
		return false
	}
	c.a.noAnswer()
	return true
}

func (a *offlineApp) dirByIno(want uint64) (found string) {
	if want == directRootInode {
		return a.nas
	}
	_ = filepath.WalkDir(a.nas, func(p string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		var st unix.Stat_t
		if unix.Lstat(p, &st) == nil && uint64(st.Ino) == want { //nolint:unconvert // int types differ on Darwin
			found = p
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

// Control makes the folders that the app asks for, and gates atomic conditional
// unlinks (1112 what=3) behind the same link faults as Unlink.
func (c *cutClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgUnlinkExpect && len(p) > 41 && p[0] == unlinkExpectNow {
		if c.a.busy.Add(-1) >= 0 {
			return nil, enginehost.ErrNoPlace
		}
		if c.a.cut.Load() && c.a.didIt.Load() {
			c.a.behindTheLink(func() error { _, err := c.pubDoorClient.Control(ctx, cmd, p); return err })
		}
		if c.dead(true) {
			return nil, syscall.EIO
		}
		if err := c.a.noWord.Load(); err != nil {
			return nil, *err
		}
		c.a.removes(string(p[41:]))
	}
	return (&pinDoorClient{pubDoorClient: c.pubDoorClient}).Control(ctx, cmd, p)
}

func (c *cutClient) Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error) {
	if c.a.busy.Add(-1) >= 0 {
		return wire.Attr{}, enginehost.ErrNoPlace
	}
	if c.dead(false) {
		if ctx.Err() != nil {
			return wire.Attr{}, ctx.Err()
		}
		return wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.Lookup(ctx, parent, name)
}

func (c *cutClient) Open(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if c.dead(false) {
		return 0, wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.Open(ctx, ino, flags)
}

func (c *cutClient) GetAttr(ino uint64, d time.Duration) (wire.Attr, error) {
	if c.dead(false) {
		return wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.GetAttr(ino, d)
}

func (c *cutClient) bytesDead() bool { return c.a.bytesDie.Load() && c.dead(true) }

func (c *cutClient) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if c.bytesDead() {
		return 0, wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.OpenWrite(ctx, ino, flags)
}

func (c *cutClient) Create(ctx context.Context, parent uint64, name string, mode, umask uint16, flags uint32) (uint64, wire.Attr, error) {
	if c.a.bytesDie.Load() && c.a.cut.Load() && c.a.didIt.Load() {
		_, _, _ = c.pubDoorClient.Create(ctx, parent, name, mode, umask, flags)
	}
	if c.bytesDead() {
		return 0, wire.Attr{}, syscall.EIO
	}
	return c.pubDoorClient.Create(ctx, parent, name, mode, umask, flags)
}

func (c *cutClient) Write(ctx context.Context, fh, off uint64, data []byte) (uint32, error) {
	if at := c.a.onBytes.Load(); at != nil {
		(*at)("write")
	}
	if c.bytesDead() {
		return 0, syscall.EIO
	}
	return c.pubDoorClient.Write(ctx, fh, off, data)
}

// Fsync: the bytes can be on the server without an answer.
func (c *cutClient) Fsync(ctx context.Context, fh, ino uint64, data bool) error {
	if at := c.a.onBytes.Load(); at != nil {
		(*at)("fsync")
	}
	if c.bytesDead() {
		return syscall.EIO
	}
	return c.pubDoorClient.Fsync(ctx, fh, ino, data)
}

func (c *cutClient) Unlink(ctx context.Context, parent uint64, name string) error {
	if c.a.busy.Add(-1) >= 0 {
		return enginehost.ErrNoPlace
	}
	if c.a.cut.Load() && c.a.didIt.Load() {
		c.a.behindTheLink(func() error { return c.pubDoorClient.Unlink(ctx, parent, name) })
	}
	if c.dead(true) {
		return syscall.EIO
	}
	c.a.removes(name)
	return c.pubDoorClient.Unlink(ctx, parent, name)
}

func (c *cutClient) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	if f := c.a.atRename.Load(); f != nil {
		if err := (*f)(); err != nil {
			return err
		}
	}
	if c.a.busy.Add(-1) >= 0 {
		return enginehost.ErrNoPlace
	}
	if c.a.cut.Load() && c.a.late != nil {
		c.a.calls.Add(1)
		<-ctx.Done()
		return c.a.late
	}
	if c.a.cut.Load() && c.a.didIt.Load() {
		c.a.behindTheLink(func() error {
			return c.pubDoorClient.Rename(ctx, parent, name, newParent, newName, flags)
		})
	}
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
	} else {
		eng = folderEngine(a.t, a.nas)
	}
	a.timeoutApp = startTimeoutAppWith(a.t, a.dir, eng, a.cfg)
	// The app keeps 10 GiB of its disk free, and the memory of a CI runner has less.
	a.spool.capCeiling.Store(1 << 50)
	a.spool.diskAvailAt.Store(time.Now().Add(time.Hour).UnixNano())
	a.c = a.dial()
}

// startOfflineDirectApp is startOfflineApp on the engine without a mount.
func startOfflineDirectApp(t *testing.T) *offlineApp { return startOfflineAppOn(t, true) }

func startOfflineApp(t *testing.T) *offlineApp { return startOfflineAppOn(t, false) }

// offlineAppNow is the app whose mount stops with its link. The calls of the mount are
// replaced once, for good: one that ran out of time can still be at work when the
// next test starts.
var offlineAppNow atomic.Pointer[offlineApp]

func init() {
	hangs := func(change bool) bool {
		a := offlineAppNow.Load()
		if a == nil || !a.cut.Load() {
			return false
		}
		if change {
			return a.dead()
		}
		a.noAnswer()
		return true
	}
	ren, rem, opn, lst := mountRename, mountRemove, mountOpen, kernelLstat
	mountOpen = func(name string, flag int, perm os.FileMode) (*os.File, error) {
		if hangs(false) {
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EIO}
		}
		return opn(name, flag, perm)
	}
	kernelLstat = func(name string, st *unix.Stat_t) error {
		if hangs(false) {
			if a := offlineAppNow.Load(); a != nil {
				a.looks.Add(1)
			}
			return unix.EIO
		}
		return lst(name, st)
	}
	mountRename = func(from, to string) error {
		if a := offlineAppNow.Load(); a != nil {
			if f := a.onRename.Load(); f != nil {
				return (*f)(from, to)
			}
			if f := a.atRename.Load(); f != nil {
				if err := (*f)(); err != nil {
					return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
				}
			}
		}
		if a := offlineAppNow.Load(); a != nil && a.cut.Load() && a.didIt.Load() {
			a.behindTheLink(func() error { return ren(from, to) })
		}
		if hangs(true) {
			return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		}
		return ren(from, to)
	}
	mkd1, mkd, sym := mountMkdir, mountMkdirAll, mountSymlink
	made := func(change func() error) error { // a folder or a link
		if a := offlineAppNow.Load(); a != nil && a.cut.Load() && a.didIt.Load() {
			a.behindTheLink(change)
		}
		if hangs(true) {
			return syscall.EIO
		}
		return change()
	}
	mountMkdir = func(name string, perm os.FileMode) error {
		return made(func() error { return mkd1(name, perm) })
	}
	mountMkdirAll = func(name string, perm os.FileMode) error {
		return made(func() error { return mkd(name, perm) })
	}
	mountSymlink = func(target, name string) error {
		return made(func() error { return sym(target, name) })
	}
	// The two renames of the uploader, and of a rename to a free name.
	dead := func(rename func(from, to string) error) func(from, to string) error {
		return func(from, to string) error {
			a := offlineAppNow.Load()
			if a != nil && a.cl == nil {
				if f := a.atRename.Load(); f != nil {
					if err := (*f)(); err != nil {
						return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
					}
				}
			}
			if a == nil || !a.cut.Load() || a.cl != nil {
				return rename(from, to)
			}
			if a.didIt.Load() {
				a.behindTheLink(func() error { return rename(from, to) })
			}
			if hangs(true) {
				return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
			}
			return rename(from, to)
		}
	}
	drainRenameNoReplace, drainRenameReplace = dead(drainRenameNoReplace), dead(drainRenameReplace)
	rmd := mountRmdir
	mountRmdir = func(name string) error {
		if a := offlineAppNow.Load(); a != nil && a.cut.Load() && a.didIt.Load() {
			a.behindTheLink(func() error { return rmd(name) })
		}
		if hangs(true) {
			return &os.PathError{Op: "rmdir", Path: name, Err: syscall.EIO}
		}
		return rmd(name)
	}
	mountRemove = func(name string) error {
		if a := offlineAppNow.Load(); a != nil && a.cut.Load() && a.didIt.Load() {
			a.behindTheLink(func() error { return rem(name) })
		}
		if hangs(true) {
			return &os.PathError{Op: "remove", Path: name, Err: syscall.EIO}
		}
		if a := offlineAppNow.Load(); a != nil && !a.inUnlinkNow.Load() {
			a.removes(filepath.Base(name))
			if f := a.atRemove.Load(); f != nil {
				if err := (*f)(name); err != nil {
					return &os.PathError{Op: "remove", Path: name, Err: err}
				}
			}
			if a.cl == nil && !a.mayUnlink(name) {
				return &os.PathError{Op: "remove", Path: name, Err: syscall.EBUSY}
			}
		}
		return rem(name)
	}
	tell := tellUnlink
	tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
		a := offlineAppNow.Load()
		if a == nil || a.cl != nil {
			return tell(h, what, parent, name, fields...)
		}
		if what == unlinkExpectNow {
			if a.cut.Load() && a.didIt.Load() {
				a.behindTheLink(func() error {
					if dir := a.dirByIno(parent); dir != "" {
						return rem(filepath.Join(dir, name))
					}
					return os.ErrNotExist
				})
			}
			if hangs(true) {
				return &os.PathError{Op: "remove", Path: name, Err: syscall.EIO}
			}
			if err := a.noWord.Load(); err != nil {
				return *err
			}
			a.removes(name)
			dir := a.dirByIno(parent)
			if dir == "" {
				return &os.PathError{Op: "remove", Path: name, Err: syscall.ENOENT}
			}
			full := filepath.Join(dir, name)
			var st unix.Stat_t
			if err := unix.Lstat(full, &st); err != nil {
				return &os.PathError{Op: "remove", Path: full, Err: err}
			}
			if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != fields[0] || uint64(st.Mtim.Nano()) != fields[1] || //nolint:gosec,unconvert // test numbers
				(fields[2] != 0 && uint64(st.Ctim.Nano()) != fields[2]) || uint64(st.Size) != fields[3] { //nolint:gosec // test numbers
				return syscall.EBUSY
			}
			a.inUnlinkNow.Store(true)
			err := mountRemove(full)
			a.inUnlinkNow.Store(false)
			return err
		}
		if err := a.noWord.Load(); err != nil {
			return *err
		}
		key := fmt.Sprintf("%d/%s", parent, name)
		if a.unlinks.Delete(key); what == unlinkExpectSet {
			a.unlinks.Store(key, fields)
		}
		return nil
	}
}

func startOfflineAppOn(t *testing.T, direct bool) *offlineApp {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	was := pin.IsUserOffline()
	liveness.Reset() // an answer that the test before got says nothing about this link
	a := &offlineApp{timeoutApp: &timeoutApp{t: t, dir: memoryDir(t)}, hang: 1500 * time.Millisecond}
	a.nas = filepath.Join(a.dir, "nas")
	if direct {
		a.cl = &cutClient{pubDoorClient: newPubDoorClient(), a: a}
		a.cl.children[1] = map[string]uint64{} // an empty volume
	}
	a.run()
	offlineAppNow.Store(a)
	t.Cleanup(func() {
		a.link(true)
		pin.SetOffline(was)
		a.stop()
		offlineAppNow.Store(nil)
	})
	return a
}

// memoryDir is a new folder in memory, if there is one with room, or else on the disk.
//
// The offline tests say that no call takes a second (quick). That is about waits for the
// server. A rename also flushes the app's databases 3 to 5 times, and the disk of a busy
// CI runner took 1.2 s for them once.
func memoryDir(t *testing.T) string {
	t.Helper()
	const memory = "/dev/shm" // Linux
	var fs unix.Statfs_t
	if unix.Statfs(memory, &fs) != nil || uint64(fs.Bavail)*uint64(fs.Bsize) < 2<<30 {
		return t.TempDir()
	}
	dir, err := os.MkdirTemp(memory, "jm-offline-")
	if err != nil {
		return t.TempDir()
	}
	if unix.Setxattr(dir, "user.jm.probe", []byte("1"), 0) != nil { // before Linux 6.6
		_ = os.Remove(dir)
		return t.TempDir()
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return dir
}

// noAnswer is the time that a call waits for the dead server.
func (a *offlineApp) noAnswer() {
	a.asked.Add(1)
	for end := time.Now().Add(a.hang); time.Now().Before(end) && !(a.callsEnd.Load() && pin.IsOffline()); {
		time.Sleep(min(10*time.Millisecond, time.Until(end)))
	}
}

func (a *offlineApp) dead() bool {
	if !a.cut.Load() {
		return false
	}
	a.calls.Add(1)
	a.noAnswer()
	return true
}

// behindTheLink is what the server does while nobody hears of it.
func (a *offlineApp) behindTheLink(change func() error) {
	if err := os.Chmod(a.nas, 0o755); err != nil {
		a.t.Error(err)
	}
	if err := change(); err != nil && !os.IsNotExist(err) {
		a.t.Error(err)
	}
	if err := os.Chmod(a.nas, 0); err != nil {
		a.t.Error(err)
	}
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
	a.send()
}

func (a *offlineApp) restart() {
	a.t.Helper()
	if !a.untold {
		a.srv.Handler().VolumeLeft(!a.forced)
	}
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
	saved := a.c.save(name, body)
	a.send()
	if !saved || a.uploaded(20*time.Second) != 0 {
		a.t.Fatalf("setup %s: %s", name, strings.Join(a.c.log, "\n"))
	}
}

// send starts the uploads now, not after the second in which a file must be idle.
// The race check of this package has little time to spare.
func (a *offlineApp) send() {
	a.spool.sweepOnce(0)
	a.drainer.wakeNonBlocking()
}

// ends waits for the uploads and compares the server's folder with want.
func (a *offlineApp) ends(want map[string][]byte) {
	a.t.Helper()
	a.send()
	for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if n := a.uploaded(100 * time.Millisecond); n != 0 {
		a.t.Errorf("%d uploads left: %s", n, a.rows())
	}
	// An upload that is canceled gives the name free first and then removes its own file.
	names, read := a.server()
	for end := time.Now().Add(5 * time.Second); slices.ContainsFunc(names, drainStageName.MatchString) && time.Now().Before(end); {
		time.Sleep(5 * time.Millisecond)
		names, read = a.server()
	}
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

// waiting counts the saves whose upload is still tried, and the names that the server
// still has to change.
func (a *offlineApp) waiting() (n int) {
	if err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE drain_state NOT IN ('done','failed') AND retired_by=0)+
 (SELECT count(*) FROM spool_completion_holds) + (SELECT count(*) FROM waiting_moves)`).Scan(&n); err != nil {
		a.t.Fatal(err)
	}
	return n + int(a.srv.Handler().hidden.n.Load()) // names that the server keeps for a moment (hidden_names.go)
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
	// macOS reads the "._" file of a file before it cuts the file for `cp new x`, and
	// then writes the tag into the "._" file that is there.
	copyOver := func(name string, body, tag []byte) step {
		return step{"cp over " + name, func(a *offlineApp) bool {
			_, got, err := a.c.read("/._" + name)
			if err != nil || !bytes.Equal(got, tag) {
				a.t.Errorf("the tag of %s: %d bytes, %v", name, len(got), err)
				return false
			}
			_, fh := a.c.lookup("/" + name)
			_, side := a.c.lookup("/._" + name)
			return a.c.cut(fh) && a.c.write(fh, body) == stOK && a.c.write(side, tag[:200]) == stOK
		}}
	}
	for name, tc := range map[string]struct {
		server map[string][]byte
		steps  []step
		want   map[string][]byte
	}{
		"cp over a file with a tag": {map[string][]byte{"x": old, "._x": tag},
			[]step{copyOver("x", first, tag)},
			map[string][]byte{"x": first, "._x": tag}},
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

// held are the names of failed operations. An upload gives its name back a moment
// after its row says "done", so operations that still run have five seconds to end.
func (a *offlineApp) held() (names []string) {
	c := &a.srv.Handler().namespace
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		names = nil
		running := false
		c.mu.Lock()
		for op, held := range c.active {
			names = append(names, held...)
			running = running || !op.failed
		}
		c.mu.Unlock()
		if !running || time.Now().After(end) {
			slices.Sort(names)
			return names
		}
	}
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

// A delete of a file that is on the server, and any change of a folder there, needs
// the link. The answer comes at once, is not "try later", and nothing has changed. A
// new name for a file needs no link (offline_moves_test.go).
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
	a.quick("rmdir", func() bool { return refused("rmdir", jfs.RemoveDirectory("d")) })
	a.quick("rename of a folder", func() bool { return refused("rename d", jfs.Rename("d", "e")) })
	a.quick("remove of a name that is not there", func() bool { return a.c.remove("/z") == stNoEnt })
	a.quick("rename of a name that is not there", func() bool { return a.c.renameStatus("/z", "/y") == stNoEnt })
	a.quick("hidden name", func() bool { return a.c.renameStatus("/x", "/.nfs.2005111e.4617") == stNoEnt })
	a.quick("another name that begins like it", func() bool {
		return a.c.renameStatus("/x", "/.nfs.x") == stOK && a.c.renameStatus("/.nfs.x", "/x") == stOK
	})
	// The same for a save that waits over it: the server's file would stay.
	a.quick("save", func() bool { return a.c.save("/x.tmp", mine) && a.c.rename("/x.tmp", "/x") })
	a.quick("remove a save over it", func() bool { return a.c.remove("/x") == stNxio })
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
		if ok, took := run(), time.Since(start); !ok || took > 9*time.Second || a.calls.Load() != calls {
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

// The upload of a save has begun, so the volume is asked, and the link dies during
// that call. The save is on this Mac only: the delete or rename is done.
func TestLinkDiesDuringAChangeOfALocalSave(t *testing.T) {
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	a := startOfflineApp(t)
	a.onServer("/x", old)
	if !a.c.save("/x.tmp", mine) || !a.c.save("/._x.tmp", mine) {
		t.Fatal(a.c.log)
	}
	if _, err := a.store.DB().Exec(`UPDATE spool_entries SET last_error='an upload began' WHERE nfs_path LIKE '%.tmp'`); err != nil {
		t.Fatal(err)
	}
	for what, change := range map[string]func() uint32{
		"remove": func() uint32 { return a.c.remove("/._x.tmp") },
		"rename": func() uint32 { return a.c.renameStatus("/x.tmp", "/x") },
	} {
		pin.SetOffline(false)
		a.link(false)
		calls, looks := a.calls.Load(), a.looks.Load()
		time.AfterFunc(300*time.Millisecond, func() { pin.SetOffline(true) })
		a.c.end = time.Now().Add(10 * time.Second)
		st := change()
		gotCalls, gotLooks := a.calls.Load()-calls, a.looks.Load()-looks
		ok := gotCalls == 1
		if what == "remove" {
			// A retried SpoolBaseAbsent delete inspects the server before unlinking,
			// so the dead mount is hit by the look rather than an unchecked remove.
			ok = gotLooks == 1 && gotCalls == 0
		}
		if st != stOK || !ok {
			t.Errorf("%s: %d after %d calls, %d looks\n%s", what, st, gotCalls, gotLooks, strings.Join(a.c.log, "\n"))
		}
		if held := a.held(); len(held) > 0 {
			t.Errorf("%s: names are held: %q", what, held)
		}
	}
	a.c.end = time.Time{}
	a.shows("offline", map[string][]byte{"x": mine})
	a.online()
	a.ends(map[string][]byte{"x": mine})
}

// The app starts without a link: what it knows of the server's file is in its
// database only.
func TestOfflineSaveAfterAStartWithoutALink(t *testing.T) {
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	for i, start := range []func(*testing.T) *offlineApp{startOfflineApp, startOfflineDirectApp, startOfflineApp} {
		a := start(t)
		a.onServer("/x", old)
		row := *a.store.LookupByPath("x") // the server's events bring the number of its file
		row.Inode, row.LocalOnly = a.srv.Handler().fileOf(row.Inode), false
		if i == 2 { // the app's own note of a change has whole seconds
			row.Mtime, row.MtimeNsecKnown = row.Mtime.Truncate(time.Second), false
		}
		if err := a.store.Insert(&row); err != nil {
			t.Fatal(err)
		}
		a.offline()
		a.restart()
		a.quick("save", func() bool {
			return a.c.save("/x.tmp", mine) && a.c.rename("/x", "/.nfs.2005111e.4617") && a.c.rename("/x.tmp", "/x")
		})
		a.online()
		a.ends(map[string][]byte{"x": mine})
	}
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
				rename := func(from, to string) error {
					if a.cut.Load() && strings.HasSuffix(to, hidden) {
						a.link(true)
						err := os.Rename(from, to)
						a.link(false)
						if err != nil {
							t.Error(err)
						}
					}
					if a.dead() {
						return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
					}
					return os.Rename(from, to)
				}
				a.onRename.Store(&rename)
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

// A READ of a file that this Mac does not have is refused. "Try later" holds the
// program until the link is back: macOS reads "._x" before a `cp` over x.
func TestOfflineReadOfAFileThatIsNotHere(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "200")
	for engine, start := range map[string]func(*testing.T) *offlineApp{"mount": startOfflineApp, "without a mount": startOfflineDirectApp} {
		a := start(t)
		body := patternedPayload(4096, 2)
		a.onServer("/x", body)
		a.onServer("/._x", body)
		a.srv.Handler().sidecar.invalidate("._x")
		a.offline()
		for _, name := range []string{"/x", "/._x"} {
			a.quick("read "+name, func() bool {
				_, got, err := a.c.read(name)
				if len(got) > 0 || err == nil || err.Error() != fmt.Sprintf("READ %d", stNxio) {
					t.Errorf("%s: %s gives %d bytes, %v", engine, name, len(got), err)
				}
				return true
			})
		}
		f := &cachedFile{name: "x", handler: a.srv.Handler(), reads: a.srv.Handler().reads, fusePath: filepath.Join(a.nas, "x")}
		if _, err := f.AuthoritativeSize(); !pin.IsOfflineNotAvailable(err) { // what a wide READ asks for first
			t.Errorf("%s: the size: %v", engine, err)
		}
		a.online()
		for _, name := range []string{"/x", "/._x"} { // the calls that wait for the link end first
			untilTrue(t, engine+": back online, a read of "+name, func() bool {
				_, got, err := a.c.read(name)
				return err == nil && bytes.Equal(got, body)
			})
		}
	}
}

// `cp new .x.tmp && mv .x.tmp x` over a file that is kept offline.
func TestOfflineSaveOverAPinnedFile(t *testing.T) {
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	a := startOfflineApp(t)
	tag := patternedPayload(4096, 2)
	a.onServer("/x", old)
	a.onServer("/._x", tag)
	pins, err := pin.Open(filepath.Join(a.dir, "pins.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	const x = "/volume/x"
	if err := errors.Join(pins.SetReadyValidator(func(pin.Entry) bool { return true }), pins.Pin(x, int64(len(old)), "/volume")); err != nil {
		t.Fatal(err)
	}
	e, _ := pins.Get(x)
	_, err1 := pins.UpdateStatusForEntry(*e, pin.StatusPrefetching, 0, "")
	_, err2 := pins.CompleteReady(*e, []byte("the blocks are here"))
	e, _ = pins.Get(x)
	ready, err3 := pins.AdmitReady(*e)
	if err := errors.Join(err1, err2, err3); err != nil || !ready {
		t.Fatal(ready, err)
	}
	a.srv.Handler().SetPinStore(pins, "/volume")
	if !a.srv.Handler().isPinnedReady(x) {
		t.Fatal("the file is not kept offline")
	}
	a.offline()
	a.quick("read the tag", func() bool {
		_, got, err := a.c.read("/._x")
		return err == nil && bytes.Equal(got, tag)
	})
	a.quick("save", func() bool {
		return a.c.save("/._.x.tmp", mine) && a.c.save("/.x.tmp", mine) && a.c.remove("/._.x.tmp") == stOK && a.c.rename("/.x.tmp", "/x")
	})
	a.holds(a.c, "offline", "/x", mine, false)
	a.online()
	a.ends(map[string][]byte{"x": mine, "._x": tag})
}

// The link goes away before the server has the folder of the save.
func TestOfflineSaveInAFolderThatWaitsForTheServer(t *testing.T) {
	a := startOfflineApp(t)
	a.offline()
	dir := metadata.MakeEntry("new", true, 0, time.Now(), 1<<20)
	dir.LocalOnly = true
	if err := errors.Join(a.spool.addPendingDir("new", dir.Inode), a.store.Insert(dir)); err != nil {
		t.Fatal(err)
	}
	for i := range uint64(2) {
		body := patternedPayload(4000, byte(i))
		a.quick("save", func() bool { return a.c.save("/new/x.tmp", body) && a.c.rename("/new/x.tmp", "/new/x") })
		a.holds(a.c, "offline", "/new/x", body, false)
	}
}

// The app's own database refuses a change for a moment. The names get free again
// without the server, which has no part in it.
func TestOfflineChangeThatTheDatabaseRefuses(t *testing.T) {
	a := startOfflineApp(t)
	mine := patternedPayload(4000, 3)
	a.offline()
	for _, name := range []string{"/a", "/b", "/x.tmp", "/x"} {
		a.quick("save", func() bool { return a.c.save(name, mine) })
	}
	for what, change := range map[string]func() uint32{
		"remove":      func() uint32 { return a.c.remove("/a") },
		"rename":      func() uint32 { return a.c.renameStatus("/b", "/c") },
		"rename over": func() uint32 { return a.c.renameStatus("/x.tmp", "/x") },
	} {
		for _, q := range []string{"DELETE", "UPDATE", "INSERT"} {
			if _, err := a.store.DB().Exec("CREATE TRIGGER no" + q + " BEFORE " + q + " ON entries BEGIN SELECT RAISE(ABORT, 'not now'); END"); err != nil {
				t.Fatal(err)
			}
		}
		a.c.end = time.Now().Add(500 * time.Millisecond)
		if st := change(); st == stOK {
			t.Errorf("%s: done without the database", what)
		}
		for _, q := range []string{"DELETE", "UPDATE", "INSERT"} {
			if _, err := a.store.DB().Exec("DROP TRIGGER no" + q); err != nil {
				t.Fatal(err)
			}
		}
		untilTrue(t, what+": the names are free", func() bool { return len(a.held()) == 0 })
	}
	if calls := a.calls.Load(); calls != 0 {
		t.Errorf("%d calls to the dead mount", calls)
	}
}

// A call that only ran out of time can still take effect later. Its names stay held
// until the server answers.
func TestCallWithoutAnAnswerKeepsItsNames(t *testing.T) {
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	a := startOfflineApp(t)
	a.onServer("/x", old)
	if !a.c.save("/x.tmp", mine) {
		t.Fatal(a.c.log)
	}
	if _, err := a.store.DB().Exec(`UPDATE spool_entries SET last_error='an upload began' WHERE nfs_path='x.tmp'`); err != nil {
		t.Fatal(err)
	}
	asked := make(chan struct{})
	noAnswer := func(string, string) error {
		pin.SetOffline(true)
		close(asked)
		return errFUSETimeout
	}
	a.onRename.Store(&noAnswer)
	a.link(false)
	a.c.end = time.Now().Add(4 * time.Second)
	if st := a.c.renameStatus("/x.tmp", "/x"); st == stOK {
		t.Error("the rename is done, and the server did not answer")
	}
	<-asked
	untilTrue(t, "both names are held", func() bool {
		held := heldNames(a.srv.Handler())
		return slices.Contains(held, "x") && slices.Contains(held, "x.tmp")
	})
	a.onRename.Store(nil)
	a.c.end = time.Time{}
	a.online()
	untilTrue(t, "the names are free", func() bool { return len(a.held()) == 0 })
	if !a.c.rename("/x.tmp", "/x") {
		t.Error(a.c.log)
	}
	a.ends(map[string][]byte{"x": mine})
}

// The engine without a mount ends its own calls at a deadline. When the helper says
// that the call is over, the save goes on.
func TestHiddenRenamePastItsDeadline(t *testing.T) {
	was := retainedWriteTimeout
	retainedWriteTimeout = func() time.Duration { return 1500 * time.Millisecond }
	defer func() { retainedWriteTimeout = was }()
	const hidden = "/.nfs.2005111e.4617"
	old, mine := patternedPayload(5000, 1), patternedPayload(4000, 3)
	for _, over := range []bool{true, false} {
		a := startOfflineDirectApp(t)
		a.onServer("/x", old)
		if _, fh := a.c.lookup("/x"); fh == nil || !a.c.save("/x.tmp", mine) {
			t.Fatal(a.c.log)
		}
		a.late = context.DeadlineExceeded
		if over {
			a.late = fmt.Errorf("%w: %w", enginehost.ErrCallEnded, context.DeadlineExceeded)
		}
		a.link(false)
		time.AfterFunc(300*time.Millisecond, func() { pin.SetOffline(true) })
		a.c.end = time.Now().Add(5 * time.Second)
		if st := a.c.renameStatus("/x", hidden); (st == stNoEnt) != over {
			t.Errorf("the call is over: %v; the hidden rename: %d", over, st)
		}
		a.c.end = time.Time{}
		if held := heldNames(a.srv.Handler()); (len(held) == 0) != over {
			t.Errorf("the call is over: %v; held: %q", over, held)
		}
		if over {
			a.quick("rename", func() bool { return a.c.rename("/x.tmp", "/x") })
		}
		a.late = nil
		a.online()
		untilTrue(t, "the names are free", func() bool { return len(heldNames(a.srv.Handler())) == 0 })
		if !over && !a.c.rename("/x.tmp", "/x") {
			t.Error(a.c.log)
		}
		a.ends(map[string][]byte{"x": mine})
	}
}

// A symbolic link that was made offline is only here.
func TestOfflineDeleteOfALinkThatIsOnlyHere(t *testing.T) {
	a := startOfflineApp(t)
	a.offline()
	jfs := &juiceFS{handler: a.srv.Handler()}
	a.quick("make and delete", func() bool { return jfs.Symlink("target", "ln") == nil && a.c.remove("/ln") == stOK })
	if st, _ := a.c.lookup("/ln"); st != stNoEnt {
		t.Errorf("LOOKUP: %d", st)
	}
	a.online()
	time.Sleep(300 * time.Millisecond)
	a.ends(nil)
}

// A save from another project takes the name of a file that has a waiting save. It
// gets that save's lease epoch with that save's base: both were seen together.
func TestOfflineSaveKeepsTheEpochOfTheWaitingSave(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(5000, 1))
	a.offline()
	if err := errors.Join((&juiceFS{handler: a.srv.Handler()}).MkdirAll("A", 0o755), (&juiceFS{handler: a.srv.Handler()}).MkdirAll("A/one", 0o755)); err != nil {
		t.Fatal(err)
	}
	a.quick("save", func() bool { return a.c.save("/A/one/x.tmp", patternedPayload(4000, 3)) })
	if projectOf("A/one/x.tmp") == projectOf("x") {
		t.Fatal("the same project")
	}
	base := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: 9, MtimeNs: 5, Len: 5000}
	if _, _, err := a.spool.migrateForRename("A/one/x.tmp", "x", &knownFile{base: base, epoch: 3, waits: true, offline: true}); err != nil {
		t.Fatal(err)
	}
	row, err := a.spool.Meta().LookupByPath("x")
	if err != nil {
		t.Fatal(err)
	}
	if got, epoch, err := a.spool.Meta().DrainBase(row.ID); err != nil || got != base || epoch != 3 {
		t.Fatalf("base %+v, epoch %d, %v", got, epoch, err)
	}
}
