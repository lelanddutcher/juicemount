package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// A root that does not exist: any touch of the mount fails the test's lookups.
const noFUSERoot = "/nonexistent-no-fuse-allowed"

// pagedDClient is a dClient whose ReadDir pages through children by offset, or
// by name when cookie is 0.
type pagedDClient struct {
	*dClient
	pageSize int
	cookie   uint64
	pages    int
}

func (c *pagedDClient) ReadDir(_ context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pages++
	if c.readdirErr != nil {
		return wire.ReadDirReply{}, c.readdirErr
	}
	var names []string
	for n := range c.children[ino] {
		names = append(names, n)
	}
	sort.Strings(names)
	start := int(offset)
	if len(afterName) > 0 {
		start = sort.Search(len(names), func(i int) bool { return names[i] > string(afterName) })
	}
	if c.cookie != 0 && offset > 0 && cookieVerf != c.cookie {
		return wire.ReadDirReply{}, syscall.ESTALE
	}
	n := min(c.pageSize, int(maxEntries), len(names)-start)
	r := wire.ReadDirReply{NextOffset: uint64(start + n), CookieVerf: c.cookie, EOF: start+n >= len(names)}
	for _, name := range names[start : start+n] {
		a := c.attrs[c.children[ino][name]]
		e := wire.ReadDirEntry{Name: []byte(name), Ino: a.Inode, Type: a.Type}
		if plus {
			e.Attr = &a
		}
		r.Entries = append(r.Entries, e)
	}
	return r, nil
}

type metaPathFixture struct {
	h   *JuiceMountHandler
	jfs *juiceFS
	cl  *pagedDClient
}

func newMetaPathStore(t *testing.T) *metadata.Store {
	t.Helper()
	pin.SetOffline(false)
	t.Cleanup(func() { pin.SetOffline(false) })
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// newMetaPathFixture is a handler over a real DirectEngine on a fake helper,
// its FUSE path a directory that does not exist.
func newMetaPathFixture(t *testing.T) *metaPathFixture {
	t.Helper()
	cl := &pagedDClient{dClient: newDClient(), pageSize: 3}
	cl.attrs[12] = wire.Attr{Inode: 12, Type: 2, Mode: 0o755, Nlink: 2}
	cl.children[1]["big"] = 12
	cl.children[12] = map[string]uint64{}
	for i, name := range []string{"f0", "f1", "f2", "f3", "f4", "f5", "f6"} {
		ino := uint64(100 + i)
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 1, Mode: 0o640, Nlink: 1, Uid: 501, Gid: 20, Size: uint64(10 * (i + 1)), Mtime: 7e9 + int64(i)}
		cl.children[12][name] = ino
	}
	for ino, l := range map[uint64]string{31: "file", 32: "loop2", 33: "loop1", 34: "/etc/passwd", 35: "../x", 36: "a/b/c", 37: "a/../a/b/c"} {
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 3, Mode: 0o777, Nlink: 1, Size: uint64(len(l))}
		cl.links[ino] = l
	}
	cl.children[1]["ln"], cl.children[1]["loop1"], cl.children[1]["loop2"] = 31, 32, 33
	cl.children[1]["abs"], cl.children[1]["esc"], cl.children[1]["deep"], cl.children[1]["dots"] = 34, 35, 36, 37
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady})
	e := newDirectEngine(src)
	t.Cleanup(func() { _ = e.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	old := fuseLstat
	fuseLstat = func(string, *unix.Stat_t) error { t.Error("FUSE lstat on a non-FUSE engine"); return syscall.EIO }
	t.Cleanup(func() { fuseLstat = old })
	return &metaPathFixture{h: h, jfs: &juiceFS{handler: h}, cl: cl}
}

func waitMirror(t *testing.T, store *metadata.Store, rel string) {
	t.Helper()
	if !pollUntil(t, 5*time.Second, func() bool { return store.LookupByPath(rel) != nil }) {
		t.Fatalf("mirror row %q never landed", rel)
	}
}

func TestMetaPathRoutesOnCaps(t *testing.T) {
	f := newMetaPathFixture(t)
	if f.h.metaRoute() == nil || f.h.metaEngine() == nil {
		t.Fatal("DirectEngine must route metadata over the engine")
	}
	var nilH *JuiceMountHandler
	if nilH.metaEngine() != nil || nilH.metaRoute() != nil {
		t.Fatal("a nil handler routes nothing")
	}
	// The default engine reads the mount: metadata stays on it.
	d := NewHandler(newMetaPathStore(t), t.TempDir())
	t.Cleanup(func() { d.StopHandler() })
	if d.metaRoute() != nil {
		t.Fatalf("a FUSEEngine routed metadata: %T", d.engine)
	}
	// A DirectEngine whose helper is down answers (and fails) itself: never FUSE.
	down := newDirectEngine(newDSource(nil, enginehost.Status{}))
	t.Cleanup(func() { _ = down.Close() })
	dh := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(down))
	t.Cleanup(func() { dh.StopHandler() })
	if dh.metaRoute() == nil {
		t.Fatal("a down DirectEngine must still route (fail closed)")
	}
	if fi, ok := dh.lstatRel(metrics.FUSESrcForeground, "file", time.Second); !ok || fi != nil {
		t.Fatalf("a down helper is an error, not a timeout or an answer: %v %v", fi, ok)
	}
}

func TestMetaPathLstatStatNoFUSE(t *testing.T) {
	f := newMetaPathFixture(t)
	fi, err := f.jfs.Lstat("a/b/c")
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if fi.Name() != "c" || fi.Size() != 18 || fi.IsDir() || fi.Mode()&fs.ModeType != 0 {
		t.Fatalf("Lstat info: %s %d %v %v", fi.Name(), fi.Size(), fi.IsDir(), fi.Mode())
	}
	waitMirror(t, f.h.store, "a/b/c")
	if e := f.h.store.LookupByPath("a/b/c"); e.Inode != 20 {
		t.Fatalf("mirrored inode %d, want the engine's 20", e.Inode)
	}
	fi, err = f.jfs.Stat("a")
	if err != nil || !fi.IsDir() {
		t.Fatalf("Stat dir: %v %v", fi, err)
	}
	waitMirror(t, f.h.store, "a")
	if _, err := f.jfs.Stat("nope"); !os.IsNotExist(err) && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat of a missing path: %v", err)
	}
	// A symlink is itself under Lstat and its target under Stat.
	sym, err := f.jfs.Lstat("sym")
	if err != nil || sym.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("Lstat symlink: %v %v", sym, err)
	}
	fi, err = f.jfs.Stat("ln")
	if err != nil || fi.Name() != "ln" || fi.Size() != 18 || fi.Mode()&fs.ModeSymlink != 0 {
		t.Fatalf("Stat through ln: %v %v", fi, err)
	}
	waitMirror(t, f.h.store, "ln")
}

func TestMetaPathStatFollowsSymlinks(t *testing.T) {
	f := newMetaPathFixture(t)
	stat := func(rel string) (os.FileInfo, error) {
		fi, err, ok := f.h.statRel(metrics.FUSESrcForeground, rel, time.Second)
		if !ok {
			t.Fatalf("%s: reported a timeout", rel)
		}
		return fi, err
	}
	for rel, want := range map[string]error{
		"sym":   syscall.ENOENT, // "target" does not exist: dangling
		"loop1": syscall.ELOOP,
		"abs":   syscall.ENOENT, // an absolute target leaves the volume
		"esc":   syscall.ENOENT, // so does one climbing above the root
	} {
		if fi, err := stat(rel); !errors.Is(err, want) || fi != nil {
			t.Fatalf("Stat(%s) = %v, %v; want %v", rel, fi, err, want)
		}
	}
	if fi, err := stat("ln"); err != nil || fi.Name() != "ln" || fi.Size() != 18 {
		t.Fatalf("Stat(ln) = %v, %v", fi, err)
	}
	if fi, err := stat("deep"); err != nil || fi.Size() != 18 { // a/b/c
		t.Fatalf("Stat(deep) = %v, %v", fi, err)
	}
	if fi, err := stat("dots"); err != nil || fi.Size() != 18 { // a/../a/b/c
		t.Fatalf("Stat(dots) = %v, %v", fi, err)
	}
	// Lstat never follows.
	fi, err := f.h.metaStatBounded(f.h.metaRoute(), "loop1", false, time.Second)
	if err != nil || fi.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("lstat of a loop link: %v %v", fi, err)
	}
	if fi, err := f.h.metaStatBounded(f.h.metaRoute(), "", false, time.Second); err != nil || !fi.IsDir() {
		t.Fatalf("root: %v %v", fi, err)
	}
}

func TestMetaPathReadDirPagesWithInfoAndNoFUSE(t *testing.T) {
	for _, cookie := range []uint64{0, 77} {
		f := newMetaPathFixture(t)
		f.cl.cookie = cookie
		ents, err, ok, parked := f.h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate)
		if err != nil || !ok || parked != nil {
			t.Fatalf("cookie %d: readDirRel = %v, %v, %v", cookie, err, ok, parked)
		}
		if f.cl.pages != 3 {
			t.Fatalf("cookie %d: %d pages, want 3 (7 entries, 3 a page)", cookie, f.cl.pages)
		}
		var names []string
		for i, de := range ents {
			names = append(names, de.Name())
			rpc := f.cl.rpcCount.Load()
			fi, err := de.Info()
			if err != nil || f.cl.rpcCount.Load() != rpc {
				t.Fatalf("Info cost a call or failed: %v", err)
			}
			if fi.Size() != int64(10*(i+1)) || fi.Mode() != 0o640 || fi.ModTime().UnixNano() != 7e9+int64(i) || de.IsDir() || de.Type() != 0 {
				t.Fatalf("%s: size %d mode %v mtime %v", de.Name(), fi.Size(), fi.Mode(), fi.ModTime())
			}
		}
		if !slices.Equal(names, []string{"f0", "f1", "f2", "f3", "f4", "f5", "f6"}) {
			t.Fatalf("cookie %d: names %v", cookie, names)
		}
	}
	// The cold listing builds the mirror rows from it, inodes included.
	f := newMetaPathFixture(t)
	infos := f.jfs.refreshUnmirroredDir("big", f.jfs.fullPath("big"))
	if len(infos) != 7 {
		t.Fatalf("refreshUnmirroredDir listed %d, want 7", len(infos))
	}
	waitMirror(t, f.h.store, "big/f6")
	if e := f.h.store.LookupByPath("big/f3"); e.Inode != 103 || e.Size != 40 {
		t.Fatalf("mirror row %+v", e)
	}
	// prefetchChildren of the root goes the same way.
	f.h.prefetchChildren(".")
	waitMirror(t, f.h.store, "file")
}

func TestMetaPathReadDirErrorsAndStalls(t *testing.T) {
	f := newMetaPathFixture(t)
	if _, err, ok, _ := f.h.readDirRel(metrics.FUSESrcForeground, "missing", time.Second, nfsLstatGate); !ok || !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("missing dir: %v %v", err, ok)
	}
	f.cl.cookie = 5 // a page that makes no progress is an error, never a loop
	f.cl.pageSize = 0
	if _, err, _, _ := f.h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate); !errors.Is(err, syscall.EIO) {
		t.Fatalf("stalled listing: %v", err)
	}
	f.cl.mu.Lock()
	f.cl.readdirErr = context.DeadlineExceeded
	f.cl.mu.Unlock()
	f.cl.pageSize = 3
	if _, err, ok, _ := f.h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate); ok || err != nil {
		t.Fatalf("a timed-out listing must report ok=false: %v %v", err, ok)
	}
}

func TestMetaPathReadlinkAndFSStatNoFUSE(t *testing.T) {
	f := newMetaPathFixture(t)
	if got, err := f.jfs.Readlink("sym"); err != nil || got != "target" {
		t.Fatalf("Readlink = %q, %v", got, err)
	}
	if _, err := f.jfs.Readlink("file"); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("Readlink of a file: %v", err)
	}
	var st nfslib.FSStat
	if err := f.h.FSStat(context.Background(), nil, &st); err != nil {
		t.Fatal(err)
	}
	if st.TotalSize != 1000 || st.FreeSize != 800 || st.AvailableSize != 800 || st.TotalFiles != 1000 || st.FreeFiles != 988 {
		t.Fatalf("FSStat %+v", st)
	}
	rpc := f.cl.rpcCount.Load()
	if err := f.h.FSStat(context.Background(), nil, &st); err != nil || f.cl.rpcCount.Load() != rpc {
		t.Fatalf("a second FSStat must come from the cache: %v", err)
	}
	// An engine that cannot answer leaves the fixed numbers.
	f2 := newMetaPathFixture(t)
	f2.cl.mu.Lock()
	f2.cl.statfsErr = syscall.EIO
	f2.cl.mu.Unlock()
	var fixed nfslib.FSStat
	if err := f2.h.FSStat(context.Background(), nil, &fixed); err != nil || fixed.TotalSize != 1<<40 {
		t.Fatalf("fallback FSStat %+v, %v", fixed, err)
	}
}

func TestMetaPathProbesNoFUSE(t *testing.T) {
	f := newMetaPathFixture(t)
	if _, err := f.h.lstatErr("a/b"); err != nil {
		t.Fatalf("lstatErr: %v", err)
	}
	if _, err := f.h.lstatErr("a/zz"); !os.IsNotExist(err) {
		t.Fatalf("lstatErr of a missing path: %v", err)
	}
	if gone, ok := f.h.lstatNotExistRel(metrics.FUSESrcPhantomPurge, "a/zz", time.Second); !gone || !ok {
		t.Fatalf("lstatNotExistRel: %v %v", gone, ok)
	}
	if gone, ok := f.h.lstatNotExistRel(metrics.FUSESrcPhantomPurge, "a/b", time.Second); gone || !ok {
		t.Fatalf("lstatNotExistRel of a present path: %v %v", gone, ok)
	}
	if fi, ok := f.h.lstatRel(metrics.FUSESrcForeground, "a/zz", time.Second); fi != nil || !ok {
		t.Fatalf("lstatRel of a missing path: %v %v", fi, ok)
	}
}

func TestMetaPathEngineFileInfoAndDirEntryAttributes(t *testing.T) {
	mt := time.Unix(1700000000, 123)
	at, ct := time.Unix(1700000100, 0), time.Unix(1700000200, 5)
	for _, tc := range []struct {
		name string
		mode fs.FileMode
		typ  uint32
		dir  bool
	}{
		{"reg", 0o640, unix.S_IFREG, false},
		{"dir", fs.ModeDir | 0o755, unix.S_IFDIR, true},
		{"lnk", fs.ModeSymlink | 0o777, unix.S_IFLNK, false},
		{"suid", 0o755 | fs.ModeSetuid, unix.S_IFREG, false},
	} {
		a := EngineMetaAttr{EngineAttr: EngineAttr{Ino: 4242, Mode: tc.mode, Size: 99, Mtime: mt}, Uid: 501, Gid: 20, Nlink: 3, Atime: at, Ctime: ct}
		var fi os.FileInfo = engineFileInfo{name: tc.name, a: a}
		if fi.Name() != tc.name || fi.Size() != 99 || fi.Mode() != tc.mode || !fi.ModTime().Equal(mt) || fi.IsDir() != tc.dir {
			t.Fatalf("%s: %v", tc.name, fi)
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("%s: Sys is %T", tc.name, fi.Sys())
		}
		if uint64(st.Ino) != 4242 || uint32(st.Uid) != 501 || uint32(st.Gid) != 20 || uint64(st.Nlink) != 3 || int64(st.Size) != 99 || !statMtime(st).Equal(mt) { //nolint:unconvert
			t.Fatalf("%s: stat %+v", tc.name, st)
		}
		if got := uint32(st.Mode) & unix.S_IFMT; got != tc.typ { //nolint:unconvert
			t.Fatalf("%s: type bits %o, want %o", tc.name, got, tc.typ)
		}
		if back := fuseFileMode(uint32(st.Mode)); back != tc.mode { //nolint:unconvert
			t.Fatalf("%s: st_mode round trip %v, want %v", tc.name, back, tc.mode)
		}
		de := engineDirEntry{EngineDirEntry{Name: tc.name, Ino: 4242, Mode: tc.mode, Attr: &a}}
		di, err := de.Info()
		if err != nil || de.IsDir() != tc.dir || de.Type() != tc.mode.Type() || di.Size() != 99 || di.Name() != tc.name {
			t.Fatalf("%s: dir entry %v %v", tc.name, di, err)
		}
	}
	// A plain listing has no attributes: Info still names the type and inode.
	de := engineDirEntry{EngineDirEntry{Name: "x", Ino: 7, Mode: fs.ModeDir | 0o700}}
	di, err := de.Info()
	if err != nil || !di.IsDir() || di.Sys().(*syscall.Stat_t).Ino != 7 { //nolint:unconvert
		t.Fatalf("plain entry Info: %v %v", di, err)
	}
	if zst := (engineFileInfo{a: EngineMetaAttr{}}).Sys().(*syscall.Stat_t); statMtime(zst).UnixNano() != 0 {
		t.Fatal("a zero time must stay a zero timespec")
	}
}

// newHybridMetaFixture is a handler over a HybridEngine: the mount is a real
// directory (f.txt, 5 bytes), the door answers 777777 for it.
func newHybridMetaFixture(t *testing.T, opts ...HybridEngineOption) (*JuiceMountHandler, *mFixture) {
	t.Helper()
	f := newMFixture(t, opts...)
	h := NewHandler(newMetaPathStore(t), f.root, WithEngine(f.h))
	t.Cleanup(func() { h.StopHandler() })
	e := metadata.MakeEntry("f.txt", false, 5, time.Now(), f.file)
	if err := h.store.Insert(e); err != nil {
		t.Fatal(err)
	}
	return h, f
}

func TestMetaPathHybridDoorOffKeepsFUSE(t *testing.T) {
	h, f := newHybridMetaFixture(t, WithMetaOverDoor(false))
	if h.metaRoute() != nil {
		t.Fatal("meta over the door is off: the mount answers")
	}
	fi, ok := h.lstatRel(metrics.FUSESrcForeground, "f.txt", time.Second)
	if !ok || fi == nil || fi.Size() != 5 {
		t.Fatalf("lstat = %v %v, want the mount's 5 bytes", fi, ok)
	}
	if ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "sub", time.Second, nfsLstatGate); err != nil || !ok || len(ents) != 1 {
		t.Fatalf("readdir = %v %v %v", ents, err, ok)
	}
	if got, err := h.readlinkRel("ln"); err != nil || got != "f.txt" {
		t.Fatalf("readlink = %q %v", got, err)
	}
	for _, op := range []string{"stat", "lookup", "readdir", "readlink", "statfs"} {
		if n := f.cl.n(op); n != 0 {
			t.Fatalf("door %s called %d times with meta over the door off", op, n)
		}
	}
}

func TestMetaPathHybridDoorOnRoutesOverDoor(t *testing.T) {
	h, f := newHybridMetaFixture(t, WithMetaOverDoor(true))
	if h.metaRoute() == nil {
		t.Fatal("meta over the door is on: the engine answers")
	}
	fi, ok := h.lstatRel(metrics.FUSESrcForeground, "f.txt", time.Second)
	if !ok || fi == nil || fi.Size() != doorSize {
		t.Fatalf("lstat = %v %v, want the door's %d bytes", fi, ok, doorSize)
	}
	if st := fi.Sys().(*syscall.Stat_t); uint32(st.Uid) != 4242 { //nolint:unconvert
		t.Fatalf("uid %d, want the door's 4242", st.Uid)
	}
	if f.cl.n("stat") == 0 {
		t.Fatal("the door saw no getattr")
	}
	// The root is the root inode, never a mirror lookup.
	if _, err, _, _ := h.readDirRel(metrics.FUSESrcForeground, ".", time.Second, nfsLstatGate); err != nil || f.cl.n("readdir") == 0 {
		t.Fatalf("root readdir over the door: %v (%d calls)", err, f.cl.n("readdir"))
	}
}
