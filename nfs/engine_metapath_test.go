package nfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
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
	pageSize  int
	cookie    uint64
	pages     int
	readlinks int
	noAttr    bool // a plain listing: entries carry no attributes
	// replies, when set, answers every ReadDir (call is 1-based).
	replies func(call int, offset uint64, after string) wire.ReadDirReply
}

func (c *pagedDClient) Readlink(ctx context.Context, ino uint64) (string, error) {
	c.mu.Lock()
	c.readlinks++
	c.mu.Unlock()
	return c.dClient.Readlink(ctx, ino)
}

func (c *pagedDClient) ReadDir(_ context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pages++
	if c.readdirErr != nil {
		return wire.ReadDirReply{}, c.readdirErr
	}
	if c.replies != nil {
		return c.replies(c.pages, offset, string(afterName)), nil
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
		if plus && !c.noAttr {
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
	src *dSource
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

// newMetaPathTree is the helper's volume: a/b/c (18 bytes), big/f0..f6, links.
func newMetaPathTree() *pagedDClient {
	cl := &pagedDClient{dClient: newDClient(), pageSize: 3}
	cl.attrs[12] = wire.Attr{Inode: 12, Type: 2, Mode: 0o755, Nlink: 2}
	cl.children[1]["big"] = 12
	cl.children[12] = map[string]uint64{}
	for i, name := range []string{"f0", "f1", "f2", "f3", "f4", "f5", "f6"} {
		ino := uint64(100 + i)
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 1, Mode: 0o640, Nlink: 1, Uid: 501, Gid: 20, Size: uint64(10 * (i + 1)), Mtime: 7e9 + int64(i)}
		cl.children[12][name] = ino
	}
	link := func(parent, ino uint64, name, target string) {
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 3, Mode: 0o777, Nlink: 1, Size: uint64(len(target))}
		cl.links[ino] = target
		cl.children[parent][name] = ino
	}
	link(1, 31, "ln", "file")
	link(1, 32, "loop1", "loop2")
	link(1, 33, "loop2", "loop1")
	link(1, 34, "abs", "/etc/passwd")
	link(1, 35, "esc", "../x")
	link(1, 36, "deep", "a/b/c")
	link(1, 37, "dots", "a/../a/b/c")
	link(1, 42, "up", "../file")
	link(1, 43, "upup", "..")
	link(1, 44, "ae", "a/../../file")
	link(1, 45, "emp", "")
	link(1, 46, "nul", "a\x00b")
	link(1, 47, "fdd", "file/..")
	link(1, 48, "fdda", "file/../a/b/c")
	link(1, 49, "tslash", "file/")
	link(1, 50, "tdot", "file/.")
	link(1, 51, "dslash", "a/")
	link(1, 52, "ddot", "a/.")
	link(10, 40, "cur", "b")
	link(10, 41, "link", "cur/c")
	// What a peer changed after the mirror last saw it: names rebound to new inodes.
	cl.attrs[120] = wire.Attr{Inode: 120, Type: 2, Mode: 0o755, Nlink: 2}
	cl.children[120] = map[string]uint64{}
	for i, name := range []string{"n0", "n1"} {
		cl.attrs[uint64(121+i)] = wire.Attr{Inode: uint64(121 + i), Type: 1, Mode: 0o600, Nlink: 1, Size: 5}
		cl.children[120][name] = uint64(121 + i)
	}
	cl.attrs[130] = wire.Attr{Inode: 130, Type: 1, Mode: 0o644, Nlink: 1, Size: 77, Mtime: 9e9}
	cl.children[1]["peer"], cl.children[1]["pf"] = 120, 130
	link(1, 131, "ps", "file")
	return cl
}

// staleMirror gives the mirror the rows a peer's changes made out of date.
func staleMirror(t *testing.T, store *metadata.Store) {
	t.Helper()
	now := time.Now()
	for _, e := range []*metadata.Entry{
		metadata.MakeEntry("peer", true, 0, now, 12),   // was the 7-file dir
		metadata.MakeEntry("pf", false, 18, now, 20),   // was another file
		metadata.MakeEntry("ps", false, 6, now, 30),    // was a link to "target"
		metadata.MakeEntry("ren", false, 18, now, 999), // an inode that no longer exists
	} {
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
}

func noFUSELstat(t *testing.T) {
	t.Helper()
	old := fuseLstat
	fuseLstat = func(string, *unix.Stat_t) error { t.Error("FUSE lstat on a routed metadata op"); return syscall.EIO }
	t.Cleanup(func() { fuseLstat = old })
}

// newMetaPathFixture is a handler over a real DirectEngine on a fake helper,
// its FUSE path a directory that does not exist.
func newMetaPathFixture(t *testing.T) *metaPathFixture {
	t.Helper()
	cl := newMetaPathTree()
	src := newDSource(cl, enginehost.Status{State: enginehost.StateReady})
	e := newDirectEngine(src)
	t.Cleanup(func() { _ = e.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	return &metaPathFixture{h: h, jfs: &juiceFS{handler: h}, cl: cl, src: src}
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
	if fi, ok := dh.lstatRel(metrics.FUSESrcForeground, "file", time.Second); ok || fi != nil {
		t.Fatalf("a down helper is no answer and no \"gone\": %v %v", fi, ok)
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
		"sym":     syscall.ENOENT, // "target" does not exist: dangling
		"loop1":   syscall.ELOOP,
		"abs":     syscall.ENOENT,  // an absolute target leaves the volume
		"esc":     syscall.ENOENT,  // so does one climbing above the root
		"up":      syscall.ENOENT,  // ../file, though /file exists
		"upup":    syscall.ENOENT,  // ..
		"ae":      syscall.ENOENT,  // a/../../file
		"emp":     syscall.ENOENT,  // an empty target
		"nul":     syscall.ENOENT,  // a NUL in the target
		"fdd":     syscall.ENOTDIR, // file/..
		"fdda":    syscall.ENOTDIR, // file/../a/b/c
		"tslash":  syscall.ENOTDIR, // file/ names a directory
		"tdot":    syscall.ENOTDIR, // file/.
		"loop1/x": syscall.ELOOP,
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
	for _, rel := range []string{"dslash", "ddot"} { // a/ and a/. are directories: fine
		if fi, err := stat(rel); err != nil || !fi.IsDir() {
			t.Fatalf("Stat(%s) = %v, %v", rel, fi, err)
		}
	}
	// Links in the middle of a path are followed: a/cur -> b, a/link -> cur/c.
	for _, rel := range []string{"a/link", "a/cur/c"} {
		if fi, err := stat(rel); err != nil || fi.Size() != 18 || fi.Sys().(*syscall.Stat_t).Ino != 20 { //nolint:unconvert
			t.Fatalf("Stat(%s) = %v, %v", rel, fi, err)
		}
	}
	if fi, err := stat("a/cur"); err != nil || !fi.IsDir() {
		t.Fatalf("Stat(a/cur) = %v, %v", fi, err)
	}
	me := f.h.metaRoute()
	if fi, err := f.h.metaStatBounded(me, "a/cur", false, time.Second); err != nil || fi.Mode()&fs.ModeSymlink == 0 {
		t.Fatalf("lstat of a/cur: %v %v", fi, err)
	}
	if fi, err := f.h.metaStatBounded(me, "a/cur/c", false, time.Second); err != nil || fi.Mode()&fs.ModeType != 0 {
		t.Fatalf("lstat through a/cur: %v %v", fi, err)
	}
	if ents, err, ok, _ := f.h.readDirRel(metrics.FUSESrcForeground, "a/cur", time.Second, nfsLstatGate); err != nil || !ok || len(ents) != 1 || ents[0].Name() != "c" {
		t.Fatalf("readdir through a/cur: %v %v %v", ents, err, ok)
	}
	if got, err := f.h.readlinkRel("a/link"); err != nil || got != "cur/c" {
		t.Fatalf("readlink of a/link = %q, %v", got, err)
	}
	if got, err := f.h.readlinkRel("a/cur/c"); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("readlink of a file through a link = %q, %v", got, err)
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
		de := engineDirEntry{e: EngineDirEntry{Name: tc.name, Ino: 4242, Mode: tc.mode, Attr: &a}}
		di, err := de.Info()
		if err != nil || de.IsDir() != tc.dir || de.Type() != tc.mode.Type() || di.Size() != 99 || di.Name() != tc.name {
			t.Fatalf("%s: dir entry %v %v", tc.name, di, err)
		}
	}
	// A plain entry never invents attributes: no engine, or no inode, is an error.
	for _, de := range []engineDirEntry{{e: EngineDirEntry{Name: "x", Ino: 7, Mode: fs.ModeDir | 0o700}}, {e: EngineDirEntry{Name: "x"}, me: &FUSEEngine{}}} {
		if di, err := de.Info(); err == nil || di != nil {
			t.Fatalf("plain entry Info = %v, %v; want an error", di, err)
		}
	}
	if engineStMode(fs.ModeIrregular|0o644)&unix.S_IFMT != 0 {
		t.Fatal("an irregular node must carry no file type")
	}
	if engineStMode(fs.ModeIrregular|0o644) != 0o644 {
		t.Fatalf("irregular mode %o", engineStMode(fs.ModeIrregular|0o644))
	}
	if clampU16(65536) != 65535 || clampU16(7) != 7 || clampU16(0) != 0 {
		t.Fatal("clampU16 must saturate, not wrap")
	}
	if zst := (engineFileInfo{a: EngineMetaAttr{}}).Sys().(*syscall.Stat_t); statMtime(zst).UnixNano() != 0 {
		t.Fatal("a zero time must stay a zero timespec")
	}
}

// newHybridDoorFixture is a handler over a HybridEngine: the mount is a real
// directory whose contents differ from the door's volume, so an answer shows
// which one gave it.
func newHybridDoorFixture(t *testing.T, opts ...HybridEngineOption) (*JuiceMountHandler, *pagedDClient, string) {
	t.Helper()
	root := t.TempDir()
	writeEngineFile(t, root, "file", []byte("fuse!")) // 5 bytes; the door's is 18
	writeEngineFile(t, root, "sub/child", []byte("x"))
	if err := os.Symlink("fuse-target", filepath.Join(root, "ln")); err != nil {
		t.Fatal(err)
	}
	cl := newMetaPathTree()
	door := &hDoor{}
	door.setClient(cl)
	he := newHybridEngine(NewFUSEEngine(root), door, opts...)
	t.Cleanup(func() { _ = he.Close() })
	h := NewHandler(newMetaPathStore(t), root, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	return h, cl, root
}

func TestMetaPathHybridDoorOffKeepsFUSE(t *testing.T) {
	h, cl, _ := newHybridDoorFixture(t, WithMetaOverDoor(false))
	if h.metaRoute() != nil {
		t.Fatal("meta over the door is off: the mount answers")
	}
	fi, ok := h.lstatRel(metrics.FUSESrcForeground, "file", time.Second)
	if !ok || fi == nil || fi.Size() != 5 {
		t.Fatalf("lstat = %v %v, want the mount's 5 bytes", fi, ok)
	}
	if ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "sub", time.Second, nfsLstatGate); err != nil || !ok || len(ents) != 1 {
		t.Fatalf("readdir = %v %v %v", ents, err, ok)
	}
	if got, err := h.readlinkRel("ln"); err != nil || got != "fuse-target" {
		t.Fatalf("readlink = %q %v", got, err)
	}
	if len(cl.lookups) != 0 || cl.pages != 0 || cl.readlinks != 0 {
		t.Fatalf("the door was used with meta over the door off: %d lookups %d pages %d readlinks", len(cl.lookups), cl.pages, cl.readlinks)
	}
}

// With meta over the door on, an unmirrored path still goes over the door:
// every name is looked up from the root inode, so no call lacks a parent inode.
func TestMetaPathHybridMirrorMissRoutesOverDoor(t *testing.T) {
	h, cl, _ := newHybridDoorFixture(t, WithMetaOverDoor(true))
	noFUSELstat(t)
	if h.metaRoute() == nil {
		t.Fatal("meta over the door is on: the engine answers")
	}
	if fi, ok := h.lstatRel(metrics.FUSESrcForeground, "a/b/c", time.Second); !ok || fi == nil || fi.Size() != 18 {
		t.Fatalf("lstat a/b/c = %v %v, want the door's 18 bytes", fi, ok)
	}
	if fi, err, ok := h.statRel(metrics.FUSESrcForeground, "ln", time.Second); !ok || err != nil || fi.Size() != 18 {
		t.Fatalf("stat ln = %v %v %v: the door's link points at its 18-byte file", fi, err, ok)
	}
	ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate)
	if err != nil || !ok || len(ents) != 7 {
		t.Fatalf("readdir big = %d entries, %v %v", len(ents), err, ok)
	}
	if got, err := h.readlinkRel("ln"); err != nil || got != "file" {
		t.Fatalf("readlink ln = %q %v, want the door's \"file\"", got, err)
	}
	if len(cl.lookups) == 0 || cl.pages == 0 || cl.readlinks == 0 {
		t.Fatalf("not all over the door: %d lookups %d pages %d readlinks", len(cl.lookups), cl.pages, cl.readlinks)
	}
	var st nfslib.FSStat
	if err := h.FSStat(context.Background(), nil, &st); err != nil || st.TotalSize != 1000 {
		t.Fatalf("FSStat over the door: %+v %v", st, err)
	}
}

// A mirror row can be stale: a peer renamed, replaced or re-linked the name.
// The engine's live binding wins, on both engines.
func TestMetaPathLiveBindingBeatsStaleMirror(t *testing.T) {
	direct := newMetaPathFixture(t)
	hybrid, _, _ := newHybridDoorFixture(t, WithMetaOverDoor(true))
	noFUSELstat(t)
	for name, h := range map[string]*JuiceMountHandler{"direct": direct.h, "hybrid": hybrid} {
		staleMirror(t, h.store)
		ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "peer", time.Second, nfsLstatGate)
		if err != nil || !ok || len(ents) != 2 || ents[0].Name() != "n0" || ents[1].Name() != "n1" {
			t.Fatalf("%s: peer-renamed dir listed %v %v %v", name, ents, err, ok)
		}
		fi, err := h.lstatErr("pf")
		if err != nil || fi.Size() != 77 || fi.Sys().(*syscall.Stat_t).Ino != 130 { //nolint:unconvert
			t.Fatalf("%s: replaced file %v %v", name, fi, err)
		}
		if got, err := h.readlinkRel("ps"); err != nil || got != "file" {
			t.Fatalf("%s: replaced link %q %v", name, got, err)
		}
		if fi, err, ok := h.statRel(metrics.FUSESrcForeground, "ps", time.Second); err != nil || !ok || fi.Size() != 18 {
			t.Fatalf("%s: stat of the replaced link %v %v", name, fi, err)
		}
		// An unmirrored RENAME over a mirrored destination probes the new name.
		if _, err := h.lstatErr("ren"); !os.IsNotExist(err) {
			t.Fatalf("%s: a name the volume lacks must be gone: %v", name, err)
		}
	}
	// And a name the volume does have, over a stale row for it.
	if err := direct.h.store.Insert(metadata.MakeEntry("file", false, 1, time.Now(), 999)); err != nil {
		t.Fatal(err)
	}
	if fi, err := direct.h.lstatErr("file"); err != nil || fi.Size() != 18 {
		t.Fatalf("rename target over a stale row: %v %v", fi, err)
	}
}

func TestMetaPathReadDirStallIsEIO(t *testing.T) {
	ent := func(name string) wire.ReadDirEntry { return wire.ReadDirEntry{Name: []byte(name), Ino: 100, Type: 1} }
	for name, tc := range map[string]struct {
		reply func(call int, offset uint64, after string) wire.ReadDirReply
		pages int
	}{
		"cookie, offset stuck": {func(int, uint64, string) wire.ReadDirReply {
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("a"), ent("b")}, NextOffset: 0, CookieVerf: 5}
		}, 1},
		"no cookie, name goes back": {func(call int, _ uint64, _ string) wire.ReadDirReply {
			if call == 1 {
				return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("b")}, NextOffset: 1}
			}
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("a")}, NextOffset: 2}
		}, 2},
		"no cookie, same name": {func(int, uint64, string) wire.ReadDirReply {
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("b")}, NextOffset: 1}
		}, 2},
		"no cookie, empty name": {func(int, uint64, string) wire.ReadDirReply {
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("")}, NextOffset: 1}
		}, 1},
		"cookie ping-pong": {func(call int, _ uint64, _ string) wire.ReadDirReply {
			if call == 1 {
				return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("a")}, NextOffset: 1, CookieVerf: 77}
			}
			return wire.ReadDirReply{}
		}, 2},
		"cookie ping-pong after an offset-only page": {func(call int, _ uint64, _ string) wire.ReadDirReply {
			switch call {
			case 1:
				return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("x")}, NextOffset: 1, CookieVerf: 77}
			case 2:
				return wire.ReadDirReply{NextOffset: 2} // all vanished: a real advance
			}
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("x")}, NextOffset: 1, CookieVerf: 77}
		}, 3},
		"empty page wipes the resume name": {func(call int, _ uint64, _ string) wire.ReadDirReply {
			switch call {
			case 1:
				return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("z")}, NextOffset: 1}
			case 2:
				return wire.ReadDirReply{NextOffset: 2}
			}
			return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("a")}, NextOffset: 3}
		}, 3},
		"name and empty page alternate": {func(call int, _ uint64, _ string) wire.ReadDirReply {
			if call%2 == 1 {
				return wire.ReadDirReply{Entries: []wire.ReadDirEntry{ent("z")}, NextOffset: 1}
			}
			return wire.ReadDirReply{NextOffset: 1}
		}, 2},
		"no cookie, empty page, offset stuck": {func(int, uint64, string) wire.ReadDirReply { return wire.ReadDirReply{} }, 1},
	} {
		f := newMetaPathFixture(t)
		f.cl.replies = tc.reply
		if _, err, ok, _ := f.h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate); !ok || !errors.Is(err, syscall.EIO) {
			t.Fatalf("%s: %v %v, want EIO", name, err, ok)
		}
		if f.cl.pages != tc.pages {
			t.Fatalf("%s: %d pages, want %d (no spinning)", name, f.cl.pages, tc.pages)
		}
	}
}

func TestMetaPathFSStatSaturatesInvalidatesAndHonoursCtx(t *testing.T) {
	f := newMetaPathFixture(t)
	f.cl.mu.Lock()
	f.cl.statfs = wire.StatFSReply{Total: 1000, Avail: 800, IUsed: math.MaxUint64, IAvail: 5}
	f.cl.mu.Unlock()
	var st nfslib.FSStat
	if err := f.h.FSStat(context.Background(), nil, &st); err != nil || st.TotalFiles != math.MaxUint64 || st.FreeFiles != 5 {
		t.Fatalf("FSStat %+v, %v: the inode sum must saturate", st, err)
	}
	// Cached until the epoch changes.
	f.cl.mu.Lock()
	f.cl.statfs.Total = 2000
	f.cl.mu.Unlock()
	if err := f.h.FSStat(context.Background(), nil, &st); err != nil || st.TotalSize != 1000 {
		t.Fatalf("cached FSStat %+v, %v", st, err)
	}
	f.src.fire(2)
	if err := f.h.FSStat(context.Background(), nil, &st); err != nil || st.TotalSize != 2000 {
		t.Fatalf("FSStat after an epoch change %+v, %v: the cache must drop", st, err)
	}
	// The caller's ctx bounds the call: an ended one gets the fixed numbers.
	g := newMetaPathFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var fixed nfslib.FSStat
	if err := g.h.FSStat(ctx, nil, &fixed); err != nil || fixed.TotalSize != 1<<40 {
		t.Fatalf("FSStat on an ended ctx %+v, %v", fixed, err)
	}
}

func TestMetaPathInfoOfPlainEntriesAsksTheEngine(t *testing.T) {
	f := newMetaPathFixture(t)
	f.cl.noAttr = true
	ents, err, ok, _ := f.h.readDirRel(metrics.FUSESrcForeground, "big", time.Second, nfsLstatGate)
	if err != nil || !ok || len(ents) != 7 {
		t.Fatalf("readdir: %d %v %v", len(ents), err, ok)
	}
	for i, de := range ents {
		fi, err := de.Info()
		if err != nil || fi.Size() != int64(10*(i+1)) || fi.Mode() != 0o640 {
			t.Fatalf("%s: Info = %v, %v; want the engine's attributes, never zeros", de.Name(), fi, err)
		}
	}
	// The cold listing mirrors the real sizes.
	if infos := f.jfs.refreshUnmirroredDir("big", ""); len(infos) != 7 {
		t.Fatalf("listing %d", len(infos))
	}
	waitMirror(t, f.h.store, "big/f6")
	if e := f.h.store.LookupByPath("big/f2"); e.Size != 30 {
		t.Fatalf("mirrored size %d, want 30", e.Size)
	}
	// An engine that cannot say fails Info; nothing is invented.
	f.cl.mu.Lock()
	f.cl.attrErr = syscall.EIO
	f.cl.mu.Unlock()
	if fi, err := ents[0].Info(); err == nil || fi != nil {
		t.Fatalf("Info with the engine down = %v, %v", fi, err)
	}
}

// An entry that carries its attributes costs no FUSE gate slot.
func TestMetaPathColdListingSkipsTheGateForCachedInfo(t *testing.T) {
	f := newMetaPathFixture(t)
	if !pollUntil(t, 5*time.Second, gatesQuiescent) {
		t.Skip("FUSE gates busy")
	}
	filled := 0
	for ; filled < cap(prefetchGate); filled++ {
		prefetchGate <- struct{}{}
	}
	defer func() {
		for i := 0; i < filled; i++ {
			<-prefetchGate
		}
	}()
	if infos := f.jfs.refreshUnmirroredDir("big", ""); len(infos) != 7 {
		t.Fatalf("listed %d of 7 with the gate full", len(infos))
	}
}

func TestMetaPathGoneVersusUnknown(t *testing.T) {
	f := newMetaPathFixture(t)
	if fi, ok := f.h.lstatRel(metrics.FUSESrcForeground, "zz", time.Second); fi != nil || !ok {
		t.Fatalf("a missing name is a plain \"gone\": %v %v", fi, ok)
	}
	f.cl.mu.Lock()
	f.cl.lookupErr = syscall.EIO
	f.cl.mu.Unlock()
	if fi, ok := f.h.lstatRel(metrics.FUSESrcForeground, "file", time.Second); fi != nil || ok {
		t.Fatalf("a failing helper must not read as \"gone\": %v %v", fi, ok)
	}
	if gone, ok := f.h.lstatNotExistRel(metrics.FUSESrcForeground, "file", time.Second); gone || !ok {
		t.Fatalf("lstatNotExistRel on EIO = gone %v ok %v, want not gone", gone, ok)
	}
	// tryRecoverEvicted keeps no 5 s negative for it.
	if err := f.h.store.Insert(metadata.MakeEntry("ev", false, 1, time.Now(), 55)); err != nil {
		t.Fatal(err)
	}
	if err := f.h.store.Delete("ev"); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.h.store.LookupRecentlyEvicted(55); !ok {
		t.Skip("the store parks no shadow for this delete")
	}
	if e, neg := f.h.tryRecoverEvicted(55); e != nil || neg {
		t.Fatalf("tryRecoverEvicted on EIO = %v, %v", e, neg)
	}
	f.h.recoveryMu.Lock()
	_, cached := f.h.recoveryNegative[55]
	f.h.recoveryMu.Unlock()
	if cached {
		t.Fatal("a helper error was cached as a gone file")
	}
	f.cl.mu.Lock()
	f.cl.lookupErr = nil
	f.cl.mu.Unlock()
	if e, neg := f.h.tryRecoverEvicted(55); e != nil || !neg { // "ev" is not in the volume: really gone
		t.Fatalf("tryRecoverEvicted of a gone file = %v, %v", e, neg)
	}
}

// A routed engine's Lookup is the proof of a phantom: no FUSE identity, no mount.
func TestMetaPathPhantomPurgeOnRoutedEngine(t *testing.T) {
	forceLinkClass(t, netprofile.ClassFast)
	f := newMetaPathFixture(t)
	now := time.Now()
	for name, ino := range map[string]uint64{"ghost": 777, "file": 20} {
		if err := f.h.store.Insert(metadata.MakeEntry(name, false, 18, now, ino)); err != nil {
			t.Fatal(err)
		}
	}
	f.h.asyncConfirmPhantomPurge("file", f.jfs.fullPath("file"))
	f.h.asyncConfirmPhantomPurge("ghost", f.jfs.fullPath("ghost"))
	if !pollUntil(t, 5*time.Second, func() bool { return f.h.store.LookupByPath("ghost") == nil }) {
		t.Fatal("the phantom was never purged")
	}
	if !pollUntil(t, 2*time.Second, func() bool {
		f.h.phantomPurgeMu.Lock()
		defer f.h.phantomPurgeMu.Unlock()
		return len(f.h.phantomPurgeInFlight) == 0
	}) {
		t.Fatal("confirmations still running")
	}
	if f.h.store.LookupByPath("file") == nil {
		t.Fatal("a live file was purged")
	}
}

// The door can drop at any moment; the mount is then asked, even for the root
// (whose inode on the mount need not be 1) and for names the walk gave
// the mount's own inodes.
func TestMetaPathHybridDoorDropFallsBackToFUSE(t *testing.T) {
	for name, derr := range map[string]error{"EOF": io.EOF, "ENOSYS": syscall.ENOSYS} {
		h, cl, root := newHybridDoorFixture(t, WithMetaOverDoor(true))
		if rootIno := inoOf(t, root); rootIno == directRootInode {
			t.Skip("the temp dir has inode 1")
		}
		cl.mu.Lock()
		cl.lookupErr, cl.readdirErr, cl.readlinkErr, cl.attrErr, cl.statfsErr = derr, derr, derr, derr, derr
		cl.mu.Unlock()
		if h.metaRoute() == nil {
			t.Fatalf("%s: the door still claims meta", name)
		}
		if fi, ok := h.lstatRel(metrics.FUSESrcForeground, "file", time.Second); !ok || fi == nil || fi.Size() != 5 {
			t.Fatalf("%s: lstat = %v %v", name, fi, ok)
		}
		if fi, err, ok := h.statRel(metrics.FUSESrcForeground, "file", time.Second); !ok || err != nil || fi.Size() != 5 {
			t.Fatalf("%s: stat file = %v %v %v", name, fi, err, ok)
		}
		if fi, err, ok := h.statRel(metrics.FUSESrcForeground, "", time.Second); !ok || err != nil || !fi.IsDir() {
			t.Fatalf("%s: stat root = %v %v %v", name, fi, err, ok)
		}
		if fi, err := h.lstatErr("sub/child"); err != nil || fi.Size() != 1 {
			t.Fatalf("%s: lstatErr = %v %v", name, fi, err)
		}
		if ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "", time.Second, nfsLstatGate); err != nil || !ok || len(ents) != 3 {
			t.Fatalf("%s: readdir root = %d %v %v", name, len(ents), err, ok)
		}
		if ents, err, ok, _ := h.readDirRel(metrics.FUSESrcForeground, "sub", time.Second, nfsLstatGate); err != nil || !ok || len(ents) != 1 {
			t.Fatalf("%s: readdir sub = %d %v %v", name, len(ents), err, ok)
		}
		if got, err := h.readlinkRel("ln"); err != nil || got != "fuse-target" {
			t.Fatalf("%s: readlink = %q %v", name, got, err)
		}
	}
}

// flapDoor serves its client left more times (never, when left < 0), then none.
type flapDoor struct {
	*hDoor
	left atomic.Int32
}

func (d *flapDoor) Client() hybridClient {
	if n := d.left.Load(); n >= 0 {
		if n == 0 {
			return nil
		}
		d.left.Add(-1)
	}
	return d.hDoor.Client()
}

// A door that drops between the route check and the probe must not move a
// phantom purge onto an unmounted mountpoint: the mount's own gate refuses.
func TestMetaPathPhantomPurgeSurvivesADoorDropOnAPlainFolder(t *testing.T) {
	forceLinkClass(t, netprofile.ClassFast)
	root := t.TempDir() // a plain folder where the mount should be
	pin.SetFUSEIdentityPath(root)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	door := &flapDoor{hDoor: &hDoor{}}
	door.left.Store(-1)
	door.setClient(newMetaPathTree())
	he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true))
	t.Cleanup(func() { _ = he.Close() })
	h := NewHandler(newMetaPathStore(t), root, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	if err := h.store.Insert(metadata.MakeEntry("ghost", false, 18, time.Now(), 777)); err != nil {
		t.Fatal(err)
	}
	door.left.Store(1) // the route check sees the door; the probe does not
	h.asyncConfirmPhantomPurge("ghost", filepath.Join(root, "ghost"))
	if !pollUntil(t, 5*time.Second, func() bool {
		h.phantomPurgeMu.Lock()
		defer h.phantomPurgeMu.Unlock()
		return len(h.phantomPurgeInFlight) == 0
	}) {
		t.Fatal("confirmation still running")
	}
	if h.store.LookupByPath("ghost") == nil {
		t.Fatal("a phantom was purged on the word of a plain folder")
	}
}
