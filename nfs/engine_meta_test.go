package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"golang.org/x/sys/unix"
)

// ---- FUSEEngine ------------------------------------------------------------

type metaTree struct {
	root                      string
	e                         *FUSEEngine
	file, dir, link, subChild uint64
}

func inoOf(t *testing.T, p string) uint64 {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(p, &st); err != nil {
		t.Fatal(err)
	}
	return uint64(st.Ino) //nolint:unconvert
}

func newMetaTree(t *testing.T) *metaTree {
	t.Helper()
	root := t.TempDir()
	m := &metaTree{root: root, e: NewFUSEEngine(root)}
	m.file = writeEngineFile(t, root, "f.txt", []byte("hello"))
	writeEngineFile(t, root, "sub/child", []byte("x"))
	m.dir = inoOf(t, filepath.Join(root, "sub"))
	m.subChild = inoOf(t, filepath.Join(root, "sub/child"))
	if err := os.Symlink("f.txt", filepath.Join(root, "ln")); err != nil {
		t.Fatal(err)
	}
	m.link = inoOf(t, filepath.Join(root, "ln"))
	t.Cleanup(func() { _ = m.e.Close() })
	return m
}

func TestFUSEEngineMetaStat(t *testing.T) {
	m := newMetaTree(t)
	ctx := context.Background()
	a, err := m.e.Stat(ctx, NodeRef{Ino: m.file, RelPath: "f.txt"})
	if err != nil || a.Ino != m.file || a.Size != 5 || !a.Mode.IsRegular() || a.Nlink != 1 || a.Mtime.IsZero() || a.Atime.IsZero() || a.Ctime.IsZero() {
		t.Fatalf("file = %+v, %v", a, err)
	}
	if a.Uid != uint32(os.Getuid()) || a.Gid != uint32(os.Getgid()) {
		t.Fatalf("owner = %d:%d", a.Uid, a.Gid)
	}
	if a, err = m.e.Stat(ctx, NodeRef{Ino: m.dir, RelPath: "sub"}); err != nil || !a.Mode.IsDir() {
		t.Fatalf("dir = %+v, %v", a, err)
	}
	if a, err = m.e.Stat(ctx, NodeRef{RelPath: ""}); err != nil || !a.Mode.IsDir() { // path only: the root
		t.Fatalf("root = %+v, %v", a, err)
	}
	a, err = m.e.Stat(ctx, NodeRef{Ino: m.link, RelPath: "ln"})
	if err != nil || a.Mode&fs.ModeSymlink == 0 || a.Ino != m.link || a.Size != int64(len("f.txt")) {
		t.Fatalf("symlink must not be followed: %+v, %v", a, err)
	}
	for name, tc := range map[string]struct {
		ref  NodeRef
		want error
	}{
		"inode mismatch": {NodeRef{Ino: m.file + 1000000, RelPath: "f.txt"}, syscall.ESTALE},
		"synthetic":      {NodeRef{Ino: 1 << 63, RelPath: "f.txt"}, syscall.EINVAL},
		"traversal":      {NodeRef{RelPath: "../x"}, syscall.EINVAL},
		"deep traversal": {NodeRef{RelPath: "sub/../../x"}, syscall.EINVAL},
		"nul":            {NodeRef{RelPath: "f\x00.txt"}, syscall.EINVAL},
		"missing":        {NodeRef{RelPath: "nope"}, syscall.ENOENT},
	} {
		if _, err := m.e.Stat(ctx, tc.ref); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	if a, err := m.e.Stat(ctx, NodeRef{Ino: m.file + 1000000, RelPath: "f.txt"}); !errors.Is(err, syscall.ESTALE) || a.Ino != 0 {
		t.Errorf("ESTALE must carry no attributes: %+v, %v", a, err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.e.Stat(cctx, NodeRef{RelPath: "f.txt"}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ctx: %v", err)
	}
	_ = m.e.Close()
	if _, err := m.e.Stat(ctx, NodeRef{RelPath: "f.txt"}); !errors.Is(err, os.ErrClosed) {
		t.Errorf("closed: %v", err)
	}
}

func TestFUSEEngineMetaLookup(t *testing.T) {
	m := newMetaTree(t)
	ctx := context.Background()
	parent := NodeRef{Ino: m.dir, RelPath: "sub"}
	a, err := m.e.Lookup(ctx, parent, "child")
	if err != nil || a.Ino != m.subChild || a.Size != 1 {
		t.Fatalf("child = %+v, %v", a, err)
	}
	if a, err = m.e.Lookup(ctx, NodeRef{RelPath: ""}, "ln"); err != nil || a.Mode&fs.ModeSymlink == 0 {
		t.Fatalf("path-only parent, symlink not followed: %+v, %v", a, err)
	}
	if a, err = m.e.Lookup(ctx, parent, "."); err != nil || a.Ino != m.dir {
		t.Fatalf(". = %+v, %v", a, err)
	}
	// A parent that is no directory, a symlink to one included (lstat: never
	// followed), is ENOTDIR for every name and for ".", with or without an inode.
	outside := t.TempDir()
	writeEngineFile(t, outside, "secret", []byte("s"))
	if err := os.Symlink("sub", filepath.Join(m.root, "lnsub")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(m.root, "lnout")); err != nil {
		t.Fatal(err)
	}
	for _, par := range []NodeRef{
		{RelPath: "lnsub"}, {Ino: inoOf(t, filepath.Join(m.root, "lnsub")), RelPath: "lnsub"},
		{RelPath: "lnout"}, {Ino: inoOf(t, filepath.Join(m.root, "lnout")), RelPath: "lnout"},
		{RelPath: "f.txt"}, {Ino: m.file, RelPath: "f.txt"}, {Ino: m.link, RelPath: "ln"},
	} {
		for _, name := range []string{"child", "secret", "."} {
			if a, err := m.e.Lookup(ctx, par, name); !errors.Is(err, syscall.ENOTDIR) || a.Ino != 0 {
				t.Errorf("Lookup(%+v, %q) = %+v, %v; want ENOTDIR and no attributes", par, name, a, err)
			}
		}
	}
	for name, tc := range map[string]struct {
		parent NodeRef
		child  string
		want   error
	}{
		"missing":         {parent, "nope", syscall.ENOENT},
		"empty":           {parent, "", syscall.EINVAL},
		"dotdot":          {parent, "..", syscall.EINVAL},
		"slash":           {parent, "a/b", syscall.EINVAL},
		"nul":             {parent, "a\x00b", syscall.EINVAL},
		"parent is file":  {NodeRef{Ino: m.file, RelPath: "f.txt"}, "x", syscall.ENOTDIR},
		"parent mismatch": {NodeRef{Ino: m.dir + 1000000, RelPath: "sub"}, "child", syscall.ESTALE},
		"dot mismatch":    {NodeRef{Ino: m.dir + 1000000, RelPath: "sub"}, ".", syscall.ESTALE},
		"synthetic":       {NodeRef{Ino: 1 << 63, RelPath: "sub"}, "child", syscall.EINVAL},
		"traversal":       {NodeRef{RelPath: "../sub"}, "child", syscall.EINVAL},
	} {
		if _, err := m.e.Lookup(ctx, tc.parent, tc.child); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	_ = m.e.Close()
	if _, err := m.e.Lookup(ctx, parent, "child"); !errors.Is(err, os.ErrClosed) {
		t.Errorf("closed: %v", err)
	}
}

func TestFUSEEngineMetaReadDir(t *testing.T) {
	root := t.TempDir()
	e := NewFUSEEngine(root)
	t.Cleanup(func() { _ = e.Close() })
	names := []string{"b", "a", "A0", "z", "a.txt", "é", "m", "k", "d", "c"}
	for _, n := range names {
		writeEngineFile(t, root, "d/"+n, []byte(n))
	}
	if err := os.Mkdir(filepath.Join(root, "d/sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := NodeRef{Ino: inoOf(t, filepath.Join(root, "d")), RelPath: "d"}
	ctx := context.Background()
	want := []string{"A0", "a", "a.txt", "b", "c", "d", "k", "m", "sub", "z", "é"} // byte order
	all, err := e.ReadDir(ctx, dir, false, 0, 0, 0, "")
	if err != nil || !all.EOF || all.CookieVerf != 0 || all.NextOffset != uint64(len(want)) {
		t.Fatalf("all = %+v, %v", all, err)
	}
	for i, ent := range all.Entries {
		if ent.Name != want[i] || ent.Attr != nil || ent.Ino == 0 {
			t.Fatalf("entry %d = %+v, want %q without attrs", i, ent, want[i])
		}
	}
	if !all.Entries[8].Mode.IsDir() {
		t.Fatalf("sub mode = %v", all.Entries[8].Mode)
	}
	// offset paging: three at a time, no gap or repeat
	var got []string
	for off, pages := uint64(0), 0; ; pages++ {
		p, err := e.ReadDir(ctx, dir, false, off, 3, 0, "")
		if err != nil || pages > 10 {
			t.Fatalf("page at %d: %v", off, err)
		}
		for _, ent := range p.Entries {
			got = append(got, ent.Name)
		}
		if off = p.NextOffset; p.EOF {
			break
		}
		if len(p.Entries) != 3 {
			t.Fatalf("short non-final page: %d", len(p.Entries))
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("paged = %v, want %v", got, want)
	}
	// afterName paging survives a delete of the name just returned and a new one
	p, err := e.ReadDir(ctx, dir, true, 0, 4, 0, "")
	if err != nil || p.EOF || len(p.Entries) != 4 || p.Entries[0].Attr == nil || p.Entries[0].Attr.Ino != p.Entries[0].Ino {
		t.Fatalf("plus page = %+v, %v", p, err)
	}
	if a := p.Entries[1].Attr; a == nil || a.Size != 1 || a.Mode != p.Entries[1].Mode {
		t.Fatalf("plus attr = %+v", a)
	}
	last := p.Entries[3].Name // "b"
	if err := os.Remove(filepath.Join(root, "d", last)); err != nil {
		t.Fatal(err)
	}
	writeEngineFile(t, root, "d/a-0", []byte("late")) // sorts before the cursor: not seen
	writeEngineFile(t, root, "d/zz", []byte("late"))  // sorts after: seen
	p2, err := e.ReadDir(ctx, dir, false, 999, 0, 0, last)
	if err != nil || !p2.EOF || len(p2.Entries) != 8 || p2.Entries[0].Name != "c" || p2.Entries[7].Name != "é" || p2.Entries[6].Name != "zz" {
		t.Fatalf("after %q = %+v, %v", last, p2, err)
	}
	if p3, err := e.ReadDir(ctx, dir, false, 9999, 0, 0, ""); err != nil || !p3.EOF || len(p3.Entries) != 0 {
		t.Fatalf("past the end = %+v, %v", p3, err)
	}
	// errors
	for name, tc := range map[string]struct {
		ref  NodeRef
		want error
	}{
		"not a dir": {NodeRef{RelPath: "d/a"}, syscall.ENOTDIR},
		"mismatch":  {NodeRef{Ino: dir.Ino + 1000000, RelPath: "d"}, syscall.ESTALE},
		"missing":   {NodeRef{RelPath: "nope"}, syscall.ENOENT},
		"synthetic": {NodeRef{Ino: 1 << 63, RelPath: "d"}, syscall.EINVAL},
		"traversal": {NodeRef{RelPath: ".."}, syscall.EINVAL},
	} {
		if _, err := e.ReadDir(ctx, tc.ref, false, 0, 0, 0, ""); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	_ = e.Close()
	if _, err := e.ReadDir(ctx, dir, false, 0, 0, 0, ""); !errors.Is(err, os.ErrClosed) {
		t.Errorf("closed: %v", err)
	}
}

func TestFUSEEngineMetaReadDirClampsAndSkipsVanished(t *testing.T) {
	root := t.TempDir()
	e := NewFUSEEngine(root)
	t.Cleanup(func() { _ = e.Close() })
	for i := 0; i < maxMetaDirEntries+5; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("n%05d", i)), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	p, err := e.ReadDir(context.Background(), NodeRef{}, false, 0, 1<<30, 0, "")
	if err != nil || p.EOF || len(p.Entries) != maxMetaDirEntries || p.NextOffset != maxMetaDirEntries {
		t.Fatalf("clamp: %d entries, next %d, eof %v, %v", len(p.Entries), p.NextOffset, p.EOF, err)
	}
	// an entry that vanishes between readdir and lstat is skipped, never an error
	old := fuseLstat
	t.Cleanup(func() { fuseLstat = old })
	fuseLstat = func(path string, st *unix.Stat_t) error {
		if filepath.Base(path) == "n00001" {
			return syscall.ENOENT
		}
		return old(path, st)
	}
	p, err = e.ReadDir(context.Background(), NodeRef{}, true, 0, 3, 0, "")
	if err != nil || len(p.Entries) != 3 || p.Entries[0].Name != "n00000" || p.Entries[1].Name != "n00002" || p.NextOffset != 4 {
		t.Fatalf("vanished = %+v, %v", p, err)
	}
}

func TestFUSEEngineMetaReadlink(t *testing.T) {
	m := newMetaTree(t)
	ctx := context.Background()
	if err := os.Symlink("t\xffgt/../x", filepath.Join(m.root, "odd")); err != nil {
		t.Fatal(err)
	}
	if got, err := m.e.Readlink(ctx, NodeRef{Ino: m.link, RelPath: "ln"}); err != nil || got != "f.txt" {
		t.Fatalf("readlink = %q, %v", got, err)
	}
	if got, err := m.e.Readlink(ctx, NodeRef{RelPath: "odd"}); err != nil || got != "t\xffgt/../x" {
		t.Fatalf("non-UTF-8 target = %q, %v", got, err)
	}
	for name, tc := range map[string]struct {
		ref  NodeRef
		want error
	}{
		"regular file": {NodeRef{Ino: m.file, RelPath: "f.txt"}, syscall.EINVAL},
		"directory":    {NodeRef{RelPath: "sub"}, syscall.EINVAL},
		"mismatch":     {NodeRef{Ino: m.link + 1000000, RelPath: "ln"}, syscall.ESTALE},
		"missing":      {NodeRef{RelPath: "nope"}, syscall.ENOENT},
		"synthetic":    {NodeRef{Ino: 1 << 63, RelPath: "ln"}, syscall.EINVAL},
		"traversal":    {NodeRef{RelPath: "../ln"}, syscall.EINVAL},
	} {
		if _, err := m.e.Readlink(ctx, tc.ref); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	_ = m.e.Close()
	if _, err := m.e.Readlink(ctx, NodeRef{RelPath: "ln"}); !errors.Is(err, os.ErrClosed) {
		t.Errorf("closed: %v", err)
	}
}

func TestFUSEEngineMetaStatFS(t *testing.T) {
	m := newMetaTree(t)
	s, err := m.e.StatFS(context.Background())
	if err != nil || s.Total == 0 || s.Avail > s.Total || s.IAvail == 0 {
		t.Fatalf("statfs = %+v, %v", s, err)
	}
	if _, err := NewFUSEEngine(filepath.Join(m.root, "gone")).StatFS(context.Background()); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("missing root = %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.e.StatFS(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled = %v", err)
	}
	_ = m.e.Close()
	if _, err := m.e.StatFS(context.Background()); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed = %v", err)
	}
}

// A wedged mount ends every metadata call at the bound or at ctx, never hangs.
func TestFUSEEngineMetaWedgedMountIsBounded(t *testing.T) {
	m := newMetaTree(t)
	release := make(chan struct{})
	old := fuseLstat
	fuseLstat = func(string, *unix.Stat_t) error { <-release; return nil }
	t.Cleanup(func() { close(release); fuseLstat = old })
	defer setFUSEStatTimeoutForTest(50 * time.Millisecond)()
	ref := NodeRef{RelPath: "sub"}
	start := time.Now()
	if _, err := m.e.Stat(context.Background(), ref); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("Stat = %v", err)
	}
	if _, err := m.e.Lookup(context.Background(), ref, "child"); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("Lookup = %v", err)
	}
	if _, err := m.e.ReadDir(context.Background(), ref, true, 0, 0, 0, ""); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("ReadDir = %v", err)
	}
	if _, err := m.e.Readlink(context.Background(), NodeRef{RelPath: "ln"}); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("Readlink = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	defer setFUSEStatTimeoutForTest(time.Minute)()
	if _, err := m.e.Stat(ctx, ref); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stat under ctx = %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("calls took %v", time.Since(start))
	}
}

// ---- HybridEngine over a fake door ------------------------------------------

// mClient is hClient that speaks the meta ops; every answer has Size 777777,
// so a test tells the door's answer from the FUSE's.
type mClient struct {
	*hClient
	meta  bool
	mu    sync.Mutex
	err   error // every meta op fails with it
	calls map[string]int
	reply wire.ReadDirReply
	link  string
}

const doorSize = 777777

func newMClient(ino uint64) *mClient {
	c := &mClient{hClient: &hClient{attr: wire.Attr{Inode: ino, Type: 1, Mode: 0o600, Uid: 4242, Size: doorSize, Mtime: 5e9}}, meta: true, calls: map[string]int{}}
	c.link = "t\xffgt"
	c.reply = wire.ReadDirReply{
		Entries: []wire.ReadDirEntry{
			{Name: []byte("a\xff"), Ino: 7, Type: 1},
			{Name: []byte("d"), Ino: 8, Type: 2, Attr: &wire.Attr{Inode: 8, Type: 2, Mode: 0o755, Uid: 9, Nlink: 3, Size: 4096, Atime: 1e9, Ctime: 2e9}},
			{Name: []byte("odd"), Ino: 9, Type: 99},
		},
		NextOffset: 3, CookieVerf: 41, EOF: true,
	}
	return c
}

func (c *mClient) SupportsMeta() bool { return c.meta }
func (c *mClient) note(op string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[op]++
	return c.err
}
func (c *mClient) n(op string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[op]
}
func (c *mClient) setErr(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
	c.hClient.mu.Lock()
	c.hClient.attrErr = err
	c.hClient.mu.Unlock()
}
func (c *mClient) GetAttr(ino uint64, timeout time.Duration) (wire.Attr, error) {
	if err := c.note("stat"); err != nil {
		return wire.Attr{}, err
	}
	return c.hClient.GetAttr(ino, timeout)
}
func (c *mClient) Lookup(_ context.Context, _ uint64, _ string) (wire.Attr, error) {
	if err := c.note("lookup"); err != nil {
		return wire.Attr{}, err
	}
	return c.attr, nil
}
func (c *mClient) ReadDir(_ context.Context, _ uint64, _ bool, _ uint64, _ uint32, _ uint64, _ []byte) (wire.ReadDirReply, error) {
	if err := c.note("readdir"); err != nil {
		return wire.ReadDirReply{}, err
	}
	return c.reply, nil
}
func (c *mClient) Readlink(context.Context, uint64) (string, error) {
	if err := c.note("readlink"); err != nil {
		return "", err
	}
	return c.link, nil
}
func (c *mClient) StatFS(context.Context) (wire.StatFSReply, error) {
	if err := c.note("statfs"); err != nil {
		return wire.StatFSReply{}, err
	}
	return wire.StatFSReply{Total: 100, Avail: 40, IUsed: 3, IAvail: 9}, nil
}

type mFixture struct {
	*metaTree
	h  *HybridEngine
	cl *mClient
}

func newMFixture(t *testing.T, opts ...HybridEngineOption) *mFixture {
	t.Helper()
	m := newMetaTree(t)
	f := &mFixture{metaTree: m, cl: newMClient(m.file)}
	d := &hDoor{}
	d.setClient(f.cl)
	f.h = newHybridEngine(m.e, d, opts...)
	return f
}

func (f *mFixture) fileRef() NodeRef { return NodeRef{Ino: f.file, RelPath: "f.txt"} }

// every op once; each returns the size (or -1) of what it got, for routing checks
func (f *mFixture) runAll(ctx context.Context) map[string]error {
	out := map[string]error{}
	_, out["stat"] = f.h.Stat(ctx, f.fileRef())
	_, out["lookup"] = f.h.Lookup(ctx, NodeRef{Ino: f.dir, RelPath: "sub"}, "child")
	_, out["readdir"] = f.h.ReadDir(ctx, NodeRef{Ino: f.dir, RelPath: "sub"}, false, 0, 0, 0, "")
	_, out["readlink"] = f.h.Readlink(ctx, NodeRef{Ino: f.link, RelPath: "ln"})
	_, out["statfs"] = f.h.StatFS(ctx)
	return out
}

func TestMetaEngineCapsTrackOptionAndPeer(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []HybridEngineOption
		peer bool
		want bool
	}{
		{"off by default", nil, true, false},
		{"explicitly off", []HybridEngineOption{WithMetaOverDoor(false)}, true, false},
		{"on, peer speaks meta", []HybridEngineOption{WithMetaOverDoor(true)}, true, true},
		{"on, old peer", []HybridEngineOption{WithMetaOverDoor(true)}, false, false},
	} {
		f := newMFixture(t, tc.opts...)
		f.cl.meta = tc.peer
		if got := f.h.Caps().SupportsMetaRPC; got != tc.want {
			t.Errorf("%s: SupportsMetaRPC = %v", tc.name, got)
		}
	}
	f := newMFixture(t, WithMetaOverDoor(true))
	f.h.door.(*hDoor).setClient(nil)
	if f.h.Caps().SupportsMetaRPC {
		t.Error("door down: SupportsMetaRPC")
	}
	if (&FUSEEngine{}).Caps().SupportsMetaRPC {
		t.Error("FUSEEngine claims meta RPC")
	}
	if NewHybridEngine(NewFUSEEngine(t.TempDir()), nil, WithMetaOverDoor(true)).Caps().SupportsMetaRPC {
		t.Error("no door: SupportsMetaRPC")
	}
}

func TestHybridEngineMetaOverDoorOffStaysOnFUSE(t *testing.T) {
	for _, opts := range [][]HybridEngineOption{nil, {WithMetaOverDoor(false)}} {
		f := newMFixture(t, opts...)
		for op, err := range f.runAll(context.Background()) {
			if err != nil {
				t.Errorf("%s: %v", op, err)
			}
		}
		for _, op := range []string{"stat", "lookup", "readdir", "readlink", "statfs"} {
			if f.cl.n(op) != 0 {
				t.Errorf("%s reached the door with meta off", op)
			}
		}
		if a, _ := f.h.Stat(context.Background(), f.fileRef()); a.Size != 5 {
			t.Errorf("size = %d, want the FUSE file's 5", a.Size)
		}
	}
}

func TestHybridEngineMetaOverDoorRoutesAndConverts(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	ctx := context.Background()
	a, err := f.h.Stat(ctx, f.fileRef())
	if err != nil || a.Size != doorSize || a.Uid != 4242 || a.Mode != 0o600 || a.Mtime.UnixNano() != 5e9 {
		t.Fatalf("Stat = %+v, %v", a, err)
	}
	if a, err = f.h.Lookup(ctx, NodeRef{Ino: f.dir, RelPath: "sub"}, "child"); err != nil || a.Size != doorSize {
		t.Fatalf("Lookup = %+v, %v", a, err)
	}
	f.cl.attr.Type = 2 // "." is the parent's Stat, and the parent is a directory
	if a, err = f.h.Lookup(ctx, NodeRef{Ino: f.dir, RelPath: "sub"}, "."); err != nil || a.Size != doorSize {
		t.Fatalf("Lookup . = %+v, %v", a, err)
	}
	f.cl.attr.Type = 1
	if got := f.cl.n("lookup"); got != 1 {
		t.Fatalf("door lookups = %d, want 1 ('.' is a Stat)", got)
	}
	page, err := f.h.ReadDir(ctx, NodeRef{Ino: f.dir, RelPath: "sub"}, true, 0, 0, 0, "")
	if err != nil || !page.EOF || page.NextOffset != 3 || page.CookieVerf != 41 || len(page.Entries) != 3 {
		t.Fatalf("ReadDir = %+v, %v", page, err)
	}
	if e := page.Entries[0]; e.Name != "a\xff" || e.Ino != 7 || e.Attr != nil || !e.Mode.IsRegular() {
		t.Fatalf("non-UTF-8 entry = %+v", e)
	}
	if e := page.Entries[1]; e.Attr == nil || e.Attr.Uid != 9 || e.Attr.Nlink != 3 || e.Attr.Atime.UnixNano() != 1e9 || e.Attr.Ctime.UnixNano() != 2e9 || !e.Mode.IsDir() || e.Mode.Perm() != 0o755 {
		t.Fatalf("attr entry = %+v / %+v", e, e.Attr)
	}
	if e := page.Entries[2]; e.Mode&fs.ModeIrregular == 0 {
		t.Fatalf("unknown type must be irregular: %v", e.Mode)
	}
	if got, err := f.h.Readlink(ctx, NodeRef{Ino: f.link, RelPath: "ln"}); err != nil || got != "t\xffgt" {
		t.Fatalf("Readlink = %q, %v", got, err)
	}
	if s, err := f.h.StatFS(ctx); err != nil || s != (EngineStatFS{Total: 100, Avail: 40, IUsed: 3, IAvail: 9}) {
		t.Fatalf("StatFS = %+v, %v", s, err)
	}
	if !f.h.Caps().SupportsMetaRPC {
		t.Fatal("SupportsMetaRPC")
	}
}

func TestHybridEngineMetaPathOnlyRefUsesFUSE(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	ctx := context.Background()
	if a, err := f.h.Stat(ctx, NodeRef{RelPath: "f.txt"}); err != nil || a.Size != 5 {
		t.Fatalf("Stat = %+v, %v", a, err)
	}
	if a, err := f.h.Lookup(ctx, NodeRef{RelPath: "sub"}, "child"); err != nil || a.Size != 1 {
		t.Fatalf("Lookup = %+v, %v", a, err)
	}
	if p, err := f.h.ReadDir(ctx, NodeRef{RelPath: "sub"}, false, 0, 0, 0, ""); err != nil || len(p.Entries) != 1 || p.Entries[0].Name != "child" {
		t.Fatalf("ReadDir = %+v, %v", p, err)
	}
	if got, err := f.h.Readlink(ctx, NodeRef{RelPath: "ln"}); err != nil || got != "f.txt" {
		t.Fatalf("Readlink = %q, %v", got, err)
	}
	for _, op := range []string{"stat", "lookup", "readdir", "readlink"} {
		if f.cl.n(op) != 0 {
			t.Errorf("path-only %s reached the door", op)
		}
	}
}

func TestHybridEngineMetaPOSIXAnswersNeverFallBack(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.ENOENT, syscall.ENOTDIR, syscall.ESTALE, syscall.EINVAL, syscall.ENAMETOOLONG} {
		f := newMFixture(t, WithMetaOverDoor(true))
		f.cl.setErr(&enginehost.StatusError{Op: wire.OpLookup, Status: errno})
		for op, err := range f.runAll(context.Background()) {
			if !errors.Is(err, errno) {
				t.Errorf("%v: %s = %v, want the helper's answer (the FUSE would have answered)", errno, op, err)
			}
		}
		f.cl.setErr(errno) // a bare errno is an answer as well
		if _, err := f.h.Stat(context.Background(), f.fileRef()); !errors.Is(err, errno) {
			t.Errorf("bare %v: %v", errno, err)
		}
	}
	f := newMFixture(t, WithMetaOverDoor(true))
	f.cl.setErr(syscall.ENOENT)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for op, err := range f.runAll(ctx) {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled ctx: %s = %v", op, err)
		}
	}
}

func TestHybridEngineMetaTransportFailureFallsBackToFUSE(t *testing.T) {
	for _, terr := range []error{io.EOF, io.ErrUnexpectedEOF, fmt.Errorf("read: %w", syscall.ECONNRESET), fmt.Errorf("write: %w", syscall.EPIPE), syscall.ENOSYS, enginehost.ErrClosed,
		&enginehost.StatusError{Op: wire.OpLookup, Status: syscall.ENOSYS}, &enginehost.StatusError{Op: wire.OpHello, Status: syscall.EPERM}} {
		f := newMFixture(t, WithMetaOverDoor(true))
		f.cl.setErr(terr)
		for op, err := range f.runAll(context.Background()) {
			if err != nil {
				t.Errorf("%v: %s = %v, want the FUSE's answer", terr, op, err)
			}
		}
		if a, err := f.h.Stat(context.Background(), f.fileRef()); err != nil || a.Size != 5 {
			t.Errorf("%v: Stat = %+v, %v", terr, a, err)
		}
		if got, err := f.h.Readlink(context.Background(), NodeRef{Ino: f.link, RelPath: "ln"}); err != nil || got != "f.txt" {
			t.Errorf("%v: Readlink = %q, %v", terr, got, err)
		}
		// the FUSE's own answer: a missing name is ENOENT, never a bare io.EOF
		if _, err := f.h.Lookup(context.Background(), NodeRef{Ino: f.dir, RelPath: "sub"}, "nope"); !errors.Is(err, syscall.ENOENT) || errors.Is(err, io.EOF) {
			t.Errorf("%v: Lookup missing = %v", terr, err)
		}
	}
	// door down: the client is gone
	f := newMFixture(t, WithMetaOverDoor(true))
	f.h.door.(*hDoor).setClient(nil)
	for op, err := range f.runAll(context.Background()) {
		if err != nil {
			t.Errorf("door down: %s = %v", op, err)
		}
	}
	// an old peer
	f = newMFixture(t, WithMetaOverDoor(true))
	f.cl.meta = false
	if _, err := f.h.StatFS(context.Background()); err != nil || f.cl.n("statfs") != 0 {
		t.Errorf("old peer: %v, %d door calls", err, f.cl.n("statfs"))
	}
}

func TestHybridEngineMetaRefsAndNamesAreChecked(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	ctx := context.Background()
	syn := NodeRef{Ino: 1 << 63, RelPath: "sub"}
	dir := NodeRef{Ino: f.dir, RelPath: "sub"}
	if _, err := f.h.Stat(ctx, syn); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("Stat synthetic = %v", err)
	}
	if _, err := f.h.Lookup(ctx, syn, "x"); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("Lookup synthetic = %v", err)
	}
	if _, err := f.h.ReadDir(ctx, syn, false, 0, 0, 0, ""); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("ReadDir synthetic = %v", err)
	}
	if _, err := f.h.Readlink(ctx, syn); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("Readlink synthetic = %v", err)
	}
	for _, name := range []string{"", "..", "a/b", "a\x00b"} {
		if _, err := f.h.Lookup(ctx, dir, name); !errors.Is(err, syscall.EINVAL) {
			t.Errorf("Lookup(%q) = %v", name, err)
		}
	}
	if n := f.cl.n("lookup") + f.cl.n("stat") + f.cl.n("readdir") + f.cl.n("readlink"); n != 0 {
		t.Errorf("refused calls reached the door: %d", n)
	}
	_ = f.h.Close()
	if _, err := f.h.Stat(ctx, f.fileRef()); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Stat closed = %v", err)
	}
	if _, err := f.h.Lookup(ctx, dir, "child"); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Lookup closed = %v", err)
	}
	if _, err := f.h.ReadDir(ctx, dir, false, 0, 0, 0, ""); !errors.Is(err, os.ErrClosed) {
		t.Errorf("ReadDir closed = %v", err)
	}
	if _, err := f.h.Readlink(ctx, NodeRef{RelPath: "ln"}); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Readlink closed = %v", err)
	}
	if _, err := f.h.StatFS(ctx); !errors.Is(err, os.ErrClosed) {
		t.Errorf("StatFS closed = %v", err)
	}
	if n := f.cl.n("statfs"); n != 0 {
		t.Errorf("closed engine called the door: %d", n)
	}
}

// ---- live: a real enginehost.Door over a real jmengine.Server ---------------

// hLiveMetaEngine serves a fixed tree on the mount child (JM_NFS_HYBRID_META=1):
//
//	1 root dir: a.txt(10) b\xffz(13) ln(11, -> t\xffgt) sub(12, dir) zz(14)
//
// 404 is ENOENT; any other inode is ENOENT as well.
type hLiveMetaEngine struct{ hLiveEngine }

type hLiveNode struct {
	name string
	ino  uint64
	typ  uint8
}

var hLiveTree = []hLiveNode{{"a.txt", 10, 1}, {"b\xffz", 13, 1}, {"ln", 11, 3}, {"sub", 12, 2}, {"zz", 14, 1}}

const hLiveCookie = 77

func hLiveAttr(ino uint64, typ uint8) wire.Attr {
	return wire.Attr{Inode: ino, Type: typ, Mode: 0o640, Uid: 501, Gid: 20, Nlink: 2, Size: 10 * ino,
		Atime: 1_000_000_001, Mtime: 2_000_000_002, Ctime: 3_000_000_003}
}

func (hLiveMetaEngine) GetAttr(_ context.Context, ino uint64) (wire.Attr, syscall.Errno) {
	if ino == 1 {
		return hLiveAttr(1, 2), 0
	}
	for _, n := range hLiveTree {
		if n.ino == ino {
			return hLiveAttr(n.ino, n.typ), 0
		}
	}
	return wire.Attr{}, syscall.ENOENT
}

func (hLiveMetaEngine) Lookup(_ context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno) {
	if parent != 1 {
		return wire.Attr{}, syscall.ENOTDIR
	}
	for _, n := range hLiveTree {
		if n.name == string(name) {
			return hLiveAttr(n.ino, n.typ), 0
		}
	}
	return wire.Attr{}, syscall.ENOENT
}

func (hLiveMetaEngine) ReadDir(_ context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, _ uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	if ino != 1 {
		return wire.ReadDirReply{}, syscall.ENOTDIR
	}
	start := int(min(offset, uint64(len(hLiveTree))))
	if len(afterName) > 0 {
		for start = 0; start < len(hLiveTree) && !(hLiveTree[start].name > string(afterName)); start++ {
		}
	}
	rep := wire.ReadDirReply{CookieVerf: hLiveCookie}
	i := start
	for ; i < len(hLiveTree) && len(rep.Entries) < int(maxEntries); i++ {
		n := hLiveTree[i]
		ent := wire.ReadDirEntry{Name: []byte(n.name), Ino: n.ino, Type: n.typ}
		if plus {
			a := hLiveAttr(n.ino, n.typ)
			ent.Attr = &a
		}
		rep.Entries = append(rep.Entries, ent)
	}
	rep.NextOffset, rep.EOF = uint64(i), i >= len(hLiveTree)
	return rep, 0
}

func (hLiveMetaEngine) Readlink(_ context.Context, ino uint64) ([]byte, syscall.Errno) {
	if ino != 11 {
		return nil, syscall.EINVAL
	}
	return []byte("t\xffgt"), 0
}

func (hLiveMetaEngine) StatFS(context.Context) (wire.StatFSReply, syscall.Errno) {
	return wire.StatFSReply{Total: 1 << 40, Avail: 1 << 39, IUsed: 5, IAvail: 1000}, 0
}

func TestHybridEngineMetaLiveDoor(t *testing.T) {
	base := hSocketBase(t) // short /tmp/jmh-* folder when TMPDIR is long (macOS sun_path)
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: base, ExpectVersion: "test-door", ConnectTimeout: 20 * time.Second,
		OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)
	root := t.TempDir()
	writeEngineFile(t, root, "only-on-fuse", []byte("x"))
	e := NewHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })
	if e.Caps().SupportsMetaRPC {
		t.Fatal("SupportsMetaRPC before the door is ready")
	}
	hStartLiveMount(t, door, "JM_NFS_HYBRID_META=1")
	if !e.Caps().SupportsMetaRPC {
		t.Fatal("SupportsMetaRPC = false on a live meta door")
	}
	ctx := context.Background()
	rootRef := NodeRef{Ino: 1, RelPath: ""}

	a, err := e.Stat(ctx, NodeRef{Ino: 11, RelPath: "ln"})
	if err != nil || a.Ino != 11 || a.Mode&fs.ModeSymlink == 0 || a.Uid != 501 || a.Gid != 20 || a.Nlink != 2 || a.Size != 110 ||
		a.Atime.UnixNano() != 1_000_000_001 || a.Mtime.UnixNano() != 2_000_000_002 || a.Ctime.UnixNano() != 3_000_000_003 {
		t.Fatalf("Stat = %+v, %v", a, err)
	}
	if _, err := e.Stat(ctx, NodeRef{Ino: 404, RelPath: "gone"}); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("Stat missing = %v", err)
	}
	if a, err = e.Lookup(ctx, rootRef, "b\xffz"); err != nil || a.Ino != 13 {
		t.Fatalf("Lookup non-UTF-8 = %+v, %v", a, err)
	}
	if _, err = e.Lookup(ctx, rootRef, "only-on-fuse"); !errors.Is(err, syscall.ENOENT) { // the door answered: no FUSE fallback
		t.Fatalf("Lookup of a FUSE-only name = %v", err)
	}
	if _, err = e.Lookup(ctx, NodeRef{Ino: 10, RelPath: "a.txt"}, "x"); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("Lookup under a file = %v", err)
	}
	if _, err = e.Lookup(ctx, rootRef, string(bytes.Repeat([]byte("n"), 300))); !errors.Is(err, syscall.ENAMETOOLONG) {
		t.Fatalf("Lookup long name = %v", err)
	}
	// ReadDir: plus, two at a time by offset, then by name after a cut
	p, err := e.ReadDir(ctx, rootRef, true, 0, 2, 0, "")
	if err != nil || p.EOF || len(p.Entries) != 2 || p.NextOffset != 2 || p.CookieVerf != hLiveCookie {
		t.Fatalf("page 1 = %+v, %v", p, err)
	}
	if e0 := p.Entries[0]; e0.Name != "a.txt" || e0.Attr == nil || e0.Attr.Uid != 501 || !e0.Mode.IsRegular() {
		t.Fatalf("plus entry = %+v", e0)
	}
	if p.Entries[1].Name != "b\xffz" {
		t.Fatalf("non-UTF-8 name = %q", p.Entries[1].Name)
	}
	p, err = e.ReadDir(ctx, rootRef, false, p.NextOffset, 2, p.CookieVerf, "")
	if err != nil || p.EOF || len(p.Entries) != 2 || p.Entries[0].Name != "ln" || p.Entries[0].Attr != nil || p.Entries[0].Mode&fs.ModeSymlink == 0 || p.Entries[1].Name != "sub" {
		t.Fatalf("page 2 = %+v, %v", p, err)
	}
	p, err = e.ReadDir(ctx, rootRef, false, 0, 4096, 0, "sub")
	if err != nil || !p.EOF || len(p.Entries) != 1 || p.Entries[0].Name != "zz" {
		t.Fatalf("after sub = %+v, %v", p, err)
	}
	if _, err = e.ReadDir(ctx, NodeRef{Ino: 10, RelPath: "a.txt"}, false, 0, 0, 0, ""); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("ReadDir of a file = %v", err)
	}
	if got, err := e.Readlink(ctx, NodeRef{Ino: 11, RelPath: "ln"}); err != nil || got != "t\xffgt" {
		t.Fatalf("Readlink = %q, %v", got, err)
	}
	if _, err = e.Readlink(ctx, NodeRef{Ino: 10, RelPath: "a.txt"}); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("Readlink of a file = %v", err)
	}
	if s, err := e.StatFS(ctx); err != nil || s != (EngineStatFS{Total: 1 << 40, Avail: 1 << 39, IUsed: 5, IAvail: 1000}) {
		t.Fatalf("StatFS = %+v, %v", s, err)
	}
}

func TestFUSEEngineMetaSatMul(t *testing.T) {
	for _, tc := range []struct{ a, b, want uint64 }{
		{0, 5, 0}, {7, 0, 0}, {3, 4096, 12288}, {1 << 32, 1 << 31, 1 << 63},
		{1 << 32, 1 << 32, math.MaxUint64}, {math.MaxUint64, 2, math.MaxUint64}, {math.MaxUint64, 1, math.MaxUint64},
	} {
		if got := satMul(tc.a, tc.b); got != tc.want {
			t.Errorf("satMul(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestFUSEEngineMetaFuseCallRefusesAnEndedCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var ran atomic.Bool
	for i := 0; i < 50; i++ {
		if _, err := fuseCall(ctx, time.Minute, func() (int, error) { ran.Store(true); return 1, nil }); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	}
	time.Sleep(20 * time.Millisecond)
	if ran.Load() {
		t.Fatal("fn ran on an ended ctx")
	}
}

// ReadDir stops between entries when the engine closes or ctx ends.
func TestFUSEEngineMetaReadDirStopsBetweenEntries(t *testing.T) {
	m := newMetaTree(t)
	for i := 0; i < 5; i++ {
		writeEngineFile(t, m.root, fmt.Sprintf("many/n%d", i), nil)
	}
	old := fuseLstat
	var calls atomic.Int32
	fuseLstat = func(path string, st *unix.Stat_t) error {
		if filepath.Base(path) != "many" && calls.Add(1) == 2 {
			_ = m.e.Close() // the engine closes after the second entry
		}
		return old(path, st)
	}
	t.Cleanup(func() { fuseLstat = old })
	if _, err := m.e.ReadDir(context.Background(), NodeRef{RelPath: "many"}, false, 0, 0, 0, ""); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("err = %v", err)
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("lstat calls = %d, want 2", n)
	}
}

// With the gate armed on a plain folder (no mount), nothing is answered from it:
// not an attribute, not a listing, and not a phantom ENOENT either.
func TestFUSEEngineMetaPlainFolderMountpointIsRefused(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "mnt")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	e := NewFUSEEngine(root)
	t.Cleanup(func() { _ = e.Close() })
	writeEngineFile(t, root, "f.txt", []byte("x"))
	if err := os.Symlink("f.txt", filepath.Join(root, "ln")); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// unarmed: the engine answers, ENOENT included
	if _, err := e.Stat(ctx, NodeRef{RelPath: "nope"}); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("unarmed missing = %v", err)
	}
	pin.SetFUSEIdentityPath(root)
	t.Cleanup(func() { pin.SetFUSEIdentityPath("") })
	gate := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, pin.ErrFUSEIdentityGate) {
			t.Errorf("%s = %v, want the identity gate", op, err)
		}
	}
	_, err := e.Stat(ctx, NodeRef{RelPath: "f.txt"})
	gate("Stat existing", err)
	_, err = e.Stat(ctx, NodeRef{RelPath: "nope"})
	gate("Stat missing", err)
	_, err = e.Lookup(ctx, NodeRef{RelPath: ""}, "f.txt")
	gate("Lookup existing", err)
	_, err = e.Lookup(ctx, NodeRef{RelPath: ""}, "nope")
	gate("Lookup missing", err)
	_, err = e.ReadDir(ctx, NodeRef{RelPath: ""}, true, 0, 0, 0, "")
	gate("ReadDir", err)
	_, err = e.Readlink(ctx, NodeRef{RelPath: "ln"})
	gate("Readlink", err)
	_, err = e.StatFS(ctx)
	gate("StatFS", err)
}

// A deadline that passed while ctx.Err() is still nil ends a door call: no FUSE answer.
func TestHybridEngineMetaPastDeadlineIsNotATransportFailure(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	f.cl.hClient.attrHook = func(time.Duration) (wire.Attr, error) { return wire.Attr{}, context.DeadlineExceeded }
	ctx := lateCtx{context.Background()}
	if a, err := f.h.Stat(ctx, f.fileRef()); !errors.Is(err, context.DeadlineExceeded) || a.Size != 0 {
		t.Fatalf("Stat = %+v, %v", a, err)
	}
	f.cl.setErr(context.DeadlineExceeded)
	for op, err := range f.runAll(ctx) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s = %v, want the deadline, not the FUSE's answer", op, err)
		}
	}
}

func TestHybridEngineMetaLookupDotNeedsADirectory(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	ctx := context.Background()
	// over the door: a regular file, then a symlink
	for _, typ := range []uint8{1, 3} {
		f.cl.attr.Type = typ
		if a, err := f.h.Lookup(ctx, f.fileRef(), "."); !errors.Is(err, syscall.ENOTDIR) || a.Ino != 0 {
			t.Errorf("door type %d: Lookup . = %+v, %v", typ, a, err)
		}
	}
	// on the FUSE (door off)
	g := newMFixture(t)
	for _, ref := range []NodeRef{g.fileRef(), {Ino: g.link, RelPath: "ln"}, {RelPath: "f.txt"}} {
		if a, err := g.h.Lookup(ctx, ref, "."); !errors.Is(err, syscall.ENOTDIR) || a.Ino != 0 {
			t.Errorf("FUSE %+v: Lookup . = %+v, %v", ref, a, err)
		}
	}
}

func TestHybridEngineMetaReadDirPlainListingHasNoAttrs(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	f.cl.reply.Entries[1].Attr.Inode = 0 // the helper left it out
	dir := NodeRef{Ino: f.dir, RelPath: "sub"}
	p, err := f.h.ReadDir(context.Background(), dir, false, 0, 0, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range p.Entries {
		if e.Attr != nil {
			t.Errorf("plus=false entry %q has Attr", e.Name)
		}
	}
	if !p.Entries[1].Mode.IsDir() {
		t.Errorf("plain entry mode = %v, want the type from the wire type", p.Entries[1].Mode)
	}
	p, err = f.h.ReadDir(context.Background(), dir, true, 0, 0, 0, "")
	if err != nil || p.Entries[1].Attr == nil || p.Entries[1].Attr.Ino != 8 {
		t.Fatalf("plus entry = %+v, %v", p.Entries[1], err)
	}
}

// Caps reads the door once, so a door that goes down mid-call cannot give a mixed answer.
func TestHybridEngineMetaCapsSamplesTheClientOnce(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true), WithControlOverDoor(true))
	cd := &countDoor{hDoor: f.h.door.(*hDoor)}
	f.h.door = cd
	if c := f.h.Caps(); !c.SupportsMetaRPC || !c.SupportsControlRPC || !c.SupportsDirectPrefetch {
		t.Fatalf("caps = %+v", c)
	}
	if n := cd.clients.Load(); n != 1 {
		t.Fatalf("Caps asked the door for its client %d times, want 1", n)
	}
}

type countDoor struct {
	*hDoor
	clients atomic.Int32
}

func (d *countDoor) Client() hybridClient { d.clients.Add(1); return d.hDoor.Client() }

// metaEnd reads the caller's ctx, not the error: a door timeout under a live ctx
// is a failed door (the FUSE answers); a passed deadline ends the call whatever
// error the door gave.
func TestHybridEngineMetaEndReadsTheCallersCtx(t *testing.T) {
	f := newMFixture(t, WithMetaOverDoor(true))
	f.cl.setErr(context.DeadlineExceeded) // the door's own internal timeout
	for op, err := range f.runAll(context.Background()) {
		if err != nil {
			t.Errorf("live ctx, door timeout: %s = %v, want the FUSE's answer", op, err)
		}
	}
	if a, err := f.h.Stat(context.Background(), f.fileRef()); err != nil || a.Size != 5 {
		t.Errorf("Stat = %+v, %v; want the FUSE file", a, err)
	}
	f.cl.setErr(io.EOF) // a transport error, but the caller's deadline has passed
	late := lateCtx{context.Background()}
	for op, err := range f.runAll(late) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("late ctx, io.EOF: %s = %v, want DeadlineExceeded", op, err)
		}
	}
	if err := metaEnd(late, io.EOF); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("metaEnd(late, io.EOF) = %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := metaEnd(cctx, io.EOF); !errors.Is(err, context.Canceled) {
		t.Errorf("metaEnd(cancelled, io.EOF) = %v", err)
	}
	if err := metaEnd(context.Background(), io.EOF); err != nil {
		t.Errorf("metaEnd(live, io.EOF) = %v, want nil (fall back)", err)
	}
}
