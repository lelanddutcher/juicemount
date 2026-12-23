package nfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// ---- FUSEEngine -------------------------------------------------------------

type wfFixture struct {
	e    *FUSEEngine
	root string
	ctx  context.Context
}

func newWFFixture(t *testing.T) *wfFixture {
	t.Helper()
	root := t.TempDir()
	e := NewFUSEEngine(root)
	t.Cleanup(func() { _ = e.Close() })
	return &wfFixture{e: e, root: root, ctx: context.Background()}
}

func (f *wfFixture) read(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(f.root, rel))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func wantErr(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s = %v, want %v", what, err, want)
	}
}

func TestFUSEEngineWriteOps(t *testing.T) {
	f := newWFFixture(t)
	root := NodeRef{}
	d, err := f.e.Mkdir(f.ctx, root, "d", 0o755)
	if err != nil || !d.Mode.IsDir() || d.Ino == 0 {
		t.Fatalf("Mkdir = %+v, %v", d, err)
	}
	dref := NodeRef{Ino: d.Ino, RelPath: "d"}
	h, a, err := f.e.Create(f.ctx, dref, "f", 0o644, wire.CreateFlagExcl)
	if err != nil || h.Ino() != a.Ino || h.Epoch() != 0 {
		t.Fatalf("Create = %v, %+v, %v", h, a, err)
	}
	if n, err := h.WriteAt(f.ctx, []byte("hello world"), 0); n != 11 || err != nil {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("J"), 6); err != nil {
		t.Fatal(err)
	}
	if err := h.Sync(f.ctx, true); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if st, err := h.Stat(f.ctx); err != nil || st.Size != 11 || st.Ino != a.Ino || st.Uid != uint32(os.Getuid()) {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := f.read(t, "d/f"); got != "hello Jorld" {
		t.Fatalf("file = %q", got)
	}
	_, _, err = f.e.Create(f.ctx, dref, "f", 0o644, wire.CreateFlagExcl)
	wantErr(t, "Create O_EXCL on an existing file", err, syscall.EEXIST)

	fref := NodeRef{Ino: a.Ino, RelPath: "d/f"}
	h, a2, err := f.e.OpenWrite(f.ctx, fref, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	if err != nil || a2.Size != 0 {
		t.Fatalf("OpenWrite trunc = %+v, %v", a2, err)
	}
	_, _ = h.WriteAt(f.ctx, []byte("abc"), 0)
	if err := h.Close(); err != nil || f.read(t, "d/f") != "abc" {
		t.Fatalf("after OpenWrite: %q, %v", f.read(t, "d/f"), err)
	}
	h, _, err = f.e.Create(f.ctx, dref, "f", 0o644, wire.CreateFlagTrunc)
	if err != nil || f.read(t, "d/f") != "" {
		t.Fatalf("Create trunc: %v", err)
	}
	_ = h.Close()

	mt := time.Unix(1_600_000_000, 123_000_000)
	st, err := f.e.SetAttr(f.ctx, fref, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize | wire.SetAttrMtime | wire.SetAttrAtime, Mode: 0o600, Size: 100, Mtime: mt, Atime: mt.Add(time.Hour)})
	if err != nil || st.Mode.Perm() != 0o600 || st.Size != 100 || !st.Mtime.Equal(mt) || !st.Atime.Equal(mt.Add(time.Hour)) {
		t.Fatalf("SetAttr = %+v, %v", st, err)
	}
	before := time.Now().Add(-time.Minute)
	st, err = f.e.SetAttr(f.ctx, fref, EngineSetAttr{Set: wire.SetAttrMtimeNow})
	if err != nil || st.Mtime.Before(before) || !st.Atime.Equal(mt.Add(time.Hour)) {
		t.Fatalf("SetAttr mtime now = %+v, %v (atime must stay)", st, err)
	}
	if _, err = f.e.SetAttr(f.ctx, fref, EngineSetAttr{Set: wire.SetAttrUid, Uid: uint32(os.Getuid())}); err != nil {
		t.Fatalf("SetAttr uid: %v", err)
	}

	ln, err := f.e.Symlink(f.ctx, dref, "ln", "f")
	if err != nil || ln.Mode&fs.ModeSymlink == 0 {
		t.Fatalf("Symlink = %+v, %v", ln, err)
	}
	if _, err := f.e.SetAttr(f.ctx, NodeRef{Ino: ln.Ino, RelPath: "d/ln"}, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o777}); !errors.Is(err, syscall.ENOTSUP) {
		t.Errorf("chmod of a symlink = %v, want ENOTSUP (never follows it)", err)
	}
	if _, err := f.e.SetAttr(f.ctx, NodeRef{Ino: ln.Ino, RelPath: "d/ln"}, EngineSetAttr{Set: wire.SetAttrSize, Size: 1}); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("truncate of a symlink = %v, want EINVAL", err)
	}
	if got := f.read(t, "d/f"); len(got) != 100 {
		t.Errorf("the symlink target changed: %d bytes", len(got))
	}
	hl, err := f.e.Link(f.ctx, fref, dref, "hl")
	if err != nil || hl.Ino != a.Ino || hl.Nlink != 2 {
		t.Fatalf("Link = %+v, %v", hl, err)
	}
	_, err = f.e.Link(f.ctx, dref, dref, "dl")
	wantErr(t, "Link of a directory", err, syscall.EPERM)
	if err := f.e.Rename(f.ctx, dref, "hl", root, "moved", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "moved")); err != nil {
		t.Fatal(err)
	}
	wantErr(t, "Rename with NOREPLACE", f.e.Rename(f.ctx, root, "moved", dref, "x", wire.RenameFlagNoReplace), syscall.ENOTSUP)
	wantErr(t, "Rmdir of a full dir", f.e.Rmdir(f.ctx, root, "d"), syscall.ENOTEMPTY)
	wantErr(t, "Unlink of a dir", f.e.Unlink(f.ctx, root, "d"), syscall.EISDIR)
	for _, name := range []string{"f", "ln"} {
		if err := f.e.Unlink(f.ctx, dref, name); err != nil {
			t.Fatalf("Unlink %s: %v", name, err)
		}
	}
	if err := f.e.Unlink(f.ctx, root, "moved"); err != nil {
		t.Fatal(err)
	}
	if err := f.e.Rmdir(f.ctx, root, "d"); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}
	wantErr(t, "Unlink of a missing name", f.e.Unlink(f.ctx, root, "d"), syscall.ENOENT)
}

func TestFUSEEngineWriteValidatesBeforeAnySyscall(t *testing.T) {
	f := newWFFixture(t)
	root := NodeRef{}
	for _, name := range []string{"", ".", "..", "a/b", "a\x00b"} {
		for op, err := range map[string]error{
			"Mkdir":   func() error { _, err := f.e.Mkdir(f.ctx, root, name, 0o755); return err }(),
			"Unlink":  f.e.Unlink(f.ctx, root, name),
			"Rmdir":   f.e.Rmdir(f.ctx, root, name),
			"Rename":  f.e.Rename(f.ctx, root, name, root, "ok", 0),
			"Rename2": f.e.Rename(f.ctx, root, "ok", root, name, 0),
			"Symlink": func() error { _, err := f.e.Symlink(f.ctx, root, name, "t"); return err }(),
			"Link":    func() error { _, err := f.e.Link(f.ctx, root, root, name); return err }(),
			"Create":  func() error { _, _, err := f.e.Create(f.ctx, root, name, 0o644, 0); return err }(),
		} {
			wantErr(t, fmt.Sprintf("%s(%q)", op, name), err, syscall.EINVAL)
		}
	}
	_, err := f.e.Symlink(f.ctx, root, "l", "")
	wantErr(t, "Symlink with an empty target", err, syscall.EINVAL)
	_, err = f.e.Symlink(f.ctx, root, "l", "a\x00b")
	wantErr(t, "Symlink with a NUL target", err, syscall.EINVAL)
	wantErr(t, "Rename unknown flag", f.e.Rename(f.ctx, root, "a", root, "b", 1<<7), syscall.EINVAL)
	wantErr(t, "Rename NOREPLACE|EXCHANGE", f.e.Rename(f.ctx, root, "a", root, "b", wire.RenameFlagNoReplace|wire.RenameFlagExchange), syscall.EINVAL)
	_, _, err = f.e.Create(f.ctx, root, "c", 0o644, 1<<5)
	wantErr(t, "Create unknown flag", err, syscall.EINVAL)
	_, _, err = f.e.OpenWrite(f.ctx, root, 1<<5)
	wantErr(t, "OpenWrite unknown flag", err, syscall.EINVAL)
	_, err = f.e.SetAttr(f.ctx, root, EngineSetAttr{Set: 1 << 9})
	wantErr(t, "SetAttr unknown bit", err, syscall.EINVAL)
	_, err = f.e.SetAttr(f.ctx, root, EngineSetAttr{Set: wire.SetAttrSize, Size: 1 << 63})
	wantErr(t, "SetAttr huge size", err, syscall.EFBIG)
	synth := NodeRef{Ino: 1 << 63}
	_, err = f.e.Mkdir(f.ctx, synth, "x", 0o755)
	wantErr(t, "Mkdir under a synthetic inode", err, syscall.EINVAL)
	wantErr(t, "Rename to a synthetic parent", f.e.Rename(f.ctx, root, "a", synth, "b", 0), syscall.EINVAL)
	if ents, _ := os.ReadDir(f.root); len(ents) != 0 {
		t.Fatalf("a refused call touched the mount: %v", ents)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	_, err = f.e.Mkdir(ctx, root, "x", 0o755)
	wantErr(t, "Mkdir on an ended ctx", err, context.Canceled)
	_ = f.e.Close()
	_, err = f.e.Mkdir(f.ctx, root, "x", 0o755)
	wantErr(t, "Mkdir after Close", err, os.ErrClosed)
	_, _, err = f.e.Create(f.ctx, root, "x", 0o644, 0)
	wantErr(t, "Create after Close", err, os.ErrClosed)
	_, err = f.e.SetAttr(f.ctx, root, EngineSetAttr{})
	wantErr(t, "SetAttr after Close", err, os.ErrClosed)
}

// A symlink named as a parent is no directory, whether or not its inode is known.
func TestFUSEEngineWriteRefusesSymlinkParents(t *testing.T) {
	f := newWFFixture(t)
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(f.root, "esc")); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Lstat(filepath.Join(f.root, "esc"), &st); err != nil {
		t.Fatal(err)
	}
	for _, ino := range []uint64{0, uint64(st.Ino)} { //nolint:unconvert
		p := NodeRef{Ino: ino, RelPath: "esc"}
		_, err := f.e.Mkdir(f.ctx, p, "x", 0o755)
		wantErr(t, "Mkdir", err, syscall.ENOTDIR)
		_, _, err = f.e.Create(f.ctx, p, "x", 0o644, 0)
		wantErr(t, "Create", err, syscall.ENOTDIR)
		_, err = f.e.Symlink(f.ctx, p, "x", "t")
		wantErr(t, "Symlink", err, syscall.ENOTDIR)
		wantErr(t, "Unlink", f.e.Unlink(f.ctx, p, "x"), syscall.ENOTDIR)
		wantErr(t, "Rename src", f.e.Rename(f.ctx, p, "a", NodeRef{}, "b", 0), syscall.ENOTDIR)
		wantErr(t, "Rename dst", f.e.Rename(f.ctx, NodeRef{}, "a", p, "b", 0), syscall.ENOTDIR)
	}
	if ents, _ := os.ReadDir(outside); len(ents) != 0 {
		t.Fatalf("a mutation escaped through the symlink: %v", ents)
	}
	_, _, err := f.e.OpenWrite(f.ctx, NodeRef{RelPath: "../x"}, 0)
	wantErr(t, "OpenWrite outside the mount", err, syscall.EINVAL)
}

// O_TRUNC never reaches a symlink's target or a node that replaced ref.
func TestFUSEEngineWriteOpenTruncIsSafe(t *testing.T) {
	f := newWFFixture(t)
	ino := writeEngineFile(t, f.root, "victim", []byte("keep me"))
	if err := os.Symlink("victim", filepath.Join(f.root, "ln")); err != nil {
		t.Fatal(err)
	}
	_, _, err := f.e.OpenWrite(f.ctx, NodeRef{RelPath: "ln"}, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	if err == nil {
		t.Fatal("OpenWrite through a symlink succeeded")
	}
	_, _, err = f.e.OpenWrite(f.ctx, NodeRef{Ino: ino + 1000, RelPath: "victim"}, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	wantErr(t, "OpenWrite of a replaced inode", err, syscall.ESTALE)
	_, _, err = f.e.OpenWrite(f.ctx, NodeRef{RelPath: ""}, wire.OpenFlagWrite)
	wantErr(t, "OpenWrite of a directory", err, syscall.EISDIR)
	if got := f.read(t, "victim"); got != "keep me" {
		t.Fatalf("victim = %q: a refused OpenWrite truncated it", got)
	}
	// the opened inode is checked before the truncate: a path swapped after the lstat
	pre, full, err := f.e.statRef(f.ctx, NodeRef{RelPath: "victim"})
	if err != nil {
		t.Fatal(err)
	}
	other := writeEngineFile(t, f.root, "other", []byte("not ref"))
	if err := os.Rename(filepath.Join(f.root, "other"), full); err != nil {
		t.Fatal(err)
	}
	if _, _, err = f.e.openWrite(f.ctx, full, os.O_RDWR, 0, &pre, true); !errors.Is(err, syscall.ESTALE) || other == pre.Ino {
		t.Fatalf("openWrite of a swapped path = %v", err)
	}
	if got := f.read(t, "victim"); got != "not ref" {
		t.Fatalf("the swapped-in file = %q: truncated before the inode check", got)
	}
}

func TestFUSEEngineWriteIdentityGate(t *testing.T) {
	f := newWFFixture(t)
	writeEngineFile(t, f.root, "f", []byte("x"))
	pin.SetFUSEIdentityPath(f.root) // a plain folder is no mount
	t.Cleanup(func() { pin.SetFUSEIdentityPath("") })
	root := NodeRef{}
	gate := func(op string, err error) {
		t.Helper()
		wantErr(t, op, err, pin.ErrFUSEIdentityGate)
	}
	_, err := f.e.Mkdir(f.ctx, root, "d", 0o755)
	gate("Mkdir", err)
	_, _, err = f.e.Create(f.ctx, root, "n", 0o644, 0)
	gate("Create", err)
	_, _, err = f.e.OpenWrite(f.ctx, NodeRef{RelPath: "f"}, 0)
	gate("OpenWrite", err)
	_, err = f.e.SetAttr(f.ctx, NodeRef{RelPath: "f"}, EngineSetAttr{Set: wire.SetAttrSize, Size: 0})
	gate("SetAttr", err)
	gate("Unlink", f.e.Unlink(f.ctx, root, "f"))
	gate("Rename", f.e.Rename(f.ctx, root, "f", root, "g", 0))
	if got := f.read(t, "f"); got != "x" {
		t.Fatalf("f = %q", got)
	}
	for _, n := range []string{"d", "n", "g"} {
		if _, err := os.Lstat(filepath.Join(f.root, n)); err == nil {
			t.Errorf("%s was created behind the gate", n)
		}
	}
}

func TestFUSEEngineWriteHandleBounds(t *testing.T) {
	f := newWFFixture(t)
	h, _, err := f.e.Create(f.ctx, NodeRef{}, "f", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("x"), -1); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("negative offset = %v", err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("xy"), 1<<63-2); !errors.Is(err, syscall.EFBIG) {
		t.Errorf("offset past the space = %v", err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	if _, err := h.WriteAt(ctx, []byte("x"), 0); !errors.Is(err, context.Canceled) {
		t.Errorf("WriteAt on an ended ctx = %v", err)
	}
	if err := h.Sync(ctx, false); !errors.Is(err, context.Canceled) {
		t.Errorf("Sync on an ended ctx = %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.(*fuseWriteHandle).f.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Errorf("descriptor after Close = %v", err)
	}
}

// ---- HybridEngine over a fake door -----------------------------------------

const wDoorIno = 900 // every door answer names this inode, so it differs from FUSE's

// wClient is hClient with the step-5 ops: each is recorded and answered from err.
type wClient struct {
	*hClient
	mu      sync.Mutex
	writes  bool
	err     error // every write op fails with it, after being recorded
	calls   []string
	chunks  []int    // size of each Write
	offsets []uint64 // offset of each Write
	failAt  int      // Write number (1-based) that fails with err; 0: err applies to all
	bulk    []hControlCall
	nWrites int
	lastSet wire.SetAttrRequest
	over    bool          // Write confirms one byte more than it was sent
	relDL   time.Duration // time left on the ctx of the last Release
}

func (c *wClient) SupportsWrites() bool { return c.writes }
func (c *wClient) note(op string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, op)
	return c.err
}
func (c *wClient) opCalls() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}
func (c *wClient) setErr(err error) { c.mu.Lock(); c.err = err; c.mu.Unlock() }

func wAttr(typ uint8) wire.Attr {
	return wire.Attr{Inode: wDoorIno, Type: typ, Mode: 0o640, Size: 4242, Nlink: 1}
}

func (c *wClient) Mkdir(context.Context, uint64, string, uint16, uint16) (wire.Attr, error) {
	return wAttr(2), c.note("mkdir")
}
func (c *wClient) Unlink(context.Context, uint64, string) error { return c.note("unlink") }
func (c *wClient) Rmdir(context.Context, uint64, string) error  { return c.note("rmdir") }
func (c *wClient) Rename(_ context.Context, _ uint64, _ string, _ uint64, _ string, fl uint32) error {
	return c.note(fmt.Sprintf("rename/%d", fl))
}
func (c *wClient) SetAttr(_ context.Context, r wire.SetAttrRequest) (wire.Attr, error) {
	c.mu.Lock()
	c.lastSet = r
	c.mu.Unlock()
	return wAttr(1), c.note("setattr")
}
func (c *wClient) Release(ctx context.Context, ino, fh uint64) error {
	if d, ok := ctx.Deadline(); ok {
		c.mu.Lock()
		c.relDL = time.Until(d)
		c.mu.Unlock()
	}
	return c.hClient.Release(ctx, ino, fh)
}
func (c *wClient) Symlink(context.Context, uint64, string, string) (wire.Attr, error) {
	return wAttr(3), c.note("symlink")
}
func (c *wClient) Link(context.Context, uint64, uint64, string) (wire.Attr, error) {
	return wAttr(1), c.note("link")
}
func (c *wClient) Create(context.Context, uint64, string, uint16, uint16, uint32) (uint64, wire.Attr, error) {
	return 77, wAttr(1), c.note("create")
}
func (c *wClient) OpenWrite(context.Context, uint64, uint32) (uint64, wire.Attr, error) {
	return 78, wAttr(1), c.note("openwrite")
}
func (c *wClient) Write(_ context.Context, _, off uint64, data []byte) (uint32, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nWrites++
	c.calls = append(c.calls, "write")
	c.chunks, c.offsets = append(c.chunks, len(data)), append(c.offsets, off)
	if c.err != nil && (c.failAt == 0 || c.failAt == c.nWrites) {
		return 0, c.err
	}
	if c.over {
		return uint32(len(data)) + 1, nil
	}
	return uint32(len(data)), nil
}
func (c *wClient) Fsync(context.Context, uint64, uint64, bool) error { return c.note("fsync") }
func (c *wClient) ControlBulk(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
	c.mu.Lock()
	c.bulk = append(c.bulk, hControlCall{cmd: cmd, payload: payload})
	err := c.err
	c.mu.Unlock()
	return []byte{0}, err
}
func (c *wClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	_ = c.note("control")
	return c.hClient.Control(ctx, cmd, p)
}

type wFixture struct {
	e    *HybridEngine
	fuse *FUSEEngine
	cl   *wClient
	root string
	ctx  context.Context
	dir  NodeRef // a real directory, known to the door
	file NodeRef // a real file in it
}

func newWFixture(t *testing.T, opts ...HybridEngineOption) *wFixture {
	t.Helper()
	root := t.TempDir()
	dino := writeEngineFile(t, root, "d/f", []byte("fuse bytes"))
	var st syscall.Stat_t
	if err := syscall.Stat(filepath.Join(root, "d"), &st); err != nil {
		t.Fatal(err)
	}
	cl := &wClient{hClient: &hClient{attr: wire.Attr{Inode: wDoorIno, Type: 1, Size: 1}}, writes: true}
	d := &hDoor{}
	d.setClient(cl)
	f := &wFixture{fuse: NewFUSEEngine(root), cl: cl, root: root, ctx: context.Background(),
		dir:  NodeRef{Ino: uint64(st.Ino), RelPath: "d"}, //nolint:unconvert
		file: NodeRef{Ino: dino, RelPath: "d/f"}}
	f.e = newHybridEngine(f.fuse, d, opts...)
	t.Cleanup(func() { _ = f.e.Close() })
	return f
}

// runAll runs the nine WriteEngine ops on refs; each op's error, by name.
func (f *wFixture) runAll(ctx context.Context, dir, file NodeRef) map[string]error {
	out := map[string]error{}
	_, out["Mkdir"] = f.e.Mkdir(ctx, dir, "m", 0o755)
	out["Unlink"] = f.e.Unlink(ctx, dir, "gone")
	out["Rmdir"] = f.e.Rmdir(ctx, dir, "gonedir")
	out["Rename"] = f.e.Rename(ctx, dir, "f", dir, "f2", 0)
	_, out["SetAttr"] = f.e.SetAttr(ctx, file, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o600})
	_, out["Symlink"] = f.e.Symlink(ctx, dir, "sl", "f")
	_, out["Link"] = f.e.Link(ctx, file, dir, "hl")
	_, _, out["Create"] = f.e.Create(ctx, dir, "c", 0o644, 0)
	_, _, out["OpenWrite"] = f.e.OpenWrite(ctx, file, wire.OpenFlagWrite)
	return out
}

func TestHybridEngineWriteCapsTrackTheOptionAndThePeer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opts   []HybridEngineOption
		writes bool
		want   bool
	}{
		{"on and supported", []HybridEngineOption{WithWritesOverDoor(true)}, true, true},
		{"on, peer without writes", []HybridEngineOption{WithWritesOverDoor(true)}, false, false},
		{"off", []HybridEngineOption{WithWritesOverDoor(false)}, true, false},
		{"default", nil, true, false},
	} {
		f := newWFixture(t, tc.opts...)
		f.cl.writes = tc.writes
		if got := f.e.Caps().SupportsWriteRPC; got != tc.want {
			t.Errorf("%s: SupportsWriteRPC = %v", tc.name, got)
		}
	}
	f := newWFixture(t, WithWritesOverDoor(true))
	cd := &countDoor{hDoor: &hDoor{}}
	cd.setClient(f.cl)
	e := newHybridEngine(f.fuse, cd, WithWritesOverDoor(true), WithMetaOverDoor(true), WithControlOverDoor(true))
	if !e.Caps().SupportsWriteRPC {
		t.Fatal("no write RPC")
	}
	if n := cd.clients.Load(); n != 1 {
		t.Fatalf("Caps asked the door for its client %d times, want 1", n)
	}
	e2 := newHybridEngine(f.fuse, &hDoor{}, WithWritesOverDoor(true)) // no client: the door is down
	if e2.Caps().SupportsWriteRPC || !e2.Caps().UsesFUSE {
		t.Fatalf("door down: %+v", e2.Caps())
	}
}

func TestHybridEngineWriteOffStaysOnFUSE(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(false))
	if _, err := f.e.Mkdir(f.ctx, f.dir, "m", 0o755); err != nil {
		t.Fatal(err)
	}
	h, a, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
	if err != nil || a.Ino == wDoorIno {
		t.Fatalf("Create = %+v, %v", a, err)
	}
	if h.Epoch() != f.e.epoch.Load() {
		t.Fatalf("FUSE handle epoch %d, engine epoch %d", h.Epoch(), f.e.epoch.Load())
	}
	_, _ = h.WriteAt(f.ctx, []byte("zz"), 0)
	_ = h.Close()
	if got, _ := os.ReadFile(filepath.Join(f.root, "d/c")); string(got) != "zz" {
		t.Fatalf("file = %q", got)
	}
	if calls := f.cl.opCalls(); len(calls) != 0 {
		t.Fatalf("the door was used: %v", calls)
	}
	// control 1104 stays on FUSE too (no .control here, so it fails, but never at the door)
	_, _ = f.e.Control(f.ctx, ControlMeta, append(controlHeader(jfsMsgCreateFiles, 1), 0), 8, func([]byte) int { return 1 })
	f.cl.mu.Lock()
	n := len(f.cl.bulk)
	f.cl.mu.Unlock()
	if n != 0 {
		t.Fatalf("ControlBulk used with writes off")
	}
}

func TestHybridEngineWriteRoutesOverTheDoor(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	for op, err := range f.runAll(f.ctx, f.dir, f.file) {
		if err != nil {
			t.Errorf("%s = %v", op, err)
		}
	}
	want := []string{"mkdir", "unlink", "rmdir", "rename/0", "setattr", "symlink", "link", "create", "openwrite"}
	if got := f.cl.opCalls(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("door calls %v, want %v", got, want)
	}
	for _, n := range []string{"m", "sl", "hl", "c", "f2"} {
		if _, err := os.Lstat(filepath.Join(f.root, "d", n)); err == nil {
			t.Errorf("%s reached the FUSE mount", n)
		}
	}
	h, a, err := f.e.Create(f.ctx, f.dir, "c", 0o644, wire.CreateFlagExcl)
	if err != nil || a.Ino != wDoorIno || a.Size != 4242 || h.Ino() != wDoorIno || h.Epoch() != f.e.epoch.Load() {
		t.Fatalf("Create = %v %+v, %v", h, a, err)
	}
	if _, ok := h.(*doorWriteHandle); !ok {
		t.Fatalf("handle %T", h)
	}
	if err := h.Sync(f.ctx, true); err != nil {
		t.Fatal(err)
	}
	if st, err := h.Stat(f.ctx); err != nil || st.Size != 1 {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if f.cl.hClient.releases != 1 {
		t.Fatalf("releases = %d", f.cl.hClient.releases)
	}
}

func TestHybridEngineWriteUnknownInodeAndENOSYSFallBackToFUSE(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	// an unknown inode (0) never goes to the door
	if _, err := f.e.Mkdir(f.ctx, NodeRef{RelPath: "d"}, "m", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.e.Rename(f.ctx, f.dir, "m", NodeRef{RelPath: "d"}, "m2", 0); err != nil { // one of two refs unknown
		t.Fatal(err)
	}
	if calls := f.cl.opCalls(); len(calls) != 0 {
		t.Fatalf("door calls with an unknown inode: %v", calls)
	}
	if _, err := os.Stat(filepath.Join(f.root, "d/m2")); err != nil {
		t.Fatal(err)
	}
	// ENOSYS: the peer refused unrun, so FUSE runs it once
	f.cl.setErr(syscall.ENOSYS)
	h, a, err := f.e.Create(f.ctx, f.dir, "viaFUSE", 0o644, 0)
	if err != nil || a.Ino == wDoorIno {
		t.Fatalf("Create after ENOSYS = %+v, %v", a, err)
	}
	_ = h.Close()
	if _, err := f.e.Symlink(f.ctx, f.dir, "sl", "f"); err != nil {
		t.Fatalf("Symlink after ENOSYS: %v", err)
	}
	if got := f.cl.opCalls(); fmt.Sprint(got) != "[create symlink]" {
		t.Fatalf("door calls %v: each op is tried once", got)
	}
	for _, n := range []string{"viaFUSE", "sl"} {
		if _, err := os.Lstat(filepath.Join(f.root, "d", n)); err != nil {
			t.Errorf("%s: %v", n, err)
		}
	}
	// an ended ctx beats ENOSYS: nothing runs
	ctx, cancel := context.WithCancel(f.ctx)
	cl2 := &cancelOnCall{wClient: f.cl, cancel: cancel}
	d := &hDoor{}
	d.setClient(cl2)
	e := newHybridEngine(f.fuse, d, WithWritesOverDoor(true))
	if _, err := e.Mkdir(ctx, f.dir, "late", 0o755); !errors.Is(err, context.Canceled) {
		t.Fatalf("Mkdir = %v", err)
	}
	if _, err := os.Lstat(filepath.Join(f.root, "d/late")); err == nil {
		t.Fatal("FUSE ran the op after the ctx ended")
	}
}

type cancelOnCall struct {
	*wClient
	cancel func()
}

func (c *cancelOnCall) Mkdir(ctx context.Context, p uint64, n string, m, u uint16) (wire.Attr, error) {
	c.cancel()
	return c.wClient.Mkdir(ctx, p, n, m, u)
}

// A mutation the door may have run is never run again on FUSE.
func TestHybridEngineWriteNeverReplaysAfterDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"EIO", syscall.EIO, syscall.EIO},
		{"EEXIST", syscall.EEXIST, syscall.EEXIST},
		{"bare EOF", io.EOF, io.ErrUnexpectedEOF},
		{"ECONNRESET", syscall.ECONNRESET, syscall.ECONNRESET},
		{"EPIPE", syscall.EPIPE, syscall.EPIPE},
		{"closed door", enginehost.ErrClosed, enginehost.ErrClosed},
		{"status error", &enginehost.StatusError{Op: wire.OpMkdir, Status: syscall.EACCES}, syscall.EACCES},
		{"door timeout", context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWFixture(t, WithWritesOverDoor(true))
			f.cl.setErr(tc.err)
			errs := f.runAll(f.ctx, f.dir, f.file)
			for op, err := range errs {
				if !errors.Is(err, tc.want) {
					t.Errorf("%s = %v, want %v", op, err, tc.want)
				}
				if tc.err == io.EOF && errors.Is(err, io.EOF) {
					t.Errorf("%s leaked a bare io.EOF", op)
				}
			}
			if got := len(f.cl.opCalls()); got != 9 {
				t.Fatalf("door calls = %d, want 9 (one each)", got)
			}
			for _, n := range []string{"m", "sl", "hl", "c", "f2"} {
				if _, err := os.Lstat(filepath.Join(f.root, "d", n)); err == nil {
					t.Errorf("%s: the mutation was replayed on FUSE", n)
				}
			}
			if _, err := os.Stat(filepath.Join(f.root, "d/f")); err != nil {
				t.Errorf("d/f: %v (the rename was replayed)", err)
			}
		})
	}
	// a passed deadline ends the call whatever the door said
	f := newWFixture(t, WithWritesOverDoor(true))
	f.cl.setErr(io.EOF)
	for op, err := range f.runAll(lateCtx{context.Background()}, f.dir, f.file) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("late ctx: %s = %v", op, err)
		}
	}
}

func TestHybridEngineWriteValidatesBeforeTheDoor(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	for _, name := range []string{"", ".", "..", "a/b", "a\x00"} {
		for op, err := range f.runNamed(name) {
			wantErr(t, fmt.Sprintf("%s(%q)", op, name), err, syscall.EINVAL)
		}
	}
	_, err := f.e.Symlink(f.ctx, f.dir, "l", "")
	wantErr(t, "empty target", err, syscall.EINVAL)
	wantErr(t, "rename flags", f.e.Rename(f.ctx, f.dir, "a", f.dir, "b", 1<<4), syscall.EINVAL)
	wantErr(t, "rename NOREPLACE|EXCHANGE", f.e.Rename(f.ctx, f.dir, "a", f.dir, "b", wire.RenameFlagNoReplace|wire.RenameFlagExchange), syscall.EINVAL)
	_, _, err = f.e.Create(f.ctx, f.dir, "c", 0, 1<<3)
	wantErr(t, "create flags", err, syscall.EINVAL)
	_, _, err = f.e.OpenWrite(f.ctx, f.file, 1<<3)
	wantErr(t, "open flags", err, syscall.EINVAL)
	_, err = f.e.SetAttr(f.ctx, f.file, EngineSetAttr{Set: 1 << 10})
	wantErr(t, "setattr bit", err, syscall.EINVAL)
	_, err = f.e.SetAttr(f.ctx, f.file, EngineSetAttr{Set: wire.SetAttrSize, Size: 1 << 63})
	wantErr(t, "setattr size", err, syscall.EFBIG)
	synth := NodeRef{Ino: 1 << 63}
	_, err = f.e.Mkdir(f.ctx, synth, "x", 0o755)
	wantErr(t, "synthetic parent", err, syscall.EINVAL)
	wantErr(t, "synthetic new parent", f.e.Rename(f.ctx, f.dir, "a", synth, "b", 0), syscall.EINVAL)
	if calls := f.cl.opCalls(); len(calls) != 0 {
		t.Fatalf("a bad argument reached the door: %v", calls)
	}
	_ = f.e.Close()
	_, err = f.e.Mkdir(f.ctx, f.dir, "x", 0o755)
	wantErr(t, "after Close", err, os.ErrClosed)
	_, _, err = f.e.OpenWrite(f.ctx, f.file, 0)
	wantErr(t, "OpenWrite after Close", err, os.ErrClosed)
}

func (f *wFixture) runNamed(name string) map[string]error {
	out := map[string]error{}
	_, out["Mkdir"] = f.e.Mkdir(f.ctx, f.dir, name, 0o755)
	out["Unlink"] = f.e.Unlink(f.ctx, f.dir, name)
	out["Rmdir"] = f.e.Rmdir(f.ctx, f.dir, name)
	out["Rename"] = f.e.Rename(f.ctx, f.dir, name, f.dir, "x", 0)
	out["Rename2"] = f.e.Rename(f.ctx, f.dir, "x", f.dir, name, 0)
	_, out["Symlink"] = f.e.Symlink(f.ctx, f.dir, name, "t")
	_, out["Link"] = f.e.Link(f.ctx, f.file, f.dir, name)
	_, _, out["Create"] = f.e.Create(f.ctx, f.dir, name, 0o644, 0)
	return out
}

func TestHybridEngineWriteHandleCloseReportsEveryError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release error
		want    error
	}{
		{"flush error", syscall.EIO, syscall.EIO},
		{"door gone", enginehost.ErrClosed, enginehost.ErrClosed},
		{"cut connection", io.EOF, io.ErrUnexpectedEOF},
		{"EPIPE", syscall.EPIPE, syscall.EPIPE},
		{"ECONNRESET", syscall.ECONNRESET, syscall.ECONNRESET},
		{"closed net", net.ErrClosed, net.ErrClosed},
	} {
		f := newWFixture(t, WithWritesOverDoor(true))
		f.cl.hClient.releaseErr = tc.release
		h, _, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Close(); !errors.Is(err, tc.want) || err == nil {
			t.Errorf("%s: Close = %v, want %v", tc.name, err, tc.want)
		}
		if err := h.Close(); err != nil {
			t.Errorf("%s: second Close = %v", tc.name, err)
		}
		if f.cl.hClient.releases != 1 {
			t.Errorf("%s: releases = %d", tc.name, f.cl.hClient.releases)
		}
		if _, err := h.WriteAt(f.ctx, []byte("x"), 0); !errors.Is(err, os.ErrClosed) {
			t.Errorf("%s: WriteAt after Close = %v", tc.name, err)
		}
	}
}

func TestHybridEngineDoorWriteAtChunksAndMapsErrors(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	h, _, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	p := make([]byte, 2*wire.MaxWriteChunk+10)
	if n, err := h.WriteAt(f.ctx, p, 5); n != len(p) || err != nil {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if fmt.Sprint(f.cl.chunks) != fmt.Sprint([]int{wire.MaxWriteChunk, wire.MaxWriteChunk, 10}) ||
		fmt.Sprint(f.cl.offsets) != fmt.Sprint([]uint64{5, 5 + wire.MaxWriteChunk, 5 + 2*wire.MaxWriteChunk}) {
		t.Fatalf("chunks %v at %v", f.cl.chunks, f.cl.offsets)
	}
	if n, err := h.WriteAt(f.ctx, nil, 0); n != 0 || err != nil {
		t.Fatalf("empty WriteAt = %d, %v", n, err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("x"), -1); !errors.Is(err, syscall.EINVAL) {
		t.Errorf("negative offset = %v", err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("xy"), 1<<63-2); !errors.Is(err, syscall.EFBIG) {
		t.Errorf("offset past the space = %v", err)
	}
	f.cl.mu.Lock()
	f.cl.err, f.cl.failAt, f.cl.nWrites = io.EOF, 2, 0 // the second chunk fails with a cut connection
	f.cl.mu.Unlock()
	n, err := h.WriteAt(f.ctx, p, 0)
	if n != wire.MaxWriteChunk || !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		t.Fatalf("WriteAt with a cut = %d, %v (want the confirmed chunk and ErrUnexpectedEOF)", n, err)
	}
	f.cl.setErr(syscall.ENOSPC)
	if err := h.Sync(f.ctx, false); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Sync = %v", err)
	}
	f.cl.setErr(io.EOF)
	if err := h.Sync(f.ctx, false); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("Sync with a cut = %v", err)
	}
	f.cl.hClient.attrErr = io.EOF
	if _, err := h.Stat(f.ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("Stat with a cut = %v", err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	if _, err := h.WriteAt(ctx, p, 0); !errors.Is(err, context.Canceled) {
		t.Errorf("WriteAt on an ended ctx = %v", err)
	}
}

func (f *wFixture) bulkCalls() []hControlCall {
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	return append([]hControlCall(nil), f.cl.bulk...)
}

// 1104 (create files, with file data) goes on the bulk lane; 1101-1103 on the control lane.
func TestHybridEngineBulkControlRouting(t *testing.T) {
	msg := func(cmd uint32, body []byte) []byte { return append(controlHeader(cmd, len(body)), body...) }
	small, big := []byte{1, 2, 3, 4}, make([]byte, 100<<10) // big: over the 64 KiB control limit, under the bulk one
	one := func([]byte) int { return 1 }
	f := newWFixture(t, WithWritesOverDoor(true), WithControlOverDoor(true))
	for cmd := uint32(jfsMsgReserveInodes); cmd <= jfsMsgCreateFiles; cmd++ {
		body := small
		if cmd == jfsMsgCreateFiles {
			body = big
		}
		if reply, err := f.e.Control(f.ctx, ControlMeta, msg(cmd, body), 8, one); err != nil || len(reply) != 1 {
			t.Fatalf("%d: %v, %v", cmd, reply, err)
		}
	}
	if b := f.bulkCalls(); len(b) != 1 || b[0].cmd != jfsMsgCreateFiles || len(b[0].payload) != len(big) {
		t.Fatalf("bulk calls: %+v, want only 1104", b)
	}
	ctl := f.cl.controlCalls()
	if len(ctl) != 3 || ctl[0].cmd != 1101 || ctl[1].cmd != 1102 || ctl[2].cmd != 1103 {
		t.Fatalf("control calls: %+v, want 1101-1103", ctl)
	}
	if _, err := f.e.Control(f.ctx, ControlMeta, msg(jfsMsgPinCache, []byte{0}), 8, one); err != nil || len(f.cl.controlCalls()) != 4 {
		t.Fatalf("1105 stays on Control: %v", err)
	}
	// an oversized 1101-1103 body sends no doomed frame: FUSE (no .control here) answers
	for _, cmd := range []uint32{jfsMsgReserveInodes, jfsMsgMkdirInode, jfsMsgReleaseInodes} {
		if _, err := f.e.Control(f.ctx, ControlMeta, msg(cmd, big), 8, one); err == nil {
			t.Errorf("%d: oversized body was answered by the door", cmd)
		}
	}
	// a body that does not match its length is not routed
	if _, err := f.e.Control(f.ctx, ControlMeta, append(controlHeader(jfsMsgCreateFiles, 5), 1), 8, one); err == nil {
		t.Fatal("a short body was answered")
	}
	if len(f.bulkCalls()) != 1 || len(f.cl.controlCalls()) != 4 {
		t.Fatalf("a malformed or oversized body went to the door")
	}
	// the same no-replay rule on both lanes
	for _, cmd := range []uint32{jfsMsgReserveInodes, jfsMsgCreateFiles} {
		for _, tc := range []struct{ err, want error }{
			{syscall.EIO, syscall.EIO}, {io.EOF, io.ErrUnexpectedEOF}, {syscall.ECONNRESET, syscall.ECONNRESET}, {syscall.EPERM, syscall.EPERM},
		} {
			f.cl.setErr(tc.err)
			f.cl.hClient.mu.Lock()
			f.cl.hClient.controlErr = tc.err
			f.cl.hClient.mu.Unlock()
			nb, nc := len(f.bulkCalls()), len(f.cl.controlCalls())
			_, err := f.e.Control(f.ctx, ControlMeta, msg(cmd, small), 8, one)
			if !errors.Is(err, tc.want) || len(f.bulkCalls())+len(f.cl.controlCalls()) != nb+nc+1 {
				t.Errorf("%d/%v: %v", cmd, tc.err, err)
			}
		}
		// ENOSYS: refused unrun, so FUSE (no .control in this folder) answers instead
		f.cl.setErr(syscall.ENOSYS)
		f.cl.hClient.mu.Lock()
		f.cl.hClient.controlErr = syscall.ENOSYS
		f.cl.hClient.mu.Unlock()
		nb, nc := len(f.bulkCalls()), len(f.cl.controlCalls())
		_, err := f.e.Control(f.ctx, ControlMeta, msg(cmd, small), 8, one)
		if len(f.bulkCalls())+len(f.cl.controlCalls()) != nb+nc+1 || errors.Is(err, syscall.ENOSYS) || err == nil {
			t.Errorf("%d ENOSYS: %v", cmd, err)
		}
	}
	// a peer without writes is never asked
	f.cl.setErr(nil)
	f.cl.writes = false
	nb, nc := len(f.bulkCalls()), len(f.cl.controlCalls())
	_, _ = f.e.Control(f.ctx, ControlMeta, msg(jfsMsgCreateFiles, small), 8, one)
	_, _ = f.e.Control(f.ctx, ControlMeta, msg(jfsMsgReserveInodes, small), 8, one)
	if len(f.bulkCalls()) != nb || len(f.cl.controlCalls()) != nc {
		t.Errorf("the door was asked on a peer without writes")
	}
}

// ---- round-1 review fixes ---------------------------------------------------

// Darwin's unlink(2) answers EPERM for a directory; the engine says EISDIR as Linux and NFS do.
func TestFUSEEngineUnlinkOfADirectoryIsEISDIR(t *testing.T) {
	f := newWFFixture(t)
	if err := os.Mkdir(filepath.Join(f.root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeEngineFile(t, f.root, "f", []byte("x"))
	orig := fuseUnlink
	t.Cleanup(func() { fuseUnlink = orig })
	fuseUnlink = func(string) error { return syscall.EPERM } // what Darwin answers
	wantErr(t, "Unlink of a dir on Darwin", f.e.Unlink(f.ctx, NodeRef{}, "d"), syscall.EISDIR)
	wantErr(t, "Unlink of a file refused with EPERM", f.e.Unlink(f.ctx, NodeRef{}, "f"), syscall.EPERM)
	fuseUnlink = orig
	wantErr(t, "Unlink of a dir", f.e.Unlink(f.ctx, NodeRef{}, "d"), syscall.EISDIR)
}

func (f *wfFixture) mode(t *testing.T, rel string) os.FileMode {
	t.Helper()
	fi, err := os.Lstat(filepath.Join(f.root, rel))
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode()
}

// The mode goes last, so the special bits survive the owner and size changes, and
// a mode that makes a file read-only does not stop the truncate.
func TestFUSEEngineSetAttrAppliesTheModeLast(t *testing.T) {
	f := newWFFixture(t)
	ino := writeEngineFile(t, f.root, "f", []byte("0123456789"))
	ref := NodeRef{Ino: ino, RelPath: "f"}
	set := func(r EngineSetAttr) EngineMetaAttr {
		t.Helper()
		a, err := f.e.SetAttr(f.ctx, ref, r)
		if err != nil {
			t.Fatalf("SetAttr %+v: %v", r, err)
		}
		return a
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o444, Size: 4}); a.Size != 4 || a.Mode.Perm() != 0o444 {
		t.Fatalf("Mode 0444 + Size 4 = %+v", a)
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o2755, Size: 2}); a.Size != 2 || a.Mode.Perm() != 0o755 || a.Mode&fs.ModeSetgid == 0 {
		t.Fatalf("Mode 02755 + Size 2 = %+v (setgid must survive the truncate)", a)
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrUid | wire.SetAttrGid, Mode: 0o2755, Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}); a.Mode&fs.ModeSetgid == 0 {
		t.Fatalf("Mode 02755 + Uid + Gid = %+v (setgid must survive the chown)", a)
	}
	if err := os.Chmod(filepath.Join(f.root, "f"), 0); err != nil { // not even readable: the mode opens it up
		t.Fatal(err)
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o644, Size: 1}); a.Size != 1 || a.Mode.Perm() != 0o644 {
		t.Fatalf("0000 -> Mode 0644 + Size 1 = %+v", a)
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o000}); a.Mode.Perm() != 0 { // chmod of an unreadable file
		t.Fatalf("Mode 0 = %+v", a)
	}
	if a := set(EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o600}); a.Mode.Perm() != 0o600 {
		t.Fatalf("Mode 0600 on an unreadable file = %+v", a)
	}
}

// A type that cannot take part of the request refuses all of it before anything changes.
func TestFUSEEngineSetAttrRefusesByTypeBeforeMutating(t *testing.T) {
	f := newWFFixture(t)
	if err := os.Mkdir(filepath.Join(f.root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	_ = syscall.Stat(filepath.Join(f.root, "d"), &st)
	_, err := f.e.SetAttr(f.ctx, NodeRef{Ino: uint64(st.Ino), RelPath: "d"}, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o700, Size: 1}) //nolint:unconvert
	wantErr(t, "Mode + Size on a dir", err, syscall.EISDIR)
	if m := f.mode(t, "d").Perm(); m != 0o755 {
		t.Fatalf("the dir's mode changed to %o before the refusal", m)
	}
	if err := os.Symlink("d", filepath.Join(f.root, "ln")); err != nil {
		t.Fatal(err)
	}
	_ = syscall.Lstat(filepath.Join(f.root, "ln"), &st)
	_, err = f.e.SetAttr(f.ctx, NodeRef{Ino: uint64(st.Ino), RelPath: "ln"}, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrMtime, Mode: 0o700, Mtime: time.Unix(5, 0)}) //nolint:unconvert
	wantErr(t, "Mode on a symlink", err, syscall.ENOTSUP)
	if fi, _ := os.Stat(filepath.Join(f.root, "d")); fi.ModTime().Unix() == 5 {
		t.Fatal("the symlink's target got the time")
	}
}

// The size and the mode go through a descriptor of the checked node: a symlink or
// another file swapped in after the check is never followed or changed.
func TestFUSEEngineSetAttrNeverFollowsASwappedPath(t *testing.T) {
	f := newWFFixture(t)
	writeEngineFile(t, f.root, "victim", []byte("keep me"))
	ino := writeEngineFile(t, f.root, "f", []byte("original"))
	pre, full, err := f.e.statRef(f.ctx, NodeRef{Ino: ino, RelPath: "f"})
	if err != nil {
		t.Fatal(err)
	}
	other := writeEngineFile(t, f.root, "impostor", []byte("impostor")) // another regular file, made before f is removed: no inode reuse
	if other == pre.Ino {
		t.Fatal("same inode")
	}
	if err := os.Remove(full); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("victim", full); err != nil {
		t.Fatal(err)
	}
	for _, r := range []EngineSetAttr{{Set: wire.SetAttrSize, Size: 0}, {Set: wire.SetAttrMode, Mode: 0o777}} {
		if err := applySetAttr(full, pre, r); err == nil {
			t.Fatalf("%+v through a swapped-in symlink succeeded", r)
		}
	}
	if err := os.Rename(filepath.Join(f.root, "impostor"), full); err != nil {
		t.Fatal(err)
	}
	for _, r := range []EngineSetAttr{{Set: wire.SetAttrSize, Size: 0}, {Set: wire.SetAttrMode, Mode: 0o777}} {
		if err := applySetAttr(full, pre, r); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("%+v on a swapped-in file = %v, want ESTALE", r, err)
		}
	}
	if got := f.read(t, "victim"); got != "keep me" || f.mode(t, "victim").Perm() != 0o644 {
		t.Fatalf("victim = %q mode %v", got, f.mode(t, "victim"))
	}
	if got := f.read(t, "f"); got != "impostor" || f.mode(t, "f").Perm() != 0o644 {
		t.Fatalf("impostor = %q mode %v", got, f.mode(t, "f"))
	}
}

// A node that cannot be opened for reading (mode 0) is changed only if it still is the node
// that was checked: a different 0000 file swapped in is refused, never chmodded.
func TestFUSEEngineSetAttrNeverChmodsASwappedUnreadableFile(t *testing.T) {
	f := newWFFixture(t)
	ino := writeEngineFile(t, f.root, "f", []byte("original"))
	if err := os.Chmod(filepath.Join(f.root, "f"), 0); err != nil {
		t.Fatal(err)
	}
	pre, full, err := f.e.statRef(f.ctx, NodeRef{Ino: ino, RelPath: "f"})
	if err != nil {
		t.Fatal(err)
	}
	other := writeEngineFile(t, f.root, "impostor", []byte("impostor")) // made first: no inode reuse
	if other == ino {
		t.Fatal("same inode")
	}
	if err := os.Chmod(filepath.Join(f.root, "impostor"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(f.root, "impostor"), full); err != nil {
		t.Fatal(err)
	}
	if err := chmodNoOpen(full, pre, 0o777); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("chmodNoOpen of a swapped-in file = %v, want ESTALE", err)
	}
	if err := applySetAttr(full, pre, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o777}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("applySetAttr on a swapped-in 0000 file = %v, want ESTALE", err)
	}
	if _, err := f.e.SetAttr(f.ctx, NodeRef{Ino: ino, RelPath: "f"}, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o777}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("SetAttr with the old inode = %v, want ESTALE", err)
	}
	if m := f.mode(t, "f").Perm(); m != 0 {
		t.Fatalf("the impostor was chmodded to %o", m)
	}
	// the node it names is changed
	pre, full, err = f.e.statRef(f.ctx, NodeRef{RelPath: "f"})
	if err != nil {
		t.Fatal(err)
	}
	if err := chmodNoOpen(full, pre, 0o640); err != nil || f.mode(t, "f").Perm() != 0o640 {
		t.Fatalf("chmodNoOpen = %v, mode %v", err, f.mode(t, "f"))
	}
}

// A Unix domain socket cannot be opened at all; its mode still changes.
func TestFUSEEngineSetAttrModeOfASocket(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "jmh-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	e := NewFUSEEngine(root)
	t.Cleanup(func() { _ = e.Close() })
	ln, err := net.Listen("unix", filepath.Join(root, "s"))
	if err != nil {
		t.Skipf("no unix socket: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	a, err := e.SetAttr(context.Background(), NodeRef{RelPath: "s"}, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o600})
	if err != nil || a.Mode.Perm() != 0o600 || a.Mode.Type() != fs.ModeSocket {
		t.Fatalf("SetAttr mode of a socket = %+v, %v", a, err)
	}
}

// Truncate needs write access only, and a refused truncate leaves the mode alone.
func TestFUSEEngineSetAttrSizeNeedsOnlyWriteAccess(t *testing.T) {
	f := newWFFixture(t)
	ino := writeEngineFile(t, f.root, "w", []byte("0123456789"))
	ref := NodeRef{Ino: ino, RelPath: "w"}
	if err := os.Chmod(filepath.Join(f.root, "w"), 0o200); err != nil {
		t.Fatal(err)
	}
	a, err := f.e.SetAttr(f.ctx, ref, EngineSetAttr{Set: wire.SetAttrSize, Size: 2})
	if err != nil || a.Size != 2 || a.Mode.Perm() != 0o200 {
		t.Fatalf("Size on a write-only file = %+v, %v", a, err)
	}
	if os.Geteuid() == 0 {
		t.Skip("root writes to a 0444 file")
	}
	if err := os.Chmod(filepath.Join(f.root, "w"), 0o444); err != nil {
		t.Fatal(err)
	}
	_, err = f.e.SetAttr(f.ctx, ref, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o400, Size: 0})
	wantErr(t, "Mode 0400 + Size on a 0444 file", err, syscall.EACCES)
	if m := f.mode(t, "w").Perm(); m != 0o444 {
		t.Fatalf("the refused call left mode %o, want 444", m)
	}
	if fi, _ := os.Stat(filepath.Join(f.root, "w")); fi.Size() != 2 {
		t.Fatalf("size = %d", fi.Size())
	}
	if a, err = f.e.SetAttr(f.ctx, ref, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize, Mode: 0o644, Size: 0}); err != nil || a.Size != 0 || a.Mode.Perm() != 0o644 {
		t.Fatalf("Mode 0644 + Size on a 0444 file = %+v, %v", a, err)
	}
}

// A symlink anywhere above the last component ends the call: the mount is not left.
func TestFUSEEngineWriteRefusesIntermediateSymlinks(t *testing.T) {
	f := newWFFixture(t)
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(outside, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	vino := writeEngineFile(t, outside, "sub/victim", []byte("keep me"))
	if err := os.Symlink(outside, filepath.Join(f.root, "esc")); err != nil {
		t.Fatal(err)
	}
	sub := NodeRef{RelPath: "esc/sub"}
	victim := NodeRef{Ino: vino, RelPath: "esc/sub/victim"}
	_, err := f.e.Mkdir(f.ctx, sub, "pwned", 0o755)
	wantErr(t, "Mkdir", err, syscall.ENOTDIR)
	_, _, err = f.e.Create(f.ctx, sub, "pwned", 0o644, 0)
	wantErr(t, "Create", err, syscall.ENOTDIR)
	_, err = f.e.Symlink(f.ctx, sub, "pwned", "t")
	wantErr(t, "Symlink", err, syscall.ENOTDIR)
	wantErr(t, "Unlink", f.e.Unlink(f.ctx, sub, "victim"), syscall.ENOTDIR)
	wantErr(t, "Rmdir", f.e.Rmdir(f.ctx, NodeRef{RelPath: "esc"}, "sub"), syscall.ENOTDIR)
	wantErr(t, "Rename", f.e.Rename(f.ctx, sub, "victim", NodeRef{}, "stolen", 0), syscall.ENOTDIR)
	_, err = f.e.Link(f.ctx, victim, NodeRef{}, "hl")
	wantErr(t, "Link source", err, syscall.ENOTDIR)
	_, err = f.e.SetAttr(f.ctx, victim, EngineSetAttr{Set: wire.SetAttrSize, Size: 0})
	wantErr(t, "SetAttr", err, syscall.ENOTDIR)
	_, _, err = f.e.OpenWrite(f.ctx, victim, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	wantErr(t, "OpenWrite", err, syscall.ENOTDIR)
	if ents, _ := os.ReadDir(filepath.Join(outside, "sub")); len(ents) != 1 {
		t.Fatalf("a mutation reached the outside folder: %v", ents)
	}
	if b, _ := os.ReadFile(filepath.Join(outside, "sub/victim")); string(b) != "keep me" {
		t.Fatalf("victim = %q", b)
	}
	if ents, _ := os.ReadDir(f.root); len(ents) != 1 {
		t.Fatalf("the mount was touched: %v", ents)
	}
}

func TestFUSEEngineCreateRefusesAFIFO(t *testing.T) {
	f := newWFFixture(t)
	if err := syscall.Mkfifo(filepath.Join(f.root, "fifo"), 0o644); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, _, err := f.e.Create(f.ctx, NodeRef{}, "fifo", 0o644, 0); done <- err }()
	select {
	case err := <-done:
		wantErr(t, "Create of a FIFO", err, syscall.EINVAL)
	case <-time.After(10 * time.Second):
		t.Fatal("Create of a FIFO hangs")
	}
}

// An open that wedges ends at the ctx or the timeout, and a descriptor that arrives later is closed.
func TestFUSEEngineOpenBoundedByCtxAndTimeout(t *testing.T) {
	f := newWFFixture(t)
	fifo := filepath.Join(f.root, "fifo")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "100")
	start := time.Now()
	if _, err := openBounded(f.ctx, fifo, os.O_RDONLY, 0); !errors.Is(err, errFUSETimeout) || time.Since(start) > 5*time.Second {
		t.Fatalf("wedged open = %v after %v", err, time.Since(start))
	}
	ctx, cancel := context.WithTimeout(f.ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := openBounded(ctx, fifo, os.O_RDONLY, 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ctx deadline = %v", err)
	}
	w, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0) // lets the late opens finish
	if err == nil {
		_ = w.Close()
	}
	cctx, ccancel := context.WithCancel(f.ctx)
	ccancel()
	if _, err := openBounded(cctx, fifo, os.O_RDONLY, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("ended ctx = %v", err)
	}
}

func TestFUSEEngineWriteHandleRefusesAfterCloseAndOnLateCtx(t *testing.T) {
	f := newWFFixture(t)
	h, _, err := f.e.Create(f.ctx, NodeRef{}, "f", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	late := lateCtx{f.ctx}
	if _, err := h.WriteAt(late, []byte("x"), 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WriteAt on a late ctx = %v", err)
	}
	if _, err := h.WriteAt(late, []byte("x"), -1); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WriteAt on a late ctx, bad offset = %v (the ctx comes first)", err)
	}
	if err := h.Sync(late, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Sync on a late ctx = %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("x"), 0); !errors.Is(err, os.ErrClosed) {
		t.Errorf("WriteAt after Close = %v", err)
	}
	if _, err := h.WriteAt(f.ctx, []byte("x"), -1); !errors.Is(err, os.ErrClosed) {
		t.Errorf("WriteAt after Close, bad offset = %v (closed comes first)", err)
	}
	if err := h.Sync(f.ctx, false); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Sync after Close = %v", err)
	}
	if _, err := h.Stat(f.ctx); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Stat after Close = %v", err)
	}
}

// Create keeps the setuid, setgid and sticky bits, as Mkdir does, without
// overwriting the mode of an already-existing file.
func TestFUSEEngineCreateKeepsSpecialModeBits(t *testing.T) {
	f := newWFFixture(t)
	h, a, err := f.e.Create(f.ctx, NodeRef{}, "f", 0o2755, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = h.Close()
	if a.Mode&fs.ModeSetgid == 0 || f.mode(t, "f")&fs.ModeSetgid == 0 {
		t.Fatalf("mode %v: setgid lost", a.Mode)
	}
	writeEngineFile(t, f.root, "existing", []byte("keep"))
	h2, a2, err := f.e.Create(f.ctx, NodeRef{}, "existing", 0o2755, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = h2.Close()
	if a2.Mode&fs.ModeSetgid != 0 || f.mode(t, "existing")&fs.ModeSetgid != 0 {
		t.Fatalf("existing file mode %v: Create overwrote special bits", a2.Mode)
	}
}

// A bad target never beats a closed engine or an ended ctx.
func TestWriteEngineSymlinkChecksTheEngineBeforeTheTarget(t *testing.T) {
	f := newWFFixture(t)
	h := newWFixture(t, WithWritesOverDoor(true))
	ended, cancel := context.WithCancel(f.ctx)
	cancel()
	for name, e := range map[string]WriteEngine{"fuse": f.e, "hybrid": h.e} {
		_, err := e.Symlink(ended, h.dir, "l", "")
		wantErr(t, name+": ended ctx, empty target", err, context.Canceled)
		_, err = e.Symlink(f.ctx, h.dir, "l", "")
		wantErr(t, name+": empty target", err, syscall.EINVAL)
		_ = e.(interface{ Close() error }).Close()
		_, err = e.Symlink(f.ctx, h.dir, "l", "")
		wantErr(t, name+": closed, empty target", err, os.ErrClosed)
	}
}

// A deadline that passed though ctx.Err() is nil dispatches nothing, anywhere.
func TestHybridEngineWriteLateCtxDispatchesNothing(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	late := lateCtx{context.Background()}
	for op, err := range f.runAll(late, f.dir, f.file) {
		wantErr(t, op, err, context.DeadlineExceeded)
	}
	h, _, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := len(f.cl.opCalls())
	if _, err := h.WriteAt(late, []byte("x"), -1); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WriteAt late, bad offset = %v (the ctx comes first)", err)
	}
	if err := h.Sync(late, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Sync late = %v", err)
	}
	if _, err := h.Stat(late); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stat late = %v", err)
	}
	if got := f.cl.opCalls(); len(got) != n {
		t.Fatalf("a late ctx reached the door: %v", got[n-1:])
	}
	_ = h.Close()
	if _, err := h.WriteAt(f.ctx, []byte("x"), -1); !errors.Is(err, os.ErrClosed) {
		t.Errorf("WriteAt after Close, bad offset = %v (closed comes first)", err)
	}
}

// The wire request names only what the caller asked: a masked mode, and "now" without a time.
func TestHybridEngineSetAttrWireRequest(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	last := func() wire.SetAttrRequest {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.lastSet
	}
	set := func(r EngineSetAttr) wire.SetAttrRequest {
		t.Helper()
		if _, err := f.e.SetAttr(f.ctx, f.file, r); err != nil {
			t.Fatal(err)
		}
		return last()
	}
	mt, at := time.Unix(1_700_000_000, 7), time.Unix(1_600_000_000, 9)
	if w := set(EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o100644}); w.Mode != 0o644 {
		t.Errorf("Mode 0100644 sent as %o", w.Mode)
	}
	if w := set(EngineSetAttr{Set: wire.SetAttrSize, Size: 5, Mode: 0o4755}); w.Mode != 0 || w.Size != 5 {
		t.Errorf("a mode that was not asked for was sent: %+v", w)
	}
	if w := set(EngineSetAttr{Set: wire.SetAttrMtime | wire.SetAttrMtimeNow}); w.Set != wire.SetAttrMtimeNow || w.Mtime != 0 || w.Mtimensec != 0 {
		t.Errorf("Mtime + MtimeNow (zero time) sent as %+v", w)
	}
	if w := set(EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrAtimeNow | wire.SetAttrMtime, Mtime: mt}); w.Set != wire.SetAttrAtimeNow|wire.SetAttrMtime || w.Atime != 0 || w.Mtime != mt.Unix() || w.Mtimensec != 7 {
		t.Errorf("Atime + AtimeNow, Mtime sent as %+v", w)
	}
	if w := set(EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: at, Mtime: mt}); w.Set != wire.SetAttrAtime|wire.SetAttrMtime || w.Atime != at.Unix() || w.Atimensec != 9 {
		t.Errorf("times sent as %+v", w)
	}
}

func TestHybridEngineDoorWriteAtRefusesAnOvershoot(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	h, _, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.cl.mu.Lock()
	f.cl.over = true
	f.cl.mu.Unlock()
	if n, err := h.WriteAt(f.ctx, []byte("abc"), 0); n != 0 || !errors.Is(err, syscall.EIO) {
		t.Fatalf("WriteAt with a helper that confirms too much = %d, %v", n, err)
	}
}

func TestHybridEngineDoorWriteCloseWaitsForASlowFlush(t *testing.T) {
	f := newWFixture(t, WithWritesOverDoor(true))
	h, _, err := f.e.Create(f.ctx, f.dir, "c", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	f.cl.mu.Lock()
	left := f.cl.relDL
	f.cl.mu.Unlock()
	if left < 25*time.Second || left > 30*time.Second {
		t.Fatalf("Close gave the flush %v, want about 30 s", left)
	}
}

// ---- live: a real enginehost.Door over a real jmengine.Server ----------------

type wNode struct {
	attr     wire.Attr
	data     []byte
	children map[string]uint64
	target   string
}

// wLiveEngine is the in-memory engine of the mount child: root inode 1.
type wLiveEngine struct {
	mu    sync.Mutex
	next  uint64
	nodes map[uint64]*wNode
	fhs   map[uint64]uint64
	bulk  [][]byte
}

func newWLiveEngine() *wLiveEngine {
	return &wLiveEngine{next: 1, fhs: map[uint64]uint64{}, nodes: map[uint64]*wNode{1: {
		attr: wire.Attr{Inode: 1, Type: 2, Mode: 0o755, Nlink: 2}, children: map[string]uint64{}}}}
}

func (e *wLiveEngine) VolumeID() string   { return "vol-uuid" }
func (e *wLiveEngine) VolumeName() string { return "vol" }
func (e *wLiveEngine) SessionID() uint64  { return 0 }
func (e *wLiveEngine) ReadOnly() bool     { return false }
func (e *wLiveEngine) Metrics() string    { return "" }
func (e *wLiveEngine) attrOf(n *wNode) wire.Attr {
	a := n.attr
	a.Size = uint64(len(n.data))
	if a.Type == 3 {
		a.Size = uint64(len(n.target))
	}
	return a
}
func (e *wLiveEngine) GetAttr(_ context.Context, ino uint64) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[ino]
	if n == nil {
		return wire.Attr{}, syscall.ENOENT
	}
	return e.attrOf(n), 0
}
func (e *wLiveEngine) open(ino uint64) (uint64, wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[ino]
	if n == nil {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	e.next++
	e.fhs[e.next] = ino
	return e.next, e.attrOf(n), 0
}
func (e *wLiveEngine) Open(_ context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	return e.open(ino)
}
func (e *wLiveEngine) Read(_ context.Context, ino, _ uint64, buf []byte, off uint64) (int, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[ino]
	if n == nil || off >= uint64(len(n.data)) {
		return 0, 0
	}
	return copy(buf, n.data[off:]), 0
}
func (e *wLiveEngine) Release(_, fh uint64)                                           { e.mu.Lock(); delete(e.fhs, fh); e.mu.Unlock() }
func (e *wLiveEngine) Prefetch(context.Context, uint64, uint64, uint32) syscall.Errno { return 0 }
func (e *wLiveEngine) Control(_ context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if cmd == jfsMsgCreateFiles {
		e.bulk = append(e.bulk, payload)
		return append([]byte{0}, byte(len(e.bulk))), 0
	}
	return []byte{0}, 0
}

func (e *wLiveEngine) add(parent uint64, name []byte, typ uint8, mode uint16) (*wNode, syscall.Errno) {
	p := e.nodes[parent]
	switch {
	case p == nil:
		return nil, syscall.ENOENT
	case p.attr.Type != 2:
		return nil, syscall.ENOTDIR
	}
	if _, ok := p.children[string(name)]; ok {
		return nil, syscall.EEXIST
	}
	e.next++
	n := &wNode{attr: wire.Attr{Inode: e.next, Type: typ, Mode: mode, Nlink: 1}}
	if typ == 2 {
		n.children = map[string]uint64{}
	}
	e.nodes[n.attr.Inode] = n
	p.children[string(name)] = n.attr.Inode
	return n, 0
}
func (e *wLiveEngine) Mkdir(_ context.Context, parent uint64, name []byte, mode, _ uint16) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, st := e.add(parent, name, 2, mode)
	if st != 0 {
		return wire.Attr{}, st
	}
	return e.attrOf(n), 0
}
func (e *wLiveEngine) remove(parent uint64, name []byte, dir bool) syscall.Errno {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.nodes[parent]
	if p == nil {
		return syscall.ENOENT
	}
	ino, ok := p.children[string(name)]
	if !ok {
		return syscall.ENOENT
	}
	n := e.nodes[ino]
	if dir != (n.attr.Type == 2) {
		return map[bool]syscall.Errno{true: syscall.ENOTDIR, false: syscall.EISDIR}[dir]
	}
	if dir && len(n.children) > 0 {
		return syscall.ENOTEMPTY
	}
	delete(p.children, string(name))
	if n.attr.Nlink--; n.attr.Nlink == 0 || dir {
		delete(e.nodes, ino)
	}
	return 0
}
func (e *wLiveEngine) Unlink(_ context.Context, parent uint64, name []byte) syscall.Errno {
	return e.remove(parent, name, false)
}
func (e *wLiveEngine) Rmdir(_ context.Context, parent uint64, name []byte) syscall.Errno {
	return e.remove(parent, name, true)
}
func (e *wLiveEngine) Rename(_ context.Context, parent uint64, name []byte, np uint64, nn []byte, flags uint32) syscall.Errno {
	e.mu.Lock()
	defer e.mu.Unlock()
	p, q := e.nodes[parent], e.nodes[np]
	if p == nil || q == nil || p.children[string(name)] == 0 {
		return syscall.ENOENT
	}
	if _, ok := q.children[string(nn)]; ok && flags&wire.RenameFlagNoReplace != 0 {
		return syscall.EEXIST
	}
	q.children[string(nn)] = p.children[string(name)]
	delete(p.children, string(name))
	return 0
}
func (e *wLiveEngine) SetAttr(_ context.Context, r wire.SetAttrRequest) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[r.Ino]
	if n == nil {
		return wire.Attr{}, syscall.ENOENT
	}
	if r.Set&wire.SetAttrMode != 0 {
		n.attr.Mode = r.Mode
	}
	if r.Set&wire.SetAttrSize != 0 {
		n.data = append(n.data[:min(len(n.data), int(r.Size))], make([]byte, max(0, int(r.Size)-len(n.data)))...)
	}
	if r.Set&wire.SetAttrMtime != 0 {
		n.attr.Mtime = r.Mtime*1e9 + int64(r.Mtimensec)
	}
	return e.attrOf(n), 0
}
func (e *wLiveEngine) Symlink(_ context.Context, parent uint64, name, target []byte) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, st := e.add(parent, name, 3, 0o777)
	if st != 0 {
		return wire.Attr{}, st
	}
	n.target = string(target)
	return e.attrOf(n), 0
}
func (e *wLiveEngine) Link(_ context.Context, ino, np uint64, nn []byte) (wire.Attr, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, q := e.nodes[ino], e.nodes[np]
	if n == nil || q == nil {
		return wire.Attr{}, syscall.ENOENT
	}
	q.children[string(nn)] = ino
	n.attr.Nlink++
	return e.attrOf(n), 0
}
func (e *wLiveEngine) Create(_ context.Context, parent uint64, name []byte, mode, _ uint16, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	e.mu.Lock()
	p := e.nodes[parent]
	if p != nil && p.children[string(name)] != 0 && flags&wire.CreateFlagExcl == 0 {
		n := e.nodes[p.children[string(name)]]
		if flags&wire.CreateFlagTrunc != 0 {
			n.data = nil
		}
		e.mu.Unlock()
		return e.open(n.attr.Inode)
	}
	n, st := e.add(parent, name, 1, mode)
	e.mu.Unlock()
	if st != 0 {
		return 0, wire.Attr{}, st
	}
	return e.open(n.attr.Inode)
}
func (e *wLiveEngine) OpenWrite(_ context.Context, ino uint64, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	if flags&wire.OpenFlagTrunc != 0 {
		e.mu.Lock()
		if n := e.nodes[ino]; n != nil {
			n.data = nil
		}
		e.mu.Unlock()
	}
	return e.open(ino)
}
func (e *wLiveEngine) Write(_ context.Context, ino, _ uint64, data []byte, off uint64) (uint32, syscall.Errno) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.nodes[ino]
	if n == nil {
		return 0, syscall.ENOENT
	}
	if end := int(off) + len(data); end > len(n.data) {
		n.data = append(n.data, make([]byte, end-len(n.data))...)
	}
	copy(n.data[off:], data)
	return uint32(len(data)), 0
}
func (e *wLiveEngine) Fsync(context.Context, uint64, uint64, bool) syscall.Errno { return 0 }
func (e *wLiveEngine) Flush(context.Context, uint64, uint64) syscall.Errno       { return 0 }

// A test binary run with JM_NFS_WRITE_MOUNT=1 is the `juicefs mount` child of
// TestHybridEngineWriteLiveDoor: it serves wLiveEngine on the door descriptors.
func init() {
	if os.Getenv("JM_NFS_WRITE_MOUNT") == "1" {
		os.Exit(wLiveMount())
	}
}

func wLiveMount() int {
	var sfd, lfd int
	for _, a := range os.Args[1:] {
		_, _ = fmt.Sscanf(a, "--jm-door-start-fd=%d", &sfd)
		_, _ = fmt.Sscanf(a, "--jm-door-listen-fd=%d", &lfd)
	}
	if sfd < 3 || lfd < 3 {
		return 3
	}
	start := os.NewFile(uintptr(sfd), "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(uintptr(lfd), "listen"))
	if err != nil {
		return 6
	}
	ul := ln.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	var eb [8]byte
	_, _ = rand.Read(eb[:])
	srv := jmengine.New(jmengine.Config{Listener: ul, Token: token, Engine: newWLiveEngine(), Version: "test-door",
		Epoch: binary.BigEndian.Uint64(eb[:]) | 1})
	go func() { _ = srv.Serve() }()
	appGone := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
	select {
	case <-appGone:
	case <-srv.ShutdownRequested():
	}
	srv.Close(time.Second)
	return 0
}

func TestHybridEngineWriteLiveDoor(t *testing.T) {
	base := hSocketBase(t) // a socket path must stay under 103 bytes
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: base, ExpectVersion: "test-door", ConnectTimeout: 20 * time.Second,
		OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)
	l, err := door.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "mount")
	cmd.Env = []string{"JM_NFS_WRITE_MOUNT=1", "PATH=" + os.Getenv("PATH")}
	if err := l.Start(cmd); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); l.MountExited(); close(exited) }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-exited })
	wctx, wcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer wcancel()
	if err := door.WaitReady(wctx); err != nil {
		t.Fatalf("door not ready: %v", err)
	}

	root := t.TempDir() // the FUSE side: it must stay empty
	e := NewHybridEngine(NewFUSEEngine(root), door, WithWritesOverDoor(true), WithControlOverDoor(true))
	t.Cleanup(func() { _ = e.Close() })
	if !e.Caps().SupportsWriteRPC {
		t.Fatalf("caps %+v", e.Caps())
	}
	ctx := context.Background()
	top := NodeRef{Ino: 1}
	d, err := e.Mkdir(ctx, top, "d", 0o755)
	if err != nil || !d.Mode.IsDir() {
		t.Fatalf("Mkdir = %+v, %v", d, err)
	}
	dref := NodeRef{Ino: d.Ino, RelPath: "d"}
	h, a, err := e.Create(ctx, dref, "f", 0o644, wire.CreateFlagExcl)
	if err != nil || a.Ino == 0 || h.Ino() != a.Ino {
		t.Fatalf("Create = %+v, %v", a, err)
	}
	if _, _, err := e.Create(ctx, dref, "f", 0o644, wire.CreateFlagExcl); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("Create O_EXCL twice = %v, want the door's EEXIST", err)
	}
	p := make([]byte, 2*wire.MaxWriteChunk+4097) // three wire writes
	for i := range p {
		p[i] = byte(i*7 + i>>11)
	}
	if n, err := h.WriteAt(ctx, p, 0); n != len(p) || err != nil {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	if err := h.Sync(ctx, true); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if st, err := h.Stat(ctx); err != nil || st.Size != int64(len(p)) {
		t.Fatalf("Stat = %+v, %v", st, err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rh, _, err := e.OpenRead(ctx, NodeRef{Ino: a.Ino, RelPath: "d/f"})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(p))
	if n, err := rh.ReadAt(ctx, got, 0); n != len(p) || (err != nil && err != io.EOF) || !bytes.Equal(got, p) {
		t.Fatalf("read back %d, %v", n, err)
	}
	_ = rh.Close()

	fref := NodeRef{Ino: a.Ino, RelPath: "d/f"}
	h, a2, err := e.OpenWrite(ctx, fref, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	if err != nil || a2.Size != 0 {
		t.Fatalf("OpenWrite trunc = %+v, %v", a2, err)
	}
	if _, err := h.WriteAt(ctx, []byte("short"), 0); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := e.SetAttr(ctx, fref, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrSize | wire.SetAttrMtime, Mode: 0o600, Size: 3, Mtime: time.Unix(1_700_000_000, 5)})
	if err != nil || st.Mode.Perm() != 0o600 || st.Size != 3 || !st.Mtime.Equal(time.Unix(1_700_000_000, 5)) {
		t.Fatalf("SetAttr = %+v, %v", st, err)
	}
	// a full st_mode and a zero time beside a "now" are accepted by the server: the engine sends only what is asked
	if st, err := e.SetAttr(ctx, fref, EngineSetAttr{Set: wire.SetAttrMode | wire.SetAttrMtime | wire.SetAttrMtimeNow, Mode: 0o100640}); err != nil || st.Mode.Perm() != 0o640 {
		t.Fatalf("SetAttr with st_mode bits and Mtime+MtimeNow = %+v, %v", st, err)
	}
	ln, err := e.Symlink(ctx, dref, "ln", "f")
	if err != nil || ln.Mode&fs.ModeSymlink == 0 {
		t.Fatalf("Symlink = %+v, %v", ln, err)
	}
	hl, err := e.Link(ctx, fref, dref, "hl")
	if err != nil || hl.Ino != a.Ino || hl.Nlink != 2 {
		t.Fatalf("Link = %+v, %v", hl, err)
	}
	if err := e.Rename(ctx, dref, "hl", top, "moved", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := e.Rename(ctx, dref, "ln", top, "moved", wire.RenameFlagNoReplace); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("Rename NOREPLACE = %v, want EEXIST", err)
	}
	if err := e.Rmdir(ctx, top, "d"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("Rmdir = %v, want ENOTEMPTY", err)
	}
	for _, n := range []string{"f", "ln"} {
		if err := e.Unlink(ctx, dref, n); err != nil {
			t.Fatalf("Unlink %s: %v", n, err)
		}
	}
	if err := e.Rmdir(ctx, top, "d"); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}
	if err := e.Unlink(ctx, top, "d"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("Unlink of a removed name = %v, want ENOENT (no FUSE retry)", err)
	}
	// one 100 KiB file in a createFiles body: over the 64 KiB control limit
	name, data := "bulk", bytes.Repeat([]byte{7}, 100<<10)
	body := binary.BigEndian.AppendUint16(nil, 1)
	body = binary.BigEndian.AppendUint64(body, 1)     // parent
	body = binary.BigEndian.AppendUint64(body, 0)     // no reserved inode
	body = binary.BigEndian.AppendUint16(body, 0o644) // mode
	body = binary.BigEndian.AppendUint16(body, 0)     // umask
	body = binary.BigEndian.AppendUint64(body, 1_700_000_000)
	body = binary.BigEndian.AppendUint32(body, 0)
	body = append(append(body, byte(len(name))), name...)
	body = binary.BigEndian.AppendUint32(body, uint32(len(data)))
	body = append(body, data...)
	reply, err := e.Control(ctx, ControlMeta, append(controlHeader(jfsMsgCreateFiles, len(body)), body...), 8, func([]byte) int { return 1 })
	if err != nil || len(reply) != 2 || reply[1] != 1 {
		t.Fatalf("1104 over the door = %v, %v", reply, err)
	}
	if ents, _ := os.ReadDir(root); len(ents) != 0 {
		t.Fatalf("the FUSE side was touched: %v", ents)
	}

	// the helper dies: an in-flight handle's Close reports it, never "ok"
	h, _, err = e.Create(ctx, top, "late", 0o644, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = cmd.Process.Kill()
	<-exited
	if err := h.Close(); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Close after the helper died = %v, want an error that is not a bare EOF", err)
	}
}
