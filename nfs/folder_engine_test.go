package nfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// folderHelper is a helper whose volume is a folder on disk. So a test that changes
// the "server" as a teammate, with os calls, also runs on the engine without a mount.
// As JuiceFS it keeps written bytes until a flush, and they die with it.
type folderHelper struct {
	t    *testing.T
	root string
	src  *dSource

	mu    sync.Mutex
	paths map[uint64]string // where a file was seen last
	files map[uint64]*folderHandle
	next  uint64

	dead   atomic.Bool
	onCall atomic.Pointer[func(op string) error] // before each call; its error is the answer
	// refuse, when set, is asked about the bytes of each write; its error is the answer.
	refuse atomic.Pointer[func(off uint64, n int) error]
	// noMarks: a helper without the flush of what is written so far (juicefs patch 0055).
	noMarks atomic.Bool
	// onKept, when set, runs before the wait for a mark; its error is the answer.
	onKept atomic.Pointer[func(mark uint64) error]
	// onSent, when set, runs in the wait for the upload of a mark: the upload takes that long.
	onSent atomic.Pointer[func(mark uint64)]
	calls  sync.Map // op -> *atomic.Int64
}

type folderHandle struct {
	ino     uint64
	f       *os.File
	write   bool
	pending []folderPiece
	wrote   uint64 // pieces that came through the handle, and how many of them are in the file
	applied uint64
	fail    error // the first error of the file, which it keeps as JuiceFS does
}

type folderPiece struct {
	off  int64
	body []byte
}

// onFolderHelper makes startSaveApp and startTimeoutApp use the engine without a mount.
var onFolderHelper atomic.Bool

// folderChanges counts what reached a folderHelper to change a file.
var folderChanges atomic.Int64

// folderMarks counts the rounds that folderHelpers were asked to flush (MarkSoFar).
var folderMarks atomic.Int64

// folderEngine is nil when the app runs over the folder as a mount.
func folderEngine(t *testing.T, root string) Engine {
	if !onFolderHelper.Load() {
		return nil
	}
	_, eng := newFolderHelper(t, root)
	return eng
}

func newFolderHelper(t *testing.T, root string) (*folderHelper, *DirectEngine) {
	c := &folderHelper{t: t, root: root, paths: map[uint64]string{}, files: map[uint64]*folderHandle{}}
	c.src = newDSource(c, enginehost.Status{State: enginehost.StateReady})
	eng := newDirectEngine(c.src)
	t.Cleanup(func() { _ = eng.Close() })
	return c, eng
}

// helperOf is the helper of the app that h serves, nil while there is none.
func helperOf(h *JuiceMountHandler) *folderHelper {
	c, _ := h.engine.(*DirectEngine).src.(*dSource).Client().(*folderHelper)
	return c
}

// die is kill -9: what was not flushed is gone, no handle is good any more, and for a
// while there is no helper. again starts the next one.
func (c *folderHelper) die() (again func()) {
	c.dead.Store(true)
	c.mu.Lock()
	for fh, h := range c.files {
		_ = h.f.Close()
		delete(c.files, fh)
	}
	c.mu.Unlock()
	c.src.mu.Lock()
	c.src.cl, c.src.status.State = nil, enginehost.StateBackoff
	c.src.mu.Unlock()
	return func() {
		n := &folderHelper{t: c.t, root: c.root, src: c.src, paths: map[uint64]string{}, files: map[uint64]*folderHandle{}}
		n.onCall.Store(c.onCall.Load())
		n.refuse.Store(c.refuse.Load())
		n.noMarks.Store(c.noMarks.Load())
		n.onKept.Store(c.onKept.Load())
		n.onSent.Store(c.onSent.Load())
		c.src.mu.Lock()
		c.src.cl, c.src.status.State = n, enginehost.StateReady
		var told []func(uint64)
		for _, fn := range c.src.watchers {
			told = append(told, fn)
		}
		c.src.mu.Unlock()
		for _, fn := range told {
			fn(0)
		}
	}
}

func (c *folderHelper) count(op string) int64 {
	n, ok := c.calls.Load(op)
	if !ok {
		return 0
	}
	return n.(*atomic.Int64).Load()
}

func (c *folderHelper) begin(ctx context.Context, op string) error {
	n, _ := c.calls.LoadOrStore(op, new(atomic.Int64))
	n.(*atomic.Int64).Add(1)
	if op == "openwrite" || op == "setattr" {
		folderChanges.Add(1)
	}
	if a := offlineAppNow.Load(); a != nil && a.cut.Load() {
		change := op == "rename" || op == "unlink" || op == "rmdir"
		if change {
			a.dead()
		} else {
			time.Sleep(a.hang)
		}
		return syscall.EIO
	}
	if f := c.onCall.Load(); f != nil {
		if err := (*f)(op); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.dead.Load() {
		return enginehost.ErrClosed
	}
	return nil
}

// bare is the errno of err, as the helper sends it.
func bare(err error) error {
	var no syscall.Errno
	if errors.As(err, &no) {
		return no
	}
	if errors.Is(err, fs.ErrNotExist) {
		return syscall.ENOENT
	}
	if err != nil {
		return syscall.EIO
	}
	return nil
}

func (c *folderHelper) inode(fi os.FileInfo) uint64 {
	if root, err := os.Stat(c.root); err == nil && os.SameFile(root, fi) {
		return 1
	}
	return inodeOf(fi)
}

func (c *folderHelper) attr(at string) (wire.Attr, error) {
	fi, err := os.Lstat(at)
	if err != nil {
		return wire.Attr{}, bare(err)
	}
	a := wire.Attr{Inode: c.inode(fi), Type: 1, Mode: uint16(fi.Mode().Perm()), Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
		Nlink: uint32(linksOf(fi)), Size: uint64(fi.Size()), Mtime: fi.ModTime().UnixNano(), Atime: fi.ModTime().UnixNano(), Ctime: fi.ModTime().UnixNano()}
	switch {
	case fi.IsDir():
		a.Type = 2
	case fi.Mode()&fs.ModeSymlink != 0:
		a.Type = 3
	}
	var st unix.Stat_t
	if unix.Lstat(at, &st) == nil {
		a.Ctime = time.Unix(st.Ctim.Unix()).UnixNano()
	}
	c.mu.Lock()
	c.paths[a.Inode] = at
	c.mu.Unlock()
	return a, nil
}

// find is the path of the file with that inode now.
func (c *folderHelper) find(ino uint64) (string, error) {
	if ino == 1 {
		return c.root, nil
	}
	c.mu.Lock()
	at := c.paths[ino]
	c.mu.Unlock()
	if fi, err := os.Lstat(at); err == nil && inodeOf(fi) == ino {
		return at, nil
	}
	found := ""
	_ = filepath.WalkDir(c.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if fi, err := d.Info(); err == nil && inodeOf(fi) == ino {
			found = p
			return fs.SkipAll
		}
		return nil
	})
	if found == "" {
		return "", syscall.ENOENT
	}
	return found, nil
}

func (c *folderHelper) child(parent uint64, name string) (string, error) {
	at, err := c.find(parent)
	return filepath.Join(at, name), err
}

func (c *folderHelper) SupportsReads() bool   { return true }
func (c *folderHelper) SupportsControl() bool { return true }
func (c *folderHelper) SupportsMeta() bool    { return true }
func (c *folderHelper) SupportsWrites() bool  { return true }

func (c *folderHelper) open(ino uint64, flag int) (uint64, wire.Attr, error) {
	at, err := c.find(ino)
	if err != nil {
		return 0, wire.Attr{}, err
	}
	f, err := os.OpenFile(at, flag, 0)
	if err != nil {
		return 0, wire.Attr{}, bare(err)
	}
	a, err := c.attr(at)
	if err != nil {
		_ = f.Close()
		return 0, a, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	c.files[c.next] = &folderHandle{ino: ino, f: f, write: flag != os.O_RDONLY}
	return c.next, a, nil
}

func (c *folderHelper) Open(ctx context.Context, ino uint64, _ uint32) (uint64, wire.Attr, error) {
	if err := c.begin(ctx, "open"); err != nil {
		return 0, wire.Attr{}, err
	}
	return c.open(ino, os.O_RDONLY)
}

func (c *folderHelper) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if err := c.begin(ctx, "openwrite"); err != nil {
		return 0, wire.Attr{}, err
	}
	flag := os.O_RDWR
	if flags&wire.OpenFlagTrunc != 0 {
		flag |= os.O_TRUNC
	}
	return c.open(ino, flag)
}

func (c *folderHelper) Create(ctx context.Context, parent uint64, name string, mode, _ uint16, flags uint32) (uint64, wire.Attr, error) {
	if err := c.begin(ctx, "create"); err != nil {
		return 0, wire.Attr{}, err
	}
	at, err := c.child(parent, name)
	if err != nil {
		return 0, wire.Attr{}, err
	}
	flag := os.O_RDWR | os.O_CREATE
	if flags&wire.CreateFlagExcl != 0 {
		flag |= os.O_EXCL
	}
	f, err := os.OpenFile(at, flag, os.FileMode(mode).Perm())
	if err != nil {
		return 0, wire.Attr{}, bare(err)
	}
	_ = f.Close()
	a, err := c.attr(at)
	if err != nil {
		return 0, a, err
	}
	return c.open(a.Inode, os.O_RDWR)
}

func (c *folderHelper) handle(fh uint64) (*folderHandle, error) {
	h := c.files[fh]
	if h == nil {
		return nil, syscall.EBADF
	}
	return h, nil
}

// flushLocked puts the waiting bytes of ino in the file.
func (c *folderHelper) flushLocked(ino uint64) error {
	for _, h := range c.files {
		if h.ino != ino {
			continue
		}
		if err := h.apply(h.wrote); err != nil {
			return err
		}
	}
	return nil
}

// lose is a refusal of the server: the bytes that wait are gone, and each open file
// keeps the error.
func (c *folderHelper) lose(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range c.files {
		h.pending, h.applied, h.fail = nil, h.wrote, err
	}
}

// apply puts the waiting pieces up to mark in the file, in the order in which they came.
func (h *folderHandle) apply(mark uint64) error {
	if h.fail != nil {
		return h.fail
	}
	for h.applied < mark && len(h.pending) > 0 {
		p := h.pending[0]
		if _, err := h.f.WriteAt(p.body, p.off); err != nil {
			return bare(err)
		}
		h.pending, h.applied = h.pending[1:], h.applied+1
	}
	return nil
}

func (c *folderHelper) SupportsSyncNow() bool { return !c.noMarks.Load() }

// MarkSoFar and KeptSoFar are the flush of what is written so far. As in JuiceFS the
// pieces reach the file in the order in which they came, whichever call waits for them.
func (c *folderHelper) MarkSoFar(ctx context.Context, fh, ino uint64) (uint64, error) {
	if err := c.begin(ctx, "marksofar"); err != nil {
		return 0, err
	}
	folderMarks.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	h, err := c.handle(fh)
	if err != nil {
		return 0, err
	}
	return h.wrote, nil
}

func (c *folderHelper) SentSoFar(ctx context.Context, fh, ino, mark uint64) error {
	if err := c.begin(ctx, "sentsofar"); err != nil {
		return err
	}
	if f := c.onSent.Load(); f != nil {
		(*f)(mark)
	}
	return nil
}

func (c *folderHelper) KeptSoFar(ctx context.Context, fh, ino, mark uint64) error {
	if err := c.begin(ctx, "keptsofar"); err != nil {
		return err
	}
	if f := c.onKept.Load(); f != nil {
		if err := (*f)(mark); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	h, err := c.handle(fh)
	if err != nil {
		return err
	}
	return h.apply(mark)
}

func (c *folderHelper) ReadInto(ctx context.Context, ino, fh, off uint64, dst []byte) (int, error) {
	if err := c.begin(ctx, "read"); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	h, err := c.handle(fh)
	if err == nil {
		err = c.flushLocked(ino)
	}
	if err != nil {
		return 0, err
	}
	n, err := h.f.ReadAt(dst, int64(off))
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return n, bare(err)
}

func (c *folderHelper) Write(ctx context.Context, fh, off uint64, data []byte) (uint32, error) {
	if err := c.begin(ctx, "write"); err != nil {
		return 0, err
	}
	if f := c.refuse.Load(); f != nil {
		if err := (*f)(off, len(data)); err != nil {
			return 0, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	h, err := c.handle(fh)
	if err == nil {
		err = h.fail
	}
	if err != nil {
		return 0, err
	}
	h.pending = append(h.pending, folderPiece{int64(off), slices.Clone(data)})
	h.wrote++
	return uint32(len(data)), nil
}

func (c *folderHelper) Fsync(ctx context.Context, fh, ino uint64, _ bool) error {
	if err := c.begin(ctx, "fsync"); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := c.handle(fh); err != nil {
		return err
	}
	return c.flushLocked(ino)
}

func (c *folderHelper) Release(ctx context.Context, ino, fh uint64) error {
	if err := c.begin(ctx, "release"); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	h, err := c.handle(fh)
	if err != nil {
		return err
	}
	err = c.flushLocked(ino)
	delete(c.files, fh)
	_ = h.f.Close()
	return err
}

// writing counts the files that are open for writing. The app keeps some open to read.
func (c *folderHelper) writing() (n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range c.files {
		if h.write {
			n++
		}
	}
	return n
}

func (c *folderHelper) Prefetch(context.Context, uint64, uint64, uint32) error { return nil }

func (c *folderHelper) GetAttr(ino uint64, _ time.Duration) (wire.Attr, error) {
	if err := c.begin(context.Background(), "getattr"); err != nil {
		return wire.Attr{}, err
	}
	at, err := c.find(ino)
	if err != nil {
		return wire.Attr{}, err
	}
	return c.attr(at)
}

func (c *folderHelper) Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error) {
	if err := c.begin(ctx, "lookup"); err != nil {
		return wire.Attr{}, err
	}
	at, err := c.child(parent, name)
	if err != nil {
		return wire.Attr{}, err
	}
	return c.attr(at)
}

func (c *folderHelper) SupportsResolve() bool { return true }

// Resolve walks the whole path in one call.
func (c *folderHelper) Resolve(ctx context.Context, parent uint64, rel string) (wire.Attr, error) {
	if err := c.begin(ctx, "resolve"); err != nil {
		return wire.Attr{}, err
	}
	at, err := c.child(parent, rel)
	if err != nil {
		return wire.Attr{}, err
	}
	return c.attr(at)
}

func (c *folderHelper) ReadDir(ctx context.Context, ino uint64, plus bool, _ uint64, _ uint32, _ uint64, after []byte) (wire.ReadDirReply, error) {
	if err := c.begin(ctx, "readdir"); err != nil {
		return wire.ReadDirReply{}, err
	}
	at, err := c.find(ino)
	if err != nil {
		return wire.ReadDirReply{}, err
	}
	entries, err := os.ReadDir(at)
	if err != nil {
		return wire.ReadDirReply{}, bare(err)
	}
	r := wire.ReadDirReply{EOF: true}
	for _, e := range entries {
		if e.Name() <= string(after) {
			continue
		}
		a, err := c.attr(filepath.Join(at, e.Name()))
		if err != nil {
			continue
		}
		ent := wire.ReadDirEntry{Name: []byte(e.Name()), Ino: a.Inode, Type: a.Type}
		if plus {
			ent.Attr = &a
		}
		r.Entries = append(r.Entries, ent)
	}
	r.NextOffset = uint64(len(r.Entries))
	return r, nil
}

func (c *folderHelper) Readlink(ctx context.Context, ino uint64) (string, error) {
	if err := c.begin(ctx, "readlink"); err != nil {
		return "", err
	}
	at, err := c.find(ino)
	if err != nil {
		return "", err
	}
	to, err := os.Readlink(at)
	return to, bare(err)
}

func (c *folderHelper) StatFS(context.Context) (wire.StatFSReply, error) {
	return wire.StatFSReply{Total: 1 << 40, Avail: 1 << 39, IAvail: 1 << 20}, nil
}

// inFolder runs change on a name and returns what has the name then.
func (c *folderHelper) inFolder(ctx context.Context, op string, parent uint64, name string, change func(at string) error) (wire.Attr, error) {
	if err := c.begin(ctx, op); err != nil {
		return wire.Attr{}, err
	}
	at, err := c.child(parent, name)
	if err != nil {
		return wire.Attr{}, err
	}
	if err := change(at); err != nil {
		return wire.Attr{}, bare(err)
	}
	if op == "unlink" || op == "rmdir" {
		return wire.Attr{}, nil
	}
	return c.attr(at)
}

func (c *folderHelper) Mkdir(ctx context.Context, parent uint64, name string, mode, _ uint16) (wire.Attr, error) {
	return c.inFolder(ctx, "mkdir", parent, name, func(at string) error { return os.Mkdir(at, os.FileMode(mode).Perm()) })
}

func (c *folderHelper) Unlink(ctx context.Context, parent uint64, name string) error {
	_, err := c.inFolder(ctx, "unlink", parent, name, unix.Unlink)
	return err
}

func (c *folderHelper) Rmdir(ctx context.Context, parent uint64, name string) error {
	_, err := c.inFolder(ctx, "rmdir", parent, name, unix.Rmdir)
	return err
}

func (c *folderHelper) Symlink(ctx context.Context, parent uint64, name, target string) (wire.Attr, error) {
	return c.inFolder(ctx, "symlink", parent, name, func(at string) error { return os.Symlink(target, at) })
}

func (c *folderHelper) Link(ctx context.Context, ino, parent uint64, name string) (wire.Attr, error) {
	return c.inFolder(ctx, "link", parent, name, func(at string) error {
		from, err := c.find(ino)
		if err != nil {
			return err
		}
		return os.Link(from, at)
	})
}

func (c *folderHelper) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	_, err := c.inFolder(ctx, "rename", newParent, newName, func(to string) error {
		from, err := c.child(parent, name)
		if err != nil {
			return err
		}
		if _, err := os.Lstat(to); err == nil && flags&wire.RenameFlagNoReplace != 0 {
			return syscall.EEXIST
		}
		return os.Rename(from, to)
	})
	return err
}

func (c *folderHelper) SetAttr(ctx context.Context, r wire.SetAttrRequest) (wire.Attr, error) {
	if err := c.begin(ctx, "setattr"); err != nil {
		return wire.Attr{}, err
	}
	at, err := c.find(r.Ino)
	if err != nil {
		return wire.Attr{}, err
	}
	if r.Set&wire.SetAttrSize != 0 {
		c.mu.Lock()
		err = c.flushLocked(r.Ino)
		c.mu.Unlock()
		if err == nil {
			err = os.Truncate(at, int64(r.Size))
		}
	}
	if err == nil && r.Set&wire.SetAttrMode != 0 {
		err = os.Chmod(at, os.FileMode(r.Mode).Perm())
	}
	if err == nil && r.Set&(wire.SetAttrMtime|wire.SetAttrMtimeNow) != 0 {
		when := time.Now()
		if r.Set&wire.SetAttrMtime != 0 {
			when = time.Unix(r.Mtime, int64(r.Mtimensec))
		}
		err = os.Chtimes(at, when, when)
	}
	if err != nil {
		return wire.Attr{}, bare(err)
	}
	return c.attr(at)
}

// Control and ControlBulk: a folder has no numbers to reserve, so the app takes the way
// for a helper without these messages.
func (c *folderHelper) Control(context.Context, uint32, []byte) ([]byte, error) {
	return nil, syscall.ENOSYS
}

func (c *folderHelper) ControlBulk(context.Context, uint32, []byte) ([]byte, error) {
	return nil, syscall.ENOSYS
}

// withoutAMount runs tests that were written for the mount on the engine without one.
func withoutAMount(t *testing.T, tests map[string]func(*testing.T)) {
	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)
	names := make([]string, 0, len(tests))
	for name := range tests {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		t.Run(strings.TrimPrefix(name, "Test"), tests[name])
	}
}
