package nfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// mutClient is a helper whose namespace really changes, with the answers a
// JuiceFS volume gives. Unlink of a folder answers EPERM, as juicefs does: a
// caller that tried unlink first would not get EISDIR from it.
type mutClient struct {
	*dClient
	next uint64
	ops  []string
	// gate, when set, runs first in every namespace mutation; its error ends the call.
	gate func(ctx context.Context) error
}

// newMutClient's volume: / holds a/ (empty), ne/ (holds x), f (file), lf -> f,
// la -> a; w/ is a folder for drains.
func newMutClient() *mutClient {
	c := newDClient()
	dir := func(ino uint64) {
		c.attrs[ino] = wire.Attr{Inode: ino, Type: 2, Mode: 0o755, Nlink: 2}
		c.children[ino] = map[string]uint64{}
	}
	c.attrs, c.children, c.links = map[uint64]wire.Attr{}, map[uint64]map[string]uint64{}, map[uint64]string{}
	for _, ino := range []uint64{1, 10, 11, 60} {
		dir(ino)
	}
	c.attrs[20] = wire.Attr{Inode: 20, Type: 1, Mode: 0o644, Nlink: 1, Size: 18}
	c.attrs[21] = wire.Attr{Inode: 21, Type: 1, Mode: 0o644, Nlink: 1, Size: 3}
	c.attrs[30] = wire.Attr{Inode: 30, Type: 3, Mode: 0o777, Nlink: 1, Size: 1}
	c.attrs[31] = wire.Attr{Inode: 31, Type: 3, Mode: 0o777, Nlink: 1, Size: 1}
	c.links[30], c.links[31] = "f", "a"
	c.children[1] = map[string]uint64{"a": 10, "ne": 11, "f": 20, "lf": 30, "la": 31, "w": 60}
	c.children[11]["x"] = 21
	return &mutClient{dClient: c, next: 1000}
}

func (m *mutClient) note(op string) { m.ops = append(m.ops, op) }

func (m *mutClient) opLog() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.ops...)
}

func (m *mutClient) add(parent uint64, name string, a wire.Attr) wire.Attr {
	m.next++
	a.Inode = m.next
	m.attrs[a.Inode] = a
	m.children[parent][name] = a.Inode
	if a.Type == 2 {
		m.children[a.Inode] = map[string]uint64{}
	}
	return a
}

// slot checks the parent and that name is free (free=true) or taken.
func (m *mutClient) slot(parent uint64, name string, free bool) error {
	if _, ok := m.children[parent]; !ok {
		return syscall.ENOTDIR
	}
	if _, ok := m.children[parent][name]; ok == free {
		if free {
			return syscall.EEXIST
		}
		return syscall.ENOENT
	}
	return nil
}

func (m *mutClient) Mkdir(ctx context.Context, parent uint64, name string, mode, _ uint16) (wire.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("mkdir")
	if err := m.runGate(ctx); err != nil {
		return wire.Attr{}, err
	}
	if m.writeErr != nil {
		return wire.Attr{}, m.writeErr
	}
	if err := m.slot(parent, name, true); err != nil {
		return wire.Attr{}, err
	}
	return m.add(parent, name, wire.Attr{Type: 2, Mode: mode, Nlink: 2}), nil
}

func (m *mutClient) Symlink(ctx context.Context, parent uint64, name, target string) (wire.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("symlink")
	if err := m.runGate(ctx); err != nil {
		return wire.Attr{}, err
	}
	if m.writeErr != nil {
		return wire.Attr{}, m.writeErr
	}
	if err := m.slot(parent, name, true); err != nil {
		return wire.Attr{}, err
	}
	a := m.add(parent, name, wire.Attr{Type: 3, Mode: 0o777, Nlink: 1, Size: uint64(len(target))})
	m.links[a.Inode] = target
	return a, nil
}

func (m *mutClient) Unlink(ctx context.Context, parent uint64, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("unlink")
	if err := m.runGate(ctx); err != nil {
		return err
	}
	if m.writeErr != nil {
		return m.writeErr
	}
	if err := m.slot(parent, name, false); err != nil {
		return err
	}
	ino := m.children[parent][name]
	if m.attrs[ino].Type == 2 {
		return syscall.EPERM
	}
	if a := m.attrs[ino]; a.Nlink > 1 { // another name keeps the file, and its change time moves (JuiceFS doUnlink)
		a.Nlink--
		a.Ctime = time.Now().UnixNano()
		m.attrs[ino] = a
	}
	delete(m.children[parent], name)
	return nil
}

func (m *mutClient) Rmdir(ctx context.Context, parent uint64, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("rmdir")
	if err := m.runGate(ctx); err != nil {
		return err
	}
	if m.writeErr != nil {
		return m.writeErr
	}
	if err := m.slot(parent, name, false); err != nil {
		return err
	}
	ino := m.children[parent][name]
	switch {
	case m.attrs[ino].Type != 2:
		return syscall.ENOTDIR
	case len(m.children[ino]) > 0:
		return syscall.ENOTEMPTY
	}
	delete(m.children[parent], name)
	return nil
}

func (m *mutClient) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.note("rename")
	if err := m.runGate(ctx); err != nil {
		return err
	}
	m.lastRename.parent, m.lastRename.name, m.lastRename.newParent, m.lastRename.newName, m.lastRename.flags = parent, name, newParent, newName, flags
	if m.writeErr != nil {
		return m.writeErr
	}
	if err := m.slot(parent, name, false); err != nil {
		return err
	}
	if _, ok := m.children[newParent]; !ok {
		return syscall.ENOTDIR
	}
	src := m.children[parent][name]
	if dst, ok := m.children[newParent][newName]; ok {
		srcDir, dstDir := m.attrs[src].Type == 2, m.attrs[dst].Type == 2
		switch {
		case srcDir && !dstDir:
			return syscall.ENOTDIR
		case !srcDir && dstDir:
			return syscall.EISDIR
		case dstDir && len(m.children[dst]) > 0:
			return syscall.ENOTEMPTY
		}
	}
	delete(m.children[parent], name)
	m.children[newParent][newName] = src
	return nil
}

func (m *mutClient) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, error) {
	m.mu.Lock()
	m.note("setattr")
	m.mu.Unlock()
	return m.dClient.SetAttr(ctx, req)
}

// runGate runs the gate with the lock released: a gate may wait on the test.
func (m *mutClient) runGate(ctx context.Context) error {
	if m.gate == nil {
		return nil
	}
	gate := m.gate
	m.mu.Unlock()
	defer m.mu.Lock()
	return gate(ctx)
}

func (m *mutClient) has(parent uint64, name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.children[parent][name]
	return ok
}

type writePathFixture struct {
	h   *JuiceMountHandler
	jfs *juiceFS
	cl  *mutClient
}

// newWritePathFixture is a handler over a DirectEngine on a mutating helper,
// its FUSE path a directory that does not exist: any touch of it fails.
func newWritePathFixture(t *testing.T) *writePathFixture {
	t.Helper()
	cl := newMutClient()
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	return &writePathFixture{h: h, jfs: &juiceFS{handler: h}, cl: cl}
}

func noFUSEOnDisk(t *testing.T) {
	t.Helper()
	if _, err := os.Lstat(noFUSERoot); !os.IsNotExist(err) {
		t.Fatalf("the FUSE path exists after a routed mutation: %v", err)
	}
}

func TestWritePathRoutesOnCaps(t *testing.T) {
	f := newWritePathFixture(t)
	if me, we := f.h.writeRoute(); me == nil || we == nil {
		t.Fatal("a DirectEngine on a write-capable helper must route writes")
	}
	f.cl.mu.Lock()
	f.cl.writes = false
	f.cl.mu.Unlock()
	if me, we := f.h.writeRoute(); me == nil || we == nil {
		t.Fatal("DirectEngine without write RPC must stay routed so it fails closed instead of touching local disk")
	}
	if err := f.h.fsMkdirAll("no-disk-leak", 0o755); !errors.Is(err, syscall.ENOSYS) {
		t.Fatalf("DirectEngine fsMkdirAll without write RPC = %v, want ENOSYS", err)
	}
	noFUSEOnDisk(t)
	var nilH *JuiceMountHandler
	if me, we := nilH.writeRoute(); me != nil || we != nil {
		t.Fatal("a nil handler routes nothing")
	}
	// The other levels never route writes: FUSE, and a hybrid without the option.
	root := t.TempDir()
	hf := NewHandler(newMetaPathStore(t), root, WithEngine(NewFUSEEngine(root)))
	defer hf.StopHandler()
	if me, we := hf.writeRoute(); me != nil || we != nil {
		t.Fatal("FUSEEngine must not route writes")
	}
	for name, opts := range map[string][]HybridEngineOption{
		"meta only":       {WithMetaOverDoor(true)},
		"writes, no meta": {WithWritesOverDoor(true)},
		"writes and meta": {WithMetaOverDoor(true), WithWritesOverDoor(true)},
	} {
		h, cl, _ := newHybridWriteFixture(t, opts...)
		me, we := h.writeRoute()
		if want := name == "writes and meta"; (me != nil && we != nil) != want {
			t.Fatalf("%s: routed = %v, want %v", name, me != nil && we != nil, want)
		}
		if name == "writes and meta" {
			cl.mu.Lock()
			cl.writes = false
			cl.mu.Unlock()
			if me, we := h.writeRoute(); me != nil || we != nil {
				t.Fatal("HybridEngine without write RPC must keep the mount")
			}
		}
	}
}

func TestWritePathRenameNoFUSE(t *testing.T) {
	f := newWritePathFixture(t)
	if err := f.jfs.Rename("f", "a/g"); err != nil {
		t.Fatal(err)
	}
	if f.cl.has(1, "f") || !f.cl.has(10, "g") {
		t.Fatal("the rename did not move f into a")
	}
	if r := f.cl.lastRename; r.parent != 1 || r.newParent != 10 || r.name != "f" || r.newName != "g" || r.flags != 0 {
		t.Fatalf("rename call = %+v", r)
	}
	for name, tc := range map[string]struct {
		old, new string
		want     error
	}{
		"missing source":     {"nope", "z", syscall.ENOENT},
		"missing new parent": {"a/g", "nodir/z", syscall.ENOENT},
		"file as new parent": {"a/g", "ne/x/z", syscall.ENOTDIR},
		"dir onto file":      {"a", "ne/x", syscall.ENOTDIR},
		"file onto dir":      {"a/g", "ne", syscall.EISDIR},
		"dir onto full dir":  {"a", "ne", syscall.ENOTEMPTY},
	} {
		if err := f.jfs.Rename(tc.old, tc.new); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	// A symlink is renamed itself, never through: only the parents are followed.
	if err := f.jfs.Rename("lf", "la/moved"); err != nil {
		t.Fatal(err)
	}
	if f.cl.has(1, "lf") || !f.cl.has(10, "moved") {
		t.Fatal("the link must move into a (la followed as a parent), not its target")
	}
	noFUSEOnDisk(t)
}

func TestWritePathRemoveNoFUSE(t *testing.T) {
	f := newWritePathFixture(t)
	if err := f.jfs.Remove("f"); err != nil {
		t.Fatal(err)
	}
	if err := f.jfs.Remove("lf"); err != nil { // the link, not its target
		t.Fatal(err)
	}
	if f.cl.has(1, "f") || f.cl.has(1, "lf") {
		t.Fatal("remove left a name")
	}
	if err := f.jfs.RemoveDirectory("a"); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		fn   func() error
		want error
	}{
		"REMOVE of a folder":     {func() error { return f.jfs.Remove("ne") }, syscall.EISDIR},
		"RMDIR of a file":        {func() error { return f.jfs.RemoveDirectory("ne/x") }, syscall.ENOTDIR},
		"RMDIR of a full folder": {func() error { return f.jfs.RemoveDirectory("ne") }, syscall.ENOTEMPTY},
	} {
		if err := tc.fn(); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	// os.Remove's own shape: a folder takes rmdir, anything else unlink.
	if err := f.h.fsRemove("ne"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("fsRemove of a full folder = %v", err)
	}
	if err := f.h.fsRemove("ne/x"); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsRemove("ne"); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsRemove("ne"); !os.IsNotExist(err) {
		t.Fatalf("fsRemove of a gone name = %v", err)
	}
	noFUSEOnDisk(t)
}

func TestWritePathMkdirAllNoFUSE(t *testing.T) {
	f := newWritePathFixture(t)
	if err := f.jfs.MkdirAll("p/q/r", 0o755); err != nil {
		t.Fatal(err)
	}
	p := f.cl.children[1]["p"]
	if p == 0 || f.cl.children[f.cl.children[p]["q"]]["r"] == 0 {
		t.Fatal("the chain was not made")
	}
	n := len(f.cl.opLog())
	if err := f.jfs.MkdirAll("p/q/r", 0o755); err != nil { // present: no mkdir
		t.Fatal(err)
	}
	if err := f.jfs.MkdirAll("a", 0o755); err != nil {
		t.Fatal(err)
	}
	if got := len(f.cl.opLog()); got != n {
		t.Fatalf("existing folders made %d more mutations", got-n)
	}
	if err := f.jfs.MkdirAll("la/inside", 0o755); err != nil { // a link to a folder is followed
		t.Fatal(err)
	}
	if !f.cl.has(10, "inside") {
		t.Fatal("the folder must land in a, the link's target")
	}
	for name, rel := range map[string]string{"file at the end": "f", "file in the middle": "f/sub", "link to a file": "lf/sub"} {
		if err := f.jfs.MkdirAll(rel, 0o755); !errors.Is(err, syscall.ENOTDIR) {
			t.Fatalf("%s: err = %v, want ENOTDIR", name, err)
		}
	}
	noFUSEOnDisk(t)
}

func TestWritePathForegroundDeadlineMapsToJukebox(t *testing.T) {
	f := newWritePathFixture(t)
	f.cl.mu.Lock()
	f.cl.writeErr = context.DeadlineExceeded
	f.cl.mu.Unlock()
	for name, call := range map[string]func() error{
		"rename":  func() error { return f.h.fsRename("f", "g") },
		"remove":  func() error { return f.h.fsRemove("f") },
		"mkdir":   func() error { return f.h.fsMkdirAll("new-dir", 0o755) },
		"symlink": func() error { return f.h.fsSymlink("target", "new-link") },
		"chmod": func() error {
			me, we := f.h.writeRoute()
			return f.h.engineChmod(me, we, "f", 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("error = %v, want retryable errFUSETimeout", err)
			}
		})
	}
}

func TestWritePathMkdirAllDanglingSymlinkIsExist(t *testing.T) {
	f := newWritePathFixture(t)
	if err := f.h.fsSymlink("missing-target", "dangling"); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsSymlink("../outside", "esc"); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"dangling", "dangling/sub", "esc", "esc/sub"} {
		if err := f.h.fsMkdirAll(rel, 0o755); !os.IsExist(err) {
			t.Errorf("fsMkdirAll(%q) = %v, want EEXIST", rel, err)
		}
	}
}

func TestWritePathRejectsRawDotSegmentsBeforeMutation(t *testing.T) {
	f := newWritePathFixture(t)
	cases := []struct {
		name string
		call func() error
	}{
		{"remove traversal", func() error { return f.h.fsRemove("f/nonexistent/..") }},
		{"remove trailing slash", func() error { return f.h.fsRemove("ne/x/") }},
		{"rename dot segment", func() error { return f.h.fsRename("a/.", "a_moved") }},
		{"symlink dotdot", func() error { return f.h.fsSymlink("t", "a/..") }},
	}
	for _, tc := range cases {
		if err := tc.call(); !errors.Is(err, syscall.EINVAL) {
			t.Errorf("%s: error = %v, want EINVAL", tc.name, err)
		}
	}
	for _, root := range []string{"", "/"} {
		if clean, err := writeRel(root, false); err != nil || clean != "" {
			t.Errorf("writeRel(%q, false) = %q, %v; want root empty path", root, clean, err)
		}
	}
	me, we := f.h.writeRoute()
	for _, rel := range []string{"f/nonexistent/..", "ne/x/", "a/.", "\x00"} {
		before := len(f.cl.opLog())
		if err := f.h.engineChmod(me, we, rel, 0o600); !errors.Is(err, syscall.EINVAL) {
			t.Errorf("engineChmod(%q) = %v, want EINVAL", rel, err)
		}
		if err := (&juiceChange{handler: f.h}).Chmod(rel, 0o600); !errors.Is(err, syscall.EINVAL) {
			t.Errorf("jc.Chmod(%q) = %v, want EINVAL", rel, err)
		}
		if got := len(f.cl.opLog()); got != before {
			t.Errorf("invalid chmod %q issued backend mutations: %d -> %d", rel, before, got)
		}
	}
	if !f.cl.has(1, "f") || !f.cl.has(11, "x") || !f.cl.has(1, "a") || f.cl.has(1, "a_moved") {
		t.Fatal("invalid paths changed the backend namespace")
	}
	noFUSEOnDisk(t)
}

func TestWritePathRetainedNamespaceWorkerOutlivesRPCDeadline(t *testing.T) {
	for _, kind := range []string{"rename", "remove"} {
		t.Run(kind, func(t *testing.T) {
			f := newWritePathFixture(t)
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			returned := make(chan error, 1)
			var once sync.Once
			f.cl.mu.Lock()
			f.cl.gate = func(ctx context.Context) error {
				once.Do(func() { entered <- struct{}{} })
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					returned <- ctx.Err()
					return ctx.Err()
				}
			}
			f.cl.mu.Unlock()

			// Seed the mirror so the retained worker must publish its backend result.
			if err := f.h.store.Insert(metadata.MakeEntry("f", false, 18, time.Now(), 20)); err != nil {
				t.Fatal(err)
			}
			if kind == "rename" {
				if err := f.h.store.Insert(metadata.MakeEntry("a", true, 0, time.Now(), 10)); err != nil {
					t.Fatal(err)
				}
			}

			jfs := f.jfs
			var firstErr error
			if kind == "rename" {
				firstErr = jfs.Rename("f", "a/g")
			} else {
				firstErr = jfs.Remove("f")
			}
			if !errors.Is(firstErr, errFUSETimeout) {
				t.Fatalf("first RPC error = %v, want errFUSETimeout", firstErr)
			}
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("engine mutation did not reach its gate")
			}
			// The retained worker's engine context must still be live after the
			// caller has received its bounded JUKEBOX response.
			select {
			case err := <-returned:
				t.Fatalf("engine context ended with the first RPC: %v", err)
			case <-time.After(25 * time.Millisecond):
			}
			close(release)
			waitForNamespaceIdle(t, f.h)

			if kind == "rename" {
				if f.cl.has(1, "f") || !f.cl.has(10, "g") || f.h.store.LookupByPath("f") != nil || f.h.store.LookupByPath("a/g") == nil {
					t.Fatal("late rename did not update backend and mirror")
				}
			} else if f.cl.has(1, "f") || f.h.store.LookupByPath("f") != nil {
				t.Fatal("late remove did not update backend and mirror")
			}
			before := len(f.cl.opLog())
			var replayErr error
			if kind == "rename" {
				replayErr = jfs.Rename("f", "a/g")
			} else {
				replayErr = jfs.Remove("f")
			}
			if replayErr != nil {
				t.Fatalf("late completion replay = %v", replayErr)
			}
			if got := len(f.cl.opLog()); got != before {
				t.Fatalf("replay issued another backend mutation: ops %d -> %d", before, got)
			}
		})
	}
}

func waitForNamespaceIdle(t *testing.T, h *JuiceMountHandler) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		h.namespace.mu.Lock()
		idle := len(h.namespace.active) == 0
		h.namespace.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("retained namespace worker did not finish")
}

func TestWritePathSymlinkNoFUSE(t *testing.T) {
	f := newWritePathFixture(t)
	if err := f.jfs.Symlink("some/target", "a/new"); err != nil {
		t.Fatal(err)
	}
	if id := f.cl.children[10]["new"]; id == 0 || f.cl.links[id] != "some/target" {
		t.Fatal("link not made with its target")
	}
	if err := f.jfs.Symlink("x", "a/new"); !os.IsExist(err) {
		t.Fatalf("existing name: err = %v, want exist", err)
	}
	for name, tc := range map[string]struct {
		link string
		want error
	}{"missing parent": {"nodir/l", syscall.ENOENT}, "file parent": {"f/l", syscall.ENOTDIR}} {
		if err := f.jfs.Symlink("x", tc.link); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	noFUSEOnDisk(t)
}

func TestWritePathChmodNoFUSE(t *testing.T) {
	f := newWritePathFixture(t)
	now := time.Now()
	for _, e := range []*metadata.Entry{metadata.MakeEntry("f", false, 18, now, 20), metadata.MakeEntry("lf", false, 1, now, 30)} {
		if err := f.h.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	jc := &juiceChange{handler: f.h}
	if err := jc.Chmod("f", 0o600); err != nil {
		t.Fatal(err)
	}
	if r := f.cl.lastSetAttr; r.Ino != 20 || r.Set != wire.SetAttrMode || r.Mode != 0o600 {
		t.Fatalf("setattr = %+v", r)
	}
	// The mirror calls the link a file: the volume knows better, and neither the
	// link nor its target changes. That is not "done".
	calls := len(f.cl.opLog())
	if err := jc.Chmod("lf", 0o640); !errors.Is(err, errIsLink) {
		t.Fatalf("a chmod of a link: %v", err)
	}
	if got := f.cl.opLog(); len(got) != calls {
		t.Fatalf("a chmod of a link changed the volume: %v", got[calls:])
	}
	noFUSEOnDisk(t)
}

func TestWritePathNeverReplaysAfterDispatch(t *testing.T) {
	f := newWritePathFixture(t)
	f.cl.mu.Lock()
	f.cl.writeErr = syscall.EIO
	f.cl.mu.Unlock()
	for _, fn := range []func() error{
		func() error { return f.jfs.Rename("f", "g") },
		func() error { return f.jfs.Symlink("x", "l") },
		func() error { return f.jfs.MkdirAll("m", 0o755) },
	} {
		if err := fn(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("err = %v, want EIO", err)
		}
	}
	ops := f.cl.opLog()
	if len(ops) != 3 || ops[0] != "rename" || ops[1] != "symlink" || ops[2] != "mkdir" {
		t.Fatalf("each mutation must be sent once, got %v", ops)
	}
}

// newDrainWritePathFixture is the fixture with a spool and drainer whose
// FUSE root does not exist; the mirror knows folder w (inode 60).
func newDrainWritePathFixture(t *testing.T) (*writePathFixture, *SpoolStore, *Drainer) {
	t.Helper()
	useSpoolFixtureMutationBound(t)
	f := newWritePathFixture(t)
	if err := metadata.InitSpoolSchema(f.h.store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(f.h.store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	drainer, err := NewDrainer(spool, DrainerConfig{FuseRoot: noFUSERoot})
	if err != nil {
		t.Fatal(err)
	}
	f.h.SetSpool(spool, drainer)
	t.Cleanup(func() { drainer.Stop(5 * time.Second) })
	if err := f.h.store.Insert(metadata.MakeEntry("w", true, 0, time.Now(), 60)); err != nil {
		t.Fatal(err)
	}
	return f, spool, drainer
}

func TestWritePathDeferredSymlinksNoFUSE(t *testing.T) {
	f, spool, drainer := newDrainWritePathFixture(t)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	for link, target := range map[string]string{"w/l1": "t1", "fresh/dir/l2": "t2"} {
		if err := f.jfs.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
	}
	pin.SetOffline(false)
	// A plain folder stands where the mount should be: the mount gate refuses
	// every FUSE write, but the engine writes no mount, so it must not stop these.
	pin.SetFUSEIdentityPath(t.TempDir())
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if pin.FUSEIdentityOK() {
		t.Skip("the identity gate is off in this environment")
	}
	if drainer.materializePendingSymlinks() {
		t.Fatal("a link is left")
	}
	for _, c := range []struct {
		parent uint64
		name   string
		target string
	}{{60, "l1", "t1"}} {
		if id := f.cl.children[c.parent][c.name]; id == 0 || f.cl.links[id] != c.target {
			t.Fatalf("link %s not on the volume", c.name)
		}
	}
	fresh := f.cl.children[1]["fresh"]
	if dir := f.cl.children[fresh]["dir"]; dir == 0 || f.cl.links[f.cl.children[dir]["l2"]] != "t2" {
		t.Fatal("the missing parents of l2 were not made over the engine")
	}
	if rows, _ := spool.Meta().ListPendingSymlinks(); len(rows) != 0 {
		t.Fatalf("%d pending rows left", len(rows))
	}
	noFUSEOnDisk(t)
}

// The control fake's folders live in a scratch directory: the drain under test
// uses it for reserved numbers only.
func TestWritePathSpooledMkdirNoFUSE(t *testing.T) {
	f, _, drainer := newDrainWritePathFixture(t)
	fake := newFakeJuiceFSControl(t, t.TempDir())
	if drainer.dirInodes == nil {
		t.Fatal("spooled mkdir is not wired")
	}
	// This test plays the mount's control file, so it takes the engine off the
	// control client (SetSpool gives it the engine).
	drainer.dirInodes.ctl.eng = nil
	drainer.dirInodes.ctl.testExchange = fake.exchange
	if err := f.jfs.MkdirAll("w/restart", 0o755); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.reserved = map[uint64]bool{} // the numbers are void: the plain mkdir runs
	fake.mu.Unlock()
	if drainer.materializePendingDirs() {
		t.Fatal("folder not created")
	}
	if !f.cl.has(60, "restart") {
		t.Fatal("the pending folder was not made over the engine")
	}
	if row := f.h.store.LookupByPath("w/restart"); row == nil || row.LocalOnly {
		t.Fatalf("mirror row after the drain: %+v", row)
	}
	// A parent the volume lost is made again, over the engine too.
	f.cl.mu.Lock()
	delete(f.cl.children[1], "w")
	f.cl.mu.Unlock()
	rt := drainer.nsRoute()
	if _, err := drainer.parentInodeFromMount(rt, "w"); err != nil || rt.we == nil {
		t.Fatalf("parentInodeFromMount = %v (route %v)", err, rt.we != nil)
	}
	if !f.cl.has(1, "w") {
		t.Fatal("the lost parent was not made over the engine")
	}
	noFUSEOnDisk(t)
}

func TestDirectWritePathConflictCandidateUsesEngineLstat(t *testing.T) {
	f, spool, _ := newDrainWritePathFixture(t)
	drainConflictHost = func() string { return "review" }
	drainConflictNow = func() time.Time { return time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { drainConflictHost, drainConflictNow = defaultConflictHost, time.Now })
	const pending = "w/pending"
	if err := spool.addPendingDir(pending, 900); err != nil {
		t.Fatal(err)
	}
	if err := f.h.store.Insert(metadata.MakeEntry(pending, true, 0, time.Now(), 900)); err != nil {
		t.Fatal(err)
	}
	one := conflictFolderPath(pending, "review", time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC), 1)
	two := conflictFolderPath(pending, "review", time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC), 2)
	if _, err := f.cl.Mkdir(context.Background(), 60, filepath.Base(one), 0o755, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(f.h.fusePath, one)); !os.IsNotExist(err) {
		t.Fatalf("conflict candidate unexpectedly exists on FUSE path: %v", err)
	}
	got, err := f.h.resolvePendingDirNameTaken(pending)
	if err != nil {
		t.Fatal(err)
	}
	if got != two {
		t.Fatalf("conflict destination = %q, want candidate 2 %q", got, two)
	}
	if !f.cl.has(60, filepath.Base(one)) || f.cl.has(60, filepath.Base(two)) {
		t.Fatal("candidate probing collided with or mutated the existing backend name")
	}
	noFUSEOnDisk(t)
}

func TestHybridWritePathCapturedRouteKeepsIdentityGateAfterDoorDrop(t *testing.T) {
	root := t.TempDir()
	cl := newMutClient()
	door := &hDoor{}
	door.setClient(cl)
	he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true))
	t.Cleanup(func() { _ = he.Close() })
	h := NewHandler(newMetaPathStore(t), root, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	if err := metadata.InitSpoolSchema(h.store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(h.store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	drainer, err := NewDrainer(spool, DrainerConfig{FuseRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, drainer)
	t.Cleanup(func() { drainer.Stop(5 * time.Second) })
	if err := h.store.Insert(metadata.MakeEntry("parent", true, 0, time.Now(), 60)); err != nil {
		t.Fatal(err)
	}
	badIdentity := t.TempDir()
	pin.SetFUSEIdentityPath(badIdentity)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if pin.FUSEIdentityOK() {
		t.Skip("the identity gate cannot be armed in this environment")
	}
	rt := drainer.nsRoute()
	if rt.we == nil || rt.me == nil {
		t.Fatal("expected a captured HybridEngine route")
	}
	door.setClient(nil)
	if _, err := drainer.parentInodeFromMount(rt, "parent/child"); !errors.Is(err, pin.ErrFUSEIdentityGate) {
		t.Fatalf("parentInodeFromMount after door drop = %v, want FUSE identity gate", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "parent")); !os.IsNotExist(err) {
		t.Fatalf("identity-gated lookup created a plain mountpoint path: %v", err)
	}
}

// ---- HybridEngine (JM_ENGINE=writes) ----------------------------------------

func newHybridWriteFixture(t *testing.T, opts ...HybridEngineOption) (*JuiceMountHandler, *mutClient, string) {
	t.Helper()
	root := t.TempDir()
	writeEngineFile(t, root, "mountonly", []byte("fuse!"))
	cl := newMutClient()
	door := &hDoor{}
	door.setClient(cl)
	he := newHybridEngine(NewFUSEEngine(root), door, opts...)
	t.Cleanup(func() { _ = he.Close() })
	h := NewHandler(newMetaPathStore(t), root, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	return h, cl, root
}

func TestWritePathHybridRoutesOverTheDoor(t *testing.T) {
	h, cl, root := newHybridWriteFixture(t, WithMetaOverDoor(true), WithWritesOverDoor(true))
	jfs := &juiceFS{handler: h}
	if err := jfs.Rename("f", "g"); err != nil {
		t.Fatal(err)
	}
	if err := jfs.MkdirAll("door/made", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Symlink("t", "door/ln"); err != nil {
		t.Fatal(err)
	}
	if err := jfs.RemoveDirectory("a"); err != nil {
		t.Fatal(err)
	}
	if cl.has(1, "f") || !cl.has(1, "g") || !cl.has(1, "door") || cl.has(1, "a") {
		t.Fatal("the door's volume did not change")
	}
	ents, err := os.ReadDir(root)
	if err != nil || len(ents) != 1 || ents[0].Name() != "mountonly" {
		t.Fatalf("the mount must be untouched: %v %v", ents, err)
	}
}

func TestWritePathHybridWritesOffKeepsFUSE(t *testing.T) {
	h, cl, root := newHybridWriteFixture(t, WithMetaOverDoor(true))
	jfs := &juiceFS{handler: h}
	if err := jfs.MkdirAll("onmount/deep", 0o755); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(filepath.Join(root, "onmount/deep")); err != nil || !fi.IsDir() {
		t.Fatalf("the folder must be on the mount: %v", err)
	}
	if ops := cl.opLog(); len(ops) != 0 {
		t.Fatalf("writes over the door are off, yet the helper saw %v", ops)
	}
}

// A door that refuses an op unrun (ENOSYS) hands it to the FUSE engine, which
// must see the volume root as the mount's own: its inode need not be 1.
func TestWritePathHybridFallbackOnTheRootOfAnyInode(t *testing.T) {
	h, cl, root := newHybridWriteFixture(t, WithMetaOverDoor(true), WithWritesOverDoor(true))
	if inoOf(t, root) == directRootInode {
		t.Skip("the temp dir has inode 1")
	}
	cl.mu.Lock()
	cl.writeErr = syscall.ENOSYS
	cl.mu.Unlock()
	jfs := &juiceFS{handler: h}
	if err := jfs.MkdirAll("viafuse/deep", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Symlink("mountonly", "ln"); err != nil {
		t.Fatal(err)
	}
	if got, err := os.Readlink(filepath.Join(root, "ln")); err != nil || got != "mountonly" {
		t.Fatalf("symlink on the mount = %q, %v", got, err)
	}
}

func TestHybridEngineWriteFallbackNamesTheMountRoot(t *testing.T) {
	root := t.TempDir()
	if inoOf(t, root) == directRootInode {
		t.Skip("the temp dir has inode 1")
	}
	writeEngineFile(t, root, "file", []byte("x"))
	he := newHybridEngine(NewFUSEEngine(root), nil, WithMetaOverDoor(true), WithWritesOverDoor(true)) // no door: every op falls back
	t.Cleanup(func() { _ = he.Close() })
	ctx := context.Background()
	rootRef := NodeRef{Ino: directRootInode}
	if _, err := he.Mkdir(ctx, rootRef, "dir", 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if _, err := he.Symlink(ctx, rootRef, "ln", "file"); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	fileRef := NodeRef{Ino: inoOf(t, filepath.Join(root, "file")), RelPath: "file"}
	if _, err := he.Link(ctx, fileRef, rootRef, "hard"); err != nil {
		t.Fatalf("Link: %v", err)
	}
	if err := he.Rename(ctx, rootRef, "hard", rootRef, "hard2", 0); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := he.SetAttr(ctx, rootRef, EngineSetAttr{Set: wire.SetAttrMode, Mode: 0o750}); err != nil {
		t.Fatalf("SetAttr on the root: %v", err)
	}
	h, _, err := he.Create(ctx, rootRef, "created", 0o644, 0)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	_ = h.Close()
	if err := he.Unlink(ctx, rootRef, "hard2"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if err := he.Rmdir(ctx, rootRef, "dir"); err != nil {
		t.Fatalf("Rmdir: %v", err)
	}
}
