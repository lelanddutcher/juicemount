package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

type drainControlDClient struct {
	*dClient
	calls        []uint32
	controlErr   error
	controlReply []byte
}

func (c *drainControlDClient) Control(_ context.Context, cmd uint32, _ []byte) ([]byte, error) {
	c.calls = append(c.calls, cmd)
	if c.controlErr != nil || c.controlReply != nil {
		return c.controlReply, c.controlErr
	}
	switch cmd {
	case jfsMsgReserveInodes:
		reply := make([]byte, 13)
		binary.BigEndian.PutUint64(reply[1:9], 41)
		binary.BigEndian.PutUint32(reply[9:13], 2)
		return reply, nil
	case jfsMsgMkdirInode:
		return []byte{0}, nil
	case jfsMsgReleaseInodes:
		reply := make([]byte, 5)
		binary.BigEndian.PutUint32(reply[1:], 2)
		return reply, nil
	default:
		return nil, syscall.ENOSYS
	}
}

func (c *drainControlDClient) ControlBulk(_ context.Context, cmd uint32, _ []byte) ([]byte, error) {
	c.calls = append(c.calls, cmd)
	if c.controlErr != nil || c.controlReply != nil {
		return c.controlReply, c.controlErr
	}
	if cmd != jfsMsgCreateFiles {
		return nil, syscall.ENOSYS
	}
	reply := make([]byte, 13)
	reply[0] = jfsCreateFilesReplyMarker
	binary.BigEndian.PutUint16(reply[2:4], 1)
	binary.BigEndian.PutUint64(reply[5:13], 99)
	return reply, nil
}

func TestDrainEngineControlShortRepliesAndUnsupported(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply []byte
		err   error
		want  error
	}{
		{"empty", []byte{}, nil, io.ErrUnexpectedEOF},
		{"truncated", []byte{0, 1, 2}, nil, io.ErrUnexpectedEOF},
		{"unsupported", nil, syscall.ENOSYS, errControlUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := &drainControlDClient{dClient: newDClient(), controlReply: tc.reply, controlErr: tc.err}
			e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = e.Close() })
			ctl := newEngineJFSControl("/absent", e)
			_, _, err := ctl.reserveInodes(1)
			if !errors.Is(err, tc.want) {
				t.Fatalf("reserveInodes error = %v, want %v", err, tc.want)
			}
			if err := ctl.mkdirInode(1, "x", 0o755, 2); err == nil && (tc.err != nil || len(tc.reply) == 0) {
				t.Fatal("mkdirInode accepted short/unsupported reply")
			}
			if _, err := ctl.releaseInodes(1, 1, time.Second); err == nil {
				t.Fatal("releaseInodes accepted short/unsupported reply")
			}
			if _, err := ctl.createFiles([]jfsNewFile{{parent: 1, name: "x", data: []byte("x")}}); err == nil {
				t.Fatal("createFiles accepted short/unsupported reply")
			}
		})
	}
}

func TestDrainControlUsesEngine(t *testing.T) {
	cl := &drainControlDClient{dClient: newDClient()}
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	ctl := newEngineJFSControl(filepath.Join(t.TempDir(), "absent-mount"), e)
	if !ctl.controlFileReachable() {
		t.Fatal("engine control should be reachable without a .control file")
	}
	if first, count, err := ctl.reserveInodes(2); err != nil || first != 41 || count != 2 {
		t.Fatalf("reserveInodes = %d, %d, %v", first, count, err)
	}
	if err := ctl.mkdirInode(1, "folder", 0o755, 41); err != nil {
		t.Fatalf("mkdirInode: %v", err)
	}
	if count, err := ctl.releaseInodes(41, 2, time.Second); err != nil || count != 2 {
		t.Fatalf("releaseInodes = %d, %v", count, err)
	}
	created, err := ctl.createFiles([]jfsNewFile{{parent: 1, name: "file", mode: 0o644}})
	if err != nil || len(created) != 1 || created[0].ino != 99 {
		t.Fatalf("createFiles = %+v, %v", created, err)
	}
	want := []uint32{1101, 1102, 1103, 1104}
	if len(cl.calls) != len(want) {
		t.Fatalf("control opcodes = %v, want %v", cl.calls, want)
	}
	for i := range want {
		if cl.calls[i] != want[i] {
			t.Fatalf("control opcodes = %v, want %v", cl.calls, want)
		}
	}
	if _, err := os.Stat(ctl.root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("control path touched: %v", err)
	}
}

func TestDrainEngineRelRejectsRawTraversal(t *testing.T) {
	d := &Drainer{fuseRoot: "/mnt/jfs"}
	for _, name := range []string{"/mnt/jfs/a/../b", "/mnt/jfs/file/"} {
		if got, err := d.engineRel(name); err == nil {
			t.Errorf("engineRel(%q) = %q, want EINVAL", name, got)
		}
	}
	d = &Drainer{fuseRoot: "mnt/jfs"}
	if got, err := d.engineRel("mnt/jfs/a"); err != nil || got != "a" {
		t.Errorf("relative root engineRel = %q, %v", got, err)
	}
	d = &Drainer{}
	if got, err := d.engineRel("/dir/file"); err != nil || got != "dir/file" {
		t.Errorf("empty root engineRel = %q, %v", got, err)
	}
}

func TestDrainDirectReadUsesEngineAndRejectsSymlink(t *testing.T) {
	cl := newDClient()
	engine := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = engine.Close() })
	root := filepath.Join(t.TempDir(), "nonexistent", "must-not-touch")
	h := NewHandler(newMetaPathStore(t), root, WithEngine(engine))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	d := &Drainer{ns: h, fuseRoot: root}
	rt := d.nsRoute()
	if !rt.active() {
		t.Fatal("DirectEngine route is inactive")
	}
	if fi, err := d.nsRootStat(rt); err != nil || !fi.IsDir() {
		t.Fatalf("engine root stat = %v, %v", fi, err)
	}
	f, err := d.openPublished(rt, "file")
	if err != nil {
		t.Fatalf("openPublished: %v", err)
	}
	got := make([]byte, len("hello direct world"))
	if n, err := f.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatalf("ReadAt: %v", err)
	} else if n != len(got) || !bytes.Equal(got, []byte("hello direct world")) {
		t.Fatalf("ReadAt = %q (%d)", got, n)
	}
	_ = f.Close()
	if _, err := d.nsOpenRead(rt, "sym"); !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("symlink open = %v, want ELOOP", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot was touched: Lstat(%q) = %v", root, err)
	}
}

func TestDrainDerivClobberUsesDirectEngine(t *testing.T) {
	cl := newDClient()
	cl.mu.Lock()
	cl.children = map[uint64]map[string]uint64{
		1: {".juicemount": 40}, 40: {"derivatives": 41}, 41: {"1": 42}, 42: {"waveform.json": 20},
	}
	cl.attrs[40] = wire.Attr{Inode: 40, Type: 2, Mode: 0o755}
	cl.attrs[41] = wire.Attr{Inode: 41, Type: 2, Mode: 0o755}
	cl.attrs[42] = wire.Attr{Inode: 42, Type: 2, Mode: 0o755}
	file := cl.attrs[20]
	file.Uid = 0
	cl.attrs[20] = file
	cl.mu.Unlock()
	engine := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = engine.Close() })
	root := filepath.Join(t.TempDir(), "must-not-touch")
	h := NewHandler(newMetaPathStore(t), root, WithEngine(engine))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	d := &Drainer{ns: h, fuseRoot: root}
	rt := d.nsRoute()
	oldUID := derivClobberEUID
	derivClobberEUID = func() int { return 501 }
	t.Cleanup(func() { derivClobberEUID = oldUID })
	const rel = ".juicemount/derivatives/1/waveform.json"
	var clash *errDerivClobber
	if err := d.checkDerivClobberRoute(rt, rel, rel, "", 22); !errors.As(err, &clash) {
		t.Fatalf("checkDerivClobberRoute = %v, want cross-owner collision", err)
	}
	cl.mu.Lock()
	cl.writeErr = syscall.EBUSY
	cl.mu.Unlock()
	if err := d.prepareDerivOverwriteRoute(rt, rel, filepath.Join(root, rel)); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("prepareDerivOverwriteRoute = %v, want EBUSY from engine unlink", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot was touched: Lstat(%q) = %v", root, err)
	}
}

func TestDrainDispatcherMaterializesQueuedNamesWithoutFUSEIdentity(t *testing.T) {
	f := newPubDirectFixture(t, noFUSERoot)
	spool, drainer := f.spool, f.drainer
	if drainer.dirInodes == nil || drainer.dirInodes.ctl.eng != f.h.engine || drainer.direct == nil || drainer.direct.ctl.eng != f.h.engine {
		t.Fatal("SetSpool did not attach the handler engine to both control channels")
	}
	// The folder uses a synthetic inode, so materialization takes Engine.Mkdir
	// and does not need the mount's reserved-inode control path in this test.
	drainer.dirInodes = nil
	drainer.direct = nil // exercise the staged WriteEngine path for the queued file
	ino := f.h.nextSyntheticInode()
	if err := spool.addPendingDir("w/queued", ino); err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry("w/queued", true, 0, time.Now(), ino)
	e.LocalOnly = true
	if err := f.h.store.Insert(e); err != nil {
		t.Fatal(err)
	}
	if err := spool.Meta().PutPendingSymlink("w/queued/link", "target"); err != nil {
		t.Fatal(err)
	}
	file := f.createSpooledFile(t, "w/file", []byte("spooled"), 0o644)
	plain := t.TempDir()
	pin.SetFUSEIdentityPath(plain)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if pin.FUSEIdentityOK() {
		t.Skip("identity gate cannot be armed in this environment")
	}
	drainer.Start()
	if !pollUntil(t, 3*time.Second, func() bool {
		dirs, _ := spool.Meta().ListPendingDirs()
		links, _ := spool.Meta().ListPendingSymlinks()
		row, _ := spool.Meta().Get(file.ID())
		return len(dirs) == 0 && len(links) == 0 && row != nil && row.DrainState == metadata.DrainDone
	}) {
		t.Fatal("dispatcher did not materialize the queued directory, symlink, and spooled file")
	}
	if !f.cl.has(60, "queued") {
		t.Fatal("queued directory was not created by Engine.Mkdir")
	}
	dir := f.cl.children[60]["queued"]
	link := f.cl.children[dir]["link"]
	if link == 0 || f.cl.links[link] != "target" {
		t.Fatal("queued symlink was not created by Engine.Symlink")
	}
	if got, ok := f.cl.fileBytes("w/file"); !ok || string(got) != "spooled" {
		t.Fatalf("queued file bytes ok=%v got=%q, want spooled", ok, got)
	}
	if len(f.cl.opLog()) < 3 {
		t.Fatalf("engine mutations = %v", f.cl.opLog())
	}
	noFUSEOnDisk(t)
}

// ---- Round-1 review regressions ---------------------------------------------

// ctlMutClient is a mutating helper that also answers the folder/file control
// messages. refuse makes every message answer ENOSYS, as an older door does.
type ctlMutClient struct {
	*mutClient
	refuse bool
	calls  []uint32
}

func (c *ctlMutClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	c.mu.Lock()
	c.calls = append(c.calls, cmd)
	refuse := c.refuse
	c.mu.Unlock()
	if refuse {
		return nil, syscall.ENOSYS
	}
	return (&drainControlDClient{dClient: c.dClient}).Control(ctx, cmd, p)
}

func (c *ctlMutClient) ControlBulk(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	c.mu.Lock()
	c.calls = append(c.calls, cmd)
	refuse := c.refuse
	c.mu.Unlock()
	if refuse {
		return nil, syscall.ENOSYS
	}
	return (&drainControlDClient{dClient: c.dClient}).ControlBulk(ctx, cmd, p)
}

func (c *ctlMutClient) seen() []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint32(nil), c.calls...)
}

func newCtlHybrid(t *testing.T, root string, refuse bool) (*HybridEngine, *ctlMutClient) {
	t.Helper()
	cl := &ctlMutClient{mutClient: newMutClient(), refuse: refuse}
	door := &hDoor{}
	door.setClient(cl)
	he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
	t.Cleanup(func() { _ = he.Close() })
	return he, cl
}

func newWiredDrainer(t *testing.T, eng Engine, root string) *Drainer {
	t.Helper()
	h := NewHandler(newMetaPathStore(t), root, WithEngine(eng))
	t.Cleanup(func() { h.StopHandler() })
	if err := metadata.InitSpoolSchema(h.store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(h.store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDrainer(spool, DrainerConfig{FuseRoot: root, Engine: eng})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, d) // the production order: NewDrainer first, then SetSpool
	return d
}

func TestDrainProductionWiringSendsControlOverEngine(t *testing.T) {
	for _, mode := range []string{"direct-no-mount", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			var eng Engine
			var calls func() []uint32
			root := ""
			if mode == "direct-no-mount" {
				cl := &ctlMutClient{mutClient: newMutClient()}
				e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
				t.Cleanup(func() { _ = e.Close() })
				eng, calls = e, cl.seen
			} else {
				root = t.TempDir()
				he, cl := newCtlHybrid(t, root, false)
				eng, calls = he, cl.seen
			}
			d := newWiredDrainer(t, eng, root)
			if d.dirInodes == nil || d.direct == nil || d.dirInodes.ctl.eng != eng || d.direct.ctl.eng != eng {
				t.Fatal("production wiring left a control channel off the engine")
			}
			if root != "" && d.dirInodes.ctl == sharedJFSControl(root) {
				t.Fatal("the shared FUSE control client was given to the engine path")
			}
			ctl := d.dirInodes.ctl
			if _, _, err := ctl.reserveInodes(2); err != nil {
				t.Fatalf("reserve: %v", err)
			}
			if err := ctl.mkdirInode(1, "x", 0o755, 41); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if _, err := ctl.releaseInodes(41, 2, time.Second); err != nil {
				t.Fatalf("release: %v", err)
			}
			if _, err := d.direct.ctl.createFiles([]jfsNewFile{{parent: 1, name: "f", data: []byte("x")}}); err != nil {
				t.Fatalf("create: %v", err)
			}
			if _, ok := d.dirInodes.take(time.Second); !ok {
				t.Fatal("pool did not reserve over the engine")
			}
			d.Stop(5 * time.Second)
			want := map[uint32]bool{jfsMsgReserveInodes: false, jfsMsgMkdirInode: false, jfsMsgReleaseInodes: false, jfsMsgCreateFiles: false}
			var releases int
			for _, c := range calls() {
				want[c] = true
				if c == jfsMsgReleaseInodes {
					releases++
				}
			}
			for c, ok := range want {
				if !ok {
					t.Errorf("message %d never went over Engine.Control", c)
				}
			}
			if releases < 2 {
				t.Errorf("Stop did not release the pool over Engine.Control (releases=%d)", releases)
			}
		})
	}
}

func TestDrainHybridDoorENOSYSFallsBackWithoutRecursion(t *testing.T) {
	root := t.TempDir()
	he, cl := newCtlHybrid(t, root, true)
	var fuseSeen []uint32
	sharedJFSControl(root).testExchange = func(msg []byte, _ int) ([]byte, error) {
		fuseSeen = append(fuseSeen, binary.BigEndian.Uint32(msg[:4]))
		if binary.BigEndian.Uint32(msg[:4]) == jfsMsgCreateFiles {
			return []byte{byte(syscall.EINVAL)}, nil // an older juicefs: one errno byte
		}
		reply := make([]byte, 13)
		binary.BigEndian.PutUint64(reply[1:], 41)
		binary.BigEndian.PutUint32(reply[9:], 2)
		return reply, nil
	}
	t.Cleanup(func() { sharedJFSControl(root).testExchange = nil })
	ctl := newEngineJFSControl(root, he)
	if _, n, err := ctl.reserveInodes(2); err != nil || n != 2 {
		t.Fatalf("reserveInodes after door ENOSYS = %d, %v", n, err)
	}
	var refused *errCreateFilesRefused
	if _, err := ctl.createFiles([]jfsNewFile{{parent: 1, name: "f", data: []byte("x")}}); !errors.As(err, &refused) {
		t.Fatalf("createFiles = %v, want a clean refusal", err)
	}
	if len(cl.seen()) < 2 || len(fuseSeen) < 2 {
		t.Fatalf("door saw %v, FUSE control saw %v", cl.seen(), fuseSeen)
	}
}

func TestDrainWaveformFinerReadsExistingThroughEngine(t *testing.T) {
	waveform := func(length, spp int) []byte {
		return []byte(fmt.Sprintf(`{"version":2,"channels":1,"sample_rate":48000,"samples_per_pixel":%d,"bits":8,"length":%d,"data":[0,0]}`, spp, length))
	}
	cl := newDClient()
	cl.mu.Lock()
	cl.children = map[uint64]map[string]uint64{1: {".juicemount": 40}, 40: {"derivatives": 41}, 41: {"1": 42}, 42: {"waveform.json": 20}}
	for _, ino := range []uint64{40, 41, 42} {
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 2, Mode: 0o755}
	}
	coarse := waveform(100, 4096)
	cl.data[20] = coarse
	a := cl.attrs[20]
	a.Uid, a.Size = 0, uint64(len(coarse))
	cl.attrs[20] = a
	cl.mu.Unlock()
	engine := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = engine.Close() })
	root := filepath.Join(t.TempDir(), "must-not-touch")
	h := NewHandler(newMetaPathStore(t), root, WithEngine(engine))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	oldUID := derivClobberEUID
	derivClobberEUID = func() int { return 501 }
	t.Cleanup(func() { derivClobberEUID = oldUID })
	d := &Drainer{ns: h, fuseRoot: root}
	rt := d.nsRoute()
	const rel = ".juicemount/derivatives/1/waveform.json"
	incoming := func(length, spp int) string {
		p := filepath.Join(t.TempDir(), "in.json")
		if err := os.WriteFile(p, waveform(length, spp), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := d.checkDerivClobberRoute(rt, rel, filepath.Join(root, rel), incoming(200, 2048), 100); err != nil {
		t.Fatalf("finer incoming waveform refused: %v", err)
	}
	var clash *errDerivClobber
	if err := d.checkDerivClobberRoute(rt, rel, filepath.Join(root, rel), incoming(50, 8192), 100); !errors.As(err, &clash) {
		t.Fatalf("coarser incoming waveform = %v, want refusal", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot was touched: %v", err)
	}
}

func TestDrainEngineRelAndOpenReadEdges(t *testing.T) {
	d := &Drainer{fuseRoot: "/mnt/jfs"}
	for _, name := range []string{"/mnt/jfs/a/..", "/mnt/jfs/a/./..", "/mnt/jfs/a\x00b", "/other/file", "."} {
		if got, err := d.engineRel(name); err == nil {
			t.Errorf("engineRel(%q) = %q, want EINVAL", name, got)
		}
	}
	if got, err := d.engineRel("/mnt/jfs/dir/file"); err != nil || got != "dir/file" {
		t.Errorf("engineRel(abs) = %q, %v", got, err)
	}
	if got := d.backendPath("dir/file"); got != "/mnt/jfs/dir/file" {
		t.Errorf("backendPath = %q", got)
	}
	rel := &Drainer{fuseRoot: "mnt/jfs"}
	if got := rel.backendPath("dir/file"); got != "mnt/jfs/dir/file" {
		t.Errorf("relative-root backendPath = %q (double join?)", got)
	}
	cl := newDClient()
	cl.mu.Lock()
	cl.children[1]["zero"] = 0
	cl.attrs[0] = wire.Attr{Inode: 0, Type: 1, Mode: 0o644, Nlink: 1}
	cl.mu.Unlock()
	engine := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = engine.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(engine))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	dd := &Drainer{ns: h, fuseRoot: noFUSERoot}
	if f, err := dd.nsOpenRead(dd.nsRoute(), "zero"); err == nil {
		_ = f.Close()
		t.Fatal("a reference without an inode was opened")
	}
}

// newHybridDrainer is a drainer whose FUSE root is a plain folder holding w/,
// with a HybridEngine route (meta and writes over a door whose stat shows no
// device number, as the real door's).
func newHybridDrainer(t *testing.T) (*SpoolStore, *Drainer) {
	t.Helper()
	spool, d := newTestDrainer(t, DrainerConfig{})
	if err := os.MkdirAll(filepath.Join(d.fuseRoot, "w"), 0o755); err != nil {
		t.Fatal(err)
	}
	he, _ := newCtlHybrid(t, d.fuseRoot, false)
	h := NewHandler(newMetaPathStore(t), d.fuseRoot, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	d.ns = h
	if !d.nsRoute().active() {
		t.Fatal("hybrid route inactive")
	}
	return spool, d
}

func TestDrainHybridStagedDrainCompletesWithDoorRootDevZero(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	spool, d := newTestDrainer(t, DrainerConfig{})
	if err := os.MkdirAll(filepath.Join(d.fuseRoot, "w"), 0o755); err != nil {
		t.Fatal(err)
	}
	cl := newPubDoorClient()
	door := &hDoor{}
	door.setClient(cl)
	he := newHybridEngine(NewFUSEEngine(d.fuseRoot), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
	t.Cleanup(func() { _ = he.Close() })
	h := NewHandler(newMetaPathStore(t), d.fuseRoot, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	d.ns = h
	payload := patternedPayload(4096, 3)
	e := writeSpoolEntry(t, spool, "w/staged.bin", payload)
	drainOnce(t, d)
	got, ok := cl.fileBytes("w/staged.bin")
	if !ok || !bytes.Equal(got, payload) {
		t.Fatalf("door dest: ok=%v len=%d want=%d", ok, len(got), len(payload))
	}
	if row, _ := spool.Meta().Get(e.ID()); row == nil || row.DrainState != metadata.DrainDone {
		t.Fatalf("row %+v, want done (the door's Dev 0 must not abandon the copy)", row)
	}
}

func TestDrainHybridDirectPublishCompletes(t *testing.T) {
	for _, tc := range []struct{ name, nfsPath, dir string }{
		{"folder", "w/notes.xmp", "w"},
		{"volume root", "root.xmp", ""}, // its parent is the root: no "stat parent: invalid argument"
	} {
		t.Run(tc.name, func(t *testing.T) {
			spool, d := newHybridDrainer(t)
			fake := withFakeCreateFiles(t, d)
			var st syscall.Stat_t
			if err := syscall.Stat(filepath.Join(d.fuseRoot, tc.dir), &st); err != nil {
				t.Fatal(err)
			}
			// The fake door's folder numbers are its own; the fake juicefs finds the
			// real folder by the number the FUSE mount shows.
			send := d.direct.send
			d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) {
				for i := range files {
					files[i].parent = uint64(st.Ino)
				}
				return send(files)
			}
			e := writeSpoolEntry(t, spool, tc.nfsPath, patternedPayload(2048, 5))
			drainOnce(t, d)
			if fake.count() != 1 {
				t.Fatalf("%d direct messages, want 1", fake.count())
			}
			row, _ := spool.Meta().Get(e.ID())
			if row == nil || row.DrainState != metadata.DrainDone {
				t.Fatalf("row %+v, want done (no hold, no mirror conflict on Dev 0)", row)
			}
			if n := d.Metrics().DrainsDirect.Load(); n != 1 {
				t.Fatalf("direct drains %d, want 1", n)
			}
		})
	}
}

func TestDrainDirectEngineCompletesWithoutMount(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	cl := newPubDoorClient()
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	h := NewHandler(newMetaPathStore(t), "", WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	d.ns, d.fuseRoot = h, ""
	entry := writeSpoolEntry(t, spool, "f", []byte("hello direct world"))
	if ok, err := spool.Meta().MarkDraining(entry.ID()); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	r, err := spool.Meta().Get(entry.ID())
	if err != nil {
		t.Fatal(err)
	}
	d.finishPublished(d.nsRoute(), r, "f", 20, 0, time.Now(), []byte("hello direct world"), &drainPhases{})
	if row, _ := spool.Meta().Get(entry.ID()); row == nil || row.DrainState != metadata.DrainDone {
		t.Fatalf("row = %+v, want done", row)
	}
	if n := d.Metrics().DrainsDirect.Load(); n != 1 {
		t.Fatalf("direct drains = %d, want 1", n)
	}
	if open := cl.openCount(); open != 0 {
		t.Fatalf("leaked handles: %d", open)
	}
}

// ---- Round-2 review regressions ---------------------------------------------

func TestDrainDirectEngineWithFuseRootNeverTouchesDisk(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	cl := newPubDoorClient()
	payload := []byte("hello held world")
	a := cl.add(60, "held.bin", wire.Attr{Type: 1, Mode: 0o644, Nlink: 1, Size: uint64(len(payload))})
	cl.data[a.Inode] = payload
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	root := filepath.Join(t.TempDir(), "nonexistent-must-not-touch")
	h := NewHandler(newMetaPathStore(t), root, WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	d.ns, d.fuseRoot, d.dirInodes = h, root, nil
	d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) { return []jfsCreated{{ino: a.Inode}}, nil }
	entry := writeSpoolEntry(t, spool, "w/held.bin", payload)
	if ok, err := spool.Meta().MarkDraining(entry.ID()); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	row, err := spool.Meta().Get(entry.ID())
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(entry.SpoolFilePath())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	start := time.Now()
	if !d.drainDirect(d.nsRoute(), row, src, filepath.Join(root, "w/held.bin"), time.Time{}, false, &drainPhases{}) {
		t.Fatal("drainDirect fell back to a stage")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("drainDirect spun %v", time.Since(start))
	}
	if got, _ := spool.Meta().Get(entry.ID()); got == nil || got.DrainState != metadata.DrainDone {
		t.Fatalf("row = %+v, want done", got)
	}
	if n := d.Metrics().DrainsDirect.Load(); n != 1 {
		t.Fatalf("direct drains = %d, want 1", n)
	}
	if open := cl.openCount(); open != 0 {
		t.Fatalf("leaked handles: %d", open)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot was touched: %v", err)
	}
}

func TestDrainEngineControlGatesWithoutADoor(t *testing.T) {
	t.Run("direct engine, door gone, no mount", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		decoy := filepath.Join(dir, ".control")
		if err := os.WriteFile(decoy, []byte("decoy"), 0o600); err != nil {
			t.Fatal(err)
		}
		src := newDSource(&ctlMutClient{mutClient: newMutClient()}, enginehost.Status{State: enginehost.StateReady})
		e := newDirectEngine(src)
		t.Cleanup(func() { _ = e.Close() })
		ctl := newEngineJFSControl("", e)
		if !ctl.controlFileReachable() {
			t.Fatal("control should be reachable while the door is up")
		}
		src.mu.Lock()
		src.cl = nil
		src.mu.Unlock()
		if ctl.controlFileReachable() {
			t.Fatal("control reachable with the door gone (looked at ./.control?)")
		}
		if _, _, err := ctl.reserveInodes(1); err == nil {
			t.Fatal("reserveInodes succeeded with the door gone")
		}
		if b, _ := os.ReadFile(decoy); string(b) != "decoy" {
			t.Fatalf("decoy control file was written: %q", b)
		}
	})
	t.Run("hybrid wired before its door connects", func(t *testing.T) {
		root := t.TempDir()
		door := &hDoor{}
		he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
		t.Cleanup(func() { _ = he.Close() })
		d := newWiredDrainer(t, he, root)
		if d.dirInodes == nil || d.direct == nil || d.dirInodes.ctl.eng != he || d.direct.ctl.eng != he {
			t.Fatal("a HybridEngine without a door yet was not attached")
		}
		cl := &ctlMutClient{mutClient: newMutClient()}
		door.setClient(cl)
		if _, _, err := d.dirInodes.ctl.reserveInodes(2); err != nil {
			t.Fatalf("reserve after the door connected: %v", err)
		}
		if _, err := d.direct.ctl.createFiles([]jfsNewFile{{parent: 1, name: "f", data: []byte("x")}}); err != nil {
			t.Fatalf("create after the door connected: %v", err)
		}
		if got := cl.seen(); len(got) != 2 || got[0] != jfsMsgReserveInodes || got[1] != jfsMsgCreateFiles {
			t.Fatalf("door saw %v", got)
		}
	})
}

type countReadClient struct {
	*dClient
	n atomic.Int64
}

func (c *countReadClient) ReadInto(ctx context.Context, ino, fh, off uint64, dst []byte) (int, error) {
	n, err := c.dClient.ReadInto(ctx, ino, fh, off, dst)
	c.n.Add(int64(n))
	return n, err
}

func TestDrainWaveformExistingReadIsBounded(t *testing.T) {
	big := bytes.Repeat([]byte("x"), 12<<20)
	cl := &countReadClient{dClient: newDClient()}
	cl.mu.Lock()
	cl.children = map[uint64]map[string]uint64{1: {".juicemount": 40}, 40: {"derivatives": 41}, 41: {"1": 42}, 42: {"waveform.json": 20}}
	for _, ino := range []uint64{40, 41, 42} {
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 2, Mode: 0o755}
	}
	cl.data[20] = big
	a := cl.attrs[20]
	a.Uid, a.Size = 0, uint64(len(big))
	cl.attrs[20] = a
	cl.mu.Unlock()
	engine := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = engine.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(engine))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	oldUID := derivClobberEUID
	derivClobberEUID = func() int { return 501 }
	t.Cleanup(func() { derivClobberEUID = oldUID })
	in := filepath.Join(t.TempDir(), "in.json")
	if err := os.WriteFile(in, []byte(`{"version":2,"sample_rate":48000,"samples_per_pixel":1024,"length":10}`), 0o600); err != nil {
		t.Fatal(err)
	}
	d := &Drainer{ns: h, fuseRoot: noFUSERoot}
	const rel = ".juicemount/derivatives/1/waveform.json"
	var clash *errDerivClobber
	if err := d.checkDerivClobberRoute(d.nsRoute(), rel, rel, in, 70); !errors.As(err, &clash) {
		t.Fatalf("oversize existing waveform = %v, want a refusal (fail closed)", err)
	}
	if n := cl.n.Load(); n > maxWaveformBytes+1 {
		t.Fatalf("read %d bytes of the existing blob, cap is %d", n, maxWaveformBytes+1)
	}
}

func TestDrainAttachEngineKeepsPoolsAndHonoursLifecycle(t *testing.T) {
	t.Setenv("JM_SPOOL_MKDIR", "0")
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
	spool, d := newTestDrainer(t, DrainerConfig{})
	if d.dirInodes == nil || d.direct == nil {
		t.Fatalf("JM_SPOOL_MKDIR=0 with direct create on left no number pool: dirInodes=%v direct=%v", d.dirInodes, d.direct)
	}
	_ = spool
	pool, direct := d.dirInodes, d.direct
	d.Stop(time.Second)
	cl := &ctlMutClient{mutClient: newMutClient()}
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	d.attachEngine(e)
	if d.dirInodes != pool || d.direct != direct || d.engine != nil {
		t.Fatal("attachEngine changed the pools of a stopped drainer")
	}
}
