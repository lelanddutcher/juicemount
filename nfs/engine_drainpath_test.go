package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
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
	calls []uint32
}

func (c *drainControlDClient) Control(_ context.Context, cmd uint32, _ []byte) ([]byte, error) {
	c.calls = append(c.calls, cmd)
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
	if cmd != jfsMsgCreateFiles {
		return nil, syscall.ENOSYS
	}
	reply := make([]byte, 13)
	reply[0] = jfsCreateFilesReplyMarker
	binary.BigEndian.PutUint16(reply[2:4], 1)
	binary.BigEndian.PutUint64(reply[5:13], 99)
	return reply, nil
}

func TestDrainControlUsesEngine(t *testing.T) {
	cl := &drainControlDClient{dClient: newDClient()}
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	ctl := newJFSControl(filepath.Join(t.TempDir(), "absent-mount"))
	ctl.setEngine(e)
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
	if err := d.prepareDerivOverwriteRoute(rt, rel, rel); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("prepareDerivOverwriteRoute = %v, want EBUSY from engine unlink", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot was touched: Lstat(%q) = %v", root, err)
	}
}

func TestDrainDispatcherMaterializesQueuedNamesWithoutFUSEIdentity(t *testing.T) {
	f, spool, drainer := newDrainWritePathFixture(t)
	// The folder uses a synthetic inode, so materialization takes Engine.Mkdir
	// and does not need the mount's reserved-inode control path in this test.
	drainer.dirInodes = nil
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
	file, err := spool.OpenWrite("w/file")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte("spooled"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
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
		row, _ := spool.Meta().LookupByPath("w/file")
		return len(dirs) == 0 && len(links) == 0 && row != nil && row.DrainState == metadata.DrainReady
	}) {
		t.Fatal("dispatcher did not materialize the queued directory and symlink")
	}
	if !f.cl.has(60, "queued") {
		t.Fatal("queued directory was not created by Engine.Mkdir")
	}
	dir := f.cl.children[60]["queued"]
	link := f.cl.children[dir]["link"]
	if link == 0 || f.cl.links[link] != "target" {
		t.Fatal("queued symlink was not created by Engine.Symlink")
	}
	row, err := spool.Meta().LookupByPath("w/file")
	if err != nil || row == nil || row.DrainState != metadata.DrainReady {
		t.Fatalf("unrouted staged file was dispatched without FUSE identity: row=%+v err=%v", row, err)
	}
	if len(f.cl.opLog()) < 2 {
		t.Fatalf("engine mutations = %v", f.cl.opLog())
	}
	noFUSEOnDisk(t)
}
