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

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// pinDoorClient answers the pin control message (1105) and makes the folder
// of a reserved-number mkdir (1102) on top of the publish fixture's door.
type pinDoorClient struct {
	*pubDoorClient
	pinCalls int
}

func (c *pinDoorClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgPinCache {
		c.mu.Lock()
		c.pinCalls++
		c.mu.Unlock()
		return []byte{0}, nil
	}
	if cmd == jfsMsgMkdirInode && len(p) >= 21 {
		parent, ino := binary.BigEndian.Uint64(p[0:8]), binary.BigEndian.Uint64(p[8:16])
		name := string(p[21 : 21+int(p[20])])
		c.mu.Lock()
		defer c.mu.Unlock()
		c.attrs[ino] = wire.Attr{Inode: ino, Type: 2, Mode: binary.BigEndian.Uint16(p[16:18]), Nlink: 2}
		c.children[ino] = map[string]uint64{}
		c.children[parent][name] = ino
		return []byte{0}, nil
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

func (c *pinDoorClient) pins() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pinCalls
}

// assertDirEmpty fails when anything landed in dir (the working directory).
func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Fatalf("files leaked into the working directory %q: %v", dir, ents)
	}
}

// TestDirectE2EZeroFUSELifecycle is the boundary gate for the standalone
// engine: a handler, a spool and a drainer on a DirectEngine run a whole
// lifecycle (reads, namespace changes, a spooled write drained over the
// engine, a change inside a file of the server, the 1101..1105 control messages,
// and an open that would make a file without the spool, which fails closed) while
// neither FuseRoot nor the working directory is touched.
func TestDirectE2EZeroFUSELifecycle(t *testing.T) {
	t.Setenv("JM_DRAIN_ATREST_VERIFY", "1")
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cwd := t.TempDir()
			t.Chdir(cwd)
			root := tc.fuseRoot(t)
			runDirectE2E(t, root)
			assertFuseRootUntouched(t, root)
			assertDirEmpty(t, cwd)
		})
	}
}

func runDirectE2E(t *testing.T, root string) {
	t.Helper()
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
	useSpoolFixtureMutationBound(t)
	cl := &pinDoorClient{pubDoorClient: newPubDoorClient()}
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	store := newMetaPathStore(t)
	h := NewHandler(store, root, WithEngine(eng))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	spool.capCeiling.Store(int64(1) << 50)
	spool.diskAvailAt.Store(time.Now().UnixNano())
	d, err := NewDrainer(spool, DrainerConfig{FuseRoot: root, Engine: eng, BackoffBase: 5 * time.Millisecond, PollFallback: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, d)
	t.Cleanup(func() { d.Stop(5 * time.Second) })
	if err := store.Insert(metadata.MakeEntry("w", true, 0, time.Now(), 60)); err != nil {
		t.Fatal(err)
	}
	jfs := &juiceFS{handler: h}

	// Reads: Stat, Lstat, ReadDir, Readlink, FSStat.
	if fi, err := jfs.Stat("a"); err != nil || !fi.IsDir() {
		t.Fatalf("Stat(a) = %v, %v", fi, err)
	}
	if fi, err := jfs.Lstat("lf"); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("Lstat(lf) = %v, %v", fi, err)
	}
	// A cold listing answers empty and fills the mirror over the engine.
	if _, err := jfs.ReadDir("ne"); err != nil {
		t.Fatalf("cold ReadDir(ne): %v", err)
	}
	waitMirror(t, store, "ne/x")
	if ents, err := jfs.ReadDir("ne"); err != nil || len(ents) != 1 || ents[0].Name() != "x" {
		t.Fatalf("ReadDir(ne) = %v, %v", ents, err)
	}
	if got, err := jfs.Readlink("lf"); err != nil || got != "f" {
		t.Fatalf("Readlink(lf) = %q, %v", got, err)
	}
	var st nfslib.FSStat
	if err := h.FSStat(context.Background(), jfs, &st); err != nil || st.TotalSize == 0 {
		t.Fatalf("FSStat = %+v, %v", st, err)
	}

	// Namespace changes over the engine.
	if err := jfs.MkdirAll("proj/sub", 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := jfs.Symlink("sub", "proj/ln"); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if err := (&juiceChange{handler: h}).Chmod("f", 0o600); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	if err := jfs.Rename("f", "proj/f2"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := jfs.Remove("proj/f2"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := jfs.Remove("proj/ln"); err != nil {
		t.Fatalf("Remove link: %v", err)
	}

	// A spooled write, drained over the engine, then read back.
	body := patternedPayload(3000, 5)
	wf, err := jfs.Create("w/new.bin")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if n, err := wf.Write(body); n != len(body) || err != nil {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if err := wf.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ent, ok := spool.Index().Lookup("w/new.bin")
	if !ok {
		t.Fatal("the spooled file has no entry")
	}
	if err := ent.Close(); err != nil { // the idle sweeper's finalize
		t.Fatalf("finalize: %v", err)
	}
	drainAllOnce(t, d, 1)
	if got, ok := cl.fileBytes("w/new.bin"); !ok || !bytes.Equal(got, body) { // 1104
		t.Fatalf("published bytes ok=%v len=%d, want %d", ok, len(got), len(body))
	}
	if n := d.Metrics().DrainsDirect.Load(); n != 1 {
		t.Fatalf("DrainsDirect = %d, want the 1104 publish", n)
	}
	rf, err := jfs.Open("w/new.bin")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	got := make([]byte, len(body))
	if n, err := rf.ReadAt(got, 0); n != len(body) || (err != nil && !errors.Is(err, io.EOF)) || !bytes.Equal(got, body) {
		t.Fatalf("ReadAt = %d, %v", n, err)
	}
	_ = rf.Close()

	// A spooled folder takes the reserved inode numbers (1101..1103).
	if err := jfs.MkdirAll("w/dir", 0o755); err != nil {
		t.Fatalf("MkdirAll spooled: %v", err)
	}
	if d.materializePendingDirs() {
		t.Fatal("the pending folder was not made over the engine")
	}
	if !cl.has(60, "dir") {
		t.Fatal("folder w/dir is not on the volume")
	}

	// 1105: the block pinner sends over the engine.
	if err := NewJFSBlockPinnerOn(eng).Start(20, 1); err != nil || cl.pins() != 1 {
		t.Fatalf("pin Start = %v (pins %d)", err, cl.pins())
	}

	// A change inside a file of the server goes to the engine, never to a path.
	in, err := jfs.OpenFile("w/new.bin", os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open in place: %v", err)
	}
	if n, err := in.(io.WriterAt).WriteAt([]byte("in place"), 100); n != 8 || err != nil {
		t.Fatalf("write in place = %d, %v", n, err)
	}
	if err := errors.Join(in.Truncate(2000), in.Close()); err != nil {
		t.Fatalf("make shorter: %v", err)
	}
	copy(body[100:], "in place")
	if got, ok := cl.fileBytes("w/new.bin"); !ok || !bytes.Equal(got, body[:2000]) {
		t.Fatalf("the file has %d bytes after the changes in place", len(got))
	}
	// A write open that makes a file, with no spool entry, fails closed.
	if f, err := jfs.OpenFile("w/direct.bin", os.O_RDWR|os.O_CREATE, 0o644); !errors.Is(err, syscall.EIO) {
		t.Fatalf("open O_CREATE = %v, %v; want EIO", f, err)
	}
	// No spool at all: the same.
	bare := NewHandler(newMetaPathStore(t), root, WithEngine(eng))
	t.Cleanup(func() { bare.StopHandler() })
	if _, err := (&juiceFS{handler: bare}).Create("x"); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Create without a spool = %v, want EIO", err)
	}
	how := nfslib.CreateHow{Mode: nfslib.CreateGuarded}
	if _, err := (&juiceFS{handler: bare}).CreateMode("y", how); !errors.Is(err, syscall.EIO) {
		t.Fatalf("CreateMode without a spool = %v, want EIO", err)
	}
	if _, err := (&juiceFS{handler: bare}).OpenFile("x", os.O_WRONLY, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("OpenFile of a name that nobody has = %v", err)
	}
	// The FUSE source-read preparation never starts on a mount-less engine.
	h.StartMetadataPreparation(make(chan metadata.CacheCandidate))
	if h.metadataPrepareDone != nil {
		t.Fatal("metadata preparation started on a DirectEngine handler")
	}
	// The offline replacement publish is FUSE-only.
	if _, _, err := openReplacementFUSE("", metadata.SpoolReplacementWitness{}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("openReplacementFUSE with no root = %v, want EIO", err)
	}

	// The read pool keeps one idle handle for w/new.bin until the handler stops.
	if open := cl.openCount(); open > 1 {
		t.Fatalf("handles open before stop: %d", open)
	}
	h.StopHandler()
	if open := cl.openCount(); open != 0 {
		t.Fatalf("leaked handles: %d", open)
	}
}

// With the RAM small-file buffer serving reads, a handler on a DirectEngine
// still reads from the engine: the buffer loads host paths, and with no FUSE
// root that path is the working directory.
func TestDirectE2EMemBufServeNeverReadsWorkingDirectory(t *testing.T) {
	old := memBufServeEnabled
	memBufServeEnabled = true
	t.Cleanup(func() { memBufServeEnabled = old })
	cwd := t.TempDir()
	t.Chdir(cwd)
	decoy := []byte("DECOY from host cwd")[:18]
	if err := os.WriteFile(filepath.Join(cwd, "f"), decoy, 0o644); err != nil {
		t.Fatal(err)
	}
	cl := newMutClient() // inode 20 is "f", 18 bytes: "hello direct world"
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	store := newMetaPathStore(t)
	h := NewHandler(store, "", WithEngine(eng))
	t.Cleanup(func() { h.StopHandler() })
	if err := store.Insert(metadata.MakeEntry("f", false, 18, time.Now(), 20)); err != nil {
		t.Fatal(err)
	}
	f, err := (&juiceFS{handler: h}).Open("f")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	// The buffer loads in the background after the first read and serves the
	// later ones: read until a load would have landed.
	for i := 0; i < 10; i++ {
		got := make([]byte, 18)
		if n, err := f.ReadAt(got, 0); n != 18 || (err != nil && !errors.Is(err, io.EOF)) {
			t.Fatalf("ReadAt = %d, %v", n, err)
		}
		if string(got) != "hello direct world" {
			t.Fatalf("read %d = %q, want the engine's bytes (a host file in the working directory was served)", i, got)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A mount-less engine never accepts an offline replacement: its publish is
// FUSE-only, so the queued row could never be published.
func TestDirectE2EOfflineReplacementNotAccepted(t *testing.T) {
	f := newPubDirectFixture(t, "")
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	src := metadata.MakeEntry("w/new.tmp", false, 4, time.Now(), 901)
	src.LocalOnly = true
	dst := metadata.MakeEntry("w/doc", false, 4, time.Now(), 902)
	handled, err := (&juiceFS{handler: f.h}).acceptOfflineReplacement(src, dst, nil)
	if handled || err != nil {
		t.Fatalf("acceptOfflineReplacement = %v, %v; want not handled, no error", handled, err)
	}
}
