package cmd

// JuiceMount patch 0038: the engine socket inside `juicefs mount` serves
// reads and prefetch over the mount's own VFS, and stops with the app's pipe
// or the mount.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v2"
)

const (
	jmDoorBlock      = 64 << 10
	jmDoorControlIno = 0x7FFFFFFF00000000 + 2 // pkg/vfs controlInode
)

// jmDoorTestVFS builds an engine over memkv metadata and in-memory objects
// with a memory block cache, and writes one file of 10.5 blocks.
func jmDoorTestVFS(t *testing.T) (*vfs.VFS, meta.Ino, []byte) {
	t.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	m := meta.NewClient("memkv://", metaConf)
	format := &meta.Format{Name: "test", UUID: uuid.New().String(), Storage: "mem", BlockSize: jmDoorBlock >> 10}
	if err := m.Init(format, true); err != nil {
		t.Fatal(err)
	}
	conf := &vfs.Config{
		Meta: metaConf, Format: *format, Version: "test", FuseOpts: &vfs.FuseOptions{},
		Chunk: &chunk.Config{BlockSize: jmDoorBlock, MaxUpload: 2, BufferSize: 30 << 20,
			CacheSize: 10 << 20, CacheDir: "memory", PutTimeout: time.Second, GetTimeout: time.Second},
	}
	blob, _ := object.CreateStorage("mem", "", "", "", "")
	registry := prometheus.NewRegistry()
	store := chunk.NewCachedStore(blob, *conf.Chunk, registry)
	v := vfs.NewVFS(conf, m, store, registry, registry)
	ctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, 1, "clip.mov", 0644, 0, syscall.O_RDWR)
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	data := make([]byte, 10*jmDoorBlock+jmDoorBlock/2)
	rand.New(rand.NewSource(1)).Read(data)
	if st := v.Write(ctx, entry.Inode, data, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := v.Flush(ctx, entry.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	v.Release(ctx, entry.Inode, fh)
	return v, entry.Inode, data
}

// jmDoorCacheState reports, per block of the file, whether it is cached.
func jmDoorCacheState(t *testing.T, v *vfs.VFS, ino meta.Ino) (out []bool) {
	t.Helper()
	var slices []meta.Slice
	if st := v.Meta.Read(meta.Background(), ino, 0, &slices); st != 0 {
		t.Fatal(st)
	}
	for _, s := range slices {
		if s.Id == 0 {
			continue
		}
		_ = v.Store.CheckCache(s.Id, s.Size, func(exists bool, _ string, _ int) { out = append(out, exists) })
	}
	return out
}

func jmDoorEvict(t *testing.T, v *vfs.VFS, ino meta.Ino) {
	t.Helper()
	var slices []meta.Slice
	_ = v.Meta.Read(meta.Background(), ino, 0, &slices)
	for _, s := range slices {
		if s.Id != 0 {
			_ = v.Store.EvictCache(s.Id, s.Size)
		}
	}
}

func TestJMDoorBackend(t *testing.T) {
	v, ino, data := jmDoorTestVFS(t)
	e := &jmDoorVFS{jmEngineVFS{v: v, format: &v.Conf.Format}}
	ctx := context.Background()
	if _, _, st := e.Open(ctx, 1); st != syscall.EISDIR {
		t.Fatalf("open a folder: %s", st)
	}
	if _, _, st := e.Open(ctx, jmDoorControlIno); st != syscall.ENOENT {
		t.Fatalf("open the control file: %s", st)
	}
	fh, a, st := e.Open(ctx, uint64(ino))
	if st != 0 || a.Size != uint64(len(data)) {
		t.Fatalf("open: %s size %d", st, a.Size)
	}
	buf := make([]byte, 3*jmDoorBlock)
	if n, st := e.Read(ctx, uint64(ino), fh, buf, uint64(len(data))-100); st != 0 || n != 100 ||
		!bytes.Equal(buf[:n], data[len(data)-100:]) {
		t.Fatalf("read across the end: n %d %s", n, st)
	}
	if n, st := e.Read(ctx, uint64(ino), fh, buf, 5); st != 0 || n != len(buf) || !bytes.Equal(buf, data[5:5+len(buf)]) {
		t.Fatalf("read: n %d %s", n, st)
	}
	e.Release(uint64(ino), fh)

	jmDoorEvict(t, v, ino)
	for i, c := range jmDoorCacheState(t, v, ino) {
		if c {
			t.Fatalf("block %d still cached after evict", i)
		}
	}
	// [2.5, 5.1) blocks warms blocks 2-5 only.
	if st := e.Prefetch(ctx, uint64(ino), 2*jmDoorBlock+jmDoorBlock/2, 2*jmDoorBlock+jmDoorBlock*6/10); st != 0 {
		t.Fatalf("prefetch: %s", st)
	}
	for i, c := range jmDoorCacheState(t, v, ino) {
		if c != (i >= 2 && i <= 5) {
			t.Fatalf("block %d cached %v after prefetching blocks 2-5", i, c)
		}
	}
	// A range past the end warms the tail and nothing else; beyond the end
	// it is a no-op.
	if st := e.Prefetch(ctx, uint64(ino), 10*jmDoorBlock, wire.MaxPrefetchLength); st != 0 {
		t.Fatalf("prefetch the tail: %s", st)
	}
	if st := e.Prefetch(ctx, uint64(ino), 1<<40, 4096); st != 0 {
		t.Fatalf("prefetch past the end: %s", st)
	}
	if got := jmDoorCacheState(t, v, ino); !got[10] || got[9] {
		t.Fatalf("tail prefetch: %v", got)
	}
	if st := e.Prefetch(ctx, 1, 0, 4096); st != syscall.EISDIR {
		t.Fatalf("prefetch a folder: %s", st)
	}
	if st := e.Prefetch(ctx, jmDoorControlIno, 0, 4096); st != syscall.ENOENT {
		t.Fatalf("prefetch the control file: %s", st)
	}
	if st := e.Prefetch(ctx, 999999, 0, 4096); st != syscall.ENOENT {
		t.Fatalf("prefetch a missing inode: %s", st)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	jmDoorEvict(t, v, ino)
	if st := e.Prefetch(cctx, uint64(ino), 0, 4096); st != syscall.ETIMEDOUT {
		t.Fatalf("prefetch with a cancelled context: %s", st)
	}
}

// jmDoorStart starts the door on a fresh socket and pipe, as the app does.
func jmDoorStart(t *testing.T, v *vfs.VFS, token []byte) (path string, pipeW *os.File, stop func()) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "s")
	if len(path) > 100 {
		t.Skip("socket path too long")
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	lf, _ := l.File()
	_ = l.Close()
	pr, pw, _ := os.Pipe()
	// The door owns its descriptors, as inherited ones would be.
	lfd, _ := syscall.Dup(int(lf.Fd()))
	sfd, _ := syscall.Dup(int(pr.Fd()))
	_, _ = lf.Close(), pr.Close()
	set := flag.NewFlagSet("mount", flag.ContinueOnError)
	set.Int("jm-door-start-fd", sfd, "")
	set.Int("jm-door-listen-fd", lfd, "")
	jmDoorAllowPeer = func(int, int) bool { return true }
	t.Cleanup(func() { jmDoorAllowPeer = nil })
	stop = jmStartEngineDoor(cli.NewContext(nil, set, nil), v, &v.Conf.Format, 5, false, prometheus.NewRegistry())
	if token != nil {
		if err := wire.WriteStartMessage(pw, wire.StartMessage{Token: hex.EncodeToString(token)}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { pw.Close() })
	return path, pw, stop
}

func jmDoorDial(t *testing.T, path string, token []byte) (net.Conn, error) {
	var c net.Conn
	var err error
	for i := 0; i < 100; i++ { // the door serves once the start message is read
		if c, err = net.Dial("unix", path); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { c.Close() })
	b, _ := json.Marshal(wire.HelloRequest{ProtoMajor: wire.ProtoMajor, Token: hex.EncodeToString(token)})
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpHello, Body: b}); err != nil {
		return nil, err
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	r, err := wire.ReadReply(c)
	if err == nil && r.Status != 0 {
		err = syscall.Errno(r.Status)
	}
	return c, err
}

func jmDoorCall(t *testing.T, c net.Conn, op wire.Op, body []byte) wire.Reply {
	t.Helper()
	if err := wire.WriteRequest(c, wire.Request{Op: op, Body: body}); err != nil {
		t.Fatal(err)
	}
	r, err := wire.ReadReply(c)
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	return r
}

func TestJMDoorServesTheMountEngine(t *testing.T) {
	v, ino, data := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{3}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}
	ob, _ := json.Marshal(wire.OpenRequest{Inode: uint64(ino)})
	r := jmDoorCall(t, c, wire.OpOpen, ob)
	var o wire.OpenReply
	if r.Status != 0 || json.Unmarshal(r.Body, &o) != nil || o.Attr.Size != uint64(len(data)) {
		t.Fatalf("open: status %d %s", r.Status, r.Body)
	}
	r = jmDoorCall(t, c, wire.OpRead, wire.ReadArgs{Inode: uint64(ino), Handle: o.Handle, Offset: 7, Length: 1 << 20}.Encode())
	if r.Status != 0 || !bytes.Equal(r.Body, data[7:]) {
		t.Fatalf("read: status %d len %d", r.Status, len(r.Body))
	}
	jmDoorEvict(t, v, ino)
	r = jmDoorCall(t, c, wire.OpPrefetch, wire.PrefetchArgs{Inode: uint64(ino), Length: uint32(len(data))}.Encode())
	if r.Status != 0 || len(r.Body) != 0 {
		t.Fatalf("prefetch: status %d body %d", r.Status, len(r.Body))
	}
	for i, cached := range jmDoorCacheState(t, v, ino) {
		if !cached {
			t.Fatalf("block %d not warmed by the socket's prefetch", i)
		}
	}
	// The mount stops: the door closes its connections and its listener.
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stopping the door hung")
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := wire.ReadReply(c); err == nil {
		t.Fatal("connection still open after the door stopped")
	}
	if _, err := net.Dial("unix", path); err == nil {
		t.Fatal("door still accepts after it stopped")
	}
	stop() // twice is safe
}

func TestJMDoorStopsWhenTheAppCloses(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{4}, 32)
	path, pw, stop := jmDoorStart(t, v, token)
	if _, err := jmDoorDial(t, path, token); err != nil {
		t.Fatal(err)
	}
	if _, err := jmDoorDial(t, path, bytes.Repeat([]byte{5}, 32)); err != syscall.EACCES {
		t.Fatalf("wrong token: %v", err)
	}
	pw.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, err := net.Dial("unix", path)
		if err != nil {
			break
		}
		c.Close()
		if time.Now().After(deadline) {
			t.Fatal("door still accepts after the app closed its pipe")
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
}

func TestJMDoorStopBeforeStartMessage(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	_, _, stop := jmDoorStart(t, v, nil)
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop waited for a start message that never came")
	}
}

func TestJMDoorOffByDefault(t *testing.T) {
	set := flag.NewFlagSet("mount", flag.ContinueOnError)
	set.Int("jm-door-start-fd", 0, "")
	set.Int("jm-door-listen-fd", 0, "")
	jmStartEngineDoor(cli.NewContext(nil, set, nil), nil, nil, 0, false, nil)() // no socket, no panic
}
