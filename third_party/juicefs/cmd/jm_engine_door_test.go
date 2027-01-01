package cmd

// JuiceMount patch 0038: the engine socket inside `juicefs mount` serves
// reads and prefetch over the mount's own VFS, and stops with the app's pipe
// or the mount.

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v2"
	"golang.org/x/sys/unix"
)

const (
	jmDoorBlock      = 64 << 10
	jmDoorControlIno = 0x7FFFFFFF00000000 + 2 // pkg/vfs controlInode
)

// jmDoorTestVFS builds an engine over memkv metadata and in-memory objects
// with a memory block cache, and writes one file of 10.5 blocks.
func jmDoorTestVFS(t *testing.T, trashDays ...int) (*vfs.VFS, meta.Ino, []byte) {
	t.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	m := meta.NewClient("memkv://", metaConf)
	format := &meta.Format{Name: "test", UUID: uuid.New().String(), Storage: "mem", BlockSize: jmDoorBlock >> 10}
	if len(trashDays) > 0 {
		format.TrashDays = trashDays[0]
	}
	if err := m.Init(format, true); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Load(false); err != nil { // the trash setting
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
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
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

// jmDoorSocketPath is a socket path under the Unix limit: t.TempDir() when it
// is short enough, else a short folder in /tmp (macOS /var/folders/...).
func jmDoorSocketPath(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s")
	if len(path) <= 100 {
		return path
	}
	dir, err := os.MkdirTemp("/tmp", "jmd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s")
}

// jmDoorStart starts the door on a fresh socket and pipe, as the app does.
func jmDoorStart(t *testing.T, v *vfs.VFS, token []byte) (path string, pipeW *os.File, stop func()) {
	t.Helper()
	path = jmDoorSocketPath(t)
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

func TestJMDoorReadNeverTurnsAnErrorIntoAShortReply(t *testing.T) {
	ctx := context.Background()
	calls := 0
	read := func(b []byte, off uint64) (int, syscall.Errno) {
		calls++
		if calls == 1 {
			return 100, 0 // good bytes, then the engine fails
		}
		return 0, syscall.EIO
	}
	if n, st := jmDoorReadFull(ctx, make([]byte, 300), 7, read); n != 0 || st != syscall.EIO {
		t.Fatalf("EIO after good bytes: n %d status %s", n, st)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	calls = 0
	if _, st := jmDoorReadFull(cctx, make([]byte, 300), 0, read); st != syscall.ETIMEDOUT {
		t.Fatalf("EIO after the client left: %s", st)
	}
	short := func(b []byte, off uint64) (int, syscall.Errno) { // the file has 150 bytes
		if off >= 150 {
			return 0, 0
		}
		return min(len(b), 150-int(off)), 0
	}
	if n, st := jmDoorReadFull(ctx, make([]byte, 300), 0, short); n != 150 || st != 0 {
		t.Fatalf("end of file: n %d status %s", n, st)
	}
}

// jmCountingMeta counts chunk lookups.
type jmCountingMeta struct {
	meta.Meta
	mu    sync.Mutex
	reads int
}

func (m *jmCountingMeta) Read(ctx meta.Context, ino meta.Ino, indx uint32, slices *[]meta.Slice) syscall.Errno {
	m.mu.Lock()
	m.reads++
	m.mu.Unlock()
	return m.Meta.Read(ctx, ino, indx, slices)
}

func (m *jmCountingMeta) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reads
}

func TestJMDoorPrefetchPastTheEndAsksNoChunk(t *testing.T) {
	v, ino, data := jmDoorTestVFS(t)
	cm := &jmCountingMeta{Meta: v.Meta}
	v.Meta = cm
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	ctx := context.Background()
	// Inside the last chunk, but at or past the end of the file.
	for _, off := range []uint64{uint64(len(data)), uint64(len(data)) + 4096} {
		if st := e.Prefetch(ctx, uint64(ino), off, 4096); st != 0 || cm.count() != 0 {
			t.Fatalf("prefetch at %d: status %s, %d chunk lookups", off, st, cm.count())
		}
	}
	if st := e.Prefetch(ctx, uint64(ino), 0, 4096); st != 0 || cm.count() != 1 {
		t.Fatalf("prefetch inside the file: status %s, %d chunk lookups", st, cm.count())
	}
	// Anything that is not a regular file is EINVAL (a folder is EISDIR).
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	link, st := v.Symlink(sctx, "/clip.mov", 1, "ln")
	if st != 0 {
		t.Fatalf("symlink: %s", st)
	}
	if st := e.Prefetch(ctx, uint64(link.Inode), 0, 4096); st != syscall.EINVAL {
		t.Fatalf("prefetch a symlink: %s", st)
	}
	if _, _, st := e.Open(ctx, uint64(link.Inode)); st == 0 {
		t.Fatal("opened a symlink")
	}
}

func TestJMDoorStoppedBySignalHandler(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{6}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { jmStopEngineDoor(); close(done) }() // what the mount's SIGTERM handler runs first
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stopping the door from the signal handler hung")
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := wire.ReadReply(c); err == nil {
		t.Fatal("connection still open after the signal handler stopped the door")
	}
	if _, err := net.Dial("unix", path); err == nil {
		t.Fatal("door still accepts after the signal handler stopped it")
	}
	stop() // the normal-exit stop after it is safe
	jmStopEngineDoor()
}

func TestJMDoorShutdownStopsOnlyTheDoor(t *testing.T) {
	v, ino, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{8}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}
	if r := jmDoorCall(t, c, wire.OpShutdown, nil); r.Status != 0 {
		t.Fatalf("shutdown: status %d", r.Status)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		c2, err := net.Dial("unix", path)
		if err != nil {
			break
		}
		c2.Close()
		if time.Now().After(deadline) {
			t.Fatal("door still accepts after the app asked it to stop")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The mount's engine is untouched: it still serves the kernel door.
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	fh, _, st := e.Open(context.Background(), uint64(ino))
	if st != 0 {
		t.Fatalf("engine after the door stopped: %s", st)
	}
	e.Release(uint64(ino), fh)
	stop()
}

// jmLogBuffer is a log sink that is safe to read while the door logs.
type jmLogBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *jmLogBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *jmLogBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestJMDoorBadStartMessageLogsNoSecret(t *testing.T) {
	for _, tc := range []struct{ name, token string }{
		{"too short", "abcdef0123456789"}, // 8 bytes
		{"not hex", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, _, _ := jmDoorTestVFS(t)
			var logs jmLogBuffer
			utils.SetOutput(&logs)
			t.Cleanup(func() { utils.SetOutput(os.Stderr) })
			_, pw, stop := jmDoorStart(t, v, nil)
			if err := wire.WriteStartMessage(pw, wire.StartMessage{Token: tc.token}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 500 && !strings.Contains(logs.String(), "no valid start message"); i++ {
				time.Sleep(10 * time.Millisecond)
			}
			stop()
			out := logs.String()
			if !strings.Contains(out, "no valid start message") || strings.Contains(out, "<nil>") ||
				strings.Contains(out, tc.token) || strings.Contains(out, "invalid byte") {
				t.Fatalf("log: %q", out)
			}
		})
	}
}

func TestJMDoorDescriptorFlagsMustBePairedAndDistinct(t *testing.T) {
	r, w, _ := os.Pipe()
	defer r.Close()
	defer w.Close()
	dup := func() int {
		fd, err := syscall.Dup(int(r.Fd()))
		if err != nil {
			t.Fatal(err)
		}
		return fd
	}
	for name, mk := range map[string]func() (int, int){
		"only start":  func() (int, int) { return dup(), 0 },
		"only listen": func() (int, int) { return 0, dup() },
		"the same":    func() (int, int) { fd := dup(); return fd, fd },
	} {
		start, listen := mk()
		set := flag.NewFlagSet("mount", flag.ContinueOnError)
		set.Int("jm-door-start-fd", start, "")
		set.Int("jm-door-listen-fd", listen, "")
		jmStartEngineDoor(cli.NewContext(nil, set, nil), nil, nil, 0, false, nil)()
		for _, fd := range []int{start, listen} {
			if _, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); fd > 0 && err == nil {
				t.Errorf("%s: descriptor %d left open", name, fd)
				_ = syscall.Close(fd)
			}
		}
	}
}

func TestJMDoorControlRoundTrip(t *testing.T) {
	v, ino, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{9}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	defer stop()

	c, err := net.Dial("unix", path)
	if err != nil {
		for i := 0; i < 100 && err != nil; i++ {
			time.Sleep(20 * time.Millisecond)
			c, err = net.Dial("unix", path)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	defer c.Close()
	hb, _ := json.Marshal(wire.HelloRequest{ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor, Token: hex.EncodeToString(token)})
	hr := jmDoorCall(t, c, wire.OpHello, hb)
	var hello wire.HelloReply
	if hr.Status != 0 || json.Unmarshal(hr.Body, &hello) != nil {
		t.Fatalf("hello: status %d err", hr.Status)
	}
	if hello.ProtoMinor != wire.ProtoMinor || !slices.Contains(hello.Ops, wire.OpControl.String()) {
		t.Fatalf("hello did not advertise control: %+v", hello)
	}

	// 1106 (JMLinkPolicy) query returns 1 + 10 bytes starting with errno 0.
	r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMLinkPolicy, []byte{1}))
	if r.Status != 0 || len(r.Body) != 11 || r.Body[0] != 0 {
		t.Fatalf("JMLinkPolicy query: status %d body %x", r.Status, r.Body)
	}

	// 1107 (JMRefreshInode) async returns errno 0 + JMRefreshKernelNone (no FUSE invalidator).
	vfs.JMSetInodeInvalidator(nil)
	rb := binary.BigEndian.AppendUint64([]byte{2}, uint64(ino))
	r = jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMRefreshInode, rb))
	if r.Status != 0 || len(r.Body) != 18 || r.Body[0] != 0 || r.Body[1] != vfs.JMRefreshKernelNone {
		t.Fatalf("JMRefreshInode: status %d body %x", r.Status, r.Body)
	}

	// 1105 (JMPinCache) check reaches jmPinMsg and returns a control reply.
	pb := binary.BigEndian.AppendUint64([]byte{meta.JMPinOpCheck}, uint64(ino))
	r = jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMPinCache, pb))
	if r.Status != 0 || len(r.Body) == 0 {
		t.Fatalf("JMPinCache check: status %d body %x", r.Status, r.Body)
	}

	// Disallowed command and special inode are refused before VFS.
	for _, cmd := range []uint32{meta.CompactPath, meta.Rmr} {
		r = jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(cmd, []byte{1}))
		if r.Status != uint32(syscall.EPERM) {
			t.Fatalf("cmd %d: status %d, want EPERM", cmd, r.Status)
		}
	}
	bad := binary.BigEndian.AppendUint64([]byte{2}, jmDoorControlIno)
	if r = jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMRefreshInode, bad)); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("refresh control inode: status %d, want EINVAL", r.Status)
	}
}

type jmCloseCountingDirHandler struct {
	meta.DirHandler
	closes *int
}

func (h *jmCloseCountingDirHandler) Close() {
	*h.closes++
	h.DirHandler.Close()
}

type jmCloseCountingMeta struct {
	meta.Meta
	opens  int
	closes int
}

func (m *jmCloseCountingMeta) NewDirHandler(ctx meta.Context, inode meta.Ino, plus bool, entries []*meta.Entry) (meta.DirHandler, syscall.Errno) {
	dh, st := m.Meta.NewDirHandler(ctx, inode, plus, entries)
	if st != 0 {
		return nil, st
	}
	m.opens++
	return &jmCloseCountingDirHandler{DirHandler: dh, closes: &m.closes}, 0
}

func TestJMDoorMetaBackend(t *testing.T) {
	v, fileIno, data := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	sub, st := v.Mkdir(sctx, 1, "sub", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir: %s", st)
	}
	var wantSub []string
	for i := 0; i < 7; i++ {
		name := fmt.Sprintf("f%02d", i)
		e, fh, st := v.Create(sctx, sub.Inode, name, 0644, 0, syscall.O_RDWR)
		if st != 0 {
			t.Fatalf("create %s: %s", name, st)
		}
		v.Release(sctx, e.Inode, fh)
		wantSub = append(wantSub, name)
	}
	link, st := v.Symlink(sctx, "/clip.mov", 1, "sym")
	if st != 0 {
		t.Fatalf("symlink: %s", st)
	}

	cm := &jmCloseCountingMeta{Meta: v.Meta}
	v.Meta = cm
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	ctx := context.Background()

	// Lookup valid, missing, and special/invalid.
	a, st := e.Lookup(ctx, 1, []byte("clip.mov"))
	if st != 0 || a.Inode != uint64(fileIno) || a.Size != uint64(len(data)) {
		t.Fatalf("Lookup(clip.mov) = %+v, %s", a, st)
	}
	if _, st := e.Lookup(ctx, 1, []byte("nope")); st != syscall.ENOENT {
		t.Fatalf("Lookup(missing) = %s, want ENOENT", st)
	}
	for _, special := range []string{".control", ".jmcontrol", ".stats", ".config", ".trash"} {
		if _, st := e.Lookup(ctx, 1, []byte(special)); st != syscall.ENOENT {
			t.Fatalf("Lookup(1, %q) = %s, want ENOENT", special, st)
		}
	}
	if _, st := e.Lookup(ctx, jmDoorControlIno, []byte("x")); st != syscall.EINVAL {
		t.Fatalf("Lookup(special parent) = %s, want EINVAL", st)
	}

	// ReadDir on root strips ., .., and all internal special names.
	rootRep, st := e.ReadDir(ctx, 1, true, 0, 0, 0, nil)
	if st != 0 || !rootRep.EOF {
		t.Fatalf("ReadDir(root) = %+v, %s", rootRep, st)
	}
	var rootNames []string
	for _, ent := range rootRep.Entries {
		name := string(ent.Name)
		rootNames = append(rootNames, name)
		if name == "." || name == ".." || vfs.IsSpecialName(name) {
			t.Fatalf("ReadDir(root) leaked special entry %q", name)
		}
		if ent.Attr == nil || ent.Attr.Inode != ent.Ino {
			t.Fatalf("ReadDir(root, Plus=true) missing Attr for %+v", ent)
		}
	}
	slices.Sort(rootNames)
	if !slices.Equal(rootNames, []string{"clip.mov", "sub", "sym"}) {
		t.Fatalf("ReadDir(root) names = %v", rootNames)
	}

	// ReadDir pagination by MaxEntries and Plus=false using CookieVerf & AfterName.
	var got []string
	var off, verf uint64
	var after []byte
	for {
		rep, st := e.ReadDir(ctx, uint64(sub.Inode), false, off, 3, verf, after)
		if st != 0 {
			t.Fatalf("ReadDir(sub, off=%d) = %s", off, st)
		}
		for _, ent := range rep.Entries {
			if ent.Attr != nil {
				t.Fatalf("Plus=false included Attr for %q", ent.Name)
			}
			got = append(got, string(ent.Name))
			after = ent.Name
		}
		if rep.EOF {
			break
		}
		if rep.NextOffset <= off {
			t.Fatalf("non-advancing NextOffset %d <= %d", rep.NextOffset, off)
		}
		off = rep.NextOffset
		verf = rep.CookieVerf
	}
	slices.Sort(got)
	if !slices.Equal(got, wantSub) {
		t.Fatalf("paginated ReadDir(sub) = %v, want %v", got, wantSub)
	}
	// Multi-page ReadDir with CookieVerf invoked NewDirHandler ONLY ONCE!
	if cm.opens != 2 { // 1 for root + 1 for sub
		t.Fatalf("expected 2 total dir opens (1 root + 1 sub), got %d", cm.opens)
	}

	// Byte-budget pagination (small maxBytes) paginates without EMSGSIZE.
	got = nil
	off, verf, after = 0, 0, nil
	for {
		rep, st := e.readDirWithMaxBytes(ctx, uint64(sub.Inode), true, off, 4096, verf, after, 420)
		if st != 0 {
			t.Fatalf("budgeted ReadDir(off=%d) = %s", off, st)
		}
		b, err := json.Marshal(rep)
		if err != nil || len(b) > 420 {
			t.Fatalf("budgeted ReadDir encoded %d bytes (>420), err=%v", len(b), err)
		}
		for _, ent := range rep.Entries {
			got = append(got, string(ent.Name))
			after = ent.Name
		}
		if rep.EOF {
			break
		}
		off = rep.NextOffset
		verf = rep.CookieVerf
	}
	slices.Sort(got)
	if !slices.Equal(got, wantSub) {
		t.Fatalf("budgeted ReadDir(sub) = %v, want %v", got, wantSub)
	}

	// Past-EOF offset returns empty + EOF=true without panic.
	if rep, st := e.ReadDir(ctx, uint64(sub.Inode), false, 99999, 10, 0, nil); st != 0 || !rep.EOF || len(rep.Entries) != 0 {
		t.Fatalf("past-EOF ReadDir = %+v, %s", rep, st)
	}
	// Regular file ReadDir returns ENOTDIR (at offset 0 and >0).
	for _, o := range []uint64{0, 5} {
		if _, st := e.ReadDir(ctx, uint64(fileIno), false, o, 10, 0, nil); st != syscall.ENOTDIR {
			t.Fatalf("ReadDir(file, off=%d) = %s, want ENOTDIR", o, st)
		}
	}
	// Every Opendir released its DirHandler.
	if cm.opens == 0 || cm.opens != cm.closes {
		t.Fatalf("dir handles leaked: opens=%d closes=%d", cm.opens, cm.closes)
	}

	// Readlink valid + non-symlink + special/missing.
	if tgt, st := e.Readlink(ctx, uint64(link.Inode)); st != 0 || string(tgt) != "/clip.mov" {
		t.Fatalf("Readlink(sym) = %q, %s", tgt, st)
	}
	if _, st := e.Readlink(ctx, uint64(fileIno)); st != syscall.EINVAL {
		t.Fatalf("Readlink(file) = %s, want EINVAL", st)
	}
	if _, st := e.Readlink(ctx, 999999); st != syscall.ENOENT {
		t.Fatalf("Readlink(missing) = %s, want ENOENT", st)
	}
	if _, st := e.Readlink(ctx, jmDoorControlIno); st != syscall.EINVAL {
		t.Fatalf("Readlink(special) = %s, want EINVAL", st)
	}

	// StatFS returns volume counters.
	if sf, st := e.StatFS(ctx); st != 0 || sf.Total == 0 || sf.IUsed == 0 {
		t.Fatalf("StatFS = %+v, %s", sf, st)
	}
}

func TestJMDoorMetaRoundTrip(t *testing.T) {
	v, fileIno, data := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	if _, st := v.Symlink(sctx, "/clip.mov", 1, "sym"); st != 0 {
		t.Fatalf("symlink: %s", st)
	}
	token := bytes.Repeat([]byte{11}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	defer stop()

	c, err := net.Dial("unix", path)
	if err != nil {
		for i := 0; i < 100 && err != nil; i++ {
			time.Sleep(20 * time.Millisecond)
			c, err = net.Dial("unix", path)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	defer c.Close()

	hb, _ := json.Marshal(wire.HelloRequest{ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor, Token: hex.EncodeToString(token)})
	hr := jmDoorCall(t, c, wire.OpHello, hb)
	var hello wire.HelloReply
	if hr.Status != 0 || json.Unmarshal(hr.Body, &hello) != nil {
		t.Fatalf("hello: status %d", hr.Status)
	}
	for _, op := range []string{"lookup", "readdir", "readlink", "statfs"} {
		if !slices.Contains(hello.Ops, op) {
			t.Fatalf("hello missing %s: %v", op, hello.Ops)
		}
	}

	// Lookup valid + special name refused + >255B ENAMETOOLONG.
	lb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte("clip.mov")})
	r := jmDoorCall(t, c, wire.OpLookup, lb)
	var lr wire.LookupReply
	if r.Status != 0 || json.Unmarshal(r.Body, &lr) != nil || lr.Attr.Inode != uint64(fileIno) || lr.Attr.Size != uint64(len(data)) {
		t.Fatalf("OpLookup: status %d %s", r.Status, r.Body)
	}
	for _, bad := range [][]byte{{}, []byte("a/b"), []byte("a\x00b")} {
		bb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: bad})
		if r := jmDoorCall(t, c, wire.OpLookup, bb); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("OpLookup(%q) = %d, want EINVAL", bad, r.Status)
		}
	}
	bb256, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: bytes.Repeat([]byte("x"), 256)})
	if r := jmDoorCall(t, c, wire.OpLookup, bb256); r.Status != uint32(syscall.ENAMETOOLONG) {
		t.Fatalf("OpLookup(256B) = %d, want ENAMETOOLONG", r.Status)
	}
	for _, sp := range []string{".control", ".jmcontrol", ".stats", ".config"} {
		bb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte(sp)})
		if r := jmDoorCall(t, c, wire.OpLookup, bb); r.Status != uint32(syscall.ENOENT) {
			t.Fatalf("OpLookup(%q) = %d, want ENOENT", sp, r.Status)
		}
	}

	// ReadDir root.
	db, _ := json.Marshal(wire.ReadDirRequest{Ino: 1, Plus: true})
	r = jmDoorCall(t, c, wire.OpReadDir, db)
	var dr wire.ReadDirReply
	if r.Status != 0 || json.Unmarshal(r.Body, &dr) != nil || len(dr.Entries) != 2 || !dr.EOF {
		t.Fatalf("OpReadDir = status %d %+v", r.Status, dr)
	}

	// Readlink sym.
	symAttr, st := (&jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}).Lookup(context.Background(), 1, []byte("sym"))
	if st != 0 {
		t.Fatal(st)
	}
	rlb, _ := json.Marshal(wire.ReadlinkRequest{Ino: symAttr.Inode})
	r = jmDoorCall(t, c, wire.OpReadlink, rlb)
	var rlr wire.ReadlinkReply
	if r.Status != 0 || json.Unmarshal(r.Body, &rlr) != nil || string(rlr.Target) != "/clip.mov" {
		t.Fatalf("OpReadlink = status %d %+v", r.Status, rlr)
	}

	// StatFS.
	r = jmDoorCall(t, c, wire.OpStatFS, nil)
	var sfr wire.StatFSReply
	if r.Status != 0 || json.Unmarshal(r.Body, &sfr) != nil || sfr.Total == 0 {
		t.Fatalf("OpStatFS = status %d %+v", r.Status, sfr)
	}
}

func TestJMDoorMetaSubdirSpecialNamesAndDots(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	proj, st := v.Mkdir(sctx, 1, "proj", 0755, 0)
	if st != 0 {
		t.Fatalf("mkdir proj: %s", st)
	}
	for _, name := range []string{".config", ".stats", ".trash"} {
		e, fh, st := v.Create(sctx, proj.Inode, name, 0644, 0, syscall.O_RDWR)
		if st != 0 {
			t.Fatalf("create proj/%s: %s", name, st)
		}
		v.Release(sctx, e.Inode, fh)
	}

	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	ctx := context.Background()

	// Subdir .config, .stats, .trash MUST resolve in Lookup and appear in ReadDir!
	for _, name := range []string{".config", ".stats", ".trash"} {
		if _, st := e.Lookup(ctx, uint64(proj.Inode), []byte(name)); st != 0 {
			t.Fatalf("Lookup(proj, %q) = %s, want 0", name, st)
		}
		if _, st := e.Lookup(ctx, 1, []byte(name)); st != syscall.ENOENT {
			t.Fatalf("Lookup(root, %q) = %s, want ENOENT", name, st)
		}
	}
	for _, ctl := range []string{".control", ".jmcontrol"} {
		if _, st := e.Lookup(ctx, uint64(proj.Inode), []byte(ctl)); st != syscall.ENOENT {
			t.Fatalf("Lookup(proj, %q) = %s, want ENOENT", ctl, st)
		}
	}

	rep, st := e.ReadDir(ctx, uint64(proj.Inode), true, 0, 0, 0, nil)
	if st != 0 || !rep.EOF {
		t.Fatalf("ReadDir(proj) = %+v, %s", rep, st)
	}
	var names []string
	for _, ent := range rep.Entries {
		names = append(names, string(ent.Name))
	}
	if !slices.Equal(names, []string{".config", ".stats", ".trash"}) {
		t.Fatalf("ReadDir(proj) = %v, want [.config .stats .trash]", names)
	}

	// "." and ".." lookup (for NFS LOOKUPP).
	if a, st := e.Lookup(ctx, uint64(proj.Inode), []byte(".")); st != 0 || a.Inode != uint64(proj.Inode) {
		t.Fatalf("Lookup(proj, '.') = %+v, %s", a, st)
	}
	if a, st := e.Lookup(ctx, uint64(proj.Inode), []byte("..")); st != 0 || a.Inode != 1 {
		t.Fatalf("Lookup(proj, '..') = %+v, %s; want 1", a, st)
	}
	if a, st := e.Lookup(ctx, 1, []byte("..")); st != 0 || a.Inode != 1 {
		t.Fatalf("Lookup(root, '..') = %+v, %s; want 1", a, st)
	}
}

func TestJMDoorMetaReadDirSnapshotMutationAndCacheBounds(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	sub, st := v.Mkdir(sctx, 1, "mut", 0755, 0)
	if st != 0 {
		t.Fatal(st)
	}
	for i := 0; i < 9; i++ {
		e, fh, st := v.Create(sctx, sub.Inode, fmt.Sprintf("f%02d", i), 0644, 0, syscall.O_RDWR)
		if st != 0 {
			t.Fatal(st)
		}
		v.Release(sctx, e.Inode, fh)
	}

	cm := &jmCloseCountingMeta{Meta: v.Meta}
	v.Meta = cm
	now := time.Unix(1000, 0)
	e := &jmDoorVFS{
		jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format},
		dirCache:    dirSnapshotCache{now: func() time.Time { return now }, maxSnapshots: 2, ttl: 10 * time.Second},
	}
	ctx := context.Background()

	// Page 1 returns f00, f01, f02 and caches snapshot.
	p1, st := e.ReadDir(ctx, uint64(sub.Inode), false, 0, 3, 0, nil)
	if st != 0 || p1.EOF || p1.CookieVerf == 0 || len(p1.Entries) != 3 {
		t.Fatalf("p1 = %+v, %s", p1, st)
	}
	// Delete f00 while paging with CookieVerf -> snapshot hit still serves f03..f08 with 1 total dir open!
	if st := v.Unlink(sctx, sub.Inode, "f00"); st != 0 {
		t.Fatalf("unlink f00: %s", st)
	}
	p2, st := e.ReadDir(ctx, uint64(sub.Inode), false, p1.NextOffset, 3, p1.CookieVerf, p1.Entries[2].Name)
	if st != 0 || p2.EOF || p2.CookieVerf != p1.CookieVerf || len(p2.Entries) != 3 {
		t.Fatalf("p2 = %+v, %s", p2, st)
	}
	p3, st := e.ReadDir(ctx, uint64(sub.Inode), false, p2.NextOffset, 3, p2.CookieVerf, p2.Entries[2].Name)
	if st != 0 || !p3.EOF || len(p3.Entries) != 3 {
		t.Fatalf("p3 = %+v, %s", p3, st)
	}
	if cm.opens != 1 {
		t.Fatalf("snapshot paging did %d dir opens, want 1", cm.opens)
	}
	// Snapshot must be deleted on EOF.
	if len(e.dirCache.byVerf) != 0 || e.dirCache.totalEntries != 0 {
		t.Fatalf("snapshot not freed on EOF: count=%d entries=%d", len(e.dirCache.byVerf), e.dirCache.totalEntries)
	}

	// Recreate f00, get page 1, delete f00 AND expire snapshot via TTL -> AfterName resumes at f03 with zero skips/dupes!
	ef00, fh00, st := v.Create(sctx, sub.Inode, "f00", 0644, 0, syscall.O_RDWR)
	if st != 0 {
		t.Fatal(st)
	}
	v.Release(sctx, ef00.Inode, fh00)
	p1, st = e.ReadDir(ctx, uint64(sub.Inode), false, 0, 3, 0, nil)
	if st != 0 || p1.CookieVerf == 0 {
		t.Fatalf("p1(2) = %+v, %s", p1, st)
	}
	if st := v.Unlink(sctx, sub.Inode, "f00"); st != 0 {
		t.Fatal(st)
	}
	now = now.Add(11 * time.Second) // expire snapshot
	var tail []string
	off, verf, after := p1.NextOffset, p1.CookieVerf, p1.Entries[2].Name
	for {
		rep, st := e.ReadDir(ctx, uint64(sub.Inode), false, off, 3, verf, after)
		if st != 0 {
			t.Fatalf("resumed ReadDir = %s", st)
		}
		for _, ent := range rep.Entries {
			tail = append(tail, string(ent.Name))
			after = ent.Name
		}
		if rep.EOF {
			break
		}
		off = rep.NextOffset
		verf = rep.CookieVerf
	}
	if !slices.Equal(tail, []string{"f03", "f04", "f05", "f06", "f07", "f08"}) {
		t.Fatalf("AfterName resumed tail = %v, want [f03..f08]", tail)
	}

	// LRU cap (maxSnapshots = 2): adding 3rd snapshot evicts oldest without leaking.
	d2, _ := v.Mkdir(sctx, 1, "d2", 0755, 0)
	d3, _ := v.Mkdir(sctx, 1, "d3", 0755, 0)
	for _, dir := range []*meta.Entry{d2, d3} {
		for i := 0; i < 4; i++ {
			fe, ffh, _ := v.Create(sctx, dir.Inode, fmt.Sprintf("x%d", i), 0644, 0, syscall.O_RDWR)
			v.Release(sctx, fe.Inode, ffh)
		}
	}
	rA, _ := e.ReadDir(ctx, uint64(sub.Inode), false, 0, 2, 0, nil)
	now = now.Add(time.Second)
	rB, _ := e.ReadDir(ctx, uint64(d2.Inode), false, 0, 2, 0, nil)
	now = now.Add(time.Second)
	rC, _ := e.ReadDir(ctx, uint64(d3.Inode), false, 0, 2, 0, nil)
	if len(e.dirCache.byVerf) != 2 {
		t.Fatalf("LRU cache size = %d, want 2", len(e.dirCache.byVerf))
	}
	if _, ok := e.dirCache.get(rA.CookieVerf, uint64(sub.Inode), false); ok {
		t.Fatal("oldest snapshot was not evicted by LRU")
	}
	if _, ok := e.dirCache.get(rB.CookieVerf, uint64(d2.Inode), false); !ok {
		t.Fatal("second snapshot missing")
	}
	if _, ok := e.dirCache.get(rC.CookieVerf, uint64(d3.Inode), false); !ok {
		t.Fatal("newest snapshot missing")
	}
}

type jmPartialAttrDirHandler struct {
	meta.DirHandler
}

func (h *jmPartialAttrDirHandler) List(ctx meta.Context, offset int) ([]*meta.Entry, syscall.Errno) {
	ents, st := h.DirHandler.List(ctx, offset)
	if st != 0 {
		return nil, st
	}
	for _, ent := range ents {
		if string(ent.Name) == "incomplete" {
			ent.Attr = &meta.Attr{Typ: meta.TypeFile, Full: false}
		}
	}
	return ents, 0
}

type jmPartialAttrMeta struct {
	meta.Meta
}

func (m *jmPartialAttrMeta) NewDirHandler(ctx meta.Context, inode meta.Ino, plus bool, entries []*meta.Entry) (meta.DirHandler, syscall.Errno) {
	dh, st := m.Meta.NewDirHandler(ctx, inode, plus, entries)
	if st != 0 {
		return nil, st
	}
	return &jmPartialAttrDirHandler{DirHandler: dh}, 0
}

func TestJMDoorMetaReadDirIncompleteAttrNotFabricated(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	sub, _ := v.Mkdir(sctx, 1, "partial", 0755, 0)
	f1, fh1, _ := v.Create(sctx, sub.Inode, "complete", 0644, 0, syscall.O_RDWR)
	_ = v.Write(sctx, f1.Inode, []byte("hello"), 0, fh1)
	_ = v.Flush(sctx, f1.Inode, fh1, 0)
	v.Release(sctx, f1.Inode, fh1)
	f2, fh2, _ := v.Create(sctx, sub.Inode, "incomplete", 0644, 0, syscall.O_RDWR)
	v.Release(sctx, f2.Inode, fh2)

	v.Meta = &jmPartialAttrMeta{Meta: v.Meta}
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	rep, st := e.ReadDir(context.Background(), uint64(sub.Inode), true, 0, 0, 0, nil)
	if st != 0 || len(rep.Entries) != 2 {
		t.Fatalf("ReadDir = %+v, %s", rep, st)
	}
	for _, ent := range rep.Entries {
		switch string(ent.Name) {
		case "complete":
			if ent.Attr == nil || ent.Attr.Size != 5 || ent.Attr.Mode != 0644 {
				t.Fatalf("complete entry Attr = %+v", ent.Attr)
			}
		case "incomplete":
			if ent.Attr != nil {
				t.Fatalf("incomplete entry fabricated Attr = %+v, want nil", ent.Attr)
			}
		default:
			t.Fatalf("unexpected entry %q", ent.Name)
		}
	}
}

func TestJMDoorMetaNonUTF8BytesOverWire(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	rawFile := "caf\xe9.mov"
	rawTarget := "tgt\xff"
	fe, fh, st := v.Create(sctx, 1, rawFile, 0644, 0, syscall.O_RDWR)
	if st != 0 {
		t.Fatalf("create non-UTF-8: %s", st)
	}
	v.Release(sctx, fe.Inode, fh)
	se, st := v.Symlink(sctx, rawTarget, 1, "rawsym")
	if st != 0 {
		t.Fatalf("symlink non-UTF-8: %s", st)
	}

	token := bytes.Repeat([]byte{12}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	defer stop()
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}

	lb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte(rawFile)})
	r := jmDoorCall(t, c, wire.OpLookup, lb)
	var lr wire.LookupReply
	if r.Status != 0 || json.Unmarshal(r.Body, &lr) != nil || lr.Attr.Inode != uint64(fe.Inode) {
		t.Fatalf("Lookup non-UTF-8 = status %d %+v", r.Status, lr)
	}

	db, _ := json.Marshal(wire.ReadDirRequest{Ino: 1, Plus: false})
	r = jmDoorCall(t, c, wire.OpReadDir, db)
	var dr wire.ReadDirReply
	if r.Status != 0 || json.Unmarshal(r.Body, &dr) != nil {
		t.Fatalf("ReadDir = status %d", r.Status)
	}
	found := false
	for _, ent := range dr.Entries {
		if bytes.Equal(ent.Name, []byte(rawFile)) {
			found = true
		}
	}
	if !found {
		t.Fatalf("ReadDir did not return exact bytes %x: %+v", []byte(rawFile), dr.Entries)
	}

	rlb, _ := json.Marshal(wire.ReadlinkRequest{Ino: uint64(se.Inode)})
	r = jmDoorCall(t, c, wire.OpReadlink, rlb)
	var rlr wire.ReadlinkReply
	if r.Status != 0 || json.Unmarshal(r.Body, &rlr) != nil || !bytes.Equal(rlr.Target, []byte(rawTarget)) {
		t.Fatalf("Readlink non-UTF-8 = status %d %x, want %x", r.Status, rlr.Target, []byte(rawTarget))
	}
}

func TestJMDoorMetaDedupAndCookieSeed(t *testing.T) {
	// M-1: deduplicate adjacent equal Names after sorting.
	dups := []wire.ReadDirEntry{
		{Name: []byte("a"), Ino: 10},
		{Name: []byte("b"), Ino: 11},
		{Name: []byte("b"), Ino: 12},
		{Name: []byte("c"), Ino: 13},
		{Name: []byte("c"), Ino: 14},
		{Name: []byte("c"), Ino: 15},
		{Name: []byte("d"), Ino: 16},
	}
	got := dedupSortedDirEntries(dups)
	var names []string
	for _, ent := range got {
		names = append(names, string(ent.Name))
	}
	if !slices.Equal(names, []string{"a", "b", "c", "d"}) {
		t.Fatalf("dedupSortedDirEntries = %v, want [a b c d]", names)
	}
	if len(dedupSortedDirEntries(nil)) != 0 || len(dedupSortedDirEntries([]wire.ReadDirEntry{{Name: []byte("x")}})) != 1 {
		t.Fatal("dedupSortedDirEntries failed on 0/1 length slice")
	}

	// Concurrent ReadDir readers under -race against the snapshot cache.
	v, _, _ := jmDoorTestVFS(t)
	sctx := vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	extra, efh, est := v.Create(sctx, 1, "extra.mov", 0644, 0, syscall.O_RDWR)
	if est != 0 {
		t.Fatal(est)
	}
	v.Release(sctx, extra.Inode, efh)
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p1, st := e.ReadDir(context.Background(), 1, true, 0, 1, 0, nil)
			if st != 0 || len(p1.Entries) != 1 || p1.EOF || p1.CookieVerf == 0 {
				t.Errorf("concurrent ReadDir p1 = %+v, %s", p1, st)
				return
			}
			p2, st := e.ReadDir(context.Background(), 1, true, p1.NextOffset, 1, p1.CookieVerf, p1.Entries[0].Name)
			if st != 0 || len(p2.Entries) != 1 || !p2.EOF {
				t.Errorf("concurrent ReadDir p2 = %+v, %s", p2, st)
			}
		}()
	}
	wg.Wait()

	// M-2: two dirSnapshotCache instances seed distinct non-zero random CookieVerfs.
	var c1, c2 dirSnapshotCache
	sample := []wire.ReadDirEntry{{Name: []byte("x"), Ino: 10}}
	v1 := c1.put(1, false, sample)
	v2 := c2.put(1, false, sample)
	if v1 == 0 || v2 == 0 || v1 == v2 {
		t.Fatalf("snapshot cookies not distinct non-zero random values: v1=%d v2=%d", v1, v2)
	}
	// Wrap-around past ^uint64(0) skips 0.
	c3 := dirSnapshotCache{seeded: true, nextVerf: ^uint64(0)}
	if v3 := c3.put(1, false, sample); v3 != 1 {
		t.Fatalf("wrapped CookieVerf = %d, want 1", v3)
	}
}

func TestJMDoorWriteBackend(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{27}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	defer stop()
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Create -> Write -> Fsync -> Release -> Open (RO) -> Read exact bytes.
	cb, _ := json.Marshal(wire.CreateRequest{Parent: 1, Name: []byte("step5.bin"), Mode: 0o644})
	r := jmDoorCall(t, c, wire.OpCreate, cb)
	if r.Status != 0 {
		t.Fatalf("Create status = %d", r.Status)
	}
	var cr wire.CreateReply
	if err := json.Unmarshal(r.Body, &cr); err != nil || cr.FH == 0 || cr.Attr.Inode == 0 {
		t.Fatalf("CreateReply = %+v, err=%v", cr, err)
	}
	want := bytes.Repeat([]byte("JUICEMOUNT-STEP5-"), 5000)
	if r := jmDoorCall(t, c, wire.OpWrite, wire.EncodeWrite(cr.FH, 0, want)); r.Status != 0 {
		t.Fatalf("Write status = %d", r.Status)
	} else if n, err := wire.DecodeWriteReply(r.Body); err != nil || n != uint32(len(want)) {
		t.Fatalf("WriteReply = %d, %v", n, err)
	}
	fsb, _ := json.Marshal(wire.FsyncRequest{FH: cr.FH, Ino: cr.Attr.Inode, Flush: true})
	if r := jmDoorCall(t, c, wire.OpFsync, fsb); r.Status != 0 {
		t.Fatalf("Fsync status = %d", r.Status)
	}
	relb, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: cr.FH})
	if r := jmDoorCall(t, c, wire.OpRelease, relb); r.Status != 0 {
		t.Fatalf("Release status = %d", r.Status)
	}

	ob, _ := json.Marshal(wire.OpenRequest{Inode: cr.Attr.Inode})
	r = jmDoorCall(t, c, wire.OpOpen, ob)
	var or wire.OpenReply
	if r.Status != 0 || json.Unmarshal(r.Body, &or) != nil {
		t.Fatalf("Open RO status = %d", r.Status)
	}
	rr := jmDoorCall(t, c, wire.OpRead, wire.ReadArgs{Inode: cr.Attr.Inode, Handle: or.Handle, Offset: 0, Length: uint32(len(want))}.Encode())
	if rr.Status != 0 || !bytes.Equal(rr.Body, want) {
		t.Fatalf("Read after Create/Write/Fsync/Release failed: status=%d len=%d", rr.Status, len(rr.Body))
	}
	relRO, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: or.Handle})
	_ = jmDoorCall(t, c, wire.OpRelease, relRO)

	// 2. OpenWrite + OpenFlagTrunc in-place overwrite.
	owb, _ := json.Marshal(wire.OpenRequest{Inode: cr.Attr.Inode, Flags: wire.OpenFlagWrite | wire.OpenFlagTrunc})
	r = jmDoorCall(t, c, wire.OpOpen, owb)
	var owr wire.OpenReply
	if r.Status != 0 || json.Unmarshal(r.Body, &owr) != nil || owr.Attr.Size != 0 {
		t.Fatalf("OpenWrite+Trunc = status %d %+v", r.Status, owr)
	}
	short := []byte("truncated-overwrite")
	if r := jmDoorCall(t, c, wire.OpWrite, wire.EncodeWrite(owr.Handle, 0, short)); r.Status != 0 {
		t.Fatalf("Write after trunc = %d", r.Status)
	}
	relOW, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: owr.Handle})
	if r := jmDoorCall(t, c, wire.OpRelease, relOW); r.Status != 0 {
		t.Fatalf("Release after trunc write = %d", r.Status)
	}
	r = jmDoorCall(t, c, wire.OpOpen, ob)
	_ = json.Unmarshal(r.Body, &or)
	rr = jmDoorCall(t, c, wire.OpRead, wire.ReadArgs{Inode: cr.Attr.Inode, Handle: or.Handle, Offset: 0, Length: 1024}.Encode())
	if rr.Status != 0 || !bytes.Equal(rr.Body, short) {
		t.Fatalf("Read after OpenWrite+Trunc = %q (status %d), want %q", rr.Body, rr.Status, short)
	}
	relRO, _ = json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: or.Handle})
	_ = jmDoorCall(t, c, wire.OpRelease, relRO)

	// 3. Mkdir / Rename (normal, NoReplace->EEXIST, cross-dir) / SetAttr / Symlink / Link / Unlink / Rmdir.
	mkb, _ := json.Marshal(wire.MkdirRequest{Parent: 1, Name: []byte("d1"), Mode: 0o755})
	r = jmDoorCall(t, c, wire.OpMkdir, mkb)
	var d1 wire.Attr
	if r.Status != 0 || json.Unmarshal(r.Body, &d1) != nil {
		t.Fatalf("Mkdir d1 = %d", r.Status)
	}
	mkb2, _ := json.Marshal(wire.MkdirRequest{Parent: 1, Name: []byte("d2"), Mode: 0o755})
	r = jmDoorCall(t, c, wire.OpMkdir, mkb2)
	var d2 wire.Attr
	if r.Status != 0 || json.Unmarshal(r.Body, &d2) != nil {
		t.Fatalf("Mkdir d2 = %d", r.Status)
	}

	// Create target in d2 so RenameFlagNoReplace returns EEXIST.
	cb2, _ := json.Marshal(wire.CreateRequest{Parent: d2.Inode, Name: []byte("taken"), Mode: 0o644})
	r = jmDoorCall(t, c, wire.OpCreate, cb2)
	var cr2 wire.CreateReply
	_ = json.Unmarshal(r.Body, &cr2)
	rel2, _ := json.Marshal(wire.ReleaseRequest{Inode: cr2.Attr.Inode, Handle: cr2.FH})
	_ = jmDoorCall(t, c, wire.OpRelease, rel2)

	rnb, _ := json.Marshal(wire.RenameRequest{Parent: 1, Name: []byte("step5.bin"), NewParent: d2.Inode, NewName: []byte("taken"), Flags: wire.RenameFlagNoReplace})
	if r := jmDoorCall(t, c, wire.OpRename, rnb); r.Status != uint32(syscall.EEXIST) {
		t.Fatalf("Rename NoReplace on existing = %d, want EEXIST", r.Status)
	}
	rnb, _ = json.Marshal(wire.RenameRequest{Parent: 1, Name: []byte("step5.bin"), NewParent: d2.Inode, NewName: []byte("moved.bin")})
	if r := jmDoorCall(t, c, wire.OpRename, rnb); r.Status != 0 {
		t.Fatalf("cross-dir Rename = %d", r.Status)
	}

	sab, _ := json.Marshal(wire.SetAttrRequest{
		Ino: cr.Attr.Inode, Set: wire.SetAttrMode | wire.SetAttrSize | wire.SetAttrMtime,
		Mode: 0o600, Size: 5, Mtime: 1700000000, Mtimensec: 123,
	})
	r = jmDoorCall(t, c, wire.OpSetAttr, sab)
	var sa wire.Attr
	if r.Status != 0 || json.Unmarshal(r.Body, &sa) != nil || sa.Mode&0o777 != 0o600 || sa.Size != 5 || sa.Mtime != 1700000000*1e9+123 {
		t.Fatalf("SetAttr = status %d %+v", r.Status, sa)
	}

	rawTgt := []byte("/dir/caf\xe9\xff")
	slb, _ := json.Marshal(wire.SymlinkRequest{Parent: d1.Inode, Name: []byte("sym"), Target: rawTgt})
	r = jmDoorCall(t, c, wire.OpSymlink, slb)
	var sla wire.Attr
	if r.Status != 0 || json.Unmarshal(r.Body, &sla) != nil {
		t.Fatalf("Symlink = %d", r.Status)
	}
	rlb, _ := json.Marshal(wire.ReadlinkRequest{Ino: sla.Inode})
	r = jmDoorCall(t, c, wire.OpReadlink, rlb)
	var rlr wire.ReadlinkReply
	if r.Status != 0 || json.Unmarshal(r.Body, &rlr) != nil || !bytes.Equal(rlr.Target, rawTgt) {
		t.Fatalf("Readlink = %d %x, want %x", r.Status, rlr.Target, rawTgt)
	}

	lnb, _ := json.Marshal(wire.LinkRequest{Ino: cr.Attr.Inode, NewParent: d1.Inode, NewName: []byte("hard")})
	r = jmDoorCall(t, c, wire.OpLink, lnb)
	var la wire.Attr
	if r.Status != 0 || json.Unmarshal(r.Body, &la) != nil || la.Nlink != 2 {
		t.Fatalf("Link = status %d %+v", r.Status, la)
	}

	for _, name := range []string{"sym", "hard"} {
		ub, _ := json.Marshal(wire.UnlinkRequest{Parent: d1.Inode, Name: []byte(name)})
		if r := jmDoorCall(t, c, wire.OpUnlink, ub); r.Status != 0 {
			t.Fatalf("Unlink(%s) = %d", name, r.Status)
		}
	}
	rmb, _ := json.Marshal(wire.RmdirRequest{Parent: 1, Name: []byte("d1")})
	if r := jmDoorCall(t, c, wire.OpRmdir, rmb); r.Status != 0 {
		t.Fatalf("Rmdir d1 = %d", r.Status)
	}

	// 4. OpControl 1101..1104 through the door.
	r = jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMReserveInodes, binary.BigEndian.AppendUint32(nil, 2)))
	if r.Status != 0 || len(r.Body) != 13 || r.Body[0] != 0 {
		t.Fatalf("OpControl 1101 = status %d body %x", r.Status, r.Body)
	}
	ino0 := binary.BigEndian.Uint64(r.Body[1:9])
	mk1102 := binary.BigEndian.AppendUint64(nil, 1)
	mk1102 = binary.BigEndian.AppendUint64(mk1102, ino0)
	mk1102 = binary.BigEndian.AppendUint16(mk1102, 0o755)
	mk1102 = binary.BigEndian.AppendUint16(mk1102, 0)
	mk1102 = append(mk1102, 6)
	mk1102 = append(mk1102, "resdir"...)
	if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMMkdirInode, mk1102)); r.Status != 0 || len(r.Body) != 1 || r.Body[0] != 0 {
		t.Fatalf("OpControl 1102 = status %d body %x", r.Status, r.Body)
	}
	rel1103 := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, ino0+1), 1)
	if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMReleaseInodes, rel1103)); r.Status != 0 || len(r.Body) != 5 || r.Body[0] != 0 || binary.BigEndian.Uint32(r.Body[1:]) != 1 {
		t.Fatalf("OpControl 1103 = status %d body %x", r.Status, r.Body)
	}
	// 1104 reaches jmHandleCreateFiles (memkv returns marked ENOTSUP reply rather than server EPERM).
	p1104 := binary.BigEndian.AppendUint16(nil, 1)
	p1104 = binary.BigEndian.AppendUint64(p1104, 1)
	p1104 = binary.BigEndian.AppendUint64(p1104, 0)
	p1104 = binary.BigEndian.AppendUint16(p1104, 0o644)
	p1104 = binary.BigEndian.AppendUint16(p1104, 0)
	p1104 = binary.BigEndian.AppendUint64(p1104, 1700000000)
	p1104 = binary.BigEndian.AppendUint32(p1104, 0)
	p1104 = append(p1104, 4)
	p1104 = append(p1104, "f104"...)
	p1104 = binary.BigEndian.AppendUint32(p1104, 2)
	p1104 = append(p1104, "hi"...)
	if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMCreateFiles, p1104)); r.Status != 0 || len(r.Body) < 2 || r.Body[0] != 0xA5 {
		t.Fatalf("OpControl 1104 = status %d body %x", r.Status, r.Body)
	}

	// 5. Read-only jmDoorVFS refuses all write ops and write control cmds (M-1).
	roDoor := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format, ro: true}}
	if _, st := roDoor.Mkdir(context.Background(), 1, []byte("ro"), 0o755, 0); st != syscall.EROFS {
		t.Fatalf("roDoor.Mkdir = %v, want EROFS", st)
	}
	if _, _, st := roDoor.OpenWrite(context.Background(), cr.Attr.Inode, wire.OpenFlagWrite); st != syscall.EROFS {
		t.Fatalf("roDoor.OpenWrite = %v, want EROFS", st)
	}
	if _, st := roDoor.Control(context.Background(), meta.JMReserveInodes, binary.BigEndian.AppendUint32(nil, 1)); st != syscall.EROFS {
		t.Fatalf("roDoor.Control(1101) = %v, want EROFS", st)
	}
}

func TestJMDoorWriteRegressions(t *testing.T) {
	// H-2: 0444 and FlagImmutable files must refuse Create(flags=0/Trunc) and OpenWrite(Trunc)
	// with both OpenCache=0 and OpenCache=5s, leaving file contents intact.
	for _, openCache := range []time.Duration{0, 5 * time.Second} {
		v, _, _ := jmDoorTestVFS(t)
		v.Conf.Meta.OpenCache = openCache
		e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
		ctx := context.Background()

		// Brand-new Create with mode 0444 succeeds (POSIX).
		fhNew, aNew, st := e.Create(ctx, 1, []byte("new0444"), 0o444, 0, 0)
		if st != 0 {
			t.Fatalf("OpenCache=%v brand-new Create(0444): %s", openCache, st)
		}
		if _, st := e.Write(ctx, aNew.Inode, fhNew, []byte("keepme"), 0); st != 0 {
			t.Fatalf("Write to new 0444: %s", st)
		}
		_ = e.Fsync(ctx, aNew.Inode, fhNew, true)
		e.Release(aNew.Inode, fhNew)

		// Warm open cache via read-only Open when OpenCache > 0.
		if rofh, _, st := e.Open(ctx, aNew.Inode); st != 0 {
			t.Fatalf("Open(0444) RO: %s", st)
		} else {
			e.Release(aNew.Inode, rofh)
		}

		// Non-root: existing 0444 must refuse Create(0), Create(Trunc), OpenWrite(Trunc).
		if os.Getuid() != 0 {
			if _, _, st := e.Create(ctx, 1, []byte("new0444"), 0o644, 0, 0); st != syscall.EACCES {
				t.Fatalf("OpenCache=%v Create(0) on 0444 = %v, want EACCES", openCache, st)
			}
			if _, _, st := e.Create(ctx, 1, []byte("new0444"), 0o644, 0, wire.CreateFlagTrunc); st != syscall.EACCES {
				t.Fatalf("OpenCache=%v Create(Trunc) on 0444 = %v, want EACCES", openCache, st)
			}
			if _, _, st := e.OpenWrite(ctx, aNew.Inode, wire.OpenFlagWrite|wire.OpenFlagTrunc); st != syscall.EACCES {
				t.Fatalf("OpenCache=%v OpenWrite(Trunc) on 0444 = %v, want EACCES", openCache, st)
			}
		}

		// FlagImmutable (even as root): must refuse Create(0), Create(Trunc), OpenWrite(Trunc).
		fhImm, aImm, st := e.Create(ctx, 1, []byte("imm"), 0o644, 0, 0)
		if st != 0 {
			t.Fatalf("Create(imm): %s", st)
		}
		_, _ = e.Write(ctx, aImm.Inode, fhImm, []byte("immutable-data"), 0)
		_ = e.Fsync(ctx, aImm.Inode, fhImm, true)
		e.Release(aImm.Inode, fhImm)
		if st := v.Meta.SetAttr(meta.Background(), meta.Ino(aImm.Inode), meta.SetAttrFlag, 0, &meta.Attr{Flags: meta.FlagImmutable}); st != 0 {
			t.Fatalf("SetAttr FlagImmutable: %s", st)
		}
		if rofh, _, st := e.Open(ctx, aImm.Inode); st != 0 {
			t.Fatalf("Open(imm) RO: %s", st)
		} else {
			e.Release(aImm.Inode, rofh)
		}
		if _, _, st := e.Create(ctx, 1, []byte("imm"), 0o644, 0, 0); st != syscall.EPERM {
			t.Fatalf("OpenCache=%v Create(0) on FlagImmutable = %v, want EPERM", openCache, st)
		}
		if _, _, st := e.Create(ctx, 1, []byte("imm"), 0o644, 0, wire.CreateFlagTrunc); st != syscall.EPERM {
			t.Fatalf("OpenCache=%v Create(Trunc) on FlagImmutable = %v, want EPERM", openCache, st)
		}
		if _, _, st := e.OpenWrite(ctx, aImm.Inode, wire.OpenFlagWrite|wire.OpenFlagTrunc); st != syscall.EPERM {
			t.Fatalf("OpenCache=%v OpenWrite(Trunc) on FlagImmutable = %v, want EPERM", openCache, st)
		}
		// Verify contents and size stayed intact.
		if aGot, st := e.GetAttr(ctx, aImm.Inode); st != 0 || aGot.Size != 14 {
			t.Fatalf("imm attr after refused creates: %+v, %s", aGot, st)
		}
		// Create on existing directory -> EISDIR.
		if _, st := e.Mkdir(ctx, 1, []byte("subdir"), 0o755, 0); st != 0 {
			t.Fatal(st)
		}
		if _, _, st := e.Create(ctx, 1, []byte("subdir"), 0o644, 0, 0); st != syscall.EISDIR {
			t.Fatalf("Create on existing dir = %v, want EISDIR", st)
		}
	}

	// M-3: cancelled context returns ETIMEDOUT immediately without mutating.
	v, ino, _ := jmDoorTestVFS(t)
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, st := e.Mkdir(cctx, 1, []byte("never"), 0o755, 0); st != syscall.ETIMEDOUT {
		t.Fatalf("cancelled Mkdir = %v, want ETIMEDOUT", st)
	}
	if _, st := e.Lookup(context.Background(), 1, []byte("never")); st != syscall.ENOENT {
		t.Fatalf("cancelled Mkdir created directory: %v", st)
	}
	if _, _, st := e.Open(cctx, uint64(ino)); st != syscall.ETIMEDOUT {
		t.Fatalf("cancelled Open = %v, want ETIMEDOUT", st)
	}

	// H-3: Fsync with short deadline while sibling holds Wlock returns ETIMEDOUT without cancelling sibling.
	blob, _ := object.CreateStorage("mem", "", "", "", "")
	slow := &jmSlowPutStorage{ObjectStorage: blob, entered: make(chan struct{}, 1), release: make(chan struct{})}
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	m3 := meta.NewClient("memkv://", metaConf)
	fmt3 := &meta.Format{Name: "test", UUID: uuid.New().String(), Storage: "mem", BlockSize: jmDoorBlock >> 10}
	if err := m3.Init(fmt3, true); err != nil {
		t.Fatal(err)
	}
	reg3 := prometheus.NewRegistry()
	chunkCfg3 := chunk.Config{
		BlockSize: jmDoorBlock, MaxUpload: 2, BufferSize: 30 << 20,
		CacheSize: 10 << 20, CacheDir: "memory", PutTimeout: 10 * time.Second, GetTimeout: time.Second,
	}
	v3 := vfs.NewVFS(&vfs.Config{Meta: metaConf, Format: *fmt3, Version: "test", FuseOpts: &vfs.FuseOptions{}, Chunk: &chunkCfg3},
		m3, chunk.NewCachedStore(slow, chunkCfg3, reg3), reg3, reg3)
	e3 := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v3, format: &v3.Conf.Format}}
	fhS, aS, st := e3.Create(context.Background(), 1, []byte("slow.bin"), 0o644, 0, 0)
	if st != 0 {
		t.Fatal(st)
	}
	defer e3.Release(aS.Inode, fhS)
	if _, st := e3.Write(context.Background(), aS.Inode, fhS, []byte("payload"), 0); st != 0 {
		t.Fatal(st)
	}
	sibDone := make(chan syscall.Errno, 1)
	go func() {
		sibDone <- e3.Fsync(context.Background(), aS.Inode, fhS, false)
	}()
	<-slow.entered
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shortCancel()
	if st := e3.Fsync(shortCtx, aS.Inode, fhS, true); st != syscall.ETIMEDOUT {
		t.Fatalf("deadline Fsync(Flush=true) = %v, want ETIMEDOUT", st)
	}
	// Sibling must NOT have been cancelled by the timed-out Fsync!
	select {
	case st := <-sibDone:
		t.Fatalf("sibling Fsync exited prematurely with %v", st)
	default:
	}
	close(slow.release)
	if st := <-sibDone; st != 0 {
		t.Fatalf("sibling Fsync failed after slow Put released: %v", st)
	}
}

type jmSlowPutStorage struct {
	object.ObjectStorage
	entered chan struct{}
	release chan struct{}
}

func (s *jmSlowPutStorage) Put(key string, in io.Reader, getters ...object.AttrGetter) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return s.ObjectStorage.Put(key, in, getters...)
}

func startJMEngineInTest(t *testing.T, includeNoAgent bool, extraArgs ...string) (string, *os.File, <-chan error) {
	t.Helper()
	m := meta.NewClient("memkv://", nil)
	format := &meta.Format{
		Name:      "direct-test",
		UUID:      uuid.New().String(),
		Storage:   "mem",
		BlockSize: jmDoorBlock >> 10,
	}
	if err := m.Init(format, true); err != nil {
		t.Fatalf("memkv init: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove("/tmp/juicefs.memkv.setting.json") })

	path := jmDoorSocketPath(t)
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	lf, err := l.File()
	_ = l.Close()
	if err != nil {
		t.Fatal(err)
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		_ = lf.Close()
		t.Fatal(err)
	}
	lfd, err := syscall.Dup(int(lf.Fd()))
	if err != nil {
		_ = lf.Close()
		_ = pr.Close()
		_ = pw.Close()
		t.Fatal(err)
	}
	sfd, err := syscall.Dup(int(pr.Fd()))
	if err != nil {
		_ = syscall.Close(lfd)
		_ = lf.Close()
		_ = pr.Close()
		_ = pw.Close()
		t.Fatal(err)
	}
	_ = lf.Close()
	_ = pr.Close()

	// LIFO order: close pw and wait for jmEngine goroutine BEFORE resetting jmDoorAllowPeer.
	jmDoorAllowPeer = func(int, int) bool { return true }
	t.Cleanup(func() { jmDoorAllowPeer = nil })

	app := &cli.App{
		Name:     "juicefs",
		Flags:    globalFlags(),
		Commands: []*cli.Command{cmdJMEngine()},
	}
	args := []string{"juicefs", "jm-engine"}
	if includeNoAgent {
		args = append(args, "--no-agent")
	}
	args = append(args,
		"--no-usage-report",
		fmt.Sprintf("--jm-start-fd=%d", sfd),
		fmt.Sprintf("--jm-listen-fd=%d", lfd),
	)
	args = append(args, extraArgs...)
	args = append(args, "memkv://")

	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		errCh <- app.Run(reorderOptions(app, args))
	}()
	t.Cleanup(func() {
		_ = pw.Close()
		<-done
	})
	return path, pw, errCh
}

func dialJMEngineHello(t *testing.T, path string, token []byte) (net.Conn, wire.HelloReply) {
	t.Helper()
	var c net.Conn
	var err error
	for i := 0; i < 100; i++ {
		if c, err = net.Dial("unix", path); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	hb, _ := json.Marshal(wire.HelloRequest{
		ProtoMajor: wire.ProtoMajor, ProtoMinor: wire.ProtoMinor,
		Token: hex.EncodeToString(token),
	})
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	hr := jmDoorCall(t, c, wire.OpHello, hb)
	var hello wire.HelloReply
	if hr.Status != 0 || json.Unmarshal(hr.Body, &hello) != nil {
		t.Fatalf("hello: status %d body %s", hr.Status, hr.Body)
	}
	return c, hello
}

func shutdownJMEngineTest(t *testing.T, c net.Conn, pw *os.File, errCh <-chan error) {
	t.Helper()
	if r := jmDoorCall(t, c, wire.OpShutdown, nil); r.Status != 0 {
		t.Fatalf("shutdown status = %d", r.Status)
	}
	_ = pw.Close()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("jmEngine exit error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("jmEngine did not exit after shutdown")
	}
}

func TestJMDoorDirectEndToEnd(t *testing.T) {
	t.Run("shadow default stays read-only", func(t *testing.T) {
		token := bytes.Repeat([]byte{0x11}, 32)
		path, pw, errCh := startJMEngineInTest(t, true)
		if err := wire.WriteStartMessage(pw, wire.StartMessage{Token: hex.EncodeToString(token)}); err != nil {
			t.Fatal(err)
		}
		c, hello := dialJMEngineHello(t, path, token)
		defer shutdownJMEngineTest(t, c, pw, errCh)

		if !hello.ReadOnly {
			t.Fatalf("default jm-engine ReadOnly = false, want true")
		}
		for _, op := range []string{"open", "create", "mkdir", "control", "lookup"} {
			if slices.Contains(hello.Ops, op) {
				t.Fatalf("default jm-engine advertised %s: %v", op, hello.Ops)
			}
		}
		ob, _ := json.Marshal(wire.OpenRequest{Inode: 1})
		if r := jmDoorCall(t, c, wire.OpOpen, ob); r.Status != uint32(syscall.ENOSYS) {
			t.Fatalf("default OpOpen = %d, want ENOSYS", r.Status)
		}
		cb, _ := json.Marshal(wire.CreateRequest{Parent: 1, Name: []byte("ro.txt"), Mode: 0o644})
		if r := jmDoorCall(t, c, wire.OpCreate, cb); r.Status != uint32(syscall.ENOSYS) {
			t.Fatalf("default OpCreate = %d, want ENOSYS", r.Status)
		}
		mb, _ := json.Marshal(wire.MkdirRequest{Parent: 1, Name: []byte("dir"), Mode: 0o755})
		if r := jmDoorCall(t, c, wire.OpMkdir, mb); r.Status != uint32(syscall.ENOSYS) {
			t.Fatalf("default OpMkdir = %d, want ENOSYS", r.Status)
		}
		for _, cmd := range []uint32{meta.JMReserveInodes, meta.JMMkdirInode, meta.JMReleaseInodes, meta.JMCreateFiles} {
			if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(cmd, []byte{1})); r.Status != uint32(syscall.ENOSYS) {
				t.Fatalf("default OpControl(%d) = %d, want ENOSYS", cmd, r.Status)
			}
		}
	})

	t.Run("jm-direct RW with real cache dir and no pprof listener", func(t *testing.T) {
		probeLn, probeErr := net.Listen("tcp", "127.0.0.1:6060")
		if probeErr == nil {
			_ = probeLn.Close()
		}
		cacheDir := filepath.Join(t.TempDir(), "jfs-cache")
		token := bytes.Repeat([]byte{0x22}, 32)
		// Deliberately omit --no-agent to prove jmEngine forces it off unconditionally (H2).
		path, pw, errCh := startJMEngineInTest(t, false,
			"--jm-direct",
			"--cache-dir="+cacheDir,
			"--cache-size=64",
			"--prefetch=1",
		)
		if err := wire.WriteStartMessage(pw, wire.StartMessage{Token: hex.EncodeToString(token)}); err != nil {
			t.Fatal(err)
		}
		c, hello := dialJMEngineHello(t, path, token)
		defer shutdownJMEngineTest(t, c, pw, errCh)

		if probeErr == nil {
			if ln, err := net.Listen("tcp", "127.0.0.1:6060"); err != nil {
				t.Fatalf("jm-engine opened pprof listener on 127.0.0.1:6060: %v", err)
			} else {
				_ = ln.Close()
			}
		}
		if hello.Epoch == 0 {
			t.Fatalf("jm-direct Epoch = 0, want non-zero")
		}

		if hello.ReadOnly || hello.SessionID == 0 {
			t.Fatalf("jm-direct hello = %+v, want ReadOnly=false and SessionID>0", hello)
		}
		for _, op := range []string{"open", "read", "release", "control", "lookup", "readdir", "create", "write", "fsync", "setattr", "rename", "unlink"} {
			if !slices.Contains(hello.Ops, op) {
				t.Fatalf("jm-direct hello missing %s: %v", op, hello.Ops)
			}
		}

		// Create -> Write -> Fsync -> Release.
		cb, _ := json.Marshal(wire.CreateRequest{Parent: 1, Name: []byte("direct.bin"), Mode: 0o644})
		r := jmDoorCall(t, c, wire.OpCreate, cb)
		var cr wire.CreateReply
		if r.Status != 0 || json.Unmarshal(r.Body, &cr) != nil || cr.FH == 0 || cr.Attr.Inode == 0 {
			t.Fatalf("Create = status %d %+v", r.Status, cr)
		}
		payload := bytes.Repeat([]byte("DIRECT-STEP6-"), 4096)
		if r := jmDoorCall(t, c, wire.OpWrite, wire.EncodeWrite(cr.FH, 0, payload)); r.Status != 0 {
			t.Fatalf("Write = %d", r.Status)
		}
		fsb, _ := json.Marshal(wire.FsyncRequest{FH: cr.FH, Ino: cr.Attr.Inode, Flush: true})
		if r := jmDoorCall(t, c, wire.OpFsync, fsb); r.Status != 0 {
			t.Fatalf("Fsync = %d", r.Status)
		}
		relb, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: cr.FH})
		if r := jmDoorCall(t, c, wire.OpRelease, relb); r.Status != 0 {
			t.Fatalf("Release = %d", r.Status)
		}

		// Open -> Read exact bytes -> Release.
		ob, _ := json.Marshal(wire.OpenRequest{Inode: cr.Attr.Inode})
		r = jmDoorCall(t, c, wire.OpOpen, ob)
		var or wire.OpenReply
		if r.Status != 0 || json.Unmarshal(r.Body, &or) != nil {
			t.Fatalf("Open = %d", r.Status)
		}
		rr := jmDoorCall(t, c, wire.OpRead, wire.ReadArgs{Inode: cr.Attr.Inode, Handle: or.Handle, Offset: 0, Length: uint32(len(payload))}.Encode())
		if rr.Status != 0 || !bytes.Equal(rr.Body, payload) {
			t.Fatalf("Read = status %d len %d", rr.Status, len(rr.Body))
		}
		relRO, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: or.Handle})
		_ = jmDoorCall(t, c, wire.OpRelease, relRO)

		// Lookup + ReadDir + SetAttr + Rename + Unlink.
		lb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte("direct.bin")})
		if r := jmDoorCall(t, c, wire.OpLookup, lb); r.Status != 0 {
			t.Fatalf("Lookup = %d", r.Status)
		}
		db, _ := json.Marshal(wire.ReadDirRequest{Ino: 1, Plus: true})
		var dr wire.ReadDirReply
		if r := jmDoorCall(t, c, wire.OpReadDir, db); r.Status != 0 || json.Unmarshal(r.Body, &dr) != nil || len(dr.Entries) != 1 {
			t.Fatalf("ReadDir = %d %+v", r.Status, dr)
		}
		sab, _ := json.Marshal(wire.SetAttrRequest{Ino: cr.Attr.Inode, Set: wire.SetAttrMode, Mode: 0o600})
		var sa wire.Attr
		if r := jmDoorCall(t, c, wire.OpSetAttr, sab); r.Status != 0 || json.Unmarshal(r.Body, &sa) != nil || sa.Mode&0o777 != 0o600 {
			t.Fatalf("SetAttr = %d %+v", r.Status, sa)
		}
		rnb, _ := json.Marshal(wire.RenameRequest{Parent: 1, Name: []byte("direct.bin"), NewParent: 1, NewName: []byte("renamed.bin")})
		if r := jmDoorCall(t, c, wire.OpRename, rnb); r.Status != 0 {
			t.Fatalf("Rename = %d", r.Status)
		}

		// Control 1105 / 1106 / 1107 (JMRefreshKernelNone with zero FUSE mount).
		pb := binary.BigEndian.AppendUint64([]byte{meta.JMPinOpCheck}, cr.Attr.Inode)
		if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMPinCache, pb)); r.Status != 0 || len(r.Body) == 0 {
			t.Fatalf("1105 = %d %x", r.Status, r.Body)
		}
		if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMLinkPolicy, []byte{1})); r.Status != 0 || len(r.Body) != 11 || r.Body[0] != 0 {
			t.Fatalf("1106 = %d %x", r.Status, r.Body)
		}
		rb := binary.BigEndian.AppendUint64([]byte{2}, cr.Attr.Inode)
		if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(meta.JMRefreshInode, rb)); r.Status != 0 || len(r.Body) != 18 || r.Body[0] != 0 || r.Body[1] != vfs.JMRefreshKernelNone {
			t.Fatalf("1107 = %d %x", r.Status, r.Body)
		}

		ub, _ := json.Marshal(wire.UnlinkRequest{Parent: 1, Name: []byte("renamed.bin")})
		if r := jmDoorCall(t, c, wire.OpUnlink, ub); r.Status != 0 {
			t.Fatalf("Unlink = %d", r.Status)
		}
		if _, err := os.Stat(cacheDir); err != nil {
			t.Fatalf("temp cache dir %s not initialized: %v", cacheDir, err)
		}
	})

	t.Run("jm-direct honors read-only flag", func(t *testing.T) {
		cacheDir := filepath.Join(t.TempDir(), "jfs-ro-cache")
		token := bytes.Repeat([]byte{0x33}, 32)
		path, pw, errCh := startJMEngineInTest(t, true, "--jm-direct", "--read-only", "--cache-dir="+cacheDir, "--cache-size=16")
		if err := wire.WriteStartMessage(pw, wire.StartMessage{Token: hex.EncodeToString(token)}); err != nil {
			t.Fatal(err)
		}
		c, hello := dialJMEngineHello(t, path, token)
		defer shutdownJMEngineTest(t, c, pw, errCh)

		if !hello.ReadOnly {
			t.Fatalf("jm-direct --read-only ReadOnly = false, want true")
		}
		for _, op := range []string{"open", "read", "lookup", "readdir"} {
			if !slices.Contains(hello.Ops, op) {
				t.Fatalf("jm-direct --read-only missing %s: %v", op, hello.Ops)
			}
		}
		for _, op := range []string{"create", "mkdir", "write", "unlink"} {
			if slices.Contains(hello.Ops, op) {
				t.Fatalf("jm-direct --read-only advertised write op %s", op)
			}
		}

		// Reads / metadata succeed; writes and 1101..1104 are refused.
		lb, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte(".")})
		if r := jmDoorCall(t, c, wire.OpLookup, lb); r.Status != 0 {
			t.Fatalf("OpLookup(.) = %d", r.Status)
		}
		db, _ := json.Marshal(wire.ReadDirRequest{Ino: 1, Plus: true})
		if r := jmDoorCall(t, c, wire.OpReadDir, db); r.Status != 0 {
			t.Fatalf("OpReadDir(1) = %d", r.Status)
		}
		ob, _ := json.Marshal(wire.OpenRequest{Inode: 1})
		if r := jmDoorCall(t, c, wire.OpOpen, ob); r.Status != uint32(syscall.EISDIR) {
			t.Fatalf("OpOpen(1) = %d, want EISDIR", r.Status)
		}
		cb, _ := json.Marshal(wire.CreateRequest{Parent: 1, Name: []byte("ro.txt"), Mode: 0o644})
		if r := jmDoorCall(t, c, wire.OpCreate, cb); r.Status != uint32(syscall.EROFS) {
			t.Fatalf("OpCreate = %d, want EROFS", r.Status)
		}
		for _, cmd := range []uint32{meta.JMReserveInodes, meta.JMMkdirInode, meta.JMReleaseInodes, meta.JMCreateFiles} {
			if r := jmDoorCall(t, c, wire.OpControl, wire.EncodeControl(cmd, []byte{1})); r.Status != uint32(syscall.EPERM) {
				t.Fatalf("OpControl(%d) = %d, want EPERM", cmd, r.Status)
			}
		}

		// Also verify ReadOnly jmDoorVFS over a populated volume serves Open/Read/Lookup/ReadDir while refusing writes.
		v, fileIno, want := jmDoorTestVFS(t)
		roDoor := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format, ro: true}}
		ctx := context.Background()
		fh, attr, st := roDoor.Open(ctx, uint64(fileIno))
		if st != 0 || attr.Size != uint64(len(want)) {
			t.Fatalf("roDoor.Open = %d, %s", attr.Size, st)
		}
		got := make([]byte, len(want))
		if n, st := roDoor.Read(ctx, uint64(fileIno), fh, got, 0); st != 0 || n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("roDoor.Read = %d, %s", n, st)
		}
		roDoor.Release(uint64(fileIno), fh)
	})
}

// The app without a mount writes inside a file by its number. With --one-owner a file of
// a teammate, who has another user number, takes the bytes and a new length, also with
// private rights and in a folder that takes no new names: the same answers as through the
// mount (TestJMOneOwner). A read-only file takes nothing, and without the option all of
// it is refused.
func TestJMDoorWritesInsideATeammatesFile(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may do everything")
	}
	for _, one := range []bool{true, false} {
		t.Run(fmt.Sprintf("one owner %v", one), func(t *testing.T) {
			v, _, _ := jmDoorTestVFS(t)
			v.Conf.Meta.OneOwner = one
			root, teammate := meta.Background(), meta.NewContext(1, uint32(os.Getuid()+1), []uint32{uint32(os.Getgid() + 1)})
			ok := func(what string, st syscall.Errno) {
				t.Helper()
				if st != 0 {
					t.Fatalf("%s: %v", what, st)
				}
			}
			var attr meta.Attr
			var dir meta.Ino
			ok("the root", v.Meta.SetAttr(root, meta.RootInode, meta.SetAttrMode, 0, &meta.Attr{Mode: 0o777}))
			ok("mkdir", v.Meta.Mkdir(teammate, meta.RootInode, "theirs", 0o755, 0, 0, &dir, &attr))
			files := map[uint16]meta.Ino{0o600: 0, 0o644: 0, 0o444: 0}
			for mode := range files {
				var ino meta.Ino
				ok("create", v.Meta.Create(teammate, dir, fmt.Sprintf("%o", mode), 0o644, 0, 0, &ino, &attr))
				ok("mode", v.Meta.SetAttr(root, ino, meta.SetAttrMode, 0, &meta.Attr{Mode: mode}))
				files[mode] = ino
			}
			ok("lock the folder", v.Meta.SetAttr(root, dir, meta.SetAttrMode, 0, &meta.Attr{Mode: 0o555}))
			token := bytes.Repeat([]byte{31}, 32)
			path, _, stop := jmDoorStart(t, v, token)
			defer stop()
			c, err := jmDoorDial(t, path, token)
			if err != nil {
				t.Fatal(err)
			}
			for mode, ino := range files {
				allowed := one && mode != 0o444
				b, _ := json.Marshal(wire.OpenRequest{Inode: uint64(ino), Flags: wire.OpenFlagWrite})
				r := jmDoorCall(t, c, wire.OpOpen, b)
				if allowed != (r.Status == 0) {
					t.Fatalf("open %o: status %d", mode, r.Status)
				}
				b, _ = json.Marshal(wire.SetAttrRequest{Ino: uint64(ino), Set: wire.SetAttrSize, Size: 3})
				if st := jmDoorCall(t, c, wire.OpSetAttr, b).Status; allowed != (st == 0) {
					t.Errorf("a new length for %o: status %d", mode, st)
				}
				if !allowed {
					continue
				}
				var o wire.OpenReply
				if err := json.Unmarshal(r.Body, &o); err != nil {
					t.Fatal(err)
				}
				if st := jmDoorCall(t, c, wire.OpWrite, wire.EncodeWrite(o.Handle, 3, []byte("a line"))).Status; st != 0 {
					t.Errorf("write %o: status %d", mode, st)
				}
				b, _ = json.Marshal(wire.FsyncRequest{FH: o.Handle, Ino: uint64(ino), Flush: true})
				if st := jmDoorCall(t, c, wire.OpFsync, b).Status; st != 0 {
					t.Errorf("fsync %o: status %d", mode, st)
				}
				if ok("attributes", v.Meta.GetAttr(root, ino, &attr)); attr.Length != 9 || attr.Uid != uint32(os.Getuid()+1) || attr.Mode != mode {
					t.Errorf("after the line: %d bytes, user %d, mode %o", attr.Length, attr.Uid, attr.Mode)
				}
			}
			b, _ := json.Marshal(wire.CreateRequest{Parent: uint64(dir), Name: []byte("new"), Mode: 0o644})
			if st := jmDoorCall(t, c, wire.OpCreate, b).Status; st == 0 {
				t.Error("the locked folder took a new name")
			}
		})
	}
}

// noParents is a metadata engine whose lookup of a file's folders fails.
type noParents struct{ meta.Meta }

func (noParents) GetParents(meta.Context, meta.Ino) map[meta.Ino]int { return nil }

// A new read open never gets the bytes of a file that was replaced or deleted:
// it is in the trash, has no name left, or its number is gone (all: ESTALE).
func TestJMDoorOpenRefusesRemovedFile(t *testing.T) {
	for name, days := range map[string]int{"trash": 1, "no trash": 0} {
		t.Run(name, func(t *testing.T) {
			v, old, _ := jmDoorTestVFS(t, days)
			e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
			ctx, vctx := context.Background(), vfs.NewLogContext(meta.NewContext(1, 0, []uint32{0}))
			create := func(name string) meta.Ino {
				entry, fh, st := v.Create(vctx, 1, name, 0644, 0, syscall.O_RDWR)
				if st != 0 {
					t.Fatalf("create %s: %s", name, st)
				}
				v.Release(vctx, entry.Inode, fh)
				return entry.Inode
			}
			open := func(ino meta.Ino, want syscall.Errno, what string) {
				t.Helper()
				fh, _, st := e.Open(ctx, uint64(ino))
				if st != want {
					t.Fatalf("open %s: %s, want %s", what, st, want)
				}
				if st == 0 {
					e.Release(uint64(ino), fh)
				}
			}
			// A second name of a file keeps it live when one name goes.
			linked := create("linked")
			var attr meta.Attr
			if st := v.Meta.Link(meta.Background(), linked, 1, "second", &attr); st != 0 {
				t.Fatalf("link: %s", st)
			}
			if st := v.Unlink(vctx, 1, "linked"); st != 0 {
				t.Fatalf("unlink: %s", st)
			}
			open(linked, 0, "a file with one of two names removed")
			engine := v.Meta
			v.Meta = noParents{engine}
			open(linked, syscall.EAGAIN, "a hard-linked file whose folders cannot be read")
			v.Meta = engine
			if st := v.Unlink(vctx, 1, "second"); st != 0 {
				t.Fatalf("unlink: %s", st)
			}
			open(linked, syscall.ESTALE, "a hard-linked file with no name left")

			next := create("clip.tmp")
			open(old, 0, "the file before the replace")
			if st := v.Rename(vctx, 1, "clip.tmp", 1, "clip.mov", 0); st != 0 {
				t.Fatalf("replace: %s", st)
			}
			open(old, syscall.ESTALE, "the replaced file")
			open(next, 0, "the new file")
			open(1<<40, syscall.ESTALE, "a number the volume does not have")
		})
	}
}
