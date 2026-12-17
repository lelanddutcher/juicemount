package jmengine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
)

type fakeWriter struct {
	fakeMeta
	readOnly bool
	nextIno  uint64
	attrs    map[uint64]wire.Attr
	symlinks map[uint64][]byte
	flushed  []uint64
	fsyncs   int
	mutCalls int
	ctlCalls []uint32

	writeBlock   chan struct{}
	writeStarted chan struct{}
	ctlBlock     chan struct{}
	ctlStarted   chan struct{}
	releasedOrder []string
}

func newFakeWriter() *fakeWriter {
	fw := &fakeWriter{
		fakeMeta: fakeMeta{fakeReader: *newFakeReader()},
		nextIno:  50,
		attrs: map[uint64]wire.Attr{
			1:  {Inode: 1, Type: meta.TypeDirectory, Mode: 0o755, Nlink: 2},
			10: {Inode: 10, Type: meta.TypeFile, Mode: 0o644, Nlink: 1, Size: 3000000},
		},
		symlinks: map[uint64][]byte{},
	}
	return fw
}

func (f *fakeWriter) ReadOnly() bool { return f.readOnly }

func (f *fakeWriter) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	f.mu.Lock()
	f.ctlCalls = append(f.ctlCalls, cmd)
	blk, start := f.ctlBlock, f.ctlStarted
	f.mu.Unlock()
	if cmd == meta.JMCreateFiles && blk != nil {
		if start != nil {
			select {
			case start <- struct{}{}:
			default:
			}
		}
		select {
		case <-blk:
		case <-ctx.Done():
			return nil, syscall.ETIMEDOUT
		}
	}
	return wire.EncodeControl(cmd, payload), 0
}

func (f *fakeWriter) Mkdir(ctx context.Context, parent uint64, name []byte, mode, umask uint16) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	f.nextIno++
	a := wire.Attr{Inode: f.nextIno, Type: meta.TypeDirectory, Mode: mode &^ umask, Nlink: 2}
	f.attrs[a.Inode] = a
	return a, 0
}

func (f *fakeWriter) Unlink(ctx context.Context, parent uint64, name []byte) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	return 0
}

func (f *fakeWriter) Rmdir(ctx context.Context, parent uint64, name []byte) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	return 0
}

func (f *fakeWriter) Rename(ctx context.Context, parent uint64, name []byte, newParent uint64, newName []byte, flags uint32) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	return 0
}

func (f *fakeWriter) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	a := f.attrs[req.Ino]
	if a.Inode == 0 {
		return wire.Attr{}, syscall.ENOENT
	}
	if req.Set&wire.SetAttrMode != 0 {
		a.Mode = req.Mode
	}
	if req.Set&wire.SetAttrSize != 0 {
		a.Size = req.Size
		if data := f.files[req.Ino]; uint64(len(data)) > req.Size {
			f.files[req.Ino] = data[:req.Size]
		}
	}
	if req.Set&wire.SetAttrMtime != 0 {
		a.Mtime = req.Mtime*1e9 + int64(req.Mtimensec)
	}
	f.attrs[req.Ino] = a
	return a, 0
}

func (f *fakeWriter) Symlink(ctx context.Context, parent uint64, name, target []byte) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	f.nextIno++
	a := wire.Attr{Inode: f.nextIno, Type: meta.TypeSymlink, Mode: 0o777, Nlink: 1, Size: uint64(len(target))}
	f.attrs[a.Inode] = a
	f.symlinks[a.Inode] = append([]byte(nil), target...)
	return a, 0
}

func (f *fakeWriter) Readlink(ctx context.Context, ino uint64) ([]byte, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := f.symlinks[ino]; ok {
		return append([]byte(nil), t...), 0
	}
	return nil, syscall.EINVAL
}

func (f *fakeWriter) Link(ctx context.Context, ino, newParent uint64, newName []byte) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	a, ok := f.attrs[ino]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	a.Nlink++
	f.attrs[ino] = a
	return a, 0
}

func (f *fakeWriter) Create(ctx context.Context, parent uint64, name []byte, mode, umask uint16, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mutCalls++
	f.nextIno++
	ino := f.nextIno
	f.next++
	fh := f.next
	f.files[ino] = nil
	f.open[fh] = ino
	a := wire.Attr{Inode: ino, Type: meta.TypeFile, Mode: mode &^ umask, Nlink: 1}
	f.attrs[ino] = a
	return fh, a, 0
}

func (f *fakeWriter) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.files[ino]
	if !ok {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	if flags&wire.OpenFlagTrunc != 0 {
		data = nil
		f.files[ino] = nil
	}
	f.next++
	fh := f.next
	f.open[fh] = ino
	a := f.attrs[ino]
	a.Inode = ino
	a.Size = uint64(len(data))
	f.attrs[ino] = a
	return fh, a, 0
}

func (f *fakeWriter) Write(ctx context.Context, ino, fh uint64, data []byte, off uint64) (uint32, syscall.Errno) {
	f.mu.Lock()
	blk, started := f.writeBlock, f.writeStarted
	f.mu.Unlock()
	if blk != nil {
		if started != nil {
			select {
			case started <- struct{}{}:
			default:
			}
		}
		select {
		case <-blk:
		case <-ctx.Done():
			return 0, syscall.ETIMEDOUT
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.open[fh] != ino {
		f.stale++
		return 0, syscall.EBADF
	}
	cur := f.files[ino]
	end := int(off) + len(data)
	if end > len(cur) {
		grown := make([]byte, end)
		copy(grown, cur)
		cur = grown
	}
	copy(cur[off:], data)
	f.files[ino] = cur
	a := f.attrs[ino]
	a.Size = uint64(len(cur))
	f.attrs[ino] = a
	return uint32(len(data)), 0
}

func (f *fakeWriter) Fsync(ctx context.Context, ino, fh uint64, flush bool) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.open[fh] != ino {
		return syscall.EBADF
	}
	f.fsyncs++
	return 0
}

func (f *fakeWriter) Flush(ctx context.Context, ino, fh uint64) syscall.Errno {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.open[fh]; !ok {
		f.stale++
		return syscall.EBADF
	}
	f.flushed = append(f.flushed, fh)
	f.releasedOrder = append(f.releasedOrder, "flush")
	return 0
}

func (f *fakeWriter) Release(ino, fh uint64) {
	f.mu.Lock()
	f.releasedOrder = append(f.releasedOrder, "release")
	f.mu.Unlock()
	f.fakeReader.Release(ino, fh)
}

func TestJMWriteNoBackendAndReadOnlyFailClosed(t *testing.T) {
	// Case 1: engine does not implement WriteBackend -> ENOSYS on 15..24, EROFS on OpenFlagWrite, EPERM on 1101..1104.
	_, p1 := serve(t, Config{Engine: &fakeMeta{fakeReader: *newFakeReader()}})
	c1, h1 := dialHello(t, p1, testToken, wire.ProtoMajor)
	var hello1 wire.HelloReply
	_ = json.Unmarshal(h1.Body, &hello1)
	for _, op := range WriteOps {
		if slices.Contains(hello1.Ops, op.String()) {
			t.Fatalf("hello advertised %s without WriteBackend", op)
		}
	}
	for _, tc := range []struct {
		op   wire.Op
		body []byte
	}{
		{wire.OpMkdir, []byte(`{"parent":1,"name":"ZA==","mode":493}`)},
		{wire.OpUnlink, []byte(`{"parent":1,"name":"ZA=="}`)},
		{wire.OpRmdir, []byte(`{"parent":1,"name":"ZA=="}`)},
		{wire.OpRename, []byte(`{"parent":1,"name":"ZA==","new_parent":1,"new_name":"ZQ=="}`)},
		{wire.OpSetAttr, []byte(`{"ino":10,"set":1}`)},
		{wire.OpSymlink, []byte(`{"parent":1,"name":"ZA==","target":"Yg=="}`)},
		{wire.OpLink, []byte(`{"ino":10,"new_parent":1,"new_name":"ZA=="}`)},
		{wire.OpCreate, []byte(`{"parent":1,"name":"ZA==","mode":420}`)},
		{wire.OpWrite, wire.EncodeWrite(1, 0, []byte("x"))},
		{wire.OpFsync, []byte(`{"fh":1,"ino":10}`)},
	} {
		if r := rawCall(t, c1, tc.op, wire.ClassWrite, tc.body); r.Status != uint32(syscall.ENOSYS) {
			t.Fatalf("%s without WriteBackend: status %d, want ENOSYS", tc.op, r.Status)
		}
	}
	if _, st := openFile(t, c1, 10, wire.OpenFlagWrite); st != uint32(syscall.EROFS) {
		t.Fatalf("OpenFlagWrite without WriteBackend: status %d, want EROFS", st)
	}

	// Case 2: WriteBackend with ReadOnly() == true -> EROFS on 15..24, EROFS on OpenFlagWrite, EPERM on 1101..1104.
	ro := newFakeWriter()
	ro.readOnly = true
	_, p2 := serve(t, Config{Engine: ro})
	c2, h2 := dialHello(t, p2, testToken, wire.ProtoMajor)
	var hello2 wire.HelloReply
	_ = json.Unmarshal(h2.Body, &hello2)
	for _, op := range WriteOps {
		if slices.Contains(hello2.Ops, op.String()) {
			t.Fatalf("ReadOnly hello advertised %s", op)
		}
	}
	for _, cmd := range AllowedWriteControlCmds {
		if slices.Contains(hello2.Control, cmd) {
			t.Fatalf("ReadOnly hello advertised write control %d", cmd)
		}
		if r := rawCall(t, c2, wire.OpControl, wire.ClassCtl, wire.EncodeControl(uint32(cmd), []byte{1, 2, 3, 4})); r.Status != uint32(syscall.EPERM) {
			t.Fatalf("ReadOnly control %d: status %d, want EPERM", cmd, r.Status)
		}
	}
	if r := callClass(t, c2, wire.ClassMeta, wire.OpMkdir, wire.MkdirRequest{Parent: 1, Name: []byte("d"), Mode: 0o755}); r.Status != uint32(syscall.EROFS) {
		t.Fatalf("ReadOnly OpMkdir: status %d, want EROFS", r.Status)
	}
	if _, st := openFile(t, c2, 10, wire.OpenFlagWrite); st != uint32(syscall.EROFS) {
		t.Fatalf("ReadOnly OpenFlagWrite: status %d, want EROFS", st)
	}
}

func TestJMWriteValidationGuards(t *testing.T) {
	fw := newFakeWriter()
	_, path := serve(t, Config{Engine: fw})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)

	for _, badIno := range []uint64{0, 0x7FFFFFFF00000000, 0x7FFFFFFF00000002, uint64(meta.TrashInode), 1 << 63} {
		if r := callClass(t, c, wire.ClassMeta, wire.OpMkdir, wire.MkdirRequest{Parent: badIno, Name: []byte("a"), Mode: 0o755}); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("Mkdir badIno %#x: %d", badIno, r.Status)
		}
		if r := callClass(t, c, wire.ClassMeta, wire.OpSetAttr, wire.SetAttrRequest{Ino: badIno, Set: wire.SetAttrMode}); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("SetAttr badIno %#x: %d", badIno, r.Status)
		}
		if r := callClass(t, c, wire.ClassMeta, wire.OpLink, wire.LinkRequest{Ino: badIno, NewParent: 1, NewName: []byte("a")}); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("Link badIno %#x: %d", badIno, r.Status)
		}
	}

	for _, name := range [][]byte{{}, []byte("."), []byte(".."), []byte("a/b"), []byte("a\x00b")} {
		for _, op := range []wire.Op{wire.OpMkdir, wire.OpUnlink, wire.OpRmdir, wire.OpCreate} {
			r := callClass(t, c, wire.ClassMeta, op, wire.MkdirRequest{Parent: 1, Name: name})
			if r.Status != uint32(syscall.EINVAL) {
				t.Fatalf("%s bad name %q: status %d, want EINVAL", op, name, r.Status)
			}
		}
		r := callClass(t, c, wire.ClassMeta, wire.OpRename, wire.RenameRequest{Parent: 1, Name: []byte("ok"), NewParent: 1, NewName: name})
		if r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("Rename bad newName %q: status %d, want EINVAL", name, r.Status)
		}
	}

	longName := bytes.Repeat([]byte("x"), 256)
	if r := callClass(t, c, wire.ClassMeta, wire.OpCreate, wire.CreateRequest{Parent: 1, Name: longName, Mode: 0o644}); r.Status != uint32(syscall.ENAMETOOLONG) {
		t.Fatalf("Create 256B name: %d, want ENAMETOOLONG", r.Status)
	}
	for _, name := range []string{".control", ".jmcontrol", ".stats", ".config", ".accesslog", ".trash"} {
		if r := callClass(t, c, wire.ClassMeta, wire.OpUnlink, wire.UnlinkRequest{Parent: 1, Name: []byte(name)}); r.Status != uint32(syscall.EPERM) {
			t.Fatalf("Unlink root special %q: %d, want EPERM", name, r.Status)
		}
	}
	for _, name := range []string{".control", ".jmcontrol"} {
		if r := callClass(t, c, wire.ClassMeta, wire.OpMkdir, wire.MkdirRequest{Parent: 42, Name: []byte(name)}); r.Status != uint32(syscall.EPERM) {
			t.Fatalf("Mkdir subdir control %q: %d, want EPERM", name, r.Status)
		}
	}

	// Symlink target bounds & NUL.
	if r := callClass(t, c, wire.ClassMeta, wire.OpSymlink, wire.SymlinkRequest{Parent: 1, Name: []byte("s"), Target: nil}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("Symlink empty target: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpSymlink, wire.SymlinkRequest{Parent: 1, Name: []byte("s"), Target: []byte("a\x00b")}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("Symlink NUL target: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpSymlink, wire.SymlinkRequest{Parent: 1, Name: []byte("s"), Target: bytes.Repeat([]byte("a"), 4097)}); r.Status != uint32(syscall.ENAMETOOLONG) {
		t.Fatalf("Symlink >4096 target: %d", r.Status)
	}

	// SetAttr, Rename, Open, Create flags & Write/Fsync handle checks.
	if r := callClass(t, c, wire.ClassMeta, wire.OpSetAttr, wire.SetAttrRequest{Ino: 10, Set: 1 << 30}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("SetAttr unknown bit: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpSetAttr, wire.SetAttrRequest{Ino: 10, Set: wire.SetAttrSize, Size: math.MaxInt64 + 1}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("SetAttr oversize: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpRename, wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Flags: wire.RenameFlagNoReplace | wire.RenameFlagExchange}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("Rename conflicting flags: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpRename, wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Flags: 1 << 8}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("Rename unknown flag: %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassWrite, wire.OpCreate, wire.CreateRequest{Parent: 1, Name: []byte("f"), Mode: 0o644, Flags: 1 << 9}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("Create unknown flag: %d", r.Status)
	}
	if _, st := openFile(t, c, 10, wire.OpenFlagTrunc); st != uint32(syscall.EINVAL) {
		t.Fatalf("Open trunc without write: %d", st)
	}

	// Read-only handle cannot Write or Fsync (EBADF).
	roOpen, st := openFile(t, c, 10, 0)
	if st != 0 {
		t.Fatalf("open read-only: %d", st)
	}
	if r := rawCall(t, c, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(roOpen.Handle, 0, []byte("hi"))); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("Write on read-only FH: %d, want EBADF", r.Status)
	}
	if r := callClass(t, c, wire.ClassWrite, wire.OpFsync, wire.FsyncRequest{FH: roOpen.Handle, Ino: 10}); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("Fsync on read-only FH: %d, want EBADF", r.Status)
	}
	if r := rawCall(t, c, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(999999, 0, []byte("hi"))); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("Write on unknown FH: %d, want EBADF", r.Status)
	}
	if r := rawCall(t, c, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(roOpen.Handle, math.MaxInt64, []byte("ab"))); r.Status != uint32(syscall.EFBIG) {
		t.Fatalf("Write offset overflow: %d, want EFBIG", r.Status)
	}

	fw.mu.Lock()
	mutCalls := fw.mutCalls
	fw.mu.Unlock()
	if mutCalls != 0 {
		t.Fatalf("rejected mutations reached backend: %d", mutCalls)
	}

	// Subdir user file named .stats/.trash is permitted.
	if r := callClass(t, c, wire.ClassMeta, wire.OpMkdir, wire.MkdirRequest{Parent: 42, Name: []byte(".trash"), Mode: 0o755}); r.Status != 0 {
		t.Fatalf("subdir .trash Mkdir: %d", r.Status)
	}
}

func TestJMWriteRoundTripAndHandleLifecycle(t *testing.T) {
	fw := newFakeWriter()
	s, path := serve(t, Config{Engine: fw})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	_ = json.Unmarshal(h.Body, &hello)
	for _, op := range WriteOps {
		if !slices.Contains(hello.Ops, op.String()) {
			t.Fatalf("hello missing %s: %v", op, hello.Ops)
		}
	}

	// Create -> Write (0-byte + 1MiB) -> Fsync -> Release (Flush before Release) -> Open -> Read.
	r := callClass(t, c, wire.ClassWrite, wire.OpCreate, wire.CreateRequest{Parent: 1, Name: []byte("caf\xe9.bin"), Mode: 0o644})
	if r.Status != 0 {
		t.Fatalf("Create status = %d", r.Status)
	}
	var cr wire.CreateReply
	_ = json.Unmarshal(r.Body, &cr)
	if r := rawCall(t, c, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(cr.FH, 0, nil)); r.Status != 0 {
		t.Fatalf("zero-len Write status = %d", r.Status)
	}
	payload := bytes.Repeat([]byte{0x42, 0x99}, wire.MaxWriteChunk/2)
	r = rawCall(t, c, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(cr.FH, 0, payload))
	if r.Status != 0 {
		t.Fatalf("1MiB Write status = %d", r.Status)
	}
	if n, err := wire.DecodeWriteReply(r.Body); err != nil || n != uint32(len(payload)) {
		t.Fatalf("WriteReply = %d, %v", n, err)
	}
	if r := callClass(t, c, wire.ClassWrite, wire.OpFsync, wire.FsyncRequest{FH: cr.FH, Ino: cr.Attr.Inode, Flush: true}); r.Status != 0 {
		t.Fatalf("Fsync status = %d", r.Status)
	}
	if r := callClass(t, c, wire.ClassRead, wire.OpRelease, wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: cr.FH}); r.Status != 0 {
		t.Fatalf("Release status = %d", r.Status)
	}
	fw.mu.Lock()
	order := append([]string(nil), fw.releasedOrder...)
	fw.mu.Unlock()
	if !slices.Equal(order, []string{"flush", "release"}) {
		t.Fatalf("release order = %v, want [flush release]", order)
	}
	o, st := openFile(t, c, cr.Attr.Inode, 0)
	if st != 0 {
		t.Fatalf("Open created file = %d", st)
	}
	rr := readAt(t, c, wire.ReadArgs{Inode: cr.Attr.Inode, Handle: o.Handle, Offset: 0, Length: uint32(len(payload))})
	if rr.Status != 0 || !bytes.Equal(rr.Body, payload) {
		t.Fatalf("read back created file failed: status=%d len=%d", rr.Status, len(rr.Body))
	}
	_ = callClass(t, c, wire.ClassRead, wire.OpRelease, wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: o.Handle})

	// Race test: OpWrite in flight when OpRelease arrives -> Flush+Release wait until Write completes!
	fw.writeBlock = make(chan struct{})
	fw.writeStarted = make(chan struct{}, 1)
	fw.releasedOrder = nil
	ow, st := openFile(t, c, cr.Attr.Inode, wire.OpenFlagWrite|wire.OpenFlagTrunc)
	if st != 0 {
		t.Fatalf("OpenWrite trunc: %d", st)
	}
	c2, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	writeDone := make(chan wire.Reply, 1)
	go func() {
		writeDone <- rawCall(t, c2, wire.OpWrite, wire.ClassWrite, wire.EncodeWrite(ow.Handle, 0, []byte("new-data")))
	}()
	<-fw.writeStarted
	if r := callClass(t, c, wire.ClassRead, wire.OpRelease, wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: ow.Handle}); r.Status != 0 {
		t.Fatalf("concurrent Release status = %d", r.Status)
	}
	// Handle must not have been released while Write is still running!
	fw.mu.Lock()
	premature := len(fw.releasedOrder)
	fw.mu.Unlock()
	if premature != 0 {
		t.Fatalf("handle flushed/released while Write in flight: %v", fw.releasedOrder)
	}
	close(fw.writeBlock)
	if wr := <-writeDone; wr.Status != 0 {
		t.Fatalf("in-flight Write failed: %d", wr.Status)
	}
	fw.mu.Lock()
	order = append([]string(nil), fw.releasedOrder...)
	stale := fw.stale
	doubleRel := fw.doubleRel
	fw.mu.Unlock()
	if !slices.Equal(order, []string{"flush", "release"}) || stale != 0 || doubleRel != 0 {
		t.Fatalf("after race: order=%v stale=%d doubleRel=%d", order, stale, doubleRel)
	}

	// Open writable handle left open at Server.Close must be flushed & released cleanly.
	fw.writeBlock = nil
	fw.releasedOrder = nil
	ow2, st := openFile(t, c, cr.Attr.Inode, wire.OpenFlagWrite)
	if st != 0 || ow2.Handle == 0 || s.OpenHandles() != 1 {
		t.Fatalf("OpenWrite2 = %+v, %d, handles=%d", ow2, st, s.OpenHandles())
	}
	s.Close(time.Second)
	fw.mu.Lock()
	order = append([]string(nil), fw.releasedOrder...)
	fw.mu.Unlock()
	if !slices.Equal(order, []string{"flush", "release"}) || s.OpenHandles() != 0 {
		t.Fatalf("Server.Close write handle cleanup: order=%v handles=%d", order, s.OpenHandles())
	}
}

func TestJMWriteControl1104BulkLane(t *testing.T) {
	fw := newFakeWriter()
	fw.ctlBlock = make(chan struct{})
	fw.ctlStarted = make(chan struct{}, 1)
	_, path := serve(t, Config{
		Engine:    fw,
		ClassCaps: map[wire.Class]int{wire.ClassBulk: 1, wire.ClassCtl: 2},
	})
	c1, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	_ = json.Unmarshal(h.Body, &hello)
	for _, cmd := range AllowedWriteControlCmds {
		if !slices.Contains(hello.Control, cmd) {
			t.Fatalf("hello missing write control cmd %d: %v", cmd, hello.Control)
		}
	}

	c2, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	done := make(chan wire.Reply, 1)
	go func() {
		done <- rawCall(t, c1, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMCreateFiles, []byte{1, 2}))
	}()
	<-fw.ctlStarted
	// Even if client sends ClassCtl, server opClass pins 1104 to ClassBulk -> 2nd 1104 gets EBUSY.
	if r := rawCall(t, c2, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMCreateFiles, []byte{3})); r.Status != uint32(syscall.EBUSY) {
		t.Fatalf("second 1104 while bulk full: status %d, want EBUSY", r.Status)
	}
	// ClassCtl (1106 / 1101) is NOT starved by saturated 1104!
	if r := rawCall(t, c2, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMLinkPolicy, []byte{1})); r.Status != 0 {
		t.Fatalf("1106 while 1104 blocked: status %d", r.Status)
	}
	if r := rawCall(t, c2, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMReserveInodes, binary.BigEndian.AppendUint32(nil, 4))); r.Status != 0 {
		t.Fatalf("1101 while 1104 blocked: status %d", r.Status)
	}
	close(fw.ctlBlock)
	if r := <-done; r.Status != 0 {
		t.Fatalf("1104 failed: %d", r.Status)
	}
}
