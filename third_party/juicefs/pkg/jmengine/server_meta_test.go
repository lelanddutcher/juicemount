package jmengine

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
)

type fakeMeta struct {
	fakeReader
	mu           sync.Mutex
	lookupCalls  int
	readdirCalls int
	readlinkCall int
	statfsCalls  int
	lastMaxEnts  uint32
	lastLookup   []byte
	dirEntries   []wire.ReadDirEntry
	lookupAttr   wire.Attr
	symlinkTgt   []byte
	statfs       wire.StatFSReply
	block        chan struct{}
	started      chan struct{}
	cancelled    chan struct{}
}

func (f *fakeMeta) waitBlock(ctx context.Context) syscall.Errno {
	if f.block == nil {
		return 0
	}
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	select {
	case <-f.block:
		return 0
	case <-ctx.Done():
		if f.cancelled != nil {
			select {
			case f.cancelled <- struct{}{}:
			default:
			}
		}
		return syscall.ETIMEDOUT
	}
}

func (f *fakeMeta) Lookup(ctx context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	f.lookupCalls++
	f.lastLookup = append([]byte(nil), name...)
	a := f.lookupAttr
	f.mu.Unlock()
	if st := f.waitBlock(ctx); st != 0 {
		return wire.Attr{}, st
	}
	if string(name) == "missing" {
		return wire.Attr{}, syscall.ENOENT
	}
	if a.Inode == 0 {
		a = wire.Attr{Inode: parent + 10, Type: meta.TypeFile, Mode: 0o644, Size: 123}
	}
	return a, 0
}

func (f *fakeMeta) ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	f.mu.Lock()
	f.readdirCalls++
	f.lastMaxEnts = maxEntries
	all := append([]wire.ReadDirEntry(nil), f.dirEntries...)
	f.mu.Unlock()
	if st := f.waitBlock(ctx); st != 0 {
		return wire.ReadDirReply{}, st
	}
	if int(offset) >= len(all) {
		return wire.ReadDirReply{Entries: []wire.ReadDirEntry{}, NextOffset: offset, EOF: true}, 0
	}
	end := int(offset) + int(maxEntries)
	eof := false
	if end >= len(all) {
		end = len(all)
		eof = true
	}
	out := make([]wire.ReadDirEntry, 0, end-int(offset))
	for _, e := range all[offset:end] {
		if !plus {
			e.Attr = nil
		}
		out = append(out, e)
	}
	return wire.ReadDirReply{Entries: out, NextOffset: uint64(end), EOF: eof}, 0
}

func (f *fakeMeta) Readlink(ctx context.Context, ino uint64) ([]byte, syscall.Errno) {
	f.mu.Lock()
	f.readlinkCall++
	tgt := append([]byte(nil), f.symlinkTgt...)
	f.mu.Unlock()
	if st := f.waitBlock(ctx); st != 0 {
		return nil, st
	}
	if ino == 99 {
		return nil, syscall.EINVAL
	}
	return tgt, 0
}

func (f *fakeMeta) StatFS(ctx context.Context) (wire.StatFSReply, syscall.Errno) {
	f.mu.Lock()
	f.statfsCalls++
	stfs := f.statfs
	f.mu.Unlock()
	if st := f.waitBlock(ctx); st != 0 {
		return wire.StatFSReply{}, st
	}
	return stfs, 0
}

func TestJMMetaNoBackendIsENOSYS(t *testing.T) {
	_, path := serve(t, Config{Engine: newFakeReader()})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	for _, op := range MetaOps {
		if slices.Contains(hello.Ops, op.String()) {
			t.Fatalf("hello advertised %s without MetaBackend: %v", op, hello.Ops)
		}
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: []byte("a")}); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("OpLookup without MetaBackend: status %d, want ENOSYS", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: 1}); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("OpReadDir without MetaBackend: status %d, want ENOSYS", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpReadlink, wire.ReadlinkRequest{Ino: 2}); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("OpReadlink without MetaBackend: status %d, want ENOSYS", r.Status)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpStatFS, nil); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("OpStatFS without MetaBackend: status %d, want ENOSYS", r.Status)
	}
}

func TestJMMetaLookupGuards(t *testing.T) {
	fm := &fakeMeta{fakeReader: *newFakeReader()}
	_, path := serve(t, Config{Engine: fm})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	for _, op := range MetaOps {
		if !slices.Contains(hello.Ops, op.String()) {
			t.Fatalf("hello missing %s: %v", op, hello.Ops)
		}
	}

	// Bad parents (0, internal special nodes, synthetic high-bit) -> EINVAL before backend.
	for _, parent := range []uint64{0, 0x7FFFFFFF00000000, 0x7FFFFFFF00000002, uint64(meta.TrashInode), 1 << 63, ^uint64(0)} {
		r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: parent, Name: []byte("ok")})
		if r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("bad parent %#x: status %d, want EINVAL", parent, r.Status)
		}
	}
	// Bad names ("", slash, NUL) -> EINVAL; >255 bytes -> ENAMETOOLONG before backend.
	for _, name := range [][]byte{{}, []byte("a/b"), []byte("a\x00b")} {
		r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: name})
		if r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("bad name %q: status %d, want EINVAL", name, r.Status)
		}
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: bytes.Repeat([]byte("x"), 256)}); r.Status != uint32(syscall.ENAMETOOLONG) {
		t.Fatalf("256B name: status %d, want ENAMETOOLONG", r.Status)
	}
	// Root internal names and control files in any dir -> ENOENT before backend.
	for _, name := range []string{".control", ".jmcontrol", ".stats", ".config", ".accesslog", ".trash"} {
		r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: []byte(name)})
		if r.Status != uint32(syscall.ENOENT) {
			t.Fatalf("root special name %q: status %d, want ENOENT", name, r.Status)
		}
	}
	for _, name := range []string{".control", ".jmcontrol"} {
		r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 42, Name: []byte(name)})
		if r.Status != uint32(syscall.ENOENT) {
			t.Fatalf("subdir control name %q: status %d, want ENOENT", name, r.Status)
		}
	}
	fm.mu.Lock()
	calls := fm.lookupCalls
	fm.mu.Unlock()
	if calls != 0 {
		t.Fatalf("rejected lookups reached backend: %d", calls)
	}

	// Non-root user files named .stats/.config/.trash/.accesslog MUST be allowed!
	for _, name := range []string{".stats", ".config", ".accesslog", ".trash"} {
		r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 42, Name: []byte(name)})
		if r.Status != 0 {
			t.Fatalf("subdir user name %q: status %d, want 0", name, r.Status)
		}
	}

	// "." and ".." are allowed in Lookup.
	for _, parent := range []uint64{1, 42} {
		for _, name := range []string{".", ".."} {
			r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: parent, Name: []byte(name)})
			if r.Status != 0 {
				t.Fatalf("lookup(%d, %q): status %d, want 0", parent, name, r.Status)
			}
		}
	}

	// Non-UTF-8 bytes round-trip losslessly and 255-byte name succeeds.
	rawName := []byte("caf\xe9.mov")
	r := callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: rawName})
	if r.Status != 0 {
		t.Fatalf("non-UTF-8 lookup status = %d", r.Status)
	}
	fm.mu.Lock()
	gotRaw := fm.lastLookup
	fm.mu.Unlock()
	if !bytes.Equal(gotRaw, rawName) {
		t.Fatalf("non-UTF-8 lookup name = %x, want %x", gotRaw, rawName)
	}

	r = callClass(t, c, wire.ClassMeta, wire.OpLookup, wire.LookupRequest{Parent: 1, Name: bytes.Repeat([]byte("a"), 255)})
	if r.Status != 0 {
		t.Fatalf("valid lookup status = %d", r.Status)
	}
	var lr wire.LookupReply
	if err := json.Unmarshal(r.Body, &lr); err != nil || lr.Attr.Inode != 11 {
		t.Fatalf("lookup reply = %+v, err=%v", lr, err)
	}
}

func TestJMMetaReadDirGuardsAndCap(t *testing.T) {
	fm := &fakeMeta{
		fakeReader: *newFakeReader(),
		dirEntries: []wire.ReadDirEntry{
			{Name: []byte("a"), Ino: 10, Type: meta.TypeFile, Attr: &wire.Attr{Inode: 10, Size: 5}},
			{Name: []byte("b"), Ino: 11, Type: meta.TypeDirectory, Attr: &wire.Attr{Inode: 11}},
			{Name: []byte("caf\xe9"), Ino: 12, Type: meta.TypeSymlink, Attr: &wire.Attr{Inode: 12}},
		},
	}
	_, path := serve(t, Config{Engine: fm})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)

	for _, ino := range []uint64{0, 0x7FFFFFFF00000002, uint64(meta.TrashInode), 1 << 63} {
		if r := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: ino}); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("bad readdir inode %#x: status %d, want EINVAL", ino, r.Status)
		}
	}
	fm.mu.Lock()
	calls := fm.readdirCalls
	fm.mu.Unlock()
	if calls != 0 {
		t.Fatalf("bad readdir reached backend: %d", calls)
	}

	// MaxEntries 0 and >4096 are capped at MaxDirEntries (4096).
	for _, reqMax := range []uint32{0, 99999} {
		r := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: 1, Plus: true, MaxEntries: reqMax})
		if r.Status != 0 {
			t.Fatalf("readdir(max=%d) status = %d", reqMax, r.Status)
		}
		fm.mu.Lock()
		gotMax := fm.lastMaxEnts
		fm.mu.Unlock()
		if gotMax != MaxDirEntries {
			t.Fatalf("backend saw maxEntries=%d for request %d, want %d", gotMax, reqMax, MaxDirEntries)
		}
	}

	// Paginated ReadDir with Plus=false omits Attr; non-UTF-8 entry name survives base64 JSON.
	r1 := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: 1, Plus: false, Offset: 0, MaxEntries: 2})
	var p1 wire.ReadDirReply
	if r1.Status != 0 || json.Unmarshal(r1.Body, &p1) != nil || len(p1.Entries) != 2 || p1.EOF || p1.NextOffset != 2 {
		t.Fatalf("page 1 = status %d, %+v", r1.Status, p1)
	}
	if p1.Entries[0].Attr != nil {
		t.Fatalf("Plus=false returned Attr: %+v", p1.Entries[0].Attr)
	}
	r2 := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: 1, Plus: true, Offset: p1.NextOffset, MaxEntries: 2})
	var p2 wire.ReadDirReply
	if r2.Status != 0 || json.Unmarshal(r2.Body, &p2) != nil || len(p2.Entries) != 1 || !p2.EOF || p2.Entries[0].Attr == nil {
		t.Fatalf("page 2 = status %d, %+v", r2.Status, p2)
	}
	if !bytes.Equal(p2.Entries[0].Name, []byte("caf\xe9")) {
		t.Fatalf("non-UTF-8 readdir name = %x, want caf\\xe9", p2.Entries[0].Name)
	}

	// Oversized reply from a misbehaving backend returns EMSGSIZE instead of breaking the connection.
	huge := make([]wire.ReadDirEntry, 4096)
	longName := []byte(strings.Repeat("n", 2500))
	for i := range huge {
		huge[i] = wire.ReadDirEntry{Name: longName, Ino: uint64(i + 10), Type: meta.TypeFile}
	}
	fm.mu.Lock()
	fm.dirEntries = huge
	fm.mu.Unlock()
	if r := callClass(t, c, wire.ClassMeta, wire.OpReadDir, wire.ReadDirRequest{Ino: 1}); r.Status != uint32(syscall.EMSGSIZE) {
		t.Fatalf("oversize readdir status = %d, want EMSGSIZE", r.Status)
	}
}

func TestJMMetaReadlinkAndStatFS(t *testing.T) {
	fm := &fakeMeta{
		fakeReader: *newFakeReader(),
		symlinkTgt: []byte("/dir/tgt\xff"),
		statfs:     wire.StatFSReply{Total: 1000, Avail: 600, IUsed: 12, IAvail: 88},
	}
	_, path := serve(t, Config{Engine: fm})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)

	for _, ino := range []uint64{0, 0x7FFFFFFF00000002, uint64(meta.TrashInode), 1 << 63} {
		if r := callClass(t, c, wire.ClassMeta, wire.OpReadlink, wire.ReadlinkRequest{Ino: ino}); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("bad readlink inode %#x: status %d, want EINVAL", ino, r.Status)
		}
	}
	fm.mu.Lock()
	rlCalls := fm.readlinkCall
	fm.mu.Unlock()
	if rlCalls != 0 {
		t.Fatalf("bad readlink reached backend: %d", rlCalls)
	}

	r := callClass(t, c, wire.ClassMeta, wire.OpReadlink, wire.ReadlinkRequest{Ino: 25})
	var rl wire.ReadlinkReply
	if r.Status != 0 || json.Unmarshal(r.Body, &rl) != nil || !bytes.Equal(rl.Target, fm.symlinkTgt) {
		t.Fatalf("readlink = status %d, %+v", r.Status, rl)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpReadlink, wire.ReadlinkRequest{Ino: 99}); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("non-symlink readlink = %d, want EINVAL", r.Status)
	}

	r = callClass(t, c, wire.ClassMeta, wire.OpStatFS, nil)
	var sf wire.StatFSReply
	if r.Status != 0 || json.Unmarshal(r.Body, &sf) != nil || sf != fm.statfs {
		t.Fatalf("statfs = status %d, %+v", r.Status, sf)
	}
}

func TestJMMetaLaneAndCancel(t *testing.T) {
	for _, op := range MetaOps {
		if opClass(wire.Request{Op: op, Class: wire.ClassBulk}) != wire.ClassMeta {
			t.Fatalf("%s counted outside ClassMeta", op)
		}
	}
	fm := &fakeMeta{
		fakeReader: *newFakeReader(),
		block:      make(chan struct{}),
		started:    make(chan struct{}, 1),
		cancelled:  make(chan struct{}, 1),
	}
	defer close(fm.block)
	_, path := serve(t, Config{Engine: fm})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	b, _ := json.Marshal(wire.LookupRequest{Parent: 1, Name: []byte("slow")})
	if err := wire.WriteRequest(c, wire.Request{Op: wire.OpLookup, Class: wire.ClassMeta, Body: b}); err != nil {
		t.Fatal(err)
	}
	<-fm.started
	c.Close()
	select {
	case <-fm.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("closing connection did not cancel Lookup")
	}
}
