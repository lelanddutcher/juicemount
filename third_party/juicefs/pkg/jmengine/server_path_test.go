package jmengine

// JuiceMount-owned test (patch 0046): OpResolve and the rename guess.

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
)

type fakeGuess struct {
	parent, newParent, src, dst uint64
	name, newName               string
	dstDir                      bool
}

// fakePath is a write backend that also resolves paths and takes guesses.
type fakePath struct {
	fakeWriter
	resolved [][]byte
	answer   wire.Attr
	st       syscall.Errno
	guesses  []fakeGuess
}

func (f *fakePath) Resolve(_ context.Context, parent uint64, path []byte) (wire.Attr, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolved = append(f.resolved, append([]byte(nil), path...))
	if f.st != 0 {
		return wire.Attr{}, f.st
	}
	a := f.answer
	if a.Inode == 0 {
		a = wire.Attr{Inode: parent + 100, Type: meta.TypeDirectory, Mode: 0o755}
	}
	return a, 0
}

func (f *fakePath) RenameGuess(parent uint64, name []byte, src uint64, newParent uint64, newName []byte, dst uint64, dstDir bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.guesses = append(f.guesses, fakeGuess{parent, newParent, src, dst, string(name), string(newName), dstDir})
}

func newFakePath() *fakePath { return &fakePath{fakeWriter: *newFakeWriter()} }

func (f *fakePath) seen() (int, []fakeGuess) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.resolved), slices.Clone(f.guesses)
}

// An engine that cannot resolve a path does not offer the request, and
// refuses it.
func TestJMResolveOnlyWithABackend(t *testing.T) {
	_, path := serve(t, Config{Engine: &fakeMeta{fakeReader: *newFakeReader()}})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(hello.Ops, wire.OpResolve.String()) {
		t.Fatalf("hello offers resolve without a backend: %v", hello.Ops)
	}
	if r := callClass(t, c, wire.ClassMeta, wire.OpResolve, wire.ResolveRequest{Parent: 1, Path: []byte("a/b")}); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("resolve without a backend: status %d, want ENOSYS", r.Status)
	}
}

// Every name of the path passes the checks that a single lookup makes.
func TestJMResolveGuards(t *testing.T) {
	fp := newFakePath()
	_, path := serve(t, Config{Engine: fp})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(hello.Ops, wire.OpResolve.String()) {
		t.Fatalf("hello does not offer resolve: %v", hello.Ops)
	}
	resolve := func(parent uint64, p string) wire.Reply {
		return callClass(t, c, wire.ClassMeta, wire.OpResolve, wire.ResolveRequest{Parent: parent, Path: []byte(p)})
	}
	for _, parent := range []uint64{0, 0x7FFFFFFF00000000, uint64(meta.TrashInode), 1 << 63, ^uint64(0)} {
		if r := resolve(parent, "a"); r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("parent %#x: status %d, want EINVAL", parent, r.Status)
		}
	}
	if r := resolve(1, "a\x00b"); r.Status != uint32(syscall.EINVAL) {
		t.Fatalf("NUL in the path: status %d, want EINVAL", r.Status)
	}
	// The caller walks these itself.
	for _, p := range []string{"", "a//b", "/a", "a/", "a/./b", "a/../b", ".", ".."} {
		if r := resolve(1, p); r.Status != uint32(syscall.ENOTSUP) {
			t.Fatalf("path %q: status %d, want ENOTSUP", p, r.Status)
		}
	}
	if r := resolve(1, "a/"+string(bytes.Repeat([]byte("x"), 256))); r.Status != uint32(syscall.ENAMETOOLONG) {
		t.Fatalf("a name of 256 bytes: status %d, want ENAMETOOLONG", r.Status)
	}
	if r := resolve(1, string(bytes.Repeat([]byte("x/"), 2100))+"x"); r.Status != uint32(syscall.ENOTSUP) {
		t.Fatalf("a path over 4096 bytes: status %d, want ENOTSUP (the caller walks it)", r.Status)
	}
	// Internal files: at the top of the volume, and the control files in any folder.
	for _, p := range []string{".control", ".jmcontrol/x", ".stats", ".config", ".accesslog", ".trash/a", "a/.control", "a/b/.jmcontrol"} {
		if r := resolve(1, p); r.Status != uint32(syscall.ENOENT) {
			t.Fatalf("internal path %q: status %d, want ENOENT", p, r.Status)
		}
	}
	if n, _ := fp.seen(); n != 0 {
		t.Fatalf("%d refused paths reached the engine", n)
	}
	// A user's file with such a name below the top is an ordinary file.
	for _, p := range []string{"a/.stats", "a/.trash/b", "caf\xe9/clip.mov", string(bytes.Repeat([]byte("a"), 255))} {
		if r := resolve(1, p); r.Status != 0 {
			t.Fatalf("path %q: status %d, want 0", p, r.Status)
		}
	}
	// An answer that is an internal file is no answer.
	fp.mu.Lock()
	fp.answer = wire.Attr{Inode: uint64(meta.TrashInode), Type: meta.TypeDirectory}
	fp.mu.Unlock()
	if r := resolve(1, "a/b"); r.Status != uint32(syscall.ENOENT) {
		t.Fatalf("an internal inode as the answer: status %d, want ENOENT", r.Status)
	}
	fp.mu.Lock()
	fp.answer, fp.st = wire.Attr{}, syscall.ENOTSUP
	fp.mu.Unlock()
	if r := resolve(1, "a/b"); r.Status != uint32(syscall.ENOTSUP) {
		t.Fatalf("the engine's ENOTSUP: status %d", r.Status)
	}
	fp.mu.Lock()
	fp.st = 0
	fp.answer = wire.Attr{Inode: 77, Type: meta.TypeFile, Mode: 0o644, Size: 9}
	fp.mu.Unlock()
	r := resolve(1, "a/b/c")
	var lr wire.LookupReply
	if err := json.Unmarshal(r.Body, &lr); r.Status != 0 || err != nil || lr.Attr.Inode != 77 || lr.Attr.Size != 9 {
		t.Fatalf("answer %+v, status %d, err %v", lr, r.Status, err)
	}
}

// A rename hands its guess to the engine only when the request has one, and
// never a guess with an internal inode.
func TestJMRenameGuessReachesTheEngine(t *testing.T) {
	fp := newFakePath()
	_, path := serve(t, Config{Engine: fp})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	rename := func(r wire.RenameRequest) {
		t.Helper()
		if rep := callClass(t, c, wire.ClassMeta, wire.OpRename, r); rep.Status != 0 {
			t.Fatalf("rename %+v: status %d", r, rep.Status)
		}
	}
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b")})
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Src: 20, Dst: 21}) // no Guess
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Guess: true})      // no Src
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Guess: true, Src: uint64(meta.TrashInode)})
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 1, NewName: []byte("b"), Guess: true, Src: 20, Dst: 1 << 63})
	if _, g := fp.seen(); len(g) != 0 {
		t.Fatalf("guesses that must not reach the engine: %+v", g)
	}
	rename(wire.RenameRequest{Parent: 1, Name: []byte("a"), NewParent: 42, NewName: []byte("b"), Guess: true, Src: 20})
	rename(wire.RenameRequest{Parent: 1, Name: []byte("d"), NewParent: 1, NewName: []byte("e"), Guess: true, Src: 30, Dst: 31, DstDir: true})
	_, g := fp.seen()
	want := []fakeGuess{{1, 42, 20, 0, "a", "b", false}, {1, 1, 30, 31, "d", "e", true}}
	if !slices.Equal(g, want) {
		t.Fatalf("guesses %+v, want %+v", g, want)
	}
}
