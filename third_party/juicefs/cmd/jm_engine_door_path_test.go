package cmd

// JuiceMount-owned test (patch 0046): a path in one request, and the rename
// guess, at the door.

import (
	"context"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
)

// jmPathMeta stands in for an engine that resolves a path on the server.
type jmPathMeta struct {
	meta.Meta
	asked   []string
	ino     meta.Ino
	st      syscall.Errno
	guessed []string
}

func (m *jmPathMeta) Resolve(_ meta.Context, _ meta.Ino, path string, inode *meta.Ino, attr *meta.Attr) syscall.Errno {
	m.asked = append(m.asked, path)
	if m.st != 0 {
		return m.st
	}
	*inode = m.ino
	*attr = meta.Attr{Typ: meta.TypeFile, Mode: 0644, Length: 7, Nlink: 1, Full: true}
	return 0
}

func (m *jmPathMeta) JMRenameGuess(_ meta.Ino, nameSrc string, _ meta.Ino, _ meta.Ino, nameDst string, _ meta.Ino, _ bool) {
	m.guessed = append(m.guessed, nameSrc+">"+nameDst)
}

func TestJMDoorResolve(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	ctx := context.Background()
	// memkv cannot walk on the server: the caller walks.
	plain := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	if _, st := plain.Resolve(ctx, 1, []byte("a/b")); st != syscall.ENOTSUP {
		t.Fatalf("an engine without the script: %v, want ENOTSUP", st)
	}
	plain.RenameGuess(1, []byte("a"), 20, 1, []byte("b"), 0, false) // no engine for it: nothing happens

	pm := &jmPathMeta{Meta: v.Meta, ino: 77}
	v.Meta = pm
	e := &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: &v.Conf.Format}}
	a, st := e.Resolve(ctx, 1, []byte("a/b/c"))
	if st != 0 || a.Inode != 77 || a.Size != 7 || a.Type != meta.TypeFile {
		t.Fatalf("resolve: %v %+v", st, a)
	}
	if len(pm.asked) != 1 || pm.asked[0] != "a/b/c" {
		t.Fatalf("the engine was asked %q", pm.asked)
	}
	for _, parent := range []uint64{0, 1 << 63, uint64(meta.TrashInode), 0x7FFFFFFF00000001} {
		if _, st := e.Resolve(ctx, parent, []byte("a")); st != syscall.EINVAL {
			t.Fatalf("parent %#x: %v, want EINVAL", parent, st)
		}
	}
	// The mode bits alone do not decide (access lists): the walk does.
	for _, engine := range []syscall.Errno{syscall.EACCES, syscall.ENOTSUP} {
		pm.st = engine
		if _, st := e.Resolve(ctx, 1, []byte("a/b")); st != syscall.ENOTSUP {
			t.Fatalf("the engine's %v: %v, want ENOTSUP", engine, st)
		}
	}
	pm.st = syscall.ENOENT
	if _, st := e.Resolve(ctx, 1, []byte("a/b")); st != syscall.ENOENT {
		t.Fatalf("a missing name: %v", st)
	}
	// An internal file is never the answer.
	pm.st, pm.ino = 0, meta.TrashInode
	if _, st := e.Resolve(ctx, 1, []byte("a/b")); st != syscall.ENOENT {
		t.Fatalf("the trash as an answer: %v, want ENOENT", st)
	}
	e.RenameGuess(1, []byte("old"), 20, 1, []byte("new"), 21, false)
	if len(pm.guessed) != 1 || pm.guessed[0] != "old>new" {
		t.Fatalf("the guess did not reach the engine: %q", pm.guessed)
	}
}
