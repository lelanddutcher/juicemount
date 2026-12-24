package enginehost

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// pathEngine is a helper engine that resolves a path in one request and takes
// rename guesses (juicefs patch 0046).
type pathEngine struct {
	*writeEngine
	pmu     sync.Mutex
	paths   []string
	guesses []string
	st      syscall.Errno
}

func (e *pathEngine) Resolve(_ context.Context, parent uint64, path []byte) (wire.Attr, syscall.Errno) {
	e.pmu.Lock()
	defer e.pmu.Unlock()
	e.paths = append(e.paths, fmt.Sprintf("%d:%s", parent, path))
	if e.st != 0 {
		return wire.Attr{}, e.st
	}
	return wire.Attr{Inode: 300, Type: 2, Mode: 0o755, Nlink: 2}, 0
}

func (e *pathEngine) RenameGuess(parent uint64, name []byte, src uint64, newParent uint64, newName []byte, dst uint64, dstDir bool) {
	e.pmu.Lock()
	defer e.pmu.Unlock()
	e.guesses = append(e.guesses, fmt.Sprintf("%d/%s>%d/%s %d %d %v", parent, name, newParent, newName, src, dst, dstDir))
}

func (e *pathEngine) seen() ([]string, []string) {
	e.pmu.Lock()
	defer e.pmu.Unlock()
	return slices.Clone(e.paths), slices.Clone(e.guesses)
}

func TestClientResolveAndRenameGuess(t *testing.T) {
	ctx := context.Background()
	limits := map[wire.Class]int{wire.ClassWrite: 1, wire.ClassBulk: 1}

	// A helper without the request: the client says so and sends nothing.
	old, _ := startReadServer(t, newWriteEngine(), -1, limits)
	if old.SupportsResolve() {
		t.Fatal("a helper without OpResolve reported SupportsResolve")
	}
	if _, err := old.Resolve(ctx, 1, "a/b"); err != syscall.ENOSYS {
		t.Fatalf("Resolve at an older helper = %v, want ENOSYS", err)
	}
	// Its rename takes the guess as a plain rename.
	if err := old.RenameGuessed(ctx, 1, "a", 1, "b", 0, 20, 21, false); err != nil {
		t.Fatalf("RenameGuessed at an older helper = %v", err)
	}

	eng := &pathEngine{writeEngine: newWriteEngine()}
	cl, _ := startReadServer(t, eng, -1, limits)
	if !cl.SupportsResolve() {
		t.Fatal("SupportsResolve is false for a helper that lists the request")
	}
	a, err := cl.Resolve(ctx, 1, "a/b/c")
	if err != nil || a.Inode != 300 || a.Type != 2 {
		t.Fatalf("Resolve = %+v, %v", a, err)
	}
	eng.pmu.Lock()
	eng.st = syscall.ENOTSUP
	eng.pmu.Unlock()
	if _, err := cl.Resolve(ctx, 1, "a/b/c"); !errors.Is(err, syscall.ENOTSUP) {
		t.Fatalf("the helper's ENOTSUP arrived as %v", err)
	}
	eng.pmu.Lock()
	eng.st = syscall.ENOENT
	eng.pmu.Unlock()
	if _, err := cl.Resolve(ctx, 1, "a/none"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("the helper's ENOENT arrived as %v", err)
	}

	if err := cl.Rename(ctx, 1, "p", 1, "q", 0); err != nil {
		t.Fatal(err)
	}
	if err := cl.RenameGuessed(ctx, 1, "p", 1, "q", 0, 0, 21, false); err != nil { // no number for the source: no guess
		t.Fatal(err)
	}
	if err := cl.RenameGuessed(ctx, 1, "old", 7, "new", 0, 20, 21, true); err != nil {
		t.Fatal(err)
	}
	paths, guesses := eng.seen()
	if !slices.Equal(paths, []string{"1:a/b/c", "1:a/b/c", "1:a/none"}) {
		t.Fatalf("the helper resolved %q", paths)
	}
	if !slices.Equal(guesses, []string{"1/old>7/new 20 21 true"}) {
		t.Fatalf("the helper got the guesses %q", guesses)
	}
}
