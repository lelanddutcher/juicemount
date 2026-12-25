package nfs

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// pathMutClient is a mutating helper that also resolves a whole path and
// takes rename guesses, as the helper of juicefs patch 0046 does.
type pathMutClient struct {
	*mutClient
	off        bool  // SupportsResolve says no
	resolveErr error // every Resolve fails with it
	resolved   []string
	guesses    []pathGuess
}

type pathGuess struct {
	parent, newParent, src, dst uint64
	name, newName               string
	dstDir                      bool
}

func (p *pathMutClient) SupportsResolve() bool { return !p.off }

// Resolve walks like the server's script: a symbolic link on the way is not
// followed (ENOTSUP), the last name is returned as it is.
func (p *pathMutClient) Resolve(_ context.Context, parent uint64, rel string) (wire.Attr, error) {
	p.rpcCount.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resolved = append(p.resolved, rel)
	if p.resolveErr != nil {
		return wire.Attr{}, p.resolveErr
	}
	names := strings.Split(rel, "/")
	at := parent
	for i, name := range names {
		kids, ok := p.children[at]
		if !ok {
			if p.attrs[at].Type == 3 {
				return wire.Attr{}, syscall.ENOTSUP
			}
			return wire.Attr{}, syscall.ENOTDIR
		}
		ino, ok := kids[name]
		if !ok {
			return wire.Attr{}, syscall.ENOENT
		}
		if i < len(names)-1 && p.attrs[ino].Type == 3 {
			return wire.Attr{}, syscall.ENOTSUP
		}
		at = ino
	}
	return p.attrs[at], nil
}

func (p *pathMutClient) RenameGuessed(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32, src, dst uint64, dstDir bool) error {
	p.mu.Lock()
	p.guesses = append(p.guesses, pathGuess{parent, newParent, src, dst, name, newName, dstDir})
	p.mu.Unlock()
	return p.mutClient.Rename(ctx, parent, name, newParent, newName, flags)
}

func (p *pathMutClient) calls() (resolved []string, lookups []dLookupCall, guesses []pathGuess) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.resolved), slices.Clone(p.lookups), slices.Clone(p.guesses)
}

func (p *pathMutClient) forget() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resolved, p.lookups, p.guesses = nil, nil, nil
}

type pathFixture struct {
	h   *JuiceMountHandler
	jfs *juiceFS
	cl  *pathMutClient
}

// newPathFixture's volume is newMutClient's, plus deep/1/2/3 (folders 70..73)
// with the file deep/1/2/3/clip (80) and the folder deep/1/2/3/bin (74).
func newPathFixture(t *testing.T) *pathFixture {
	t.Helper()
	cl := &pathMutClient{mutClient: newMutClient()}
	for _, ino := range []uint64{70, 71, 72, 73, 74} {
		cl.attrs[ino] = wire.Attr{Inode: ino, Type: 2, Mode: 0o755, Nlink: 2}
		cl.children[ino] = map[string]uint64{}
	}
	cl.attrs[80] = wire.Attr{Inode: 80, Type: 1, Mode: 0o644, Nlink: 1, Size: 5}
	cl.children[1]["deep"] = 70
	cl.children[70]["1"], cl.children[71]["2"], cl.children[72]["3"] = 71, 72, 73
	cl.children[73]["clip"], cl.children[73]["bin"] = 80, 74
	e := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = e.Close() })
	h := NewHandler(newMetaPathStore(t), noFUSERoot, WithEngine(e))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	return &pathFixture{h: h, jfs: &juiceFS{handler: h}, cl: cl}
}

func pathRow(t *testing.T, s *metadata.Store, p string, ino uint64, dir bool) {
	t.Helper()
	mode := os.FileMode(0o644)
	if dir {
		mode = os.ModeDir | 0o755
	}
	parent := "."
	if i := strings.LastIndex(p, "/"); i >= 0 {
		parent = p[:i]
	}
	if err := s.Insert(&metadata.Entry{Path: p, Name: p[strings.LastIndex(p, "/")+1:], ParentPath: parent,
		Inode: ino, IsDir: dir, Mode: mode, Mtime: time.Unix(1700000000, 0)}); err != nil {
		t.Fatalf("row %s: %v", p, err)
	}
}

// A rename in one folder asks the helper for that folder once, in one request,
// and hands the mirror's numbers to the rename.
func TestDirectRenameResolvesTheFolderOnce(t *testing.T) {
	f := newPathFixture(t)
	pathRow(t, f.h.store, "deep", 70, true)
	pathRow(t, f.h.store, "deep/1", 71, true)
	pathRow(t, f.h.store, "deep/1/2", 72, true)
	pathRow(t, f.h.store, "deep/1/2/3", 73, true)
	pathRow(t, f.h.store, "deep/1/2/3/clip", 80, false)
	f.cl.forget()
	if err := f.jfs.Rename("deep/1/2/3/clip", "deep/1/2/3/clip2"); err != nil {
		t.Fatal(err)
	}
	resolved, lookups, guesses := f.cl.calls()
	if !slices.Equal(resolved, []string{"deep/1/2/3"}) {
		t.Fatalf("resolved %q, want the folder once", resolved)
	}
	if len(lookups) != 0 {
		t.Fatalf("single lookups beside the resolve: %+v", lookups)
	}
	want := pathGuess{parent: 73, newParent: 73, src: 80, dst: 0, name: "clip", newName: "clip2"}
	if len(guesses) != 1 || guesses[0] != want {
		t.Fatalf("guesses %+v, want %+v", guesses, want)
	}
	if f.cl.has(73, "clip") || !f.cl.has(73, "clip2") {
		t.Fatal("the rename did not happen")
	}
	noFUSEOnDisk(t)
}

// Into another folder: both folders, one request each. Over a folder: the
// guess says so.
func TestDirectRenameIntoAnotherFolder(t *testing.T) {
	f := newPathFixture(t)
	pathRow(t, f.h.store, "deep", 70, true)
	pathRow(t, f.h.store, "deep/1", 71, true)
	pathRow(t, f.h.store, "deep/1/2", 72, true)
	pathRow(t, f.h.store, "deep/1/2/3", 73, true)
	pathRow(t, f.h.store, "deep/1/2/3/clip", 80, false)
	pathRow(t, f.h.store, "deep/1/2/3/bin", 74, true)
	f.cl.forget()
	if err := f.jfs.Rename("deep/1/2/3/clip", "deep/1/2/3/bin/clip"); err != nil {
		t.Fatal(err)
	}
	resolved, lookups, guesses := f.cl.calls()
	slices.Sort(resolved)
	if !slices.Equal(resolved, []string{"deep/1/2/3", "deep/1/2/3/bin"}) || len(lookups) != 0 {
		t.Fatalf("resolved %q, lookups %+v", resolved, lookups)
	}
	want := pathGuess{parent: 73, newParent: 74, src: 80, name: "clip", newName: "clip"}
	if len(guesses) != 1 || guesses[0] != want {
		t.Fatalf("guesses %+v, want %+v", guesses, want)
	}
	if !f.cl.has(74, "clip") {
		t.Fatal("the rename did not happen")
	}
}

// What the one request cannot do goes back to the walk by single names, with
// the same result: a symbolic link on the way, a helper without the request,
// a helper that says "not this way".
func TestDirectRenameWalksWhereItMust(t *testing.T) {
	for name, prepare := range map[string]func(*pathMutClient){
		"a link on the way":  func(*pathMutClient) {},
		"an older helper":    func(p *pathMutClient) { p.off = true },
		"the helper says no": func(p *pathMutClient) { p.resolveErr = syscall.ENOTSUP },
	} {
		t.Run(name, func(t *testing.T) {
			f := newPathFixture(t)
			prepare(f.cl)
			// la -> a: "la/moved" has a link as its folder.
			if err := f.jfs.Rename("f", "la/moved"); err != nil {
				t.Fatal(err)
			}
			if f.cl.has(1, "f") || !f.cl.has(10, "moved") {
				t.Fatal("the file must move into a, through the link")
			}
			if _, lookups, _ := f.cl.calls(); len(lookups) == 0 {
				t.Fatal("nothing was walked")
			}
		})
	}
}

// An error of the one request is the rename's error: the walk does not hide a
// dead link behind ten more questions.
func TestDirectRenameKeepsAResolveError(t *testing.T) {
	f := newPathFixture(t)
	f.cl.resolveErr = syscall.ETIMEDOUT
	err := f.jfs.Rename("deep/1/2/3/clip", "deep/1/2/3/clip2")
	if err == nil {
		t.Fatal("a rename went through a resolve that timed out")
	}
	if _, lookups, _ := f.cl.calls(); len(lookups) != 0 {
		t.Fatalf("the walk ran after a timeout: %+v", lookups)
	}
	if !f.cl.has(73, "clip") {
		t.Fatal("the file moved")
	}
}

// The answers "no such name" and "not a folder" are the same through the one
// request as through the walk.
func TestDirectRenameResolveSaysNo(t *testing.T) {
	f := newPathFixture(t)
	for name, tc := range map[string]struct {
		old, new string
		want     error
	}{
		"missing source":     {"deep/1/nope", "deep/1/z", syscall.ENOENT},
		"missing new folder": {"deep/1/2/3/clip", "deep/none/z", syscall.ENOENT},
		"file as new folder": {"deep/1/2/3/bin", "deep/1/2/3/clip/z", syscall.ENOTDIR},
	} {
		if err := f.jfs.Rename(tc.old, tc.new); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
}

// A number of the mirror that is only on this Mac (a made-up one, or none) is
// no guess: the rename goes the ordinary way.
func TestDirectRenameWithoutANumberDoesNotGuess(t *testing.T) {
	f := newPathFixture(t)
	if err := f.jfs.Rename("deep/1/2/3/clip", "deep/1/2/3/clip2"); err != nil { // no rows at all
		t.Fatal(err)
	}
	if _, _, guesses := f.cl.calls(); len(guesses) != 0 {
		t.Fatalf("a guess without a row: %+v", guesses)
	}
	if !f.cl.has(73, "clip2") {
		t.Fatal("the rename did not happen")
	}
}
