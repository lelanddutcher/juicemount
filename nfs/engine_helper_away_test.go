package nfs

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// chmod sends one SETATTR of the rights of fh and returns its status.
func (c *macClient) chmod(fh []byte, mode os.FileMode) uint32 {
	st, _ := c.call("SETATTR mode", &struct {
		rpc.Header
		FH                                []byte
		SetMode, Mode, UID, GID, Size, At uint32
		Mt, Guard                         uint32
	}{hdr(nfsc.NFSProc3SetAttr), fh, 1, uint32(mode.Perm()), 0, 0, 0, 0, 0, 0})
	return st
}

// A change of a name or of rights while the helper is away, or when it dies in the
// call, is "try later": the client sends it again, and the next helper makes it. A
// helper that stays away past blipParkWindow is an error at last.
func TestChangesWhileTheHelperIsAway(t *testing.T) {
	body := []byte("hello")
	for _, tc := range []struct {
		name string
		away func(a *timeoutApp) // the helper goes; it comes back by itself
		do   func(a *timeoutApp, c *macClient, fh []byte) uint32
		done func(a *timeoutApp) bool
	}{
		{"mkdir away", dieFor, func(_ *timeoutApp, c *macClient, _ []byte) uint32 { return c.mkdir("/m") }, isDirOnVolume("m")},
		{"chmod away", dieFor, func(_ *timeoutApp, c *macClient, fh []byte) uint32 { return c.chmod(fh, 0o600) }, func(a *timeoutApp) bool {
			fi, err := os.Stat(filepath.Join(a.dir, "nas", "x"))
			return err == nil && fi.Mode().Perm() == 0o600
		}},
		{"mkdir cut", dieIn("mkdir"), func(_ *timeoutApp, c *macClient, _ []byte) uint32 { return c.mkdir("/m") }, isDirOnVolume("m")},
		{"rename cut", dieIn("rename"), func(_ *timeoutApp, c *macClient, _ []byte) uint32 { return c.renameStatus("/x", "/y") }, func(a *timeoutApp) bool {
			_, err := os.Stat(filepath.Join(a.dir, "nas", "x"))
			return string(a.volume("y")) == string(body) && errors.Is(err, os.ErrNotExist)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, fh := folderApp(t, body)
			tc.away(a)
			c.log = nil
			if st := tc.do(a, c, fh); st != stOK || !tc.done(a) {
				t.Fatalf("status %d: %s", st, strings.Join(c.log, "\n"))
			}
			if !c.triedAgain() {
				t.Errorf("never told to try later: %s", strings.Join(c.log, "\n"))
			}
		})
	}
	t.Run("away too long", func(t *testing.T) {
		a, c, fh := folderApp(t, body)
		a.helper().die()
		eng := a.srv.Handler().engine.(*DirectEngine)
		eng.awayAt.Store(time.Now().Add(-blipParkWindow).UnixNano())
		c.end = time.Now()
		if st := c.mkdir("/m"); st == stOK || st == stJukebox {
			t.Errorf("MKDIR without a helper for %v: %d", blipParkWindow, st)
		}
		if st := c.chmod(fh, 0o600); st == stOK || st == stJukebox {
			t.Errorf("SETATTR without a helper for %v: %d", blipParkWindow, st)
		}
	})
}

// dieFor kills the helper; the next one comes a moment later.
func dieFor(a *timeoutApp) { time.AfterFunc(300*time.Millisecond, a.helper().die()) }

// dieIn kills the helper in the first call op, before its work.
func dieIn(op string) func(a *timeoutApp) {
	return func(a *timeoutApp) {
		old := a.helper()
		var once atomic.Bool
		f := func(now string) error {
			if now != op || !once.CompareAndSwap(false, true) {
				return nil
			}
			time.AfterFunc(300*time.Millisecond, old.die())
			return io.EOF
		}
		old.onCall.Store(&f)
	}
}

func isDirOnVolume(name string) func(a *timeoutApp) bool {
	return func(a *timeoutApp) bool {
		fi, err := os.Stat(filepath.Join(a.dir, "nas", name))
		return err == nil && fi.IsDir()
	}
}

// A look at a name, a folder or a link that finds no place at the helper was never
// sent: it waits for one, and at the end of readPlaceLimit it is "try later".
func TestLooksWaitForAPlace(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("d", filepath.Join(root, "l")); err != nil {
		t.Fatal(err)
	}
	c, eng := newFolderHelper(t, root)
	ctx := t.Context()
	link, err := eng.Lookup(ctx, NodeRef{Ino: 1}, "l")
	if err != nil {
		t.Fatal(err)
	}
	looks := map[string]func(context.Context) error{
		"lookup": func(ctx context.Context) error { _, err := eng.Lookup(ctx, NodeRef{Ino: 1}, "d"); return err },
		"readdir": func(ctx context.Context) error {
			_, err := eng.ReadDir(ctx, NodeRef{Ino: 1}, true, 0, 100, 0, "")
			return err
		},
		"resolve":  func(ctx context.Context) error { _, err := eng.ResolvePath(ctx, "d"); return err },
		"readlink": func(ctx context.Context) error { _, err := eng.Readlink(ctx, NodeRef{Ino: link.Ino}); return err },
	}
	for op, do := range looks {
		look := func() error { return do(ctx) }
		var busy atomic.Int64
		full := func(busyFor int64) func(string) error {
			busy.Store(0)
			return func(now string) error {
				if now == op && busy.Add(1) <= busyFor {
					return enginehost.ErrNoPlace
				}
				return nil
			}
		}
		f := full(3)
		c.onCall.Store(&f)
		if err := look(); err != nil {
			t.Errorf("%s with a place after three tries: %v", op, err)
		}
		f = full(1 << 40)
		c.onCall.Store(&f)
		began := time.Now()
		if err := look(); !errors.Is(err, errFUSETimeout) {
			t.Errorf("%s with no place: %v, want try later", op, err)
		}
		if took := time.Since(began); took > readPlaceLimit+time.Second {
			t.Errorf("%s with no place took %v", op, took)
		}
		if eng.awayAt.Load() != 0 { // a full lane is no helper that went away: no outage in 90 s
			t.Errorf("%s with no place started the clock of a helper that is away", op)
		}
		// Nor does it end an absence that a cut began: the clock goes on.
		at := time.Now().Add(-time.Second).UnixNano()
		eng.awayAt.Store(at)
		short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		_ = looks[op](short)
		cancel()
		if eng.awayAt.Load() != at {
			t.Errorf("%s with no place ended the absence of the helper", op)
		}
		eng.awayAt.Store(0)
	}
}

// The first answer of the next helper ends the absence of the one before: a later short
// absence is "try later" again, not an outage.
func TestAnAnswerEndsTheAbsenceOfTheHelper(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	c, eng := newFolderHelper(t, root)
	again := c.die()
	if _, err := eng.ResolvePath(t.Context(), "d"); !errors.Is(err, errNoHelper) {
		t.Fatalf("no helper: %v", err)
	}
	again()
	if _, err := eng.ResolvePath(t.Context(), "d"); err != nil {
		t.Fatal(err)
	}
	if eng.awayAt.Load() != 0 {
		t.Error("the helper answered, and is still away")
	}
}

// Read handles whose release finds no place are released when places free, however long
// that takes: the helper keeps no file open for good. Those who closed them do not wait,
// and the releases wait in one line, not each in its own goroutine. A helper that goes
// away ends the releases of its handles, and the line serves the next one.
func TestReadHandlesAreReleasedWhenPlacesFree(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	c, eng := newFolderHelper(t, root)
	a, err := eng.Lookup(t.Context(), NodeRef{Ino: 1}, "f")
	if err != nil {
		t.Fatal(err)
	}
	var full atomic.Bool
	f := func(op string) error {
		if op == "release" && full.Load() && !c.dead.Load() {
			return enginehost.ErrNoPlace
		}
		return nil
	}
	c.onCall.Store(&f)
	closeAll := func(n int) {
		t.Helper()
		var hs []ReadHandle
		for range n {
			r, _, err := eng.OpenRead(t.Context(), NodeRef{Ino: a.Ino})
			if err != nil {
				t.Fatal(err)
			}
			hs = append(hs, r)
		}
		began, before := time.Now(), runtime.NumGoroutine()
		for _, r := range hs {
			if err := r.Close(); err != nil {
				t.Errorf("close with the lane full: %v", err)
			}
		}
		if took := time.Since(began); took > time.Second {
			t.Errorf("%d closes took %v", n, took)
		}
		if more := runtime.NumGoroutine() - before; more > 1+n/4 { // a worker of a line
			t.Errorf("%d closes with the lane full left %d more goroutines", n, more)
		}
	}
	full.Store(true)
	closeAll(100)
	for end, tried := time.Now().Add(5*time.Second), c.count("release"); c.count("release") < tried+20; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) { // many tries without a place
			t.Fatalf("%d tries of a release", c.count("release")-tried)
		}
	}
	full.Store(false)
	waitOpened(t, c, 0)
	full.Store(true)
	closeAll(10)
	again := c.die()
	full.Store(false)
	again()
	closeAll(3) // the next helper has f too; it never says "no place" (full is false)
	waitOpened(t, helperOfEngine(eng), 0)

	// A client whose lane stays full holds up the releases of no other. A closed engine
	// does not close its helper: its releases still go when places free. The worker of a
	// line ends when the line is empty, or its client is closed.
	stuckOn := func(c *folderHelper) {
		f := func(op string) error {
			if op == "release" && !c.dead.Load() {
				return enginehost.ErrNoPlace
			}
			return nil
		}
		c.onCall.Store(&f)
	}
	queued := func(eng *DirectEngine) {
		r, _, err := eng.OpenRead(t.Context(), NodeRef{Ino: a.Ino})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	workersEnd := func(base int) {
		for end := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > base; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%d goroutines more after the releases ended", runtime.NumGoroutine()-base)
			}
		}
	}
	c2, eng2 := newFolderHelper(t, root)
	stuckOn(c2)
	base := runtime.NumGoroutine()
	queued(eng2)
	cur := helperOfEngine(eng)
	var refused atomic.Int64
	busy := func(op string) error {
		if op == "release" && refused.Add(1) <= 3 {
			return enginehost.ErrNoPlace
		}
		return nil
	}
	cur.onCall.Store(&busy)
	closeAll(3) // each waits in a line, behind the one of the other client or not
	waitOpened(t, cur, 0)
	if err := eng2.Close(); err != nil {
		t.Fatal(err)
	}
	c2.onCall.Store(nil)
	waitOpened(t, c2, 0)
	workersEnd(base)
	c3, eng3 := newFolderHelper(t, root)
	stuckOn(c3)
	base = runtime.NumGoroutine()
	queued(eng3)
	c3.die() // its client is closed, and the lane never frees
	workersEnd(base)
}

func helperOfEngine(e *DirectEngine) *folderHelper { return e.src.(*dSource).Client().(*folderHelper) }

func waitOpened(t *testing.T, c *folderHelper, want int) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); c.opened() != want; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the helper has %d files open after %d releases", c.opened(), c.count("release"))
		}
	}
}

// opened counts the files that the helper has open.
func (c *folderHelper) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.files)
}
