package nfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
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
	looks := map[string]func() error{
		"lookup":   func() error { _, err := eng.Lookup(ctx, NodeRef{Ino: 1}, "d"); return err },
		"readdir":  func() error { _, err := eng.ReadDir(ctx, NodeRef{Ino: 1}, true, 0, 100, 0, ""); return err },
		"resolve":  func() error { _, err := eng.ResolvePath(ctx, "d"); return err },
		"readlink": func() error { _, err := eng.Readlink(ctx, NodeRef{Ino: link.Ino}); return err },
	}
	for op, look := range looks {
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
	}
}

// A read handle whose release finds no place is released when one frees: the helper
// keeps no file open for good, and the one who closed it does not wait.
func TestAReadHandleIsReleasedWhenAPlaceFrees(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	c, eng := newFolderHelper(t, root)
	a, err := eng.Lookup(t.Context(), NodeRef{Ino: 1}, "f")
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := eng.OpenRead(t.Context(), NodeRef{Ino: a.Ino})
	if err != nil {
		t.Fatal(err)
	}
	var busy atomic.Int64
	f := func(op string) error {
		if op == "release" && busy.Add(1) <= 3 {
			return enginehost.ErrNoPlace
		}
		return nil
	}
	c.onCall.Store(&f)
	if err := r.Close(); err != nil {
		t.Errorf("close with the lane full: %v", err)
	}
	for end := time.Now().Add(5 * time.Second); c.opened() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the helper still has %d files open after %d releases", c.opened(), c.count("release"))
		}
	}
}

// opened counts the files that the helper has open.
func (c *folderHelper) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.files)
}
