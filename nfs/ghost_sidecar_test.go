package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A GHOST: a "._" row of the mirror whose file is not on the volume. macOS
// reads the tags of shot.png from "._shot.png"; when that name is listed and
// its READ says "not found", every save of shot.png fails.

// sees says how the server answers for name: LOOKUP, a listing, GETATTR and
// READ through the handle fh that the client has from before.
func (c *saveClient) sees(t *testing.T, name string, fh []byte) (lookup, listed, getattr, read string) {
	t.Helper()
	said := func(err error) string {
		if err == nil {
			return "there"
		}
		return "error: " + err.Error()
	}
	lookup = said(again(func() error { _, _, err := c.v.Lookup(name); return err }))
	if strings.Contains(lookup, os.ErrNotExist.Error()) {
		lookup = "gone"
	}
	var entries []*nfsc.EntryPlus
	if err := again(func() (err error) { entries, err = c.v.ReadDirPlus(path.Dir(name)); return err }); err != nil {
		t.Errorf("list: %v", err)
	}
	listed = "gone"
	for _, e := range entries {
		if e.FileName == path.Base(name) {
			listed = "there"
		}
	}
	getattr = said(again(func() error { _, err := c.v.GetAttr(fh); return err }))
	_, err := c.readAt(fh, 0, 4096)
	read = said(err)
	return lookup, listed, getattr, read
}

// sidecarOnVolume delivers name and its "._" file to the volume and the mirror,
// as another client does, and returns the handle of the "._" file.
func (p *peerApp) sidecarOnVolume(t *testing.T, c *saveClient, name string) (side string, fh []byte) {
	t.Helper()
	side = path.Join(path.Dir(name), "._"+path.Base(name))
	for _, n := range []string{name, side} {
		if err := os.WriteFile(p.volume(n), []byte("body of "+n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	p.redis.changed("d", path.Dir(name))
	if !pollUntil(t, 20*time.Second, func() bool { return p.store.LookupByPath(side[1:]) != nil }) {
		t.Fatalf("setup: %s is not listed", side)
	}
	p.srv.Handler().ghostFolders.first(path.Dir(side[1:])) // the tests choose what heals
	return side, c.handleOf(t, side)
}

func (c *saveClient) dateOf(t *testing.T, name string) time.Time {
	t.Helper()
	var attr *nfsc.Fattr
	if err := again(func() (err error) { attr, err = c.v.Getattr(name); return err }); err != nil {
		t.Fatal(err)
	}
	return time.Unix(int64(attr.Mtime.Seconds), int64(attr.Mtime.Nseconds))
}

// lose deletes name on the volume. The folder that stands for the volume uses an
// inode number again, and JuiceFS never does: a link outside keeps it taken.
func (p *peerApp) lose(t *testing.T, name string) {
	t.Helper()
	if err := os.Rename(p.volume(name), filepath.Join(t.TempDir(), "kept")); err != nil {
		t.Fatal(err)
	}
}

// refresh makes the feed read folder dir again and waits for the result: the new
// rows, and then that the "._" rows went that may go.
func (p *peerApp) refresh(t *testing.T, dir string) {
	t.Helper()
	mark := path.Join(dir, fmt.Sprintf("mark%d", time.Now().UnixNano()))
	if err := os.WriteFile(p.volume(mark), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p.redis.changed("d", dir)
	if !pollUntil(t, 20*time.Second, func() bool { return p.store.LookupByPath(mark[1:]) != nil }) {
		t.Fatal("the folder was not read again")
	}
	pollUntil(t, 20*time.Second, func() bool {
		kids, err := p.store.ListChildren(path.Join(".", dir[1:]))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range kids {
			if _, err := os.Lstat(p.volume(e.Path)); os.IsNotExist(err) && metadata.AppleDouble(e.Path) && !p.spool.KeepsName(e.Path) {
				return false
			}
		}
		return true
	})
}

// The server lost the "._" file. One folder refresh, one full scan or one read
// takes its row away, and an old handle is STALE: macOS then looks the name up
// again and goes on without tags.
func TestGhostSidecarGoes(t *testing.T) {
	lose := map[string]func(t *testing.T, p *peerApp, side string){
		"without an event": func(*testing.T, *peerApp, string) {},
		"a teammate's delete": func(_ *testing.T, p *peerApp, side string) {
			p.redis.changed("d", path.Dir(side))
		},
		"while this Mac was off": nil,
	}
	heal := map[string]func(t *testing.T, p *peerApp, c *saveClient, side string, fh []byte){
		"folder refresh": func(t *testing.T, p *peerApp, _ *saveClient, side string, _ []byte) {
			p.refresh(t, path.Dir(side))
		},
		"full scan": func(t *testing.T, p *peerApp, _ *saveClient, _ string, _ []byte) {
			if err := p.rc.SyncOnce(); err != nil {
				t.Fatal(err)
			}
		},
		"one read": func(_ *testing.T, _ *peerApp, c *saveClient, _ string, fh []byte) {
			if _, err := c.readAt(fh, 0, 4096); err == nil {
				c.t.Error("the read of a file that is gone gave data")
			}
		},
	}
	for how, lost := range lose {
		for by, healed := range heal {
			t.Run(how+"/"+by, func(t *testing.T) {
				forceLinkClass(t, netprofile.ClassMetered) // no look at the volume by a stat
				dir := t.TempDir()
				p := startPeerAppIn(t, dir)
				defer func() { p.stop() }()
				c := p.dial()
				side, fh := p.sidecarOnVolume(t, c, "/shot.png")
				// Before the event: a look at a folder that Redis reported a
				// change of has it read, and that read is one of the cures.
				before := c.dateOf(t, "/")
				if lost == nil {
					p.stop()
				}
				p.lose(t, side)
				if lost != nil {
					lost(t, p, side)
				} else {
					p = startPeerAppIn(t, dir)
					p.srv.Handler().ghostFolders.first(".")
					c = p.dial()
					if p.store.LookupByPath(side[1:]) != nil {
						fh = c.handleOf(t, side)
					}
				}
				if p.store.LookupByPath(side[1:]) == nil && how == "without an event" { // no READ here: it heals
					t.Fatal("setup: the ghost went by itself")
				}
				healed(t, p, c, side, fh)
				a, b, d, e := c.sees(t, side, fh)
				t.Logf("healed: LOOKUP %s, listing %s, GETATTR %s, READ %s", a, b, d, e)
				if a != "gone" || b != "gone" || d == "there" || e == "there" {
					t.Error("the ghost is still there")
				}
				if by != "folder refresh" && lost != nil && !c.dateOf(t, "/").After(before) {
					t.Error("the folder has its old date: macOS keeps the name in its cache")
				}
				if got, err := c.readAt(c.handleOf(t, "/shot.png"), 0, 4096); err != nil || !bytes.Equal(got, []byte("body of /shot.png")) {
					t.Errorf("the main file: %q, %v", got, err)
				}
			})
		}
	}
}

// This Mac saved both files, and the server lost the "._" file before a listing
// showed it: macOS did that at the rename of the main file. The row is still
// marked local only.
func TestGhostOfAnOwnUploadGoes(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	for _, by := range []string{"folder refresh", "full scan", "one read"} {
		t.Run(by, func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()
			for _, n := range []string{"/doc.txt", "/._doc.txt"} {
				if err := c.save(n, []byte("body of "+n)); err != nil {
					t.Fatal(err)
				}
			}
			p.uploaded("/doc.txt", "/._doc.txt")
			if !pollUntil(t, 20*time.Second, func() bool { return !p.spool.KeepsName("._doc.txt") }) {
				t.Fatal("setup: the upload did not end")
			}
			fh := c.handleOf(t, "/._doc.txt")
			if row := p.store.LookupByPath("._doc.txt"); row == nil || !row.LocalOnly {
				t.Fatalf("setup: the row is not local only: %+v", row)
			}
			p.lose(t, "/._doc.txt")
			switch by {
			case "folder refresh":
				p.refresh(t, "/")
			case "full scan":
				if err := p.rc.SyncOnce(); err != nil {
					t.Fatal(err)
				}
			case "one read":
				_, _ = c.readAt(fh, 0, 4096)
			}
			if a, b, d, e := c.sees(t, "/._doc.txt", fh); a != "gone" || b != "gone" || d == "there" || e == "there" {
				t.Errorf("LOOKUP %s, listing %s, GETATTR %s, READ %s", a, b, d, e)
			}
			// The next tag makes the file again.
			if err := c.save("/._doc.txt", []byte("new tags")); err != nil {
				t.Fatal(err)
			}
			p.uploaded("/._doc.txt")
			c.look("after the next tag", "/._doc.txt", []byte("new tags"), true)
		})
	}
}

// A "._" file whose upload has not ended is on no server yet. Its row stays
// through everything that drops a ghost, and its handle works.
func TestSidecarOfAWaitingSaveStays(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	if err := os.Mkdir(p.volume("/d"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.refresh(t, "/")
	want := []byte("tags that wait")
	p.drainer.Stop(10 * time.Second) // nothing uploads from here on
	fh := c.create(t, "/d/._a.mov", want)
	for range 3 {
		p.refresh(t, "/d")
		if err := p.rc.SyncOnce(); err != nil {
			t.Fatal(err)
		}
		if p.srv.Handler().dropGhostSidecar("d/._a.mov") {
			t.Fatal("dropped")
		}
	}
	if got, err := c.readAt(fh, 0, 4096); err != nil || !bytes.Equal(got, want) {
		t.Errorf("READ through the first handle: %q, %v", got, err)
	}
	c.look("while it waits", "/d/._a.mov", want, true)
}

// Without the server's own word a row stays: Redis does not answer, or answers
// with an error, or was away a moment ago.
func TestGhostSidecarStaysWhileTheServerIsAway(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	side, fh := p.sidecarOnVolume(t, c, "/shot.png")
	p.lose(t, side)
	h := p.srv.Handler()
	stays := func(when string) {
		t.Helper()
		start := time.Now()
		_, _ = c.readAt(fh, 0, 4096)
		if p.store.LookupByPath(side[1:]) == nil {
			t.Fatalf("%s: the row was dropped", when)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("%s: the READ took %v", when, took)
		}
	}

	p.redis.mu.Lock()
	p.redis.late = func(cmd, _ string) {
		if cmd == "GET" || cmd == "HMGET" {
			time.Sleep(fuseStatTimeout() + 300*time.Millisecond)
		}
	}
	p.redis.mu.Unlock()
	stays("slow Redis")
	p.redis.mu.Lock()
	p.redis.late = nil
	p.redis.mu.Unlock()

	metadata.SetClassSignals(nil, func() bool { return false })
	stays("server not reachable")
	metadata.SetClassSignals(nil, nil)

	h.SetRedisClient(nil)
	stays("no Redis")
	h.SetRedisClient(p.rc)
	if _, _ = c.readAt(fh, 0, 4096); p.store.LookupByPath(side[1:]) != nil {
		t.Error("the row stayed after the server was back")
	}
}

// The row changed after it was looked at, or the file is there after all.
func TestGhostSidecarStaysWhenTheFileIsThere(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	h := p.srv.Handler()
	side, _ := p.sidecarOnVolume(t, c, "/shot.png")
	if h.dropGhostSidecar(side) || p.store.LookupByPath(side[1:]) == nil {
		t.Fatal("the row of a file that is there was dropped")
	}

	// Another client saves the tags again while Redis is being asked.
	p.lose(t, side)
	p.redis.mu.Lock()
	p.redis.late = func(cmd, _ string) {
		if cmd == "HMGET" {
			fi, err := os.Stat(p.volume("/shot.png"))
			if err != nil {
				t.Error(err)
				return
			}
			if err := p.store.Insert(entryOf(side[1:], fi)); err != nil {
				t.Error(err)
			}
		}
	}
	p.redis.mu.Unlock()
	if h.dropGhostSidecar(side) || p.store.LookupByPath(side[1:]) == nil {
		t.Error("a newer row was dropped")
	}
}

// With the SSD cache on, a READ opens the file only when its bytes are not
// there. That open meets the ghost too.
func TestLazyReadMeetsAGhostSidecar(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	h := p.srv.Handler()
	side, _ := p.sidecarOnVolume(t, p.dial(), "/shot.png")
	row := p.store.LookupByPath(side[1:])
	p.lose(t, side)
	f := &cachedFile{name: row.Path, handler: h, reads: h.reads, inode: row.Inode, fileSize: row.Size, fusePath: p.volume(side),
		cachedInfo: &snapshotFileInfo{name: row.Name, size: row.Size, inode: row.Inode}}
	defer f.Close()
	if _, err := readFile(f, 64); !os.IsNotExist(err) && !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read = %v, want not found: macOS then goes on without tags", err)
	}
	if p.store.LookupByPath(side[1:]) != nil {
		t.Error("the ghost is still listed")
	}
}

// The same over the engine that reads no mount: its own "not found" and the
// word of Redis. An engine that fails says nothing.
func TestGhostSidecarOnTheDirectEngine(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	f := newMetaPathFixture(t)
	redis := startVolumeRedis(t, t.TempDir()) // an empty volume
	rc, err := metadata.NewRedisClient("redis://"+redis.ln.Addr().String()+"/1", f.h.store)
	if err != nil {
		t.Fatal(err)
	}
	f.h.SetRedisClient(rc)
	if err := f.h.store.Insert(metadata.MakeEntry("._ghost", false, 18, time.Now(), 777)); err != nil {
		t.Fatal(err)
	}
	read := func() error {
		file, err := f.jfs.Open("._ghost")
		if err != nil {
			return err
		}
		defer file.Close()
		_, err = readFile(file, 18)
		return err
	}
	f.cl.mu.Lock()
	f.cl.openErr = syscall.EIO
	f.cl.mu.Unlock()
	if err := read(); err == nil || os.IsNotExist(err) {
		t.Errorf("engine error: read = %v", err)
	}
	if f.h.store.LookupByPath("._ghost") == nil {
		t.Fatal("an engine error dropped the row")
	}
	f.cl.mu.Lock()
	f.cl.openErr = syscall.ENOENT
	f.cl.mu.Unlock()
	if err := read(); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read = %v, want not found", err)
	}
	if f.h.store.LookupByPath("._ghost") != nil {
		t.Error("the ghost is still listed")
	}
}

// The read-ahead over that engine finds a ghost too.
func TestReadAheadOverTheDirectEngineDropsAGhost(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	f := newMetaPathFixture(t)
	redis := startVolumeRedis(t, t.TempDir()) // an empty volume
	rc, err := metadata.NewRedisClient("redis://"+redis.ln.Addr().String()+"/1", f.h.store)
	if err != nil {
		t.Fatal(err)
	}
	f.h.SetRedisClient(rc)
	if err := f.h.store.Insert(metadata.MakeEntry("._ghost", false, 18, time.Now(), 777)); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		err  error
		gone bool
	}{{syscall.EIO, false}, {syscall.ENOENT, true}} {
		f.cl.mu.Lock()
		f.cl.openErr = step.err
		f.cl.mu.Unlock()
		if f.h.warmSidecar("._ghost", "") {
			t.Error("a body was read")
		}
		if gone := f.h.store.LookupByPath("._ghost") == nil; gone != step.gone {
			t.Errorf("the engine says %v: the row went = %v, want %v", step.err, gone, step.gone)
		}
	}
}

// A read judges files only, and never a row whose version nobody knows.
func TestAReadJudgesNoFolder(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	h := p.srv.Handler()
	if err := p.store.Insert(metadata.MakeEntry("._folder", true, 0, time.Now(), 777)); err != nil {
		t.Fatal(err)
	}
	p.store.InsertToCache(metadata.MakeEntry("._noversion", false, 18, time.Now(), 778))
	for _, name := range []string{"._folder", "._noversion"} {
		if h.dropGhostSidecar(name) || p.store.LookupByPath(name) == nil {
			t.Errorf("%s was judged as a \"._\" file", name)
		}
	}
}

// askedFor counts the commands that come to Redis with key.
func (m *volumeRedis) askedFor(cmd, key string) *atomic.Int32 {
	n := new(atomic.Int32)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.late = func(c, k string) {
		if c == cmd && (key == "" || k == key+" ") {
			n.Add(1)
		}
	}
	return n
}

// The full SCAN cannot look at the mount: the direct engine has none, and a
// tunnel looks at a few names. It has the folder read again, and one SCAN is
// enough. Without ghosts it asks for nothing.
func TestAScanWithoutAMountHealsAGhost(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	if err := os.Mkdir(p.volume("/d"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.refresh(t, "/")
	side, _ := p.sidecarOnVolume(t, c, "/d/shot.png")
	p.rc.SetPathConfig(p.volume("/"), "") // as internal/serve/runtime.go for the direct engine
	time.Sleep(300 * time.Millisecond)    // what the setup asked for is over
	reads := p.redis.askedFor("HGETALL", "")
	if err := p.rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if n := reads.Load(); n != 0 {
		t.Errorf("a SCAN without a ghost read %d folders", n)
	}
	p.lose(t, side)
	if err := p.rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	if !pollUntil(t, 20*time.Second, func() bool { return p.store.LookupByPath(side[1:]) == nil }) {
		t.Error("the ghost is still listed after a full SCAN")
	}
	if n := reads.Load(); n != 1 {
		t.Errorf("%d folders were read for one ghost, want 1", n)
	}
}

// The first LOOKUP of a "._" file in a folder has the folder read again, beside
// the LOOKUP. The ghost is gone before macOS reads the tags: the first save
// after an update works.
func TestFirstLookupHealsTheFolder(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	side, _ := p.sidecarOnVolume(t, c, "/shot.png")
	other, _ := p.sidecarOnVolume(t, c, "/other.png")
	p.lose(t, side)
	h := p.srv.Handler()
	reads := p.redis.askedFor("HGETALL", "d1")
	h.ghostFolders.forget(".") // as after a start of the app
	c.handleOf(t, "/shot.png") // no "._" name: nothing is asked
	// In the minute after a trouble with Redis a folder read drops nothing: the
	// next LOOKUP asks.
	metadata.SetClassSignals(nil, func() bool { return false })
	defer metadata.SetClassSignals(nil, nil)
	c.handleOf(t, other)
	metadata.SetClassSignals(nil, nil)
	time.Sleep(300 * time.Millisecond)
	if n := reads.Load(); n != 0 {
		t.Errorf("the folder was read %d times before a LOOKUP that needs it", n)
	}

	// The answer of Redis hangs, and the LOOKUP does not.
	release := make(chan struct{})
	p.redis.mu.Lock()
	count := p.redis.late
	p.redis.late = func(cmd, key string) {
		count(cmd, key)
		if cmd == "HGETALL" {
			<-release
		}
	}
	p.redis.mu.Unlock()
	start := time.Now()
	c.handleOf(t, other)
	took := time.Since(start)
	if !pollUntil(t, 20*time.Second, func() bool { return reads.Load() == 1 }) {
		t.Fatal("the folder was not read again")
	}
	if p.store.LookupByPath(side[1:]) == nil {
		t.Error("setup: the ghost went before the answer")
	}
	close(release)
	if took > time.Second {
		t.Errorf("the LOOKUP took %v", took)
	}
	if !pollUntil(t, 20*time.Second, func() bool { return p.store.LookupByPath(side[1:]) == nil }) {
		t.Error("the ghost is still listed")
	}
	if p.store.LookupByPath(other[1:]) == nil {
		t.Error("the row of a file that is there went")
	}
	for range 5 {
		c.handleOf(t, other)
	}
	time.Sleep(time.Second)
	if n := reads.Load(); n != 1 {
		t.Errorf("the folder was read %d times, want once", n)
	}
}

// A walk over many folders asks for some of them, and for the others later.
func TestAWalkReadsSomeFolders(t *testing.T) {
	var l lookedForGhosts
	walk := func() (n int) {
		for i := range 5 * ghostLooks {
			if l.first(fmt.Sprintf("d%d", i)) {
				n++
			}
		}
		return n
	}
	if n := walk(); n != ghostLooks {
		t.Errorf("%d folders at once, want %d", n, ghostLooks)
	}
	l.since = l.since.Add(-2 * ghostLooksTime)
	if n := walk(); n != ghostLooks || len(l.folders) != 2*ghostLooks {
		t.Errorf("later %d folders, %d in all", n, len(l.folders))
	}
}

// The upload of a "._" file failed for good: the folder on the server refuses it.
// The save has the only copy of the tags, and its row stays.
func TestSidecarOfAFailedUploadStays(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only folder")
	}
	forceLinkClass(t, netprofile.ClassMetered)
	t.Setenv("JM_DRAIN_MAX_ATTEMPTS", "2")
	p := startPeerApp(t)
	defer func() { _ = os.Chmod(p.volume("/d"), 0o755); p.stop() }()
	c := p.dial()
	if err := os.Mkdir(p.volume("/d"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.refresh(t, "/")
	if err := os.Chmod(p.volume("/d"), 0o555); err != nil {
		t.Fatal(err)
	}
	c.create(t, "/d/._a.mov", []byte("tags whose upload fails"))
	if !pollUntil(t, 25*time.Second, func() bool { return !p.spool.HasPending("d/._a.mov") }) || !p.spool.KeepsName("d/._a.mov") {
		t.Fatal("setup: the upload did not fail for good")
	}
	if err := os.Chmod(p.volume("/d"), 0o755); err != nil { // refresh makes a file there
		t.Fatal(err)
	}
	p.refresh(t, "/d")
	if err := p.rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	if p.srv.Handler().dropGhostSidecar("d/._a.mov") || p.store.LookupByPath("d/._a.mov") == nil {
		t.Error("the row of a save that could not upload went")
	}
}

// Finder opens a folder: the bodies of its "._" files are read ahead, and that
// finds the ghosts before anyone saves.
func TestReadAheadOfSidecarsDropsGhosts(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered) // the listing itself starts no read-ahead
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	ghost, _ := p.sidecarOnVolume(t, c, "/shot.png")
	there, _ := p.sidecarOnVolume(t, c, "/other.png")
	p.lose(t, ghost)
	p.srv.Handler().sidecarWarmDir(".")
	if p.store.LookupByPath(ghost[1:]) != nil {
		t.Error("the ghost is still listed")
	}
	if p.store.LookupByPath(there[1:]) == nil {
		t.Error("the row of a file that is there was dropped")
	}
}

// macOS holds the handle of a "._" file that the server lost, and writes a new
// tag through it. That write must not be answered "done" and then be nowhere.
func TestWriteToALostSidecarIsNotSwallowed(t *testing.T) {
	forceLinkClass(t, netprofile.ClassMetered)
	for _, how := range []string{"refresh", "event"} {
		t.Run(how, func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()
			side, fh := p.sidecarOnVolume(t, c, "/shot.png")
			row := p.store.LookupByPath(side[1:])
			p.lose(t, side)
			if how == "refresh" {
				p.refresh(t, "/")
			} else {
				p.redis.teammate(metadata.MetadataEvent{Op: "delete", Path: row.Path, Inode: row.Inode, Origin: "another client"})
			}
			if !pollUntil(t, 20*time.Second, func() bool { return p.store.LookupByPath(side[1:]) == nil }) {
				t.Fatal("setup: the row did not go")
			}
			if status, err := c.writeAt(fh, 0, []byte("new tags")); err != nil || status != nfs3Stale {
				t.Errorf("WRITE: status %d, %v, want STALE", status, err)
			}
		})
	}
}

// One refresh of a folder drops all its ghosts and no other row, and a folder
// without ghosts costs what it did.
func TestAFolderOfGhostsGoesInOneRefresh(t *testing.T) {
	n := 200
	if v := os.Getenv("JM_GHOSTS"); v != "" { // "1000": the numbers of the pull request
		if _, err := fmt.Sscan(v, &n); err != nil {
			t.Fatal(err)
		}
	}
	forceLinkClass(t, netprofile.ClassMetered)
	p := startPeerApp(t)
	defer p.stop()
	kept := t.TempDir()
	if err := os.Mkdir(p.volume("/d"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		for _, name := range []string{"f%04d.mov", "._f%04d.mov"} {
			if err := os.WriteFile(p.volume("/d/"+fmt.Sprintf(name, i)), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	p.redis.changed("d", "/")
	left := func() (sidecars, files int) {
		kids, err := p.store.ListChildren("d")
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range kids {
			if metadata.AppleDouble(e.Name) {
				sidecars++
			} else {
				files++
			}
		}
		return sidecars, files
	}
	if !pollUntil(t, 60*time.Second, func() bool { s, f := left(); return s == n && f == n }) {
		t.Fatal("setup: the folder is not listed")
	}
	var mu sync.Mutex
	asked := map[string]int{}
	p.redis.mu.Lock()
	p.redis.late = func(cmd, _ string) { mu.Lock(); asked[cmd]++; mu.Unlock() }
	p.redis.mu.Unlock()
	p.refresh(t, "/d")
	mu.Lock()
	t.Logf("one refresh without ghosts asks Redis: %v", asked)
	if asked["HMGET"]+asked["GET"] != 0 {
		t.Errorf("a refresh without ghosts asked for single files: %v", asked)
	}
	mu.Unlock()
	for i := range n {
		if i%2 == 0 {
			name := fmt.Sprintf("._f%04d.mov", i)
			if err := os.Rename(p.volume("/d/"+name), filepath.Join(kept, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	start := time.Now()
	p.redis.changed("d", "/d")
	pollUntil(t, 60*time.Second, func() bool { s, _ := left(); return s <= n/2 })
	s, f := left()
	t.Logf("GHOSTS made=%d left=%d good_sidecars=%d of %d files=%d in %v", n/2, max(s-n/2, 0), min(s, n/2), n/2, f, time.Since(start).Round(time.Millisecond))
	if s != n/2 || f != n+1 { // with the mark of refresh
		t.Errorf("%d \"._\" rows and %d others, want %d and %d", s, f, n/2, n+1)
	}
}
