package nfs

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// The macFUSE mount shows every file as this user's (juicefs patch 0049), so the
// guard of the farm's blobs asks Redis whose the existing one is.
func TestGuardOfDerivativesAsksForTheRealOwner(t *testing.T) {
	const rel = ".juicemount/derivatives/7/poster.jpg"
	me := uint32(os.Geteuid())
	for _, c := range []struct {
		name  string
		owner uint32
		err   error
		want  string // the blob afterwards
		state metadata.DrainState
	}{
		{"the farm's", me + 1, nil, "the farm's blob", metadata.DrainFailed},
		{"our own", me, nil, "our new blob", metadata.DrainDone},
		{"no answer", 0, errServerSilent, "the farm's blob", metadata.DrainReady},
	} {
		t.Run(c.name, func(t *testing.T) {
			jfs, spool, d, root, _ := startStaleVolume(t)
			dest := filepath.Join(root, rel)
			if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
				t.Fatal(err)
			}
			putListed(t, jfs, dest, rel, []byte("the farm's blob"))
			e := writeSpoolEntry(t, spool, rel, []byte("our new blob"))
			real := ownerInRedis
			t.Cleanup(func() { ownerInRedis = real })
			ownerInRedis = func(_ *Drainer, _ string, inode uint64) (uint32, error) {
				if fi, err := os.Stat(dest); err != nil || statInode(fi) != inode {
					t.Errorf("asked for the inode %d, %v", inode, err)
				}
				return c.owner, c.err
			}
			drainOnce(t, d)
			if got, err := os.ReadFile(dest); err != nil || string(got) != c.want {
				t.Errorf("the blob is %q, %v", got, err)
			}
			if row, err := spool.Meta().Get(e.ID()); err != nil || row.DrainState != c.state {
				t.Errorf("the save is %s (%s), want %s", row.DrainState, row.LastError, c.state)
			}
		})
	}
}

// A save that is refused for the rights does not wait for a day with the words
// "will retry": it goes to the list of failed saves, also when it began to change
// the server's copy, and this Mac keeps it.
func TestRefusalForTheRightsIsShown(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write everywhere")
	}
	setDrainPauseForTest(t, nil)
	jfs, spool, d, root, _ := startStaleVolume(t)
	const name = "theirs/clip.mov"
	dest := filepath.Join(root, name)
	if err := os.Mkdir(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	putListed(t, jfs, dest, name, []byte("the version before"))
	simulateNFSCreateThenWrite(t, jfs, name+".tmp", []byte("our save"), 1<<20)
	if err := jfs.Rename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	if err := os.Chmod(filepath.Dir(dest), 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Dir(dest), 0o755) })
	for range d.maxAttempts + 1 {
		drainAllForTest(t, d)
	}
	rows, err := spool.Meta().ListAll()
	if err != nil {
		t.Fatal(err)
	}
	var failed *metadata.SpoolRow
	for _, r := range rows {
		if r.DrainState == metadata.DrainFailed {
			failed = r
		} else if r.DrainState != metadata.DrainDone {
			t.Errorf("%s still waits: %s, %q", r.NFSPath, r.DrainState, r.LastError)
		}
	}
	if failed == nil || !strings.HasPrefix(failed.LastError, refusedForRights) {
		t.Fatalf("no failed save that names the reason: %+v", failed)
	}
	if kept, err := os.ReadFile(failed.SpoolFile); err != nil || string(kept) != "our save" {
		t.Fatalf("this Mac kept %q, %v", kept, err)
	}
	// Retry after somebody opened the folder.
	if err := os.Chmod(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	if n, err := spool.RetryFailed(); err != nil || n != 1 {
		t.Fatalf("Retry took %d, %v", n, err)
	}
	drainAllForTest(t, d)
	wantFiles(t, dest, []byte("our save"))
}

// This Mac learned too late that a teammate made the file read-only, and took a
// save into it. The teammate's file stays, and the save goes beside it. Our own
// read-only file gets the save, and a teammate's sidecar too.
func TestLateSaveIntoAReadOnlyFile(t *testing.T) {
	me := uint32(os.Geteuid())
	for _, c := range []struct {
		name   string
		owner  uint32
		beside bool
	}{
		{"clip.mov", me + 1, true},
		{"clip.mov", me, false},
		{"._clip.mov", me + 1, false},
	} {
		t.Run(fmt.Sprintf("%s of %d", c.name, c.owner-me), func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip("root may write into a read-only file")
			}
			jfs, spool, d, root, _ := startStaleVolume(t)
			real := ownerInRedis
			t.Cleanup(func() { ownerInRedis = real })
			ownerInRedis = func(*Drainer, string, uint64) (uint32, error) { return c.owner, nil }
			dest := filepath.Join(root, c.name)
			putListed(t, jfs, dest, c.name, []byte("read-only"))
			if err := os.Chmod(dest, 0o444); err != nil {
				t.Fatal(err)
			}
			if err := jfs.handler.store.UpdateMode(c.name, 0o444); err != nil {
				t.Fatal(err)
			}
			writeSpoolEntry(t, spool, c.name, []byte("a late save"))
			drainAllForTest(t, d)
			if c.beside {
				wantFiles(t, dest, []byte("read-only"), []byte("a late save"))
			} else {
				wantFiles(t, dest, []byte("a late save"))
			}
			if fi, err := os.Stat(dest); err != nil || fi.Mode().Perm() != 0o444 {
				t.Errorf("the rights are %v, %v", fi.Mode(), err)
			}
		})
	}
}

// The rights 0700 of root kept programs out of the version history. This Mac's
// server does it now.
func TestProgramsStayOutOfTheHistory(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	const version = ".juicemount/history/7/clip.mov/1-2"
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(version)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, version), []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".juicemount/history", "/.juicemount/history/7", version} {
		for what, do := range map[string]func() error{
			"look":   func() error { _, err := jfs.Lstat(name); return err },
			"stat":   func() error { _, err := jfs.Stat(name); return err },
			"list":   func() error { _, err := jfs.ReadDir(name); return err },
			"open":   func() error { _, err := jfs.Open(name); return err },
			"write":  func() error { _, err := jfs.OpenFile(name, os.O_RDWR, 0o644); return err },
			"create": func() error { _, err := jfs.Create(name + "/new"); return err },
			"mkdir":  func() error { return jfs.MkdirAll(name+"/new", 0o755) },
			"delete": func() error { return jfs.Remove(name) },
			"move":   func() error { return jfs.Rename(name, "mine") },
			"cover":  func() error { return jfs.Rename("mine", name) },
			"mode":   func() error { return jfs.handler.Change(jfs).Chmod(name, 0o777) },
		} {
			if err := do(); !os.IsPermission(err) {
				t.Errorf("%s %s: %v", what, name, err)
			}
		}
	}
	if got, err := os.ReadFile(filepath.Join(root, version)); err != nil || string(got) != "kept" {
		t.Errorf("the version is %q, %v", got, err)
	}
	for _, name := range []string{".juicemount", ".juicemount/history-notes", "a/.juicemount/history"} {
		if err := closedToPrograms(name); err != nil {
			t.Errorf("%s is closed: %v", name, err)
		}
	}
}

// The rights that a teammate gave a file are here soon after a program asks what
// it may do with the file: the next open for writing is refused.
func TestAccessLearnsTheRights(t *testing.T) {
	jfs, _, _, root, _ := startStaleVolume(t)
	dest := filepath.Join(root, "clip.mov")
	putListed(t, jfs, dest, "clip.mov", []byte("theirs"))
	if err := os.Chmod(dest, 0o444); err != nil {
		t.Fatal(err)
	}
	jfs.AccessAsked("/clip.mov")
	for end := time.Now().Add(5 * time.Second); jfs.handler.store.LookupByPath("clip.mov").Mode != 0o444; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the file still has %v", jfs.handler.store.LookupByPath("clip.mov").Mode)
		}
	}
}

// A save that has begun to write into a file goes on with it when a teammate makes
// the file read-only meanwhile. A copy beside it would leave half a file there.
func TestFileInHandIsNotJudgedAgain(t *testing.T) {
	skipRoot(t)
	original, mine := patternedPayload(64<<10, 1), patternedPayload(96<<10, 2)
	jfs, spool, d, root, _ := startStaleVolume(t)
	real := ownerInRedis
	t.Cleanup(func() { ownerInRedis = real })
	ownerInRedis = func(*Drainer, string, uint64) (uint32, error) { return uint32(os.Geteuid()) + 1, nil }
	dest := filepath.Join(root, "clip.mov")
	putListed(t, jfs, dest, "clip.mov", original)
	var st unix.Stat_t
	if err := unix.Lstat(dest, &st); err != nil {
		t.Fatal(err)
	}
	e := writeSpoolEntry(t, spool, "clip.mov", mine)
	if ok, err := spool.Meta().MarkDraining(e.ID()); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := spool.Meta().ClaimDrainBaseOver(e.ID(), uint64(st.Ino), st.Mtim.Nano(), st.Ctim.Nano(), st.Size); err != nil { //nolint:unconvert // int types differ on Darwin
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, mine[:40<<10], 0o644); err != nil { // the upload was cut here
		t.Fatal(err)
	}
	if err := os.Chmod(dest, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.UpdateMode("clip.mov", 0o444); err != nil {
		t.Fatal(err)
	}
	if err := spool.Meta().DeferReady(e.ID(), time.Time{}); err != nil {
		t.Fatal(err)
	}
	drainAllForTest(t, d)
	wantFiles(t, dest, mine)
	if got := rightsOf(t, dest); got != 0o444 {
		t.Errorf("the rights are %v", got)
	}
}

// The engine without a mount tells the real owner itself. Redis is not asked.
func TestDirectEngineTellsTheOwner(t *testing.T) {
	f := newPubDirectFixture(t, noFUSERoot)
	f.h.redisClient.Store(&metadata.RedisClient{})
	real := ownerInRedis
	t.Cleanup(func() { f.h.redisClient.Store(nil); ownerInRedis = real })
	ownerInRedis = func(*Drainer, string, uint64) (uint32, error) {
		t.Error("Redis was asked for the owner")
		return 0, errServerSilent
	}
	me := uint32(os.Geteuid())
	for name, owner := range map[string]uint32{"mine.mov": me, "theirs.mov": me + 1} {
		f.cl.mu.Lock()
		f.cl.add(60, name, wire.Attr{Type: 1, Mode: 0o444, Uid: owner, Nlink: 1, Size: 1})
		f.cl.mu.Unlock()
		if theirs, err := f.drainer.madeBySomebodyElse(f.drainer.nsRoute(), "w/"+name); err != nil || theirs != (owner != me) {
			t.Errorf("%s made by somebody else: %v, %v", name, theirs, err)
		}
	}
}

// Without a link, and for a file that only this Mac has, there is nothing to ask.
// The question comes the next time.
func TestNoQuestionForRightsWhileOffline(t *testing.T) {
	jfs, _, _, root, _ := startStaleVolume(t)
	dest := filepath.Join(root, "clip.mov")
	putListed(t, jfs, dest, "clip.mov", []byte("theirs"))
	if err := os.Chmod(dest, 0o444); err != nil {
		t.Fatal(err)
	}
	store := jfs.handler.store
	learns := func(within time.Duration) bool {
		jfs.AccessAsked("/clip.mov")
		for end := time.Now().Add(within); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if store.LookupByPath("clip.mov").Mode == 0o444 {
				return true
			}
		}
		return false
	}
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	if learns(200 * time.Millisecond) {
		t.Error("the volume was asked while offline")
	}
	pin.SetOffline(false)
	here := *store.LookupByPath("clip.mov")
	here.LocalOnly, here.Version = true, metadata.MirrorToken{}
	if err := store.Insert(&here); err != nil {
		t.Fatal(err)
	}
	if learns(200 * time.Millisecond) {
		t.Error("the volume was asked for a file that only this Mac has")
	}
	if err := store.ClearLocalOnly("clip.mov"); err != nil {
		t.Fatal(err)
	}
	if !learns(5 * time.Second) {
		t.Error("the question did not come the next time")
	}
}
