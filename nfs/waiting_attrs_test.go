package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

func fillFolder(t *testing.T, jfs *juiceFS, spool *SpoolStore, names ...string) {
	t.Helper()
	for _, name := range names {
		simulateNFSCreateThenWrite(t, jfs, name, []byte("bytes of "+name), 1<<20)
	}
	spool.sweepOnce(0)
}

func chmodNow(t *testing.T, jfs *juiceFS, name string, mode os.FileMode) {
	t.Helper()
	if err := jfs.handler.Change(jfs).Chmod(name, mode); err != nil {
		t.Fatalf("chmod %o %s: %v", mode, name, err)
	}
	if fi, err := jfs.Lstat(name); err != nil || fi.Mode().Perm() != mode {
		t.Fatalf("%s shows %v, %v after chmod %o", name, fi, err, mode)
	}
}

// closeNow is one round of settleAttrs, to its end.
func closeNow(t *testing.T, d *Drainer) bool {
	t.Helper()
	d.attrsNotBefore.Store(0)
	waits := d.settleAttrs(d.nsRoute())
	if !pollUntil(t, 10*time.Second, func() bool { return !d.settlingAttrs.Load() }) {
		t.Fatal("the round did not end")
	}
	return waits
}

func wantRights(t *testing.T, root, name string, want os.FileMode) {
	t.Helper()
	if got := rightsOf(t, filepath.Join(root, name)); got != want {
		t.Errorf("the server has %s with %o, want %o", name, got, want)
	}
}

func skipRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root may write into every folder")
	}
}

// A copy of a read-only folder closes the folder after the last file (cp -Rp, the
// Finder). The files are uploaded later, and all of them arrive.
func TestCopyOfAReadOnlyFolderArrives(t *testing.T) {
	skipRoot(t)
	for _, made := range []bool{false, true} { // whether the folders are on the volume before the chmod
		jfs, root, spool, d, fake := newSpooledMkdirFixture(t)
		reservedNumbers(t, jfs, root, fake)
		for _, dir := range []string{"w/card", "w/card/DCIM"} {
			if err := jfs.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if made {
			d.materializePendingDirs()
		}
		clips := []string{"w/card/DCIM/a.mov", "w/card/DCIM/b.mov", "w/card/note.txt"}
		fillFolder(t, jfs, spool, clips...)
		chmodNow(t, jfs, "w/card/DCIM", 0o555)
		chmodNow(t, jfs, "w/card", 0o555)
		if made {
			wantRights(t, root, "w/card", 0o755)
		}
		d.Start()
		if !pollUntil(t, 20*time.Second, func() bool { return len(jfs.handler.store.ListWaitingAttrs()) == 0 }) {
			t.Fatalf("still open: %+v", jfs.handler.store.ListWaitingAttrs())
		}
		d.Stop(10 * time.Second)
		for _, name := range clips {
			if got, err := os.ReadFile(filepath.Join(root, name)); err != nil || string(got) != "bytes of "+name {
				t.Errorf("made before %v: %s is %q, %v", made, name, got, err)
			}
		}
		for _, dir := range []string{"w/card/DCIM", "w/card"} {
			wantRights(t, root, dir, 0o555)
			if e := jfs.handler.store.LookupByPath(dir); e.Mode.Perm() != 0o555 {
				t.Errorf("this Mac shows %s with %v", dir, e.Mode)
			}
			_ = os.Chmod(filepath.Join(root, dir), 0o755) // the test's own clean-up
		}
	}
}

// openFolder is a folder w/d on the volume with one upload that waits, closed here.
func openFolder(t *testing.T) (*juiceFS, string, *SpoolStore, *Drainer) {
	t.Helper()
	skipRoot(t)
	jfs, root, spool, d, fake := newSpooledMkdirFixture(t)
	reservedNumbers(t, jfs, root, fake)
	if err := jfs.MkdirAll("w/d", 0o755); err != nil {
		t.Fatal(err)
	}
	d.materializePendingDirs()
	fillFolder(t, jfs, spool, "w/d/a.mov")
	chmodNow(t, jfs, "w/d", 0o555)
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(root, "w/d"), 0o755) })
	if !closeNow(t, d) {
		t.Fatal("nothing waits")
	}
	wantRights(t, root, "w/d", 0o755)
	return jfs, root, spool, d
}

// What happens to the folder before its uploads are over.
func TestFolderChangesWhileItsRightsWait(t *testing.T) {
	ended := func(t *testing.T, d *Drainer) {
		t.Helper()
		closeNow(t, d)
		if w := d.ns.store.ListWaitingAttrs(); len(w) != 0 {
			t.Errorf("still waits: %+v", w)
		}
	}
	t.Run("a second chmod closes it more", func(t *testing.T) {
		jfs, root, _, d := openFolder(t)
		chmodNow(t, jfs, "w/d", 0o500)
		wantRights(t, root, "w/d", 0o700)
		drainAllForTest(t, d)
		ended(t, d)
		wantRights(t, root, "w/d", 0o500)
	})
	t.Run("a second chmod opens it", func(t *testing.T) {
		jfs, root, _, d := openFolder(t)
		chmodNow(t, jfs, "w/d", 0o775)
		drainAllForTest(t, d)
		ended(t, d)
		wantRights(t, root, "w/d", 0o775)
	})
	t.Run("a teammate changes it", func(t *testing.T) {
		jfs, root, _, d := openFolder(t)
		if err := os.Chmod(filepath.Join(root, "w/d"), 0o750); err != nil {
			t.Fatal(err)
		}
		drainAllForTest(t, d)
		ended(t, d)
		wantRights(t, root, "w/d", 0o750)
		if e := jfs.handler.store.LookupByPath("w/d"); e.Mode.Perm() != 0o750 {
			t.Errorf("this Mac shows %v", e.Mode)
		}
	})
	t.Run("an upload fails for good", func(t *testing.T) {
		_, root, spool, d := openFolder(t)
		rows, err := spool.Meta().ListAll()
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		if ok, err := spool.Meta().MarkDraining(rows[0].ID); err != nil || !ok {
			t.Fatal(ok, err)
		}
		d.failPermanent(rows[0], "the disk of the server is full")
		ended(t, d)
		wantRights(t, root, "w/d", 0o555)
	})
	t.Run("the folder is deleted", func(t *testing.T) {
		jfs, _, _, d := openFolder(t)
		if err := errors.Join(jfs.Remove("w/d/a.mov"), jfs.RemoveDirectory("w/d")); err != nil {
			t.Fatal(err)
		}
		ended(t, d)
	})
	t.Run("another folder has the name", func(t *testing.T) {
		_, root, _, d := openFolder(t)
		drainAllForTest(t, d)
		testOpenedInode = func(string, os.FileInfo) uint64 { return 4242 }
		ended(t, d)
		wantRights(t, root, "w/d", 0o755)
	})
	t.Run("the link is cut", func(t *testing.T) {
		jfs, root, _, d := openFolder(t)
		drainAllForTest(t, d)
		pin.SetOffline(true)
		t.Cleanup(func() { pin.SetOffline(false) })
		closeNow(t, d)
		chmodNow(t, jfs, "w/d", 0o500) // the later wish counts
		pin.SetOffline(false)
		ended(t, d)
		wantRights(t, root, "w/d", 0o500)
	})
	t.Run("the volume refuses", func(t *testing.T) {
		_, root, _, d := openFolder(t)
		drainAllForTest(t, d)
		if err := os.Rename(filepath.Join(root, "w/d"), filepath.Join(root, "w/away")); err != nil {
			t.Fatal(err)
		}
		for i := 1; i < giveUpAttrs; i++ {
			closeNow(t, d)
			d.attrsRetry.mu.Lock()
			for id, st := range d.attrsRetry.rows {
				if st.failures != i {
					t.Errorf("%d failures after %d rounds", st.failures, i)
				}
				st.nextAt = time.Time{}
				d.attrsRetry.rows[id] = st
			}
			d.attrsRetry.mu.Unlock()
			if len(d.ns.store.ListWaitingAttrs()) != 1 {
				t.Fatalf("given up after %d refusals", i)
			}
		}
		ended(t, d)
	})
	t.Run("the first chmod does not reach the volume", func(t *testing.T) {
		jfs, root, _, d := openFolder(t)
		chmodNow(t, jfs, "w/d", 0o755)
		testBeforeChmod = func(name string) { _ = os.Rename(name, name+"-x"); _ = os.Mkdir(name, 0o755) }
		t.Cleanup(func() { testBeforeChmod = nil })
		if err := jfs.handler.Change(jfs).Chmod("w/d", 0o555); !errors.Is(err, errFUSETimeout) && !errors.Is(err, errBackendBlip) {
			t.Fatalf("chmod: %v", err)
		}
		if e := jfs.handler.store.LookupByPath("w/d"); e.Mode.Perm() != 0o755 {
			t.Errorf("a chmod that is not done shows %v", e.Mode)
		}
		if w := d.ns.store.ListWaitingAttrs(); len(w) != 0 {
			t.Errorf("a chmod that is not done left the wish %+v", w)
		}
		_ = root
	})
}

// The folder is renamed while its uploads wait: the rights follow it.
func TestRightsThatWaitFollowTheFolder(t *testing.T) {
	jfs, root, _, d := openFolder(t)
	if err := jfs.Rename("w/d", "w/e"); err != nil {
		t.Fatal(err)
	}
	was := testOpenedInode
	testOpenedInode = func(string, os.FileInfo) uint64 { return jfs.handler.store.LookupByPath("w/e").Inode }
	t.Cleanup(func() { testOpenedInode = was })
	closeNow(t, d)
	wantRights(t, root, "w/e", 0o755)
	drainAllForTest(t, d)
	closeNow(t, d)
	wantRights(t, root, "w/e", 0o555)
	if _, err := os.Stat(filepath.Join(root, "w/e/a.mov")); err != nil {
		t.Error(err)
	}
	_ = os.Chmod(filepath.Join(root, "w/e"), 0o755)
}

// JuiceFS says "not permitted" (EPERM) for what cannot be now: a save that is being
// installed. Such a save waits; only a refusal for the rights (EACCES) is final.
func TestNotNowIsNoRefusalForTheRights(t *testing.T) {
	for errno, want := range map[syscall.Errno]metadata.DrainState{syscall.EPERM: metadata.DrainReady, syscall.EACCES: metadata.DrainFailed} {
		setDrainPauseForTest(t, nil)
		jfs, spool, d, root, _ := startStaleVolume(t)
		putListed(t, jfs, filepath.Join(root, "clip.mov"), "clip.mov", []byte("the version before"))
		e := writeSpoolEntry(t, spool, "clip.mov", []byte("our save"))
		for range d.maxAttempts + 1 {
			if !pollUntil(t, time.Second, func() bool { ok, err := spool.Meta().MarkDraining(e.ID()); return ok && err == nil }) {
				break
			}
			if err := spool.Meta().ClaimDrainBaseOver(e.ID(), 7, 1, 1, 1); err != nil { // the server's copy is changed
				t.Fatal(err)
			}
			row, err := spool.Meta().Get(e.ID())
			if err != nil {
				t.Fatal(err)
			}
			d.failTransient(row, &os.PathError{Op: "open", Path: "clip.mov", Err: errno})
		}
		if row, err := spool.Meta().Get(e.ID()); err != nil || row.DrainState != want {
			t.Errorf("%v: the save is %s (%s), want %s", errno, row.DrainState, row.LastError, want)
		}
	}
}

// A folder that nobody may search locks the way to those below it, so it gets its
// rights after them.
func TestFoldersAreClosedFromBelow(t *testing.T) {
	skipRoot(t)
	jfs, root, spool, d, fake := newSpooledMkdirFixture(t)
	reservedNumbers(t, jfs, root, fake)
	if err := errors.Join(jfs.MkdirAll("w/card", 0o755), jfs.MkdirAll("w/card/DCIM", 0o755)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(filepath.Join(root, "w/card"), 0o755)
		_ = os.Chmod(filepath.Join(root, "w/card/DCIM"), 0o755)
	})
	d.materializePendingDirs()
	fillFolder(t, jfs, spool, "w/card/DCIM/a.mov")
	chmodNow(t, jfs, "w/card/DCIM", 0o555)
	chmodNow(t, jfs, "w/card", 0o600)
	drainAllForTest(t, d)
	// The folder below waits after a refusal. The one above is not closed before it.
	below := int64(jfs.handler.store.LookupByPath("w/card/DCIM").Inode)
	for range 6 {
		d.attrsRetry.failed(below) // the next try is in 16 s
	}
	closeNow(t, d)
	wantRights(t, root, "w/card", 0o700)
	d.attrsRetry.clear(below)
	closeNow(t, d)
	wantRights(t, root, "w/card", 0o700)
	wantRights(t, root, "w/card/DCIM", 0o555)
	closeNow(t, d)
	wantRights(t, root, "w/card", 0o600)
}

// Far away, each part of a path costs the engine a round trip. The whole look takes
// longer than a client's call may, and the folder is closed all the same.
func TestFolderFarAwayIsClosed(t *testing.T) {
	f := newPubDirectFixture(t, noFUSERoot)
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "100")
	add := func(parent uint64, name string) uint64 {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.add(parent, name, wire.Attr{Type: 2, Mode: 0o755, Nlink: 2}).Inode
	}
	ino := add(add(60, "card"), "DCIM")
	for name, inode := range map[string]uint64{"w/card": 0, "w/card/DCIM": ino} {
		if err := f.h.store.Insert(metadata.MakeEntry(name, true, 0, time.Now(), max(inode, 990))); err != nil {
			t.Fatal(err)
		}
	}
	if err := putRights(f.h.store, metadata.WaitingAttrs{Dir: true, SetsMode: true, Inode: ino, Path: "w/card/DCIM", Mode: 0o555, Open: 0o755}); err != nil {
		t.Fatal(err)
	}
	f.cl.mu.Lock()
	f.cl.lookupHook = func(parent uint64, name string) (wire.Attr, error) {
		time.Sleep(60 * time.Millisecond)
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.attrs[f.cl.children[parent][name]], nil
	}
	f.cl.mu.Unlock()
	closeNow(t, f.drainer)
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	if got := f.cl.attrs[ino].Mode; got&0o777 != 0o555 {
		t.Errorf("the folder has %o", got)
	}
	if w := f.h.store.ListWaitingAttrs(); len(w) != 0 {
		t.Errorf("still waits: %+v", w)
	}
	if n := len(f.cl.lookups); n != 3 {
		t.Errorf("%d questions for a path of 3 names", n)
	}
}

func putRights(store *metadata.Store, to metadata.WaitingAttrs) error {
	return store.ChangeWaitingAttrs(to.Inode, func(w *metadata.WaitingAttrs) { *w = to })
}
