package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

func TestDerivativeMkdirAndDirRenamePathRules(t *testing.T) {
	mkdirCases := []struct {
		path    string
		refused bool
	}{
		{"Clients/A", false},
		{".juicemount", false},
		{"/.juicemount", false},
		{".juicemount/other", false},
		{".juicemount/other/sub", false},
		{".juicemount/derivatives", false},
		{"/.juicemount/derivatives/", false},
		{".juicemount/derivatives/101", false},
		{"/.juicemount/derivatives/101/", false},
		{".juicemount/derivatives/101/../102", false},
		{".juicemount/derivatives/101/sub", true},
		{"/.juicemount/derivatives/101/sub", true},
		{".juicemount/derivatives/101/sub/deep", true},
		{".juicemount/derivatives/101/./sub", true},
		{".juicemount//derivatives//101//sub/", true},
	}
	for _, tc := range mkdirCases {
		err := derivativeMkdirRefusal(tc.path)
		if tc.refused {
			if !errors.Is(err, syscall.EACCES) || !os.IsPermission(err) {
				t.Errorf("derivativeMkdirRefusal(%q) = %v, want EACCES", tc.path, err)
			}
		} else if err != nil {
			t.Errorf("derivativeMkdirRefusal(%q) = %v, want nil", tc.path, err)
		}
	}

	renameCases := []struct {
		name    string
		oldp    string
		newp    string
		refused bool
	}{
		{"outside to outside", "Clients/A/x", "Clients/A/y", false},
		{"asset to asset", ".juicemount/derivatives/101", ".juicemount/derivatives/102", false},
		{"same path noop", ".juicemount/derivatives/101", ".juicemount/derivatives/101", false},
		{"outside into asset subdir", "Clients/A/mine", ".juicemount/derivatives/101/sub", true},
		{"outside into asset subdir deep", "Clients/A/mine", ".juicemount/derivatives/101/a/b", true},
		{"outside as asset dir", "Clients/A/mine", ".juicemount/derivatives/103", true},
		{"outside becomes .juicemount", "Clients/A/tree", ".juicemount", true},
		{"outside becomes derivatives", "Clients/A/tree", ".juicemount/derivatives", true},
		{"asset moved into another asset", ".juicemount/derivatives/102", ".juicemount/derivatives/101/102", true},
		{"rename subdir inside asset", ".juicemount/derivatives/101/moved", ".juicemount/derivatives/101/made", true},
		{"asset moved out", ".juicemount/derivatives/102", "Clients/A/102", true},
		{"derivatives moved out", ".juicemount/derivatives", "Clients/A/gone", true},
		{".juicemount moved out", ".juicemount", "Clients/A/gone", true},
		{"other .juicemount dir moved", ".juicemount/other", ".juicemount/other2", false},
	}
	for _, tc := range renameCases {
		got := derivativeDirRenameForbidden(tc.oldp, tc.newp)
		if got != tc.refused {
			t.Errorf("%s (%q -> %q): forbidden=%v, want %v", tc.name, tc.oldp, tc.newp, got, tc.refused)
		}
		err := derivativeDirRenameRefusal(tc.oldp, tc.newp)
		if tc.refused && !errors.Is(err, syscall.EACCES) {
			t.Errorf("%s: refusal=%v, want EACCES", tc.name, err)
		}
		if !tc.refused && err != nil {
			t.Errorf("%s: refusal=%v, want nil", tc.name, err)
		}
	}
}

func seedDerivativeTreeFUSE(t *testing.T, jfs *juiceFS, fuseRoot string, fake *fakeJuiceFSControl) {
	t.Helper()
	for _, rel := range []string{".juicemount", ".juicemount/derivatives", ".juicemount/derivatives/101"} {
		if err := os.MkdirAll(filepath.Join(fuseRoot, rel), 0o755); err != nil {
			t.Fatal(err)
		}
		ino := fake.known(rel)
		if err := jfs.handler.store.Insert(metadata.MakeEntry(rel, true, 0, time.Now(), ino)); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDerivativeMkdirRefusedAtOnceFUSE verifies that mkdir below
// /.juicemount/derivatives/<asset>/ is refused immediately on the FUSE engine
// (online spooled, online synchronous, and offline) without entering the spool
// or mirror, while /.juicemount, /.juicemount/derivatives, and
// /.juicemount/derivatives/<asset> remain allowed.
func TestDerivativeMkdirRefusedAtOnceFUSE(t *testing.T) {
	t.Run("online spooled", func(t *testing.T) {
		jfs, fuseRoot, spool, drainer, fake := newSpooledMkdirFixture(t)
		seedDerivativeTreeFUSE(t, jfs, fuseRoot, fake)

		// Legitimate <asset> dir creation is still allowed and drains normally.
		if err := jfs.MkdirAll(".juicemount/derivatives/202", 0o755); err != nil {
			t.Fatalf("legitimate asset dir refused: %v", err)
		}
		if _, ok := spool.pendingDir(".juicemount/derivatives/202"); !ok {
			t.Fatal("legitimate asset dir did not spool")
		}
		if drainer.materializePendingDirs() {
			t.Fatal("legitimate asset dir did not drain")
		}

		// Subdir inside <asset> must fail at once with EACCES and stay out of spool/mirror/disk.
		for _, bad := range []string{
			".juicemount/derivatives/101/sub",
			".juicemount/derivatives/101/sub/deep",
			"/.juicemount/derivatives/101/./sub",
		} {
			err := jfs.MkdirAll(bad, 0o755)
			if !errors.Is(err, syscall.EACCES) {
				t.Fatalf("MkdirAll(%q) = %v, want EACCES", bad, err)
			}
		}
		if spool.pendingDirCount() != 0 {
			t.Fatalf("forbidden mkdir entered pending_dirs: %+v", spool.listPendingDirs())
		}
		if e := jfs.handler.store.LookupByPath(".juicemount/derivatives/101/sub"); e != nil {
			t.Fatalf("forbidden mkdir entered mirror: %+v", e)
		}
		if _, err := os.Lstat(filepath.Join(fuseRoot, ".juicemount/derivatives/101/sub")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("forbidden mkdir reached FUSE disk: err=%v", err)
		}
	})

	t.Run("online synchronous", func(t *testing.T) {
		t.Setenv("JM_SPOOL_MKDIR", "0")
		jfs, fuseRoot, spool, _, fake := newSpooledMkdirFixture(t)
		seedDerivativeTreeFUSE(t, jfs, fuseRoot, fake)

		if err := jfs.MkdirAll(".juicemount/derivatives/203", 0o755); err != nil {
			t.Fatalf("sync legitimate asset dir refused: %v", err)
		}
		err := jfs.MkdirAll(".juicemount/derivatives/101/sub", 0o755)
		if !errors.Is(err, syscall.EACCES) {
			t.Fatalf("sync MkdirAll forbidden = %v, want EACCES", err)
		}
		if spool.pendingDirCount() != 0 {
			t.Fatalf("pending dirs = %d, want 0", spool.pendingDirCount())
		}
		if _, err := os.Lstat(filepath.Join(fuseRoot, ".juicemount/derivatives/101/sub")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("sync forbidden mkdir reached FUSE disk: err=%v", err)
		}
	})

	t.Run("offline", func(t *testing.T) {
		jfs, fuseRoot, spool, _, fake := newSpooledMkdirFixture(t)
		seedDerivativeTreeFUSE(t, jfs, fuseRoot, fake)
		pin.SetOffline(true)
		t.Cleanup(func() { pin.SetOffline(false) })

		// Offline creation of a new <asset> dir is still allowed.
		if err := jfs.MkdirAll(".juicemount/derivatives/204", 0o755); err != nil {
			t.Fatalf("offline asset dir refused: %v", err)
		}
		// Offline creation below <asset> must fail immediately and never spool.
		if err := jfs.MkdirAll(".juicemount/derivatives/101/sub", 0o755); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("offline MkdirAll forbidden = %v, want EACCES", err)
		}
		if _, ok := spool.pendingDir(".juicemount/derivatives/101/sub"); ok {
			t.Fatal("offline forbidden mkdir entered pending_dirs")
		}
		if e := jfs.handler.store.LookupByPath(".juicemount/derivatives/101/sub"); e != nil {
			t.Fatalf("offline forbidden mkdir entered mirror: %+v", e)
		}
	})

	t.Run("first client creates full three-level derivative chain", func(t *testing.T) {
		jfs, _, _, drainer, _ := newSpooledMkdirFixture(t)
		for _, p := range []string{".juicemount", ".juicemount/derivatives", ".juicemount/derivatives/301"} {
			if err := jfs.MkdirAll(p, 0o755); err != nil {
				t.Fatalf("MkdirAll(%q) failed: %v", p, err)
			}
		}
		if drainer.materializePendingDirs() {
			t.Fatal("three-level derivative chain failed to drain")
		}
		if err := jfs.MkdirAll(".juicemount/derivatives/301/bad", 0o755); !errors.Is(err, syscall.EACCES) {
			t.Fatalf("fourth level mkdir = %v, want EACCES", err)
		}
	})
}

// TestDerivativeDirRenameRefusedAtOnceFUSE verifies that renaming a directory
// into/out of the derivative tree is refused immediately (online and offline,
// for both pending and mirrored dirs), while renaming an <asset> dir within
// derivatives and moving regular files remain allowed.
func TestDerivativeDirRenameRefusedAtOnceFUSE(t *testing.T) {
	jfs, fuseRoot, spool, _, fake := newSpooledMkdirFixture(t)
	seedDerivativeTreeFUSE(t, jfs, fuseRoot, fake)

	// Create a pending (spooled) dir and a real mirrored dir outside derivatives.
	if err := jfs.MkdirAll("w/pending_dir", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(fuseRoot, "w/real_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	realIno := fake.known("w/real_dir")
	if err := jfs.handler.store.Insert(metadata.MakeEntry("w/real_dir", true, 0, time.Now(), realIno)); err != nil {
		t.Fatal(err)
	}

	// Unmirrored dir on disk (not in store) must also be refused online.
	if err := os.Mkdir(filepath.Join(fuseRoot, "w/unmirrored_dir"), 0o755); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, oldp, newp string
	}{
		{"pending dir into asset", "w/pending_dir", ".juicemount/derivatives/101/sub"},
		{"pending dir trailing slash into asset", "w/pending_dir/", ".juicemount/derivatives/101/sub"},
		{"pending dir double slash into asset", "w//pending_dir", ".juicemount/derivatives/101/sub"},
		{"pending dir as asset", "w/pending_dir", ".juicemount/derivatives/999"},
		{"real dir into asset", "w/real_dir", ".juicemount/derivatives/101/sub"},
		{"real dir as asset", "w/real_dir", ".juicemount/derivatives/999"},
		{"real dir becomes .juicemount", "w/real_dir", ".juicemount"},
		{"real dir becomes derivatives", "w/real_dir", ".juicemount/derivatives"},
		{"unmirrored dir into asset", "w/unmirrored_dir", ".juicemount/derivatives/101/sub"},
		{"asset dir moved out", ".juicemount/derivatives/101", "w/101"},
		{"derivatives moved out", ".juicemount/derivatives", "w/derivatives"},
		{".juicemount moved out", ".juicemount", "w/jm"},
	} {
		err := jfs.Rename(tc.oldp, tc.newp)
		if !errors.Is(err, syscall.EACCES) {
			t.Errorf("%s (%q -> %q): err=%v, want EACCES", tc.name, tc.oldp, tc.newp, err)
		}
	}
	// Pending dir must still sit at its original path, never migrated.
	if _, ok := spool.pendingDir("w/pending_dir"); !ok {
		t.Fatal("refused rename lost original pending_dir row")
	}
	if _, ok := spool.pendingDir(".juicemount/derivatives/101/sub"); ok {
		t.Fatal("refused rename created forbidden pending_dir row")
	}

	// Offline: renaming a pending dir into an asset dir is also refused at once.
	pin.SetOffline(true)
	if err := jfs.Rename("w/pending_dir", ".juicemount/derivatives/101/offsub"); !errors.Is(err, syscall.EACCES) {
		t.Errorf("offline pending dir rename into asset: err=%v, want EACCES", err)
	}
	if _, ok := spool.pendingDir("w/pending_dir"); !ok {
		t.Fatal("offline refused rename moved original pending_dir")
	}
	pin.SetOffline(false)

	// Allowed: renaming an <asset> dir within derivatives.
	if err := jfs.Rename(".juicemount/derivatives/101", ".juicemount/derivatives/102"); err != nil {
		t.Fatalf("rename asset dir within derivatives failed: %v", err)
	}

	// Allowed: renaming a regular file within, into, and out of an asset dir.
	tmpPath := filepath.Join(fuseRoot, ".juicemount/derivatives/102/.tmp-1-poster.jpg")
	if err := os.WriteFile(tmpPath, []byte("jpg"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry(".juicemount/derivatives/102/.tmp-1-poster.jpg", false, 3, time.Now(), fi.Sys().(*syscall.Stat_t).Ino)); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Rename(".juicemount/derivatives/102/.tmp-1-poster.jpg", ".juicemount/derivatives/102/poster.jpg"); err != nil {
		t.Fatalf("rename file inside asset dir failed: %v", err)
	}
	if err := jfs.Rename(".juicemount/derivatives/102/poster.jpg", "w/poster.jpg"); err != nil {
		t.Fatalf("move file out of asset dir failed: %v", err)
	}
	if err := jfs.Rename("w/poster.jpg", ".juicemount/derivatives/102/poster.jpg"); err != nil {
		t.Fatalf("move file into asset dir failed: %v", err)
	}
}

// TestDerivativeMkdirAndRenameRefusedAtOnceDirect exercises the direct engine
// (no FUSE mount) both online (spooled & synchronous) and offline.
func TestDerivativeMkdirAndRenameRefusedAtOnceDirect(t *testing.T) {
	f, spool, drainer := newDrainWritePathFixture(t)
	fake := newFakeJuiceFSControl(t, t.TempDir())
	drainer.dirInodes.ctl.eng = nil
	drainer.dirInodes.ctl.testExchange = fake.exchange

	// Create .juicemount/derivatives/101 legitimately over the direct engine
	// (with spooled mkdir enabled; voiding fake's reserved set makes the
	// drainer materialize the directories directly on f.cl, as in
	// TestWritePathSpooledMkdirNoFUSE).
	for _, p := range []string{".juicemount", ".juicemount/derivatives", ".juicemount/derivatives/101"} {
		if err := f.jfs.MkdirAll(p, 0o755); err != nil {
			t.Fatalf("direct MkdirAll(%q) failed: %v", p, err)
		}
	}
	fake.mu.Lock()
	fake.reserved = map[uint64]bool{}
	fake.mu.Unlock()
	if drainer.materializePendingDirs() {
		t.Fatal("direct legitimate derivative chain failed to drain")
	}

	opsBefore := len(f.cl.opLog())

	// Online spooled: forbidden mkdir fails immediately with zero engine calls.
	if err := f.jfs.MkdirAll(".juicemount/derivatives/101/sub", 0o755); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("direct online spooled forbidden mkdir = %v, want EACCES", err)
	}
	if len(f.cl.opLog()) != opsBefore {
		t.Fatalf("forbidden mkdir hit direct engine: ops=%v", f.cl.opLog()[opsBefore:])
	}
	if spool.pendingDirCount() != 0 {
		t.Fatalf("forbidden mkdir entered spool on direct engine: %+v", spool.listPendingDirs())
	}

	// Online synchronous: forbidden mkdir fails immediately with zero engine calls.
	t.Setenv("JM_SPOOL_MKDIR", "0")
	if err := f.jfs.MkdirAll(".juicemount/derivatives/101/sub_sync", 0o755); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("direct online sync forbidden mkdir = %v, want EACCES", err)
	}
	if len(f.cl.opLog()) != opsBefore {
		t.Fatalf("sync forbidden mkdir hit direct engine: ops=%v", f.cl.opLog()[opsBefore:])
	}

	// Online direct rename of existing unmirrored dir "a" into asset dir -> EACCES, zero engine Rename calls.
	if err := f.jfs.Rename("a", ".juicemount/derivatives/101/sub"); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("direct rename unmirrored dir into asset = %v, want EACCES", err)
	}
	for _, op := range f.cl.opLog()[opsBefore:] {
		if op == "rename" || op == "mkdir" {
			t.Fatalf("forbidden direct rename/mkdir sent %q to engine", op)
		}
	}

	// Online direct rename of regular file "f" into asset dir -> ALLOWED.
	if err := f.jfs.Rename("f", ".juicemount/derivatives/101/f"); err != nil {
		t.Fatalf("direct rename regular file into asset failed: %v", err)
	}

	// Offline direct: forbidden mkdir fails immediately and never spools.
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	if err := f.jfs.MkdirAll(".juicemount/derivatives/101/off_sub", 0o755); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("direct offline forbidden mkdir = %v, want EACCES", err)
	}
	if _, ok := spool.pendingDir(".juicemount/derivatives/101/off_sub"); ok {
		t.Fatal("direct offline forbidden mkdir entered pending_dirs")
	}
	if e := f.h.store.LookupByPath(".juicemount/derivatives/101/off_sub"); e != nil {
		t.Fatalf("direct offline forbidden mkdir entered mirror: %+v", e)
	}
}
