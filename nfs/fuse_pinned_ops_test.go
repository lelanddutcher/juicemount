package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// newPinnedFUSEFixture creates a JuiceMountHandler + Drainer + FUSEEngine backed
// by a real temp dir standing in for a mounted FUSE volume, plus a separate
// outside temp dir simulating the host's local disk.
type pinnedFUSEFixture struct {
	root    string
	outside string
	store   *metadata.Store
	h       *JuiceMountHandler
	d       *Drainer
	fe      *FUSEEngine
}

func newPinnedFUSEFixture(t *testing.T) *pinnedFUSEFixture {
	t.Helper()
	root := t.TempDir()
	outside := t.TempDir()
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatalf("metadata.Open: %v", err)
	}
	h := NewHandler(store, root)
	fe := NewFUSEEngine(root)
	h.engine = fe
	d := &Drainer{fuseRoot: root, ns: h}
	t.Cleanup(func() {
		h.StopHandler()
		_ = fe.Close()
		_ = store.Close()
	})
	return &pinnedFUSEFixture{
		root:    root,
		outside: outside,
		store:   store,
		h:       h,
		d:       d,
		fe:      fe,
	}
}

type dirSnapshot struct {
	entries map[string]string // rel -> "dir" | "file:<content>" | "link:<target>"
}

func snapshotDir(t *testing.T, root string) dirSnapshot {
	t.Helper()
	snap := dirSnapshot{entries: map[string]string{}}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			target, rerr := os.Readlink(p)
			if rerr != nil {
				return rerr
			}
			snap.entries[rel] = "link:" + target
		case info.IsDir():
			snap.entries[rel] = "dir"
		default:
			b, rerr := os.ReadFile(p)
			if rerr != nil {
				return rerr
			}
			snap.entries[rel] = "file:" + string(b)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotDir(%s): %v", root, err)
	}
	return snap
}

func assertSnapshotUnchanged(t *testing.T, label string, root string, before dirSnapshot) {
	t.Helper()
	after := snapshotDir(t, root)
	if len(after.entries) != len(before.entries) {
		t.Fatalf("%s: directory mutated!\nbefore=%v\nafter =%v", label, before.entries, after.entries)
	}
	for k, v := range before.entries {
		if av, ok := after.entries[k]; !ok || av != v {
			t.Fatalf("%s: entry %q mutated: before=%q after=%q (ok=%v)", label, k, v, av, ok)
		}
	}
}

func populateSentinels(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "victim.txt"), []byte("host-secret-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "nested.txt"), []byte("nested-secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "empty_victim_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// TestSAVE42SymlinkEscape100Tries proves that across 100 adversarial attempts
// per operation, rename, delete (file and dir), mkdir, mkdirAll, and symlink on
// the fuse engine refuse parent and intermediate symlink traversal with 0
// modifications outside the volume AND 0 modifications to intra-volume symlink
// targets (same st_dev).
func TestSAVE42SymlinkEscape100Tries(t *testing.T) {
	for _, tc := range []struct {
		name        string
		intraVolume bool
	}{
		{name: "external_disk_escape", intraVolume: false},
		{name: "intra_volume_same_dev_escape", intraVolume: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPinnedFUSEFixture(t)
			targetDir := f.outside
			if tc.intraVolume {
				targetDir = filepath.Join(f.root, "protected")
				if err := os.Mkdir(targetDir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			populateSentinels(t, targetDir)
			before := snapshotDir(t, targetDir)

			// Direct parent symlink and intermediate ancestor symlink.
			if err := os.Symlink(targetDir, filepath.Join(f.root, "esc")); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(f.root, "real", "legit"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetDir, filepath.Join(f.root, "real", "mid")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(f.root, "real", "legit", "src.txt"), []byte("vol-data"), 0o644); err != nil {
				t.Fatal(err)
			}

			rt := f.d.nsRoute()
			if rt.we != nil {
				t.Fatalf("expected FUSE route (we == nil), got %T", rt.we)
			}
			ctx := context.Background()

			for i := 0; i < 100; i++ {
				tag := fmt.Sprintf("try-%d", i)

				// 1. Handler fsRename: source parent symlinked.
				if err := f.h.fsRename("esc/victim.txt", "real/legit/stolen_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRename src-symlink = %v, want ENOTDIR", tag, err)
				}
				// 2. Handler fsRename: dest parent symlinked (clobber & new file).
				if err := f.h.fsRename("real/legit/src.txt", "esc/victim.txt"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRename dst-symlink clobber = %v, want ENOTDIR", tag, err)
				}
				if err := f.h.fsRename("real/legit/src.txt", "esc/injected_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRename dst-symlink new = %v, want ENOTDIR", tag, err)
				}
				// 3. Handler fsRenameNew (NOREPLACE): dest parent symlinked.
				if err := f.h.fsRenameNew("real/legit/src.txt", "esc/noreplace_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRenameNew dst-symlink = %v, want ENOTDIR", tag, err)
				}
				// 4. Handler fsRename: intermediate ancestor symlinked.
				if err := f.h.fsRename("real/mid/sub/nested.txt", "real/legit/stolen_mid_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRename mid-symlink = %v, want ENOTDIR", tag, err)
				}
				// 5. Handler fsRemove: file and empty dir under symlinked parent & intermediate.
				if err := f.h.fsRemove("esc/victim.txt"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRemove file = %v, want ENOTDIR", tag, err)
				}
				if err := f.h.fsRemove("esc/empty_victim_dir"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRemove dir = %v, want ENOTDIR", tag, err)
				}
				if err := f.h.fsRemove("real/mid/sub/nested.txt"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsRemove mid file = %v, want ENOTDIR", tag, err)
				}
				// 6. Handler fsMkdirAll: direct & mid-path symlinked parent.
				if err := f.h.fsMkdirAll("esc/mkdirall_"+tag+"/deep", 0o755); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsMkdirAll direct = %v, want ENOTDIR", tag, err)
				}
				if err := f.h.fsMkdirAll("real/mid/sub/mkdirall_"+tag, 0o755); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsMkdirAll mid = %v, want ENOTDIR", tag, err)
				}
				// 7. Handler fsSymlink: symlinked parent.
				if err := f.h.fsSymlink("evil_target", "esc/link_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s fsSymlink = %v, want ENOTDIR", tag, err)
				}
				// 8. Drainer nsMkdir / nsMkdirAll / nsSymlink / nsUnlink / nsRename.
				if err := f.d.nsMkdir(rt, "esc/d_mkdir_"+tag, 0o755); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsMkdir = %v, want ENOTDIR", tag, err)
				}
				if err := f.d.nsMkdirAll(rt, "real/mid/d_mkdirall_"+tag+"/leaf", 0o755); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsMkdirAll = %v, want ENOTDIR", tag, err)
				}
				if err := f.d.nsSymlink(rt, "t", "esc/d_link_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsSymlink = %v, want ENOTDIR", tag, err)
				}
				if err := f.d.nsUnlink(rt, "esc/victim.txt"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsUnlink = %v, want ENOTDIR", tag, err)
				}
				if err := f.d.nsRename(rt, "real/legit/src.txt", "esc/d_ren_"+tag, 0); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsRename replace = %v, want ENOTDIR", tag, err)
				}
				if err := f.d.nsRename(rt, "real/legit/src.txt", "esc/d_ren_nr_"+tag, wire.RenameFlagNoReplace); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s nsRename noreplace = %v, want ENOTDIR", tag, err)
				}
				// 9. Drainer nsMkdirInFolder / nsSymlinkInFolder even if wantParent matches targetDir's real inode!
				targetInfo, err := os.Stat(targetDir)
				if err != nil {
					t.Fatal(err)
				}
				targetIno := statInode(targetInfo)
				res, err := f.d.nsMkdirInFolder(rt, "esc/in_folder_"+tag, targetIno, 0o755, false, false)
				if err != nil || !res.parentMismatch {
					t.Fatalf("%s nsMkdirInFolder = (%+v, %v), want parentMismatch=true", tag, res, err)
				}
				mismatch, _, err := f.d.nsSymlinkInFolder(rt, "t", "esc/sym_in_folder_"+tag, targetIno)
				if err != nil || !mismatch {
					t.Fatalf("%s nsSymlinkInFolder = (%v, %v), want parentMismatch=true", tag, mismatch, err)
				}
				// 10. FUSEEngine WriteEngine methods.
				escRef := NodeRef{RelPath: "esc"}
				midRef := NodeRef{RelPath: "real/mid/sub"}
				if _, err := f.fe.Mkdir(ctx, escRef, "fe_dir_"+tag, 0o755); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Mkdir = %v, want ENOTDIR", tag, err)
				}
				if err := f.fe.Unlink(ctx, escRef, "victim.txt"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Unlink = %v, want ENOTDIR", tag, err)
				}
				if err := f.fe.Rmdir(ctx, escRef, "empty_victim_dir"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Rmdir = %v, want ENOTDIR", tag, err)
				}
				if _, err := f.fe.Symlink(ctx, midRef, "fe_sym_"+tag, "t"); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Symlink = %v, want ENOTDIR", tag, err)
				}
				if err := f.fe.Rename(ctx, NodeRef{RelPath: "real/legit"}, "src.txt", escRef, "fe_ren_"+tag, 0); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Rename = %v, want ENOTDIR", tag, err)
				}
				if _, err := f.fe.Link(ctx, NodeRef{RelPath: "real/legit/src.txt"}, escRef, "fe_hl_"+tag); !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("%s FUSEEngine.Link = %v, want ENOTDIR", tag, err)
				}
			}

			assertSnapshotUnchanged(t, tc.name+" targetDir", targetDir, before)
			// Verify volume source file is still intact too.
			got, err := os.ReadFile(filepath.Join(f.root, "real", "legit", "src.txt"))
			if err != nil || !bytes.Equal(got, []byte("vol-data")) {
				t.Fatalf("volume source file altered: %q, %v", got, err)
			}
		})
	}
}

// TestSAVE42PinnedParentSurvivesPostOpenSymlinkSwap deterministically injects a
// parent-directory -> symlink swap AFTER the parent FD is opened and verified
// and BEFORE the leaf *at syscall executes, proving zero TOCTOU escape.
func TestSAVE42PinnedParentSurvivesPostOpenSymlinkSwap(t *testing.T) {
	f := newPinnedFUSEFixture(t)
	populateSentinels(t, f.outside)
	outsideBefore := snapshotDir(t, f.outside)

	setupParent := func(name string) string {
		p := filepath.Join(f.root, name)
		if err := os.Mkdir(p, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p, "victim.txt"), []byte("vol-copy"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(p, "empty_victim_dir"), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	swapWithSymlink := func(dirPath string) {
		moved := dirPath + "_moved_aside"
		if err := os.Rename(dirPath, moved); err != nil {
			t.Errorf("swap rename: %v", err)
			return
		}
		if err := os.Symlink(f.outside, dirPath); err != nil {
			t.Errorf("swap symlink: %v", err)
		}
	}

	orig := testBeforePinnedOp
	t.Cleanup(func() { testBeforePinnedOp = orig })

	// 1. Rename after post-open swap.
	pRen := setupParent("p_ren")
	testBeforePinnedOp = func(op, _, _ string) {
		if op == "rename" {
			testBeforePinnedOp = nil
			swapWithSymlink(pRen)
		}
	}
	if err := f.h.fsRename("p_ren/victim.txt", "p_ren/renamed.txt"); err != nil {
		t.Fatalf("fsRename after post-open swap: %v", err)
	}
	assertSnapshotUnchanged(t, "outside after rename swap", f.outside, outsideBefore)
	if _, err := os.Stat(filepath.Join(pRen+"_moved_aside", "renamed.txt")); err != nil {
		t.Fatalf("expected rename to stay inside original pinned dir: %v", err)
	}

	// 2. Remove after post-open swap.
	pRem := setupParent("p_rem")
	testBeforePinnedOp = func(op, _, _ string) {
		if op == "remove" {
			testBeforePinnedOp = nil
			swapWithSymlink(pRem)
		}
	}
	if err := f.h.fsRemove("p_rem/victim.txt"); err != nil {
		t.Fatalf("fsRemove after post-open swap: %v", err)
	}
	assertSnapshotUnchanged(t, "outside after remove swap", f.outside, outsideBefore)
	if _, err := os.Stat(filepath.Join(pRem+"_moved_aside", "victim.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected remove to unlink inside original pinned dir, got %v", err)
	}

	// 3. Mkdir after post-open swap.
	pMkd := setupParent("p_mkd")
	testBeforePinnedOp = func(op, _, _ string) {
		if op == "mkdir" {
			testBeforePinnedOp = nil
			swapWithSymlink(pMkd)
		}
	}
	rt := f.d.nsRoute()
	if err := f.d.nsMkdir(rt, "p_mkd/newsub", 0o755); err != nil {
		t.Fatalf("nsMkdir after post-open swap: %v", err)
	}
	assertSnapshotUnchanged(t, "outside after mkdir swap", f.outside, outsideBefore)
	if _, err := os.Stat(filepath.Join(pMkd+"_moved_aside", "newsub")); err != nil {
		t.Fatalf("expected mkdir inside original pinned dir: %v", err)
	}

	// 4. MkdirAll after post-open swap at intermediate component.
	pMkdAll := setupParent("p_mkdall")
	swapped := false
	testBeforePinnedOp = func(op, _, rel string) {
		if op == "mkdirall" && rel == "p_mkdall/child" && !swapped {
			swapped = true
			swapWithSymlink(pMkdAll)
		}
	}
	if err := f.h.fsMkdirAll("p_mkdall/child/grandchild", 0o755); err != nil {
		t.Fatalf("fsMkdirAll after post-open swap: %v", err)
	}
	assertSnapshotUnchanged(t, "outside after mkdirall swap", f.outside, outsideBefore)
	if _, err := os.Stat(filepath.Join(pMkdAll+"_moved_aside", "child", "grandchild")); err != nil {
		t.Fatalf("expected mkdirall inside original pinned dir: %v", err)
	}

	// 5. Symlink after post-open swap.
	pSym := setupParent("p_sym")
	testBeforePinnedOp = func(op, _, _ string) {
		if op == "symlink" {
			testBeforePinnedOp = nil
			swapWithSymlink(pSym)
		}
	}
	if err := f.h.fsSymlink("target_val", "p_sym/my_link"); err != nil {
		t.Fatalf("fsSymlink after post-open swap: %v", err)
	}
	assertSnapshotUnchanged(t, "outside after symlink swap", f.outside, outsideBefore)
	if got, err := os.Readlink(filepath.Join(pSym+"_moved_aside", "my_link")); err != nil || got != "target_val" {
		t.Fatalf("expected symlink inside original pinned dir, got %q, %v", got, err)
	}
}

// TestSAVE42ConcurrentSymlinkSwapStress races a rapid parent dir <-> symlink
// flipper against concurrent rename/remove/mkdir/symlink workers under -race.
// The adversary runs for the entire duration of the workers; zero changes may
// ever escape into outside.
func TestSAVE42ConcurrentSymlinkSwapStress(t *testing.T) {
	f := newPinnedFUSEFixture(t)
	populateSentinels(t, f.outside)
	outsideBefore := snapshotDir(t, f.outside)

	flipPath := filepath.Join(f.root, "flip")
	altPath := filepath.Join(f.root, "flip_alt")
	if err := os.Mkdir(flipPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "seed.txt"), []byte("seed"), 0o644); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var flips atomic.Int64
	var advWG sync.WaitGroup
	advWG.Add(1)
	go func() {
		defer advWG.Done()
		isLink := false
		for !stop.Load() {
			if !isLink {
				_ = os.RemoveAll(altPath)
				if err := os.Rename(flipPath, altPath); err == nil {
					if err := os.Symlink(f.outside, flipPath); err == nil {
						isLink = true
						flips.Add(1)
					}
				}
			} else {
				if err := os.Remove(flipPath); err == nil {
					if err := os.Rename(altPath, flipPath); err != nil {
						_ = os.Mkdir(flipPath, 0o755)
					}
					isLink = false
					flips.Add(1)
				}
			}
		}
	}()

	rt := f.d.nsRoute()
	const iterations = 200
	var workersWG sync.WaitGroup

	workersWG.Add(4)
	go func() {
		defer workersWG.Done()
		for i := 0; i < iterations; i++ {
			_ = f.h.fsRemove("flip/victim.txt")
			_ = f.h.fsRemove("flip/empty_victim_dir")
			_ = f.d.nsUnlink(rt, "flip/victim.txt")
		}
	}()
	go func() {
		defer workersWG.Done()
		for i := 0; i < iterations; i++ {
			_ = f.h.fsRename("flip/victim.txt", fmt.Sprintf("stolen_%d", i))
			_ = f.h.fsRename("seed.txt", fmt.Sprintf("flip/inj_%d", i))
			_ = f.h.fsRenameNew("seed.txt", fmt.Sprintf("flip/nr_%d", i))
			_ = f.d.nsRename(rt, "seed.txt", fmt.Sprintf("flip/dr_%d", i), 0)
			_ = os.WriteFile(filepath.Join(f.root, "seed.txt"), []byte("seed"), 0o644)
		}
	}()
	go func() {
		defer workersWG.Done()
		for i := 0; i < iterations; i++ {
			_ = f.h.fsMkdirAll(fmt.Sprintf("flip/m_%d/sub", i), 0o755)
			_ = f.d.nsMkdir(rt, fmt.Sprintf("flip/d_%d", i), 0o755)
		}
	}()
	go func() {
		defer workersWG.Done()
		for i := 0; i < iterations; i++ {
			_ = f.h.fsSymlink("evil", fmt.Sprintf("flip/s_%d", i))
		}
	}()

	workersWG.Wait()
	stop.Store(true)
	advWG.Wait()

	if flips.Load() == 0 {
		t.Fatal("adversary performed 0 flips; stress test did not exercise race")
	}
	assertSnapshotUnchanged(t, "outside after active concurrent flip stress", f.outside, outsideBefore)
}

// TestSAVE42PositiveParityAndLeafSymlinks verifies 100% POSIX/os parity for
// legitimate operations, including manipulating leaf symlinks without following
// them, empty vs non-empty dir removal, ENOENT, MkdirAll edge cases, and the
// FUSE identity gate.
func TestSAVE42PositiveParityAndLeafSymlinks(t *testing.T) {
	f := newPinnedFUSEFixture(t)
	outsideFile := filepath.Join(f.outside, "keep.txt")
	if err := os.WriteFile(outsideFile, []byte("precious"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideBefore := snapshotDir(t, f.outside)

	// 1. Nested MkdirAll, idempotent existing dir, root no-ops.
	if err := f.h.fsMkdirAll("a/b/c/d", 0o755); err != nil {
		t.Fatalf("fsMkdirAll nested: %v", err)
	}
	if err := f.h.fsMkdirAll("a/b/c/d", 0o755); err != nil {
		t.Fatalf("fsMkdirAll existing: %v", err)
	}
	for _, rootRel := range []string{"", ".", "/"} {
		if err := f.h.fsMkdirAll(rootRel, 0o755); err != nil {
			t.Fatalf("fsMkdirAll(%q): %v", rootRel, err)
		}
	}

	// 2. MkdirAll over an existing regular file (leaf and intermediate) -> ENOTDIR.
	if err := os.WriteFile(filepath.Join(f.root, "a", "reg"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsMkdirAll("a/reg", 0o755); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("fsMkdirAll over regular file = %v, want ENOTDIR", err)
	}
	if err := f.h.fsMkdirAll("a/reg/child", 0o755); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("fsMkdirAll under regular file = %v, want ENOTDIR", err)
	}

	// 3. MkdirAll over an existing symlink (dangling or pointing to dir) -> ENOTDIR.
	if err := f.h.fsSymlink("nonexistent_target", "a/dangling"); err != nil {
		t.Fatalf("fsSymlink dangling: %v", err)
	}
	if err := f.h.fsMkdirAll("a/dangling", 0o755); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("fsMkdirAll over dangling symlink = %v, want ENOTDIR", err)
	}

	// 4. Concurrent MkdirAll on the same deep path succeeds for all callers.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- f.h.fsMkdirAll("conc/x/y/z", 0o755)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent fsMkdirAll: %v", err)
		}
	}

	// 5. Normal rename (same-dir, cross-dir, overwrite, and NOREPLACE).
	if err := os.WriteFile(filepath.Join(f.root, "a/b/f1.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "a/b/f2.txt"), []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsRenameNew("a/b/f1.txt", "a/b/f2.txt"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("fsRenameNew onto existing = %v, want EEXIST", err)
	}
	if err := f.h.fsRenameNew("a/b/f1.txt", "a/b/f1_moved.txt"); err != nil {
		t.Fatalf("fsRenameNew to free name: %v", err)
	}
	if err := f.h.fsRename("a/b/f1_moved.txt", "a/b/f2.txt"); err != nil {
		t.Fatalf("fsRename overwrite: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(f.root, "a/b/f2.txt")); err != nil || string(b) != "v1" {
		t.Fatalf("overwrite content = %q, %v", b, err)
	}
	if err := f.h.fsRename("a/b/f2.txt", "a/b/c/f2_cross.txt"); err != nil {
		t.Fatalf("fsRename cross-dir: %v", err)
	}

	// 6. Leaf symlink create, rename (same-dir & cross-dir), and remove:
	// MUST operate on the symlink itself and NEVER touch outsideFile!
	if err := f.h.fsSymlink(outsideFile, "a/b/ext_link"); err != nil {
		t.Fatalf("fsSymlink to outsideFile: %v", err)
	}
	if err := f.h.fsSymlink(outsideFile, "a/b/ext_link"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("duplicate fsSymlink = %v, want EEXIST", err)
	}
	if err := f.h.fsRename("a/b/ext_link", "a/b/ext_link_renamed"); err != nil {
		t.Fatalf("rename leaf symlink same-dir: %v", err)
	}
	if err := f.h.fsRename("a/b/ext_link_renamed", "a/b/c/ext_link_moved"); err != nil {
		t.Fatalf("rename leaf symlink cross-dir: %v", err)
	}
	if got, err := os.Readlink(filepath.Join(f.root, "a/b/c/ext_link_moved")); err != nil || got != outsideFile {
		t.Fatalf("Readlink after rename = %q, %v; want %q", got, err, outsideFile)
	}
	if err := f.h.fsRemove("a/b/c/ext_link_moved"); err != nil {
		t.Fatalf("remove leaf symlink: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(f.root, "a/b/c/ext_link_moved")); !os.IsNotExist(err) {
		t.Fatalf("leaf symlink still exists: %v", err)
	}
	assertSnapshotUnchanged(t, "outsideFile untouched by leaf symlink rename/remove", f.outside, outsideBefore)

	// 7. Renaming a file over an existing leaf symlink replaces the symlink itself.
	if err := f.h.fsSymlink(outsideFile, "a/b/c/replace_me_link"); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsRename("a/b/c/f2_cross.txt", "a/b/c/replace_me_link"); err != nil {
		t.Fatalf("rename over leaf symlink: %v", err)
	}
	info, err := os.Lstat(filepath.Join(f.root, "a/b/c/replace_me_link"))
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("expected regular file replacing symlink, got %v, %v", info, err)
	}
	assertSnapshotUnchanged(t, "outsideFile untouched by rename-over-symlink", f.outside, outsideBefore)

	// 8. Remove: regular file, non-empty dir (ENOTEMPTY), empty dir, missing (ENOENT).
	if err := f.h.fsRemove("a/b/c"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("remove non-empty dir = %v, want ENOTEMPTY", err)
	}
	if err := f.h.fsRemove("a/b/c/d"); err != nil {
		t.Fatalf("remove empty dir: %v", err)
	}
	if err := f.h.fsRemove("a/b/c/replace_me_link"); err != nil {
		t.Fatalf("remove regular file: %v", err)
	}
	if err := f.h.fsRemove("a/b/c"); err != nil {
		t.Fatalf("remove now-empty dir: %v", err)
	}
	if err := f.h.fsRemove("a/b/does_not_exist"); !os.IsNotExist(err) {
		t.Fatalf("remove missing = %v, want ENOENT", err)
	}

	// 9. Path traversal / bad segments refused with EINVAL.
	for _, bad := range []string{"../escape", "a/../b", "a/./b", "a\x00b"} {
		if err := f.h.fsRemove(bad); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("fsRemove(%q) = %v, want EINVAL", bad, err)
		}
		if err := f.h.fsMkdirAll(bad, 0o755); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("fsMkdirAll(%q) = %v, want EINVAL", bad, err)
		}
		if err := f.h.fsSymlink("t", bad); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("fsSymlink(%q) = %v, want EINVAL", bad, err)
		}
		if err := f.h.fsRename(bad, "a/ok"); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("fsRename(%q, ok) = %v, want EINVAL", bad, err)
		}
	}

	// 10. Plain-dir mountpoint refused when FUSE identity gate is armed.
	pin.SetFUSEIdentityPath(f.root)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if err := os.WriteFile(filepath.Join(f.root, "a/gated.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := f.h.fsRename("a/gated.txt", "a/gated2.txt"); !errors.Is(err, pin.ErrFUSEIdentityGate) {
		t.Fatalf("gated fsRename = %v, want ErrFUSEIdentityGate", err)
	}
	if err := f.h.fsRemove("a/gated.txt"); !errors.Is(err, pin.ErrFUSEIdentityGate) {
		t.Fatalf("gated fsRemove = %v, want ErrFUSEIdentityGate", err)
	}
	if err := f.h.fsMkdirAll("a/gated_dir/sub", 0o755); !errors.Is(err, pin.ErrFUSEIdentityGate) {
		t.Fatalf("gated fsMkdirAll = %v, want ErrFUSEIdentityGate", err)
	}
	if err := f.h.fsSymlink("t", "a/gated_sym"); !errors.Is(err, pin.ErrFUSEIdentityGate) {
		t.Fatalf("gated fsSymlink = %v, want ErrFUSEIdentityGate", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "a/gated.txt")); err != nil {
		t.Fatalf("gated file was unexpectedly modified: %v", err)
	}
}

// BenchmarkSAVE42PinnedVsPathOps measures local syscall latency of root-pinned
// *at mutations vs raw path-based os.* calls at depth 0 and depth 3.
func BenchmarkSAVE42PinnedVsPathOps(b *testing.B) {
	root := b.TempDir()
	deep := filepath.Join(root, "d1", "d2", "d3")
	if err := os.MkdirAll(deep, 0o755); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "r_a"), []byte("x"), 0o644); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(deep, "d_a"), []byte("x"), 0o644); err != nil {
		b.Fatal(err)
	}

	b.Run("Rename/depth0/os", func(b *testing.B) {
		a, c := filepath.Join(root, "r_a"), filepath.Join(root, "r_b")
		if _, err := os.Stat(a); err != nil {
			a, c = c, a
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := os.Rename(a, c); err != nil {
				b.Fatal(err)
			}
			a, c = c, a
		}
	})
	b.Run("Rename/depth0/pinned", func(b *testing.B) {
		a, c := "r_a", "r_b"
		// Ensure r_a exists.
		if _, err := os.Stat(filepath.Join(root, a)); err != nil {
			a, c = c, a
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := pinnedRename(root, a, c, false); err != nil {
				b.Fatal(err)
			}
			a, c = c, a
		}
	})
	b.Run("Rename/depth3/os", func(b *testing.B) {
		a, c := filepath.Join(deep, "d_a"), filepath.Join(deep, "d_b")
		if _, err := os.Stat(a); err != nil {
			a, c = c, a
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := os.Rename(a, c); err != nil {
				b.Fatal(err)
			}
			a, c = c, a
		}
	})
	b.Run("Rename/depth3/pinned", func(b *testing.B) {
		a, c := "d1/d2/d3/d_a", "d1/d2/d3/d_b"
		if _, err := os.Stat(filepath.Join(root, a)); err != nil {
			a, c = c, a
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := pinnedRename(root, a, c, false); err != nil {
				b.Fatal(err)
			}
			a, c = c, a
		}
	})
	b.Run("MkdirAllExisting/depth3/os", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if err := os.MkdirAll(deep, 0o755); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MkdirAllExisting/depth3/pinned", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if err := pinnedMkdirAll(root, "d1/d2/d3", 0o755); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SymlinkRemove/depth3/os", func(b *testing.B) {
		p := filepath.Join(deep, "bench_sym")
		for i := 0; i < b.N; i++ {
			if err := os.Symlink("t", p); err != nil {
				b.Fatal(err)
			}
			if err := os.Remove(p); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SymlinkRemove/depth3/pinned", func(b *testing.B) {
		rel := "d1/d2/d3/bench_sym"
		for i := 0; i < b.N; i++ {
			if err := pinnedSymlink(root, "t", rel); err != nil {
				b.Fatal(err)
			}
			if err := pinnedRemove(root, rel); err != nil {
				b.Fatal(err)
			}
		}
	})
}
