//go:build !serviceclient

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// C-H6 through the bridge: Pin of a folder with an unreadable subfolder pins
// what it read and shows the rest on the root in /cache-status; a later walk
// through the FUSE mount pins the clip a teammate added.
func TestPinFolderWalksAgainThroughTheMount(t *testing.T) {
	ps, pf := pinJobFixture(t)
	fuse := t.TempDir()
	const mount = "/Volumes/zpool"
	reel := filepath.Join(fuse, "reel")
	for _, f := range []string{"day1/a.mov", "day2/b.mov"} {
		p := filepath.Join(reel, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("clip"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	day2 := filepath.Join(reel, "day2")
	if err := os.Chmod(day2, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(day2, 0o755) })
	globalMu.Lock()
	oldMount, oldFUSE, oldPS, oldPF := globalMountPath, globalFUSEPath, globalPinStore, globalPrefetcher
	globalMountPath, globalFUSEPath, globalPinStore, globalPrefetcher = mount, fuse, ps, pf
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalMountPath, globalFUSEPath, globalPinStore, globalPrefetcher = oldMount, oldFUSE, oldPS, oldPF
		globalMu.Unlock()
	})

	root := mount + "/reel"
	if !schedulePinWalkWithStore(pf, ps, nil, nil, root, reel, mount, fuse) {
		t.Fatal("pin walk refused")
	}
	deadline := time.Now().Add(10 * time.Second)
	var r pin.RootSummary
	for time.Now().Before(deadline) {
		if cs := engineCacheStatus(); len(cs.Roots) == 1 && len(cs.Scanning) == 0 {
			r = cs.Roots[0]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r.Root != root || r.TotalFiles != 1 || r.UnreadableFolders != 1 || !strings.Contains(r.WalkError, root+"/day2") || strings.Contains(r.WalkError, fuse) {
		t.Fatalf("root after pinning past an unreadable folder = %+v", r)
	}

	if err := os.Chmod(day2, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reel, "day1", "new.mov"), []byte("clip!"), 0o644); err != nil {
		t.Fatal(err)
	}
	// No FUSE mount (JM_ENGINE=direct) or no mount path: nothing is walked,
	// never the user-facing mount itself.
	if pinRootWalkerFor(mount, "") != nil || pinRootWalkerFor("", fuse) != nil {
		t.Fatal("a walker without both mount paths would walk the NFS mount")
	}
	if rep := pf.SyncPinRoots(context.Background(), pinRootWalkerFor(mount, fuse)); rep.Added != 2 || rep.Failed != 0 {
		t.Fatalf("walk again = %+v; want the new clip and day2 pinned", rep)
	}
	if e, ok := ps.Get(root + "/day1/new.mov"); !ok || e.Size != 5 || e.PinRoot != root {
		t.Fatalf("new clip = %+v, %v; want pinned under %s by its mount path", e, ok, root)
	}
	if r := engineCacheStatus().Roots[0]; r.TotalFiles != 3 || r.WalkError != "" || r.UnreadableFolders != 0 {
		t.Fatalf("root after a clean walk = %+v", r)
	}
}
