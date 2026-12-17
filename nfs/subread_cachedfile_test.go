package nfs

import (
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

func TestCachedFileSubreadSize(t *testing.T) {
	const mib = 1 << 20

	t.Run("nil-and-plain-cold-return-zero", func(t *testing.T) {
		var nilFile *cachedFile
		if got := nilFile.SubreadSize(0); got != 0 {
			t.Fatalf("nil.SubreadSize = %d, want 0", got)
		}
		plain := &cachedFile{name: "clip.mov", inode: 10}
		if got := plain.SubreadSize(0); got != 0 {
			t.Fatalf("plain.SubreadSize = %d, want 0", got)
		}
	})

	t.Run("local-proofs-and-owned-pin", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			f    *cachedFile
		}{
			{"snapshotProof", &cachedFile{snapshotProof: &sidecarSnapshotHandle{}}},
			{"sidecarProof", &cachedFile{sidecarProof: &sidecarReadProof{}}},
			{"ownedPin", &cachedFile{pinGeneration: "gen-1"}},
		} {
			if got := tc.f.SubreadSize(0); got != mib {
				t.Fatalf("%s: SubreadSize = %d, want %d", tc.name, got, mib)
			}
		}
	})

	t.Run("active-spool", func(t *testing.T) {
		spool, _ := newTestDrainer(t, DrainerConfig{})
		entry, err := spool.OpenWrite("spooled.mov")
		if err != nil {
			t.Fatal(err)
		}
		defer entry.ReleaseHandle()

		h := &JuiceMountHandler{}
		h.spool.Store(spool)
		f := &cachedFile{name: "spooled.mov", handler: h}
		if got := f.SubreadSize(0); got != mib {
			t.Fatalf("spooled SubreadSize = %d, want %d", got, mib)
		}
		other := &cachedFile{name: "remote.mov", handler: h}
		if got := other.SubreadSize(0); got != 0 {
			t.Fatalf("non-spooled SubreadSize = %d, want 0", got)
		}
	})

	t.Run("verified-ssd-chunk-mapping", func(t *testing.T) {
		cr := cache.NewReader(t.TempDir(), cache.DefaultBlockSize, nil)
		// Seed sliceCache directly via snapshot/in-package helper or verify miss -> 0.
		f := &cachedFile{cacheReader: cr, inode: 42}
		if got := f.SubreadSize(0); got != 0 {
			t.Fatalf("cold cacheReader SubreadSize = %d, want 0", got)
		}
		// Conflict disables SSD serving -> 0.
		conflict := &cachedFile{cacheReader: cr, inode: 42, cacheIdentityConflict: true}
		if got := conflict.SubreadSize(0); got != 0 {
			t.Fatalf("conflict SubreadSize = %d, want 0", got)
		}
	})

	t.Run("non-fuse-engine-classfast-only", func(t *testing.T) {
		eng := &prefetchMockEngine{poolMockEngine: newPoolMockEngine()}
		eng.caps = EngineCaps{UsesFUSE: false, SupportsDirectPrefetch: true, ReadLaneWidth: 32}
		h := &JuiceMountHandler{engine: eng}
		f := &cachedFile{name: "fast.mov", inode: 50, handler: h}

		forceDefaultClass(t, netprofile.ClassFast)
		if got := f.SubreadSize(0); got != mib {
			t.Fatalf("non-FUSE ClassFast SubreadSize = %d, want %d", got, mib)
		}
		for _, cls := range []netprofile.LinkClass{netprofile.ClassMedium, netprofile.ClassSlow, netprofile.ClassMetered} {
			forceDefaultClass(t, cls)
			if got := f.SubreadSize(0); got != 0 {
				t.Fatalf("non-FUSE %s SubreadSize = %d, want 0", cls, got)
			}
		}

		// UsesFUSE=true returns 0 (falls back to effectiveSubreadSize).
		eng.caps.UsesFUSE = true
		forceDefaultClass(t, netprofile.ClassFast)
		if got := f.SubreadSize(0); got != 0 {
			t.Fatalf("UsesFUSE ClassFast SubreadSize = %d, want 0", got)
		}
	})
}

func TestColdSubreadDurScaling(t *testing.T) {
	if got := coldSubreadDurFor(256 * 1024); got != 3*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(256KiB) = %v, want 3ms", got)
	}
	if got := coldSubreadDurFor(512 * 1024); got != 6*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(512KiB) = %v, want 6ms", got)
	}
	if got := coldSubreadDurFor(1 << 20); got != 12*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(1MiB) = %v, want 12ms", got)
	}
	if got := coldSubreadDurFor(4096); got != 3*time.Millisecond {
		t.Fatalf("coldSubreadDurFor(4KiB) = %v, want 3ms", got)
	}
}

func TestReadQoSAndPendingReadKeyOneMiB(t *testing.T) {
	const mib = 1 << 20
	q := newReadQoS(1, 1, func() netprofile.LinkClass { return netprofile.ClassSlow })
	// Hold the interactive lane; a 1 MiB read at off=0 must use bulk, not wait on interactive.
	q.interactive <- struct{}{}
	defer func() { <-q.interactive }()

	rel := q.acquire(0, mib)
	rel()

	// pendingReadKey builds a valid 1 MiB key for non-sidecar regular files.
	f := &cachedFile{
		name:       "media/clip.mov",
		inode:      99,
		cachedInfo: &snapshotFileInfo{size: 10 << 20},
	}
	lease := &readHandleLease{h: &fuseReadHandle{ino: 99, epoch: 3}}
	key := f.pendingReadKey(lease, 0, mib)
	if key == nil || key.n != mib || key.off != 0 || key.ino != 99 || key.epoch != 3 {
		t.Fatalf("pendingReadKey(1MiB) = %+v, want ino=99 epoch=3 off=0 n=%d", key, mib)
	}
}
