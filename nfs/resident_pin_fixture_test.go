package nfs

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// pinBoundClip pins the fixture's clip. Nothing works on the pin yet.
func pinBoundClip(t *testing.T, x *boundCacheFixture, size int64) (*pin.Store, *pin.Prefetcher, *OwnedPinProvider, string) {
	t.Helper()
	h := x.jfs.handler
	h.sidecar.enabled = false
	pinDBPath := filepath.Join(t.TempDir(), "pins.db")
	ps, err := pin.Open(pinDBPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ps.Close() })
	h.SetPinStore(ps, "/volume")
	provider := NewOwnedPinProvider(h, ps)
	if err := ps.SetReadyValidator(provider.Current); err != nil {
		t.Fatal(err)
	}
	if err := ps.SetReadyRevoker(provider.Revoke); err != nil {
		t.Fatal(err)
	}
	pf := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
	t.Cleanup(func() {
		if !pf.StopWithin(5 * time.Second) {
			t.Error("prefetch worker did not join")
		}
	})
	if err := ps.Pin("/volume/media/clip.mov", size, "/volume"); err != nil {
		t.Fatal(err)
	}
	// The fixture's FUSE source is a regular test file, not a FUSEManager.
	// Supply the selected cache volume policy that a real admitted mount would
	// publish before its pin worker starts.
	cacheDir, err := cache.VolumeCacheDir(x.volumeUUID)
	if err != nil {
		t.Fatal(err)
	}
	cacheRoot := filepath.Dir(filepath.Dir(filepath.Dir(cacheDir)))
	var cacheStat syscall.Stat_t
	var volumeStat syscall.Statfs_t
	if err := syscall.Stat(cacheRoot, &cacheStat); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Statfs(cacheRoot, &volumeStat); err != nil {
		t.Fatal(err)
	}
	free := int64(volumeStat.Bsize) * int64(volumeStat.Bavail)
	if free < 4*size {
		t.Fatal("test cache volume lacks a full pinned working set")
	}
	pin.SetCachePolicy(free/2, free/4, cacheRoot, uint64(cacheStat.Dev), true)
	t.Cleanup(func() { pin.SetCachePolicy(0, 0, "", 0, false) })
	if v := pin.ComputeCapacity(ps, cacheRoot); !v.PolicyKnown || v.CacheCapacityBytes < size {
		t.Fatalf("test cache policy did not admit source: %+v", v)
	}
	return ps, pf, provider, pinDBPath
}

// ownedPinFixture is one pinned file of 64 KiB, whose block is on this
// machine's disk. ownedPinThreeChunkFixture is the long one.
func ownedPinFixture(t *testing.T) (*boundCacheFixture, *pin.Store, *pin.Prefetcher, *OwnedPinProvider) {
	t.Helper()
	x := newBoundCacheFixture(t)
	path := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(path, x.want, 0600); err != nil { // in place: the inode stays
		t.Fatal(err)
	}
	if mtime := time.Unix(1700000000, 123); os.Chtimes(path, mtime, mtime) != nil {
		t.Fatal("date not set")
	}
	ps, pf, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
	return x, ps, pf, provider
}

// This wrapper changes an actual captured authority after the prefetcher's
// final source proof, just before Complete. It does not replace Complete or
// manufacture the error that is saved to the pin store.
type pinStageProvider struct {
	*OwnedPinProvider
	afterSource func()
}

func (p *pinStageProvider) Capture(ctx context.Context, e pin.Entry) (pin.OwnedAuthorityJob, error) {
	job, err := p.OwnedPinProvider.Capture(ctx, e)
	if err != nil {
		return nil, err
	}
	return &pinStageJob{OwnedAuthorityJob: job, afterSource: p.afterSource}, nil
}

type pinStageJob struct {
	pin.OwnedAuthorityJob
	afterSource func()
	once        sync.Once
}

func (j *pinStageJob) SourceCurrent() bool {
	current := j.OwnedAuthorityJob.SourceCurrent()
	if current {
		j.once.Do(j.afterSource)
	}
	return current
}
