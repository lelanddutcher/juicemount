package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// saveMayReplace reports whether a save made offline may replace the clip: it
// needs the strict record (acceptOfflineReplacement).
func saveMayReplace(t *testing.T, x *boundCacheFixture) bool {
	t.Helper()
	binding, valid := x.session.SnapshotBinding()
	id, found := x.store.LookupCachedFileIdentity(pinnedClip)
	if !valid || !found {
		t.Fatal("no volume or no file")
	}
	_, ok := x.paths.SnapshotEligibleCachePath(metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}, id)
	return ok
}

// guard is the part of a guard pass that proves paths.
func guard(t *testing.T, provider *OwnedPinProvider, pins *pin.Store) pin.PathAnswer {
	t.Helper()
	e, ok := pins.Get(pinnedClipPath)
	if !ok {
		t.Fatal("pin missing")
	}
	if !provider.PathOutdated(*e) {
		t.Fatal("the guard does not ask about this pin")
	}
	return provider.ProvePaths(context.Background(), []pin.Entry{*e})[0]
}

func readyPin(t *testing.T) (*boundCacheFixture, *pin.Store, *pin.Prefetcher, *OwnedPinProvider) {
	t.Helper()
	x, pins, pf, provider := ownedPinFixture(t)
	if err := pinWith(t, x, pins, provider, func() {}); err != nil {
		t.Fatal(err)
	}
	if e, _ := pins.Get(pinnedClipPath); !pins.IsPinnedReady(pinnedClipPath) || provider.PathOutdated(*e) {
		t.Fatal("a new pin must be ready, with nothing left to ask")
	}
	return x, pins, pf, provider
}

func waitForPin(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%s did not happen", what)
		}
	}
}

// A teammate replaced the file. The app missed that, and later learns only the
// folder's new date. The next guard pass ends "ready", so that nobody opens the
// old file without a network.
func TestGuardEndsAReadyPinWhoseReplacementWasMissed(t *testing.T) {
	x, pins, pf, _ := readyPin(t)
	setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
	setRedisAttr(t, x, 4243, meta.TypeFile, 2, uint64(len(x.want)), 1700000500)
	setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500)
	mirrorFolder(t, x, 2, 1700000500)
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) }) // one pass, at once
	waitForPin(t, "the return to the workers", func() bool {
		e, _ := pins.Get(pinnedClipPath)
		return e.Status != pin.StatusReady
	})
	if pins.IsPinnedReady(pinnedClipPath) {
		t.Fatal("still ready")
	}
	x.session.SetOnline(false)
	pin.SetOffline(true)
	if f, err := x.jfs.OpenFile(pinnedClip, os.O_RDONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("the old file opens without a network")
	}
}

// A teammate added something beside the file. The pin stays ready all the time,
// and after the next guard pass a save made offline may replace the file.
func TestGuardRenewsAReadyPinAfterANewFolderDate(t *testing.T) {
	x, pins, pf, _ := readyPin(t)
	if !saveMayReplace(t, x) {
		t.Fatal("a new pin must allow an offline save")
	}
	setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500)
	mirrorFolder(t, x, 2, 1700000500)
	if !pins.IsPinnedReady(pinnedClipPath) || saveMayReplace(t, x) {
		t.Fatal("ready, and not strict: that is the state to repair")
	}
	before, _ := pins.Get(pinnedClipPath)
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
	waitForPin(t, "a strict record", func() bool {
		if !pins.IsPinnedReady(pinnedClipPath) {
			t.Fatal("ready ended although the file is the same")
		}
		return saveMayReplace(t, x)
	})
	if after, _ := pins.Get(pinnedClipPath); after.Generation != before.Generation || after.Status != pin.StatusReady {
		t.Fatal("the pin was made again")
	}
}

// A read was refused while the server was changing, so the record is gone, and
// with it "ready". The guard finds the same file and gives both back.
func TestGuardGivesBackARecordThatAReadEnded(t *testing.T) {
	x, pins, pf, _ := readyPin(t)
	before, _ := pins.Get(pinnedClipPath)
	o, err := x.paths.CaptureCachePath(pinnedClip)
	if err != nil {
		t.Fatal(err)
	}
	if err := x.paths.ForgetCachePath(context.Background(), o); err != nil || pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("ready without a record: %v", err)
	}
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
	waitForPin(t, "ready again", func() bool { return pins.IsPinnedReady(pinnedClipPath) })
	if after, _ := pins.Get(pinnedClipPath); after.Generation != before.Generation {
		t.Fatal("the pin was made again")
	}
}

// The app read the file's row or its list of blocks again and found the same
// file. That ends "ready". The guard sends the pin to the workers, who find all
// bytes on this disk; without it the pin waited for hours.
func TestGuardMakesAPinAgainAfterItsRowWasReadAgain(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *boundCacheFixture){
		"row": func(t *testing.T, x *boundCacheFixture) {
			e := metadata.MakeEntry(pinnedClip, false, int64(len(x.want)), time.Unix(1700000000, 123), x.ino)
			e.MtimeNsecKnown = true
			if err := x.store.Insert(e); err != nil {
				t.Fatal(err)
			}
		},
		"a writer that changed nothing": func(_ *testing.T, x *boundCacheFixture) {
			x.jfs.handler.incActiveWriter(pinnedClip)
			x.jfs.handler.decActiveWriter(pinnedClip)
		},
		"list of blocks": func(_ *testing.T, x *boundCacheFixture) { x.jfs.handler.invalidateReadCaches(pinnedClip) },
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, pf, provider := readyPin(t)
			change(t, x)
			if pins.IsPinnedReady(pinnedClipPath) {
				t.Fatal("still ready")
			}
			// Nothing is done while the file is being written here, or offline.
			x.jfs.handler.incActiveWriter(pinnedClip)
			if e, _ := pins.Get(pinnedClipPath); provider.PathOutdated(*e) {
				t.Fatal("asked about a file that is being written")
			}
			x.jfs.handler.decActiveWriter(pinnedClip)
			x.session.SetOnline(false)
			if got := guard(t, provider, pins); got != pin.PathNoAnswer {
				t.Fatalf("answer %d without a server", got)
			}
			x.session.SetOnline(true)
			if err := x.session.Qualify(context.Background()); err != nil {
				t.Fatal(err)
			}
			pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
			pf.Go(func() { pf.PullPending(pf.Context(), 100) })
			waitForPin(t, "ready again", func() bool { return pins.IsPinnedReady(pinnedClipPath) })
		})
	}
}

// What each answer of the server means for a ready pin.
func TestProvePathsAnswers(t *testing.T) {
	replace := func(f func(*boundCacheFixture, []metadata.PathProofRequest) ([]metadata.PathProofResult, error)) func(*testing.T, *boundCacheFixture) {
		return func(_ *testing.T, x *boundCacheFixture) {
			x.jfs.handler.cacheBinding.Load().readProofs = func(_ context.Context, _ string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
				return f(x, q)
			}
		}
	}
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		want   pin.PathAnswer
	}{
		"the same file": {func(*testing.T, *boundCacheFixture) {}, pin.PathProven},
		"another file": {func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
		}, pin.PathRefused},
		"another version": {func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, x.ino, meta.TypeFile, 2, uint64(len(x.want)), 1700000001)
		}, pin.PathRefused},
		"no file": {func(t *testing.T, x *boundCacheFixture) {
			if err := x.rdb.HDel(context.Background(), "d2", "clip.mov").Err(); err != nil {
				t.Fatal(err)
			}
		}, pin.PathRefused},
		"the file was moved below another folder": {func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, x.ino, meta.TypeFile, 77, uint64(len(x.want)), 1700000000)
		}, pin.PathRefused},
		"the file has a second name (a hard link)": {func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, x.ino, meta.TypeFile, 0, uint64(len(x.want)), 1700000000)
		}, pin.PathNoAnswer},
		"no answer": {replace(func(*boundCacheFixture, []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
			return nil, context.DeadlineExceeded
		}), pin.PathNoAnswer},
		"a busy server": {replace(func(_ *boundCacheFixture, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
			return []metadata.PathProofResult{{Err: errors.Join(metadata.ErrReadPathProof, errors.New("BUSY Redis is busy running a script"))}}, nil
		}), pin.PathNoAnswer},
		"no server": {func(_ *testing.T, x *boundCacheFixture) { x.session.SetOnline(false) }, pin.PathNoAnswer},
		"the answer came after the link was lost": {func(_ *testing.T, x *boundCacheFixture) {
			b := x.jfs.handler.cacheBinding.Load()
			actual := b.readProofs
			b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
				answers, err := actual(ctx, uuid, q)
				x.session.SetOnline(false)
				return answers, err
			}
		}, pin.PathNoAnswer},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, _, provider := readyPin(t)
			mirrorFolder(t, x, 2, 1700000500)
			tc.change(t, x)
			if got := guard(t, provider, pins); got != tc.want {
				t.Fatalf("answer %d, want %d", got, tc.want)
			}
			// A refusal ends the promise at once, before the guard acts on it.
			if pins.IsPinnedReady(pinnedClipPath) != (tc.want != pin.PathRefused) || saveMayReplace(t, x) != (tc.want == pin.PathProven) {
				t.Fatalf("ready %v, strict %v", pins.IsPinnedReady(pinnedClipPath), saveMayReplace(t, x))
			}
		})
	}
	t.Run("another volume", func(t *testing.T) {
		x, pins, _, provider := readyPin(t)
		mirrorFolder(t, x, 2, 1700000500)
		if err := x.rdb.Set(context.Background(), "setting", `{"UUID":"other-volume","BlockSize":4096}`, 0).Err(); err != nil {
			t.Fatal(err)
		}
		if got := guard(t, provider, pins); got != pin.PathNoAnswer || !errors.Is(x.jfs.handler.cacheBackendError(), cache.ErrVolumeBinding) {
			t.Fatalf("answer %d, backend %v", got, x.jfs.handler.cacheBackendError())
		}
	})
}

// "Gone" is only for a file that is gone; this Mac's own save is not.
func TestPinSaysWhyItCannotStart(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		says   string
		gone   bool // ends after a few tries
	}{
		"deleted": {func(t *testing.T, x *boundCacheFixture) {
			if err := x.store.Delete(pinnedClip); err != nil {
				t.Fatal(err)
			}
		}, "not at this path any more", true},
		"not uploaded yet": {func(t *testing.T, x *boundCacheFixture) {
			e := metadata.MakeEntry(pinnedClip, false, int64(len(x.want)), time.Unix(1700000000, 123), x.ino)
			e.MtimeNsecKnown, e.LocalOnly = true, true
			if err := x.store.Insert(e); err != nil {
				t.Fatal(err)
			}
		}, "upload of this file is still waiting", false},
		"no exact date": {func(t *testing.T, x *boundCacheFixture) {
			e := metadata.MakeEntry(pinnedClip, false, int64(len(x.want)), time.Unix(1700000000, 0), x.ino)
			if err := x.store.Insert(e); err != nil {
				t.Fatal(err)
			}
		}, "authority unavailable", false},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, _, provider := ownedPinFixture(t)
			tc.change(t, x)
			if err := pinWith(t, x, pins, provider, func() {}); !errors.Is(err, pin.ErrAuthorityUnavailable) {
				t.Fatalf("got %v", err)
			}
			e, _ := pins.Get(pinnedClipPath)
			if !strings.Contains(e.LastError, tc.says) || strings.Contains(e.LastError, "not at this path") != tc.gone ||
				strings.Contains(e.LastError, syscall.ENOENT.Error()) != tc.gone {
				t.Fatalf("the list says %q", e.LastError)
			}
		})
	}
}

// The folder is replaced after the last check before the bytes were read, and
// before they are handed out. The read's own last check looks at the folders
// only when it proved the path itself, so this one must refuse.
func TestReadChecksTheFoldersAgainAfterTheBytes(t *testing.T) {
	x := newBoundCacheFixture(t)
	cf := openBoundCacheFile(t, x)
	if _, err := cf.ReadAt(make([]byte, 4096), 0); err != nil {
		t.Fatal(err)
	}
	h := x.jfs.handler
	id, _ := x.store.LookupCachedFileIdentity(pinnedClip)
	b := h.cacheBinding.Load()
	mirrorFolder(t, x, 2, 1700000090)
	x.session.SetOnline(false) // the branch that proves nothing
	b.beforeCacheRead = func() { mirrorFolder(t, x, 99, 1700000090) }
	got := make([]byte, 4096)
	n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, time.Second)
	if n != 0 || !errors.Is(err, syscall.EAGAIN) || !bytes.Equal(got, make([]byte, len(got))) {
		t.Fatalf("handed out %d bytes of a file in a replaced folder: %v", n, err)
	}
}

// Once the server has said that another file or version is at the path, a later
// read without a server does not hand out the old bytes, also not after a restart.
func TestOfflineReadAfterTheServerRefusedThePath(t *testing.T) {
	for name, replace := range map[string]func(*testing.T, *boundCacheFixture){
		"another file": func(t *testing.T, x *boundCacheFixture) { setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243) },
		"another version": func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, x.ino, meta.TypeFile, 2, uint64(len(x.want)), 1700000001)
		},
	} {
		t.Run(name, func(t *testing.T) {
			x := newBoundCacheFixture(t)
			cf := openBoundCacheFile(t, x)
			got := make([]byte, 4096)
			if _, err := cf.ReadAt(got, 0); err != nil || got[0] != 'B' {
				t.Fatalf("first read: %q %v", got[0], err)
			}
			replace(t, x)
			mirrorFolder(t, x, 2, 1700000090)
			if _, err := cf.ReadAt(got, 0); err != nil || got[0] != 'F' {
				t.Fatalf("read of the replaced file: %q %v", got[0], err)
			}
			x.session.SetOnline(false)
			h := x.jfs.handler
			id, _ := x.store.LookupCachedFileIdentity(pinnedClip)
			for _, restarted := range []bool{false, true} {
				if restarted {
					paths, err := metadata.OpenCachePathEligibility(x.store)
					if err != nil {
						t.Fatal(err)
					}
					h.cacheBinding.Load().paths = paths
				}
				if n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, time.Second); n != 0 || !errors.Is(err, cache.ErrCacheMiss) {
					t.Fatalf("restarted %v: %d old bytes, %v", restarted, n, err)
				}
			}
		})
	}
}

// pinJob is a pin whose bytes were read: Complete comes next.
func pinJob(t *testing.T) (*boundCacheFixture, *ownedPinJob, [sha256.Size]byte, *atomic.Int64) {
	t.Helper()
	x, pins, _, provider := ownedPinFixture(t)
	e, _ := pins.Get(pinnedClipPath)
	claimed, ok, err := pins.ClaimPrefetch(*e)
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	job, err := provider.Capture(context.Background(), claimed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(job.Release)
	var asked atomic.Int64
	b := x.jfs.handler.cacheBinding.Load()
	actual := b.readProof
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		asked.Add(1)
		return actual(ctx, uuid, name, ids)
	}
	return x, job.(*ownedPinJob), sha256.Sum256(x.want), &asked
}

// What ends a pin at once, instead of another question.
func TestPinStopsAsking(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		asked  int64
		stage  string
	}{
		"another volume": {func(t *testing.T, x *boundCacheFixture) {
			if err := x.rdb.Set(context.Background(), "setting", `{"UUID":"other-volume","BlockSize":4096}`, 0).Err(); err != nil {
				t.Fatal(err)
			}
		}, 1, "path_qualification"},
		"no server": {func(_ *testing.T, x *boundCacheFixture) { x.session.SetOnline(false) }, 0, "remote_observation"},
		"another folder, on the server and here": {func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 1, "media", meta.TypeDirectory, 99)
			setRedisAttr(t, x, 99, meta.TypeDirectory, 1, 0, 1700000000)
			setRedisEdge(t, x, 99, "clip.mov", meta.TypeFile, x.ino)
			setRedisAttr(t, x, x.ino, meta.TypeFile, 99, uint64(len(x.want)), 1700000000)
			mirrorFolder(t, x, 99, 1700000000)
		}, 1, "path_qualification"},
	} {
		t.Run(name, func(t *testing.T) {
			x, job, digest, asked := pinJob(t)
			tc.change(t, x)
			if _, err := job.Complete(context.Background(), digest); err == nil || !strings.Contains(err.Error(), tc.stage) || asked.Load() != tc.asked {
				t.Fatalf("asked %d times: %v", asked.Load(), err)
			}
		})
	}
	t.Run("canceled", func(t *testing.T) {
		old := pinProofWaits
		pinProofWaits = []time.Duration{time.Minute}
		t.Cleanup(func() { pinProofWaits = old })
		x, job, digest, asked := pinJob(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		x.jfs.handler.cacheBinding.Load().readProof = func(context.Context, string, string, []uint64) (metadata.RedisPathProof, error) {
			asked.Add(1)
			time.AfterFunc(20*time.Millisecond, cancel)
			return metadata.RedisPathProof{}, errors.New("busy")
		}
		done := make(chan error, 1)
		go func() { _, err := job.Complete(ctx, digest); done <- err }()
		select {
		case err := <-done:
			if err == nil || asked.Load() != 1 {
				t.Fatalf("asked %d times: %v", asked.Load(), err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("a canceled pin waits out the pause")
		}
	})
}

// A read finds out that another file is at the path, after the pin's proof and
// before the pin is ready. The rows are the same; only the record is gone.
func TestPinIsNotReadyAfterTheServerRefusedItsPath(t *testing.T) {
	x, pins, pf, provider := ownedPinFixture(t)
	late := &pinLateProvider{provider, func() {
		o, err := x.paths.CaptureCachePath(pinnedClip)
		if err == nil {
			err = x.paths.ForgetCachePath(context.Background(), o)
		}
		if err != nil {
			t.Error(err)
		}
	}}
	worker := pin.NewPrefetcher(pins, x.fuseRoot, "/volume", 1, late)
	defer worker.StopWithin(5 * time.Second)
	e, _ := pins.Get(pinnedClipPath)
	if err := worker.EnqueueWait(context.Background(), *e); err == nil || pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("ready without a record: %v", err)
	}
	if n, err := pf.RestoreReady(context.Background()); err != nil || n != 0 {
		t.Fatalf("restored %d: %v", n, err)
	}
}

// At a restart the promise comes back only with its record, its folder and its
// bytes.
func TestReadyPinIsRestoredOnlyWithItsRecord(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		want   bool
	}{
		"nothing changed": {func(*testing.T, *boundCacheFixture) {}, true},
		"no record": {func(t *testing.T, x *boundCacheFixture) {
			o, err := x.paths.CaptureCachePath(pinnedClip)
			if err != nil {
				t.Fatal(err)
			}
			if err := x.paths.ForgetCachePath(context.Background(), o); err != nil {
				t.Fatal(err)
			}
		}, false},
		"another folder, proven again": {func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 1, "media", meta.TypeDirectory, 99)
			setRedisAttr(t, x, 99, meta.TypeDirectory, 1, 0, 1700000000)
			setRedisEdge(t, x, 99, "clip.mov", meta.TypeFile, x.ino)
			setRedisAttr(t, x, x.ino, meta.TypeFile, 99, uint64(len(x.want)), 1700000000)
			mirrorFolder(t, x, 99, 1700000000)
			if _, err := openBoundCacheFile(t, x).ReadAt(make([]byte, 4096), 0); err != nil || !saveMayReplace(t, x) {
				t.Fatalf("the new path was not proven: %v", err)
			}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, pf, _ := readyPin(t)
			pins.RevokeReady(pinnedClipPath)
			tc.change(t, x)
			if n, err := pf.RestoreReady(context.Background()); err != nil || (n == 1) != tc.want || pins.IsPinnedReady(pinnedClipPath) != tc.want {
				t.Fatalf("restored %d: %v", n, err)
			}
		})
	}
}
