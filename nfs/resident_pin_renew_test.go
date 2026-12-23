package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"strconv"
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

// The app read the file's row again and found the same file. That ends "ready". The guard sends the pin to the workers, who find all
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

// restartRecords reads the records of proven paths from SQLite again, as the
// next start of the app does.
func restartRecords(t *testing.T, x *boundCacheFixture) {
	t.Helper()
	paths, err := metadata.OpenCachePathEligibility(x.store)
	if err != nil {
		t.Fatal(err)
	}
	x.jfs.handler.cacheBinding.Load().paths = paths
}

func waitForWork(t *testing.T, b *cacheBinding) {
	t.Helper()
	waitForPin(t, "the end of the question", func() bool {
		b.workMu.Lock()
		defer b.workMu.Unlock()
		return b.workActive == 0
	})
}

// The server's refusal comes later than the read waits, or the store is busy
// until the read has given up. Without a network the old bytes are refused then
// and after a restart.
func TestLateRefusalIsRememberedOverARestart(t *testing.T) {
	for _, storeBusy := range []bool{false, true} {
		t.Run(map[bool]string{false: "a late answer", true: "a busy store"}[storeBusy], func(t *testing.T) {
			x := newBoundCacheFixture(t)
			if got, _, err := readClip(x); err != nil || got[0] != 'B' {
				t.Fatalf("first read: %v", err)
			}
			h := x.jfs.handler
			b := h.cacheBinding.Load()
			id, _ := x.store.LookupCachedFileIdentity(pinnedClip)
			folderRead(t, x, metadata.MakeEntry("other.bin", false, 10, time.Unix(1700000001, 7), 5555))
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
			setRedisAttr(t, x, 4243, meta.TypeFile, 2, uint64(len(x.want)), 1700000500)
			folderRead(t, x, folderRow("media", 2, 1700000090))
			held, release, written := make(chan struct{}), make(chan struct{}), make(chan struct{})
			x.store.SetOnScanContentInvalidated(func(string, uint64) { close(held); <-release })
			actual := b.readProof
			var refusals atomic.Int64
			b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
				proof, err := actual(ctx, uuid, name, ids)
				if errors.Is(err, metadata.ErrReadProofOtherFile) && refusals.Add(1) == 1 {
					if storeBusy {
						go func() {
							defer close(written)
							folderRead(t, x, metadata.MakeEntry("other.bin", false, 10, time.Unix(1700000800, 7), 5555))
						}()
						<-held
					} else {
						time.Sleep(250 * time.Millisecond)
					}
				}
				return proof, err
			}
			got := make([]byte, 4096)
			n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, 150*time.Millisecond)
			if n != 0 || err == nil {
				t.Fatalf("%d old bytes: %v", n, err)
			}
			if storeBusy {
				close(release)
				<-written
			}
			waitForWork(t, b)
			if refusals.Load() != 1 {
				t.Fatalf("%d refusals", refusals.Load())
			}
			x.session.SetOnline(false)
			for _, restarted := range []bool{false, true} {
				if restarted {
					restartRecords(t, x)
				}
				if n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, time.Second); n != 0 || !errors.Is(err, cache.ErrCacheMiss) {
					t.Fatalf("restarted %v: %d old bytes, %v", restarted, n, err)
				}
			}
		})
	}
}

// The app dropped a ready pin's list of blocks and nothing else. The guard gets
// the list again: the same list and all blocks on this disk give "ready" back
// without a byte read. Anything else goes to the workers, or stays as it is.
func TestGuardFetchesADroppedListAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		want   pin.PathAnswer
	}{
		"the same list": {func(*testing.T, *boundCacheFixture) {}, pin.PathProven},
		"the same list, a new date of the folder": {func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500)
			folderRead(t, x, folderRow("media", 2, 1700000500))
		}, pin.PathProven},
		"another list": {func(t *testing.T, x *boundCacheFixture) {
			writeBlock(t, x, 78, x.want)
			setRedisList(t, x, boundChunkKey(0), 78, len(x.want))
		}, pin.PathRefused},
		"a block is gone": {func(t *testing.T, x *boundCacheFixture) {
			if err := os.Remove(writeBlock(t, x, 77, x.want)); err != nil {
				t.Fatal(err)
			}
		}, pin.PathRefused},
		"a block is cut short": {func(t *testing.T, x *boundCacheFixture) {
			if err := os.Truncate(writeBlock(t, x, 77, x.want), 100); err != nil {
				t.Fatal(err)
			}
		}, pin.PathRefused},
		"another version": {func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, x.ino, meta.TypeFile, 2, uint64(len(x.want)), 1700000001)
		}, pin.PathRefused},
		"another file at the path": {func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
		}, pin.PathRefused},
		"a list that makes no sense": {func(t *testing.T, x *boundCacheFixture) {
			if err := x.rdb.RPush(context.Background(), boundChunkKey(0), "short").Err(); err != nil {
				t.Fatal(err)
			}
		}, pin.PathNoAnswer},
		"no server": {func(_ *testing.T, x *boundCacheFixture) { x.session.SetOnline(false) }, pin.PathNoAnswer},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, _, provider := readyPin(t)
			before, _ := pins.Get(pinnedClipPath)
			x.jfs.handler.invalidateReadCaches(pinnedClip)
			if pins.IsPinnedReady(pinnedClipPath) {
				t.Fatal("ready without a list of blocks")
			}
			tc.change(t, x)
			if got := guard(t, provider, pins); got != tc.want {
				t.Fatalf("answer %d, want %d", got, tc.want)
			}
			if pins.IsPinnedReady(pinnedClipPath) != (tc.want == pin.PathProven) {
				t.Fatalf("ready %v", pins.IsPinnedReady(pinnedClipPath))
			}
			if tc.want != pin.PathProven {
				return
			}
			if after, _ := pins.Get(pinnedClipPath); after.Generation != before.Generation || !saveMayReplace(t, x) {
				t.Fatal("made again, or not strict")
			}
			x.session.SetOnline(false)
			if got, n, err := readClip(x); err != nil || !bytes.Equal(got, x.want[:n]) {
				t.Fatalf("without a server: %d, %v", n, err)
			}
		})
	}
}

// A pin that came back at a restart gets its list again too.
func TestGuardFetchesTheListOfARestoredPin(t *testing.T) {
	x, pins, pf, provider := readyPin(t)
	pins.RevokeReady(pinnedClipPath)
	if n, err := pf.RestoreReady(context.Background()); err != nil || n != 1 {
		t.Fatalf("restored %d: %v", n, err)
	}
	x.jfs.handler.invalidateReadCaches(pinnedClip)
	if got := guard(t, provider, pins); got != pin.PathProven || !pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("answer %d", got)
	}
}

// Many lists in several round trips, a file with several lists among them. A
// server that is gone in the middle leaves the files before it with theirs.
func TestRefetchGraphsInSeveralRoundTrips(t *testing.T) {
	x := newBoundCacheFixture(t)
	r := x.jfs.handler.cacheReader.Load()
	const small = 1500
	pipe := x.rdb.Pipeline()
	attr := func(size uint64) string {
		return string((&meta.Attr{Typ: meta.TypeFile, Parent: 2, Length: size, Mtime: 1700000000, Mtimensec: 123}).Marshal())
	}
	record := func(slice uint64, size uint32) string {
		var b [24]byte
		binary.BigEndian.PutUint64(b[4:12], slice)
		binary.BigEndian.PutUint32(b[12:16], size)
		binary.BigEndian.PutUint32(b[20:24], size)
		return string(b[:])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const long = 3*cache.ChunkSize + 5
	var files []cache.GraphRequest
	add := func(inode uint64, size int64) {
		pipe.Set(ctx, "i"+strconv.FormatUint(inode, 10), attr(uint64(size)), 0)
		for c := int64(0); c*cache.ChunkSize < size; c++ {
			n := min(size-c*cache.ChunkSize, cache.ChunkSize)
			pipe.RPush(ctx, "c"+strconv.FormatUint(inode, 10)+"_"+strconv.FormatInt(c, 10), record(inode*100+uint64(c), uint32(n)))
		}
		files = append(files, cache.GraphRequest{Inode: inode, Attr: cache.ResidentAttr{Size: size, MtimeNS: 1700000000*1e9 + 123, Valid: true}})
	}
	add(1<<40, long)
	for i := range small {
		add(1<<41+uint64(i), 100)
	}
	add(1<<42, long)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	files[7].Attr.Size++ // another version than the server has
	got, err := r.RefetchGraphs(ctx, files)
	if err != nil {
		t.Fatal(err)
	}
	for i, image := range got {
		if (image.Digest == "") != (i == 7) || i != 7 && !image.Token.Valid() {
			t.Fatalf("file %d: %q", i, image.Digest)
		}
	}
	last := got[len(got)-1].Graph()
	if len(last.Chunks) != 4 || last.Chunks[3].Extents[0].SliceID != 1<<42*100+3 || last.Chunks[3].Extents[0].Len != 5 {
		t.Fatalf("the long file: %+v", last.Chunks)
	}
	// A reconnect compares the same lists, in several round trips too.
	if kept, dropped, err := r.RevalidateMappings(ctx); err != nil || kept != 4+small-1+4 || dropped != 0 {
		t.Fatalf("kept %d, dropped %d: %v", kept, dropped, err)
	}
	// A list that changed on the server ends the promise of its file.
	token := got[0].Token
	x.rdb.Del(ctx, "c"+strconv.FormatUint(1<<40, 10)+"_3")
	if kept, dropped, err := r.RevalidateMappings(ctx); err != nil || dropped != 1 || token.Valid() {
		t.Fatalf("kept %d, dropped %d, promise kept %v: %v", kept, dropped, token.Valid(), err)
	}
	if err := x.rdb.Set(ctx, "setting", `{"UUID":"other-volume","BlockSize":4096}`, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := r.RefetchGraphs(ctx, files[:2]); !errors.Is(err, cache.ErrVolumeBinding) || got[0].Digest != "" {
		t.Fatalf("another volume: %v", err)
	}
}

// The guard asks for nothing that cannot help: no list for a file whose row was
// read again (a worker must read it), and no path when the lists got no answer.
func TestGuardDoesNotAskInVain(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*testing.T, *boundCacheFixture)
		want   pin.PathAnswer
	}{
		"the row was read again": {func(t *testing.T, x *boundCacheFixture) {
			e := metadata.MakeEntry(pinnedClip, false, int64(len(x.want)), time.Unix(1700000000, 123), x.ino)
			e.MtimeNsecKnown = true
			if err := x.store.Insert(e); err != nil {
				t.Fatal(err)
			}
		}, pin.PathRefused},
		"no answer to the lists": {func(_ *testing.T, x *boundCacheFixture) { x.jfs.handler.cacheReader.Load().Stop() }, pin.PathNoAnswer},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, _, provider := readyPin(t)
			x.jfs.handler.invalidateReadCaches(pinnedClip)
			tc.change(t, x)
			b := x.jfs.handler.cacheBinding.Load()
			b.readProofs = func(context.Context, string, []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
				t.Error("asked about the path")
				return nil, errors.New("no")
			}
			if got := guard(t, provider, pins); got != tc.want {
				t.Fatalf("answer %d, want %d", got, tc.want)
			}
			if x.jfs.handler.cacheReader.Load().HasChunkMapping(x.ino, 0) {
				t.Fatal("asked for the list")
			}
		})
	}
}
