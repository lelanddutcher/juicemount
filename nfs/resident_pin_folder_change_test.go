package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// These tests are about a teammate who works in a folder while this Mac pins
// it, or after it did. The teammate's change is made in Redis
// (startBoundRedis); the app's mirror hears of the file at once, and of the folder's own new date late
// or never, as in the product.

const pinnedClip, pinnedClipPath = "media/clip.mov", "/volume/media/clip.mov"

func setRedisAttr(t *testing.T, x *boundCacheFixture, inode uint64, typ uint8, parent, size uint64, sec int64) {
	t.Helper()
	attr := (&meta.Attr{Typ: typ, Parent: meta.Ino(parent), Length: size, Mtime: sec, Mtimensec: 123}).Marshal()
	if err := x.rdb.Set(context.Background(), "i"+strconv.FormatUint(inode, 10), attr, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

func setRedisEdge(t *testing.T, x *boundCacheFixture, parent uint64, name string, typ byte, inode uint64) {
	t.Helper()
	edge := make([]byte, 9)
	edge[0] = typ
	binary.BigEndian.PutUint64(edge[1:], inode)
	if err := x.rdb.HSet(context.Background(), "d"+strconv.FormatUint(parent, 10), name, edge).Err(); err != nil {
		t.Fatal(err)
	}
}

// mirrorFolder is what the app does when it reads the folder's parent again.
func mirrorFolder(t *testing.T, x *boundCacheFixture, inode uint64, sec int64) {
	t.Helper()
	e := metadata.MakeEntry("media", true, 0, time.Unix(sec, 123), inode)
	e.MtimeNsecKnown = true
	if err := x.store.Insert(e); err != nil {
		t.Fatal(err)
	}
}

// pinWith pins the clip. between runs after the bytes were read and before the
// pin asks the server for its proof.
func pinWith(t *testing.T, x *boundCacheFixture, pins *pin.Store, provider *OwnedPinProvider, between func()) error {
	t.Helper()
	worker := pin.NewPrefetcher(pins, x.fuseRoot, "/volume", 1, &pinStageProvider{OwnedPinProvider: provider, afterSource: between})
	t.Cleanup(func() {
		if !worker.StopWithin(5 * time.Second) {
			t.Error("pin worker did not stop")
		}
	})
	e, ok := pins.Get(pinnedClipPath)
	if !ok {
		t.Fatal("pin missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	return worker.EnqueueWait(ctx, *e)
}

func TestPinGetsReadyWhileATeammateWorksInTheFolder(t *testing.T) {
	for _, tc := range []struct {
		name    string
		between func(*testing.T, *boundCacheFixture)
	}{
		{"the app has the folder's old date", func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 2, "new.mov", meta.TypeFile, 4242)
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000090)
		}},
		{"the app learns the folder's new date", func(t *testing.T, x *boundCacheFixture) {
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000090)
			mirrorFolder(t, x, 2, 1700000090)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x, pins, _, provider := ownedPinFixture(t)
			if err := pinWith(t, x, pins, provider, func() { tc.between(t, x) }); err != nil {
				t.Fatalf("the unchanged file did not get ready: %v", err)
			}
			if !pins.IsPinnedReady(pinnedClipPath) {
				t.Fatal("not ready")
			}
		})
	}
}

// The pin must not get ready when the path leads to another file now, or to
// another version, also when only the server knows it.
func TestPinIsRefusedWhenThePathLeadsElsewhere(t *testing.T) {
	old := pinProofWaits
	pinProofWaits = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { pinProofWaits = old })
	for name, between := range map[string]func(*testing.T, *boundCacheFixture, uint64, uint64){
		"another folder has its name": func(t *testing.T, x *boundCacheFixture, ino, size uint64) {
			setRedisEdge(t, x, 1, "media", meta.TypeDirectory, 99)
			setRedisAttr(t, x, 99, meta.TypeDirectory, 1, 0, 1700000000)
			setRedisEdge(t, x, 99, "clip.mov", meta.TypeFile, ino)
			setRedisAttr(t, x, ino, meta.TypeFile, 99, size, 1700000000)
		},
		"the folder was renamed": func(t *testing.T, x *boundCacheFixture, _, _ uint64) {
			setRedisEdge(t, x, 1, "media-2", meta.TypeDirectory, 2)
			if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
				t.Fatal(err)
			}
		},
		"another file has its name, with its size and date": func(t *testing.T, x *boundCacheFixture, _, size uint64) {
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
			setRedisAttr(t, x, 4243, meta.TypeFile, 2, size, 1700000000)
		},
		"the file was changed in place": func(t *testing.T, x *boundCacheFixture, ino, size uint64) {
			setRedisAttr(t, x, ino, meta.TypeFile, 2, size, 1700000001)
		},
		"an older file was restored": func(t *testing.T, x *boundCacheFixture, ino, size uint64) {
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1600000000)
			setRedisAttr(t, x, ino, meta.TypeFile, 2, size, 1600000000)
		},
		"the app heard of another folder": func(t *testing.T, x *boundCacheFixture, _, _ uint64) {
			mirrorFolder(t, x, 99, 1700000000)
		},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, _, provider := ownedPinFixture(t)
			inode, size := x.ino, int64(len(x.want))
			err := pinWith(t, x, pins, provider, func() { between(t, x, inode, uint64(size)) })
			if !errors.Is(err, pin.ErrAuthorityUnavailable) {
				t.Fatalf("got %v", err)
			}
			if pins.IsPinnedReady(pinnedClipPath) {
				t.Fatal("ready for a path that leads elsewhere")
			}
		})
	}
}

// The pin list says so when a file has left its path.
func TestPinSaysThatItsFileIsGone(t *testing.T) {
	x, pins, _, provider := ownedPinFixture(t)
	if err := x.store.Delete(pinnedClip); err != nil {
		t.Fatal(err)
	}
	if err := pinWith(t, x, pins, provider, func() {}); !errors.Is(err, pin.ErrAuthorityUnavailable) {
		t.Fatalf("got %v", err)
	}
	e, _ := pins.Get(pinnedClipPath)
	if e.Status != pin.StatusFailed || !strings.Contains(e.LastError, "not at this path any more") {
		t.Fatalf("status %v: %q", e.Status, e.LastError)
	}
}

// Rows of other files land between every question and its answer, as they do on
// a far link while a teammate renders. They refuse nothing.
func TestPinDoesNotMindRowsOfOtherFiles(t *testing.T) {
	x, pins, _, provider := ownedPinFixture(t)
	b := x.jfs.handler.cacheBinding.Load()
	actual := b.readProof
	var asked atomic.Int64
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		n := asked.Add(1)
		proof, err := actual(ctx, uuid, name, ids)
		e := metadata.MakeEntry("media/other-"+strconv.FormatInt(n, 10)+".mov", false, 5, time.Unix(1700000005, 0), uint64(7000+n))
		if err := x.store.Insert(e); err != nil {
			t.Error(err)
		}
		return proof, err
	}
	if err := pinWith(t, x, pins, provider, func() {}); err != nil {
		t.Fatalf("after %d questions: %v", asked.Load(), err)
	}
	if asked.Load() != 1 || !pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("asked %d times, ready %v", asked.Load(), pins.IsPinnedReady(pinnedClipPath))
	}
}

// A new date of the folder that lands between question and answer refuses the
// proof. The pin asks again at once, instead of 30 s later.
func TestPinAsksAgainWhenTheFolderDateCameBetween(t *testing.T) {
	x, pins, _, provider := ownedPinFixture(t)
	b := x.jfs.handler.cacheBinding.Load()
	actual := b.readProof
	var asked atomic.Int64
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		n := asked.Add(1)
		proof, err := actual(ctx, uuid, name, ids)
		if n <= 3 {
			mirrorFolder(t, x, 2, 1700000005+n)
		}
		return proof, err
	}
	if err := pinWith(t, x, pins, provider, func() {}); err != nil {
		t.Fatalf("after %d questions: %v", asked.Load(), err)
	}
	if asked.Load() != 4 || !pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("asked %d times, ready %v", asked.Load(), pins.IsPinnedReady(pinnedClipPath))
	}
}

// The app hears of the folder's new date after the proof, before the pin is
// ready.
func TestPinGetsReadyWhenTheFolderDateComesAfterTheProof(t *testing.T) {
	for _, tc := range []struct {
		folder uint64
		ready  bool
	}{{2, true}, {99, false}} {
		x, pins, _, provider := ownedPinFixture(t)
		late := &pinLateProvider{provider, func() { mirrorFolder(t, x, tc.folder, 1700000090) }}
		worker := pin.NewPrefetcher(pins, x.fuseRoot, "/volume", 1, late)
		e, _ := pins.Get(pinnedClipPath)
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		err := worker.EnqueueWait(ctx, *e)
		cancel()
		if !worker.StopWithin(5 * time.Second) {
			t.Error("pin worker did not stop")
		}
		if (err == nil) != tc.ready || pins.IsPinnedReady(pinnedClipPath) != tc.ready {
			t.Fatalf("folder %d: ready %v: %v", tc.folder, pins.IsPinnedReady(pinnedClipPath), err)
		}
	}
}

// pinLateProvider runs after between Complete and Finalize.
type pinLateProvider struct {
	*OwnedPinProvider
	after func()
}

type pinLateJob struct {
	pin.OwnedAuthorityJob
	after func()
}

func (p *pinLateProvider) Capture(ctx context.Context, e pin.Entry) (pin.OwnedAuthorityJob, error) {
	job, err := p.OwnedPinProvider.Capture(ctx, e)
	if err != nil {
		return nil, err
	}
	return &pinLateJob{job, p.after}, nil
}

func (j *pinLateJob) Complete(ctx context.Context, digest [sha256.Size]byte) ([]byte, error) {
	authority, err := j.OwnedAuthorityJob.Complete(ctx, digest)
	j.after()
	return authority, err
}

// It does not ask again once this Mac knows that the file is another one.
func TestPinDoesNotAskAgainForAChangedFile(t *testing.T) {
	x, pins, _, provider := ownedPinFixture(t)
	inode, size := x.ino, int64(len(x.want))
	b := x.jfs.handler.cacheBinding.Load()
	actual := b.readProof
	var asked atomic.Int64
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		asked.Add(1)
		e := metadata.MakeEntry(pinnedClip, false, size, time.Unix(1700000009, 0), inode)
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Error(err)
		}
		return actual(ctx, uuid, name, ids)
	}
	if err := pinWith(t, x, pins, provider, func() {}); err == nil || !strings.Contains(err.Error(), "path_qualification") {
		t.Fatalf("got %v", err)
	}
	if asked.Load() != 1 || pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("asked %d times, ready %v", asked.Load(), pins.IsPinnedReady(pinnedClipPath))
	}
}

// A ready pin stays ready when a teammate adds something beside the file, also
// over a restart, and with no question to the server. It ends with the file or
// its folder.
func TestReadyPinOutlivesANewFolderDate(t *testing.T) {
	x, pins, pf, provider := ownedPinFixture(t)
	inode, size := x.ino, int64(len(x.want))
	if err := pinWith(t, x, pins, provider, func() {}); err != nil {
		t.Fatal(err)
	}
	b := x.jfs.handler.cacheBinding.Load()
	b.readProof = func(context.Context, string, string, []uint64) (metadata.RedisPathProof, error) {
		t.Error("a ready pin asked the server")
		return metadata.RedisPathProof{}, errors.New("no server")
	}
	mirrorFolder(t, x, 2, 1700000090)
	if !pins.IsPinnedReady(pinnedClipPath) {
		t.Fatal("a new date of the folder ended the promise")
	}
	// As at the next start: the promise is checked again from the disk alone.
	pins.RevokeReady(pinnedClipPath)
	if n, err := pf.RestoreReady(context.Background()); err != nil || n != 1 || !pins.IsPinnedReady(pinnedClipPath) {
		t.Fatalf("restored %d: %v", n, err)
	}
	for name, change := range map[string]func(){
		"file": func() {
			e := metadata.MakeEntry(pinnedClip, false, size, time.Unix(1700000001, 0), inode)
			e.MtimeNsecKnown = true
			if err := x.store.Insert(e); err != nil {
				t.Fatal(err)
			}
		},
		"folder": func() { mirrorFolder(t, x, 99, 1700000090) },
	} {
		change()
		if pins.IsPinnedReady(pinnedClipPath) {
			t.Fatalf("ready after another %s took its place", name)
		}
		e, _ := pins.Get(pinnedClipPath)
		if provider.ValidateReady(context.Background(), *e) {
			t.Fatalf("restored after another %s took its place", name)
		}
	}
}

// Ordinary reads. A new date of the folder makes the next read prove the path
// again, and the bytes still come from this Mac's disk ('B'; the server has
// 'F'). When the server says that the file is another one, they do not, also
// when the app has not heard of it.
func TestReadAfterANewFolderDateAsksTheServerOnce(t *testing.T) {
	x := newBoundCacheFixture(t)
	cf := openBoundCacheFile(t, x)
	b := x.jfs.handler.cacheBinding.Load()
	actual := b.readProof
	var asked atomic.Int64
	b.readProof = func(ctx context.Context, uuid, name string, ids []uint64) (metadata.RedisPathProof, error) {
		asked.Add(1)
		return actual(ctx, uuid, name, ids)
	}
	read := func(want byte, questions int64) {
		t.Helper()
		got := make([]byte, 4096)
		asked.Store(0)
		if n, err := cf.ReadAt(got, 0); err != nil || n != len(got) {
			t.Fatalf("read %d: %v", n, err)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{want}, len(got))) || asked.Load() != questions {
			t.Fatalf("got %q, want %q; asked %d times, want %d", got[0], want, asked.Load(), questions)
		}
	}
	setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000090) // only the server knows
	read('B', 1)
	read('B', 0)
	mirrorFolder(t, x, 2, 1700000090)
	read('B', 1)
	read('B', 0)
	// The app missed that the file was replaced, but hears of its folder.
	setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
	setRedisAttr(t, x, 4243, meta.TypeFile, 2, uint64(len(x.want)), 1700000000)
	mirrorFolder(t, x, 2, 1700000095)
	read('F', 1)
}

// With no server to ask, a new date of the folder is no reason to refuse the
// bytes on this Mac's disk; another folder is.
func TestOfflineReadAfterANewFolderDate(t *testing.T) {
	x := newBoundCacheFixture(t)
	cf := openBoundCacheFile(t, x)
	got := make([]byte, len(x.want))
	if _, err := cf.ReadAt(got, 0); err != nil || !bytes.Equal(got, x.want) {
		t.Fatalf("first read: %v", err)
	}
	mirrorFolder(t, x, 2, 1700000090)
	x.session.SetOnline(false)
	pin.SetOffline(true)
	clear(got)
	if n, err := cf.ReadAt(got, 0); err != nil || n != len(got) || sha256.Sum256(got) != sha256.Sum256(x.want) || cf.lease != nil {
		t.Fatalf("offline read %d: %v", n, err)
	}
	mirrorFolder(t, x, 99, 1700000090)
	clear(got)
	if n, err := cf.ReadAt(got, 0); err != nil || n != len(got) || !bytes.Equal(got, bytes.Repeat([]byte{'F'}, len(got))) {
		t.Fatalf("another folder's file did not come from the volume: %d %v, %q", n, err, got[0])
	}
}

// A folder that gets another inode while the bytes are read ends the read.
func TestReadEndsWhenTheFolderIsReplacedMeanwhile(t *testing.T) {
	x := newBoundCacheFixture(t)
	cf := openBoundCacheFile(t, x)
	if _, err := cf.ReadAt(make([]byte, 4096), 0); err != nil {
		t.Fatal(err)
	}
	b := x.jfs.handler.cacheBinding.Load()
	b.beforeCacheRead = func() { mirrorFolder(t, x, 2, 1700000090) }
	got := make([]byte, 4096)
	if n, err := cf.ReadAt(got, 0); err != nil || n != len(got) || !bytes.Equal(got, x.want[:n]) {
		t.Fatalf("a new date of the folder ended the read: %d %v", n, err)
	}
	b.beforeCacheRead = func() { mirrorFolder(t, x, 99, 1700000090) }
	clear(got)
	if n, err := cf.ReadAt(got, 0); err == nil || n != 0 || !bytes.Equal(got, make([]byte, len(got))) {
		t.Fatalf("read on in a replaced folder: %d %v", n, err)
	}
}
