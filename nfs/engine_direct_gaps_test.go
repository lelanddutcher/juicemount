package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// trashedClient answers an open of inode 100 as the helper answers a file that
// is in the trash or gone, once stale is set.
type trashedClient struct {
	*pubDoorClient
	stale bool
}

func (c *trashedClient) Open(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if ino == 100 && c.stale {
		return 0, wire.Attr{}, syscall.ESTALE
	}
	return c.pubDoorClient.Open(ctx, ino, flags)
}

// put gives name the file ino with body, on the volume.
func (c *trashedClient) put(name string, ino uint64, body string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.children[1][name], c.data[ino] = ino, []byte(body)
	c.attrs[ino] = wire.Attr{Inode: ino, Type: 1, Mode: 0o644, Nlink: 1, Size: uint64(len(body))}
}

// A read without a mount never gets the bytes of a file that a teammate took
// from its name, and gets "no such file" for one they deleted.
func TestDirectReadOfAFileATeammateReplacedOrDeleted(t *testing.T) {
	for _, name := range []string{"replaced", "renamed away and replaced", "replaced under a pooled handle",
		"one of two names deleted", "moved here and not yet there", "deleted", "deleted hard link"} {
		t.Run(name, func(t *testing.T) {
			cl := &trashedClient{pubDoorClient: newPubDoorClient()}
			eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = eng.Close() })
			h := NewHandler(newMetaPathStore(t), "", WithEngine(eng))
			t.Cleanup(func() { h.StopHandler() })
			shortWait(t, 500*time.Millisecond)
			redis := (&peerVolume{t: t, h: h}).redis()
			if err := h.store.Insert(metadata.MakeEntry("a.mov", false, 4, time.Now(), 100)); err != nil {
				t.Fatal(err)
			}
			read := func(want string) {
				t.Helper()
				f, err := (&juiceFS{handler: h}).OpenFile("a.mov", os.O_RDONLY, 0)
				if want == "" {
					if !errors.Is(err, fs.ErrNotExist) {
						t.Fatalf("open = %v, want no such file", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				buf := make([]byte, 4)
				if _, err := f.ReadAt(buf, 0); err != nil || string(buf) != want {
					t.Fatalf("read = %q, %v; want %q", buf, err, want)
				}
			}
			replace := func() {
				cl.put("a.mov", 200, "new!")
				redis.set(1, map[string]uint64{"a.mov": 200})
			}
			cl.put("a.mov", 100, "old!")
			redis.set(1, map[string]uint64{"a.mov": 100})
			switch name {
			case "replaced": // the old number is in the trash
				cl.stale = true
				replace()
				read("new!")
			case "renamed away and replaced": // the old number lives on
				cl.put("a.bak", 100, "old!")
				replace()
				read("new!")
			case "replaced under a pooled handle":
				read("old!")
				if n := len(cl.lookups); n != 1 {
					t.Fatalf("a cold read asked for the name %d times", n)
				}
				cl.put("a.bak", 100, "old!")
				replace()
				f := &cachedFile{name: "a.mov", handler: h, reads: h.reads, inode: 100, arrived: time.Now(), cacheIdentityConflict: true}
				if _, err := readFile(f, 4); !errors.Is(err, syscall.EAGAIN) || len(cl.lookups) != 1 {
					t.Fatalf("a read that is refused here = %v, after %d looks", err, len(cl.lookups))
				}
				read("new!") // at once: a read from the start asks anew
			case "one of two names deleted": // the other one keeps the number alive
				cl.put("a.bak", 100, "old!")
				delete(cl.children[1], "a.mov")
				redis.set(1, map[string]uint64{"a.bak": 100})
				_, _, err := eng.OpenRead(context.Background(), NodeRef{Ino: 100, RelPath: "a.mov"})
				if !errors.Is(err, syscall.ESTALE) {
					t.Fatalf("open by the deleted name = %v, want ESTALE", err)
				}
			case "moved here and not yet there": // offline rename, then the link is back
				spool := directSpool(t, h, eng)
				pin.SetOffline(true)
				t.Cleanup(func() { pin.SetOffline(false) })
				if err := (&juiceFS{handler: h}).Rename("a.mov", "b.mov"); err != nil {
					t.Fatal(err)
				}
				pin.SetOffline(false)
				if !spool.onlyMoved("b.mov", 100) {
					t.Fatal("no waiting rename to test")
				}
				r, _, err := eng.OpenRead(context.Background(), NodeRef{Ino: 100, RelPath: "b.mov"})
				if err != nil {
					t.Fatalf("open by the new name = %v", err)
				}
				_ = r.Close()
			default:
				cl.stale = true
				delete(cl.children[1], "a.mov")
				redis.set(1, nil)
				if name == "deleted hard link" {
					redis.file(100, 0)
					redis.trashed = map[uint64]uint64{100: 0x7FFFFFFF10000001}
				}
				read("")
			}
		})
	}
}

// directSpool gives h a spool whose uploads never start.
func directSpool(t *testing.T, h *JuiceMountHandler, eng Engine) *SpoolStore {
	t.Helper()
	if err := metadata.InitSpoolSchema(h.store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(h.store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewDrainer(spool, DrainerConfig{Engine: eng}); err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, nil)
	return spool
}

// Inside a file a pooled handle serves at most nameRecheck after the last look
// at its name; whoever then reads waits for the look that is under way, and gets
// no bytes when nobody can answer it.
func TestDirectPooledHandleLooksAtItsName(t *testing.T) {
	cl := &trashedClient{pubDoorClient: newPubDoorClient()}
	cl.put("a.mov", 100, "old!")
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	pool := newReadHandlePool(noEpochEngine{eng}, 0, 0)
	t.Cleanup(func() { pool.Stop() })
	var later atomic.Int64
	pool.nowFn = func() time.Time { return time.Now().Add(time.Duration(later.Load())) }
	ref := NodeRef{Ino: 100, RelPath: "a.mov"}
	acquire := func() error {
		l, err := pool.acquire(ref)
		l.Release()
		return err
	}
	if err := acquire(); err != nil {
		t.Fatal(err)
	}
	cl.put("a.mov", 200, "new!")
	if err := acquire(); err != nil { // the bound: no look is due yet
		t.Fatalf("inside the bound = %v", err)
	}
	later.Store(int64(nameRecheck))
	held := make(chan struct{})
	cl.mu.Lock()
	cl.lookupHook = func(uint64, string) (wire.Attr, error) {
		<-held
		return wire.Attr{Inode: 200, Type: 1}, nil
	}
	cl.mu.Unlock()
	got := make(chan error, 2)
	for range 2 {
		go func() { got <- acquire() }()
	}
	select {
	case err := <-got:
		t.Fatalf("served before the look was answered: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(held)
	for range 2 {
		if err := <-got; !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("after the replace = %v, want ESTALE", err)
		}
	}
	cl.mu.Lock()
	cl.lookupHook = nil
	cl.mu.Unlock()
	ref.Ino = 200
	if err := acquire(); err != nil {
		t.Fatal(err)
	}
	later.Store(int64(3 * nameRecheck))
	cl.mu.Lock()
	cl.lookupErr = syscall.EIO
	cl.mu.Unlock()
	if err := acquire(); !errors.Is(err, errBackendBlip) {
		t.Fatalf("no answer = %v, want the retryable error", err)
	}
	cl.mu.Lock()
	cl.lookupErr = syscall.EACCES
	cl.mu.Unlock()
	if err := acquire(); !errors.Is(err, syscall.EACCES) || errors.Is(err, errBackendBlip) {
		t.Fatalf("a folder that refuses = %v, want EACCES", err)
	}
	cl.mu.Lock()
	cl.lookupErr = nil
	cl.mu.Unlock()
	// The file is replaced and its handle dropped after a READ took its lease.
	f := &cachedFile{reads: pool, inode: 200, name: "a.mov", arrived: pool.nowFn().Add(time.Second)}
	if err := f.leaseOnce(); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cl.put("a.mov", 300, "next")
	pool.invalidateInode(200)
	if err := pool.confirmName(context.Background(), f.lease, ref, f.arrived); !errors.Is(err, errHandleDropped) {
		t.Fatalf("a dropped handle = %v, want no question about it", err)
	}
	f.fromStart.Store(true)
	if err := f.ensureFuseFD(); !errors.Is(err, syscall.ESTALE) || f.lease != nil {
		t.Fatalf("a read on a dropped handle = %v (lease %v), want ESTALE and no lease", err, f.lease)
	}
	hung := make(chan struct{})
	defer close(hung)
	cl.mu.Lock()
	cl.openErr = syscall.EIO
	cl.lookupHook = func(uint64, string) (wire.Attr, error) { <-hung; return wire.Attr{}, syscall.EIO }
	cl.mu.Unlock()
	opened := make(chan error, 1)
	go func() { _, _, err := eng.OpenRead(context.Background(), ref); opened <- err }()
	select {
	case <-opened:
	case <-time.After(5 * time.Second):
		t.Fatal("a failed open waited for the look at the name")
	}
}

// directOver gives x's handler an engine without a mount, and counts what it fetches.
func directOver(t *testing.T, h *JuiceMountHandler) *dClient {
	t.Helper()
	cl := &dClient{reads: true}
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	h.engine = eng
	return cl
}

func TestDirectPreviewWarmFetchesThroughTheEngine(t *testing.T) {
	x, _ := p86ColdVideo(t)
	h := x.jfs.handler
	jobs := make(chan previewJob, 1)
	h.previewReadAt = func(*os.File, []byte, int64) (int, error) { return 0, errors.New("stop after the job") }
	h.previewFinished = func(j previewJob) { jobs <- j }
	p86ReadDirPrompt(t, x)
	var job previewJob
	select {
	case job = <-jobs:
	case <-time.After(5 * time.Second):
		t.Fatal("no preview job")
	}
	cl := directOver(t, h)
	h.fusePath, h.previewFinished = "", nil
	h.runNativePreview(job)
	ino := job.key.identity.Inode
	want := []hPrefetchCall{{ino: ino, length: 4 << 20}, {ino: ino, off: 4 << 20, length: 4 << 20}}
	if len(cl.prefetches) != 2 || cl.prefetches[0] != want[0] || cl.prefetches[1] != want[1] {
		t.Fatalf("prefetches = %+v, want %+v", cl.prefetches, want)
	}
}
