package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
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
		"moved away only", "deleted", "deleted hard link"} {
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
				was := nameRecheck
				nameRecheck = 0
				t.Cleanup(func() { nameRecheck = was })
				cl.put("a.bak", 100, "old!")
				replace()
				read("new!")
			case "moved away only": // nothing has the name: perhaps our own rename waits
				delete(cl.children[1], "a.mov")
				read("old!")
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
