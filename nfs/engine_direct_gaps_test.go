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
// is in the trash or gone.
type trashedClient struct{ *pubDoorClient }

func (c *trashedClient) Open(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if ino == 100 {
		return 0, wire.Attr{}, syscall.ESTALE
	}
	return c.pubDoorClient.Open(ctx, ino, flags)
}

// A read without a mount of a file that a teammate replaced gets the new bytes;
// of one they deleted, "no such file" and not "try later" for a minute.
func TestDirectReadOfAFileATeammateReplacedOrDeleted(t *testing.T) {
	for name, replaced := range map[string]bool{"replaced": true, "deleted": false} {
		t.Run(name, func(t *testing.T) {
			cl := &trashedClient{newPubDoorClient()}
			eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = eng.Close() })
			h := NewHandler(newMetaPathStore(t), "", WithEngine(eng))
			t.Cleanup(func() { h.StopHandler() })
			shortWait(t, 500*time.Millisecond)
			redis := (&peerVolume{t: t, h: h}).redis()
			names := map[string]uint64{}
			if replaced {
				names["a.mov"] = 200
				cl.children[1]["a.mov"], cl.data[200] = 200, []byte("new!")
				cl.attrs[200] = wire.Attr{Inode: 200, Type: 1, Mode: 0o644, Nlink: 1, Size: 4}
			}
			redis.set(1, names)
			if err := h.store.Insert(metadata.MakeEntry("a.mov", false, 4, time.Now(), 100)); err != nil {
				t.Fatal(err)
			}
			f, err := (&juiceFS{handler: h}).OpenFile("a.mov", os.O_RDONLY, 0)
			if !replaced {
				if !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("open of a deleted file = %v, want no such file", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			buf := make([]byte, 4)
			if _, err := f.ReadAt(buf, 0); err != nil || string(buf) != "new!" {
				t.Fatalf("read = %q, %v; want the new bytes", buf, err)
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
