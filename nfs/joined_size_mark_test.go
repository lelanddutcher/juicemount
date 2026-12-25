package nfs

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// The mark of a file that is being written (writeSizes) is reported as its size
// when it is above the list's. It belongs to the file: it goes with it, and it
// ends with the upload, on every path that moves a file or ends an upload.

func markOf(h *JuiceMountHandler, name string) (int64, bool) {
	h.writeSizeMu.Lock()
	defer h.writeSizeMu.Unlock()
	size, ok := h.writeSizes[name]
	return size, ok
}

// The last step of an upload fails, a teammate's shorter file takes the name,
// and the upload ends later (finishHeldCompletion).
func TestSizeMarkEndsWithAHeldUpload(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(64<<10, 5)
	simulateNFSCreateThenWrite(t, jfs, "clip.mov", body, 32<<10)
	spool.sweepOnce(0)
	d.ns = jfs.handler // as SetSpool does
	d.SetOnDrainEffects(func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error { return syscall.EIO })
	drainAllForTest(t, d)
	if _, ok := markOf(jfs.handler, "clip.mov"); !ok {
		t.Fatal("precondition: a file that is written has no mark")
	}
	dest := filepath.Join(root, "clip.mov")
	swapFile(t, dest, []byte("a teammate's file"))
	mirror(t, jfs.handler.store, root, "clip.mov", false) // the list knows it already
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if held, err := spool.Meta().HeldCompletions(); err != nil {
			t.Fatal(err)
		} else if len(held) == 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("the upload does not end: %+v", spoolStatus(t, spool))
		}
		drainAllForTest(t, d)
	}
	if fi, err := jfs.Stat("clip.mov"); err != nil || fi.Size() != 17 {
		size, ok := markOf(jfs.handler, "clip.mov")
		t.Errorf("size %v, %v, want the teammate's 17 (mark %d, %v)", fi, err, size, ok)
	}
}

// A rename that is settled later moves the mark, and only once.
func TestSizeMarkFollowsASettledRename(t *testing.T) {
	for _, moved := range []bool{false, true} { // rename had moved the marks before the list refused
		jfs, store, root := newIntegrityHarness(t)
		h := jfs.handler
		seedFile(t, jfs, store, root, "d/x.mov", []byte("content"))
		mirror(t, store, root, "d", true)
		row, source := store.LookupByPath("d"), inodeOfPath(t, filepath.Join(root, "d"))
		if err := os.Rename(filepath.Join(root, "d"), filepath.Join(root, "e")); err != nil {
			t.Fatal(err)
		}
		if moved {
			h.trackWriteSize("e/x.mov", 1000)
			source = renameDone
		} else {
			h.trackWriteSize("d/x.mov", 1000)
			h.trackWriteSize("e/x.mov", 5000) // of a file that the folder replaced
		}
		if ok, err := h.settleRename(row, "d", "e", false, &source); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if size, ok := markOf(h, "e/x.mov"); !ok || size != 1000 {
			t.Errorf("moved before=%v: the mark at the new name is %d, %v, want 1000", moved, size, ok)
		}
		if _, ok := markOf(h, "d/x.mov"); ok {
			t.Errorf("moved before=%v: the old name still has a mark", moved)
		}
	}
}

// A teammate renames the folder of a file that this Mac has written.
func TestSizeMarkFollowsATeammatesFolder(t *testing.T) {
	t.Setenv("JM_METADATA_KEYSPACE_PUSH", "0") // the events alone
	forceLinkClass(t, netprofile.ClassFast)
	_, url := newEventBus(t)
	root := t.TempDir()
	jfs, _, _ := newSpoolTestFSOn(t, root)
	h := jfs.handler
	client := func() *metadata.RedisClient {
		rc, err := metadata.NewRedisClientDeferred(url, h.store)
		if err != nil {
			t.Fatal(err)
		}
		rc.SetBackendQualified(true)
		t.Cleanup(rc.Stop)
		return rc
	}
	mine, theirs := client(), client()
	h.SetRedisClient(mine)
	for _, e := range []*metadata.Entry{metadata.MakeEntry("d", true, 0, time.Now(), 100), metadata.MakeEntry("d/x.mov", false, 10, time.Now(), 101)} {
		if err := h.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	h.setInPlaceSize("d/x.mov", 1000, 101)
	mine.Start()
	for end := time.Now().Add(20 * time.Second); h.store.LookupByPath("e/x.mov") == nil; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the folder did not move")
		}
		_ = theirs.PublishEvent(context.Background(), metadata.MetadataEvent{Op: "rename", Path: "e", OldPath: "d", Inode: 100, IsDir: true, Mtime: time.Now().Unix()})
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		size, ok := markOf(h, "e/x.mov")
		_, old := markOf(h, "d/x.mov")
		if ok && size == 1000 && !old {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the mark is %d, %v at the new name; at the old one: %v", size, ok, old)
		}
	}
}

// Our app adds a line to a file and renames it. A late event then brings the
// size from before the line under the new name: the mark went with the file.
func TestSizeMarkFollowsOurOwnRename(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	x := &oldHandleCase{T: t, p: p, c: c, name: "/draft.mov"}
	body := x.uploadedFile()
	if err := c.append(x.name, int64(len(body)), oneLine); err != nil {
		t.Fatal(err)
	}
	x.fed(x.name)
	if err := c.v.Rename("/draft.mov", "/final.mov"); err != nil {
		t.Fatal(err)
	}
	p.lateRename(t, "/final.mov", int64(len(body)))
	if n, want := c.sizeOf("/final.mov"), int64(len(body)+len(oneLine)); n != want {
		t.Errorf("the size stepped back to %d, want %d", n, want)
	}
}
