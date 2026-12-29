package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// addExtraPinnedFile adds a second cached file to x (mirror, Redis, FUSE
// backing, and SSD cache block) for multi-file and multi-folder pin follow tests.
func addExtraPinnedFile(t *testing.T, x *boundCacheFixture, dirPath string, dirIno uint64, fileName string, sliceID uint64, body []byte) (filePath string, fileIno uint64) {
	t.Helper()
	filePath = dirPath + "/" + fileName
	backing := filepath.Join(x.fuseRoot, filePath)
	if err := os.MkdirAll(filepath.Dir(backing), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(backing, body, 0o600); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(1700000000, 123)
	if err := os.Chtimes(backing, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	fileIno = inodeOfPath(t, backing)
	setRedisEdge(t, x, dirIno, fileName, meta.TypeFile, fileIno)
	setRedisAttr(t, x, fileIno, meta.TypeFile, dirIno, uint64(len(body)), 1700000000)

	var record [24]byte
	binary.BigEndian.PutUint64(record[4:12], sliceID)
	binary.BigEndian.PutUint32(record[12:16], uint32(len(body)))
	binary.BigEndian.PutUint32(record[20:24], uint32(len(body)))
	if err := x.rdb.RPush(context.Background(), fmt.Sprintf("c%d_0", fileIno), string(record[:])).Err(); err != nil {
		t.Fatal(err)
	}

	chunks, err := cache.VolumeCacheDir(x.volumeUUID)
	if err != nil {
		t.Fatal(err)
	}
	block := filepath.Join(chunks, fmt.Sprintf("0/%d/%d_0_%d", sliceID/1000, sliceID, len(body)))
	if err := os.MkdirAll(filepath.Dir(block), 0o700); err != nil {
		t.Fatal(err)
	}
	encoded := append([]byte(nil), body...)
	table := crc32.MakeTable(crc32.Castagnoli)
	for start := 0; start < len(body); start += 32 << 10 {
		end := min(start+(32<<10), len(body))
		encoded = binary.BigEndian.AppendUint32(encoded, crc32.Checksum(body[start:end], table))
	}
	if err := os.WriteFile(block, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry(filePath, false, int64(len(body)), mtime, fileIno)
	e.MtimeNsecKnown = true
	if err := x.store.Insert(e); err != nil {
		t.Fatal(err)
	}
	return filePath, fileIno
}

func pinFolderAndWaitReady(t *testing.T, x *boundCacheFixture, root string, paths ...string) (*pin.Store, *pin.Prefetcher, *OwnedPinProvider, string) {
	t.Helper()
	ps, pf, provider, pinDBPath := pinBoundClip(t, x, int64(len(x.want)))
	if _, err := ps.Unpin("/volume"); err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		rel := p[len("/volume/"):]
		ent := x.store.LookupByPath(rel)
		if ent == nil {
			t.Fatalf("missing mirror entry for %s", rel)
		}
		if err := ps.Pin(p, ent.Size, root); err != nil {
			t.Fatal(err)
		}
	}
	worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
	defer func() {
		if !worker.StopWithin(5 * time.Second) {
			t.Error("pin worker did not stop")
		}
	}()
	for _, p := range paths {
		e, ok := ps.Get(p)
		if !ok {
			t.Fatalf("missing pin %s", p)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := worker.EnqueueWait(ctx, *e)
		cancel()
		if err != nil {
			t.Fatalf("pin %s failed: %v", p, err)
		}
		if !ps.IsPinnedReady(p) {
			t.Fatalf("pin %s not ready", p)
		}
	}
	return ps, pf, provider, pinDBPath
}

func readAllOffline(t *testing.T, x *boundCacheFixture, relPath string) []byte {
	t.Helper()
	f, err := x.jfs.OpenFile(relPath, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("offline OpenFile(%s): %v", relPath, err)
	}
	defer f.Close()
	var buf bytes.Buffer
	chunk := make([]byte, 64<<10)
	var off int64
	for {
		n, rerr := f.ReadAt(chunk, off)
		if n > 0 {
			buf.Write(chunk[:n])
			off += int64(n)
		}
		if rerr == io.EOF {
			return buf.Bytes()
		}
		if rerr != nil {
			t.Fatalf("offline ReadAt(%s): %v", relPath, rerr)
		}
	}
}

func renameDirInMirror(t *testing.T, s *metadata.Store, oldDir, newDir string) {
	t.Helper()
	src, dst, err := s.CaptureRename(oldDir, newDir)
	if err != nil {
		t.Fatalf("CaptureRename(%s, %s): %v", oldDir, newDir, err)
	}
	if _, err := s.RenameExpected(src, dst); err != nil {
		t.Fatalf("RenameExpected(%s, %s): %v", oldDir, newDir, err)
	}
}

func setRedisDirAttrWithNlink(t *testing.T, x *boundCacheFixture, inode, parent uint64, sec int64) {
	t.Helper()
	attr := (&meta.Attr{Typ: meta.TypeDirectory, Nlink: 2, Parent: meta.Ino(parent), Length: 0, Mtime: sec, Mtimensec: 123}).Marshal()
	if err := x.rdb.Set(context.Background(), fmt.Sprintf("i%d", inode), attr, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

// A pinned folder renamed by a teammate stays pinned and Ready under its new
// name without any click, without re-downloading/re-hashing bytes, and remains
// readable offline both immediately and after an offline restart.
func TestPinnedFolderFollowsTeammateRenameStaysReady(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	// Add a subfolder + second file inside media to verify recursive follow.
	subDir := metadata.MakeEntry("media/sub", true, 0, time.Unix(1700000000, 123), 3)
	subDir.MtimeNsecKnown = true
	if err := x.store.Insert(subDir); err != nil {
		t.Fatal(err)
	}
	setRedisEdge(t, x, 2, "sub", meta.TypeDirectory, 3)
	setRedisAttr(t, x, 3, meta.TypeDirectory, 2, 0, 1700000000)
	want2 := bytes.Repeat([]byte{'C'}, 32768)
	_, _ = addExtraPinnedFile(t, x, "media/sub", 3, "take2.mov", 78, want2)

	pins, pf, provider, pinDBPath := pinFolderAndWaitReady(t, x, "/volume/media",
		"/volume/media/clip.mov", "/volume/media/sub/take2.mov")

	// Start PinGuardLoop (note: PullPending is NOT even started, proving
	// fast-reprove restores Ready without re-reading or re-hashing bytes) and
	// wait for its initial startup pass to settle into the event select loop.
	b := x.jfs.handler.cacheBinding.Load()
	origReadProofs := b.readProofs
	startupDone := make(chan struct{})
	var startupOnce sync.Once
	b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		ans, err := origReadProofs(ctx, uuid, q)
		startupOnce.Do(func() { close(startupDone) })
		return ans, err
	}
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
	select {
	case <-startupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("PinGuardLoop initial pass did not finish")
	}

	// Teammate renames "media" (inode 2) -> "media-renamed" (inode 2) on Redis,
	// FUSE backing, and mirror (via real peer_move ShowFolderAt -> SetOnPeerSubtreeMoved).
	setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
	setRedisEdge(t, x, 1, "media-renamed", meta.TypeDirectory, 2)
	if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-renamed")); err != nil {
		t.Fatal(err)
	}
	place, err := x.rc.WhereIsFolder(context.Background(), 2)
	if err != nil || place.Path != "media-renamed" {
		t.Fatalf("WhereIsFolder(2) = %+v, %v", place, err)
	}
	if !x.rc.ShowFolderAt(place) {
		t.Fatal("ShowFolderAt(media-renamed) did not settle")
	}

	waitForPin(t, "renamed pinned folder ready under new path", func() bool {
		return pins.IsPinnedReady("/volume/media-renamed/clip.mov") &&
			pins.IsPinnedReady("/volume/media-renamed/sub/take2.mov")
	})

	if pins.IsPinnedReady("/volume/media/clip.mov") {
		t.Fatal("old path stayed admitted after rename")
	}
	roots, err := pins.PinRoots()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 || roots[0].Root != "/volume/media-renamed" || roots[0].ReadyFiles != 2 || roots[0].TotalFiles != 2 {
		t.Fatalf("AFTER_D roots = %+v", roots)
	}
	if pf.LiveStats().FilesPrefetched != 0 {
		t.Fatalf("expected fast-reprove without worker re-read, got FilesPrefetched=%d", pf.LiveStats().FilesPrefetched)
	}
	t.Logf("AFTER_D(teammate_rename): ready_old=%v ready_new=%v roots=%+v worker_rereads=%d",
		pins.IsPinnedReady("/volume/media/clip.mov"),
		pins.IsPinnedReady("/volume/media-renamed/clip.mov"),
		roots, pf.LiveStats().FilesPrefetched)

	// Immediately go offline and read both files from the renamed folder.
	x.session.SetOnline(false)
	pin.SetOffline(true)
	if got := readAllOffline(t, x, "media-renamed/clip.mov"); !bytes.Equal(got, x.want) {
		t.Fatalf("offline read of renamed clip mismatch: got %d bytes", len(got))
	}
	if got := readAllOffline(t, x, "media-renamed/sub/take2.mov"); !bytes.Equal(got, want2) {
		t.Fatalf("offline read of renamed sub/take2 mismatch: got %d bytes", len(got))
	}

	// Simulate an offline restart: reopen pin.db + cache_path_eligibility and
	// run RestoreReady with no network.
	if !pf.StopWithin(5 * time.Second) {
		t.Fatal("prefetcher did not stop")
	}
	_ = pins.Close()

	reopenedPaths, err := metadata.OpenCachePathEligibility(x.store)
	if err != nil {
		t.Fatal(err)
	}
	x.jfs.handler.cacheBinding.Load().paths = reopenedPaths
	reopenedPins, err := pin.Open(pinDBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedPins.Close()
	x.jfs.handler.SetPinStore(reopenedPins, "/volume")
	reopenedProvider := NewOwnedPinProvider(x.jfs.handler, reopenedPins)
	if err := reopenedPins.SetReadyValidator(reopenedProvider.Current); err != nil {
		t.Fatal(err)
	}
	if err := reopenedPins.SetReadyRevoker(reopenedProvider.Revoke); err != nil {
		t.Fatal(err)
	}
	reopenedPF := pin.NewPrefetcher(reopenedPins, x.fuseRoot, "/volume", 1, reopenedProvider)
	defer reopenedPF.StopWithin(5 * time.Second)
	n, err := reopenedPF.RestoreReady(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("offline restart RestoreReady = %d, %v (want 2)", n, err)
	}
	if !reopenedPins.IsPinnedReady("/volume/media-renamed/clip.mov") || !reopenedPins.IsPinnedReady("/volume/media-renamed/sub/take2.mov") {
		t.Fatal("renamed pins did not restore Ready offline")
	}
	if got := readAllOffline(t, x, "media-renamed/clip.mov"); !bytes.Equal(got, x.want) {
		t.Fatalf("offline post-restart read mismatch: got %d bytes", len(got))
	}
	_ = provider
}

// Renaming an ancestor folder above the pinned folder moves the pinned folder
// along with it and keeps it Ready.
func TestPinnedFolderFollowsAncestorRename(t *testing.T) {
	x := newBoundCacheFixture(t)
	// Build clients/acme/shoot/clip.mov (inodes 10, 11, 12)
	for _, d := range []struct {
		p      string
		parent uint64
		ino    uint64
		name   string
	}{
		{"clients", 1, 10, "clients"},
		{"clients/acme", 10, 11, "acme"},
		{"clients/acme/shoot", 11, 12, "shoot"},
	} {
		setRedisEdge(t, x, d.parent, d.name, meta.TypeDirectory, d.ino)
		setRedisAttr(t, x, d.ino, meta.TypeDirectory, d.parent, 0, 1700000000)
		e := metadata.MakeEntry(d.p, true, 0, time.Unix(1700000000, 123), d.ino)
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	body := bytes.Repeat([]byte{'A'}, 16384)
	_, _ = addExtraPinnedFile(t, x, "clients/acme/shoot", 12, "hero.mov", 91, body)

	pins, pf, _, _ := pinFolderAndWaitReady(t, x, "/volume/clients/acme/shoot", "/volume/clients/acme/shoot/hero.mov")
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })

	// Teammate renames ancestor "clients" (10) -> "archive" (10).
	setRedisEdge(t, x, 1, "archive", meta.TypeDirectory, 10)
	if err := x.rdb.HDel(context.Background(), "d1", "clients").Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "clients"), filepath.Join(x.fuseRoot, "archive")); err != nil {
		t.Fatal(err)
	}
	renameDirInMirror(t, x.store, "clients", "archive")

	waitForPin(t, "pinned child followed ancestor rename", func() bool {
		return pins.IsPinnedReady("/volume/archive/acme/shoot/hero.mov")
	})
	roots, _ := pins.PinRoots()
	if len(roots) != 1 || roots[0].Root != "/volume/archive/acme/shoot" || roots[0].ReadyFiles != 1 {
		t.Fatalf("ancestor-moved roots = %+v", roots)
	}
}

// Renaming a subfolder inside an unchanged pinned root relocates the pinned
// files while preserving the pinned root path.
func TestPinnedFolderFollowsSubfolderRename(t *testing.T) {
	x := newBoundCacheFixture(t)
	sub := metadata.MakeEntry("media/day1", true, 0, time.Unix(1700000000, 123), 21)
	sub.MtimeNsecKnown = true
	if err := x.store.Insert(sub); err != nil {
		t.Fatal(err)
	}
	setRedisEdge(t, x, 2, "day1", meta.TypeDirectory, 21)
	setRedisAttr(t, x, 21, meta.TypeDirectory, 2, 0, 1700000000)
	body := bytes.Repeat([]byte{'S'}, 16384)
	_, _ = addExtraPinnedFile(t, x, "media/day1", 21, "roll.mov", 92, body)

	pins, pf, _, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/day1/roll.mov")
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })

	setRedisEdge(t, x, 2, "day1-selects", meta.TypeDirectory, 21)
	if err := x.rdb.HDel(context.Background(), "d2", "day1").Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "media/day1"), filepath.Join(x.fuseRoot, "media/day1-selects")); err != nil {
		t.Fatal(err)
	}
	renameDirInMirror(t, x.store, "media/day1", "media/day1-selects")

	waitForPin(t, "subfolder rename followed", func() bool {
		return pins.IsPinnedReady("/volume/media/day1-selects/roll.mov")
	})
	roots, _ := pins.PinRoots()
	if len(roots) != 1 || roots[0].Root != "/volume/media" || roots[0].ReadyFiles != 1 {
		t.Fatalf("subfolder-moved roots = %+v", roots)
	}
}

// When a teammate renames pinned folder "media" (inode 2) to "media-archive"
// AND creates a brand-new folder at "media" (inode 99), tracking by backend
// inode follows inode 2 to "media-archive" instead of adopting the new folder.
func TestPinnedFolderFollowsRenameByInodeNotNewSameNameFolder(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	// Move inode 2 to "media-archive" in Redis, backing, and mirror.
	setRedisEdge(t, x, 1, "media-archive", meta.TypeDirectory, 2)
	if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-archive")); err != nil {
		t.Fatal(err)
	}
	renameDirInMirror(t, x.store, "media", "media-archive")
	// Create a brand-new unrelated folder at "media" with inode 99.
	setRedisEdge(t, x, 1, "media", meta.TypeDirectory, 99)
	setRedisAttr(t, x, 99, meta.TypeDirectory, 1, 0, 1700000500)
	newDir := metadata.MakeEntry("media", true, 0, time.Unix(1700000500, 123), 99)
	newDir.MtimeNsecKnown = true
	if err := x.store.Insert(newDir); err != nil {
		t.Fatal(err)
	}

	provider.ReconcileRenamedPins(context.Background())

	if !pins.IsPinnedReady("/volume/media-archive/clip.mov") {
		t.Fatal("pin did not follow inode 2 to /volume/media-archive")
	}
	if pins.IsPinnedReady("/volume/media/clip.mov") {
		t.Fatal("pin stayed attached to new unrelated folder /volume/media (inode 99)")
	}
	// Renaming the new unrelated folder "media" (inode 99) must not move our pin.
	setRedisEdge(t, x, 1, "media-other", meta.TypeDirectory, 99)
	_ = x.rdb.HDel(context.Background(), "d1", "media").Err()
	renameDirInMirror(t, x.store, "media", "media-other")
	provider.DrainMovedPins(context.Background())
	if !pins.IsPinnedReady("/volume/media-archive/clip.mov") {
		t.Fatal("unrelated rename disturbed pinned folder /volume/media-archive")
	}
}

// When a teammate renames a pinned folder while the feed event is missed (e.g.
// offline window before SCAN), the guard detects the refused old path, queries
// the server by backend inode (WhereIsFolder + ShowFolderAt), relocates the
// pin, and makes it Ready under the new name without a click.
func TestPinnedFolderFollowsMissedFeedRenameViaWhereIsFolder(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, pf, _, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	// Rename ONLY on Redis and backing (mirror still has stale "media", NO feed event!).
	setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
	setRedisEdge(t, x, 1, "media-offline-moved", meta.TypeDirectory, 2)
	if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-offline-moved")); err != nil {
		t.Fatal(err)
	}

	pf.Go(func() { pf.PullPending(pf.Context(), 100) })
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })

	waitForPin(t, "missed-feed renamed folder became ready via WhereIsFolder", func() bool {
		return pins.IsPinnedReady("/volume/media-offline-moved/clip.mov")
	})
	roots, _ := pins.PinRoots()
	if len(roots) != 1 || roots[0].Root != "/volume/media-offline-moved" || roots[0].ReadyFiles != 1 {
		t.Fatalf("missed-feed reconciled roots = %+v", roots)
	}
}

// A pinned folder moved into .trash (deleted) must NEVER follow into .trash.
func TestPinnedFolderDoesNotFollowIntoTrash(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	provider.NoteSubtreeMoved("media", ".trash/media")
	provider.DrainMovedPins(context.Background())

	if _, ok := pins.Get("/volume/.trash/media/clip.mov"); ok {
		t.Fatal("pin followed folder into .trash")
	}
}

// If a file was ALSO modified while its pinned folder was renamed, fast-reprove
// must refuse to admit the stale witness and instead leave the relocated pin
// Pending for the worker to re-pin the new bytes.
func TestPinnedFolderModifiedFileDuringRenameRequeues(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	// Teammate renames media -> media-edited AND modifies clip.mov (new mtime).
	setRedisEdge(t, x, 1, "media-edited", meta.TypeDirectory, 2)
	if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
		t.Fatal(err)
	}
	setRedisAttr(t, x, x.ino, meta.TypeFile, 2, uint64(len(x.want)), 1700000999)
	if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-edited")); err != nil {
		t.Fatal(err)
	}
	renameDirInMirror(t, x.store, "media", "media-edited")
	updated := metadata.MakeEntry("media-edited/clip.mov", false, int64(len(x.want)), time.Unix(1700000999, 123), x.ino)
	updated.MtimeNsecKnown = true
	if err := x.store.Insert(updated); err != nil {
		t.Fatal(err)
	}

	requeued := provider.DrainMovedPins(context.Background())
	if requeued != 1 {
		t.Fatalf("modified file requeued = %d, want 1", requeued)
	}
	if pins.IsPinnedReady("/volume/media-edited/clip.mov") {
		t.Fatal("stale witness was falsely admitted for a file modified during rename")
	}
	e, ok := pins.Get("/volume/media-edited/clip.mov")
	if !ok || e.Status != pin.StatusPending {
		t.Fatalf("expected moved modified pin Pending, got %+v ok=%v", e, ok)
	}
}

// Two pinned folders swapped (alpha <-> beta) reconcile atomically by backend
// inode without either clobbering the other.
func TestPinnedFolderSwapFollowsBothByInode(t *testing.T) {
	x := newBoundCacheFixture(t)
	for _, d := range []struct {
		name string
		ino  uint64
	}{{"alpha", 30}, {"beta", 31}} {
		setRedisEdge(t, x, 1, d.name, meta.TypeDirectory, d.ino)
		setRedisAttr(t, x, d.ino, meta.TypeDirectory, 1, 0, 1700000000)
		e := metadata.MakeEntry(d.name, true, 0, time.Unix(1700000000, 123), d.ino)
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	bodyA := bytes.Repeat([]byte{'X'}, 16384)
	bodyB := bytes.Repeat([]byte{'Y'}, 16384)
	_, inoA := addExtraPinnedFile(t, x, "alpha", 30, "a.mov", 95, bodyA)
	_, inoB := addExtraPinnedFile(t, x, "beta", 31, "b.mov", 96, bodyB)

	ps, _, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
	_, _ = ps.Unpin("/volume")
	if err := ps.Pin("/volume/alpha/a.mov", int64(len(bodyA)), "/volume/alpha"); err != nil {
		t.Fatal(err)
	}
	if err := ps.Pin("/volume/beta/b.mov", int64(len(bodyB)), "/volume/beta"); err != nil {
		t.Fatal(err)
	}
	worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
	defer worker.StopWithin(5 * time.Second)
	for _, p := range []string{"/volume/alpha/a.mov", "/volume/beta/b.mov"} {
		e, _ := ps.Get(p)
		if err := worker.EnqueueWait(context.Background(), *e); err != nil {
			t.Fatalf("pin %s: %v", p, err)
		}
	}

	// Swap alpha (30) <-> beta (31) in Redis, backing, and mirror directly
	// (simulating an offline swap caught by inode reconciliation).
	setRedisEdge(t, x, 1, "beta", meta.TypeDirectory, 30)
	setRedisEdge(t, x, 1, "alpha", meta.TypeDirectory, 31)
	if err := os.Rename(filepath.Join(x.fuseRoot, "alpha"), filepath.Join(x.fuseRoot, "tmp-swap")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "beta"), filepath.Join(x.fuseRoot, "alpha")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(x.fuseRoot, "tmp-swap"), filepath.Join(x.fuseRoot, "beta")); err != nil {
		t.Fatal(err)
	}
	// Update mirror directly (without triggering DrainMovedPins yet).
	if err := x.store.Delete("alpha/a.mov"); err != nil {
		t.Fatal(err)
	}
	if err := x.store.Delete("alpha"); err != nil {
		t.Fatal(err)
	}
	if err := x.store.Delete("beta/b.mov"); err != nil {
		t.Fatal(err)
	}
	if err := x.store.Delete("beta"); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(1700000000, 123)
	for _, e := range []*metadata.Entry{
		metadata.MakeEntry("beta", true, 0, mtime, 30),
		metadata.MakeEntry("beta/a.mov", false, int64(len(bodyA)), mtime, inoA),
		metadata.MakeEntry("alpha", true, 0, mtime, 31),
		metadata.MakeEntry("alpha/b.mov", false, int64(len(bodyB)), mtime, inoB),
	} {
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}

	requeued := provider.ReconcileRenamedPins(context.Background())
	if requeued != 0 {
		t.Fatalf("swap fast-reprove requeued = %d, want 0", requeued)
	}
	if !ps.IsPinnedReady("/volume/beta/a.mov") || !ps.IsPinnedReady("/volume/alpha/b.mov") {
		t.Fatalf("swapped pins not both Ready: beta/a=%v alpha/b=%v",
			ps.IsPinnedReady("/volume/beta/a.mov"), ps.IsPinnedReady("/volume/alpha/b.mov"))
	}
}
