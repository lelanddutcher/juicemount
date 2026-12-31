package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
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

// startPinGuardLoopAndWaitStartup launches PinGuardLoop and waits for its
// initial startup pass (reconcileRenamedPins + GuardPins + provePaths) to
// read proofs before the caller begins mutating Redis/FUSE/mirror state.
// Without this barrier, a slow runner can execute the startup GuardPins pass
// after os.Rename/HDel and before renameDirInMirror, demoting Ready pins when
// PullPending is intentionally not running.
func startPinGuardLoopAndWaitStartup(t *testing.T, x *boundCacheFixture, pf *pin.Prefetcher) {
	t.Helper()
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
	startPinGuardLoopAndWaitStartup(t, x, pf)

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
	startPinGuardLoopAndWaitStartup(t, x, pf)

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
	startPinGuardLoopAndWaitStartup(t, x, pf)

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

// Fast-reprove must verify both server slice graphs and local SSD block
// presence before re-admitting a moved Ready pin:
//  1. A same-size/same-mtime overwrite (new slice in c<ino>_0 + bumped ctime)
//     must NEVER be fast-admitted or serve stale bytes offline.
//  2. A file whose local SSD block was evicted must be requeued, not admitted.
func TestPinnedFolderFastReproveRejectsSameMtimeOverwriteAndMissingBlock(t *testing.T) {
	t.Run("same size and mtime overwrite never serves stale bytes offline", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
		if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
			t.Fatal(err)
		}
		pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

		// Teammate overwrites clip.mov with 'Z' preserving size & mtime (new
		// slice 888 in Redis + bumped ctime) and renames media -> media-renamed.
		newBody := bytes.Repeat([]byte{'Z'}, len(x.want))
		var newRec [24]byte
		binary.BigEndian.PutUint64(newRec[4:12], 888)
		binary.BigEndian.PutUint32(newRec[12:16], uint32(len(newBody)))
		binary.BigEndian.PutUint32(newRec[20:24], uint32(len(newBody)))
		ctx := context.Background()
		if err := x.rdb.Del(ctx, fmt.Sprintf("c%d_0", x.ino)).Err(); err != nil {
			t.Fatal(err)
		}
		if err := x.rdb.RPush(ctx, fmt.Sprintf("c%d_0", x.ino), string(newRec[:])).Err(); err != nil {
			t.Fatal(err)
		}
		attr := (&meta.Attr{
			Typ:       meta.TypeFile,
			Parent:    2,
			Length:    uint64(len(newBody)),
			Mtime:     1700000000,
			Mtimensec: 123,
			Ctime:     1700000500,
			Ctimensec: 456,
		}).Marshal()
		if err := x.rdb.Set(ctx, fmt.Sprintf("i%d", x.ino), attr, 0).Err(); err != nil {
			t.Fatal(err)
		}
		setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
		setRedisEdge(t, x, 1, "media-renamed", meta.TypeDirectory, 2)
		if err := x.rdb.HDel(ctx, "d1", "media").Err(); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-renamed")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(x.fuseRoot, "media-renamed/clip.mov"), newBody, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(x.fuseRoot, "media-renamed/clip.mov"), time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
			t.Fatal(err)
		}
		renameDirInMirror(t, x.store, "media", "media-renamed")

		requeued := provider.DrainMovedPins(ctx)
		if requeued != 1 {
			t.Fatalf("same-mtime overwrite requeued = %d, want 1", requeued)
		}
		if pins.IsPinnedReady("/volume/media-renamed/clip.mov") {
			t.Fatal("same-mtime overwritten file was falsely admitted Ready")
		}
		e, ok := pins.Get("/volume/media-renamed/clip.mov")
		if !ok || e.Status != pin.StatusPending {
			t.Fatalf("overwritten moved pin = %+v (ok=%v), want StatusPending", e, ok)
		}
		// Going offline must refuse stale bytes (never serve 'B').
		x.session.SetOnline(false)
		pin.SetOffline(true)
		t.Cleanup(func() { pin.SetOffline(false) })
		if _, err := x.jfs.OpenFile("media-renamed/clip.mov", os.O_RDONLY, 0); err == nil {
			t.Fatal("offline open succeeded on stale overwritten pin")
		}
	})

	t.Run("evicted SSD block is rejected by fast-reprove", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
		if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
			t.Fatal(err)
		}
		pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

		// Remove the cached block file from the SSD before the folder rename.
		chunks, err := cache.VolumeCacheDir(x.volumeUUID)
		if err != nil {
			t.Fatal(err)
		}
		if err := filepath.WalkDir(chunks, func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				_ = os.Remove(p)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
		setRedisEdge(t, x, 1, "media-evicted", meta.TypeDirectory, 2)
		if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-evicted")); err != nil {
			t.Fatal(err)
		}
		renameDirInMirror(t, x.store, "media", "media-evicted")

		requeued := provider.DrainMovedPins(context.Background())
		if requeued != 1 {
			t.Fatalf("evicted-block rename requeued = %d, want 1", requeued)
		}
		if pins.IsPinnedReady("/volume/media-evicted/clip.mov") {
			t.Fatal("pin with missing SSD block was falsely admitted Ready")
		}
	})
}

// Offline/missed-feed A <-> B swap reconciled via WhereIsFolder must use
// ShowFoldersAt so neither folder clobbers the other in the local mirror.
func TestPinnedFolderOfflineMissedFeedSwapUsesShowFoldersAt(t *testing.T) {
	x := newBoundCacheFixture(t)
	for _, d := range []struct {
		name string
		ino  uint64
	}{{"alpha", 30}, {"beta", 31}} {
		setRedisDirAttrWithNlink(t, x, d.ino, 1, 1700000000)
		setRedisEdge(t, x, 1, d.name, meta.TypeDirectory, d.ino)
		e := metadata.MakeEntry(d.name, true, 0, time.Unix(1700000000, 123), d.ino)
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	bodyA := bytes.Repeat([]byte{'X'}, 16384)
	bodyB := bytes.Repeat([]byte{'Y'}, 16384)
	_, _ = addExtraPinnedFile(t, x, "alpha", 30, "a.mov", 95, bodyA)
	_, _ = addExtraPinnedFile(t, x, "beta", 31, "b.mov", 96, bodyB)

	ps, _, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
	_, _ = ps.Unpin("/volume")
	_ = ps.Pin("/volume/alpha/a.mov", int64(len(bodyA)), "/volume/alpha")
	_ = ps.Pin("/volume/beta/b.mov", int64(len(bodyB)), "/volume/beta")
	worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
	defer worker.StopWithin(5 * time.Second)
	for _, p := range []string{"/volume/alpha/a.mov", "/volume/beta/b.mov"} {
		e, _ := ps.Get(p)
		if err := worker.EnqueueWait(context.Background(), *e); err != nil {
			t.Fatalf("pin %s: %v", p, err)
		}
	}

	// Swap alpha (30) <-> beta (31) ONLY on Redis & backing — mirror stays stale!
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

	provider.noteRootSuspect("/volume/alpha")
	provider.noteRootSuspect("/volume/beta")

	requeued := provider.ReconcileRenamedPins(context.Background())
	if requeued != 0 {
		t.Fatalf("missed-feed swap requeued = %d, want 0", requeued)
	}
	if !ps.IsPinnedReady("/volume/beta/a.mov") || !ps.IsPinnedReady("/volume/alpha/b.mov") {
		t.Fatalf("missed-feed swap Ready state: beta/a=%v alpha/b=%v",
			ps.IsPinnedReady("/volume/beta/a.mov"), ps.IsPinnedReady("/volume/alpha/b.mov"))
	}
	if o30, o31 := x.store.OwnerOf(30), x.store.OwnerOf(31); o30 == nil || o30.Path != "beta" || o31 == nil || o31.Path != "alpha" {
		t.Fatalf("mirror owners after missed-feed swap: 30=%v 31=%v", o30, o31)
	}
}

// Verifies nested intermediate renames (/volume/A + /volume/A/B/C with
// A/B -> A/B2) move both roots' files, and subfolders moved outside a pinned
// root (projects/day1 -> other/day1) are NOT falsely followed.
func TestPinnedFolderNestedIntermediateRenameAndOutsideSubfolderMove(t *testing.T) {
	t.Run("nested intermediate rename moves outer and inner root files", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		for _, d := range []struct {
			p      string
			parent uint64
			ino    uint64
			name   string
		}{
			{"A", 1, 40, "A"},
			{"A/B", 40, 41, "B"},
			{"A/B/C", 41, 42, "C"},
		} {
			setRedisEdge(t, x, d.parent, d.name, meta.TypeDirectory, d.ino)
			setRedisAttr(t, x, d.ino, meta.TypeDirectory, d.parent, 0, 1700000000)
			e := metadata.MakeEntry(d.p, true, 0, time.Unix(1700000000, 123), d.ino)
			e.MtimeNsecKnown = true
			_ = x.store.Insert(e)
		}
		bMid := bytes.Repeat([]byte{'M'}, 8192)
		bLeaf := bytes.Repeat([]byte{'L'}, 8192)
		_, _ = addExtraPinnedFile(t, x, "A/B", 41, "mid.mov", 101, bMid)
		_, _ = addExtraPinnedFile(t, x, "A/B/C", 42, "leaf.mov", 102, bLeaf)

		ps, _, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
		_, _ = ps.Unpin("/volume")
		_ = ps.Pin("/volume/A/B/mid.mov", int64(len(bMid)), "/volume/A")
		_ = ps.Pin("/volume/A/B/C/leaf.mov", int64(len(bLeaf)), "/volume/A/B/C")
		worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
		defer worker.StopWithin(5 * time.Second)
		for _, p := range []string{"/volume/A/B/mid.mov", "/volume/A/B/C/leaf.mov"} {
			e, _ := ps.Get(p)
			if err := worker.EnqueueWait(context.Background(), *e); err != nil {
				t.Fatalf("pin %s: %v", p, err)
			}
		}

		setRedisEdge(t, x, 40, "B2", meta.TypeDirectory, 41)
		_ = x.rdb.HDel(context.Background(), "d40", "B").Err()
		if err := os.Rename(filepath.Join(x.fuseRoot, "A/B"), filepath.Join(x.fuseRoot, "A/B2")); err != nil {
			t.Fatal(err)
		}
		renameDirInMirror(t, x.store, "A/B", "A/B2")
		if requeued := provider.DrainMovedPins(context.Background()); requeued != 0 {
			t.Fatalf("nested intermediate rename requeued = %d, want 0", requeued)
		}
		if !ps.IsPinnedReady("/volume/A/B2/C/leaf.mov") || !ps.IsPinnedReady("/volume/A/B2/mid.mov") {
			t.Fatalf("nested intermediate rename Ready: leaf=%v mid=%v",
				ps.IsPinnedReady("/volume/A/B2/C/leaf.mov"), ps.IsPinnedReady("/volume/A/B2/mid.mov"))
		}
		if _, stranded := ps.Get("/volume/A/B/mid.mov"); stranded {
			t.Fatal("outer-root file mid.mov remained stranded at old path")
		}
	})

	t.Run("subfolder moved outside pinned root is not followed", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		for _, d := range []struct {
			p      string
			parent uint64
			ino    uint64
			name   string
		}{
			{"projects", 1, 50, "projects"},
			{"projects/day1", 50, 51, "day1"},
			{"other", 1, 52, "other"},
		} {
			setRedisEdge(t, x, d.parent, d.name, meta.TypeDirectory, d.ino)
			setRedisAttr(t, x, d.ino, meta.TypeDirectory, d.parent, 0, 1700000000)
			e := metadata.MakeEntry(d.p, true, 0, time.Unix(1700000000, 123), d.ino)
			e.MtimeNsecKnown = true
			_ = x.store.Insert(e)
		}
		bRoll := bytes.Repeat([]byte{'R'}, 8192)
		_, _ = addExtraPinnedFile(t, x, "projects/day1", 51, "roll.mov", 103, bRoll)
		ps, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/projects", "/volume/projects/day1/roll.mov")

		setRedisEdge(t, x, 52, "day1", meta.TypeDirectory, 51)
		_ = x.rdb.HDel(context.Background(), "d50", "day1").Err()
		setRedisAttr(t, x, 51, meta.TypeDirectory, 52, 0, 1700000000)
		_ = os.MkdirAll(filepath.Join(x.fuseRoot, "other"), 0o700)
		if err := os.Rename(filepath.Join(x.fuseRoot, "projects/day1"), filepath.Join(x.fuseRoot, "other/day1")); err != nil {
			t.Fatal(err)
		}
		renameDirInMirror(t, x.store, "projects/day1", "other/day1")
		provider.DrainMovedPins(context.Background())

		if e, ok := ps.Get("/volume/other/day1/roll.mov"); ok {
			t.Fatalf("subfolder moved outside pinned root was falsely followed: %+v", e)
		}
	})
}

// With PullPending running concurrently (as in production), reproveMoved holds
// moved WasReady generations out of Pending() during WAN round trips so workers
// never steal them for redundant FUSE re-read & SHA-256 re-hash.
func TestPinnedFolderPullPendingDoesNotStealDuringReproveMoved(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, pf, _, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	b := x.jfs.handler.cacheBinding.Load()
	origReadProofs := b.readProofs
	enteredReprove := make(chan struct{})
	releaseReprove := make(chan struct{})
	var once sync.Once
	b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		if len(q) > 0 && q[0].Path == "media-raced/clip.mov" {
			once.Do(func() { close(enteredReprove) })
			<-releaseReprove
		}
		return origReadProofs(ctx, uuid, q)
	}
	pf.Go(func() { pf.PullPending(pf.Context(), 100) })
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
	time.Sleep(100 * time.Millisecond)

	setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
	setRedisEdge(t, x, 1, "media-raced", meta.TypeDirectory, 2)
	_ = x.rdb.HDel(context.Background(), "d1", "media").Err()
	if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-raced")); err != nil {
		t.Fatal(err)
	}
	renameDirInMirror(t, x.store, "media", "media-raced")

	select {
	case <-enteredReprove:
	case <-time.After(5 * time.Second):
		t.Fatal("reproveMoved did not enter readProofs")
	}
	// Fire PullPending multiple times while reproveMoved waits on WAN RTT.
	for range 3 {
		pf.Wake()
		time.Sleep(25 * time.Millisecond)
	}
	if got := pf.LiveStats().FilesPrefetched; got != 0 {
		close(releaseReprove)
		t.Fatalf("PullPending stole moved Ready row during reproveMoved RTT: FilesPrefetched=%d", got)
	}
	close(releaseReprove)
	waitForPin(t, "moved pin fast-reproved Ready", func() bool {
		return pins.IsPinnedReady("/volume/media-raced/clip.mov")
	})
	if got := pf.LiveStats().FilesPrefetched; got != 0 {
		t.Fatalf("worker re-read & re-hashed moved Ready pin: FilesPrefetched=%d, want 0", got)
	}
}

// End-to-end verification of OwnedPinProvider.ProvePathsBatch separating
// per-entry non-provability (hard links, non-admitted Ready rows) from real
// server/transport silence (Redis BUSY / offline).
func TestProvePathsBatchSeparatesHardLinksAndNonAdmittedFromBusySilence(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	body2 := bytes.Repeat([]byte{'K'}, 8192)
	_, ino2 := addExtraPinnedFile(t, x, "media", 2, "hardlink.mov", 120, body2)
	pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov", "/volume/media/hardlink.mov")

	// Mark hardlink.mov as Parent=0 in Redis (JuiceFS hard link).
	setRedisAttr(t, x, ino2, meta.TypeFile, 0, uint64(len(body2)), 1700000000)

	eClip, _ := pins.Get("/volume/media/clip.mov")
	eHL, _ := pins.Get("/volume/media/hardlink.mov")
	nonAdmitted := pin.Entry{Path: "/volume/media/ghost.mov", Status: pin.StatusReady, Generation: "unadmitted-gen"}

	answers, handled := provider.ProvePathsBatch(context.Background(), []pin.Entry{nonAdmitted, *eHL, *eClip})
	if answers[0] != pin.PathNoAnswer || !handled[0] {
		t.Fatalf("non-admitted Ready row: answer=%v handled=%v, want PathNoAnswer + handled=true", answers[0], handled[0])
	}
	if answers[1] != pin.PathNoAnswer || !handled[1] {
		t.Fatalf("hard link: answer=%v handled=%v, want PathNoAnswer + handled=true", answers[1], handled[1])
	}
	if answers[2] != pin.PathProven || !handled[2] {
		t.Fatalf("healthy clip: answer=%v handled=%v, want PathProven + handled=true", answers[2], handled[2])
	}

	// Genuine Redis BUSY error must stay handled=false so cursor holds & retries.
	b := x.jfs.handler.cacheBinding.Load()
	orig := b.readProofs
	b.readProofs = func(_ context.Context, _ string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		out := make([]metadata.PathProofResult, len(q))
		for i := range q {
			out[i] = metadata.PathProofResult{Err: errors.Join(metadata.ErrReadPathProof, errors.New("BUSY Redis is busy running a script"))}
		}
		return out, nil
	}
	t.Cleanup(func() { b.readProofs = orig })
	busyAns, busyHandled := provider.ProvePathsBatch(context.Background(), []pin.Entry{*eClip})
	if busyAns[0] != pin.PathNoAnswer || busyHandled[0] {
		t.Fatalf("Redis BUSY: answer=%v handled=%v, want PathNoAnswer + handled=false", busyAns[0], busyHandled[0])
	}
}

// Stress-tests lock ordering across PinGuardLoop, NoteSubtreeMoved overflow
// (>256 events), pinnedInodes, IsPinnedReady, TrackedRoots, and Pin/Unpin.
func TestPinnedFolderLockOrderingDeadlockStress(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	pins, pf, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

	pf.Go(func() { pf.PinGuardLoop(pf.Context(), 30*time.Millisecond) })

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			provider.NoteSubtreeMoved(fmt.Sprintf("unrelated_%d", i), fmt.Sprintf("unrelated_%d_b", i))
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = x.jfs.handler.pinnedInodes()
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = pins.IsPinnedReady("/volume/media/clip.mov")
			_, _ = pins.TrackedRoots()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			root := fmt.Sprintf("/volume/tmp_%d", i%3)
			_ = pins.Pin(root+"/x.mov", 10, root)
			_ = pins.EnsureRootInode(root, uint64(5000+i%3))
			_, _ = pins.Unpin(root)
		}
	}()
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	if !pf.StopWithin(5 * time.Second) {
		t.Fatal("prefetcher deadlocked on stop after lock-ordering stress")
	}
}

// End-to-end verification that a tail non-admitted Ready row does not cause a
// readProofs timeout to skip earlier healthy Ready pins or suppress retry in
// PinGuardLoop.
func TestProvePathsEndToEndTailNonAdmittedDoesNotSkipTimedOutPins(t *testing.T) {
	x := newBoundCacheFixture(t)
	clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
		t.Fatal(err)
	}
	bodyA := bytes.Repeat([]byte{'A'}, 8192)
	bodyB := bytes.Repeat([]byte{'C'}, 8192)
	_, _ = addExtraPinnedFile(t, x, "media", 2, "a.mov", 121, bodyA)
	_, _ = addExtraPinnedFile(t, x, "media", 2, "b.mov", 122, bodyB)
	pins, pf, _, _ := pinFolderAndWaitReady(t, x, "/volume/media",
		"/volume/media/a.mov", "/volume/media/b.mov", "/volume/media/clip.mov")

	// Add a tail Ready row that is NOT admitted in RAM (simulating a failed
	// RestoreReady entry after restart).
	if err := pins.Pin("/volume/media/z_ghost.mov", 10, "/volume/media"); err != nil {
		t.Fatal(err)
	}
	ghost, _ := pins.Get("/volume/media/z_ghost.mov")
	if ok, err := pins.CompleteMovedReady(*ghost, []byte(`{"Version":1}`)); err != nil || !ok {
		t.Fatalf("mark ghost Ready: ok=%v err=%v", ok, err)
	}

	b := x.jfs.handler.cacheBinding.Load()
	origReadProofs := b.readProofs
	var attempts atomic.Int32
	var provenMu sync.Mutex
	provenPaths := map[string]bool{}
	b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
		if attempts.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		res, err := origReadProofs(ctx, uuid, q)
		if err == nil {
			provenMu.Lock()
			for i, r := range res {
				if r.Err == nil {
					provenPaths[q[i].Path] = true
				}
			}
			provenMu.Unlock()
		}
		return res, err
	}
	t.Cleanup(func() { b.readProofs = origReadProofs })

	// Run PinGuardLoop with a long interval; the first pass times out on
	// readProofs, and the forward-prefix cursor must retry promptly (within
	// pathProofRetryBase = 5s) instead of skipping a.mov, b.mov, clip.mov.
	pf.Go(func() { pf.PinGuardLoop(pf.Context(), time.Hour) })
	waitForPin(t, "timed-out pins retried despite tail non-admitted row", func() bool {
		provenMu.Lock()
		defer provenMu.Unlock()
		return provenPaths["media/a.mov"] && provenPaths["media/b.mov"] && provenPaths["media/clip.mov"]
	})
}

// Offline A <-> B swap where only ONE root (/volume/alpha) was marked suspect
// on guard pass 1 must expand to include the colliding tracked root
// (/volume/beta) before calling ShowFoldersAt so neither root is clobbered.
func TestPinnedFolderOfflinePartialSuspectSwapDoesNotClobberOtherRoot(t *testing.T) {
	x := newBoundCacheFixture(t)
	for _, d := range []struct {
		name string
		ino  uint64
	}{{"alpha", 30}, {"beta", 31}} {
		setRedisDirAttrWithNlink(t, x, d.ino, 1, 1700000000)
		setRedisEdge(t, x, 1, d.name, meta.TypeDirectory, d.ino)
		e := metadata.MakeEntry(d.name, true, 0, time.Unix(1700000000, 123), d.ino)
		e.MtimeNsecKnown = true
		if err := x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	bodyA := bytes.Repeat([]byte{'X'}, 16384)
	bodyB := bytes.Repeat([]byte{'Y'}, 16384)
	_, _ = addExtraPinnedFile(t, x, "alpha", 30, "a.mov", 95, bodyA)
	_, _ = addExtraPinnedFile(t, x, "beta", 31, "b.mov", 96, bodyB)

	ps, _, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
	_, _ = ps.Unpin("/volume")
	_ = ps.Pin("/volume/alpha/a.mov", int64(len(bodyA)), "/volume/alpha")
	_ = ps.Pin("/volume/beta/b.mov", int64(len(bodyB)), "/volume/beta")
	worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
	defer worker.StopWithin(5 * time.Second)
	for _, p := range []string{"/volume/alpha/a.mov", "/volume/beta/b.mov"} {
		e, _ := ps.Get(p)
		if err := worker.EnqueueWait(context.Background(), *e); err != nil {
			t.Fatalf("pin %s: %v", p, err)
		}
	}

	// Swap alpha (30) <-> beta (31) ONLY on Redis & backing — mirror stays stale.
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

	// Only alpha was marked suspect in guard pass 1.
	provider.noteRootSuspect("/volume/alpha")
	requeued := provider.ReconcileRenamedPins(context.Background())
	if requeued != 0 {
		t.Fatalf("partial-suspect swap requeued = %d, want 0", requeued)
	}
	if o30, o31 := x.store.OwnerOf(30), x.store.OwnerOf(31); o30 == nil || o30.Path != "beta" || o31 == nil || o31.Path != "alpha" {
		t.Fatalf("mirror owners after partial-suspect swap: 30=%v 31=%v", o30, o31)
	}
	if !ps.IsPinnedReady("/volume/beta/a.mov") || !ps.IsPinnedReady("/volume/alpha/b.mov") {
		t.Fatalf("partial-suspect swap Ready: beta/a=%v alpha/b=%v",
			ps.IsPinnedReady("/volume/beta/a.mov"), ps.IsPinnedReady("/volume/alpha/b.mov"))
	}
}

// Verifies reproveMoved releases held generations across errors, cancellation,
// volume mismatches, and panics; concurrent Unpin racing reproveMoved leaves no
// ghosts or leaked RAM state; and queued ping-pong renames of a nested pinned
// root keep it Ready.
func TestPinnedFolderReproveFailureReleaseUnpinRaceAndNestedPingPong(t *testing.T) {
	t.Run("reproveMoved releases held generations on error, cancel, volume error, and panic", func(t *testing.T) {
		for _, mode := range []string{"readProofs_error", "ctx_cancel", "refetch_volume_err", "panic_in_readProofs"} {
			t.Run(mode, func(t *testing.T) {
				x := newBoundCacheFixture(t)
				clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
				if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
					t.Fatal(err)
				}
				pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

				b := x.jfs.handler.cacheBinding.Load()
				origReadProofs := b.readProofs
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				switch mode {
				case "readProofs_error":
					b.readProofs = func(context.Context, string, []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
						return nil, errors.New("injected transport error")
					}
				case "ctx_cancel":
					b.readProofs = func(c context.Context, u string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
						cancel()
						return origReadProofs(c, u, q)
					}
				case "refetch_volume_err":
					_ = x.rdb.Set(context.Background(), "setting", `{"UUID":"wrong-uuid","BlockSize":4096}`, 0).Err()
				case "panic_in_readProofs":
					b.readProofs = func(context.Context, string, []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
						panic("injected panic during reproveMoved")
					}
				}

				setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
				setRedisEdge(t, x, 1, "media-err", meta.TypeDirectory, 2)
				_ = x.rdb.HDel(context.Background(), "d1", "media").Err()
				if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-err")); err != nil {
					t.Fatal(err)
				}
				renameDirInMirror(t, x.store, "media", "media-err")

				func() {
					defer func() { _ = recover() }()
					provider.DrainMovedPins(ctx)
				}()

				pend, err := pins.Pending(10)
				if err != nil {
					t.Fatal(err)
				}
				if len(pend) != 1 || pend[0].Path != "/volume/media-err/clip.mov" {
					t.Fatalf("mode=%s: Pending after failed reproveMoved = %+v, want 1 un-held moved entry", mode, pend)
				}
			})
		}
	})

	t.Run("Unpin racing reproveMoved leaves zero ghosts and zero leaked live entries", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		clipPath := filepath.Join(x.fuseRoot, "media/clip.mov")
		if err := os.WriteFile(clipPath, x.want, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(clipPath, time.Unix(1700000000, 123), time.Unix(1700000000, 123)); err != nil {
			t.Fatal(err)
		}
		pins, _, provider, _ := pinFolderAndWaitReady(t, x, "/volume/media", "/volume/media/clip.mov")

		b := x.jfs.handler.cacheBinding.Load()
		origReadProofs := b.readProofs
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		b.readProofs = func(ctx context.Context, uuid string, q []metadata.PathProofRequest) ([]metadata.PathProofResult, error) {
			once.Do(func() { close(entered) })
			<-release
			return origReadProofs(ctx, uuid, q)
		}

		setRedisDirAttrWithNlink(t, x, 2, 1, 1700000000)
		setRedisEdge(t, x, 1, "media-unpin", meta.TypeDirectory, 2)
		_ = x.rdb.HDel(context.Background(), "d1", "media").Err()
		if err := os.Rename(filepath.Join(x.fuseRoot, "media"), filepath.Join(x.fuseRoot, "media-unpin")); err != nil {
			t.Fatal(err)
		}
		renameDirInMirror(t, x.store, "media", "media-unpin")

		done := make(chan int, 1)
		go func() {
			done <- provider.DrainMovedPins(context.Background())
		}()

		<-entered
		if n, err := pins.Unpin("/volume/media-unpin"); err != nil || n != 1 {
			close(release)
			t.Fatalf("concurrent Unpin: n=%d err=%v", n, err)
		}
		close(release)
		<-done

		if pins.IsPinnedReady("/volume/media-unpin/clip.mov") {
			t.Fatal("unpinned file was admitted Ready by racing reproveMoved")
		}
		if roots, err := pins.TrackedRoots(); err != nil || len(roots) != 0 {
			t.Fatalf("ghost tracked roots after concurrent Unpin: %+v err=%v", roots, err)
		}
		if all, err := pins.All(); err != nil || len(all) != 0 {
			t.Fatalf("ghost entries after concurrent Unpin: %+v err=%v", all, err)
		}
		provider.mu.RLock()
		liveLen := len(provider.live)
		provider.mu.RUnlock()
		if liveLen != 0 {
			t.Fatalf("leaked provider.live entries after concurrent Unpin: %d", liveLen)
		}
	})

	t.Run("nested pinned roots keep Ready on queued ping-pong rename", func(t *testing.T) {
		x := newBoundCacheFixture(t)
		for _, d := range []struct {
			p      string
			parent uint64
			ino    uint64
			name   string
		}{
			{"A", 1, 40, "A"},
			{"A/B", 40, 41, "B"},
		} {
			setRedisEdge(t, x, d.parent, d.name, meta.TypeDirectory, d.ino)
			setRedisAttr(t, x, d.ino, meta.TypeDirectory, d.parent, 0, 1700000000)
			e := metadata.MakeEntry(d.p, true, 0, time.Unix(1700000000, 123), d.ino)
			e.MtimeNsecKnown = true
			_ = x.store.Insert(e)
		}
		bTop := bytes.Repeat([]byte{'T'}, 8192)
		bInner := bytes.Repeat([]byte{'I'}, 8192)
		_, _ = addExtraPinnedFile(t, x, "A", 40, "top.mov", 111, bTop)
		_, _ = addExtraPinnedFile(t, x, "A/B", 41, "inner.mov", 112, bInner)

		ps, _, provider, _ := pinBoundClip(t, x, int64(len(x.want)))
		_, _ = ps.Unpin("/volume")
		_ = ps.Pin("/volume/A/top.mov", int64(len(bTop)), "/volume/A")
		_ = ps.Pin("/volume/A/B/inner.mov", int64(len(bInner)), "/volume/A/B")
		worker := pin.NewPrefetcher(ps, x.fuseRoot, "/volume", 1, provider)
		defer worker.StopWithin(5 * time.Second)
		for _, p := range []string{"/volume/A/top.mov", "/volume/A/B/inner.mov"} {
			e, _ := ps.Get(p)
			if err := worker.EnqueueWait(context.Background(), *e); err != nil {
				t.Fatalf("pin %s: %v", p, err)
			}
		}

		// Ping-pong rename queued before drain while mirror remains at A/B.
		provider.NoteSubtreeMoved("A/B", "A/B2")
		provider.NoteSubtreeMoved("A/B2", "A/B")
		if requeued := provider.DrainMovedPins(context.Background()); requeued != 0 {
			t.Fatalf("ping-pong rename requeued = %d, want 0", requeued)
		}
		if !ps.IsPinnedReady("/volume/A/B/inner.mov") || !ps.IsPinnedReady("/volume/A/top.mov") {
			t.Fatalf("nested ping-pong Ready: inner=%v top=%v",
				ps.IsPinnedReady("/volume/A/B/inner.mov"), ps.IsPinnedReady("/volume/A/top.mov"))
		}
	})
}
