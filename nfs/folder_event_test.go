package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// What the app's news of FOLDERS does to the block lists of files. The news come
// through the calls that the product makes: a folder read again after a push
// (ReconcileUpsertBatch), an event of the feed (ApplyEvent) and the hook itself.
//
// In the bytes of these tests 'B' is the pinned file on this Mac's disk, 'F' is
// what the volume holds at its path, and 'R' is another file's block.

// folderRead is the write of a folder that was read again after a push.
func folderRead(t *testing.T, x *boundCacheFixture, rows ...*metadata.Entry) {
	t.Helper()
	epoch, err := x.store.CaptureStoreEpoch()
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range rows {
		e.MtimeNsecKnown = true
	}
	if _, err := x.store.ReconcileUpsertBatch(rows, epoch); err != nil {
		t.Fatal(err)
	}
}

func folderRow(name string, inode uint64, sec int64) *metadata.Entry {
	return metadata.MakeEntry(name, true, 0, time.Unix(sec, 123), inode)
}

func folderEvent(op, name string, inode uint64, sec int64) metadata.MetadataEvent {
	return metadata.MetadataEvent{Op: op, Path: name, Inode: inode, IsDir: true, Mtime: sec}
}

// residentToken is the promise that the clip's list of blocks was not dropped.
func residentToken(t *testing.T, x *boundCacheFixture) cache.ResidentToken {
	t.Helper()
	token, err := x.jfs.handler.cacheReader.Load().ResidentEOF(x.ino, cache.ResidentAttr{Size: int64(len(x.want)), MtimeNS: 1700000000*1e9 + 123, Valid: true})
	if err != nil || !token.Valid() {
		t.Fatalf("no list of blocks: %v", err)
	}
	return token
}

// readClip reads the start of the clip straight from this Mac's disk.
func readClip(x *boundCacheFixture) ([]byte, int, error) {
	h := x.jfs.handler
	got := make([]byte, 4096)
	id, found := x.store.LookupCachedFileIdentity(pinnedClip)
	if !found {
		return got, 0, os.ErrNotExist
	}
	n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, time.Second)
	return got, n, err
}

// A folder that is made, gets a new date, is renamed or deleted somewhere on the
// volume, by a teammate or by this Mac: the pin stays ready, it is not made again
// (its generation stays), and its bytes are there without a server.
func TestNewsOfAFolderCostsNoFileItsBlocks(t *testing.T) {
	for name, news := range map[string]func(*testing.T, *boundCacheFixture, uint64){
		"a new folder, read after a push": func(t *testing.T, x *boundCacheFixture, n uint64) {
			folderRead(t, x, folderRow("elsewhere"+strconv.FormatUint(n, 10), 9000+n, 1700000700))
		},
		"a new folder, by the feed": func(_ *testing.T, x *boundCacheFixture, n uint64) {
			x.rc.ApplyEvent(folderEvent("create", "elsewhere"+strconv.FormatUint(n, 10), 9000+n, 1700000700))
		},
		"the hook": func(_ *testing.T, x *boundCacheFixture, _ uint64) {
			x.store.NotifyContentInvalidated("elsewhere", true)
		},
		"a new date of the file's folder, read after a push": func(t *testing.T, x *boundCacheFixture, n uint64) {
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500+int64(n))
			folderRead(t, x, folderRow("media", 2, 1700000500+int64(n)))
		},
		"a new date of the file's folder, by the feed": func(t *testing.T, x *boundCacheFixture, n uint64) {
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500+int64(n))
			x.rc.ApplyEvent(folderEvent("update", "media", 2, 1700000500+int64(n)))
		},
		"another folder is renamed": func(_ *testing.T, x *boundCacheFixture, n uint64) {
			x.rc.ApplyEvent(folderEvent("create", "old", 9000, 1700000700))
			e := folderEvent("rename", "new", 9000, 1700000700)
			e.OldPath = "old"
			x.rc.ApplyEvent(e)
		},
		"another folder is deleted": func(_ *testing.T, x *boundCacheFixture, n uint64) {
			x.rc.ApplyEvent(folderEvent("create", "old", 9000, 1700000700))
			x.rc.ApplyEvent(folderEvent("delete", "old", 9000, 0))
		},
	} {
		t.Run(name, func(t *testing.T) {
			x, pins, pf, _ := readyPin(t)
			before, _ := pins.Get(pinnedClipPath)
			token := residentToken(t, x)
			pf.Go(func() { pf.PullPending(pf.Context(), 100) }) // the workers would make it again
			pf.Go(func() { pf.PinGuardLoop(pf.Context(), 20*time.Millisecond) })
			for n := uint64(0); n < 3; n++ {
				news(t, x, n)
				if !pins.IsPinnedReady(pinnedClipPath) || !token.Valid() {
					t.Fatalf("news %d: ready %v, list of blocks kept %v", n, pins.IsPinnedReady(pinnedClipPath), token.Valid())
				}
			}
			waitForPin(t, "a proof with today's dates", func() bool { return saveMayReplace(t, x) })
			if after, _ := pins.Get(pinnedClipPath); after.Generation != before.Generation || after.Status != pin.StatusReady {
				t.Fatal("the pin was made again")
			}
			x.session.SetOnline(false)
			if got, n, err := readClip(x); err != nil || n != len(got) || !bytes.Equal(got, x.want[:n]) {
				t.Fatalf("without a server: %d bytes, %v", n, err)
			}
		})
	}
}

// The folder of the pinned file goes, or another one takes its name. Its block
// lists stay, because each belongs to a file number. The proof of the path ends:
// no byte of the old file is handed out, with or without a server.
func TestAFolderThatGoesTakesItsFilesWithIt(t *testing.T) {
	otherFolder := func(t *testing.T, x *boundCacheFixture) { // on the server
		setRedisEdge(t, x, 1, "media", meta.TypeDirectory, 99)
		setRedisAttr(t, x, 99, meta.TypeDirectory, 1, 0, 1700000000)
		setRedisEdge(t, x, 99, "clip.mov", meta.TypeFile, 4243)
		setRedisAttr(t, x, 4243, meta.TypeFile, 99, uint64(len(x.want)), 1700000000)
	}
	gone := func(t *testing.T, x *boundCacheFixture) {
		if err := x.rdb.HDel(context.Background(), "d1", "media").Err(); err != nil {
			t.Fatal(err)
		}
	}
	for name, news := range map[string]func(*testing.T, *boundCacheFixture){
		"another folder, read after a push": func(t *testing.T, x *boundCacheFixture) {
			otherFolder(t, x)
			folderRead(t, x, folderRow("media", 99, 1700000000))
		},
		"another folder, by the feed": func(t *testing.T, x *boundCacheFixture) {
			otherFolder(t, x)
			x.rc.ApplyEvent(folderEvent("create", "media", 99, 1700000000))
		},
		"another folder is renamed over it": func(t *testing.T, x *boundCacheFixture) {
			otherFolder(t, x)
			e := folderEvent("rename", "media", 99, 1700000000)
			e.OldPath = "incoming"
			x.rc.ApplyEvent(e)
		},
		"renamed": func(t *testing.T, x *boundCacheFixture) {
			gone(t, x)
			e := folderEvent("rename", "media-2", 2, 1700000000)
			e.OldPath = "media"
			x.rc.ApplyEvent(e)
		},
		"deleted": func(t *testing.T, x *boundCacheFixture) {
			gone(t, x)
			x.rc.ApplyEvent(folderEvent("delete", "media", 2, 0))
		},
		"deleted and made again with its number": func(t *testing.T, x *boundCacheFixture) {
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, 4243)
			setRedisAttr(t, x, 4243, meta.TypeFile, 2, uint64(len(x.want)), 1700000000)
			x.rc.ApplyEvent(folderEvent("delete", "media", 2, 0))
			x.rc.ApplyEvent(folderEvent("create", "media", 2, 1700000000))
		},
	} {
		for _, online := range []bool{true, false} {
			t.Run(name+map[bool]string{true: ", online", false: ", offline"}[online], func(t *testing.T) {
				x, pins, _, _ := readyPin(t)
				news(t, x)
				if pins.IsPinnedReady(pinnedClipPath) {
					t.Fatal("still ready")
				}
				x.session.SetOnline(online)
				if online {
					if err := x.session.Qualify(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				if got, n, err := readClip(x); n != 0 || err == nil || !bytes.Equal(got, make([]byte, len(got))) {
					t.Fatalf("%d old bytes, %v", n, err)
				}
			})
		}
	}
}

// A teammate replaces the file, and the folder's new date and the file's new row
// come in either order, or the file's row does not come at all. A read gives the
// new bytes each time, and the pin does not stay ready with the old ones.
func TestFileReplacedInTheMomentOfAFolderEvent(t *testing.T) {
	for _, order := range []string{"folder first", "file first", "together", "the file's news are missed"} {
		t.Run(order, func(t *testing.T) {
			x, pins, _, provider := readyPin(t)
			e, _ := pins.Get(pinnedClipPath)
			backing := filepath.Join(x.fuseRoot, "media/clip.mov")
			if err := os.WriteFile(backing+".tmp", bytes.Repeat([]byte{'F'}, len(x.want)), 0o600); err != nil {
				t.Fatal(err)
			}
			inode := inodeOfPath(t, backing+".tmp")
			setRedisEdge(t, x, 2, "clip.mov", meta.TypeFile, inode)
			setRedisAttr(t, x, inode, meta.TypeFile, 2, uint64(len(x.want)), 1700000500)
			setRedisAttr(t, x, 2, meta.TypeDirectory, 1, 0, 1700000500)
			folder := folderRow("media", 2, 1700000500)
			file := metadata.MakeEntry(pinnedClip, false, int64(len(x.want)), time.Unix(1700000500, 123), inode)
			switch order {
			case "folder first":
				folderRead(t, x, folder)
				folderRead(t, x, file)
			case "file first":
				folderRead(t, x, file)
				folderRead(t, x, folder)
			case "together":
				folderRead(t, x, folder, file)
			default:
				folderRead(t, x, folder)
				if got := provider.ProvePaths(context.Background(), []pin.Entry{*e})[0]; got != pin.PathRefused {
					t.Fatalf("the guard's answer is %d", got)
				}
			}
			if pins.IsPinnedReady(pinnedClipPath) {
				t.Fatal("ready with the old bytes")
			}
			if got, n, err := readClip(x); n != 0 {
				t.Fatalf("%q from this Mac's disk: %v", got[0], err)
			}
			if order == "the file's news are missed" {
				return // the volume's own answer for an old handle is not the subject
			}
			if err := os.Rename(backing+".tmp", backing); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, 4096)
			if _, err := openBoundCacheFile(t, x).ReadAt(got, 0); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{'F'}, len(got))) {
				t.Fatalf("read %q: %v", got[0], err)
			}
		})
	}
}

// writeBlock puts a block of juicefs with its checksums on this Mac's disk.
func writeBlock(t *testing.T, x *boundCacheFixture, slice uint64, data []byte) string {
	t.Helper()
	chunks, err := cache.VolumeCacheDir(x.volumeUUID)
	if err != nil {
		t.Fatal(err)
	}
	encoded, table := bytes.Clone(data), crc32.MakeTable(crc32.Castagnoli)
	for start := 0; start < len(data); start += 32 << 10 {
		encoded = binary.BigEndian.AppendUint32(encoded, crc32.Checksum(data[start:min(start+32<<10, len(data))], table))
	}
	name := filepath.Join(chunks, "0/0", strconv.FormatUint(slice, 10)+"_0_"+strconv.Itoa(len(data)))
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

func setRedisList(t *testing.T, x *boundCacheFixture, key string, slice uint64, size int) {
	t.Helper()
	var record [24]byte
	binary.BigEndian.PutUint64(record[4:12], slice)
	binary.BigEndian.PutUint32(record[12:16], uint32(size))
	binary.BigEndian.PutUint32(record[20:24], uint32(size))
	if err := errors.Join(x.rdb.Del(context.Background(), key).Err(), x.rdb.RPush(context.Background(), key, string(record[:])).Err()); err != nil {
		t.Fatal(err)
	}
}

// The server was restored from a backup and gives numbers out again: the pinned
// file's number belongs to a new file in a new folder. The app has the pinned
// file's list for that number, a moment old. The new file must not get its bytes.
func TestAFileNumberThatIsUsedAgain(t *testing.T) {
	x, pins, _, _ := readyPin(t)
	if got, n, err := readClip(x); n == 0 || got[0] != 'B' {
		t.Fatalf("first read: %v", err)
	}
	other := bytes.Repeat([]byte{'R'}, 32<<10)
	writeBlock(t, x, 78, other)
	if err := x.rdb.HDel(context.Background(), "d2", "clip.mov").Err(); err != nil {
		t.Fatal(err)
	}
	setRedisEdge(t, x, 1, "new", meta.TypeDirectory, 3)
	setRedisAttr(t, x, 3, meta.TypeDirectory, 1, 0, 1700000900)
	setRedisEdge(t, x, 3, "other.mov", meta.TypeFile, x.ino)
	setRedisAttr(t, x, x.ino, meta.TypeFile, 3, uint64(len(other)), 1700000900)
	setRedisList(t, x, boundChunkKey(0), 78, len(other))
	folderRead(t, x, folderRow("new", 3, 1700000900))
	folderRead(t, x, metadata.MakeEntry("new/other.mov", false, int64(len(other)), time.Unix(1700000900, 123), x.ino))
	if pins.IsPinnedReady(pinnedClipPath) {
		t.Fatal("the pin of the old file is ready")
	}
	h := x.jfs.handler
	id, found := x.store.LookupCachedFileIdentity("new/other.mov")
	if !found {
		t.Fatal("no row")
	}
	got := make([]byte, 4096)
	n, err := h.readCacheBlock(context.Background(), h.cacheReader.Load(), id, id.Inode, 0, got, time.Second)
	if err != nil || n != len(got) || !bytes.Equal(got, other[:n]) {
		t.Fatalf("%d bytes of %q: %v", n, got[0], err)
	}
	if got, n, err := readClip(x); n != 0 {
		t.Fatalf("the old path gives %q: %v", got[0], err)
	}
}

// A read that began with an up-to-date proof looks at the folders again after the
// bytes: one of them was replaced while the disk was read.
func TestStrictReadChecksTheFoldersAfterTheBytes(t *testing.T) {
	x := newBoundCacheFixture(t)
	if _, n, err := readClip(x); n == 0 {
		t.Fatal(err)
	}
	b := x.jfs.handler.cacheBinding.Load()
	b.readProof = func(context.Context, string, string, []uint64) (metadata.RedisPathProof, error) {
		t.Error("the read was not strict at its start")
		return metadata.RedisPathProof{}, errors.New("no")
	}
	b.beforeCacheRead = func() { folderRead(t, x, folderRow("media", 99, 1700000000)) }
	if got, n, err := readClip(x); n != 0 || !errors.Is(err, syscall.EAGAIN) || !bytes.Equal(got, make([]byte, len(got))) {
		t.Fatalf("%d bytes of a file in a replaced folder: %v", n, err)
	}
}
