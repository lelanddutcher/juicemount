package metadata

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/redis/go-redis/v9"
)

// A save that a rename puts over a file keeps that file's change time. A later
// rename of the same save changes the file, so the time is not known any more.
func TestReplacedFilesChangeTimeIsKept(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	for _, st := range []DrainState{DrainReady, DrainDraining} {
		state := string(st)
		s := NewSpoolStore(store.DB())
		id, err := s.InsertWithBase(state+".tmp", "/spool/"+state, SpoolBase{Kind: SpoolBaseAbsent}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkReady(id, 9, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		if st == DrainDraining {
			if ok, err := s.MarkDraining(id); err != nil || !ok {
				t.Fatal(ok, err)
			}
		}
		want := SpoolBase{Kind: SpoolBaseReplace, Ino: 7, MtimeNs: 11, CtimeNs: 12, Len: 13}
		moved, err := s.MigrateActivePathsWithBase(state+".tmp", state, func(string, SpoolBase, uint64) (SpoolBase, uint64) { return want, 1 })
		if err != nil || len(moved) != 1 {
			t.Fatal(moved, err)
		}
		if got, _, err := s.DrainBase(moved[0].NewID); err != nil || got != want {
			t.Errorf("%s: the base is %+v, %v, want %+v", state, got, err, want)
		}
		moved, err = s.MigrateActivePathsWithBase(state, state+"2", nil)
		if err != nil || len(moved) != 1 {
			t.Fatal(moved, err)
		}
		want.CtimeNs = 0
		if got, _, err := s.DrainBase(moved[0].NewID); err != nil || got != want {
			t.Errorf("%s, renamed again: the base is %+v, %v, want %+v", state, got, err, want)
		}
	}
}

// FileAt reads the name and the file from Redis itself. An answer that says
// nothing about a file is neither "no such file" nor a file.
func TestFileAtAgainstRedis(t *testing.T) {
	db := liveRedisOrSkip(t)
	ctx := context.Background()
	rc := &RedisClient{}
	rc.rdb.Store(db)
	const folder, ino, other = 990001, 1<<33 + 5, 990003 // an inode past 32 bits
	entry := func(ino uint64) []byte { return binary.BigEndian.AppendUint64([]byte{1}, ino) }
	attr := make([]byte, 71)
	attr[1], attr[2] = 1<<4|0o7540>>8, 0o7540&0xff
	binary.BigEndian.PutUint32(attr[3:], 502)
	binary.BigEndian.PutUint32(attr[47:], 2)
	binary.BigEndian.PutUint64(attr[23:], 100)
	binary.BigEndian.PutUint32(attr[31:], 5)
	binary.BigEndian.PutUint64(attr[35:], 200)
	binary.BigEndian.PutUint32(attr[43:], 6)
	binary.BigEndian.PutUint64(attr[51:], 77)
	t.Cleanup(func() { db.Del(ctx, "d990001", "i8589934597", "i990003", "x8589934597") })
	db.HSet(ctx, "d990001", "a", entry(ino), "gone", entry(990009), "odd", "x")
	db.Set(ctx, "i8589934597", attr, 0)
	folderAttr := append([]byte(nil), attr...)
	folderAttr[1] = 2 << 4
	db.Set(ctx, "i990003", folderAttr, 0)
	want := FileNow{Inode: ino, Regular: true, Size: 77, MtimeNs: 100e9 + 5, CtimeNs: 200e9 + 6, Mode: 0o7540, Owner: 502, Nlink: 2}
	for _, expect := range []uint64{ino, other} {
		if got, err := rc.FileAt(ctx, folder, "a", expect); err != nil || got != want {
			t.Errorf("expecting %d: %+v, %v, want %+v", expect, got, err, want)
		}
	}
	if got, err := rc.FileAttrs(ctx, ino); err != nil || len(got) != 0 {
		t.Errorf("no attributes: %q, %v", got, err)
	}
	db.HSet(ctx, "x8589934597", "user.tag", "red", "user.empty", "")
	if got, err := rc.FileAttrs(ctx, ino); err != nil || len(got) != 2 || string(got["user.tag"]) != "red" {
		t.Errorf("attributes: %q, %v", got, err)
	}
	db.HSet(ctx, "d990001", "a", entry(other))
	if got, err := rc.FileAt(ctx, folder, "a", ino); err != nil || got.Inode != other || got.Regular {
		t.Errorf("a folder took the name: %+v, %v", got, err)
	}
	if _, err := rc.FileAt(ctx, folder, "none", ino); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no such name: %v", err)
	}
	for _, name := range []string{"gone", "odd"} {
		if _, err := rc.FileAt(ctx, folder, name, ino); !errors.Is(err, ErrMirrorConflict) {
			t.Errorf("%s: %v", name, err)
		}
	}
	silent := &RedisClient{}
	silent.rdb.Store(redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1}))
	if got, err := silent.FileAttrs(ctx, ino); err == nil {
		t.Errorf("attributes without an answer: %q", got)
	}
	if _, err := silent.FileAt(ctx, folder, "a", ino); err == nil || errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrMirrorConflict) {
		t.Errorf("a server that does not answer: %v", err)
	}
}

// A file that Redis has no record of is gone, also for the stand-in that answers as MGET.
func TestOnVolumeOfAFileWithoutARecord(t *testing.T) {
	rc := &RedisClient{testReadAttrs: func(keys []string) ([]interface{}, error) { return make([]interface{}, len(keys)), nil }}
	if there, _, err := rc.OnVolume(context.Background(), 7); there || err != nil {
		t.Fatalf("there %v, error %v; want gone and no error", there, err)
	}
}

func TestInodeStateAgainstRedis(t *testing.T) {
	db := liveRedisOrSkip(t)
	ctx := context.Background()
	rc := &RedisClient{}
	rc.rdb.Store(db)

	mkAttr := func(typ byte, parent uint64, nlink uint32, size uint64, mSec uint64, mNsec uint32, cSec uint64, cNsec uint32) []byte {
		a := make([]byte, 71)
		a[1] = typ << 4
		binary.BigEndian.PutUint64(a[23:], mSec)
		binary.BigEndian.PutUint32(a[31:], mNsec)
		binary.BigEndian.PutUint64(a[35:], cSec)
		binary.BigEndian.PutUint32(a[43:], cNsec)
		binary.BigEndian.PutUint32(a[47:], nlink)
		binary.BigEndian.PutUint64(a[51:], size)
		binary.BigEndian.PutUint64(a[63:], parent)
		return a
	}

	const (
		liveIno           = 991001
		trashedIno        = 991002
		trashedDirIno     = 991003
		hardLiveIno       = 991004
		hardTrashIno      = 991005
		hardMultiTrashIno = 991008
		badIno            = 991006
		missingIno        = 991007
		hourTrash1        = juicefsTrash + 5
		hourTrash2        = juicefsTrash + 7
	)
	t.Cleanup(func() {
		db.Del(ctx,
			"i991001", "i991002", "i991003", "i991004", "p991004",
			"i991005", "p991005", "i991006", "i991008", "p991008",
		)
	})
	db.Set(ctx, "i991001", mkAttr(1, 50, 1, 77, 100, 5, 200, 6), 0)
	db.Set(ctx, "i991002", mkAttr(1, hourTrash1, 1, 128, 300, 9, 400, 10), 0)
	db.Set(ctx, "i991003", mkAttr(2, hourTrash1, 2, 4096, 300, 0, 400, 0), 0)
	db.Set(ctx, "i991004", mkAttr(1, 0, 2, 90, 500, 1, 600, 2), 0)
	db.HSet(ctx, "p991004", "50", "1", "9223372032828243973", "1") // 50 is live, 9223372032828243973 == hourTrash1
	db.Set(ctx, "i991005", mkAttr(1, 0, 1, 95, 700, 3, 800, 4), 0)
	db.HSet(ctx, "p991005", "9223372032828243975", "1") // hourTrash2 only
	db.Set(ctx, "i991008", mkAttr(1, 0, 2, 99, 750, 3, 850, 4), 0)
	db.HSet(ctx, "p991008", "9223372032828243973", "1", "9223372032828243975", "1") // both hourTrash1 and hourTrash2
	db.Set(ctx, "i991006", "short", 0)

	got, err := rc.InodeState(ctx, liveIno)
	wantLive := InodeState{Exists: true, Regular: true, Parent: 50, TrashDir: 0, Nlink: 1, Size: 77, MtimeNs: 100e9 + 5, CtimeNs: 200e9 + 6}
	if err != nil || got.Exists != wantLive.Exists || got.Regular != wantLive.Regular || got.Parent != wantLive.Parent ||
		got.TrashDir != wantLive.TrashDir || got.Nlink != wantLive.Nlink || got.Size != wantLive.Size ||
		got.MtimeNs != wantLive.MtimeNs || got.CtimeNs != wantLive.CtimeNs {
		t.Fatalf("live inode: got %+v, %v; want %+v", got, err, wantLive)
	}

	got, err = rc.InodeState(ctx, trashedIno)
	wantTrashed := InodeState{Exists: true, Regular: true, Parent: hourTrash1, TrashDir: hourTrash1, Nlink: 1, Size: 128, MtimeNs: 300e9 + 9, CtimeNs: 400e9 + 10}
	if err != nil || got.Exists != wantTrashed.Exists || got.Regular != wantTrashed.Regular || got.Parent != wantTrashed.Parent ||
		got.TrashDir != wantTrashed.TrashDir || got.Nlink != wantTrashed.Nlink || got.Size != wantTrashed.Size ||
		got.MtimeNs != wantTrashed.MtimeNs || got.CtimeNs != wantTrashed.CtimeNs {
		t.Fatalf("trashed inode: got %+v, %v; want %+v", got, err, wantTrashed)
	}

	got, err = rc.InodeState(ctx, trashedDirIno)
	if err != nil || !got.Exists || got.Regular || got.TrashDir != hourTrash1 {
		t.Fatalf("trashed dir: got %+v, %v", got, err)
	}

	got, err = rc.InodeState(ctx, missingIno)
	if err != nil || got.Exists {
		t.Fatalf("missing inode: got %+v, %v; want Exists=false", got, err)
	}

	got, err = rc.InodeState(ctx, hardLiveIno)
	if err != nil || !got.Exists || !got.Regular || got.TrashDir != 0 {
		t.Fatalf("hard-linked inode with live link: got %+v, %v; want TrashDir=0", got, err)
	}

	got, err = rc.InodeState(ctx, hardTrashIno)
	if err != nil || !got.Exists || !got.Regular || got.TrashDir != hourTrash2 {
		t.Fatalf("hard-linked inode only in trash: got %+v, %v; want TrashDir=%d", got, err, hourTrash2)
	}

	got, err = rc.InodeState(ctx, hardMultiTrashIno)
	if err != nil || !got.Exists || !got.Regular || got.TrashDir != hourTrash2 ||
		len(got.TrashDirs) != 2 || got.TrashDirs[0] != hourTrash2 || got.TrashDirs[1] != hourTrash1 {
		t.Fatalf("multi-hour trashed hardlink: got %+v, %v; want TrashDirs=[%d %d]", got, err, hourTrash2, hourTrash1)
	}

	if _, err := rc.InodeState(ctx, badIno); !errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("corrupt attr: got %v, want ErrMirrorConflict", err)
	}

	silent := &RedisClient{}
	silent.rdb.Store(redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1}))
	if _, err := silent.InodeState(ctx, liveIno); err == nil || errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("unreachable redis: got %v", err)
	}
}

// A hard-linked file whose last name goes between the two looks (trash off,
// held open) is not on the volume.
func TestOnVolumeOfAHardLinkedFileWithNoNameLeft(t *testing.T) {
	links := []byte{1, 0}
	rc := &RedisClient{testReadAttrs: func([]string) ([]interface{}, error) {
		attr := make([]byte, 71)
		attr[42], attr[50], links = 1, links[0], links[1:]
		return []interface{}{string(attr)}, nil
	}}
	if there, _, err := rc.OnVolume(context.Background(), 7); there || err != nil {
		t.Fatalf("there %v, error %v; want gone and no error", there, err)
	}
}
