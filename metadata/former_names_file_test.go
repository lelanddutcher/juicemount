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
