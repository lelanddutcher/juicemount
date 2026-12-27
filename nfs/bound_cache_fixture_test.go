package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/redis/go-redis/v9"
)

// The volume that the cache and pin tests share: media/clip.mov, its blocks on
// this machine's disk, and its Redis. startBoundRedis is a real Redis with the
// tag redisoptionsacceptance, and a stand-in in this process without it.

type boundCacheFixture struct {
	jfs                                  *juiceFS
	store                                *metadata.Store
	rc                                   *metadata.RedisClient
	rdb                                  *redis.Client
	session                              *cache.Session
	paths                                *metadata.CachePathEligibility
	want                                 []byte
	ino                                  uint64 // the real st_ino of media/clip.mov: the engine refuses another
	raw, db, state, fuseRoot, volumeUUID string
}

// boundIno is the inode of media/clip.mov in the fixture in use (tests run
// one at a time). It is the real st_ino of the backing file, so Redis keys
// and mirror rows built from it agree with what the engine reads.
var boundIno atomic.Uint64

func boundInodeKey() string { return fmt.Sprintf("i%d", boundIno.Load()) }

func boundChunkKey(index int) string { return fmt.Sprintf("c%d_%d", boundIno.Load(), index) }

func newBoundCacheFixture(t *testing.T, handlerOpts ...HandlerOption) *boundCacheFixture {
	t.Helper()
	return newBoundCacheFixtureWithRedis(t, startBoundRedis(t), handlerOpts...)
}

// Every client in this fixture receives the same supplied logical endpoint.
// The response-hold experiment supplies an owned proxy before construction.
func newBoundCacheFixtureWithRedis(t *testing.T, rawURL string, handlerOpts ...HandlerOption) *boundCacheFixture {
	return newBoundCacheFixtureWithRedisVolume(t, rawURL, "selected-volume", handlerOpts...)
}

func newBoundCacheFixtureWithRedisVolume(t *testing.T, rawURL, uuid string, handlerOpts ...HandlerOption) *boundCacheFixture {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("JM_CACHE_DIR", "")
	x := &boundCacheFixture{raw: rawURL, volumeUUID: uuid, db: filepath.Join(t.TempDir(), "metadata.db"), state: t.TempDir(), fuseRoot: t.TempDir(), want: bytes.Repeat([]byte{'B'}, 65536)}
	return seedBoundCacheFixture(t, x, handlerOpts...)
}

// grows: somebody made the file longer. JuiceFS writes the length to Redis first, and the
// mount shows it after that; the list of this Mac has not heard of it.
func (x *boundCacheFixture) grows(t *testing.T, body []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	attr := meta.Attr{Typ: meta.TypeFile, Parent: 2, Length: uint64(len(body)), Mtime: 1700000009}
	if err := x.rdb.Set(ctx, boundInodeKey(), attr.Marshal(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(x.fuseRoot, "media/clip.mov"), body, 0600); err != nil {
		t.Fatal(err)
	}
}

// seedBoundCacheFixture accepts caller-owned persistent paths for process tests.
func seedBoundCacheFixture(t *testing.T, x *boundCacheFixture, handlerOpts ...HandlerOption) *boundCacheFixture {
	t.Helper()
	pin.SetOffline(false)
	pin.ResetFUSEIdentityForTest()
	t.Cleanup(func() { pin.SetOffline(false); pin.ResetFUSEIdentityForTest() })
	var err error
	x.store, err = metadata.Open(x.db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = x.store.Close() })
	x.rc, err = metadata.NewRedisClientDeferred(x.raw, x.store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.rc.Stop)
	opts, err := redisurl.Parse(x.raw)
	if err != nil {
		t.Fatal(err)
	}
	opts.ContextTimeoutEnabled = true
	opts.MaxRetries = -1
	x.rdb = redis.NewClient(opts)
	t.Cleanup(func() { _ = x.rdb.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	setting, err := json.Marshal(struct {
		UUID      string
		BlockSize int
	}{UUID: x.volumeUUID, BlockSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	attr := func(typ uint8, parent, size uint64) []byte {
		return (&meta.Attr{Typ: typ, Parent: meta.Ino(parent), Length: size, Mtime: 1700000000, Mtimensec: 123}).Marshal()
	}
	edge := func(typ byte, inode uint64) []byte {
		v := make([]byte, 9)
		v[0] = typ
		binary.BigEndian.PutUint64(v[1:], inode)
		return v
	}
	// The Redis graph and the mirror name the file by its real inode: a read
	// goes through the engine, which refuses a mirror inode the file lacks.
	backing := filepath.Join(x.fuseRoot, "media/clip.mov")
	if err = os.MkdirAll(filepath.Dir(backing), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(backing, bytes.Repeat([]byte{'F'}, len(x.want)), 0600); err != nil {
		t.Fatal(err)
	}
	x.ino = inodeOfPath(t, backing)
	boundIno.Store(x.ino)
	var record [24]byte
	binary.BigEndian.PutUint64(record[4:12], 77)
	binary.BigEndian.PutUint32(record[12:16], uint32(len(x.want)))
	binary.BigEndian.PutUint32(record[20:24], uint32(len(x.want)))
	pipe := x.rdb.Pipeline()
	pipe.Set(ctx, "setting", setting, 0)
	pipe.Set(ctx, "i1", attr(meta.TypeDirectory, 1, 0), 0)
	pipe.HSet(ctx, "d1", "media", edge(meta.TypeDirectory, 2))
	pipe.Set(ctx, "i2", attr(meta.TypeDirectory, 1, 0), 0)
	pipe.HSet(ctx, "d2", "clip.mov", edge(meta.TypeFile, x.ino))
	pipe.Set(ctx, boundInodeKey(), attr(meta.TypeFile, 2, uint64(len(x.want))), 0)
	pipe.RPush(ctx, boundChunkKey(0), string(record[:]))
	if _, err = pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for _, e := range []*metadata.Entry{metadata.MakeEntry("media", true, 0, time.Unix(1700000000, 123), 2), metadata.MakeEntry("media/clip.mov", false, int64(len(x.want)), time.Unix(1700000000, 123), x.ino)} {
		e.MtimeNsecKnown = true
		if err = x.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	chunks, err := cache.VolumeCacheDir(x.volumeUUID)
	if err != nil {
		t.Fatal(err)
	}
	block := filepath.Join(chunks, "0/0/77_0_65536")
	if err = os.MkdirAll(filepath.Dir(block), 0700); err != nil {
		t.Fatal(err)
	}
	encoded := append([]byte(nil), x.want...)
	table := crc32.MakeTable(crc32.Castagnoli)
	for start := 0; start < len(x.want); start += 32 << 10 {
		end := start + (32 << 10)
		if end > len(x.want) {
			end = len(x.want)
		}
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], crc32.Checksum(x.want[start:end], table))
		encoded = append(encoded, sum[:]...)
	}
	if err = os.WriteFile(block, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	x.paths, err = metadata.OpenCachePathEligibility(x.store)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(x.store, x.fuseRoot, handlerOpts...)
	x.jfs = &juiceFS{handler: h}
	x.session, err = cache.NewSession(cache.SessionConfig{Store: x.store, LogicalURL: x.raw, Options: opts, StateDir: x.state, VerifyReader: func(*cache.Reader) error { return nil }, OnReader: h.SetCacheReader, OnQualified: x.rc.SetBackendQualified, OnStatus: h.SetCacheBackendStatus})
	if err != nil {
		t.Fatal(err)
	}
	h.SetBoundCacheSession(x.session, x.rc, x.paths)
	h.SetCacheReader(x.session.Reader())
	t.Cleanup(func() { h.StopHandler(); x.session.Stop() })
	x.session.SetOnline(true)
	if err = x.session.Qualify(ctx); err != nil {
		t.Fatal(err)
	}
	return x
}

func openBoundCacheFile(t *testing.T, x *boundCacheFixture) *cachedFile {
	t.Helper()
	f, err := x.jfs.OpenFile("media/clip.mov", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	cf, ok := f.(*cachedFile)
	if !ok {
		t.Fatalf("unexpected file %T", f)
	}
	t.Cleanup(func() { _ = cf.Close() })
	cf.memBuf = nil
	cf.readahead = nil
	return cf
}

func replaceBoundCacheEntry(t *testing.T, x *boundCacheFixture, name string) {
	t.Helper()
	e := x.store.LookupByPath(name)
	if e == nil {
		t.Fatal("missing replacement source")
	}
	if err := x.store.Delete(name); err != nil {
		t.Fatal(err)
	}
	fresh := metadata.MakeEntry(e.Path, e.IsDir, e.Size, e.Mtime, e.Inode)
	fresh.Mode, fresh.LocalOnly, fresh.MtimeNsecKnown = e.Mode, e.LocalOnly, e.MtimeNsecKnown
	if err := x.store.Insert(fresh); err != nil {
		t.Fatal(err)
	}
}
