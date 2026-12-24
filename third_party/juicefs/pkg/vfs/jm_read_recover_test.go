package vfs

// JuiceMount patch 0030: a read error on an open file is retried after
// jmReadErrRetryAfter instead of being kept until the file is closed.

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
)

// flakyStore fails every Get while down is set (the network is gone).
type flakyStore struct {
	object.ObjectStorage
	down atomic.Bool
	gets atomic.Int64
}

func (s *flakyStore) Get(key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	s.gets.Add(1)
	if s.down.Load() {
		return nil, errors.New("dial tcp: connect: network is unreachable")
	}
	return s.ObjectStorage.Get(key, off, limit, getters...)
}

// recoverCacheDir is t.TempDir for a cache that still writes a block it has just
// read when the test ends: then a file can appear while the folder is removed.
func recoverCacheDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "jm-read-recover-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for range 50 {
			if err = os.RemoveAll(dir); err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Errorf("remove the cache folder: %v", err)
	})
	return dir
}

// recoverVFS writes data to /f through one VFS, then returns a second VFS on
// the same metadata whose store reads through flaky with an empty cache, and
// the file's inode.
func recoverVFS(t *testing.T, data []byte) (*VFS, *flakyStore, Ino) {
	t.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/jfs"
	metaConf.Retries = 2 // the read gives up after about 0.3 s
	m := meta.NewClient("memkv://", metaConf)
	format := &meta.Format{Name: "recover", UUID: uuid.New().String(), Storage: "mem", BlockSize: 1024, Compression: "none"}
	if err := m.Init(format, true); err != nil {
		t.Fatal(err)
	}
	blob, _ := object.CreateStorage("mem", "", "", "", "")
	flaky := &flakyStore{ObjectStorage: blob}
	newVFS := func() *VFS {
		dir := recoverCacheDir(t)
		conf := &Config{
			Meta: metaConf, Format: *format, Version: "Juicefs", FuseOpts: &FuseOptions{},
			Chunk: &chunk.Config{BlockSize: 1 << 20, Compress: "none", MaxUpload: 2, BufferSize: 64 << 20,
				CacheSize: 64 << 20, CacheDir: dir, FreeSpace: 0.0001, CacheMode: 0600, AutoCreate: true,
				PutTimeout: time.Minute, GetTimeout: time.Minute, MaxRetries: 1},
		}
		registry := prometheus.NewRegistry()
		store := chunk.NewCachedStore(flaky, *conf.Chunk, registry)
		return NewVFS(conf, m, store, prometheus.WrapRegistererWithPrefix("juicefs_", registry), registry)
	}
	w := newVFS()
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	fe, fh, st := w.Create(ctx, 1, "f", 0644, 0, uint32(os.O_RDWR))
	if st != 0 {
		t.Fatalf("create: %s", st)
	}
	if st := w.Write(ctx, fe.Inode, data, 0, fh); st != 0 {
		t.Fatalf("write: %s", st)
	}
	if st := w.Flush(ctx, fe.Inode, fh, 0); st != 0 {
		t.Fatalf("flush: %s", st)
	}
	w.Release(ctx, fe.Inode, fh)
	return newVFS(), flaky, fe.Inode
}

func recoverRead(v *VFS, ino Ino, fh uint64, n int) ([]byte, syscall.Errno) {
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	buf := make([]byte, n)
	got, st := v.Read(ctx, ino, buf, 0, fh)
	return buf[:got], st
}

// The network goes away while the file is open: the read fails with EIO. A
// read right after still gets the stored EIO without asking the store. Once
// the network is back and jmReadErrRetryAfter has passed, the same handle
// reads the data.
func TestReadErrorRetriedAfterNetworkReturns(t *testing.T) {
	old := jmReadErrRetryAfter
	jmReadErrRetryAfter = 300 * time.Millisecond
	t.Cleanup(func() { jmReadErrRetryAfter = old })
	data := bytes.Repeat([]byte("juicemount"), 1<<16)
	v, flaky, ino := recoverVFS(t, data)
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	_, fh, st := v.Open(ctx, ino, uint32(os.O_RDONLY))
	if st != 0 {
		t.Fatalf("open: %s", st)
	}
	defer v.Release(ctx, ino, fh)

	flaky.down.Store(true)
	if _, st := recoverRead(v, ino, fh, 4096); st != syscall.EIO {
		t.Fatalf("read while down: %s, want EIO", st)
	}
	gets := flaky.gets.Load()
	if _, st := recoverRead(v, ino, fh, 4096); st != syscall.EIO {
		t.Fatalf("read right after the error: %s, want the stored EIO", st)
	}
	if n := flaky.gets.Load() - gets; n != 0 {
		t.Fatalf("a read inside jmReadErrRetryAfter asked the store %d times", n)
	}

	flaky.down.Store(false)
	time.Sleep(jmReadErrRetryAfter + 50*time.Millisecond)
	got, st := recoverRead(v, ino, fh, 4096)
	if st != 0 || !bytes.Equal(got, data[:4096]) {
		t.Fatalf("read after the network returned: %d bytes, %s; want the data", len(got), st)
	}
}

// A block that is really gone still fails: the retry asks the store again and
// returns EIO again, and keeps doing so.
func TestReadErrorOfMissingBlockStaysEIO(t *testing.T) {
	old := jmReadErrRetryAfter
	jmReadErrRetryAfter = 200 * time.Millisecond
	t.Cleanup(func() { jmReadErrRetryAfter = old })
	data := bytes.Repeat([]byte("juicemount"), 1<<16)
	v, flaky, ino := recoverVFS(t, data)
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	_, fh, st := v.Open(ctx, ino, uint32(os.O_RDONLY))
	if st != 0 {
		t.Fatalf("open: %s", st)
	}
	defer v.Release(ctx, ino, fh)
	keys, err := object.ListAll(flaky.ObjectStorage, "", "", true)
	if err != nil {
		t.Fatal(err)
	}
	removed := 0
	for o := range keys {
		if o != nil && !o.IsDir() && bytes.Contains([]byte(o.Key()), []byte("chunks/")) {
			if err := flaky.ObjectStorage.Delete(o.Key()); err != nil {
				t.Fatal(err)
			}
			removed++
		}
	}
	if removed == 0 {
		t.Fatal("no block object to remove")
	}
	for i := 0; i < 3; i++ {
		gets := flaky.gets.Load()
		if _, st := recoverRead(v, ino, fh, 4096); st != syscall.EIO {
			t.Fatalf("read %d of a missing block: %s, want EIO", i, st)
		}
		if i > 0 && flaky.gets.Load() == gets {
			t.Fatalf("read %d after jmReadErrRetryAfter did not ask the store again", i)
		}
		time.Sleep(jmReadErrRetryAfter + 50*time.Millisecond)
	}
}

// ENOENT (the file was deleted) is kept as upstream keeps it.
func TestReadErrorENOENTStays(t *testing.T) {
	old := jmReadErrRetryAfter
	jmReadErrRetryAfter = 0
	t.Cleanup(func() { jmReadErrRetryAfter = old })
	f := &fileReader{err: syscall.ENOENT, errAt: time.Now().Add(-time.Hour), tried: 5}
	f.jmRetryAfterError()
	if f.err != syscall.ENOENT || f.tried != 5 {
		t.Fatalf("ENOENT cleared: err %s, tried %d", f.err, f.tried)
	}
	f = &fileReader{err: syscall.EIO, errAt: time.Now().Add(-time.Hour), tried: 5, closing: true}
	f.jmRetryAfterError()
	if f.err != syscall.EIO {
		t.Fatal("a closing reader's error was cleared")
	}
}

// The wait check in waitForIO once failed a read whose slice had finished:
// the slice turned READY, then a cleanup dropped it while this reader still
// held it (drop marks it INVALID), before the reader woke. The reader got
// EIO for bytes it had (lab: 6-41 EIO reads in 30 s of one sequential read).
// It must copy them.
func TestJMWaitedSliceDroppedAfterReadyIsNotEIO(t *testing.T) {
	const n = 4096
	f := &fileReader{length: n, r: &dataReader{blockSize: 1 << 20}}
	s := &sliceReader{file: f, state: BUSY, refs: 1, block: &frange{0, n}, page: chunk.NewOffPage(n)}
	s.cond = utils.NewCond(&f.Mutex)
	f.slices = s
	f.last = &s.next
	s.prev = &f.slices
	buf := make([]byte, n)
	type result struct {
		n   int
		eno syscall.Errno
	}
	done := make(chan result, 1)
	f.Lock()
	go func() {
		f.Lock()
		got, eno := f.waitForIO(meta.Background(), []*req{{frange{0, n}, s}}, buf)
		f.Unlock()
		done <- result{got, eno}
	}()
	f.Unlock()
	time.Sleep(50 * time.Millisecond) // the reader is waiting on s
	f.Lock()
	copy(s.page.Data, bytes.Repeat([]byte{9}, n))
	s.state, s.currentPos = READY, n
	s.cond.Broadcast()
	s.drop() // a cleanup before the reader wakes: READY and in use -> INVALID
	if s.state != INVALID {
		t.Fatalf("drop left state %s, want INVALID (the race)", s.state)
	}
	f.Unlock()
	select {
	case r := <-done:
		if r.eno != 0 || r.n != n || buf[0] != 9 || buf[n-1] != 9 {
			t.Fatalf("read %d bytes, errno %v, want %d bytes of the finished slice", r.n, r.eno, n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reader did not return")
	}
}
