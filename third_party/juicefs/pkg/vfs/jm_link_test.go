/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package vfs

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/jmlink"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
)

// jmLinkSay is the app: it says that the server is gone, or back (patch 0051).
func jmLinkSay(t *testing.T) func(gone bool) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "server-gone")
	jmlink.Prepare(file)
	t.Cleanup(jmlink.Start())
	return func(gone bool) {
		if !gone {
			_ = os.Remove(file)
		} else if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Error(err)
		}
	}
}

type jmLinkFile struct {
	v    *VFS
	blob *tagStorage
	ctx  Context
	ino  Ino
	fh   uint64
}

// jmLinkWriter is an open file; the server takes no block with the letter b.
func jmLinkWriter(t *testing.T) *jmLinkFile {
	t.Helper()
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	f := &jmLinkFile{blob: &tagStorage{ObjectStorage: mem, gateTag: 'b', gate: make(chan struct{}), inFlight: map[byte]int{}, puts: map[byte]int{}}}
	f.v = laneVFS(t, f.blob)
	f.ctx = NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	fe, fh, st := f.v.Create(f.ctx, 1, "f", 0644, 0, syscall.O_RDWR)
	if st != 0 {
		t.Fatal(st)
	}
	f.ino, f.fh = fe.Inode, fh
	return f
}

func (f *jmLinkFile) flush() chan syscall.Errno {
	ended := make(chan syscall.Errno, 1)
	go func() { ended <- f.v.Flush(f.ctx, f.ino, f.fh, 0) }()
	return ended
}

func (f *jmLinkFile) length(t *testing.T) uint64 {
	t.Helper()
	var attr Attr
	if st := f.v.Meta.GetAttr(f.ctx, f.ino, &attr); st != 0 {
		t.Fatal(st)
	}
	return attr.Length
}

// A program waits in fsync or close for blocks that no server takes. It gets an error,
// and bytes that were not in the file by then never come into it.
func TestJMLinkFlushEndsAndNothingComesLater(t *testing.T) {
	f, say := jmLinkWriter(t), jmLinkSay(t)
	jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('b', 5<<20), 0)
	ended := f.flush()
	select {
	case st := <-ended:
		t.Fatalf("the flush ended before the server was gone: %v", st)
	case <-time.After(500 * time.Millisecond):
	}
	say(true)
	select {
	case st := <-ended:
		if st != syscall.EIO {
			t.Fatalf("the flush ended with %v", st)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("the flush still waits")
	}
	say(false)
	close(f.blob.gate) // the blocks arrive after all
	time.Sleep(500 * time.Millisecond)
	if n := f.length(t); n != 0 {
		t.Errorf("the program had an error, and %d bytes came into the file later", n)
	}
	f.v.Release(f.ctx, f.ino, f.fh)
	w := f.v.writer.(*dataWriter) // a release goes on in the background, and until then an open gets the writer that failed
	for end := time.Now().Add(10 * time.Second); w.find(f.ino) != nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the writer that failed stays")
		}
	}
	fe, fh, st := f.v.Open(f.ctx, f.ino, syscall.O_RDWR)
	if st != 0 {
		t.Fatal(st)
	}
	jmMustWrite(t, f.v, f.ctx, fe.Inode, fh, fill('a', 100), 0)
	jmMustFlush(t, f.v, f.ctx, fe.Inode, fh)
	f.v.Release(f.ctx, fe.Inode, fh)
	if n := f.length(t); n != 100 {
		t.Errorf("the next save has %d bytes", n)
	}
}

// An upload of a big file goes on where it was when the link is back.
func TestJMLinkBigUploadWaits(t *testing.T) {
	f, say := jmLinkWriter(t), jmLinkSay(t)
	const part = 16 << 20
	a := fill('a', part)
	for off := uint64(0); off < jmWorthKeeping; off += part {
		jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, a, off)
	}
	jmMustFlush(t, f.v, f.ctx, f.ino, f.fh)
	jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('b', 5<<20), jmWorthKeeping)
	ended := f.flush()
	time.Sleep(100 * time.Millisecond)
	say(true)
	select {
	case st := <-ended:
		t.Fatalf("the upload ended: %v", st)
	case <-time.After(1500 * time.Millisecond):
	}
	if !jmlink.Down() {
		t.Fatal("nobody said that the server is gone")
	}
	say(false)
	close(f.blob.gate)
	select {
	case st := <-ended:
		if st != 0 {
			t.Fatal(st)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the upload never came back")
	}
	if n := f.length(t); n != jmWorthKeeping+5<<20 {
		t.Errorf("the file has %d bytes", n)
	}
	f.v.Release(f.ctx, f.ino, f.fh)
}

// gatedStore answers a download when the gate is open.
type gatedStore struct {
	object.ObjectStorage
	gate chan struct{}
}

func (s *gatedStore) Get(key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	<-s.gate
	return s.ObjectStorage.Get(key, off, limit, getters...)
}

// A program that reads a block that is not on this Mac gets its error, and the same
// open file reads it when the link is back.
func TestJMLinkReadEnds(t *testing.T) {
	data := bytes.Repeat([]byte("jm"), 300_000)
	v, flaky, ino := recoverVFS(t, data)
	gate := make(chan struct{})
	flaky.ObjectStorage = &gatedStore{ObjectStorage: flaky.ObjectStorage, gate: gate}
	say := jmLinkSay(t)
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	_, fh, st := v.Open(ctx, ino, syscall.O_RDONLY)
	if st != 0 {
		t.Fatal(st)
	}
	defer v.Release(ctx, ino, fh)
	open := sync.OnceFunc(func() { close(gate) })
	defer open()
	buf := make([]byte, len(data))
	ended := make(chan syscall.Errno, 1)
	go func() { _, st := v.Read(ctx, ino, buf, 0, fh); ended <- st }()
	select {
	case st := <-ended:
		t.Fatalf("the read ended before the server was gone: %v", st)
	case <-time.After(1500 * time.Millisecond):
	}
	say(true)
	select {
	case st := <-ended:
		if st != syscall.EIO {
			t.Fatalf("the read ended with %v", st)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("the read still waits")
	}
	say(false)
	open()
	waitUntil(t, "the bytes", 10*time.Second, func() bool {
		n, st := v.Read(ctx, ino, buf, 0, fh)
		return st == 0 && bytes.Equal(buf[:n], data)
	})
}

// slowDisk is the cache of this Mac on a disk that is busy or asleep.
type slowDisk struct {
	chunk.ChunkStore
	wait time.Duration
}

type slowDiskReader struct {
	chunk.Reader
	wait time.Duration
}

func (s *slowDisk) NewReader(id uint64, length int) chunk.Reader {
	return &slowDiskReader{s.ChunkStore.NewReader(id, length), s.wait}
}

func (r *slowDiskReader) ReadAt(ctx context.Context, p *chunk.Page, off int) (int, error) {
	time.Sleep(r.wait)
	return r.Reader.ReadAt(context.Background(), p, off) // the test's volume has no cache
}

// A block that is on this Mac is read however slow its disk is. The app has limits of its
// own, and gives a pinned file longer than another one.
func TestJMLinkSlowDisk(t *testing.T) {
	data := bytes.Repeat([]byte("jm"), 300_000)
	v, _, ino := recoverVFS(t, data)
	r := v.reader.(*dataReader)
	r.store = &slowDisk{r.store, 2500 * time.Millisecond}
	say := jmLinkSay(t)
	ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2}))
	_, fh, st := v.Open(ctx, ino, syscall.O_RDONLY)
	if st != 0 {
		t.Fatal(st)
	}
	defer v.Release(ctx, ino, fh)
	time.AfterFunc(300*time.Millisecond, func() { say(true) })
	buf := make([]byte, 64<<10)
	if n, st := v.Read(ctx, ino, buf, 0, fh); st != 0 || !bytes.Equal(buf[:n], data[:len(buf)]) {
		t.Errorf("a block on a slow disk: %d bytes, %v", n, st)
	}
}

// jmLinkEnded is a file with 100 bytes on the server and a write at off whose fsync ended
// because the server was gone. The link is back.
func jmLinkEnded(t *testing.T, off uint64) (f *jmLinkFile) {
	t.Helper()
	f, say := jmLinkWriter(t), jmLinkSay(t)
	jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('a', 100), 0)
	jmMustFlush(t, f.v, f.ctx, f.ino, f.fh)
	jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('b', 5<<20), off)
	ended := f.flush()
	time.Sleep(300 * time.Millisecond)
	say(true)
	if st := <-ended; st != syscall.EIO {
		t.Fatalf("the fsync: %v", st)
	}
	say(false)
	close(f.blob.gate)
	w := f.v.writer.(*dataWriter).find(f.ino)
	waitUntil(t, "the end of the writer that failed", 10*time.Second, w.jmReplaced)
	return f
}

// The file can be written again when the link is back, also while a descriptor from before
// stays open. That one has lost bytes, and goes on saying so.
func TestJMLinkWriterAfterwards(t *testing.T) {
	f := jmLinkEnded(t, 0)
	fe, fh, st := f.v.Open(f.ctx, f.ino, syscall.O_RDWR)
	if st != 0 {
		t.Fatal(st)
	}
	jmMustWrite(t, f.v, f.ctx, fe.Inode, fh, fill('d', 300), 0)
	jmMustFlush(t, f.v, f.ctx, fe.Inode, fh)
	if n := f.length(t); n != 300 {
		t.Errorf("the file has %d bytes", n)
	}
	if st := f.v.Flush(f.ctx, f.ino, f.fh, 0); st != syscall.EIO {
		t.Errorf("an fsync of the descriptor that has lost bytes: %v", st)
	}
	_ = f.v.Write(f.ctx, f.ino, fill('c', 400), 0, f.fh)
	if st := f.v.Flush(f.ctx, f.ino, f.fh, 0); st != syscall.EIO {
		t.Errorf("an fsync of it after one more write: %v", st)
	}
	f.v.Release(f.ctx, f.ino, f.fh)
	time.Sleep(300 * time.Millisecond) // the old writer is freed in the background
	jmMustWrite(t, f.v, f.ctx, fe.Inode, fh, fill('e', 500), 0)
	if n := f.v.writer.GetLength(f.ino); n != 500 {
		t.Errorf("after the old descriptor is closed the file has %d bytes for this Mac", n)
	}
	jmMustFlush(t, f.v, f.ctx, fe.Inode, fh)
	if n := f.length(t); n != 500 {
		t.Errorf("the file has %d bytes at the end", n)
	}
	f.v.Release(f.ctx, fe.Inode, fh)
}

// Bytes that were added and never came do not count for the length, and nobody reads
// zeros in their place.
func TestJMLinkLengthAfterwards(t *testing.T) {
	f := jmLinkEnded(t, 100)
	defer f.v.Release(f.ctx, f.ino, f.fh)
	fe, st := f.v.GetAttr(f.ctx, f.ino, 0)
	if st != 0 {
		t.Fatal(st)
	}
	f.v.UpdateLength(f.ino, fe.Attr) // as the mount answers a look
	if fe.Attr.Length != 100 {
		t.Errorf("the file has 100 bytes, and this Mac shows %d", fe.Attr.Length)
	}
	buf := make([]byte, 4096)
	if n, st := f.v.Read(f.ctx, f.ino, buf, 1<<20, f.fh); n != 0 || st != 0 {
		t.Errorf("a read behind the end: %d bytes, %v", n, st)
	}
}
