/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package vfs

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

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
	case <-time.After(jmReadLocal + 500*time.Millisecond):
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
