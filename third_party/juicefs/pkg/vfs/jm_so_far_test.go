package vfs

// JuiceMount: a flush of what is written so far (patch 0055, jm_so_far.go).

import (
	"bytes"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
)

// heldUploads lets the upload of a slice end when the test says so.
type heldUploads struct {
	chunk.ChunkStore
	mu    *sync.Mutex
	gates *[]chan error // one for each slice, in the order in which they were made
}

func (s heldUploads) NewWriter(id uint64) chunk.Writer {
	s.mu.Lock()
	defer s.mu.Unlock()
	gate := make(chan error, 1)
	*s.gates = append(*s.gates, gate)
	return heldSlice{s.ChunkStore.NewWriter(id), gate}
}

type heldSlice struct {
	chunk.Writer
	gate chan error
}

func (s heldSlice) Finish(n int) error {
	if err := <-s.gate; err != nil {
		return err
	}
	return s.Writer.Finish(n)
}

type soFarFile struct {
	t     *testing.T
	v     *VFS
	ctx   Context
	ino   Ino
	fh    uint64
	mu    sync.Mutex
	gates []chan error
}

func soFar(t *testing.T) *soFarFile {
	t.Helper()
	f := &soFarFile{t: t, v: pinVFS(t), ctx: NewLogContext(meta.NewContext(10, 1, []uint32{2, 3}))}
	w := f.v.writer.(*dataWriter)
	w.maxRetries = 0
	w.store = heldUploads{w.store, &f.mu, &f.gates}
	fe, fh, e := f.v.Create(f.ctx, 1, "f", 0644, 0, syscall.O_RDWR)
	if e != 0 {
		t.Fatal(e)
	}
	f.ino, f.fh = fe.Inode, fh
	return f
}

// let ends the upload of the slice of the nth write, with err.
func (f *soFarFile) let(n int, err error) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if n >= len(f.gates) {
		f.t.Fatalf("there are %d slices, and the test names number %d", len(f.gates), n)
	}
	f.gates[n] <- err
}

// write is a write that must not wait.
func (f *soFarFile) write(b byte, off uint64) {
	f.t.Helper()
	done := make(chan syscall.Errno, 1)
	go func() { done <- f.v.Write(f.ctx, f.ino, bytes.Repeat([]byte{b}, 4096), off, f.fh) }()
	select {
	case e := <-done:
		if e != 0 {
			f.t.Fatal(e)
		}
	case <-time.After(10 * time.Second):
		f.t.Fatalf("the write of %q at %d waits for the flush of earlier bytes", b, off)
	}
}

// flush starts a flush of what the file has: the mark, and the wait for it.
func (f *soFarFile) flush() chan syscall.Errno {
	f.t.Helper()
	ended := make(chan syscall.Errno, 1)
	mark, e := f.v.JMMarkSoFar(f.ctx, f.ino, f.fh)
	if e != 0 {
		f.t.Fatal(e)
	}
	w := f.v.findHandle(f.ino, f.fh).writer.(*fileWriter)
	w.Lock()
	before := w.jmWaits
	w.Unlock()
	go func() { ended <- f.v.JMKeptSoFar(f.ctx, f.ino, f.fh, mark) }()
	// The wait has begun when flush returns: a write after it is a write during it.
	for n := 0; n < 5000 && len(ended) == 0; n++ {
		w.Lock()
		in := w.jmWaits > before
		w.Unlock()
		if in {
			break
		}
		time.Sleep(time.Millisecond)
	}
	return ended
}

// committed is how many pieces the first chunk has in the engine. A slice that lies
// under a later one is no piece.
func (f *soFarFile) committed() int {
	f.t.Helper()
	var slices []meta.Slice
	if e := f.v.Meta.Read(f.ctx, f.ino, 0, &slices); e != 0 {
		f.t.Fatal(e)
	}
	n := 0
	for _, s := range slices {
		if s.Id != 0 {
			n++
		}
	}
	return n
}

func (f *soFarFile) ends(ended chan syscall.Errno, want syscall.Errno) {
	f.t.Helper()
	select {
	case e := <-ended:
		if e != want {
			f.t.Fatalf("the flush ended with %v, want %v", e, want)
		}
	case <-time.After(20 * time.Second):
		f.t.Fatal("the flush did not end")
	}
}

func (f *soFarFile) waits(ended chan syscall.Errno) {
	f.t.Helper()
	select {
	case e := <-ended:
		f.t.Fatalf("the flush ended with %v before the engine had its bytes", e)
	case <-time.After(300 * time.Millisecond):
	}
}

// A flush of what is written so far holds no later write, returns when the engine has
// those bytes and not before, and says nothing about the later ones. Bytes that were
// written later over the same place win.
func TestJMFlushSoFarHoldsNoWrite(t *testing.T) {
	f := soFar(t)
	f.write('a', 0)
	first := f.flush()
	f.write('b', 0)    // over it
	f.write('c', 8192) // beside it
	f.waits(first)
	if n := f.committed(); n != 0 {
		t.Fatalf("the file has %d pieces before an upload ended", n)
	}
	f.let(1, nil) // a later one is uploaded first: it is committed after the first one
	f.waits(first)
	f.let(0, nil)
	f.ends(first, 0)
	second := f.flush()
	f.write('d', 4096)
	f.waits(second)
	f.let(2, nil)
	f.ends(second, 0)
	if n := f.committed(); n != 2 { // the first one is under the second
		t.Fatalf("the file has %d pieces after the second flush, want 2: the last write is not part of it", n)
	}
	last := f.flush()
	f.let(3, nil)
	f.ends(last, 0)
	if n := f.committed(); n != 3 {
		t.Fatalf("the file has %d pieces after the last flush, want 3", n)
	}
	got := make([]byte, 3*4096)
	n, e := f.v.Read(f.ctx, f.ino, got, 0, f.fh)
	want := append(append(bytes.Repeat([]byte{'b'}, 4096), bytes.Repeat([]byte{'d'}, 4096)...), bytes.Repeat([]byte{'c'}, 4096)...)
	if e != 0 || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes (%v): the file is not what the writes made", n, e)
	}
}

// The wait for the upload ends when the blocks are in the object store, and holds no
// write either.
func TestJMFlushSoFarSent(t *testing.T) {
	f := soFar(t)
	f.write('a', 0)
	mark, e := f.v.JMMarkSoFar(f.ctx, f.ino, f.fh)
	if e != 0 {
		t.Fatal(e)
	}
	sent := make(chan syscall.Errno, 1)
	go func() { sent <- f.v.JMSentSoFar(f.ctx, f.ino, f.fh, mark) }()
	f.write('b', 4096)
	f.waits(sent)
	f.let(0, nil)
	f.ends(sent, 0)
	// The later write is no part of it: its upload has not begun.
	again := make(chan syscall.Errno, 1)
	go func() { again <- f.v.JMSentSoFar(f.ctx, f.ino, f.fh, mark) }()
	f.ends(again, 0)
	last := f.flush()
	f.let(1, nil)
	f.ends(last, 0)
}

// While a call waits for a mark, a slice that is written after it is not uploaded for
// being idle: its writer says when (the next mark). Without a call that waits it is,
// after a second, as upstream does it.
func TestJMFlushSoFarLeavesTheNextSliceClosedToItsWriter(t *testing.T) {
	f := soFar(t)
	frozen := func(n int) bool {
		w := f.v.writer.(*dataWriter).find(f.ino)
		w.Lock()
		defer w.Unlock()
		for _, c := range w.chunks {
			for _, s := range c.slices {
				if s.jmSeq == uint64(n) {
					return s.freezed
				}
			}
		}
		t.Fatalf("slice %d is gone", n)
		return false
	}
	f.write('a', 0)
	first := f.flush()
	f.write('b', 1<<20)
	time.Sleep(2500 * time.Millisecond)
	if frozen(2) {
		t.Fatal("the slice after the mark was closed for being idle, while the upload before it runs")
	}
	f.let(0, nil)
	f.ends(first, 0)
	for end := time.Now().Add(10 * time.Second); !frozen(2); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("an idle slice is not closed when no call waits for a mark")
		}
	}
	f.let(1, nil)
	f.ends(f.flush(), 0)
}

// Two flushes wait at once, each for its own bytes.
func TestJMFlushSoFarTwoAtOnce(t *testing.T) {
	f := soFar(t)
	f.write('a', 0)
	first := f.flush()
	f.write('b', 1<<20)
	second := f.flush()
	f.waits(first)
	f.let(0, nil)
	f.ends(first, 0)
	f.waits(second)
	f.let(1, nil)
	f.ends(second, 0)
}

// An upload that fails is the answer of the flush that waits for it, and of each one
// after it: the writer keeps its first error.
func TestJMFlushSoFarTellsTheError(t *testing.T) {
	f := soFar(t)
	f.write('a', 0)
	first := f.flush()
	f.let(0, errors.New("no server"))
	f.ends(first, syscall.EIO)
	f.ends(f.flush(), syscall.EIO)
}
