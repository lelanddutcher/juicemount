package nfs

import (
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5"
)

// mixedFS has one file. Its first READs ask the server; the later ones do not,
// and wait in the read itself: the READs of a slow server.
type mixedFS struct {
	askingFS
	asking      atomic.Bool
	asks, reads atomic.Int64
	answer      chan struct{} // closed: the server has answered every question
	release     chan struct{}
}

type mixedFile struct {
	billy.File
	fs *mixedFS
}

func (f *mixedFS) Open(name string) (billy.File, error) {
	fh, err := f.Filesystem.Open(name)
	return &mixedFile{fh, f}, err
}

func (f *mixedFile) ServerQuestion(uint64, uint32) func() error {
	if !f.fs.asking.Load() {
		return nil
	}
	return func() error {
		n := f.fs.asks.Add(1)
		<-f.fs.answer
		if n%2 == 0 {
			return syscall.EAGAIN
		}
		return nil
	}
}

func (f *mixedFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.reads.Add(1)
	<-f.fs.release
	return f.File.ReadAt(p, off)
}

// READs have asked the server. Meanwhile READs of a slow server took every
// place. A READ whose answer is "try later" says so at once, and one that needs
// its place again waits no longer for it than a READ that is new.
func TestAReadThatHasAskedWaitsNoLongerThanANewOne(t *testing.T) {
	const askers = 300
	fs := &mixedFS{answer: make(chan struct{}), release: make(chan struct{})}
	s := newReadStorm(t, &fs.askingFS)
	s.server.Handler = &mockHandler{fs: fs}
	until := func(what string, done func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); !done(); time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	fs.asking.Store(true)
	s.reads(t, askers)
	until("the READs do not ask", func() bool { return fs.asks.Load() == askers })
	fs.asking.Store(false)
	s.reads(t, DataReadRPCSemaphoreSize)
	until("the slow READs do not run", func() bool { return fs.reads.Load() == DataReadRPCSemaphoreSize })
	close(fs.answer)
	began := time.Now()
	for i := range askers {
		_, status := s.answer(t)
		took := time.Since(began)
		switch {
		case status != NFSStatusJukebox:
			t.Fatalf("answer %d: %v", i, status)
		case i < askers/2 && took > readPlaceWait/2:
			t.Fatalf("a READ that had its \"try later\" from the server said so after %s", took)
		case took > 2*readPlaceWait:
			t.Fatalf("a READ waited %s for its place", took)
		}
	}
	close(fs.release)
	for range DataReadRPCSemaphoreSize {
		if _, status := s.answer(t); status != NFSStatusOk {
			t.Fatal(status)
		}
	}
	s.leftNothing(t)
}
