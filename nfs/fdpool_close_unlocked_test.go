package nfs

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// blockingCloser scripts a FUSE close that hangs (a remounted or stalled
// daemon) until released. It counts closes in flight.
type blockingCloser struct {
	release  chan struct{}
	inFlight chan *os.File
	once     sync.Once
}

func newBlockingCloser(t *testing.T, p *FDPool) *blockingCloser {
	bc := &blockingCloser{release: make(chan struct{}), inFlight: make(chan *os.File, 64)}
	p.closeFD = func(fd *os.File) {
		bc.inFlight <- fd
		<-bc.release
		_ = fd.Close()
	}
	t.Cleanup(bc.unblock)
	return bc
}

func (bc *blockingCloser) unblock() { bc.once.Do(func() { close(bc.release) }) }

func (bc *blockingCloser) waitClose(t *testing.T) {
	t.Helper()
	select {
	case <-bc.inFlight:
	case <-time.After(5 * time.Second):
		t.Fatal("no close reached the closer")
	}
}

func fdPoolTestFiles(t *testing.T, names ...string) []string {
	t.Helper()
	dir := t.TempDir()
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = filepath.Join(dir, n)
		if err := os.WriteFile(out[i], []byte(n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// otherPathsProceed runs the pool's per-READ operations on paths that have
// nothing to do with the stuck close and fails if any of them waits for it.
func otherPathsProceed(t *testing.T, p *FDPool, bc *blockingCloser, hot, fresh string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if fd, err := p.Get(hot); err != nil || fd == nil {
					t.Errorf("Get(hot): %v", err)
					return
				}
				p.Release(hot)
				_ = p.HasOpenRefs(hot)
				_, _ = p.Stats()
				_ = p.RecentlyOpened(hot)
			}()
		}
		wg.Wait()
		if _, err := p.Get(fresh); err != nil {
			t.Errorf("Get(fresh): %v", err)
			return
		}
		p.Release(fresh)
		if _, err := p.GetWrite(fresh+".w", os.O_CREATE|os.O_RDWR, 0o644); err != nil {
			t.Errorf("GetWrite: %v", err)
			return
		}
		p.ReleaseWrite(fresh + ".w")
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		bc.unblock() // let the deferred Stop take p.mu instead of deadlocking
		t.Fatal("pool operations on other files waited for a blocked FUSE close (close ran under p.mu)")
	}
}

// After a remount FlushStale closes every idle fd. A close stuck on the dead
// mount must not hold the pool mutex: READs of every other file go on.
func TestFDPoolFlushStaleClosesOutsideLock(t *testing.T) {
	files := fdPoolTestFiles(t, "idle.mov", "hot.mov", "fresh.mov")
	p := NewFDPool()
	defer p.Stop()
	if _, err := p.Get(files[0]); err != nil {
		t.Fatal(err)
	}
	p.Release(files[0]) // idle: FlushStale closes it
	bc := newBlockingCloser(t, p)

	flushed := make(chan struct{})
	go func() { p.FlushStale(); close(flushed) }()
	bc.waitClose(t)
	otherPathsProceed(t, p, bc, files[1], files[2])
	select {
	case <-flushed:
		t.Fatal("FlushStale returned before its close finished")
	default:
	}
	bc.unblock()
	<-flushed
}

// A Get that displaces a 0-ref stale entry closes it after releasing p.mu, and
// after its own open finished: other files and joiners of the same path do not
// wait for that close.
func TestFDPoolDisplacedStaleClosesOutsideLock(t *testing.T) {
	files := fdPoolTestFiles(t, "clip.mov", "hot.mov", "fresh.mov")
	clip := files[0]
	p := NewFDPool()
	defer p.Stop()
	if _, err := p.Get(clip); err != nil {
		t.Fatal(err)
	}
	if _, marked := p.Invalidate(clip); marked != 1 {
		t.Fatalf("held entry not marked stale (marked=%d)", marked)
	}
	p.Release(clip) // stale, 0 refs, still mapped until the evict tick
	bc := newBlockingCloser(t, p)

	got := make(chan *os.File, 1)
	go func() {
		fd, err := p.Get(clip) // displaces the stale entry → its close blocks
		if err != nil {
			t.Errorf("displacing Get: %v", err)
		}
		got <- fd
	}()
	bc.waitClose(t)
	otherPathsProceed(t, p, bc, files[1], files[2])

	// The displacing Get already pooled its fresh fd: a second Get of the same
	// path is a hit, not a wait behind the stuck close.
	same := make(chan error, 1)
	go func() {
		_, err := p.Get(clip)
		if err == nil {
			p.Release(clip)
		}
		same <- err
	}()
	select {
	case err := <-same:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		bc.unblock()
		t.Fatal("a Get of the same path waited for the displaced fd's close")
	}
	bc.unblock()
	if fd := <-got; fd == nil {
		t.Fatal("displacing Get returned no fd")
	}
	p.Release(clip)
}

// The same for the WRITE slot.
func TestFDPoolDisplacedStaleWriteClosesOutsideLock(t *testing.T) {
	files := fdPoolTestFiles(t, "proj.prproj", "hot.mov", "fresh.mov")
	proj := files[0]
	p := NewFDPool()
	defer p.Stop()
	if _, err := p.GetWrite(proj, os.O_RDWR, 0); err != nil {
		t.Fatal(err)
	}
	p.Invalidate(proj)
	p.ReleaseWrite(proj)
	bc := newBlockingCloser(t, p)

	done := make(chan struct{})
	go func() {
		if _, err := p.GetWrite(proj, os.O_RDWR, 0); err != nil {
			t.Errorf("displacing GetWrite: %v", err)
		}
		close(done)
	}()
	bc.waitClose(t)
	otherPathsProceed(t, p, bc, files[1], files[2])
	bc.unblock()
	<-done
	p.ReleaseWrite(proj)
}
