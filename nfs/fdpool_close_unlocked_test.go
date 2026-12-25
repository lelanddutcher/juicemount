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
		select {
		case bc.inFlight <- fd:
		case <-bc.release:
		}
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
	t.Cleanup(p.Stop)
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
	t.Cleanup(p.Stop)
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

// The same for the WRITE slot, whose stale descriptor closes with its last holder.
func TestFDPoolDisplacedStaleWriteClosesOutsideLock(t *testing.T) {
	files := fdPoolTestFiles(t, "proj.prproj", "hot.mov", "fresh.mov")
	proj := files[0]
	p := NewFDPool()
	t.Cleanup(p.Stop)
	if _, err := p.GetWrite(proj, os.O_RDWR, 0); err != nil {
		t.Fatal(err)
	}
	p.Invalidate(proj)
	bc := newBlockingCloser(t, p)
	p.ReleaseWrite(proj)
	bc.waitClose(t)
	otherPathsProceed(t, p, bc, files[1], files[2])
	if _, err := p.GetWrite(proj, os.O_RDWR, 0); err != nil { // the same path too
		t.Errorf("GetWrite during the close: %v", err)
	}
	p.ReleaseWrite(proj)
	bc.unblock()
}

// A concurrent joiner waiting on <-lead.done wakes up and receives the pooled
// fd as soon as the leader pools it and calls finishFlightLocked, even while
// the leader is still blocked inside its deferred closeAll on a displaced
// stale fd.
func TestFDPoolJoinerWakesWhileLeaderBlocksClosingDisplacedFD(t *testing.T) {
	files := fdPoolTestFiles(t, "clip.mov")
	clip := files[0]
	p := NewFDPool()
	t.Cleanup(p.Stop)

	if _, err := p.Get(clip); err != nil {
		t.Fatal(err)
	}
	if _, marked := p.Invalidate(clip); marked != 1 {
		t.Fatalf("held entry not marked stale (marked=%d)", marked)
	}
	p.Release(clip) // stale, 0 refs

	openEntered := make(chan struct{})
	openRelease := make(chan struct{})
	p.openRead = func(path string) (*os.File, error) {
		close(openEntered)
		<-openRelease
		return os.Open(path)
	}
	bc := newBlockingCloser(t, p)

	type getRes struct {
		fd  *os.File
		err error
	}
	leaderRes := make(chan getRes, 1)
	go func() {
		fd, err := p.Get(clip)
		leaderRes <- getRes{fd, err}
	}()
	<-openEntered

	// Start a concurrent joiner while the leader is mid-open.
	joinerRes := make(chan getRes, 1)
	go func() {
		fd, err := p.Get(clip)
		joinerRes <- getRes{fd, err}
	}()
	// Wait until the joiner has actually registered on lead.done.
	deadline := time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		lead := p.readFlights[clip]
		joined := lead != nil && lead.joiners == 1
		p.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			close(openRelease)
			bc.unblock()
			t.Fatal("joiner never registered on leader flight")
		}
		time.Sleep(time.Millisecond)
	}

	// Let the leader finish opening; it pools the fresh fd, closes lead.done,
	// and then blocks in deferred closeAll on the displaced stale fd.
	close(openRelease)
	bc.waitClose(t)

	// The joiner must wake up and return the fresh fd while the leader's close
	// is still blocked.
	select {
	case res := <-joinerRes:
		if res.err != nil || res.fd == nil {
			t.Fatalf("joiner Get = %v, %v", res.fd, res.err)
		}
		p.Release(clip)
	case <-time.After(2 * time.Second):
		bc.unblock()
		t.Fatal("joiner waiting on <-lead.done blocked behind leader's displaced fd close")
	}

	select {
	case <-leaderRes:
		t.Fatal("leader returned before its displaced fd close unblocked")
	default:
	}

	bc.unblock()
	res := <-leaderRes
	if res.err != nil || res.fd == nil {
		t.Fatalf("leader Get = %v, %v", res.fd, res.err)
	}
	p.Release(clip)
}

// Stop routes its unlocked closes through closeAll (and therefore closeFD),
// never holding p.mu across them.
func TestFDPoolStopRoutesThroughCloseAllOutsideLock(t *testing.T) {
	files := fdPoolTestFiles(t, "pooled.mov")
	p := NewFDPool()
	t.Cleanup(p.Stop)
	if _, err := p.Get(files[0]); err != nil {
		t.Fatal(err)
	}
	p.Release(files[0])
	bc := newBlockingCloser(t, p)

	stopped := make(chan struct{})
	go func() { p.Stop(); close(stopped) }()
	bc.waitClose(t)

	// p.mu must not be held while Stop is closing descriptors.
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		_, _ = p.Stats()
		if _, err := p.Get(files[0]); err != os.ErrClosed {
			t.Errorf("Get after Stop = %v, want os.ErrClosed", err)
		}
	}()
	select {
	case <-checked:
	case <-time.After(2 * time.Second):
		bc.unblock()
		t.Fatal("pool operations waited for Stop's close (close ran under p.mu)")
	}
	bc.unblock()
	<-stopped
}
