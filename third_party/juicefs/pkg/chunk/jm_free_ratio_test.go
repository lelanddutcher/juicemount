package chunk

import (
	"sync"
	"testing"
)

// The free part of the disk is raised by checkLockFile while other goroutines work
// with it. Run with -race: a plain field fails here.
func TestJMFreeRatioChangesWhileItIsRead(t *testing.T) {
	conf := defaultConf
	conf.FreeSpace = 0.01
	s := newCacheStore(newCacheManagerMetrics(nil), t.TempDir(), 1<<20, 0, 1, &conf, nil)
	if got := s.freeRatio.Load(); got != 0.01 {
		t.Fatalf("free ratio %v, want the configured 0.01", got)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				s.uploadStaging()
				jmDiskRoom(s)
			}
		})
	}
	s.freeRatio.Store(0.2)
	wg.Wait()
	if got := s.freeRatio.Load(); got != 0.2 {
		t.Fatalf("free ratio %v, want 0.2", got)
	}
}
