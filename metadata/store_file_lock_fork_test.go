//go:build darwin || linux

package metadata

import (
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

// A child process has the open files of its parent until it runs its own program. When one
// starts at the moment of the close, the lock must not live on in it: the next start of
// the volume in the same app would hear "already open".
func TestLockOfAClosedStoreIsFreeWhileChildrenStart(t *testing.T) {
	name, err := exec.LookPath("true")
	if err != nil {
		t.Skip(err)
	}
	stop, wg := make(chan struct{}), sync.WaitGroup{}
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					_ = exec.Command(name).Run()
				}
			}
		})
	}
	defer wg.Wait()
	defer close(stop)
	db := filepath.Join(t.TempDir(), "meta.db")
	for n := range 5000 {
		lock, _, err := acquireStoreFileLock(db)
		if err != nil {
			t.Fatalf("round %d: %v", n, err)
		}
		if err := lock.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
