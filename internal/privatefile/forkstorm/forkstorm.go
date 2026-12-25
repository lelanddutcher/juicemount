// Package forkstorm is a test fixture: child processes start all the time while
// a test takes and releases a lock file. A child holds a copy of every open
// descriptor between fork and exec.
package forkstorm

import (
	"os/exec"
	"sync"
	"testing"
	"time"
)

// Relock takes and releases one lock again and again beside constant child
// starts. cycle must take the lock without waiting and release it.
func Relock(t testing.TB, cycle func() error) {
	t.Helper()
	child, err := exec.LookPath("true")
	if err != nil {
		t.Skip("no harmless child program")
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					_ = exec.Command(child).Run()
				}
			}
		})
	}
	defer wg.Wait()
	defer close(stop)
	held, n := 0, 0
	var last error
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); n++ {
		if err := cycle(); err != nil {
			held, last = held+1, err
		}
	}
	if held != 0 || n == 0 {
		t.Fatalf("%d of %d acquisitions failed right after a release, last: %v", held, n, last)
	}
}
