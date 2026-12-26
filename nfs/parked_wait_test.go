package nfs

import (
	"bytes"
	"runtime"
	"testing"
	"time"
)

// waitForParked waits until one goroutine is in state (a prefix such as
// "select" or "sleep") with frame on its stack. For a wait that the product
// has no hook for: a short sleep in its place loses to a busy machine.
func waitForParked(t *testing.T, state, frame string) {
	t.Helper()
	buf := make([]byte, 4<<20)
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		n := runtime.Stack(buf, true)
		for n == len(buf) { // cut off: earlier tests of this package left many goroutines
			buf = make([]byte, 2*len(buf))
			n = runtime.Stack(buf, true)
		}
		for _, g := range bytes.Split(buf[:n], []byte("\n\n")) {
			header, stack, _ := bytes.Cut(g, []byte("\n"))
			if bytes.Contains(header, []byte("["+state)) && bytes.Contains(stack, []byte(frame)) {
				return
			}
		}
	}
	t.Fatalf("no goroutine came to wait in %s [%s]", frame, state)
}

// waitFUSEDataGateIdle waits until no data slot is held, before a test that
// compares the shared counts with absolute values.
func waitFUSEDataGateIdle(t *testing.T) {
	t.Helper()
	waitUntil(t, "the data slots of earlier tests", func() bool {
		return fuseDataInFlight.Load() == 0 && fuseBackgroundInFlight.Load() == 0
	})
}
