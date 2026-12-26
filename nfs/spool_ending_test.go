package nfs

import (
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// The buffer is full, the server is away, and one WRITE of an open file and one
// new file wait for room. A stop, or an eject, answers both at once, with an error
// that does not say "disk full". What was acknowledged before stays.
func TestAStopAnswersTheWritesThatWaitForRoom(t *testing.T) {
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	for name, by := range map[string]WaitsEndedBy{"stop": WaitsEndedByStop, "eject": WaitsEndedByEject} {
		t.Run(name, func(t *testing.T) {
			s := newTestSpoolStore(t, 64)
			e, err := s.OpenWrite("/big.mov")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.WriteAt(make([]byte, 60), 0); err != nil {
				t.Fatal(err)
			}
			waits := func(write func() error) chan error {
				before, answer := s.stallWaiters.Load(), make(chan error, 1) // StallWaiters counts one that was told to come later, too
				go func() { answer <- write() }()
				for end := time.Now().Add(10 * time.Second); s.stallWaiters.Load() == before; time.Sleep(time.Millisecond) {
					if time.Now().After(end) {
						t.Fatal("the WRITE does not wait")
					}
				}
				return answer
			}
			next := func() error { _, err := e.WriteAt(make([]byte, 10), 60); return err }
			refused := func(answer chan error) {
				t.Helper()
				select {
				case err := <-answer:
					if !errors.Is(err, ErrVolumeEnds) || errors.Is(err, syscall.ENOSPC) {
						t.Fatalf("answer %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the WRITE still waits")
				}
			}
			first := waits(next)
			s.EndWaits(by)
			refused(first)
			if n := s.StallWaiters(); n != 0 {
				t.Fatalf("%d calls wait after the last one was answered", n)
			}
			began := time.Now()
			if err := next(); !errors.Is(err, ErrVolumeEnds) || time.Since(began) > time.Second {
				t.Fatalf("a later WRITE: %v after %v", err, time.Since(began))
			}
			if _, err := e.WriteAt([]byte("ab"), 60); err != nil {
				t.Fatalf("a WRITE that has room: %v", err)
			}
			if used, _ := s.Capacity(); used != 62 {
				t.Fatalf("%d bytes in use", used)
			}
			// The volume stays after all. The other one's word still counts.
			other := WaitsEndedByStop + WaitsEndedByEject - by
			s.EndWaits(other)
			s.AllowWaits(by)
			if err := next(); !errors.Is(err, ErrVolumeEnds) {
				t.Fatalf("%v", err)
			}
			s.AllowWaits(other)
			// One that was told to come later is still out there. An eject waits until it has
			// come and got its answer, so that its program closes the file.
			was := roomPatience
			roomPatience = 0
			err = next()
			roomPatience = was
			if !errors.Is(err, errRoomLater) {
				t.Fatalf("a WRITE without room: %v", err)
			}
			s.EndWaits(by)
			if n := s.StallWaiters(); n != 1 {
				t.Fatalf("%d calls wait, want the one that comes again", n)
			}
			// The answer to another WRITE says nothing about that one.
			if _, err := e.WriteAt(make([]byte, 10), 70); !errors.Is(err, ErrVolumeEnds) || s.StallWaiters() != 1 {
				t.Fatalf("another WRITE: %v, and %d wait, want 1", err, s.StallWaiters())
			}
			if err := next(); !errors.Is(err, ErrVolumeEnds) || s.StallWaiters() != 0 {
				t.Fatalf("it came again: %v, and %d wait", err, s.StallWaiters())
			}
			s.AllowWaits(by)
			again := waits(next)
			s.used.Store(64)
			opens := waits(func() error { _, err := s.OpenWrite("/new.mov"); return err })
			s.EndWaits(by)
			refused(again)
			refused(opens)
		})
	}
}

// The server is away as well. The error must not turn into "try again later".
func TestTheEndOfTheVolumeIsNoPassingFault(t *testing.T) {
	h := &JuiceMountHandler{blipHook: func() bool { return true }}
	if err := h.classifyBlipError(syscall.EIO); !errors.Is(err, errBackendBlip) {
		t.Fatalf("this test needs a server that is away: %v", err)
	}
	if err := h.classifyBlipError(ErrVolumeEnds); err != ErrVolumeEnds {
		t.Fatal(err)
	}
}
