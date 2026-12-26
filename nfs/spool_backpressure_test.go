package nfs

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// TestMain shortens the spool capacity-backpressure wait for the whole package
// so capacity-full tests don't each stall for the production 5s deadline.
// Individual tests that assert specific wait timing override these locally.
func TestMain(m *testing.M) {
	capacityWaitDeadline = 80 * time.Millisecond
	capacityWaitPoll = 5 * time.Millisecond
	code := m.Run()
	if code == 0 {
		if n, stacks := leakedSpoolSweepers(2 * time.Second); n > 0 {
			fmt.Fprintf(os.Stderr, "FAIL: %d spool sweeper goroutine(s) still running after all tests; "+
				"a test started one and never stopped it (re-attaching a spool? use reattachSpoolForTest)\n\n%s\n", n, stacks)
			code = 1
		}
	}
	os.Exit(code)
}

func withRoomLimit(t *testing.T, d time.Duration) {
	old := capacityWaitDeadline
	capacityWaitDeadline = d
	t.Cleanup(func() { capacityWaitDeadline = old })
}

// TestSpoolBackpressureWaitsThenSucceeds proves the core flow-control contract:
// a write that can't immediately reserve capacity WAITS for the drainer to free
// space and then SUCCEEDS, instead of hard-failing the copy with ErrSpoolFull.
// This is what lets a large SD-card offload pace itself to drain throughput
// rather than aborting the instant the spool fills.
func TestSpoolBackpressureWaitsThenSucceeds(t *testing.T) {
	old := capacityWaitDeadline
	capacityWaitDeadline = 2 * time.Second
	t.Cleanup(func() { capacityWaitDeadline = old })

	s := newTestSpoolStore(t, 100) // 100-byte cap
	e, _ := s.OpenWrite("/a")
	if _, err := e.WriteAt(make([]byte, 100), 0); err != nil { // fill to cap
		t.Fatalf("fill to cap: %v", err)
	}

	// Simulate a drain freeing 50 bytes shortly after the next write blocks.
	go func() {
		time.Sleep(150 * time.Millisecond)
		s.releaseCapacity(50)
	}()

	start := time.Now()
	if _, err := e.WriteAt(make([]byte, 50), 100); err != nil {
		t.Fatalf("backpressured write should succeed once capacity frees, got %v", err)
	}
	if waited := time.Since(start); waited < 100*time.Millisecond {
		t.Errorf("expected the write to block ~150ms for capacity, only waited %v", waited)
	}
	if used, _ := s.Capacity(); used != 100 {
		t.Errorf("used after backpressured write = %d, want 100", used)
	}
}

// Offline a write waits for room too, and goes on when the link is back and an upload
// has made some.
func TestWriteWaitsForRoomOffline(t *testing.T) {
	withRoomLimit(t, 5*time.Second)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })

	s := newTestSpoolStore(t, 100)
	e, _ := s.OpenWrite("/a")
	if _, err := e.WriteAt(make([]byte, 100), 0); err != nil { // fill to cap
		t.Fatalf("fill to cap: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := e.WriteAt(make([]byte, 50), 100)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the write did not wait: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	if got := s.StallWaiters(); got != 1 {
		t.Errorf("%d calls wait, want 1", got)
	}
	pin.SetOffline(false)
	s.releaseCapacity(50)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("after an upload made room: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write did not go on when there was room")
	}
	if got := s.StallWaiters(); got != 0 {
		t.Errorf("%d calls wait after that, want 0", got)
	}
}

// A WRITE that was told to come later is still out there until it comes again. What another
// one hears says nothing about it.
func TestWritesThatWereToldToComeLaterCountOneByOne(t *testing.T) {
	pin.SetOffline(true)
	was := roomPatience
	roomPatience = 0
	t.Cleanup(func() { pin.SetOffline(false); roomPatience = was })
	s := newTestSpoolStore(t, 64)
	e, err := s.OpenWrite("/big.mov")
	if err != nil {
		t.Fatal(err)
	}
	write := func(off int64, n int) error { _, err := e.WriteAt(make([]byte, n), off); return err }
	wait := func(when string, want int64) {
		t.Helper()
		if n := s.StallWaiters(); n != want {
			t.Errorf("%s: %d wait, want %d", when, n, want)
		}
	}
	if err := write(0, 60); err != nil {
		t.Fatal(err)
	}
	for i, off := range []int64{60, 70, 60} {
		if err := write(off, 10); !errors.Is(err, errRoomLater) {
			t.Fatalf("a WRITE without room: %v", err)
		}
		wait("told to come later", min(int64(i)+1, 2))
	}
	if err := write(60, 2); err != nil { // it fits
		t.Fatal(err)
	}
	wait("one came again and was written", 1)
	s.releaseCapacity(10)
	wait("room got free", 0)
}

// TestCapacityStallParkedWriterNotEscalated is the data-loss guard for the
// graceful stall (2026-06-15 adversarial review, critical finding #4): a WRITE
// parked in the offline capacity stall must NOT be mistaken by the sweeper's
// leaked-handle escalation for a quiescent abandoned handle and force-finalized
// TRUNCATED — which would silently lose the rest of the file. The parked write
// refreshes the entry's lastWrite each poll, so escalation never fires; on
// reconnect + capacity-free the write completes with the FULL content.
//
// RED on pre-fix code: without the touch, lastWrite stays frozen at the head
// write, so sweepOnce escalates and finalizes the entry truncated at 100 bytes
// while the second write is still parked.
//
// Task #71 (offline-transition resilience) added a belt to this suspenders:
// sweepOnce now no-ops entirely while OFFLINE, so the offline-parked entry is
// doubly protected (the loop below now also proves the offline short-circuit).
// The end-to-end writtenEnd==160 assertion remains the real data-loss guard;
// the touch mechanic itself is now exercised ONLINE by the sibling test
// TestCapacityStallParkedWriterNotEscalatedOnline.
func TestCapacityStallParkedWriterNotEscalated(t *testing.T) {
	withRoomLimit(t, 5*time.Second)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })

	s := newTestSpoolStore(t, 100)
	s.SetStuckEscalationWindow(30 * time.Millisecond) // short: a stale handle would escalate fast

	e, err := s.OpenWrite("/parked.bin")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := e.WriteAt(make([]byte, 100), 0); err != nil { // fill the 100-byte cap
		t.Fatalf("fill: %v", err)
	}

	// A second write that needs more capacity waits.
	done := make(chan error, 1)
	go func() { _, werr := e.WriteAt(make([]byte, 60), 100); done <- werr }()

	// Sweep repeatedly while the write is parked, well past the escalation
	// window. The parked write's touch keeps lastWrite fresh, so escalation must
	// NEVER fire.
	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := s.sweepOnce(0); n != 0 {
			t.Fatalf("sweeper escalated a write PARKED in the capacity stall (finalized %d) — truncation/data-loss path", n)
		}
		time.Sleep(15 * time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("parked write returned early while offline + full: %v", err)
	default:
	}

	// Reconnect + free capacity: the parked write resumes and completes FULLY.
	pin.SetOffline(false)
	s.releaseCapacity(60)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("parked write failed after reconnect: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("parked write did not resume after reconnect")
	}
	e.mu.Lock()
	end := e.writtenEnd
	e.mu.Unlock()
	if end != 160 {
		t.Fatalf("writtenEnd=%d after resume, want 160 (a truncating escalation would leave 100)", end)
	}
}

// TestCapacityStallParkedWriterNotEscalatedOnline verifies the touch mechanic
// DIRECTLY now that sweepOnce no-ops while offline (task #71): the touch is the
// online-only protection against the leaked-handle escalation force-finalizing a
// parked writer truncated. ONLINE, the sweep runs, so a frozen lastWrite WOULD
// escalate; the per-poll touch keeps it fresh so escalation never fires, and on
// capacity-free the parked write completes with the FULL content.
func TestCapacityStallParkedWriterNotEscalatedOnline(t *testing.T) {
	old := capacityWaitDeadline
	capacityWaitDeadline = 20 * time.Second // never reached: capacity frees after the sweep below
	t.Cleanup(func() { capacityWaitDeadline = old })
	// Stays ONLINE — no SetOffline — so sweepOnce actually runs against the entry.

	// The window bounds the gap between two touches, which is the poll plus
	// however late the parked goroutine runs. At 30 ms it also had to cover
	// the goroutine's start, as the sweep began before the write parked: a
	// start 35 ms late (macOS timer slack, a loaded runner) escalated a
	// correctly touched write. Now the sweep starts once the write is parked
	// and touching, and a frozen handle still escalates three times over
	// during it.
	const window = 500 * time.Millisecond
	s := newTestSpoolStore(t, 100)
	s.SetStuckEscalationWindow(window)

	e, err := s.OpenWrite("/parked_online.bin")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := e.WriteAt(make([]byte, 100), 0); err != nil { // fill the 100-byte cap
		t.Fatalf("fill: %v", err)
	}

	filled := e.lastWrite.Load()
	done := make(chan error, 1)
	go func() { _, werr := e.WriteAt(make([]byte, 60), 100); done <- werr }()
	for s.stallWaiters.Load() == 0 {
		select {
		case err := <-done:
			t.Fatalf("the write did not park in the capacity stall: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	for parked := time.Now(); e.lastWrite.Load() == filled; time.Sleep(time.Millisecond) {
		if time.Since(parked) > window {
			t.Fatal("the parked write never refreshed lastWrite — touch mechanic broken")
		}
	}

	// Sweep repeatedly while the write is parked ONLINE, well past the escalation
	// window. The parked write's touch keeps lastWrite fresh → escalation must
	// NEVER fire (sweepOnce returns 0).
	deadline := time.Now().Add(3 * window)
	for time.Now().Before(deadline) {
		if n := s.sweepOnce(0); n != 0 {
			t.Fatalf("ONLINE sweeper escalated a write PARKED in the capacity stall (finalized %d) — touch mechanic broken", n)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Free capacity (within the wedge deadline): the parked write resumes FULLY.
	s.releaseCapacity(60)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("parked write failed after capacity free: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("parked write did not resume after capacity free")
	}
	e.mu.Lock()
	end := e.writtenEnd
	e.mu.Unlock()
	if end != 160 {
		t.Fatalf("writtenEnd=%d after resume, want 160 (a truncating escalation would leave 100)", end)
	}
}

// TestSpoolBackpressureTimesOut proves the bounded fallback: when capacity never
// frees (drain truly stuck), backpressure still fails with ErrSpoolFull after
// the deadline rather than hanging the client forever.
func TestSpoolBackpressureTimesOut(t *testing.T) {
	old := capacityWaitDeadline
	capacityWaitDeadline = 120 * time.Millisecond
	t.Cleanup(func() { capacityWaitDeadline = old })

	s := newTestSpoolStore(t, 100)
	e, _ := s.OpenWrite("/a")
	if _, err := e.WriteAt(make([]byte, 100), 0); err != nil {
		t.Fatalf("fill to cap: %v", err)
	}

	start := time.Now()
	if _, err := e.WriteAt(make([]byte, 50), 100); err != ErrSpoolFull {
		t.Fatalf("expected ErrSpoolFull after deadline, got %v", err)
	}
	if waited := time.Since(start); waited < 100*time.Millisecond {
		t.Errorf("expected to wait ~the deadline before failing, waited %v", waited)
	}
}

// A write never waits longer than roomPatience: its client is told to come later. The
// limit goes over all these calls together, and begins anew with each byte that goes up.
func TestWriteIsToldToComeLater(t *testing.T) {
	for _, offline := range []bool{false, true} {
		t.Run(fmt.Sprintf("offline=%v", offline), func(t *testing.T) {
			withRoomLimit(t, 400*time.Millisecond)
			was := roomPatience
			roomPatience = 60 * time.Millisecond
			t.Cleanup(func() { roomPatience = was; pin.SetOffline(false) })
			s := newTestSpoolStore(t, 100)
			e, _ := s.OpenWrite("/a")
			if _, err := e.WriteAt(make([]byte, 100), 0); err != nil {
				t.Fatal(err)
			}
			pin.SetOffline(offline)
			ask := func() (error, time.Duration) {
				began := time.Now()
				_, err := e.WriteAt(make([]byte, 50), 100)
				return err, time.Since(began)
			}
			for began := time.Now(); time.Since(began) < 900*time.Millisecond; {
				if err, took := ask(); !errors.Is(err, pin.ErrSpoolBusy) || took > 350*time.Millisecond {
					t.Fatalf("while uploads go on: %v after %v", err, took)
				}
				s.roomMoves()
			}
			began := time.Now()
			for {
				s.countLocal("a small file", 10)   // another program saves it again, and
				s.releaseLocal("a small file", 10) // its last copy gives room back
				err, took := ask()
				if took > 350*time.Millisecond {
					t.Fatalf("one call waited %v", took)
				}
				if err == ErrSpoolFull {
					break
				}
				if !errors.Is(err, pin.ErrSpoolBusy) || time.Since(began) > 5*time.Second {
					t.Fatalf("while nothing goes up: %v after %v", err, time.Since(began))
				}
			}
			if took := time.Since(began); took < 300*time.Millisecond {
				t.Errorf("no space left after %v already", took)
			}
		})
	}
}

// A large save leaves the last part of the room to the small ones.
func TestSmallSaveHasRoomBesideALargeOne(t *testing.T) {
	const room = 64 << 20
	s := newFixedCapSpool(t, room)
	was := capacityWaitDeadline
	capacityWaitDeadline = time.Second // the last part comes drop by drop
	t.Cleanup(func() { capacityWaitDeadline = was })
	large, _ := s.OpenWrite("/large")
	buf := make([]byte, 1<<20)
	off := int64(0)
	for ; off < room; off += 1 << 20 {
		if _, err := large.WriteAt(buf, off); err != nil {
			break
		}
	}
	if off != room-room/smallRoomPart {
		t.Errorf("the large save got %d MiB of the room", off>>20)
	}
	small, err := s.OpenWrite("/small")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := small.WriteAt(buf, 0); err != nil {
		t.Errorf("a small save: %v", err)
	}
}
