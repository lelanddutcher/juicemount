package nfs

import (
	"bytes"
	"testing"
	"time"
)

// TestSpoolCommittedLargeFinalizesOnShortIdle is the #105 regression: a LARGE
// (>16MiB) entry that received an NFS COMMIT finalizes on the SHORT idle (a
// Premiere export closes ~seconds after its close-COMMIT), while an
// UNcommitted large entry still waits the full window. A write that comes after
// all stops the upload (take_back.go).
//
// Since SAVE-61 that holds for a large save with a sign of its end: here the date that
// a program sets last. Without a sign the COMMIT can be a flush in the middle, also when
// its last block came half full. So the save ends after 45 s, and its bytes go up after
// the short idle (front_early.go).
func TestSpoolCommittedLargeFinalizesOnShortIdle(t *testing.T) {
	s := newTestSpoolStore(t, 0)
	const fullWindow = 30 * time.Second

	mk := func(path string, size int, commit bool, quiescent time.Duration) *SpoolEntry {
		e, err := s.OpenWrite(path)
		if err != nil {
			t.Fatalf("OpenWrite %s: %v", path, err)
		}
		big := bytes.Repeat([]byte{0x7E}, size) // > 16MiB
		if _, err := e.WriteAt(big, 0); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		e.ReleaseHandle() // refcount → 0 (NFS per-RPC semantics), NOT finalize
		if commit {
			if err := e.Sync(); err != nil {
				t.Fatalf("COMMIT %s: %v", path, err)
			}
			e.MarkCommitted()
		}
		e.lastWrite.Store(time.Now().Add(-quiescent))
		return e
	}
	const large, odd = int(smallSpoolFinalizeBytes) + 4096, int(smallSpoolFinalizeBytes) + 4000

	// Committed with a sign + quiescent past the SHORT idle (but far under the full
	// window): must finalize now.
	committed := mk("/exp-committed.bin", large, true, time.Hour)
	if done, err := committed.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
		t.Fatal(done, err)
	}
	committed.lastWrite.Store(time.Now().Add(-smallSpoolFinalizeIdle - time.Second))
	if !committed.finalizeIfIdle(fullWindow) {
		t.Fatalf("committed large entry did NOT finalize on the short idle — #105 fast-finalize broken")
	}

	// Committed without a sign: its bytes go up now, and it ends after 45 s. The half block
	// at its end is none.
	flushed := mk("/exp-flushed.bin", odd, true, smallSpoolFinalizeIdle+time.Second)
	flushed.mu.Lock()
	up := flushed.goesAheadLocked(fullWindow)
	flushed.mu.Unlock()
	if !up {
		t.Fatalf("the bytes of a committed large entry without a sign of its end do not go up on the short idle")
	}
	if flushed.finalizeIfIdle(fullWindow) {
		t.Fatalf("a committed large entry without a sign of its end finalized on the short idle: a flush in the middle looks the same")
	}
	flushed.lastWrite.Store(time.Now().Add(-44 * time.Second))
	if flushed.finalizeIfIdle(fullWindow) {
		t.Fatalf("it finalized after 44 s")
	}
	flushed.lastWrite.Store(time.Now().Add(-46 * time.Second))
	if !flushed.finalizeIfIdle(fullWindow) {
		t.Fatalf("it did not finalize after 46 s")
	}

	// Uncommitted large, same quiescence: must NOT finalize yet, and nothing goes up.
	uncommitted := mk("/exp-uncommitted.bin", large, false, smallSpoolFinalizeIdle+time.Second)
	uncommitted.mu.Lock()
	up = uncommitted.goesAheadLocked(fullWindow)
	uncommitted.mu.Unlock()
	if up || uncommitted.finalizeIfIdle(fullWindow) {
		t.Fatalf("uncommitted large entry finalized or went up on the short idle — should wait the full window")
	}
	// …its bytes go up once quiescent past the full window, and it finalizes after 45 s.
	uncommitted.lastWrite.Store(time.Now().Add(-(fullWindow + time.Second)))
	uncommitted.mu.Lock()
	up = uncommitted.goesAheadLocked(fullWindow)
	uncommitted.mu.Unlock()
	if !up || uncommitted.finalizeIfIdle(fullWindow) {
		t.Fatalf("uncommitted large entry past the full window: its bytes go up %v, want that and no end yet", up)
	}
	uncommitted.lastWrite.Store(time.Now().Add(-46 * time.Second))
	if !uncommitted.finalizeIfIdle(fullWindow) {
		t.Fatalf("uncommitted large entry did not finalize even after 46 s")
	}
}
