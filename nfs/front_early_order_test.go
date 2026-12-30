//go:build linux || darwin

package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

func signOf(e *SpoolEntry) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.endSignLocked()
}

// Somebody renames the folder of a large new file while its program pauses. That is no sign
// that the program is done: only a new name of the file itself is.
func TestANewNameOfTheFolderIsNoSignOfTheEnd(t *testing.T) {
	a := pauseApp(t, false)
	if st := a.c.mkdir("/d"); st != stOK {
		t.Fatalf("mkdir: %d", st)
	}
	a.send()
	body := patternedPayload(testLarge, 1)
	fh := a.created("d/x.mov")
	a.committed(fh, 0, body[:testHalf])
	e := a.save("d/x.mov")
	if signOf(e) {
		t.Fatal("a sign before anything happened")
	}
	if !a.c.rename("/d", "/d2") {
		t.Fatal(a.c.log)
	}
	e = a.save("d2/x.mov")
	if signOf(e) {
		t.Error("the rename of the folder counts as a sign of the end of the save")
	}
	silentFor(e, early)
	for end := time.Now().Add(4 * time.Second); time.Now().Before(end) && !e.IsClosed(); time.Sleep(100 * time.Millisecond) {
		a.spool.sweepOnce(usualIdle)
	}
	if e.IsClosed() {
		t.Error("the save ended 6 s into the pause")
	}
	for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		a.drainer.wakeNonBlocking()
		if got, there := a.atName("d2/x.mov"); there {
			t.Errorf("a teammate sees %d bytes under the name; the program has written %d of %d", len(got), testHalf, testLarge)
			break
		}
	}
}

// A program has written all of a large file and gave no sign of it, and in the wait for the
// name the power goes. The app cannot know that the file is whole. The list says just that,
// and gives the file back without a link, because all of it is on this Mac.
func TestAFinishedLargeFileAfterAPowerCut(t *testing.T) {
	a := pauseApp(t, false)
	body := patternedPayload(testLarge-100, 1) // its last block is half full: before, that was a sign
	a.committed(a.created("x.mov"), 0, body)
	e := a.save("x.mov")
	silentFor(e, early)
	a.allUp(e)
	a.wholeHere(e)
	a.stopAndStart(everyStop["power cut"])
	untilTrue(t, "the save is in the list", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
	saves, err := a.spool.FailedSaves()
	if err != nil || len(saves) != 1 {
		t.Fatalf("the list: %+v, %v", saves, err)
	}
	s := saves[0]
	f, err := os.Open(s.file)
	if err != nil {
		t.Fatal(err)
	}
	holes := holesOf(f, s.Size)
	got := make([]byte, s.Size)
	_, _ = f.ReadAt(got, 0)
	_ = f.Close()
	whole := len(holes) == 0 && bytes.Equal(got, body)
	if !whole || s.OnServer != 0 || s.MaybeIncomplete {
		t.Errorf("the local copy is whole: %v; the list says that %d bytes are only on the server, incomplete: %v", whole, s.OnServer, s.MaybeIncomplete)
	}
	if s.LastError != savedNoName {
		t.Errorf("the list says %q", s.LastError)
	}
	// Without the link: every byte is on this Mac.
	a.offline()
	res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
	if err != nil || len(res.Saved) != 1 {
		why := ""
		if len(res.Left) == 1 {
			why = res.Left[0].Error
		}
		t.Errorf("Save to this Mac without a link: saved %d, left %d, %v: %q", len(res.Saved), len(res.Left), err, why)
	}
	a.online()
}

// The same, but before the power goes the room gets short, and the blocks of this file are
// freed for another save. Now the server has the only copy, and all of it comes back.
func TestAFinishedLargeFileWhoseBlocksWereFreed(t *testing.T) {
	a := pauseApp(t, false)
	a.room(64 << 20)
	body, other := patternedPayload(testLarge, 1), patternedPayload(24<<20, 2)
	a.committed(a.created("x.mov"), 0, body)
	e := a.save("x.mov")
	silentFor(e, early)
	a.allUp(e)
	a.wholeHere(e)
	a.committed(a.created("y.mov"), 0, other) // less than a quarter of the room is left
	untilTrue(t, "the kept blocks go", func() bool {
		e.mu.RLock()
		defer e.mu.RUnlock()
		return extentBytes(e.freed) == testLarge
	})
	a.stopAndStart(everyStop["power cut"])
	untilTrue(t, "the saves are in the list", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
	res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
	if err != nil || len(res.Left) != 0 {
		t.Fatalf("Save to this Mac: %+v, %v", res, err)
	}
	for _, s := range res.Saved {
		want := map[string][]byte{"x.mov": body, "y.mov": other}[s.Path]
		if got, err := os.ReadFile(s.File); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s has %d bytes, and not those of the program (%v)", s.Path, len(got), err)
		}
	}
	if !slices.ContainsFunc(res.Saved, func(s KeptSave) bool { return s.Path == "x.mov" }) {
		t.Errorf("x.mov is not there: %+v", res)
	}
}

// The blocks of what went up take room here. They need no link to go.
func TestKeptBlocksGiveRoomWithoutALink(t *testing.T) {
	a := pauseApp(t, false)
	a.room(64 << 20)
	body := patternedPayload(testLarge, 1)
	a.committed(a.created("x.mov"), 0, body)
	e := a.save("x.mov")
	silentFor(e, early)
	a.allUp(e)
	a.wholeHere(e)
	a.offline()
	t.Cleanup(func() { pin.SetOffline(false) })
	other := patternedPayload(44<<20, 2)
	fh := a.created("y.mov")
	failed := -1
	began := time.Now()
	for off := 0; off < len(other); off += 1 << 20 {
		st := a.c.writeOnceAt(fh, uint64(off), other[off:off+1<<20])
		for try := 0; st == stJukebox && try < 20; try++ {
			time.Sleep(100 * time.Millisecond)
			st = a.c.writeOnceAt(fh, uint64(off), other[off:off+1<<20])
		}
		if st != stOK {
			failed = off
			t.Logf("WRITE at %d MiB: status %d after %v; room used %d MiB of 64", off>>20, st, time.Since(began).Round(time.Millisecond), a.spool.used.Load()>>20)
			break
		}
	}
	e.mu.RLock()
	kept := extentBytes(e.keptLocked())
	e.mu.RUnlock()
	if failed >= 0 {
		t.Errorf("the second save found no room at %d MiB, while %d MiB of the first are on the server and still take room here", failed>>20, kept>>20)
	}
	a.online()
}

// A save whose hidden file cannot be made does not hold the others back.
func TestOneSaveThatCannotGoUpDoesNotHoldTheOthers(t *testing.T) {
	a := pauseApp(t, false)
	if st := a.c.mkdir("/d"); st != stOK {
		t.Fatalf("mkdir: %d", st)
	}
	a.send()
	big, small := patternedPayload(testLarge, 1), patternedPayload(testHalf, 2)
	a.committed(a.created("d/a.mov"), 0, big)
	a.committed(a.created("b.mov"), 0, small)
	ea, eb := a.save("d/a.mov"), a.save("b.mov")
	untilTrue(t, "the folder is on the server", func() bool { _, err := os.Stat(filepath.Join(a.nas, "d")); return err == nil })
	if err := os.Chmod(filepath.Join(a.nas, "d"), 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(a.nas, "d"), 0o755) })
	var tries atomic.Int32
	count := func(step string, e *SpoolEntry) {
		if step == "chosen" && e == ea {
			tries.Add(1)
		}
	}
	testFrontStep.Store(&count)
	defer testFrontStep.Store(nil)
	silentFor(ea, early)
	silentFor(eb, early)
	began := time.Now()
	for time.Since(began) < 9*time.Second && eb.MovedBytes() != eb.WrittenEnd() {
		time.Sleep(100 * time.Millisecond)
		silentFor(ea, early) // both stay silent, and below the 45 s
		silentFor(eb, early)
	}
	t.Logf("after %v: a.mov has %d MiB up, b.mov %d of %d MiB", time.Since(began).Round(100*time.Millisecond), ea.MovedBytes()>>20, eb.MovedBytes()>>20, eb.WrittenEnd()>>20)
	if eb.MovedBytes() != eb.WrittenEnd() {
		t.Errorf("b.mov did not go up ahead in 9 s: the mover tries a.mov again and again")
	}
	time.Sleep(time.Second)
	if n, most := tries.Load(), 2+int32(time.Since(began)/frontRetryWait); n == 0 || n > most {
		t.Errorf("the save that fails was tried %d times in %v, want 1 to %d", n, time.Since(began).Round(time.Millisecond), most)
	}
}

// The disk gives the blocks of one range back, and then no more. What it did give back is
// read from the server, and the range that failed too: a part of it can be gone.
func TestAFreeingThatFailsHalfWay(t *testing.T) {
	a := pauseApp(t, false)
	a.room(64 << 20)
	body := patternedPayload(testLarge, 1)
	fh := a.created("x.mov")
	a.committed(fh, 0, body)
	e := a.save("x.mov")
	silentFor(e, early)
	a.allUp(e)
	// A change in the middle: two ranges are in the hidden file now.
	copy(body[10<<20:], patternedPayload(1<<20, 7))
	a.committed(fh, 10<<20, body[10<<20:11<<20])
	e.mu.RLock()
	parts := len(e.front.moved)
	e.mu.RUnlock()
	if parts != 2 {
		t.Fatalf("%d ranges are in the hidden file, want 2", parts)
	}
	var calls atomic.Int32
	was := punchHole
	punchHole = func(f *os.File, off, n int64) error {
		if calls.Add(1) >= 2 {
			return errors.Join(was(f, off, n/2&^(punchBlockSize-1)), errors.New("the disk gives no more blocks back (test)"))
		}
		return was(f, off, n)
	}
	t.Cleanup(func() { punchHole = was })
	other := patternedPayload(24<<20, 2)
	a.committed(a.created("y.mov"), 0, other[:len(other)-100]) // the room is short now
	untilTrue(t, "the freeing ran", func() bool { return calls.Load() >= 2 })
	time.Sleep(2 * frontPoll)
	e.mu.RLock()
	away, moved, stays := extentBytes(e.awayLocked()), extentBytes(e.front.moved), e.staysHere
	e.mu.RUnlock()
	t.Logf("in the hidden file %d MiB, read from there %d MiB, stays here: %q", moved>>20, away>>20, stays)
	a.holds(a.c, "after the freeing that failed", "/x.mov", body, false)
}

// A new name is a sign of the end only when no byte came after the last COMMIT.
func TestANewNameWithBytesThatNoCommitCovers(t *testing.T) {
	a := pauseApp(t, false)
	body := patternedPayload(testLarge, 1)
	stop := a.teammateSees("x.mov", body)
	fh := a.created("x.mov.tmp")
	a.committed(fh, 0, body[:testHalf])
	a.put(fh, testHalf, body[testHalf:testHalf+(1<<20)]) // macOS has sent it, without a COMMIT
	if !a.c.rename("/x.mov.tmp", "/x.mov") {
		t.Fatal(a.c.log)
	}
	e := a.save("x.mov")
	if signOf(e) {
		t.Error("a new name is a sign of the end though bytes came after the last COMMIT")
	}
	silentFor(e, 31*time.Second)
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		t.Error("the save ended after 31 s")
	}
	_, now := a.c.lookup("/x.mov")
	a.committed(now, testHalf+(1<<20), body[testHalf+(1<<20):])
	silentFor(e, nameTime)
	untilTrue(t, "the save ends", e.IsClosed)
	a.allSent(map[string][]byte{"x.mov": body})
	stop()
}

// After a stop. A note that the bytes were asked for says that a small save had ended, and
// nothing about a large one: its program can have flushed the file and paused.
func TestWhatANoteSaysAfterAStop(t *testing.T) {
	for _, tc := range []struct {
		size  int64
		date  int64
		ended bool
	}{{largeSaveBytes, 0, true}, {largeSaveBytes + 1, 0, false}, {largeSaveBytes + 1, 1, true}} {
		rec := &spoolRecord{Size: tc.size, Seq: 3, Path: "/x"}
		if got := endedBefore(rec, "/x", true, endedNote{seq: 3, date: tc.date}, false); got != tc.ended {
			t.Errorf("%d bytes, date %d: ended %v, want %v", tc.size, tc.date, got, tc.ended)
		}
		if endedBefore(rec, "/x", true, endedNote{seq: 2, date: 1}, false) {
			t.Errorf("%d bytes: a note of an older record counts", tc.size)
		}
	}
}
