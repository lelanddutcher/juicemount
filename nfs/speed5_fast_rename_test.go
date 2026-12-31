//go:build linux || darwin

package nfs

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// SPEED-5: a save by rename or move-away (swap) is visible on the server
// without waiting smallSpoolFinalizeIdle (5 s) when no program holds the file
// open for writing.
func TestSpeed5SaveByRenameVisibleFast(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		const samples = 3
		const maxWant = 1500 * time.Millisecond

		measure := func(name string, want []byte, do func()) time.Duration {
			t.Helper()
			do()
			start := time.Now()
			deadline := start.Add(8 * time.Second)
			for time.Now().Before(deadline) {
				if got, ok := a.atName(name); ok && bytes.Equal(got, want) {
					return time.Since(start)
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatalf("%s did not reach the server within 8 s; %s", name, a.rows())
			return 0
		}

		// 1. Save by rename (new file, then replacing existing file).
		var renameTimes []time.Duration
		for i := 0; i < samples; i++ {
			body := patternedPayload(16<<10+i*1024, byte(10+i))
			tmp := fmt.Sprintf("/doc.tmp.%d", i)
			d := measure("doc.txt", body, func() {
				if !a.c.save(tmp, body) || !a.c.rename(tmp, "/doc.txt") {
					t.Fatalf("save by rename %d failed: %v", i, a.c.log)
				}
			})
			renameTimes = append(renameTimes, d)
		}

		// 2. Save by move-away (swap): move old doc aside, rename tmp into place, remove old.
		var swapTimes []time.Duration
		for i := 0; i < samples; i++ {
			body := patternedPayload(20<<10+i*1024, byte(40+i))
			tmp := fmt.Sprintf("/swap.tmp.%d", i)
			old := fmt.Sprintf("/swap.old.%d", i)
			d := measure("doc.txt", body, func() {
				if !a.c.save(tmp, body) {
					t.Fatalf("save temp %d failed: %v", i, a.c.log)
				}
				if !a.c.rename("/doc.txt", old) || !a.c.rename(tmp, "/doc.txt") {
					t.Fatalf("move-away rename %d failed: %v", i, a.c.log)
				}
				_ = a.c.remove(old)
			})
			swapTimes = append(swapTimes, d)
		}

		// 3. Atomic save from temp directory with the same basename (NSDocument/TextEdit style).
		if st := a.c.mkdir("/saving.tmp"); st != stOK {
			t.Fatalf("mkdir saving.tmp: %d", st)
		}
		sameBaseBody := patternedPayload(24<<10, 77)
		sameBaseTime := measure("doc.txt", sameBaseBody, func() {
			if !a.c.save("/saving.tmp/doc.txt", sameBaseBody) || !a.c.rename("/saving.tmp/doc.txt", "/doc.txt") {
				t.Fatalf("same-basename atomic save failed: %v", a.c.log)
			}
		})

		slices.Sort(renameTimes)
		slices.Sort(swapTimes)
		renameMed, renameMax := renameTimes[len(renameTimes)/2], renameTimes[len(renameTimes)-1]
		swapMed, swapMax := swapTimes[len(swapTimes)/2], swapTimes[len(swapTimes)-1]
		t.Logf("SPEED-5 visibility: rename median=%v max=%v (%v); swap median=%v max=%v (%v); same-base=%v",
			renameMed.Round(time.Millisecond), renameMax.Round(time.Millisecond), renameTimes,
			swapMed.Round(time.Millisecond), swapMax.Round(time.Millisecond), swapTimes,
			sameBaseTime.Round(time.Millisecond))

		if renameMax > maxWant {
			t.Errorf("save by rename took %v (median %v), want <= %v", renameMax, renameMed, maxWant)
		}
		if swapMax > maxWant {
			t.Errorf("save by move-away took %v (median %v), want <= %v", swapMax, swapMed, maxWant)
		}
		if sameBaseTime > maxWant {
			t.Errorf("same-basename atomic save took %v, want <= %v", sameBaseTime, maxWant)
		}
	})
}

// SPEED-5 + SAVE-69: with open-file tracking active on a >= 1 MiB save:
//   - closed before rename => visible fast (does not wait 5 s whoSettle);
//   - still open across rename => MUST NOT upload a half file (SAVE-69 invariant);
//   - still open before the first walk finishes => MUST NOT upload before the walk sees it.
func TestSpeed5SaveByRenameRespectsOpenFilesInvariant(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		a.spool.who.settle.Store(int64(smallSpoolFinalizeIdle)) // real 5 s whoSettle

		// Case A: program writes 2 MiB, closes before rename -> fast visibility.
		bodyA := patternedPayload(2<<20, 3)
		fhA, eA, pA := a.begun(k, "closed.tmp", bodyA)
		pA.closes()
		if a.c.commit(fhA) != stOK {
			t.Fatalf("commit closed.tmp: %v", a.c.log)
		}
		if !a.c.rename("/closed.tmp", "/closed.bin") {
			t.Fatalf("rename closed.tmp: %v", a.c.log)
		}
		startA := time.Now()
		untilTrue(t, "closed renamed 2 MiB file reaches server", func() bool {
			got, ok := a.atName("closed.bin")
			return ok && bytes.Equal(got, bodyA)
		})
		tookA := time.Since(startA)
		t.Logf("SPEED-5 openfiles closed-before-rename 2MiB: %v (entry closed=%v)", tookA.Round(time.Millisecond), eA.IsClosed())
		if tookA > 1500*time.Millisecond {
			t.Errorf("closed-before-rename 2 MiB save took %v, want <= 1.5s", tookA)
		}

		// Case B: program writes half of a 2 MiB file, keeps it OPEN, renames -> MUST stay open (no half file).
		bodyB := patternedPayload(2<<20, 9)
		halfB := len(bodyB) / 2
		stopB := a.teammateSees("open.bin", bodyB)
		fhB, eB, pB := a.begun(k, "open.tmp", bodyB[:halfB])
		if !a.c.rename("/open.tmp", "/open.bin") {
			t.Fatalf("rename open.tmp: %v", a.c.log)
		}
		time.Sleep(600 * time.Millisecond)
		if eB.IsClosed() {
			t.Fatal("SAVE-69 violation: renamed file that a program still has open finalized early")
		}
		if _, there := a.atName("open.bin"); there {
			t.Fatal("SAVE-69 violation: half file appeared on server while writer held it open")
		}
		// Now finish writing and close; rename cleared on write, so close finalizes cleanly.
		a.put(fhB, halfB, bodyB[halfB:])
		pB.closes()
		a.spool.who.settle.Store(int64(testSettle))
		if a.c.commit(fhB) != stOK {
			t.Fatalf("commit open.bin: %v", a.c.log)
		}
		endsSoon(t, eB, "open.bin after close")
		untilTrue(t, "open.bin reaches server whole", func() bool {
			got, ok := a.atName("open.bin")
			return ok && bytes.Equal(got, bodyB)
		})
		onlyWhole(t, stopB(), len(bodyB))

		// Case C: program writes 2 MiB and renames BEFORE the first open-file walk finishes
		// while holding the file open -> must wait for the first walk, never uploading a half file.
		stuck := make(chan struct{})
		k.mu.Lock()
		k.stuck = stuck
		k.mu.Unlock()
		bodyC := patternedPayload(2<<20, 15)
		halfC := len(bodyC) / 2
		stopC := a.teammateSees("unwalked.bin", bodyC)
		fhC := a.created("unwalked.tmp")
		pC := k.opens(a.fileOf(fhC))
		a.committed(fhC, 0, bodyC[:halfC])
		if !a.c.rename("/unwalked.tmp", "/unwalked.bin") {
			t.Fatalf("rename unwalked.tmp: %v", a.c.log)
		}
		eC := a.save("unwalked.bin")
		time.Sleep(500 * time.Millisecond)
		if eC.IsClosed() {
			t.Fatal("SAVE-69 violation: renamed 2 MiB file finalized before its first open-file walk ran")
		}
		if _, there := a.atName("unwalked.bin"); there {
			t.Fatal("SAVE-69 violation: half file appeared before first walk")
		}
		close(stuck)
		untilTrue(t, "first walk sees open writer", func() bool { says, _ := whoOf(eC); return says == whoOpen })
		// Clear the artificial 500ms stuck-walk budget debt so the post-close walk runs normally.
		a.spool.who.budgetMu.Lock()
		a.spool.who.paid.Store(0)
		a.spool.who.payAt.Store(0)
		a.spool.who.budgetMu.Unlock()
		time.Sleep(400 * time.Millisecond)
		if eC.IsClosed() {
			t.Fatal("SAVE-69 violation: file finalized after first walk saw writer")
		}
		a.put(fhC, halfC, bodyC[halfC:])
		pC.closes()
		if a.c.commit(fhC) != stOK {
			t.Fatalf("commit unwalked.bin: %v", a.c.log)
		}
		endsSoon(t, eC, "unwalked.bin after close")
		untilTrue(t, "unwalked.bin reaches server whole", func() bool {
			got, ok := a.atName("unwalked.bin")
			return ok && bytes.Equal(got, bodyC)
		})
		onlyWhole(t, stopC(), len(bodyC))
	})
}

// SPEED-5 safety invariant: a program that keeps writing AFTER its rename loses
// nothing — both when the follow-up write arrives immediately (< renameFinalizeIdle)
// and when it arrives after fast-finalize has already started/completed.
func TestSpeed5WriteAfterRenameLosesNothing(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		// Subcase 1: follow-up write right after rename (within renameFinalizeIdle).
		part1 := patternedPayload(32<<10, 1)
		part2 := patternedPayload(32<<10, 2)
		want1 := append(slices.Clone(part1), part2...)
		stop1 := a.teammateSees("after-soon.bin", want1)
		fh1 := a.created("after-soon.tmp")
		a.committed(fh1, 0, part1)
		if !a.c.rename("/after-soon.tmp", "/after-soon.bin") {
			t.Fatalf("rename after-soon: %v", a.c.log)
		}
		// Immediately keep writing through the same handle.
		a.committed(fh1, len(part1), part2)
		e1 := a.save("after-soon.bin")
		silentFor(e1, early)
		a.spool.sweepOnce(usualIdle)
		untilTrue(t, "after-soon.bin uploaded whole", func() bool {
			got, ok := a.atName("after-soon.bin")
			return ok && bytes.Equal(got, want1)
		})
		onlyWhole(t, stop1(), len(want1))

		// Subcase 2: follow-up write AFTER fast-finalize has fired (past renameFinalizeIdle).
		partA := patternedPayload(32<<10, 3)
		partB := patternedPayload(32<<10, 4)
		want2 := append(slices.Clone(partA), partB...)
		fh2 := a.created("after-late.tmp")
		a.committed(fh2, 0, partA)
		if !a.c.rename("/after-late.tmp", "/after-late.bin") {
			t.Fatalf("rename after-late: %v", a.c.log)
		}
		// Wait until fast-finalize has closed/uploaded partA.
		untilTrue(t, "partA reaches server via fast rename", func() bool {
			got, ok := a.atName("after-late.bin")
			return ok && bytes.Equal(got, partA)
		})
		// Program continues writing partB through the same open handle.
		a.committed(fh2, len(partA), partB)
		untilTrue(t, "after-late.bin has both parts on server", func() bool {
			if e, ok := a.spool.LookupActive("after-late.bin"); ok {
				silentFor(e, nameTime)
				a.spool.sweepOnce(usualIdle)
			}
			got, ok := a.atName("after-late.bin")
			return ok && bytes.Equal(got, want2)
		})
	})
}

// SPEED-5 safety invariant: renaming a parent folder or sillyrenaming a file to
// a .nfs hidden name must NOT trigger fast-finalize.
func TestSpeed5FolderAndSillyRenameDoNotFastFinalize(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		if st := a.c.mkdir("/dirA"); st != stOK {
			t.Fatalf("mkdir dirA: %d", st)
		}
		body := patternedPayload(16<<10, 5)
		if !a.c.save("/dirA/child.bin", body) {
			t.Fatalf("save child: %v", a.c.log)
		}
		if !a.c.rename("/dirA", "/dirB") {
			t.Fatalf("rename dirA->dirB: %v", a.c.log)
		}
		e := a.save("dirB/child.bin")

		// Sillyrename of a spooled file.
		if !a.c.save("/open.bin", body) {
			t.Fatalf("save open.bin: %v", a.c.log)
		}
		const silly = ".nfs.2005111e.4617"
		if !a.c.rename("/open.bin", "/"+silly) {
			t.Fatalf("sillyrename: %v", a.c.log)
		}
		eSilly := a.save(silly)

		time.Sleep(600 * time.Millisecond)
		if e.IsClosed() {
			t.Fatal("parent folder rename wrongly fast-finalized child save")
		}
		if eSilly.IsClosed() {
			t.Fatal("sillyrename to .nfs hidden name wrongly fast-finalized save")
		}
	})
}

// SPEED-5 regression (review #1): a sillyrename (.nfs.*) occurring AFTER an
// atomic rename must clear rec.renamed and MUST NOT fast-finalize or upload a
// .nfs.* ghost file to the server.
func TestSpeed5SillyRenameAfterAtomicRenameDoesNotFastFinalize(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(16<<10, 42)
		if !a.c.save("/doc.tmp", body) || !a.c.rename("/doc.tmp", "/doc.txt") {
			t.Fatalf("atomic save doc.tmp->doc.txt failed: %v", a.c.log)
		}
		const silly = ".nfs.2005111e.4617"
		if !a.c.rename("/doc.txt", "/"+silly) {
			t.Fatalf("sillyrename doc.txt->%s failed: %v", silly, a.c.log)
		}
		e := a.save(silly)

		e.mu.RLock()
		stillRenamed := e.rec.renamed
		fastAllowed := e.fastRenameLocked()
		e.mu.RUnlock()
		if stillRenamed {
			t.Fatal("SpoolIndex.Rotate retained rec.renamed=true after sillyrename")
		}
		if fastAllowed {
			t.Fatal("fastRenameLocked returned true for .nfs.* sillyrenamed path")
		}

		// Wait past the 205 ms rename sweep scheduled by the earlier atomic rename.
		time.Sleep(450 * time.Millisecond)
		if e.IsClosed() {
			t.Fatal("sillyrenamed file after atomic rename wrongly fast-finalized")
		}
		if _, uploaded := a.atName(silly); uploaded {
			t.Fatalf("sillyrenamed ghost %s was wrongly uploaded to the server", silly)
		}

		// Also verify adoptRename clears rec.renamed and fastRenameLocked guards .nfs paths.
		e.mu.Lock()
		e.rec.renamed = true
		if e.fastRenameLocked() {
			e.mu.Unlock()
			t.Fatal("fastRenameLocked allowed .nfs path even with rec.renamed=true")
		}
		e.nfsPath = "doc.txt"
		e.mu.Unlock()
		e.adoptRename(".nfs.deadbeef.9999", e.id)
		e.mu.RLock()
		afterAdopt := e.rec.renamed
		e.mu.RUnlock()
		if afterAdopt {
			t.Fatal("adoptRename retained rec.renamed=true after sillyrename")
		}
		// Restore nfsPath so index cleanup on stop stays consistent.
		e.mu.Lock()
		e.nfsPath = silly
		e.mu.Unlock()
	})
}

// SPEED-5 regression (review #2): a stale scheduleRenameSweep AfterFunc callback
// that fired concurrently with a newer scheduleRenameSweep or stopRenameSweep
// must never clobber the newer timer reference or fire a spurious wakeup.
func TestSpeed5ScheduleRenameSweepNoTimerClobber(t *testing.T) {
	s := &SpoolStore{}
	s.who.sweep = make(chan struct{}, 1)
	defer s.stopRenameSweep()

	clobbers := 0
	for i := 0; i < 200; i++ {
		// Arm Timer 1 to fire quickly, then hold renameSweepMu across its fire
		// instant so Timer 1's AfterFunc callback is parked on renameSweepMu.
		s.scheduleRenameSweep(200 * time.Microsecond)
		s.renameSweepMu.Lock()
		time.Sleep(800 * time.Microsecond)
		// Release and immediately replace via stop + arm of a long Timer 2.
		// Without renameSweepGen, Timer 1's parked callback acquires the lock
		// after Timer 2 is installed and wipes s.renameSweepTimer = nil.
		s.renameSweepMu.Unlock()
		s.stopRenameSweep()
		s.scheduleRenameSweep(500 * time.Millisecond)

		// Give Timer 1's callback time to run and settle.
		time.Sleep(2 * time.Millisecond)
		s.renameSweepMu.Lock()
		if s.renameSweepTimer == nil || s.renameSweepAt.IsZero() {
			clobbers++
		}
		s.renameSweepMu.Unlock()
		s.stopRenameSweep()
	}
	if clobbers > 0 {
		t.Fatalf("stale scheduleRenameSweep callback clobbered newer timer %d/200 times", clobbers)
	}
}

// SPEED-5 regression (review #3 + SAVE-69 close-and-reopen):
//   - When a >= 1 MiB file is renamed while still held open for > renameFinalizeIdle
//     and then closed, idleLocked (case whoOpen) must NOT bypass whoSettle or w.maybe
//     (never finalizing 1–2 ms after close or during a close-and-reopen window).
//   - When a >= 1 MiB file is closed BEFORE rename, idleLocked (case whoOpen) still
//     enforces time.Since(e.who.maybe) >= renameFinalizeIdle even if w.signed is aged.
func TestSpeed5WhoOpenMaybeRespectedAfterEarlyRename(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		a.spool.who.settle.Store(int64(smallSpoolFinalizeIdle)) // real 5 s whoSettle

		// Subcase 1: renamed while still open -> closing must honor whoSettle (not 1–2 ms or 200 ms).
		body := patternedPayload(2<<20, 61)
		fh, e, p := a.begun(k, "early.tmp", body)
		if !a.c.rename("/early.tmp", "/early.bin") {
			t.Fatalf("rename early.tmp->early.bin failed: %v", a.c.log)
		}
		time.Sleep(renameFinalizeIdle + 100*time.Millisecond)
		if e.IsClosed() {
			t.Fatal("SAVE-69 violation: early-renamed file finalized while still open")
		}

		p.closes()
		closedAt := time.Now()
		if a.c.commit(fh) != stOK {
			t.Fatalf("commit early.bin failed: %v", a.c.log)
		}
		untilTrue(t, "first post-close walk sees nobody", func() bool {
			e.mu.RLock()
			nobody := !e.who.nobody.IsZero()
			e.mu.RUnlock()
			return nobody
		})
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatalf("early-renamed >=1MiB file finalized %v after close, bypassing w.maybe/whoSettle",
				time.Since(closedAt).Round(time.Millisecond))
		}
		time.Sleep(renameFinalizeIdle + 100*time.Millisecond)
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatalf("early-renamed >=1MiB file finalized %v after close, bypassing SAVE-69 close-and-reopen whoSettle",
				time.Since(closedAt).Round(time.Millisecond))
		}

		// Lower whoSettle so Subcase 1 finishes cleanly without waiting 5 s.
		a.spool.who.settle.Store(int64(testSettle))
		a.spool.whoWake()
		endsSoon(t, e, "early.bin after whoSettle")
		untilTrue(t, "early.bin reaches server intact", func() bool {
			got, ok := a.atName("early.bin")
			return ok && bytes.Equal(got, body)
		})

		// Subcase 2: closed BEFORE rename -> fast-finalizes after post-rename walk,
		// and idleLocked case whoOpen enforces e.who.maybe >= renameFinalizeIdle.
		a.spool.who.settle.Store(int64(smallSpoolFinalizeIdle))
		body2 := patternedPayload(2<<20, 62)
		fh2, e2, p2 := a.begun(k, "closed-maybe.tmp", body2)
		p2.closes()
		if a.c.commit(fh2) != stOK {
			t.Fatalf("commit closed-maybe.tmp failed: %v", a.c.log)
		}
		if !a.c.rename("/closed-maybe.tmp", "/closed-maybe.bin") {
			t.Fatalf("rename closed-maybe.tmp failed: %v", a.c.log)
		}
		untilTrue(t, "post-rename walk confirms nobody on closed-maybe.bin", func() bool {
			e2.mu.RLock()
			ok := e2.fastRenameClosedLocked() && e2.who.looked.After(e2.who.signed)
			e2.mu.RUnlock()
			return ok
		})
		// Even if lastWrite and signed are aged past renameFinalizeIdle, a fresh
		// who.maybe must hold idleLocked false until renameFinalizeIdle passes.
		e2.mu.Lock()
		old := time.Now().Add(-time.Second)
		e2.lastWrite.Store(old)
		e2.who.signed = old
		e2.who.maybe = time.Now()
		premature := e2.idleLocked(usualIdle)
		e2.mu.Unlock()
		if premature {
			t.Fatal("idleLocked case whoOpen bypassed fresh e.who.maybe on closed-before-rename >=1MiB file")
		}
		untilTrue(t, "closed-maybe.bin fast-finalizes after w.maybe window", func() bool {
			got, ok := a.atName("closed-maybe.bin")
			return ok && bytes.Equal(got, body2)
		})
	})
}

// SPEED-5 + remount regression: a remount that empties the open-file table while a
// program has reopened and renamed a >= 1 MiB save must never be mistaken for a
// post-rename closed walk by whoHeard or fastRenameClosedLocked.
func TestSpeed5RemountWalkDoesNotFastFinalizeReopenedSave(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		a.spool.who.settle.Store(int64(smallSpoolFinalizeIdle))

		body := patternedPayload(2<<20, 73)
		fh, e, p := a.begun(k, "remount.tmp", body)
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatalf("commit remount.tmp: %v", a.c.log)
		}
		// Reopen the file and simulate a remount before rename so the open-file table
		// is empty on the new mount when a walk arrives.
		p2 := k.opens(a.fileOf(fh))
		defer p2.closes()
		k.remount(func() time.Duration { return 0 })
		if !a.c.rename("/remount.tmp", "/remount.bin") {
			t.Fatalf("rename remount.tmp: %v", a.c.log)
		}
		// Even if a walk on the new mount observes zero holders after rename, whoHeard
		// must forget the old mount's closed observation and clear fastRename.
		a.spool.whoHeard([]*SpoolEntry{e}, openfiles.Look{Began: time.Now(), Whole: true}, time.Millisecond, a.spool.mountOf(k))
		e.mu.RLock()
		fast := e.rec.fastRename
		seenZero := e.who.seen.IsZero()
		e.mu.RUnlock()
		if fast || !seenZero {
			t.Fatalf("remount walk left stale fastRename=%v seenZero=%v", fast, seenZero)
		}
		time.Sleep(renameFinalizeIdle + 150*time.Millisecond)
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatal("SAVE-69 violation: remount-emptied walk fast-finalized reopened save")
		}
	})
}

// SPEED-5 + SAVE-69 close-reopen-rename-close regression: if a writer closes a
// >= 1 MiB file, reopens it, renames it, and immediately closes it again with
// late WRITEs still in flight, RENAME must detect the open writer before
// returning so fastRename stays false and the full whoSettle window holds.
func TestSpeed5CloseReopenRenameThenCloseDoesNotFastFinalize(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		a.spool.who.settle.Store(int64(smallSpoolFinalizeIdle))

		body := patternedPayload(2<<20, 79)
		fh, e, p := a.begun(k, "reopen.tmp", body[:len(body)/2])
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatalf("commit reopen.tmp: %v", a.c.log)
		}
		// Reopen, rename while open, then immediately close (simulating late-write close).
		p2 := k.opens(a.fileOf(fh))
		if !a.c.rename("/reopen.tmp", "/reopen.bin") {
			t.Fatalf("rename reopen.tmp: %v", a.c.log)
		}
		e.mu.RLock()
		fastAfterRename := e.rec.fastRename
		holdersAfterRename := len(e.who.holders)
		e.mu.RUnlock()
		if fastAfterRename || holdersAfterRename == 0 {
			t.Fatalf("rename missed reopened writer: fastRename=%v holders=%d", fastAfterRename, holdersAfterRename)
		}
		p2.closes()
		time.Sleep(renameFinalizeIdle + 200*time.Millisecond)
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatal("SAVE-69 violation: close-reopen-rename-close finalized inside whoSettle window")
		}
		if _, there := a.atName("reopen.bin"); there {
			t.Fatal("SAVE-69 violation: half file appeared on server during late-write close window")
		}
		a.put(fh, len(body)/2, body[len(body)/2:])
		a.spool.who.settle.Store(int64(testSettle))
		if a.c.commit(fh) != stOK {
			t.Fatalf("final commit reopen.bin: %v", a.c.log)
		}
		endsSoon(t, e, "reopen.bin after final close")
		untilTrue(t, "reopen.bin reaches server whole", func() bool {
			got, ok := a.atName("reopen.bin")
			return ok && bytes.Equal(got, body)
		})
	})
}
