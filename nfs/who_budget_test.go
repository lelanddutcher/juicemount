//go:build linux || darwin

package nfs

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// The one budget of all looks, beside many saves at once.

// fastFirstWait scales smallSpoolFinalizeIdle, whoFirstWait, and whoFirstCap
// proportionally via atomic overrides so tests preserve the exact ordering
// (smallSpoolFinalizeIdle < whoFirstWait < whoFirstWait+1s retry < whoFirstCap)
// without waiting 13–15 s each and without racing an exiting whoLoop goroutine.
func fastFirstWait(t *testing.T) (firstWait, firstCap time.Duration) {
	t.Helper()
	const (
		idle = time.Second
		wait = 2 * time.Second
		capD = 4 * time.Second
	)
	oldIdle := testSmallSpoolFinalizeIdle.Swap(int64(idle))
	oldWait := testWhoFirstWait.Swap(int64(wait))
	oldCap := testWhoFirstCap.Swap(int64(capD))
	t.Cleanup(func() {
		testSmallSpoolFinalizeIdle.Store(oldIdle)
		testWhoFirstWait.Store(oldWait)
		testWhoFirstCap.Store(oldCap)
	})
	return wait, capD
}

// Eight exports are closed in the same moment (stems of one bounce), and their COMMITs ask
// a walk each, at once: whoCommitAsks is 8. A walk takes 80 ms, the longest that
// was measured. A moment later a program begins a new file, flushes its first half and
// pauses with the file open: the fault that SAVE-69 is about. A look must see that program
// before the 45 s of silence are over, or half a file gets its name.
func TestReviewNewSaveIsSeenAfterEightClosesAtOnce(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	var stems []*SpoolEntry
	var programs []*program
	for i := range whoCommitAsks { // the walks of the set-up take no time
		_, e, p := a.begun(k, fmt.Sprintf("stem%d.wav", i), body[:2<<20])
		stems, programs = append(stems, e), append(programs, p)
	}
	k.mu.Lock()
	k.takes = 80 * time.Millisecond
	k.mu.Unlock()
	for _, p := range programs {
		p.closes()
	}
	untilTrue(t, "the short questions find the files closed", func() bool {
		for _, e := range stems {
			if _, s := whoOf(e); s.left.IsZero() {
				return false
			}
		}
		return true
	})
	time.Sleep(300 * time.Millisecond) // the goroutine's own walk after that is over
	var asks []*commitAsk
	for _, e := range stems { // eight COMMITs within a millisecond
		asks = append(asks, e.askAtCommit())
	}
	walked := 0
	for _, q := range asks {
		if q != nil {
			q.closedNow(a.spool)
			walked++
		}
	}
	before, _ := k.counts()
	t.Logf("%d of %d COMMITs asked a walk; %d walks so far", walked, len(asks), before)

	stop := a.teammateSees("next.mov", body)
	fh := a.created("next.mov")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, body[:testHalf]) // the flush; the program is silent from here on, with the file open
	e := a.save("next.mov")
	began := time.Now()
	for time.Since(began) < firstCap+time.Second && !e.IsClosed() {
		if _, st := whoOf(e); !st.seen.IsZero() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	silentFor(e, usualIdle)
	a.spool.sweepOnce(usualIdle)
	says, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("%v after the flush: %d walks since the COMMITs; the answer about the new save is %d, a program was seen: %v",
		time.Since(began).Round(100*time.Millisecond), after-before, says, !state.seen.IsZero())
	if state.seen.IsZero() {
		t.Errorf("no look saw the program of the new save in %v: the looks wait for the walks of the COMMITs to be paid for", time.Since(began).Round(100*time.Millisecond))
	}
	if e.IsClosed() {
		t.Errorf("the save ended while its program has the file open, with %d of %d bytes", testHalf, testLarge)
	}
	time.Sleep(300 * time.Millisecond)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw a file of %v bytes", seen)
	}
	_ = p
}

// A copy of many files runs beside an export: each new file of 1 MiB wants one look,
// so the looks have used up their share. A program that runs on closes its export meanwhile.
// The goroutine's short question finds the close first, as it does when the last WRITEs take
// longer than a second, and the COMMIT of the close needs a walk. That COMMIT must count as
// the one of a close, and the save must end without the 45 s of silence.
func TestReviewCloseCountsWhileManyFilesArrive(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	k.takes = 28 * time.Millisecond // the Studio, 12-28: 25 walks and 531 short questions in 705 ms
	k.exactTook = true
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body)
	n := 0
	clip := func() { // one file of the copy: written in one piece, by a program that no look sees
		f := a.created(fmt.Sprintf("clip%03d.bin", n))
		a.committed(f, 0, body[:whoFirstBytes])
		n++
		time.Sleep(100 * time.Millisecond)
	}
	for began := time.Now(); time.Since(began) < 1500*time.Millisecond; {
		clip()
	}
	p.closes() // the export is done; its program runs on
	for began := time.Now(); ; clip() {
		if _, s := whoOf(e); !s.left.IsZero() {
			break
		}
		if time.Since(began) > 5*time.Second {
			t.Fatal("no question found the file closed")
		}
	}
	walks, _ := k.counts()
	a.c.commit(fh) // the COMMIT of the close
	_, s := whoOf(e)
	t.Logf("%d files of the copy, %d walks before the COMMIT of the close; of a close: %v", n, walks, s.ofClose)
	if !s.ofClose {
		t.Errorf("the COMMIT of the close counts as a flush: the save can end only by silence now")
	}
	closeLimit := 12 * time.Second
	if raceEnabled {
		closeLimit = 20 * time.Second // still well below the 45 s silence fallback
	}
	for began := time.Now(); !e.IsClosed(); clip() {
		if time.Since(began) > closeLimit {
			says, state := whoOf(e)
			t.Fatalf("%v after its close the save has not ended; the answer is %d, of a close %v, nobody %v, sure %v",
				closeLimit, says, state.ofClose, !state.nobody.IsZero(), !state.sure.IsZero())
		}
	}
}

// The log says once that macOS keeps files secret, and names one program. A program
// that has no such file on any Mac so far (cp here) shows up with one later: the only sign that
// the rule skips something new. The log must name it.
func TestReviewSecretLogNamesALaterProgram(t *testing.T) {
	var lines questionLog
	if err := jmlog.Init(jmlog.Config{Stderr: &lines}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) }()
	e := closedSave()
	now := time.Now()
	agents := []openfiles.Holder{{PID: 500, FD: 7, Program: "routined"}, {PID: 501, FD: 3, Program: "lsd"}}
	e.store.whoHeard([]*SpoolEntry{e}, openfiles.Look{Began: now, Whole: true, Skipped: agents}, 0, e.who.mount)
	later := append(agents[:2:2], openfiles.Holder{PID: 777, FD: 4, Program: "cp"})
	e.store.whoHeard([]*SpoolEntry{e}, openfiles.Look{Began: now.Add(time.Millisecond), Whole: true, Skipped: later}, 0, e.who.mount)
	if !strings.Contains(lines.String(), "routined") {
		t.Fatalf("the log does not name the first program: %q", lines.String())
	}
	if !strings.Contains(lines.String(), `"cp"`) {
		t.Errorf("a new program with a secret file is in no line of the log, and the count of 2 was never corrected to 3:\n%s", lines.String())
	}
}

// The clock of the Mac is set back by one hour (a correction after sleep, a person, a virtual machine). The
// looks were all paid for before that, so a look must be allowed at once.
func TestReviewClockSetBackDoesNotStopTheLooks(t *testing.T) {
	var w whoWatch
	before := time.Now()
	w.pay(10 * time.Millisecond)    // one look; paid for after 1 s
	after := before.Add(-time.Hour) // what time.Now() says after the clock was set back
	if bank := w.bankAt(after.Add(2 * time.Second)); bank < 0 {
		t.Errorf("2 s after the last look, with the clock set back by one hour, the bank is %v: no walk for %v, and no COMMIT asks one",
			bank.Round(time.Millisecond), (-bank * whoShare).Round(time.Second))
	}
}

// With normal 28 ms walks and zero budget debt (bankAt > 0), COMMITs spending their
// whoKeep reserve leave the goroutine's bank negative. A new save between whoFirstBytes
// (1 MiB) and smallSpoolFinalizeBytes (16 MiB) has a 5 s finalize deadline and must be
// seen before that deadline while its program still has it open.
func TestReviewSmallSaveFinalizesDuringKeepAndFirstWait(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)

	// Three stems open and seen while walks are fast; then normal 28 ms walks.
	var stems []*SpoolEntry
	var programs []*program
	for i := range 3 {
		_, e, p := a.begun(k, fmt.Sprintf("stem%d.wav", i), body[:2<<20])
		stems, programs = append(stems, e), append(programs, p)
	}
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.mu.Unlock()
	for _, p := range programs {
		p.closes()
	}
	untilTrue(t, "short questions find the stems closed", func() bool {
		for _, e := range stems {
			if _, s := whoOf(e); s.left.IsZero() {
				return false
			}
		}
		return true
	})
	time.Sleep(300 * time.Millisecond)

	// Four small copy files drain the goroutine down to whoKeep.
	for i := range 4 {
		f := a.created(fmt.Sprintf("copy%d.bin", i))
		a.committed(f, 0, body[:whoFirstBytes])
		time.Sleep(100 * time.Millisecond)
	}
	// Three stem COMMITs spend their reserved whoKeep share, leaving bankAt > 0
	// but the goroutine's bank below zero.
	var asks []*commitAsk
	for _, e := range stems {
		if q := e.askAtCommit(); q != nil {
			asks = append(asks, q)
		}
	}
	for _, q := range asks {
		q.closedNow(a.spool)
	}
	bankAfterCommits := a.spool.who.bankAt(time.Now())
	before, _ := k.counts()
	t.Logf("%d of 3 COMMITs walked at 28 ms; bankAt=%v (goroutine bank=%v)",
		len(asks), bankAfterCommits.Round(time.Millisecond), (bankAfterCommits - whoKeep).Round(time.Millisecond))

	// A program starts a new file, writes/flushes 4 MiB (between 1 MiB and 16 MiB),
	// and pauses with the file open.
	const part = 4 << 20
	stop := a.teammateSees("project.bin", body)
	fh := a.created("project.bin")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, body[:part])
	e := a.save("project.bin")

	began := time.Now()
	for time.Since(began) < firstCap+time.Second && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	says, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("after %v: %d walks ran, seen=%v, closed=%v, says=%d",
		time.Since(began).Round(100*time.Millisecond), after-before, !state.seen.IsZero(), e.IsClosed(), says)
	if state.seen.IsZero() {
		t.Errorf("no look saw the program of the 4 MiB save within %v", firstCap+time.Second)
	}
	if e.IsClosed() {
		t.Errorf("the 4 MiB save finalized while its program still has the file open (%d of %d bytes)", part, testLarge)
	}
	time.Sleep(300 * time.Millisecond)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw %v bytes of a half-written file", seen)
	}
	_ = p
}

// Eight closes at 80 ms followed by a new 4 MiB save (1-16 MiB) that pauses open:
// its first look must run before the 5 s small-file finalize deadline.
func TestReviewSmallSaveFinalizesAfterEightClosesAtOnce(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	var stems []*SpoolEntry
	var programs []*program
	for i := range whoCommitAsks {
		_, e, p := a.begun(k, fmt.Sprintf("stem%d.wav", i), body[:2<<20])
		stems, programs = append(stems, e), append(programs, p)
	}
	k.mu.Lock()
	k.takes = 80 * time.Millisecond
	k.mu.Unlock()
	for _, p := range programs {
		p.closes()
	}
	untilTrue(t, "short questions find the stems closed", func() bool {
		for _, e := range stems {
			if _, s := whoOf(e); s.left.IsZero() {
				return false
			}
		}
		return true
	})
	time.Sleep(300 * time.Millisecond)
	var asks []*commitAsk
	for _, e := range stems {
		if q := e.askAtCommit(); q != nil {
			asks = append(asks, q)
		}
	}
	for _, q := range asks {
		q.closedNow(a.spool)
	}
	before, _ := k.counts()

	const part = 4 << 20
	stop := a.teammateSees("next.mov", body)
	fh := a.created("next.mov")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, body[:part])
	e := a.save("next.mov")

	began := time.Now()
	for time.Since(began) < firstCap+time.Second && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	_, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("after %v: %d walks ran, seen=%v, closed=%v",
		time.Since(began).Round(100*time.Millisecond), after-before, !state.seen.IsZero(), e.IsClosed())
	if state.seen.IsZero() {
		t.Errorf("no look saw the 4 MiB save within %v", firstCap+time.Second)
	}
	if e.IsClosed() {
		t.Errorf("the 4 MiB save finalized at %v while its program still has it open", time.Since(began).Round(100*time.Millisecond))
	}
	time.Sleep(300 * time.Millisecond)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw %v bytes of next.mov while its program has it open", seen)
	}
	_ = p
}

// When walks were previously fast (10 ms -> walkCost() = 30 ms) and then spike to 80 ms,
// concurrent COMMITs must not all walk at once and create tens of seconds of budget debt.
func TestReviewWalkSpikeAdmitsSevenConcurrentCommits(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "short question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	time.Sleep(300 * time.Millisecond)

	// Last walk was fast, so walkCost() is whoWalkGuess (30 ms).
	w := &a.spool.who
	w.walkTook.Store(int64(10 * time.Millisecond))
	w.paid.Store(0)

	// Now walks take 80 ms.
	const takes = 80 * time.Millisecond
	k.mu.Lock()
	k.takes = takes
	k.mu.Unlock()

	before, _ := k.counts()
	var asks []*commitAsk
	for range whoCommitAsks {
		if q := e.askAtCommit(); q != nil {
			asks = append(asks, q)
		}
	}
	for _, q := range asks {
		q.closedNow(a.spool)
	}
	walks, _ := k.counts()
	bank := w.bankAt(time.Now())
	t.Logf("%d of %d COMMITs walked (%d walks), bank=%v (debt=%v)",
		len(asks), whoCommitAsks, walks-before, bank.Round(time.Millisecond), (-bank * whoShare).Round(time.Second))
	if want := int(whoBank/takes) + 1; len(asks) > want {
		t.Errorf("%d COMMITs walked at once (walkCost was 30ms); bank only pays for %d walks of %v", len(asks), want, takes)
	}
	if bank < -2*takes {
		t.Errorf("bank fell to %v (%v of debt), well beyond -2*takes (%v)",
			bank.Round(time.Millisecond), (-bank * whoShare).Round(time.Second), -2*takes)
	}
}

// A short-lived save during debt must not leak w.first across early returns in whoStep
// so that a later save bypasses whoFirstWait and forces an immediate unpaid walk.
func TestReviewStaleFirstWaitBypassesBudget(t *testing.T) {
	firstWait, _ := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	w := &a.spool.who
	w.paid.Store(whoClock(time.Now().Add(whoBank*whoShare + time.Minute)))

	// Save A arrives during debt, sets w.first, then finalizes before whoFirstWait.
	fhA := a.created("short.bin")
	a.committed(fhA, 0, body[:2<<20])
	eA := a.save("short.bin")
	untilTrue(t, "short.bin finalizes before whoFirstWait", func() bool { return eA.IsClosed() })
	// Wait until > whoFirstWait has passed since short.bin arrived, while budget is still in debt.
	time.Sleep(firstWait + 200*time.Millisecond)

	before, _ := k.counts()
	fhB := a.created("later.mov")
	pB := k.opens(a.fileOf(fhB))
	a.committed(fhB, 0, body[:testHalf])
	eB := a.save("later.mov")

	time.Sleep(500 * time.Millisecond)
	after, _ := k.counts()
	_, stateB := whoOf(eB)
	bank := w.bankAt(time.Now())
	t.Logf("after 500 ms for later.mov (bank=%v): walks=%d, seen=%v",
		bank.Round(time.Millisecond), after-before, !stateB.seen.IsZero())
	if after-before > 0 {
		t.Errorf("later.mov forced %d unpaid walk(s) within 500 ms (bypassing whoFirstWait=%v) because w.first leaked from short.bin",
			after-before, firstWait)
	}
	_ = pB
}

// A delayed refund for a walk that never ran must not erase another active walk's booking.
func TestReviewLateRefundErasesActiveBooking(t *testing.T) {
	var w whoWatch
	t1 := time.Now()
	t0 := t1.Add(-3500 * time.Millisecond)
	const bookedA = 30 * time.Millisecond  // 3 s of paid time
	const bookedB = 100 * time.Millisecond // 10 s of paid time

	// Walk A books 30 ms at t0.
	if !w.book(t0, 0, bookedA, false) {
		t.Fatal("walk A could not book")
	}
	// 3.5 s later, Walk B books 100 ms.
	if !w.book(t1, 0, bookedB, false) {
		t.Fatal("walk B could not book")
	}
	bankBeforeRefund := w.bankAt(t1)

	// Walk A never ran its walk (e.g., slow ask() returned nil) and releases its booking.
	w.unbook(bookedA)
	bankAfterRefund := w.bankAt(t1)
	wantBank := whoBank - bookedB
	t.Logf("bank before Walk A unbook: %v; after: %v (expected %v)",
		bankBeforeRefund.Round(time.Millisecond), bankAfterRefund.Round(time.Millisecond), wantBank)
	if bankAfterRefund > wantBank+time.Millisecond {
		t.Errorf("releasing Walk A's %v booking raised bank to %v, erasing part of Walk B's %v booking (want <= %v)",
			bookedA, bankAfterRefund.Round(time.Millisecond), bookedB, wantBank)
	}

	// Same check when Walk B has already settled its cost before Walk A aborts.
	var w2 whoWatch
	if !w2.book(t0, 0, bookedA, false) {
		t.Fatal("walk A could not book in settled case")
	}
	if !w2.book(t1, 0, bookedB, false) {
		t.Fatal("walk B could not book in settled case")
	}
	w2.walked(bookedB, bookedB, true, false)
	w2.unbook(bookedA)
	if got := w2.bankAt(time.Now()); got > wantBank+5*time.Millisecond {
		t.Errorf("releasing Walk A after Walk B settled raised bank to %v (want <= %v)",
			got.Round(time.Millisecond), wantBank)
	}
}

// Three sequential COMMIT walks drain bankAt from whoKeep down to ~8 ms (goroutine bank
// around -92 ms, zero debt). A new 4 MiB save must still be seen within whoFirstWait,
// before its 5 s small-file finalize deadline.
func TestSmallSaveSeenWhenBankAtPositiveBelowWhoKeep(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)

	var stems []*SpoolEntry
	var programs []*program
	for i := range 3 {
		_, e, p := a.begun(k, fmt.Sprintf("seq%d.wav", i), body[:2<<20])
		stems, programs = append(stems, e), append(programs, p)
	}
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.mu.Unlock()
	for _, p := range programs {
		p.closes()
	}
	untilTrue(t, "short questions find the stems closed", func() bool {
		for _, e := range stems {
			if _, s := whoOf(e); s.left.IsZero() {
				return false
			}
		}
		return true
	})
	time.Sleep(300 * time.Millisecond)

	for i := range 4 {
		f := a.created(fmt.Sprintf("copy%d.bin", i))
		a.committed(f, 0, body[:whoFirstBytes])
		time.Sleep(100 * time.Millisecond)
	}
	walked := 0
	for _, e := range stems {
		if q := e.askAtCommit(); q != nil {
			q.closedNow(a.spool)
			walked++
		}
	}
	bankAfter := a.spool.who.bankAt(time.Now())
	t.Logf("%d of 3 sequential COMMITs walked; bankAt=%v (goroutine bank=%v)",
		walked, bankAfter.Round(time.Millisecond), (bankAfter - whoKeep).Round(time.Millisecond))
	if walked != 3 {
		t.Fatalf("expected all 3 sequential COMMITs to walk, got %d", walked)
	}

	const part = 4 << 20
	stop := a.teammateSees("seq-project.bin", body)
	fh := a.created("seq-project.bin")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, body[:part])
	e := a.save("seq-project.bin")

	began := time.Now()
	for time.Since(began) < firstCap+time.Second && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	_, state := whoOf(e)
	if state.seen.IsZero() {
		t.Errorf("no look saw the 4 MiB save within %v", firstCap+time.Second)
	}
	if e.IsClosed() {
		t.Errorf("the 4 MiB save finalized while its program still has it open")
	}
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw %v bytes of a half-written file", seen)
	}
	_ = p
}

// walkCost floors at whoWalkGuess, records completed walks, and ignores fast errors.
func TestWhoWalkCostFloorAndPersistence(t *testing.T) {
	var w whoWatch
	if got := w.walkCost(); got != whoWalkGuess {
		t.Fatalf("initial walkCost = %v, want %v", got, whoWalkGuess)
	}
	w.walkTook.Store(int64(10 * time.Millisecond))
	if got := w.walkCost(); got != whoWalkGuess {
		t.Errorf("walkCost after 10 ms walk = %v, want floor %v", got, whoWalkGuess)
	}
	now := time.Now()
	if !w.book(now, 0, whoWalkGuess, false) {
		t.Fatal("could not book walk")
	}
	const slow = 80 * time.Millisecond
	w.walked(slow, whoWalkGuess, true, false)
	if got := w.walkCost(); got != slow {
		t.Errorf("walkCost after %v completed walk = %v, want %v", slow, got, slow)
	}
	// A fast error (e.g., ErrNoVolume) must not clobber the last completed walk duration.
	if !w.book(now, 0, slow, false) {
		t.Fatal("could not book second walk")
	}
	w.walked(50*time.Microsecond, slow, false, false)
	if got := w.walkCost(); got != slow {
		t.Errorf("walkCost after fast error = %v, want preserved %v", got, slow)
	}
}

// whoSaySecret caps the tracked program names and log entries at whoSecretNames (64).
func TestWhoSaySecretCapsAt64Programs(t *testing.T) {
	var lines questionLog
	if err := jmlog.Init(jmlog.Config{Stderr: &lines}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) }()

	s := &SpoolStore{}
	var skipped []openfiles.Holder
	for i := range whoSecretNames + 20 {
		skipped = append(skipped, openfiles.Holder{PID: int32(1000 + i), FD: 3, Program: fmt.Sprintf("agent%02d", i)})
	}
	s.whoSaySecret(skipped)

	s.who.secretMu.Lock()
	got := len(s.who.secretSaid)
	s.who.secretMu.Unlock()
	if got != whoSecretNames {
		t.Errorf("secretSaid holds %d programs, want cap %d", got, whoSecretNames)
	}
	if n := strings.Count(lines.String(), "of its own programs secret"); n != whoSecretNames {
		t.Errorf("logged %d secret-program lines, want cap %d", n, whoSecretNames)
	}
}

// whoStep clears w.first on every early return when no save awaits a first look,
// and before starting a walk so a subsequent save during debt still waits whoFirstWait.
func TestWhoFirstClearedOnEarlyReturnsAndWalk(t *testing.T) {
	now := time.Now()
	stale := now.Add(-time.Hour)
	newStore := func() (*SpoolStore, *fakeKernel) {
		s := &SpoolStore{}
		k := &fakeKernel{}
		ask := func() OpenFiles { return k }
		s.who.ask.Store(&ask)
		s.who.saves = make(map[*SpoolEntry]struct{})
		return s, k
	}

	// 1. len(saves) == 0 early return.
	s, _ := newStore()
	s.who.first = stale
	s.whoStep(now)
	if !s.who.first.IsZero() {
		t.Errorf("w.first not cleared when saves is empty: %v", s.who.first)
	}

	// 2. left == 0 early return (save closed before whoFirstWait).
	s, _ = newStore()
	closed := &SpoolEntry{store: s, nfsPath: "a.bin", closed: true}
	closed.who = whoState{file: 1, watched: true}
	s.who.saves[closed] = struct{}{}
	s.who.first = stale
	s.whoStep(now)
	if !s.who.first.IsZero() {
		t.Errorf("w.first not cleared when left == 0: %v", s.who.first)
	}

	// 3. len(wants) == 0 && !wantLook early return (save only needs whoAskLater).
	s, _ = newStore()
	later := &SpoolEntry{store: s, nfsPath: "b.bin"}
	later.who = whoState{
		file:    2,
		watched: true,
		looked:  now,
		seen:    now,
		told:    now,
		holders: []openfiles.Holder{{PID: 100, FD: 3, File: 2, Program: "export"}},
	}
	s.who.saves[later] = struct{}{}
	s.who.first = stale
	s.whoStep(now)
	if !s.who.first.IsZero() {
		t.Errorf("w.first not cleared when len(wants) == 0 && !wantLook: %v", s.who.first)
	}

	// 4. !wantLook && !first with wants != nil (short question only).
	s, k := newStore()
	shortOnly := &SpoolEntry{store: s, nfsPath: "c.bin"}
	shortOnly.who = whoState{
		file:    3,
		watched: true,
		mount:   s.mountOf(k),
		looked:  now.Add(-5 * time.Second),
		seen:    now.Add(-5 * time.Second),
		told:    now.Add(-2 * whoPoor),
		holders: []openfiles.Holder{{PID: 101, FD: 3, File: 3, Program: "export"}},
	}
	s.who.saves[shortOnly] = struct{}{}
	s.who.first = stale
	s.whoStep(now)
	if !s.who.first.IsZero() {
		t.Errorf("w.first not cleared when !wantLook with short question: %v", s.who.first)
	}

	// 5. w.first cleared before walking so a later save during debt waits whoFirstWait.
	s, k = newStore()
	s.who.paid.Store(whoClock(now.Add(whoBank*whoShare + time.Minute)))
	e1 := &SpoolEntry{store: s, nfsPath: "first.bin"}
	e1.setEndLocked(2 << 20)
	e1.who = whoState{file: 10, watched: true}
	s.who.saves[e1] = struct{}{}

	s.whoStep(now)
	if s.who.first != now {
		t.Fatalf("w.first = %v, want %v", s.who.first, now)
	}
	tWalk := now.Add(whoFirstWait)
	s.whoStep(tWalk)
	if walks, _ := k.counts(); walks != 1 {
		t.Fatalf("expected 1 forced walk at whoFirstWait, got %d", walks)
	}
	if !s.who.first.IsZero() {
		t.Errorf("w.first was not cleared before walking: %v", s.who.first)
	}
	// A second new save arriving right after must NOT walk immediately.
	e2 := &SpoolEntry{store: s, nfsPath: "second.bin"}
	e2.setEndLocked(2 << 20)
	e2.who = whoState{file: 11, watched: true}
	s.who.saves[e2] = struct{}{}
	tNext := tWalk.Add(100 * time.Millisecond)
	s.whoStep(tNext)
	if walks, _ := k.counts(); walks != 1 {
		t.Errorf("second save walked immediately during debt (walks=%d, want 1)", walks)
	}
	if s.who.first != tNext {
		t.Errorf("w.first for second save = %v, want %v", s.who.first, tNext)
	}
}

// After a remount while the budget is in debt, a previously-seen save must set first = true
// so it receives a forced walk after whoFirstWait rather than starving for the debt duration.
func TestWhoRemountSetsFirstWaitUnderDebt(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{}
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})

	oldMount := s.mountOf(k)
	e := &SpoolEntry{store: s, nfsPath: "remounted.mov"}
	e.setEndLocked(2 << 20)
	e.who = whoState{
		file:    42,
		watched: true,
		mount:   oldMount,
		looked:  now.Add(-5 * time.Second),
		seen:    now.Add(-5 * time.Second),
		told:    now.Add(-2 * whoPoor),
		holders: []openfiles.Holder{{PID: 200, FD: 3, File: 42, Program: "export"}},
	}
	s.who.saves[e] = struct{}{}
	s.who.paid.Store(whoClock(now.Add(whoBank*whoShare + time.Minute)))

	// Remount changes mount number while save still has looked != 0 (so first starts false).
	k.remount(func() time.Duration { return 0 })
	s.whoStep(now)
	if s.who.first != now {
		t.Fatalf("remount during debt did not set w.first: got %v, want %v", s.who.first, now)
	}
	s.whoStep(now.Add(whoFirstWait))
	if walks, _ := k.counts(); walks != 1 {
		t.Errorf("expected 1 forced walk after remount + whoFirstWait, got %d", walks)
	}
}

// whoStep's book call must enforce whoKeep even if a concurrent COMMIT spends the bank
// below whoKeep (while still above 0) after whoStep computed w.bank.
func TestWhoGoroutineBookRespectsWhoKeep(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{}
	// Start with bankAt == whoKeep + 10 ms, so w.bank == +10 ms >= 0 at the top of whoStep.
	s.who.paid.Store(whoClock(now.Add((whoBank - whoKeep - 10*time.Millisecond) * whoShare)))
	ask := func() OpenFiles {
		// Simulate a concurrent COMMIT booking 50 ms, dropping bankAt to whoKeep - 40 ms (> 0, < whoKeep).
		if !s.who.book(time.Now(), 0, 50*time.Millisecond, false) {
			t.Errorf("concurrent COMMIT failed to book")
		}
		return k
	}
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	e := &SpoolEntry{store: s, nfsPath: "copy.bin"}
	e.setEndLocked(whoFirstBytes)
	e.who = whoState{file: 55, watched: true}
	s.who.saves[e] = struct{}{}

	s.whoStep(now)
	if walks, _ := k.counts(); walks != 0 {
		t.Errorf("goroutine walked (%d) when bankAt was below whoKeep (above 0); keep=whoKeep was not enforced", walks)
	}
}

// When a save is waiting on whoFirstWait during debt and less than whoPoll remains,
// whoStep must schedule the next wake at the remaining whoFirstWait, not whoPoll.
func TestWhoFirstWaitSchedulesSoonerThanPoll(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{}
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	s.who.paid.Store(whoClock(now.Add(whoBank*whoShare + time.Minute)))

	e := &SpoolEntry{store: s, nfsPath: "soon.bin"}
	e.setEndLocked(whoFirstBytes)
	e.who = whoState{file: 77, watched: true}
	s.who.saves[e] = struct{}{}

	const remain = 50 * time.Millisecond // well below whoPoll (250 ms)
	s.who.first = now.Add(-whoFirstWait + remain)
	next := s.whoStep(now)
	if next > remain+10*time.Millisecond {
		t.Errorf("whoStep returned next=%v when only %v remained before whoFirstWait (whoPoll=%v)", next, remain, whoPoll)
	}
}

// A save that already passed its close COMMIT (ofClose=true) must not stall behind
// whoKeep when bankAt is still positive: it needs its two settle walks promptly.
func TestWhoClosingSaveDoesNotWaitForWhoKeep(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{}
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	// Leave bankAt at +40 ms (> 0, well below whoKeep = 100 ms).
	s.who.paid.Store(whoClock(now.Add((whoBank - 40*time.Millisecond) * whoShare)))

	e := &SpoolEntry{store: s, nfsPath: "closing.mov", committed: true}
	e.setEndLocked(testLarge)
	e.who = whoState{
		file:    88,
		watched: true,
		mount:   s.mountOf(k),
		looked:  now.Add(-50 * time.Millisecond),
		seen:    now.Add(-2 * time.Second),
		left:    now.Add(-1 * time.Second),
		wrote:   now.Add(-60 * time.Millisecond),
		commit:  now.Add(-20 * time.Millisecond),
		ofClose: true,
	}
	s.who.saves[e] = struct{}{}

	s.whoStep(now)
	if walks, _ := k.counts(); walks != 1 {
		t.Errorf("closing save stalled behind whoKeep with bankAt=+40ms (walks=%d, want 1)", walks)
	}
	if e.who.nobody.IsZero() {
		t.Errorf("closing save did not record first nobody walk")
	}
}

// Race detector stress test on whoWatch + whoSaySecret (>64 programs) + concurrent COMMITs.
func TestReviewBudgetAndSecretLogRaceStress(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	var secret []openfiles.Holder
	for i := range 80 {
		secret = append(secret, openfiles.Holder{PID: int32(500 + i), FD: 3, Program: fmt.Sprintf("agent%02d", i)})
	}
	k.mu.Lock()
	k.secret = secret
	k.takes = 5 * time.Millisecond
	k.mu.Unlock()

	_, e, p := a.begun(k, "race.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "short question sees close", func() bool { _, s := whoOf(e); return !s.left.IsZero() })

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if q := e.askAtCommit(); q != nil {
					q.closedNow(a.spool)
				}
				a.spool.whoSaySecret(secret)
				_ = a.spool.who.bankAt(time.Now())
			}
		}()
	}
	wg.Wait()

	a.spool.who.secretMu.Lock()
	got := len(a.spool.who.secretSaid)
	a.spool.who.secretMu.Unlock()
	if got != whoSecretNames {
		t.Errorf("secretSaid holds %d names, want cap %d", got, whoSecretNames)
	}
}

// --- Budget, coalesced COMMIT walk, and first-look deferral tests ---

// A COMMIT walk settles its booking once (settled = true): it must never unbook a second
// time in its deferred cleanup and erase another active walk's booking.
func TestWhoCommitWalkSettlesBookingOnce(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{takes: 10 * time.Millisecond}
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.walkTook.Store(int64(30 * time.Millisecond))

	e := &SpoolEntry{store: s, nfsPath: "settle.mov", committed: true}
	e.setEndLocked(testLarge)
	e.who = whoState{
		file:   91,
		mount:  s.mountOf(k),
		seen:   now.Add(-2 * time.Second),
		looked: now.Add(-time.Second),
		left:   now.Add(-time.Second),
		wrote:  now.Add(-time.Second),
	}

	// Another walk (e.g., the goroutine) holds an active 50 ms booking in flight.
	const otherBooking = 50 * time.Millisecond
	if !s.who.book(now, 0, otherBooking, false) {
		t.Fatal("could not book concurrent walk")
	}

	q := e.askAtCommit()
	if q == nil {
		t.Fatal("askAtCommit returned nil")
	}
	if !q.closedNow(s) {
		t.Error("expected COMMIT walk to see nobody")
	}
	// Wait for runCommitBatch's deferred cleanup to finish.
	untilTrue(t, "COMMIT walk runner finishes", func() bool {
		return s.who.atCommit.Load() == 0
	})

	if got := time.Duration(s.who.booked.Load()); got != otherBooking {
		t.Errorf("after COMMIT walk settled, active booked=%v, want %v (double-unbook erased another booking)", got, otherBooking)
	}
}

// When the volume is missing (files == nil or ErrNoVolume), whoStep must clear w.first.
func TestWhoFirstClearedWhenVolumeMissing(t *testing.T) {
	now := time.Now()
	stale := now.Add(-time.Hour)

	// 1. ask() returns nil (volume not mounted).
	s := &SpoolStore{}
	askNil := func() OpenFiles { return nil }
	s.who.ask.Store(&askNil)
	s.who.saves = make(map[*SpoolEntry]struct{})
	e := &SpoolEntry{store: s, nfsPath: "gone.bin"}
	e.setEndLocked(2 << 20)
	e.who = whoState{file: 12, watched: true}
	s.who.saves[e] = struct{}{}
	s.who.first = stale

	s.whoStep(now)
	if !s.who.first.IsZero() {
		t.Errorf("w.first not cleared when ask() returned nil: %v", s.who.first)
	}

	// 2. Writers() returns ErrNoVolume.
	s2 := &SpoolStore{}
	k := &fakeKernel{away: true}
	askAway := func() OpenFiles { return k }
	s2.who.ask.Store(&askAway)
	s2.who.saves = make(map[*SpoolEntry]struct{})
	e2 := &SpoolEntry{store: s2, nfsPath: "gone2.bin"}
	e2.setEndLocked(2 << 20)
	e2.who = whoState{file: 13, watched: true}
	s2.who.saves[e2] = struct{}{}
	s2.who.first = now.Add(-whoFirstWait)

	s2.whoStep(now)
	if !s2.who.first.IsZero() {
		t.Errorf("w.first not cleared when Writers() returned ErrNoVolume: %v", s2.who.first)
	}
}

// When a concurrent COMMIT drops the bank below keep after whoStep's initial read and
// causes book() to refuse, whoStep must re-read the bank so it sleeps until the budget
// refills (capped at whoPoll) rather than busy-spinning every 1 ms.
func TestWhoStepRereadsBankAfterRefusedBook(t *testing.T) {
	realNow := time.Now()
	// At realNow, bankAt = whoKeep - 5 ms (so book(time.Now(), whoKeep, ...) refuses).
	// Passing futureNow = realNow + 1 s makes whoStep's initial avail = +5 ms >= 0,
	// reproducing the exact window where avail >= 0 initially but book() then refuses.
	futureNow := realNow.Add(time.Second)
	s := &SpoolStore{}
	k := &fakeKernel{}
	s.who.paid.Store(whoClock(realNow.Add((whoBank - whoKeep + 5*time.Millisecond) * whoShare)))
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	e := &SpoolEntry{store: s, nfsPath: "reread.bin"}
	e.setEndLocked(whoFirstBytes)
	e.who = whoState{file: 56, watched: true}
	s.who.saves[e] = struct{}{}

	next := s.whoStep(futureNow)
	if walks, _ := k.counts(); walks != 0 {
		t.Fatalf("expected 0 walks, got %d", walks)
	}
	if next < whoPoll/2 {
		t.Errorf("whoStep returned next=%v after refused book (want ~%v; stale avail causes 1 ms busy spin)", next, whoPoll)
	}
}

// whoStep yields briefly during the post-COMMIT tail (commitDone) so all coalesced COMMITs
// can finish markCommitted before the goroutine runs a shared settle walk.
func TestWhoStepYieldsDuringCommitTail(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &fakeKernel{}
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	s.who.commitDone = now.Add(-5 * time.Millisecond)

	e := &SpoolEntry{store: s, nfsPath: "tail.mov", committed: true}
	e.setEndLocked(testLarge)
	e.who = whoState{
		file:    57,
		watched: true,
		mount:   s.mountOf(k),
		looked:  now.Add(-50 * time.Millisecond),
		seen:    now.Add(-2 * time.Second),
		left:    now.Add(-time.Second),
		wrote:   now.Add(-60 * time.Millisecond),
		commit:  now.Add(-20 * time.Millisecond),
		ofClose: true,
	}
	s.who.saves[e] = struct{}{}

	next := s.whoStep(now)
	if walks, _ := k.counts(); walks != 0 {
		t.Errorf("whoStep walked (%d) during commitDone tail instead of yielding", walks)
	}
	if next < 10*time.Millisecond || next > whoSoon {
		t.Errorf("whoStep returned next=%v during commitDone tail, want ~15ms", next)
	}
}

// Forced first walks charge at most the positive settled bank, never deepening debt below 0
// and never forgiving pre-existing debt.
func TestWhoForcedWalkDoesNotDeepenOrForgiveDebt(t *testing.T) {
	now := time.Now()

	// 1. Positive bank (+10 ms) smaller than walk (80 ms): bank stops at 0, no debt.
	var w1 whoWatch
	w1.paid.Store(whoClock(now.Add((whoBank - 10*time.Millisecond) * whoShare)))
	if !w1.book(now, whoKeep, whoWalkGuess, true) {
		t.Fatal("forced book failed")
	}
	w1.walked(80*time.Millisecond, whoWalkGuess, true, true)
	if got := w1.bankAt(time.Now()); got < -time.Millisecond || got > 5*time.Millisecond {
		t.Errorf("forced walk with +10 ms bank left bankAt=%v, want ~0 (no debt)", got)
	}

	// 2. Positive bank (+100 ms) larger than walk (28 ms): full 28 ms is charged.
	var w2 whoWatch
	w2.paid.Store(whoClock(now.Add((whoBank - 100*time.Millisecond) * whoShare)))
	if !w2.book(now, whoKeep, whoWalkGuess, true) {
		t.Fatal("forced book failed")
	}
	w2.walked(28*time.Millisecond, whoWalkGuess, true, true)
	if got := w2.bankAt(time.Now()); got < 65*time.Millisecond || got > 78*time.Millisecond {
		t.Errorf("forced walk with +100 ms bank left bankAt=%v, want ~72 ms", got)
	}

	// 3. Pre-existing debt (-500 ms = 50 s debt): forced 80 ms walk neither deepens nor forgives it.
	var w3 whoWatch
	w3.paid.Store(whoClock(now.Add(whoBank*whoShare + 50*time.Second)))
	if !w3.book(now, whoKeep, whoWalkGuess, true) {
		t.Fatal("forced book failed")
	}
	w3.walked(80*time.Millisecond, whoWalkGuess, true, true)
	if got := w3.bankAt(time.Now()); got < -510*time.Millisecond || got > -490*time.Millisecond {
		t.Errorf("forced walk under -500 ms debt left bankAt=%v, want ~-500 ms (neither deepened nor forgiven)", got)
	}
}

// A 1–16 MiB save awaiting its first open-file look defers the 5 s small-file silence
// finalize until the first look answers, bounded by whoFirstCap so a broken walker cannot
// hang a save.
func TestWhoSmallSaveDefersUntilFirstLookCapped(t *testing.T) {
	s := &SpoolStore{}
	ask := func() OpenFiles { return &fakeKernel{} }
	s.who.ask.Store(&ask)
	e := &SpoolEntry{store: s, nfsPath: "project.bin", committed: true}
	e.setEndLocked(4 << 20)
	e.who = whoState{file: 71}

	const idle = 30 * time.Second
	// Silent for 6 s (> 5 s small-file idle) while still awaiting first look: deferred.
	e.lastWrite.Store(time.Now().Add(-smallSpoolFinalizeIdle - time.Second))
	e.mu.Lock()
	if e.idleLocked(idle) {
		t.Error("4 MiB save finalized at 6 s while still awaiting its first open-file look")
	}
	// Past whoFirstCap (broken/stuck walker): cap lets it finalize.
	e.lastWrite.Store(time.Now().Add(-whoFirstCap - time.Second))
	if !e.idleLocked(idle) {
		t.Errorf("4 MiB save hung past whoFirstCap (%v) with no first look", whoFirstCap)
	}
	// Once a first look has answered (looked != 0), 6 s of silence finalizes normally.
	e.lastWrite.Store(time.Now().Add(-smallSpoolFinalizeIdle - time.Second))
	e.who.looked = time.Now()
	if !e.idleLocked(idle) {
		t.Error("4 MiB save did not finalize at 6 s after its first look had answered")
	}
	e.mu.Unlock()
}

// failingOnceKernel fails Writers() once when armed, then delegates to fakeKernel.
type failingOnceKernel struct {
	*fakeKernel
	armed atomic.Bool
	err   error
}

func (k *failingOnceKernel) Writers() (openfiles.Look, error) {
	if k.armed.CompareAndSwap(true, false) {
		return openfiles.Look{Began: time.Now()}, k.err
	}
	return k.fakeKernel.Writers()
}

// A failed forced first walk preserves w.first so the retry right after the
// 1 s pause forces immediately instead of restarting whoFirstWait from zero.
func TestWhoFailedWalkPreservesFirstWait(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	k := &failingOnceKernel{
		fakeKernel: &fakeKernel{},
		err:        errors.New("openfiles: kernel did not list programs"),
	}
	k.armed.Store(true)
	ask := func() OpenFiles { return k }
	s.who.ask.Store(&ask)
	s.who.saves = make(map[*SpoolEntry]struct{})
	s.who.paid.Store(whoClock(now.Add(whoBank*whoShare + time.Minute)))

	e := &SpoolEntry{store: s, nfsPath: "retry.bin"}
	e.setEndLocked(4 << 20)
	e.who = whoState{file: 81, watched: true}
	s.who.saves[e] = struct{}{}

	// First call records w.first = now.
	s.whoStep(now)
	if s.who.first != now {
		t.Fatalf("w.first = %v, want %v", s.who.first, now)
	}
	// At now + whoFirstWait, the forced walk fails; w.first must be preserved.
	tFail := now.Add(whoFirstWait)
	s.whoStep(tFail)
	if s.who.first != now {
		t.Fatalf("w.first after failed walk = %v, want preserved %v", s.who.first, now)
	}
	// Right after the 1 s pause, the retry must run immediately (not wait another whoFirstWait).
	s.whoStep(tFail.Add(time.Second))
	if walks, _ := k.counts(); walks != 1 { // fakeKernel counts only the successful retry
		t.Errorf("retry did not run immediately after 1 s pause (successful walks=%d, want 1)", walks)
	}
}

// A program creates an 8 MiB file, flushes 4 MiB and pauses open while the budget is in
// debt. The forced first walk fails once, and the kernel is healthy 1 s later. The retry
// must run immediately and hold the save open past whoFirstCap.
func TestSecondFailedFirstWalkThenHealthy(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.mu.Unlock()
	// Put the budget 45 s in debt so both the first walk and its retry depend on whoFirstWait.
	a.spool.who.paid.Store(whoClock(time.Now().Add(whoBank*whoShare + 45*time.Second)))

	const part = 4 << 20
	whole := body[:2*part]
	stop := a.teammateSees("project.bin", whole)
	fh := a.created("project.bin")
	p := k.opens(a.fileOf(fh))
	fk := &failingOnceKernel{
		fakeKernel: k,
		err:        errors.New("openfiles: the kernel does not list its programs"),
	}
	fk.armed.Store(true)
	a.spool.SetOpenFiles(func() OpenFiles { return fk })

	a.committed(fh, 0, whole[:part])
	e := a.save("project.bin")
	began := time.Now()
	for time.Since(began) < firstCap+2*time.Second && !e.IsClosed() {
		time.Sleep(50 * time.Millisecond)
	}
	says, state := whoOf(e)
	open, _ := k.Holds(p.h)
	t.Logf("%v after flush: open=%v seen=%v says=%d closed=%v",
		time.Since(began).Round(100*time.Millisecond), open, !state.seen.IsZero(), says, e.IsClosed())
	if state.seen.IsZero() {
		t.Errorf("retry walk after failed first walk never saw the open program")
	}
	if e.IsClosed() {
		t.Errorf("the save ended with %d of %d bytes while its program has the file open", part, len(whole))
	}
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw project.bin with %v bytes", seen)
	}
}

// A reopened 1–16 MiB file whose COMMIT gets no walk (debt) must clear
// e.who.looked so the goroutine walks for it and holds it open instead of finalizing half-written.
func TestWhoReopenedFileWhenCommitWalkRefused(t *testing.T) {
	_, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	const part = 2 << 20
	whole := body[:4*part]
	stop := a.teammateSees("reopen.bin", whole)
	fh := a.created("reopen.bin")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, whole[:part])
	e := a.save("reopen.bin")
	untilTrue(t, "first look sees program", func() bool { says, _ := whoOf(e); return says == whoOpen })

	p.closes() // closes without a change: no COMMIT
	untilTrue(t, "short question finds file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })

	// Drain budget into 45 s debt so the reopen's COMMIT gets no walk.
	a.spool.who.paid.Store(whoClock(time.Now().Add(whoBank*whoShare + 45*time.Second)))
	p2 := k.opens(a.fileOf(fh))
	a.committed(fh, part, whole[part:2*part])

	began := time.Now()
	for time.Since(began) < firstCap+2*time.Second && !e.IsClosed() {
		time.Sleep(50 * time.Millisecond)
	}
	says, state := whoOf(e)
	open, _ := k.Holds(p2.h)
	t.Logf("%v after reopen flush: open=%v holders=%d says=%d closed=%v",
		time.Since(began).Round(100*time.Millisecond), open, len(state.holders), says, e.IsClosed())
	if len(state.holders) == 0 {
		t.Errorf("goroutine did not rediscover reopened program after COMMIT walk was refused")
	}
	if e.IsClosed() {
		t.Errorf("reopened file ended with %d of %d bytes while its program has it open", 2*part, len(whole))
	}
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw reopen.bin with %v bytes", seen)
	}
}

// Two exports close at once while the first COMMIT's 28 ms walk runs; the second COMMIT
// arrives in flight and coalesces onto a follow-up walk instead of waiting 45 s.
func TestSecondTwoFilesCloseAtOnce(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	// Give two sequential 28 ms walks enough wall-clock headroom on loaded CI VMs
	// without relaxing coalescing or the 10 s close bound (vs 45 s silence).
	whoCommitWait = 500 * time.Millisecond
	c2 := a.dial()
	body := patternedPayload(testLarge, 1)
	fa, ea, pa := a.begun(k, "a.mov", body)
	fb, eb, pb := a.begun(k, "b.mov", body)
	pa.closes()
	pb.closes()
	untilTrue(t, "short questions find both closes and a walk follows", func() bool {
		_, sa := whoOf(ea)
		_, sb := whoOf(eb)
		return !sa.left.IsZero() && !sb.left.IsZero() && !sa.looked.Before(sa.left) && !sb.looked.Before(sb.left)
	})
	time.Sleep(300 * time.Millisecond)
	started := make(chan struct{}, 8)
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.exactTook = true
	k.before = func(int) {
		if a.spool.who.atCommit.Load() > 0 {
			select {
			case started <- struct{}{}:
			default:
			}
		}
	}
	k.mu.Unlock()
	a.spool.who.walkTook.Store(int64(28 * time.Millisecond))
	began := time.Now()
	done := make(chan uint32, 1)
	go func() { done <- c2.commit(fa) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the COMMIT of a.mov asked no walk")
	}
	k.mu.Lock()
	k.before = nil
	k.mu.Unlock()
	stB := a.c.commit(fb) // arrives while the walk for a.mov runs
	if stA := <-done; stA != stOK || stB != stOK {
		t.Fatalf("COMMIT: %d %d", stA, stB)
	}
	_, sa := whoOf(ea)
	_, sb := whoOf(eb)
	var endA, endB time.Duration
	for time.Since(began) < 15*time.Second && (endA == 0 || endB == 0) {
		if endA == 0 && ea.IsClosed() {
			endA = time.Since(began)
		}
		if endB == 0 && eb.IsClosed() {
			endB = time.Since(began)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("ofClose: a.mov=%v b.mov=%v; commitLate=%d; ended: a.mov=%v b.mov=%v",
		sa.ofClose, sb.ofClose, a.spool.who.commitLate.Load(), endA.Round(100*time.Millisecond), endB.Round(100*time.Millisecond))
	if !sb.ofClose {
		t.Errorf("the COMMIT of the close of b.mov counts as a flush")
	}
	if a.spool.who.commitLate.Load() != 0 {
		t.Errorf("%d COMMITs waited in vain", a.spool.who.commitLate.Load())
	}
	if endB == 0 || endB > 10*time.Second {
		t.Errorf("b.mov did not end within 10 s of its close: %v", endB.Round(100*time.Millisecond))
	}
}

// Eight stems of one bounce close simultaneously. Concurrent COMMITs coalesce onto one
// shared follow-up walk so all eight closes are recognized promptly with ~2 walks total
// and zero late COMMITs.
func TestSecondEightStemsCloseAtOnce(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	whoCommitWait = 500 * time.Millisecond
	body := patternedPayload(testLarge, 1)
	const n = 8
	var fhs [][]byte
	var stems []*SpoolEntry
	var programs []*program
	var clients []*macClient
	for i := range n {
		fh, e, p := a.begun(k, fmt.Sprintf("stem%d.wav", i), body[:20<<20])
		fhs, stems, programs, clients = append(fhs, fh), append(stems, e), append(programs, p), append(clients, a.dial())
	}
	for _, p := range programs {
		p.closes()
	}
	untilTrue(t, "short questions find the closes and a walk follows", func() bool {
		for _, e := range stems {
			if _, s := whoOf(e); s.left.IsZero() || s.looked.Before(s.left) {
				return false
			}
		}
		return true
	})
	time.Sleep(2 * time.Second) // bank is full again
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.exactTook = true
	k.mu.Unlock()
	a.spool.who.walkTook.Store(int64(28 * time.Millisecond))
	before, _ := k.counts()
	began := time.Now()
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st := clients[i].commit(fhs[i]); st != stOK {
				t.Errorf("COMMIT %d: %d", i, st)
			}
		}()
	}
	wg.Wait()
	ofClose := 0
	for _, e := range stems {
		if _, s := whoOf(e); s.ofClose {
			ofClose++
		}
	}
	after, _ := k.counts()
	t.Logf("%d of %d COMMITs count as of a close; %d walks in %v; commitLate=%d; bankAt=%v",
		ofClose, n, after-before, time.Since(began).Round(time.Millisecond),
		a.spool.who.commitLate.Load(), a.spool.who.bankAt(time.Now()).Round(time.Millisecond))
	if ofClose < n {
		t.Errorf("only %d of %d stems counted as of a close", ofClose, n)
	}
	if a.spool.who.commitLate.Load() != 0 {
		t.Errorf("%d COMMITs waited %v in vain", a.spool.who.commitLate.Load(), whoCommitWait)
	}
	ended := make([]time.Duration, n)
	for left := n; left > 0 && time.Since(began) < 15*time.Second; time.Sleep(50 * time.Millisecond) {
		for i, e := range stems {
			if ended[i] == 0 && e.IsClosed() {
				ended[i] = time.Since(began).Round(100 * time.Millisecond)
				left--
			}
		}
	}
	late := 0
	for _, d := range ended {
		if d == 0 || d > 10*time.Second {
			late++
		}
	}
	t.Logf("the stems ended after %v", ended)
	if late != 0 {
		t.Errorf("%d of %d stems did not end within 10 s of their close", late, n)
	}
}

// When a walk takes 60 ms (> half of the 100 ms COMMIT wait), a second concurrent COMMIT
// cannot get a follow-up walk answer in time: it returns immediately as a flush without
// timing out or triggering the 10 s commitRest, so a third file closing later still counts
// as of a close.
func TestSlowWalkConcurrentCommitSkipsCoalesceWithoutRest(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	whoCommitWait = 100 * time.Millisecond
	c2 := a.dial()
	body := patternedPayload(testLarge, 1)
	fa, ea, pa := a.begun(k, "a.mov", body)
	fb, eb, pb := a.begun(k, "b.mov", body)
	fc, ec, pc := a.begun(k, "c.mov", body)
	pa.closes()
	pb.closes()
	pc.closes()
	untilTrue(t, "short questions find the closes and a walk follows", func() bool {
		for _, e := range []*SpoolEntry{ea, eb, ec} {
			if _, s := whoOf(e); s.left.IsZero() || s.looked.Before(s.left) {
				return false
			}
		}
		return true
	})
	time.Sleep(2 * time.Second)
	const takes = 60 * time.Millisecond
	started := make(chan struct{}, 8)
	k.mu.Lock()
	k.takes = takes
	k.exactTook = true
	k.before = func(int) {
		if a.spool.who.atCommit.Load() > 0 {
			select {
			case started <- struct{}{}:
			default:
			}
		}
	}
	k.mu.Unlock()
	w := &a.spool.who
	w.walkTook.Store(int64(takes))

	done := make(chan uint32, 1)
	go func() { done <- c2.commit(fa) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the COMMIT of a.mov asked no walk")
	}
	k.mu.Lock()
	k.before = nil
	k.mu.Unlock()
	tB := time.Now()
	stB := a.c.commit(fb)
	tookB := time.Since(tB)
	if stA := <-done; stA != stOK || stB != stOK {
		t.Fatalf("COMMIT: %d %d", stA, stB)
	}
	_, sa := whoOf(ea)
	_, sb := whoOf(eb)
	rest := max(time.Duration(w.commitRest.Load()-whoClock(time.Now())), 0)
	t.Logf("a.mov ofClose=%v; b.mov took=%v ofClose=%v; commitLate=%d rest=%v",
		sa.ofClose, tookB.Round(time.Millisecond), sb.ofClose, w.commitLate.Load(), rest.Round(100*time.Millisecond))
	if !sa.ofClose {
		t.Errorf("a.mov should count as of a close")
	}
	if tookB >= whoCommitWait/2 {
		t.Errorf("b.mov waited %v instead of returning immediately as a flush", tookB.Round(time.Millisecond))
	}
	if w.commitLate.Load() != 0 {
		t.Errorf("%d COMMITs waited %v in vain (rest=%v)", w.commitLate.Load(), whoCommitWait, rest.Round(100*time.Millisecond))
	}
	if rest > 0 {
		t.Errorf("commitRest was triggered for %v after skipping an infeasible follow-up walk", rest.Round(100*time.Millisecond))
	}

	// A third file closing shortly after must still count as of a close (no 10 s rest).
	// Wait briefly past commitDone and until bank is non-negative (bounded well under
	// whoCommitRest = 10 s) so background settle walks for a.mov/b.mov cannot dip bank < 0.
	time.Sleep(100 * time.Millisecond)
	for dl := time.Now().Add(2 * time.Second); w.bankAt(time.Now()) < 0 && time.Now().Before(dl); {
		time.Sleep(20 * time.Millisecond)
	}
	if a.c.commit(fc) != stOK {
		t.Fatal(a.c.log)
	}
	_, sc := whoOf(ec)
	if !sc.ofClose {
		t.Errorf("c.mov counted as a flush after b.mov skipped coalesce (bank=%v)", w.bankAt(time.Now()).Round(time.Millisecond))
	}
}

// A program reopens its file, writes, and flushes while a goroutine walk for another file
// is already running and COMMIT walks are in rest. The refused COMMIT's whoNeedLook must
// advance e.who.since so the in-flight walk (which began before reopen) cannot mark the
// save as looked and allow it to finalize half-written.
func TestWhoReopenDuringInFlightWalkRest(t *testing.T) {
	firstWait, firstCap := fastFirstWait(t)
	a := pauseApp(t, true)
	k := a.withKernel()
	whoCommitWait = 100 * time.Millisecond
	body := patternedPayload(testLarge, 1)
	const part = 2 << 20
	whole := body[:4*part]
	stop := a.teammateSees("project.bin", whole)
	fh := a.created("project.bin")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, whole[:part])
	e := a.save("project.bin")
	untilTrue(t, "a look sees project.bin", func() bool { says, _ := whoOf(e); return says == whoOpen })

	p.closes() // closes without a change: no COMMIT
	untilTrue(t, "short question found project.bin closed and walk followed", func() bool {
		_, s := whoOf(e)
		return !s.left.IsZero() && !s.looked.Before(s.left)
	})

	started := make(chan time.Time, 8)
	k.mu.Lock()
	k.takes = 80 * time.Millisecond
	k.before = func(int) {
		select {
		case started <- time.Now():
		default:
		}
	}
	k.mu.Unlock()
	w := &a.spool.who
	w.commitRest.Store(whoClock(time.Now().Add(whoCommitRest)))

	// Trigger a goroutine walk for another file; reopen and flush project.bin while that walk runs.
	fo := a.created("other.bin")
	a.put(fo, 0, body[:whoFirstBytes])
	select {
	case <-started:
	case <-time.After(firstWait + 3*time.Second):
		t.Fatal("the goroutine began no walk for other.bin")
	}

	p2 := k.opens(a.fileOf(fh))
	a.committed(fh, part, whole[part:2*part])

	began := time.Now()
	for time.Since(began) < firstCap+2*time.Second && !e.IsClosed() {
		time.Sleep(50 * time.Millisecond)
	}
	says, state := whoOf(e)
	open, _ := k.Holds(p2.h)
	t.Logf("%v after flush: open=%v holders=%d says=%d closed=%v",
		time.Since(began).Round(100*time.Millisecond), open, len(state.holders), says, e.IsClosed())
	if len(state.holders) == 0 {
		t.Errorf("no walk after the refused COMMIT saw the reopened program")
	}
	if e.IsClosed() {
		t.Errorf("project.bin ended with %d of %d bytes while its program has it open", 2*part, len(whole))
	}
	time.Sleep(300 * time.Millisecond)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw project.bin with %v bytes", seen)
	}
}

// Verify whoNeedLook triggers on commitRest and atCommit cap refusals (updating since),
// and whoAwaitsFirstLookLocked stays false for hidden-user or sub-1 MiB saves.
func TestWhoNeedLookRefusalsAndFirstLookGuards(t *testing.T) {
	now := time.Now()
	s := &SpoolStore{}
	ask := func() OpenFiles { return &fakeKernel{} }
	s.who.ask.Store(&ask)

	makeEntry := func(name string, size int64, hidden bool) *SpoolEntry {
		e := &SpoolEntry{store: s, nfsPath: name}
		e.setEndLocked(size)
		e.who = whoState{
			file:   100,
			hidden: hidden,
			seen:   now.Add(-2 * time.Second),
			looked: now.Add(-time.Second),
			since:  now.Add(-2 * time.Second),
		}
		return e
	}

	// 1. Refusal during commitRest clears looked and advances since.
	eRest := makeEntry("rest.bin", 2<<20, false)
	s.who.commitRest.Store(whoClock(now.Add(whoCommitRest)))
	if q := eRest.askAtCommit(); q != nil {
		t.Fatal("expected nil askAtCommit during commitRest")
	}
	if _, st := whoOf(eRest); !st.looked.IsZero() || !st.since.After(now.Add(-time.Second)) {
		t.Errorf("commitRest refusal did not clear looked and advance since: looked=%v since=%v", st.looked, st.since)
	}
	s.who.commitRest.Store(0)

	// 2. Refusal at whoCommitAsks cap clears looked and advances since.
	eCap := makeEntry("cap.bin", 2<<20, false)
	s.who.atCommit.Store(whoCommitAsks)
	if q := eCap.askAtCommit(); q != nil {
		t.Fatal("expected nil askAtCommit at whoCommitAsks cap")
	}
	if _, st := whoOf(eCap); !st.looked.IsZero() || !st.since.After(now.Add(-time.Second)) {
		t.Errorf("atCommit cap refusal did not clear looked and advance since: looked=%v since=%v", st.looked, st.since)
	}
	s.who.atCommit.Store(0)

	// 3. Hidden-user and sub-1 MiB saves never defer small-file finalize awaiting first look.
	eHidden := makeEntry("hidden.bin", 4<<20, true)
	eHidden.who.looked = time.Time{}
	eHidden.mu.Lock()
	if eHidden.whoAwaitsFirstLookLocked() {
		t.Error("hidden-user save must not await first look")
	}
	eHidden.mu.Unlock()

	eSmall := makeEntry("tiny.bin", whoFirstBytes-1, false)
	eSmall.who.looked = time.Time{}
	eSmall.mu.Lock()
	if eSmall.whoAwaitsFirstLookLocked() {
		t.Error("sub-1 MiB save must not await first look")
	}
	eSmall.mu.Unlock()
}

// A copy of 1 MiB files runs beside an open export; CPU must stay <= 1.5 % and bank >= 0,
// then export.mov's close COMMIT must be recognized and a reopened project.bin must stay
// open past 5 s.
func runSecondLongCopy(t *testing.T, takes, copyFor time.Duration, startLowBank bool) {
	a := pauseApp(t, true)
	k := a.withKernel()
	whoCommitWait = 100 * time.Millisecond
	body := patternedPayload(testLarge, 1)
	fx, ex, px := a.begun(k, "export.mov", body)
	k.mu.Lock()
	k.takes = takes
	k.mu.Unlock()
	if startLowBank {
		// Start near the bottom of the positive bank so any positive debt drift surfaces quickly.
		a.spool.who.paid.Store(whoClock(time.Now().Add((whoBank - 5*time.Millisecond) * whoShare)))
	}
	start := time.Now()
	n := 0
	var warm, base time.Duration
	for time.Since(start) < copyFor {
		f := a.created(fmt.Sprintf("clip%04d.bin", n))
		a.committed(f, 0, body[:whoFirstBytes])
		n++
		time.Sleep(250 * time.Millisecond)
		if warm == 0 && time.Since(start) > 3*time.Second {
			warm = time.Since(start)
			_, _, base, _ = a.spool.WhoCost()
		}
	}
	looks, _, spent, _ := a.spool.WhoCost()
	share := 0.0
	if warm != 0 {
		share = 100 * float64(spent-base) / float64(time.Since(start)-warm)
	}
	bank := a.spool.who.bankAt(time.Now())
	t.Logf("copy: %d files in %v, %d walks; share=%.2f %%, bankAt=%v",
		n, time.Since(start).Round(time.Second), looks, share, bank.Round(time.Millisecond))
	if share > 1.5 {
		t.Errorf("looks took %.2f %% of the time during copy, more than 1.5 %%", share)
	}
	if bank < 0 {
		t.Errorf("after copy the budget is %v in debt (%v without COMMIT walks)",
			(-bank).Round(time.Millisecond), (-bank * whoShare).Round(time.Second))
	}
	untilTrue(t, "files of the copy were looked at", func() bool {
		a.spool.who.mu.Lock()
		defer a.spool.who.mu.Unlock()
		for e := range a.spool.who.saves {
			if _, s := whoOf(e); s.looked.IsZero() {
				return false
			}
		}
		return true
	})

	// 1. Export closes; its COMMIT needs a walk and must count as a close.
	px.closes()
	untilTrue(t, "short question found export closed", func() bool { _, s := whoOf(ex); return !s.left.IsZero() })
	if a.c.commit(fx) != stOK {
		t.Fatal(a.c.log)
	}
	_, sx := whoOf(ex)
	if !sx.ofClose {
		t.Errorf("the COMMIT of the close of export.mov counts as a flush (bankAt=%v)",
			a.spool.who.bankAt(time.Now()).Round(time.Millisecond))
	}

	// 2. A file opened a second time after a commitless close must stay open past 5 s.
	const part = 2 << 20
	whole := body[:4*part]
	stop := a.teammateSees("project.bin", whole)
	fh := a.created("project.bin")
	p := k.opens(a.fileOf(fh))
	a.committed(fh, 0, whole[:part])
	e := a.save("project.bin")
	untilTrue(t, "a look sees project.bin", func() bool { says, _ := whoOf(e); return says == whoOpen })
	p.closes()
	untilTrue(t, "short question found project.bin closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	p2 := k.opens(a.fileOf(fh))
	a.committed(fh, part, whole[part:2*part])
	began := time.Now()
	untilTrue(t, "walk rediscovers reopened program", func() bool {
		_, st := whoOf(e)
		return len(st.holders) > 0 || e.IsClosed()
	})
	silentFor(e, smallSpoolFinalizeIdle+time.Second)
	a.spool.sweepOnce(usualIdle)
	says, state := whoOf(e)
	open, _ := k.Holds(p2.h)
	t.Logf("%v after reopen flush: open=%v holders=%d says=%d closed=%v",
		time.Since(began).Round(100*time.Millisecond), open, len(state.holders), says, e.IsClosed())
	if e.IsClosed() {
		t.Errorf("project.bin ended with %d of %d bytes while its program has it open", 2*part, len(whole))
	}
	time.Sleep(300 * time.Millisecond)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw project.bin with %v bytes", seen)
	}
}

func TestSecondLongCopy80(t *testing.T) {
	runSecondLongCopy(t, 80*time.Millisecond, 10*time.Second, false)
}

func TestSecondLongCopy28(t *testing.T) {
	runSecondLongCopy(t, 28*time.Millisecond, 12*time.Second, true)
}

func TestSecondReopenedFileQuietBudget(t *testing.T) {
	runSecondLongCopy(t, 28*time.Millisecond, 0, false)
}

// A batch export closes a file every second while victim.mov's close COMMIT arrives
// needing a walk. Reserving one walk's cost on the closing path must keep the bank
// positive so victim.mov's COMMIT gets a walk and counts as a close.
func TestSecondBurstOfClosesAndOneCommit(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	whoCommitWait = 100 * time.Millisecond
	a.spool.who.settle.Store(int64(whoSettle)) // 5 s, as the app has it
	body := patternedPayload(testLarge, 1)
	fv, ev, pv := a.begun(k, "victim.mov", body)
	k.mu.Lock()
	k.takes = 28 * time.Millisecond
	k.mu.Unlock()
	pv.closes()
	untilTrue(t, "short question found victim.mov closed and a walk followed", func() bool {
		_, s := whoOf(ev)
		return !s.left.IsZero() && !s.looked.Before(s.left)
	})
	start := time.Now()
	closes := 0
	for i := 0; time.Since(start) < 10*time.Second; i++ {
		began := time.Now()
		fh, _, p := a.begun(k, fmt.Sprintf("batch%02d.wav", i), body[:2<<20])
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		closes++
		if d := time.Second - time.Since(began); d > 0 {
			time.Sleep(d)
		}
	}
	walks, _ := k.counts()
	bank := a.spool.who.bankAt(time.Now())
	if a.c.commit(fv) != stOK {
		t.Fatal(a.c.log)
	}
	_, sv := whoOf(ev)
	after, _ := k.counts()
	t.Logf("%d closes in %v, %d walks; bankAt=%v at victim.mov COMMIT; walked=%v ofClose=%v",
		closes, time.Since(start).Round(time.Second), walks, bank.Round(time.Millisecond), after > walks, sv.ofClose)
	if !sv.ofClose {
		t.Errorf("the COMMIT of the close of victim.mov counts as a flush")
	}
}
