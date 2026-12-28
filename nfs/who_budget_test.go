//go:build linux || darwin

package nfs

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// The one budget of all looks, beside many saves at once.

// Eight exports are closed in the same moment (stems of one bounce), and their COMMITs ask
// a walk each, at once: whoCommitAsks is 8. A walk takes 80 ms, the longest that
// was measured. A moment later a program begins a new file, flushes its first half and
// pauses with the file open: the fault that SAVE-69 is about. A look must see that program
// before the 45 s of silence are over, or half a file gets its name.
func TestReviewNewSaveIsSeenAfterEightClosesAtOnce(t *testing.T) {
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
	for time.Since(began) < 47*time.Second && !e.IsClosed() {
		time.Sleep(250 * time.Millisecond)
	}
	a.spool.sweepOnce(usualIdle)
	says, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("%v after the flush: %d walks since the COMMITs; the answer about the new save is %d, a program was seen: %v",
		time.Since(began).Round(time.Second), after-before, says, !state.seen.IsZero())
	if state.seen.IsZero() {
		t.Errorf("no look saw the program of the new save in %v: the looks wait for the walks of the COMMITs to be paid for", time.Since(began).Round(time.Second))
	}
	if e.IsClosed() {
		t.Errorf("the save ended while its program has the file open, with %d of %d bytes", testHalf, testLarge)
	}
	time.Sleep(2 * time.Second)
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
	for began := time.Now(); !e.IsClosed(); clip() {
		if time.Since(began) > 12*time.Second {
			says, state := whoOf(e)
			t.Fatalf("12 s after its close the save has not ended; the answer is %d, of a close %v, nobody %v, sure %v",
				says, state.ofClose, !state.nobody.IsZero(), !state.sure.IsZero())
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
	for time.Since(began) < 8*time.Second && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	says, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("after %v: %d walks ran, seen=%v, closed=%v, says=%d",
		time.Since(began).Round(100*time.Millisecond), after-before, !state.seen.IsZero(), e.IsClosed(), says)
	if state.seen.IsZero() {
		t.Errorf("no look saw the program of the 4 MiB save before its 5 s idle deadline")
	}
	if e.IsClosed() {
		t.Errorf("the 4 MiB save finalized while its program still has the file open (%d of %d bytes)", part, testLarge)
	}
	time.Sleep(time.Second)
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw %v bytes of a half-written file", seen)
	}
	_ = p
}

// Eight closes at 80 ms followed by a new 4 MiB save (1-16 MiB) that pauses open:
// its first look must run before the 5 s small-file finalize deadline.
func TestReviewSmallSaveFinalizesAfterEightClosesAtOnce(t *testing.T) {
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
	for time.Since(began) < 8*time.Second && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	_, state := whoOf(e)
	after, _ := k.counts()
	t.Logf("after %v: %d walks ran, seen=%v, closed=%v",
		time.Since(began).Round(100*time.Millisecond), after-before, !state.seen.IsZero(), e.IsClosed())
	if e.IsClosed() {
		t.Errorf("the 4 MiB save finalized at %v while its program still has it open", time.Since(began).Round(100*time.Millisecond))
	}
	time.Sleep(time.Second)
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
	time.Sleep(6 * time.Second)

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
			after-before, whoFirstWait)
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
	w2.walked(bookedB, bookedB, true)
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
	for time.Since(began) < 6500*time.Millisecond && !e.IsClosed() {
		time.Sleep(100 * time.Millisecond)
	}
	_, state := whoOf(e)
	if state.seen.IsZero() {
		t.Errorf("no look saw the 4 MiB save before its 5 s idle deadline")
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
	w.walked(slow, whoWalkGuess, true)
	if got := w.walkCost(); got != slow {
		t.Errorf("walkCost after %v completed walk = %v, want %v", slow, got, slow)
	}
	// A fast error (e.g., ErrNoVolume) must not clobber the last completed walk duration.
	if !w.book(now, 0, slow, false) {
		t.Fatal("could not book second walk")
	}
	w.walked(50*time.Microsecond, slow, false)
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
