//go:build linux || darwin

package nfs

import (
	"fmt"
	"os"
	"strings"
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
