package nfs

import (
	"container/heap"
	"testing"
	"time"
)

// lineClock is a clock that a test moves.
type lineClock struct{ at time.Time }

func (c *lineClock) now() time.Time { return c.at }

func testLine(max int) (*farLine, *lineClock) {
	c := &lineClock{at: time.Unix(1_800_000_000, 0)}
	l := newFarLine(func() int { return max })
	l.now = c.now
	return l, c
}

func began(t *farTurn) bool {
	select {
	case <-t.ready:
		return true
	default:
		return false
	}
}

func mustEnter(t *testing.T, l *farLine, key *pendingReadKey, n int) *farTurn {
	t.Helper()
	turn, err := l.enter(key, n)
	if err != nil {
		t.Fatalf("enter: %v", err)
	}
	return turn
}

// Eight are under way at first, the rest waits, and each end begins the READ
// that came first.
func TestFarLineBeginsInTheOrderOfArrival(t *testing.T) {
	l, _ := testLine(64)
	var turns []*farTurn
	for range 20 {
		turns = append(turns, mustEnter(t, l, nil, 1000))
	}
	for i, turn := range turns {
		if began(turn) != (i < farWidthStart) {
			t.Fatalf("READ %d: began = %v, want the first %d under way", i, began(turn), farWidthStart)
		}
	}
	if _, running, waiting, _ := l.state(); running != farWidthStart || waiting != 20-farWidthStart {
		t.Fatalf("%d under way and %d in the line", running, waiting)
	}
	for i := 0; i < 20-farWidthStart; i++ {
		turns[i].end(0, nil)
		for j, turn := range turns {
			if began(turn) != (j <= farWidthStart+i) {
				t.Fatalf("after %d ends READ %d: began = %v", i+1, j, began(turn))
			}
		}
	}
}

// A READ that arrives while others wait goes behind them, also when a place is
// free at that moment (the line has just become wider): the order stays that of
// arrival.
func TestFarLineNewReadGoesBehindTheWaiters(t *testing.T) {
	l, _ := testLine(64)
	var turns []*farTurn
	for range farWidthStart + 2 {
		turns = append(turns, mustEnter(t, l, nil, 1))
	}
	l.mu.Lock()
	l.width = farWidthStart + 4
	l.mu.Unlock()
	late := mustEnter(t, l, nil, 1)
	if began(late) {
		t.Fatal("the new READ began before the two that waited")
	}
	turns[0].end(0, nil)
	if !began(turns[farWidthStart]) || !began(turns[farWidthStart+1]) || !began(late) {
		t.Fatal("after the next end the waiters and the new READ are not all under way")
	}
}

// A READ that leaves the line takes no place, and its end gives none away.
func TestFarLineReadThatLeavesTakesNoPlace(t *testing.T) {
	l, _ := testLine(64)
	var turns []*farTurn
	for range farWidthStart + 2 {
		turns = append(turns, mustEnter(t, l, nil, 5000))
	}
	gone := make(chan struct{})
	close(gone)
	if turns[farWidthStart].wait(gone, nil) {
		t.Fatal("a READ that had not begun reports a turn")
	}
	if _, _, waiting, _ := l.state(); waiting != 1 || l.bytes != 5000 {
		t.Fatalf("%d in the line with %d bytes, want the other one", waiting, l.bytes)
	}
	turns[farWidthStart].end(time.Second, nil) // must not count
	turns[0].end(0, nil)
	if !began(turns[farWidthStart+1]) {
		t.Fatal("the next READ did not get the place")
	}
	if _, running, _, _ := l.state(); running != farWidthStart {
		t.Fatalf("%d under way, want %d", running, farWidthStart)
	}
	// A READ whose turn began at the same moment keeps it: it has to end.
	if !turns[1].wait(gone, nil) {
		t.Fatal("a READ under way was told that it left")
	}
}

// The line has room for 2,048 READs and 256 MiB. One more is told to come
// again at once.
func TestFarLineFullTellsToComeAgain(t *testing.T) {
	l, _ := testLine(64)
	for range farWidthStart + farWaitingMax {
		mustEnter(t, l, nil, 100)
	}
	if _, err := l.enter(nil, 100); err != errFarLineFull {
		t.Fatalf("READ %d: %v, want a full line", farWidthStart+farWaitingMax+1, err)
	}
	l, _ = testLine(64)
	for range farWidthStart {
		mustEnter(t, l, nil, 1<<20)
	}
	for range farWaitingBytes >> 20 {
		mustEnter(t, l, nil, 1<<20)
	}
	if _, err := l.enter(nil, 1<<20); err != errFarLineFull {
		t.Fatalf("one byte too many: %v, want a full line", err)
	}
}

// round is one look of the line: every place is taken, one more READ waits if
// waiters is set, and as many turns as one look needs take took at the server.
func round(t *testing.T, l *farLine, c *lineClock, took time.Duration, waiters bool) {
	t.Helper()
	width, _, _, _ := l.state()
	var turns []*farTurn
	for range width {
		turns = append(turns, mustEnter(t, l, nil, 1000))
	}
	if waiters {
		turns = append(turns, mustEnter(t, l, nil, 1000))
	}
	c.at = c.at.Add(took)
	for i, turn := range turns {
		if i < max(farWidthMin, width/2) {
			turn.end(took, nil)
		} else {
			turn.end(0, nil)
		}
	}
}

// While the files come as fast as one alone, and READs wait, the line gets
// wider, up to the limit of the engine.
func TestFarLineWidensWhileFilesComeAsFastAsOne(t *testing.T) {
	l, c := testLine(64)
	want := []int{16, 32, 64, 64}
	for i, w := range want {
		round(t, l, c, 500*time.Millisecond, true)
		if width, _, _, _ := l.state(); width != w {
			t.Fatalf("after round %d the width is %d, want %d", i+1, width, w)
		}
	}
	// Up to three times the time of one alone the line still doubles: the
	// trips are most of that time, and the link has room.
	l, c = testLine(64)
	round(t, l, c, 200*time.Millisecond, true)
	round(t, l, c, 600*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 32 {
		t.Fatalf("at 3 times the best the width is %d, want 32", width)
	}
	// Up to eight times: wider, but by a quarter.
	l, c = testLine(64)
	round(t, l, c, 200*time.Millisecond, true)
	round(t, l, c, 1000*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 20 {
		t.Fatalf("at 5 times the best the width is %d, want 20", width)
	}
	// Between eight and twelve times the link is full. The width stays.
	round(t, l, c, 2000*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 20 {
		t.Fatalf("at 10 times the best the width is %d, want 20", width)
	}
}

// When the files take more than twelve times as long as with room on the link,
// the line gets narrower, but never under the four of the old lane.
func TestFarLineNarrowsWhenFilesTakeTwelveTimesAsLong(t *testing.T) {
	l, c := testLine(64)
	for range 3 {
		round(t, l, c, 100*time.Millisecond, true)
	}
	round(t, l, c, 1300*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 44 {
		t.Fatalf("the width is %d, want 44 (64 less 30 %%)", width)
	}
	for range 5 {
		round(t, l, c, 4*time.Second, true)
	}
	if width, _, _, _ := l.state(); width > farWidthStart || width <= farProbeWidth {
		t.Fatalf("the width is %d, want a small one", width)
	}
	// Others fill the link. The line looks whether it is another link, finds the one it
	// knows, and gets as narrow as it can; after farProbeAgain it looks once more.
	round(t, l, c, 4*time.Second, true)
	if width, _, _, _ := l.state(); width != farProbeWidth {
		t.Fatalf("while it measures the link the width is %d, want %d", width, farProbeWidth)
	}
	for range farProbeTrips / farProbeWidth {
		round(t, l, c, 150*time.Millisecond, true)
	}
	if width, _, _, _ := l.state(); width != 5 {
		t.Fatalf("after that the width is %d, want 5 (7 less 30 %%)", width)
	}
	for i := range 2 {
		round(t, l, c, 4*time.Second, true)
		if width, _, _, _ := l.state(); width != farWidthMin {
			t.Fatalf("round %d after that: the width is %d, want %d", i, width, farWidthMin)
		}
	}
	round(t, l, c, 4*time.Second, true)
	if width, _, _, _ := l.state(); width != farProbeWidth {
		t.Fatalf("%v after it measured the width is %d, want %d", farProbeAgain, width, farProbeWidth)
	}
}

// asks tells the line of five small questions since the last look; the middle
// one took mid.
func asks(l *farLine, mid time.Duration) {
	for _, took := range []time.Duration{mid * 4 / 5, mid - 1, mid, 2 * mid, 9 * mid} {
		l.asked(took)
	}
}

// Every open, list and look at a cached file is a small question to the far
// server. On a link without room they wait behind the bytes of the line. So
// the line looks at the small question that each of its files asks first: when
// the middle one of a round takes more than 1.5 times as long as on a link
// with room, the line no longer doubles; more than twice, it gets no wider;
// more than three times, narrower. The times of the files themselves say
// "room" in every round here.
func TestFarLineLeavesRoomForSmallQuestions(t *testing.T) {
	l, c := testLine(64)
	round(t, l, c, 500*time.Millisecond, true) // 16; the line knows what a file costs
	asks(l, 200*time.Millisecond)
	round(t, l, c, 500*time.Millisecond, true) // 32
	asks(l, 300*time.Millisecond)              // 1.5 times: still room
	round(t, l, c, 500*time.Millisecond, true) // 64
	if width, _, _, _ := l.state(); width != 64 {
		t.Fatalf("questions at 1.5 times their best: the width is %d, want 64", width)
	}
	l.mu.Lock()
	l.width = 32
	l.mu.Unlock()
	asks(l, 360*time.Millisecond) // 1.8 times
	round(t, l, c, 500*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 40 {
		t.Fatalf("questions at 1.8 times their best: the width is %d, want 40 (a quarter more)", width)
	}
	asks(l, 500*time.Millisecond) // 2.5 times
	round(t, l, c, 500*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 40 {
		t.Fatalf("questions at 2.5 times their best: the width is %d, want 40 as before", width)
	}
	asks(l, 700*time.Millisecond) // 3.5 times
	round(t, l, c, 500*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 28 {
		t.Fatalf("questions at 3.5 times their best: the width is %d, want 28 (40 less 30 %%)", width)
	}
	// A round without questions says nothing about them.
	round(t, l, c, 500*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 56 {
		t.Fatalf("a round without questions: the width is %d, want 56", width)
	}
	if got := l.askCost(); got != 200*time.Millisecond {
		t.Fatalf("a small question with room costs %v, want 200ms", got)
	}
}

// Only a trip counts as a small question. The helper answers some from its
// own memory in a few milliseconds: such an answer is no trip (it is under a
// quarter of what the bytes of a file cost), and before the line knows what a
// file costs it takes no question at all.
func TestFarLineCountsOnlyTripsAsSmallQuestions(t *testing.T) {
	l, c := testLine(64)
	asks(l, 200*time.Millisecond) // nothing is known yet: not taken
	round(t, l, c, 500*time.Millisecond, true)
	if got := l.askCost(); got != 0 {
		t.Fatalf("before the line knew what a file costs it took a question of %v", got)
	}
	for range 2 * farWidthMin {
		l.asked(8 * time.Millisecond) // from the memory of the helper
	}
	asks(l, 200*time.Millisecond)
	round(t, l, c, 500*time.Millisecond, true)
	if got := l.askCost(); got != 200*time.Millisecond {
		t.Fatalf("a small question with room costs %v, want 200ms", got)
	}
	// The questions of one round are kept up to a bound.
	for range 4 * farAsksKept {
		l.asked(200 * time.Millisecond)
	}
	l.mu.Lock()
	kept := len(l.asks)
	l.mu.Unlock()
	if kept != farAsksKept {
		t.Fatalf("%d questions of one round are kept, want %d", kept, farAsksKept)
	}
}

// On a link whose trips are long, a file in its turn must stay well under the
// time after which a READ is told to come again: over a third of it the line
// gets no wider, over half of it narrower, whatever best is.
func TestFarLineKeepsAFileWellUnderTheSilence(t *testing.T) {
	l, c := testLine(64)
	round(t, l, c, time.Second, true) // 16
	round(t, l, c, farWidenUnder+time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 16 {
		t.Fatalf("a round of %v (3 times the best): the width is %d, want 16 as before", farWidenUnder, width)
	}
	round(t, l, c, farNarrowOver+time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 11 {
		t.Fatalf("a round of %v (under 12 times the best): the width is %d, want 11 (16 less 30 %%)", farNarrowOver, width)
	}
}

// An engine that takes no more at once than the line starts with (macFUSE) has
// that many places in the line, whatever the files cost: there is nothing to
// learn under its limit, and the reads were that many before.
func TestFarLineOfASmallEngineKeepsItsWidth(t *testing.T) {
	l, c := testLine(farWidthMaxFUSE)
	round(t, l, c, 200*time.Millisecond, true)
	for range 5 {
		round(t, l, c, 4*time.Second, true)
	}
	if width, _, _, _ := l.state(); width != farWidthMaxFUSE {
		t.Fatalf("the width is %d, want %d", width, farWidthMaxFUSE)
	}
}

// When nobody waited, the width was not what kept the files: it stays.
func TestFarLineKeepsItsWidthWhenNobodyWaited(t *testing.T) {
	l, c := testLine(64)
	for range 5 {
		round(t, l, c, 500*time.Millisecond, false)
	}
	if width, _, _, _ := l.state(); width != farWidthStart {
		t.Fatalf("the width is %d, want %d", width, farWidthStart)
	}
}

// A turn whose bytes were on this machine says nothing about the link: a fast
// one must not make every other turn look slow.
func TestFarLineLearnsOnlyFromTurnsAtTheServer(t *testing.T) {
	l, c := testLine(64)
	round(t, l, c, 500*time.Millisecond, true)
	for range 40 {
		turn := mustEnter(t, l, nil, 1000)
		c.at = c.at.Add(time.Millisecond)
		turn.end(0, nil)
	}
	if width, _, _, best := l.state(); best != 500*time.Millisecond || width != 16 {
		t.Fatalf("best %v and width %d, want 500ms and 16", best, width)
	}
	round(t, l, c, 500*time.Millisecond, true)
	if width, _, _, _ := l.state(); width != 32 {
		t.Fatalf("the width is %d, want 32", width)
	}
}

// A READ that was told to come again, and whose turn has been, does not wait
// a second time. The pass is good once, and for a minute.
func TestFarLinePassGoesFirst(t *testing.T) {
	l, c := testLine(64)
	key := &pendingReadKey{name: "a/b.pek", ino: 7, size: 100, off: 0, n: 100}
	other := &pendingReadKey{name: "a/c.pek", ino: 8, size: 100, off: 0, n: 100}
	first := mustEnter(t, l, key, 100)
	var turns []*farTurn
	for range farWidthStart + 3 {
		turns = append(turns, mustEnter(t, l, nil, 100))
	}
	first.end(time.Second, key)
	again := mustEnter(t, l, key, 100)
	if !began(again) {
		t.Fatal("the READ with a pass waits in the line")
	}
	if began(mustEnter(t, l, other, 100)) {
		t.Fatal("a READ without a pass went before the line")
	}
	again.end(0, nil)
	if began(mustEnter(t, l, key, 100)) {
		t.Fatal("the pass was good twice")
	}
	turns[0].end(time.Second, other)
	c.at = c.at.Add(farPassFor + time.Second)
	if began(mustEnter(t, l, other, 100)) {
		t.Fatal("a pass was good after a minute")
	}
}

// After a minute without a turn the line forgets what it learned.
func TestFarLineForgetsAfterAMinute(t *testing.T) {
	l, c := testLine(64)
	for range 3 {
		round(t, l, c, 500*time.Millisecond, true)
	}
	c.at = c.at.Add(farIdleReset - time.Second)
	mustEnter(t, l, nil, 1).end(0, nil)
	if width, _, _, _ := l.state(); width != 64 {
		t.Fatalf("after 59 s the width is %d, want 64", width)
	}
	c.at = c.at.Add(farIdleReset + time.Second)
	mustEnter(t, l, nil, 1).end(0, nil)
	if width, _, _, best := l.state(); width != farWidthStart || best != 0 {
		t.Fatalf("after a minute: width %d and best %v, want %d and nothing", width, best, farWidthStart)
	}
}

// What a file costs with room on the link may be from a faster link. After 30 s
// it moves up, by a quarter at most in one look, so a link that got slower for
// good is learned and one slow round is not.
func TestFarLineBestGetsOld(t *testing.T) {
	l, c := testLine(64)
	round(t, l, c, 400*time.Millisecond, true)
	c.at = c.at.Add(farBestAge)
	round(t, l, c, 2*time.Second, true)
	if _, _, _, best := l.state(); best != 500*time.Millisecond {
		t.Fatalf("best is %v, want 500ms (400 ms and a quarter)", best)
	}
}

// The engine gives the upper limit, and a line that was wider comes down to it.
func TestFarLineStaysUnderTheLimitOfTheEngine(t *testing.T) {
	limit := 64
	c := &lineClock{at: time.Unix(1_800_000_000, 0)}
	l := newFarLine(func() int { return limit })
	l.now = c.now
	for range 6 {
		round(t, l, c, 500*time.Millisecond, true)
	}
	if width, _, _, _ := l.state(); width != 64 {
		t.Fatalf("the width is %d, want 64", width)
	}
	limit = farWidthMaxFUSE
	var turns []*farTurn
	for range 12 {
		turns = append(turns, mustEnter(t, l, nil, 1))
	}
	if !began(turns[farWidthMaxFUSE-1]) || began(turns[farWidthMaxFUSE]) {
		t.Fatalf("with a limit of %d the ninth READ is under way, or the eighth is not", farWidthMaxFUSE)
	}
}

// A model of a link: each file costs trips (two round trips, the open and the
// read) and then its bytes, which go behind the bytes of the files under way.
// The line must find a width that keeps the link busy and does not drown it.
type linkEvent struct {
	at    time.Time
	asked time.Time // when the trip for the bytes began
	turn  *farTurn
}
type linkEvents []linkEvent

func (e linkEvents) Len() int           { return len(e) }
func (e linkEvents) Less(i, j int) bool { return e[i].at.Before(e[j].at) }
func (e linkEvents) Swap(i, j int)      { e[i], e[j] = e[j], e[i] }
func (e *linkEvents) Push(x any)        { *e = append(*e, x.(linkEvent)) }
func (e *linkEvents) Pop() any          { old := *e; x := old[len(old)-1]; *e = old[:len(old)-1]; return x }

func openFolderOverModelLink(t *testing.T, files, bytesEach int, trips time.Duration, bytesPerSec float64) (took time.Duration, width int) {
	t.Helper()
	l, c := testLine(farWidthMaxDirect)
	return openFolderWith(t, l, c, files, bytesEach, trips, bytesPerSec)
}

// openFolderWith is the same with a line that has seen other links before. Each
// file asks its small question when its turn begins: half of the trips, behind
// the bytes under way.
func openFolderWith(t *testing.T, l *farLine, c *lineClock, files, bytesEach int, trips time.Duration, bytesPerSec float64) (took time.Duration, width int) {
	t.Helper()
	return openFolderThatCounts(t, l, c, files, bytesEach, trips, bytesPerSec, true)
}

// openFolderThatCounts: counts says whether the line learns from the reads (end).
func openFolderThatCounts(t *testing.T, l *farLine, c *lineClock, files, bytesEach int, trips time.Duration, bytesPerSec float64, counts bool) (took time.Duration, width int) {
	t.Helper()
	start := c.at
	var waiting []*farTurn
	for range files {
		waiting = append(waiting, mustEnter(t, l, nil, bytesEach))
	}
	// The link is a pipe: a file's bytes go behind the bytes of the files that
	// asked before it.
	pipeFree := c.at
	events := &linkEvents{}
	started := map[*farTurn]bool{}
	begin := func() {
		for _, turn := range waiting {
			if began(turn) && !started[turn] {
				started[turn] = true
				asked := c.at.Add(trips / 2)                                // the open was the first trip
				l.asked(trips/2 + max(0, pipeFree.Sub(asked.Add(trips/2)))) // the bytes that the link still holds
				arrives := c.at.Add(trips)
				if pipeFree.Before(arrives) {
					pipeFree = arrives
				}
				pipeFree = pipeFree.Add(time.Duration(float64(bytesEach) / bytesPerSec * float64(time.Second)))
				heap.Push(events, linkEvent{pipeFree, asked, turn})
			}
		}
	}
	begin()
	for events.Len() > 0 {
		e := heap.Pop(events).(linkEvent)
		c.at = e.at
		atServer := e.at.Sub(e.asked)
		if !counts {
			atServer = 0
		}
		e.turn.end(atServer, nil)
		begin()
	}
	width, _, _, _ = l.state()
	return c.at.Sub(start), width
}

func TestFarLineFindsTheWidthOfTheLink(t *testing.T) {
	const files, each = 500, 77_000
	trips := 400 * time.Millisecond // two round trips of 200 ms
	for _, link := range []struct {
		name        string
		bytesPerSec float64
		least, most int           // the width at the end
		limit       time.Duration // for all files
	}{
		// 38.5 MB need 3.1 s at 100 Mbit/s and 31 s at 10 Mbit/s.
		{"100 Mbit", 12.5e6, 32, 64, 6 * time.Second},
		{"10 Mbit", 1.25e6, 24, 64, 37 * time.Second},
	} {
		took, width := openFolderOverModelLink(t, files, each, trips, link.bytesPerSec)
		t.Logf("%s: %d files in %.1f s, width %d at the end", link.name, files, took.Seconds(), width)
		if width < link.least || width > link.most {
			t.Errorf("%s: the width is %d at the end, want %d to %d", link.name, width, link.least, link.most)
		}
		if took > link.limit {
			t.Errorf("%s: %d files took %.1f s, want at most %.0f s", link.name, files, took.Seconds(), link.limit.Seconds())
		}
	}
	// With the old four places the same folder takes 500 / 4 * 0.4 s and more.
	old := time.Duration(files/4) * trips
	if took, _ := openFolderOverModelLink(t, files, each, trips, 12.5e6); took > old/8 {
		t.Errorf("100 Mbit: %.1f s, want less than an eighth of the %.0f s of four places", took.Seconds(), old.Seconds())
	}
}

// The laptop leaves the office: the line knows a link of 5 ms, and a trip takes 200 ms
// now. That is no crowd. The next folder must open about as fast as with a line that
// never knew the office, and the one after it as fast.
func TestFarLineOnALinkThatBecameSlow(t *testing.T) {
	const files, each = 500, 77_000
	for _, link := range []struct {
		name        string
		trips       time.Duration
		bytesPerSec float64
		more        time.Duration // over a line that knows nothing
	}{
		{"200 ms, 100 Mbit", 400 * time.Millisecond, 12.5e6, 6 * time.Second},
		{"200 ms, 10 Mbit", 400 * time.Millisecond, 1.25e6, 8 * time.Second},
		{"60 ms, 50 Mbit", 120 * time.Millisecond, 6.25e6, 3 * time.Second},
		{"600 ms, 20 Mbit", 1200 * time.Millisecond, 2.5e6, 20 * time.Second},
	} {
		fresh, _ := openFolderOverModelLink(t, files, each, link.trips, link.bytesPerSec)
		l, c := testLine(farWidthMaxDirect)
		openFolderWith(t, l, c, files, each, 10*time.Millisecond, 125e6)
		c.at = c.at.Add(8 * time.Second)
		first, _ := openFolderWith(t, l, c, files, each, link.trips, link.bytesPerSec)
		c.at = c.at.Add(time.Second)
		second, width := openFolderWith(t, l, c, files, each, link.trips, link.bytesPerSec)
		t.Logf("%s: %.1f s and then %.1f s, width %d; a line that knows nothing %.1f s", link.name, first.Seconds(), second.Seconds(), width, fresh.Seconds())
		if first > fresh+link.more {
			t.Errorf("%s: the first folder took %.1f s, want at most %.1f s", link.name, first.Seconds(), (fresh + link.more).Seconds())
		}
		if second > fresh+link.more/3 {
			t.Errorf("%s: the second folder took %.1f s, want at most %.1f s", link.name, second.Seconds(), (fresh + link.more/3).Seconds())
		}
	}
}

// The new link is only some times slower than the old one: too slow for the line to get
// wider, and not slow enough to make it narrow. It must not stay small for that.
func TestFarLineOnALinkThatBecameSomewhatSlower(t *testing.T) {
	const files, each = 500, 77_000
	for _, before := range []int{10, 30, 50, 100, 150, 220} {
		for _, pause := range []time.Duration{2 * time.Second, 8 * time.Second} {
			l, c := testLine(farWidthMaxDirect)
			openFolderWith(t, l, c, files, each, time.Duration(before)*time.Millisecond, 12.5e6)
			c.at = c.at.Add(pause)
			first, _ := openFolderWith(t, l, c, files, each, 400*time.Millisecond, 12.5e6)
			c.at = c.at.Add(pause)
			second, _ := openFolderWith(t, l, c, files, each, 400*time.Millisecond, 12.5e6)
			t.Logf("trips of %d ms, then of 400 ms %v later: %.1f s and %.1f s", before, pause, first.Seconds(), second.Seconds())
			if max(first, second) > 12*time.Second {
				t.Errorf("trips of %d ms, then of 400 ms %v later: %.1f s and %.1f s, want at most 12 s (4.4 s for a line that knows nothing)", before, pause, first.Seconds(), second.Seconds())
			}
		}
	}
}

// In the office one round is slow for a moment (a busy machine), and the line measures the
// link: it is the one it knows. 15 s later the laptop is elsewhere. The line must measure
// again soon (with a wait of a minute: 500 files in 48 s in the lab).
func TestFarLineMeasuresAgainWhenTheLinkChangesAfterAMeasurement(t *testing.T) {
	l, c := measuring(t)
	for range farProbeTrips / farProbeWidth {
		round(t, l, c, l.best, true)
	}
	if l.probing {
		t.Fatal("the line still measures")
	}
	c.at = c.at.Add(15 * time.Second)
	took, width := openFolderWith(t, l, c, 500, 77_000, 400*time.Millisecond, 12.5e6)
	if took > 8*time.Second {
		t.Fatalf("500 files took %.1f s, width %d at the end; want at most 8 s", took.Seconds(), width)
	}
}

// measuring is a line that knows the office, saw one slow round and measures the link again.
func measuring(t *testing.T) (*farLine, *lineClock) {
	t.Helper()
	l, c := testLine(farWidthMaxDirect)
	openFolderWith(t, l, c, 50, 77_000, 10*time.Millisecond, 125e6)
	l.width, l.turns, l.asks = farWidthStart, nil, nil
	round(t, l, c, 30*l.best, true)
	if !l.probing {
		t.Fatal("the line does not measure")
	}
	return l, c
}

// On a busy link the app may not learn in time which blocks are on this machine, and then
// the line learns from no read. A measurement without its trips must end all the same: it
// lets two files go at a time, half of the old four.
func TestFarLineEndsAMeasurementWithoutTrips(t *testing.T) {
	const files, each, trips, speed = 500, 77_000, 400 * time.Millisecond, 12.5e6
	old, clock := testLine(farWidthMin)
	four, _ := openFolderThatCounts(t, old, clock, files, each, trips, speed, false)
	l, c := measuring(t)
	took, width := openFolderThatCounts(t, l, c, files, each, trips, speed, false)
	if l.probing || width < farWidthMin || took > four*11/10 {
		t.Errorf("%d files took %.1f s, width %d at the end, still measuring: %v; four places: %.1f s", files, took.Seconds(), width, l.probing, four.Seconds())
	}
}

// A minute of silence ends a measurement too: the first files after it all go at once.
func TestFarLineForgetsAMeasurementAfterAMinute(t *testing.T) {
	l, c := measuring(t)
	c.at = c.at.Add(farIdleReset + time.Second)
	for i := range farWidthStart {
		if turn := mustEnter(t, l, nil, 1); !began(turn) || turn.probe {
			t.Fatalf("file %d after a minute: began %v, part of the old measurement %v", i, began(turn), turn.probe)
		}
	}
}

// The line compares a round of files with the middle of an earlier round, not
// with the fastest file: a file of 100 KB needs longer than one of 4 KB on an
// empty link too, and must not look slow for that.
func TestFarLineComparesWithTheUsualFile(t *testing.T) {
	l, c := testLine(64)
	for range 3 {
		var turns []*farTurn
		width, _, _, _ := l.state()
		for range width + 1 {
			turns = append(turns, mustEnter(t, l, nil, 1000))
		}
		c.at = c.at.Add(400 * time.Millisecond)
		for i, turn := range turns {
			switch {
			case i >= max(farWidthMin, width/2):
				turn.end(0, nil)
			case i == 0:
				turn.end(100*time.Millisecond, nil) // one small file
			default:
				turn.end(400*time.Millisecond, nil)
			}
		}
	}
	if width, _, _, best := l.state(); width != 64 || best != 400*time.Millisecond {
		t.Fatalf("after three rounds: width %d and best %v, want 64 and 400ms", width, best)
	}
}

// While the line measures the link again, a file that hangs does not hold the others, and
// files whose bytes were on this machine, or that were under way before, do not count.
func TestFarLineMeasuresTheLinkAgain(t *testing.T) {
	l, c := testLine(64)
	round(t, l, c, 10*time.Millisecond, true)
	l.mu.Lock()
	l.width = farWidthMin
	l.mu.Unlock()
	crowd := []*farTurn{mustEnter(t, l, nil, 1), mustEnter(t, l, nil, 1)} // under way before
	for range farWidthMin {
		turn := mustEnter(t, l, nil, 1)
		c.at = c.at.Add(500 * time.Millisecond)
		turn.end(500*time.Millisecond, nil) // fifty times as long, at the narrowest
	}
	for _, turn := range crowd {
		turn.end(5*time.Second, nil) // the crowd that ends now says nothing about the link
	}
	hangs := mustEnter(t, l, nil, 1)
	if !began(hangs) {
		t.Fatal("the first file while it measures did not begin")
	}
	for range 3 {
		mustEnter(t, l, nil, 1).end(0, nil) // from this machine
	}
	for i := range farProbeTrips {
		turn, next := mustEnter(t, l, nil, 1), mustEnter(t, l, nil, 1)
		if !began(turn) {
			t.Fatalf("file %d waits for the one that hangs", i)
		}
		if i == 0 && began(next) {
			t.Fatalf("%d files under way while it measures, want %d", 3, farProbeWidth)
		}
		c.at = c.at.Add(500 * time.Millisecond)
		l.asked(200 * time.Millisecond)
		turn.end(500*time.Millisecond, nil)
		next.end(0, nil)
	}
	if width, _, _, best := l.state(); width != farWidthStart || best != 500*time.Millisecond || l.askCost() != 200*time.Millisecond {
		t.Errorf("width %d, best %v, a question %v; want %d, 500ms and 200ms", width, best, l.askCost(), farWidthStart)
	}
	hangs.end(20*time.Second, nil) // much later: it began while the line measured, and counts as one trip
	if width, _, _, best := l.state(); width != farWidthStart || best != 500*time.Millisecond {
		t.Errorf("after the end of the file that hung: width %d and best %v", width, best)
	}
}
