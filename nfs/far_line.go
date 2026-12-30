package nfs

import (
	"errors"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// THE LINE OF SMALL READS THAT WAIT FOR THE FAR SERVER.
//
// A program that opens a folder asks for hundreds of small files at the same
// moment. One such file that this machine does not have costs two trips to the
// far server, one after the other: the helper asks for the file and its list of
// blocks, then for the block. On a link of 200 ms that is 0.5 s, whatever the
// link carries.
//
// Before, four of them were under way at once (readQoS), so 500 files took a
// minute on a link that carries them in four seconds. The rest waited with one
// of the 128 places of the NFS server each, and files that ARE on this machine
// waited behind them for a place.
//
// Now they wait here, without a place, and the width of the line comes from the
// link. The line learns it:
//
//   - best is what the trip for the bytes of a file costs when the link has
//     room: the lowest middle of a round of files of late.
//
//   - With W files under way on a full link, each takes W times as long for
//     its bytes, and the trips cost what they cost alone. When a file takes K
//     times its time alone, the link carries bytes for (K-1)/K of the time:
//     two thirds at 3 times, seven eighths at 8 times. The first rule of the
//     line was "narrower at 3 times": 500 files on a link of 10 Mbit/s took
//     46 s where the bytes need 31 s (lab), the line 5 to 7 wide.
//
//   - So the line doubles while a round took up to farRoomTimes as long as
//     best, gets wider by a quarter up to farFullTimes, stays up to
//     farOverTimes, and gets narrower beyond. No file may be under way for
//     a third of farSilence and the line still get wider.
//
//   - The bytes are not all that the link carries. Every open, every list and
//     every look at a cached file is a small question to the far server with a
//     limit of about 2 s. On a link without room they wait behind the bytes of
//     the line: with 50 files under way on 10 Mbit/s, cached files beside the
//     folder took up to 17 s (lab), each told to come again. So the line also
//     looks at the small question that each of its files asks first (farAsk):
//     the middle one of a round against the lowest middle of late (askBase).
//     Above farAskNear times it no longer doubles, above farAskCrowded times
//     it gets no wider, above farAskFull times narrower.
//
// So a link of 100 Mbit/s gets the 64 of the helper, and a link of 10 Mbit/s
// as many as leave the small questions fast, with no number for either in the
// code. A film that plays makes the small files slower, and so the line
// narrower: it takes what the film leaves.
//
// An engine that takes no more at once than the line starts with (macFUSE: 8)
// gets that many, always: there is nothing to learn under its limit.
//
// All of this compares with best, and best can be from another link: a laptop
// leaves the office, and each trip takes 15 times as long. To the line that
// looks like a crowd. It gets as narrow as it can, and the files stay as slow,
// because it never was the crowd (macOS: 500 files in 57 s, the line 64 wide,
// then 44, and then 4 to the end). So when the line is small (farWidthStart) and what
// it remembers makes it narrower, or keeps it from getting wider, it measures the
// link again: farProbeWidth files at a time. With so few there is no crowd of its
// own, and what they cost is best. (Only at the narrowest was too late: a link that
// became 4 to 8 times slower held the line between 5 and 8, 500 files in 40 s.)
//
// A turn is the whole of one READ at the far server: the open and the bytes.
//
// A read can hang: its connection is dead, and the helper ends it after a minute. Its
// turn must not keep the others for that long. So its place goes back after farHoldSmall
// (back), and the read goes on: it is OVERDUE. On a dead or a very slow link that alone
// would send more and more requests after those that hang. So while reads are overdue at
// most farBlindMax others are under way. For each that comes back in time as many more
// may begin: the link works, and the overdue ones hang by themselves.
const (
	// farSmallMax: a READ from the start of a file and at most this long is a
	// small one. It is the old limit of the lane for such reads.
	farSmallMax = readQoSInteractiveMaxLen

	farWidthMin   = 4 // the old width: never fewer
	farWidthStart = 8

	// How many times best the middle file of a round may take (see above).
	farRoomTimes = 3  // up to here the line doubles
	farFullTimes = 8  // up to here it gets wider by a quarter
	farOverTimes = 12 // beyond this it gets narrower

	// How many times askBase the middle small question of a round may take.
	farAskNear    = 1.5 // above: wider by a quarter at most
	farAskCrowded = 2   // above: no wider
	farAskFull    = 3   // above: narrower
	// farAsksKept: no more questions of one round are kept.
	farAsksKept = 256

	// farWidenUnder and farNarrowOver are the same limits in seconds, for a
	// link whose trips are long: a READ in its turn must stay well under
	// farSilence.
	farWidenUnder = farSilenceDefault / 3
	farNarrowOver = farSilenceDefault / 2

	// farWaitingMax and farWaitingBytes bound the READs in the line. A READ
	// that waits holds a goroutine and a buffer of its own length. Past either
	// bound a READ is told at once to come again.
	// (farWaitingBytes counts that buffer. While the READ itself waits it holds a
	// second one, for the answer: up to farSilence, then only the first is left.)
	farWaitingMax   = 2048
	farWaitingBytes = 256 << 20

	// While reads are overdue, no more than farBlindMax begin before one ends in time, and no
	// more than farOverdueRoom over the limit of the engine are under way in all.
	farBlindMax    = 8
	farOverdueRoom = 8

	// farSilenceDefault is the longest that a READ says nothing. Then it is told
	// to come again. Its turn stays, and its bytes come for the READ that comes
	// again (farRead).
	farSilenceDefault = 9 * time.Second

	// farPassFor: a READ that was told to come again finds its bytes on this
	// machine when its turn has been. It does not wait in the line again.
	farPassFor = 60 * time.Second

	// farIdleReset: after this long without a turn the line forgets what it
	// learned. The link may be another one.
	farIdleReset = 60 * time.Second

	// farBestAge: best may be from a moment of a faster link. After this long
	// it moves up, at most by a quarter in one look.
	farBestAge = 30 * time.Second

	// While the line measures the link again, farProbeWidth files are under way,
	// and farProbeTrips are enough. Two and not one: a file that hangs must not
	// hold all the others.
	farProbeWidth = 2
	farProbeTrips = 4

	// It does not measure again for this long. It costs less than a second. A wait of
	// a minute when it had found the link that it knew was too long: one slow moment in
	// the office, and then the laptop left (lab: 500 files in 48 s).
	farProbeAgain = 10 * time.Second

	// A measurement ends after this long without its farProbeTrips. The line learns only
	// from a read whose block is known to be absent, and on a busy link the app may get no
	// such answer in time: then no read counts, and the line stayed farProbeWidth wide.
	farProbeMost = 20 * time.Second
)

// farSilence is farSilenceDefault. Tests make it short.
var farSilence = farSilenceDefault

// farHoldSmall and farHoldLong are how long a read of the bytes keeps its place in the
// line of the small ones, and its bulk place. A small one is already "too slow" for the
// line after farNarrowOver. A long one may need some seconds on a thin link; the lane
// always gave its place back when the READ was told to come again. Tests make them short.
var (
	farHoldSmall = 5 * time.Second
	farHoldLong  = farSilenceDefault
)

// errFarLineFull: the line has no room for one more READ.
var errFarLineFull = errors.New("the line for the far server is full")

// farLine is the line. The zero value is not usable; see newFarLine.
type farLine struct {
	mu      sync.Mutex
	width   float64    // turns that may be under way
	running int        // without the overdue ones
	overdue int        // reads whose place went back before they ended
	blind   int        // turns that began while reads were overdue, and since one came back in time
	queue   []*farTurn // in the order of arrival
	bytes   int64      // of the READs in the queue

	best    time.Duration   // the lowest middle of a look of late (learn)
	bestAt  time.Time       // when it was taken
	turns   []time.Duration // the trips that ended since the last look
	hadLine bool            // somebody waited since the last look: the width was the limit
	lastEnd time.Time

	asks      []time.Duration // the small questions since the last look (asked)
	askBase   time.Duration   // the lowest middle of a look of late: a small question on a link with room
	askBaseAt time.Time

	probing    bool      // the line measures the link again
	probeSince time.Time // since when
	after      float64   // its width after that, when the link is the one it knew
	probeNext  time.Time // it does not do so before

	passes map[pendingReadKey]time.Time // READs whose turn has been, and until when

	maxWidth func() int
	now      func() time.Time
}

func newFarLine(maxWidth func() int) *farLine {
	return &farLine{width: farWidthStart, passes: map[pendingReadKey]time.Time{}, maxWidth: maxWidth, now: time.Now}
}

// farTurn is one READ in the line or under way.
type farTurn struct {
	line    *farLine
	ready   chan struct{} // closed when the turn begins
	bytes   int
	began   time.Time
	probe   bool // it began while the line measured the link
	granted bool
	late    bool // its place went back, its read goes on
	ended   bool
}

// enter puts a READ of n bytes into the line. key names it for a READ that
// comes again (nil: nothing does). The turn may have begun already.
func (l *farLine) enter(key *pendingReadKey, n int) (*farTurn, error) {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running == 0 && len(l.queue) == 0 && !l.lastEnd.IsZero() && now.Sub(l.lastEnd) > farIdleReset {
		l.width, l.best, l.turns, l.hadLine = farWidthStart, 0, l.turns[:0], false
		l.asks, l.askBase = l.asks[:0], 0
		l.probing, l.probeNext = false, time.Time{}
	}
	l.width = min(l.width, float64(l.max()))
	t := &farTurn{line: l, ready: make(chan struct{}), bytes: n}
	first := false
	if key != nil {
		if until, ok := l.passes[key.id()]; ok {
			delete(l.passes, key.id())
			first = now.Before(until)
		}
	}
	if first || (l.room() && len(l.queue) == 0) {
		// A READ with a pass has its bytes on this machine: it takes no
		// place from one that waits for the server.
		l.begin(t, now)
		return t, nil
	}
	if len(l.queue) >= farWaitingMax || l.bytes+int64(n) > farWaitingBytes {
		metrics.Default().IncReadQoSFailOpen()
		return nil, errFarLineFull
	}
	l.queue = append(l.queue, t)
	l.bytes += int64(n)
	l.hadLine = true
	metrics.Default().IncReadQoSQueued()
	return t, nil
}

func (l *farLine) max() int { return max(farWidthMin, l.maxWidth()) }

// room reports whether one more turn may begin.
func (l *farLine) room() bool {
	if l.running >= int(l.width) {
		return false
	}
	if l.overdue == 0 {
		return true
	}
	most := l.max()
	if most > farWidthStart {
		most += farOverdueRoom
	} // else macFUSE: an overdue read keeps its slot in the gate, and one more file would only wait there
	return l.blind < farBlindMax && l.running+l.overdue < most
}

func (l *farLine) begin(t *farTurn, now time.Time) {
	l.running++
	if l.overdue > 0 {
		l.blind++
	}
	t.granted, t.began, t.probe = true, now, l.probing
	close(t.ready)
}

// wait returns when the turn begins (true), or when gone or stop is closed first and
// the READ has left the line (false).
func (t *farTurn) wait(gone, stop <-chan struct{}) bool {
	select {
	case <-t.ready:
		return true
	case <-gone:
	case <-stop:
	}
	l := t.line
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.granted {
		return true // the turn began at the same moment: it must end
	}
	if i := slices.Index(l.queue, t); i >= 0 {
		l.queue = slices.Delete(l.queue, i, i+1)
		l.bytes -= int64(t.bytes)
	}
	return false
}

// end gives the place to the next READ. atServer is how long the trip for the
// bytes took: it says something about the link. It is 0 when the bytes were on
// this machine. pass: the READ of this key was told to come again; it does not
// wait a second time.
func (t *farTurn) end(atServer time.Duration, pass *pendingReadKey) {
	l := t.line
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !t.granted || t.ended {
		return
	}
	t.ended = true
	l.blind = max(0, l.blind-1)
	if t.late {
		l.overdue-- // the line has learned from it (back)
	} else {
		l.leave(t, atServer, now)
		if atServer > 0 {
			l.blind = 0 // a trip in time: the link works
		}
	}
	if l.overdue == 0 {
		l.blind = 0
	}
	if pass != nil {
		l.pass(*pass, now)
	}
	l.next(now)
}

// back gives the place to the next READ while the read of this turn goes on: it takes too
// long (atServer until now, as in end). end must still be called. It always returns true:
// the place is free.
func (t *farTurn) back(atServer time.Duration) bool {
	l := t.line
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if t.granted && !t.late && !t.ended {
		t.late = true
		l.overdue++
		l.leave(t, atServer, now)
		l.next(now)
	}
	return true
}

// leave takes a turn out of those under way and learns from its trip.
func (l *farLine) leave(t *farTurn, atServer time.Duration, now time.Time) {
	l.running--
	l.lastEnd = now
	switch {
	case !l.probing:
		l.learn(atServer, now)
	case t.probe:
		l.probed(atServer, now)
	}
}

// next begins the turns that have room now.
func (l *farLine) next(now time.Time) {
	if l.probing && now.Sub(l.probeSince) > farProbeMost {
		l.probing, l.turns, l.asks = false, l.turns[:0], l.asks[:0]
		l.width, l.probeNext = l.after, now.Add(farProbeAgain)
	}
	for len(l.queue) > 0 && l.room() {
		next := l.queue[0]
		l.queue = l.queue[1:]
		l.bytes -= int64(next.bytes)
		l.begin(next, now)
	}
	if len(l.queue) == 0 {
		l.queue = nil // give the array back
	}
}

func (l *farLine) pass(key pendingReadKey, now time.Time) {
	if len(l.passes) >= farWaitingMax {
		for k, until := range l.passes {
			if !now.Before(until) {
				delete(l.passes, k)
			}
		}
		if len(l.passes) >= farWaitingMax {
			return
		}
	}
	l.passes[key.id()] = now.Add(farPassFor)
}

// learn takes the time of one trip for the bytes of a file, and looks at the
// width when enough trips have ended: half of the width, so that one look sees
// one round of files.
//
// best is the lowest middle of a look of late: what a file of this folder costs
// when the link has room. The middle and not the fastest trip, because a file
// of 100 KB needs longer than one of 4 KB on any link: against the fastest trip
// the usual file looked slow on an empty link, and the line stayed narrow (first
// run in the lab: 10 s for 500 files, and 4.6 s once the line was wide).
func (l *farLine) learn(took time.Duration, now time.Time) {
	if took <= 0 {
		return
	}
	l.turns = append(l.turns, took)
	if len(l.turns) < max(farWidthMin, int(l.width)/2) {
		return
	}
	slices.Sort(l.turns)
	middle := l.turns[len(l.turns)/2]
	l.turns = l.turns[:0]
	switch {
	case l.best == 0 || middle < l.best:
		l.best, l.bestAt = middle, now
	case now.Sub(l.bestAt) > farBestAge:
		// best is old. The link may be slower now for good.
		l.best, l.bestAt = min(middle, l.best*5/4), now
	}
	// The small questions of this round, when there were enough of them.
	ask := 0.0 // the middle one, in times askBase
	if len(l.asks) >= farWidthMin {
		slices.Sort(l.asks)
		mid := l.asks[len(l.asks)/2]
		l.asks = l.asks[:0]
		switch {
		case l.askBase == 0 || mid < l.askBase:
			l.askBase, l.askBaseAt = mid, now
		case now.Sub(l.askBaseAt) > farBestAge:
			l.askBase, l.askBaseAt = min(mid, l.askBase*5/4), now
		}
		ask = float64(mid) / float64(l.askBase)
	}
	waited := l.hadLine
	l.hadLine = len(l.queue) > 0
	limit := float64(l.max())
	if limit <= farWidthStart {
		l.width = limit // nothing to learn under the limit of this engine
		return
	}
	narrower := middle > farOverTimes*l.best || middle > farNarrowOver || ask > farAskFull
	held := waited && (middle > farFullTimes*l.best || ask > farAskCrowded) // not wider, for what it remembers
	if (narrower || held) && int(l.width) <= farWidthStart && !now.Before(l.probeNext) {
		l.after = l.width
		if narrower {
			l.after = max(farWidthMin, l.width*0.7)
		}
		l.probing, l.probeSince, l.width, l.asks = true, now, farProbeWidth, l.asks[:0]
		return
	}
	switch {
	case narrower:
		l.width = max(farWidthMin, l.width*0.7)
	case !waited || middle > farWidenUnder || ask > farAskCrowded:
		// Nobody waited: the width was not what kept the files. Or the link
		// has no room for more.
	case middle <= farRoomTimes*l.best && ask <= farAskNear:
		l.width = min(limit, l.width*2)
	case middle <= farFullTimes*l.best:
		l.width = min(limit, l.width*1.25)
	}
}

// probed takes the time of one trip while the line measures the link again.
func (l *farLine) probed(took time.Duration, now time.Time) {
	if took <= 0 {
		return
	}
	l.turns = append(l.turns, took)
	if len(l.turns) < farProbeTrips {
		return
	}
	slices.Sort(l.turns)
	best, ask := l.turns[len(l.turns)/2], time.Duration(0) // without questions: the next look takes them as they come
	l.turns = l.turns[:0]
	if len(l.asks) > 0 {
		slices.Sort(l.asks)
		ask = l.asks[len(l.asks)/2]
		l.asks = l.asks[:0]
	}
	other := best > 2*l.best || best < l.best/2 || l.askBase > 0 && ask > 2*l.askBase
	l.best, l.bestAt, l.askBase, l.askBaseAt = best, now, ask, now
	l.probing, l.hadLine = false, len(l.queue) > 0
	l.width, l.probeNext = l.after, now.Add(farProbeAgain)
	if other {
		l.width = farWidthStart
	}
}

// asked takes the time of one small question to the far server: the open and
// the stat of a file, before its read (farAsk).
//
// Only a trip counts. The helper answers some questions from its own memory
// in a few milliseconds; one such answer as "what a question costs" made
// every trip look 25 times too slow (lab), and the line narrow. A trip cannot
// be much shorter than the trip for the bytes of a small file, so a question
// under a quarter of best is none, and before best is known nothing is.
func (l *farLine) asked(took time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.best == 0 || took < l.best/4 || len(l.asks) >= farAsksKept {
		return
	}
	l.asks = append(l.asks, took)
}

// state is what the line is and has learned, for the metrics and for tests.
func (l *farLine) state() (width, running, waiting int, best time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int(l.width), l.running, len(l.queue), l.best
}

// overdueNow is how many reads go on without a place.
func (l *farLine) overdueNow() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.overdue
}

// askCost is askBase: what a small question costs on a link with room.
func (l *farLine) askCost() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.askBase
}

// farWidthMaxDirect and farWidthMaxFUSE are the most small READs at the far
// server at once.
//
// Without macFUSE the limit is the helper's: it works on 96 reads at once
// (jmengine.DefaultClassCaps), and the app sends it as many
// (enginehost.DefaultClassLimits). 64 leaves room for the long reads of a film
// and for the handles that are closed.
//
// With macFUSE the limit is the gate that protects it (fusedatagate.go): 8
// reads at once on a far link, small and long ones together.
const (
	farWidthMaxDirect = 64
	farWidthMaxFUSE   = 8
)

// farOpensAheadMax bounds the opens that begin ahead of the turn of their
// READ (startOverlappedOpen). One file, or a few, are opened while the app
// still asks for their lists of blocks: that saves them a trip. Hundreds at
// once took every place of the helper, and the reads were told to come again.
// For a folder of files the questions for a size (farAsksMax) are that open.
// 64 of the line, 24 questions, 4 of these and 4 long reads are the 96 of the
// helper. Reads that hang can make it 108 (farOverdueRoom, farLongOverdueMax):
// a call that finds no place for 2 s is told to come again (engine_places.go).
const farOpensAheadMax = 4

var farOpensAhead atomic.Int64

// farWidthEnv is JM_FAR_LINE_MAX: another upper limit, for work in the field.
var farWidthEnv = func() int {
	n, err := strconv.Atoi(os.Getenv("JM_FAR_LINE_MAX"))
	if err != nil || n < 1 || n > 256 {
		return 0
	}
	return n
}()

// farLineOn: JM_FAR_LINE=0 brings the old lane of four back.
var farLineOn = os.Getenv("JM_FAR_LINE") != "0"
