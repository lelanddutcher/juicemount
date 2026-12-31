package nfs

import (
	"bytes"
	"math"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// simUploadLink models a shared bottleneck link with per-TCP-connection cap
// (short router queue at high RTT, e.g. 50-packet droptail at 200 ms where one
// connection carries ~3.3 Mbit/s while 3-4 connections fill ~8-9 Mbit/s),
// aggregate link cap, per-PUT handshake RTT, and FIFO metadata commit latency.
//
// All real sleeps are divided by scale so a 20 MiB transfer at 10 Mbit/s runs
// deterministically in a few seconds while matching 1:1 wall-clock ratios when
// gatherAim / roundsParallelAfter / roundsFor / roundsLong are scaled alike.
type simUploadLink struct {
	linkBps    float64       // aggregate link bytes/sec (virtual)
	perConnBps float64       // max bytes/sec for a single TCP connection (virtual)
	rtt        time.Duration // virtual RTT
	scale      float64       // speed-up factor (>= 1)

	mu              sync.Mutex
	activeConns     int
	peakConns       int
	activeSlices    int
	peakSlices      int
	cond            *sync.Cond
	slices          map[uint64]*simSlice
	sliceOrder      []uint64
	lastMark        uint64
	lastCommitMark  uint64
	commitMu        sync.Mutex
	pieceBytes      map[uint64]int64 // 1-based piece seq -> len
	nextPiece       uint64
	totalUploadByte atomic.Int64
}

type simSlice struct {
	mark  uint64
	bytes int64
	conns int
	done  chan struct{}
}

func newSimUploadLink(linkMbit, perConnMbit float64, rtt time.Duration, scale float64) *simUploadLink {
	if scale < 1 {
		scale = 1
	}
	l := &simUploadLink{
		linkBps:    linkMbit * 1e6 / 8,
		perConnBps: perConnMbit * 1e6 / 8,
		rtt:        rtt,
		scale:      scale,
		slices:     map[uint64]*simSlice{},
		pieceBytes: map[uint64]int64{},
	}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *simUploadLink) realDur(virtual time.Duration) time.Duration {
	d := time.Duration(float64(virtual) / l.scale)
	if d < time.Microsecond && virtual > 0 {
		return time.Microsecond
	}
	return d
}

// noteWrite records one helper Write piece length (via folderHelper.refuse).
func (l *simUploadLink) noteWrite(_ uint64, n int) error {
	l.mu.Lock()
	l.nextPiece++
	l.pieceBytes[l.nextPiece] = int64(n)
	l.mu.Unlock()
	return nil
}

// startUpload launches upload simulation for all slices up to mark not yet started,
// then waits until every slice <= mark has uploaded (matching JuiceFS jmUploads).
func (l *simUploadLink) waitSent(mark uint64) {
	l.mu.Lock()
	if mark > l.lastMark {
		var sliceBytes int64
		for seq := l.lastMark + 1; seq <= mark; seq++ {
			sliceBytes += l.pieceBytes[seq]
		}
		l.lastMark = mark
		conns := int((sliceBytes + (4<<20 - 1)) / (4 << 20))
		if conns < 1 {
			conns = 1
		}
		s := &simSlice{mark: mark, bytes: sliceBytes, conns: conns, done: make(chan struct{})}
		l.slices[mark] = s
		l.sliceOrder = append(l.sliceOrder, mark)
		l.activeConns += conns
		l.activeSlices++
		if l.activeConns > l.peakConns {
			l.peakConns = l.activeConns
		}
		if l.activeSlices > l.peakSlices {
			l.peakSlices = l.activeSlices
		}
		go l.runSliceUpload(s)
	}
	var wait []*simSlice
	for _, m := range l.sliceOrder {
		if m <= mark {
			wait = append(wait, l.slices[m])
		}
	}
	l.mu.Unlock()
	for _, s := range wait {
		<-s.done
	}
}

func (l *simUploadLink) runSliceUpload(s *simSlice) {
	// 1 RTT HTTP PUT handshake/response overhead.
	time.Sleep(l.realDur(l.rtt))
	rem := float64(s.bytes)
	const virtualTick = 20 * time.Millisecond
	tickDur := l.realDur(virtualTick)
	last := time.Now()
	for rem > 0 {
		time.Sleep(tickDur)
		now := time.Now()
		dtVirtual := now.Sub(last).Seconds() * l.scale
		last = now
		l.mu.Lock()
		nConns := l.activeConns
		l.mu.Unlock()
		if nConns < 1 {
			nConns = 1
		}
		totalBps := math.Min(l.linkBps, float64(nConns)*l.perConnBps)
		myBps := totalBps * float64(s.conns) / float64(nConns)
		rem -= myBps * dtVirtual
	}
	l.totalUploadByte.Add(s.bytes)
	l.mu.Lock()
	l.activeConns -= s.conns
	l.activeSlices--
	close(s.done)
	l.mu.Unlock()
}

// waitKept simulates FIFO metadata commits (2 RTT per slice, like JuiceFS
// commitThread) for every uncommitted slice <= mark.
func (l *simUploadLink) waitKept(mark uint64) error {
	l.waitSent(mark)
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	l.mu.Lock()
	var toCommit int
	for _, m := range l.sliceOrder {
		if m > l.lastCommitMark && m <= mark {
			toCommit++
		}
	}
	if mark > l.lastCommitMark {
		l.lastCommitMark = mark
	}
	l.mu.Unlock()
	for range toCommit {
		time.Sleep(l.realDur(2 * l.rtt))
	}
	return nil
}

// onCall simulates 1 RTT for Lookup and OpenWrite (and Fsync on non-round ops).
func (l *simUploadLink) onCall(op string) error {
	switch op {
	case "lookup", "openwrite":
		time.Sleep(l.realDur(l.rtt))
	}
	return nil
}

type simFarResult struct {
	virtualSec  float64
	mbitPerSec  float64
	peakConns   int
	peakSlices  int
	marks       int64
	ops         int32
	finalBound  int64
	maxWriteSec float64
}

func runSimulatedFarInPlace(t *testing.T, linkMbit, perConnMbit float64, rtt time.Duration, totalMiB int, scale float64) simFarResult {
	t.Helper()
	wasAim, wasFor, wasLong, wasForget, wasParallel := gatherAim, roundsFor, roundsLong, gatherForget, roundsParallelAfter
	gatherAim = time.Duration(float64(3500*time.Millisecond) / scale)
	roundsFor = time.Duration(float64(10*time.Second) / scale)
	roundsLong = time.Duration(float64(time.Minute) / scale)
	gatherForget = time.Duration(float64(10*time.Second) / scale)
	roundsParallelAfter = time.Duration(float64(200*time.Millisecond) / scale)
	defer func() {
		gatherAim, roundsFor, roundsLong, gatherForget, roundsParallelAfter = wasAim, wasFor, wasLong, wasForget, wasParallel
	}()

	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)

	a, c := startQuietApp(t)
	fileSize := (totalMiB + 2) << 20
	initial := bytes.Repeat([]byte{0x55}, fileSize)
	fh := a.onVolume(c, "/big.bin", initial)
	ops := a.operations()

	// Seed deterministic non-trivial pattern for the 20 MiB overwrite.
	const writeSize = 128 << 10 // macOS 128 KiB WRITEs
	numWrites := (totalMiB << 20) / writeSize
	want := bytes.Clone(initial)
	payloads := make([][]byte, numWrites)
	for i := range numWrites {
		b := bytes.Repeat([]byte{byte((i*31 + 7) & 0xff)}, writeSize)
		b[0] = byte(i & 0xff)
		b[len(b)-1] = byte((i >> 8) & 0xff)
		payloads[i] = b
		copy(want[i*writeSize:], b)
	}

	sim := newSimUploadLink(linkMbit, perConnMbit, rtt, scale)
	hp := a.helper()
	noteW := sim.noteWrite
	hp.refuse.Store(&noteW)
	onSent := sim.waitSent
	hp.onSent.Store(&onSent)
	onKept := sim.waitKept
	hp.onKept.Store(&onKept)
	onCall := sim.onCall
	hp.onCall.Store(&onCall)

	// Send numWrites in file order with a macOS-like window of 128 in-flight RPCs.
	const window = 128
	type pendingWrite struct {
		idx   int
		sent  time.Time
		reply chan uint32
	}
	inFlight := make([]pendingWrite, 0, window)
	start := time.Now()
	var maxWriteDur time.Duration

	waitOne := func() {
		pw := inFlight[0]
		inFlight = inFlight[1:]
		st := <-pw.reply
		if st != stOK {
			st = a.resend(c, fh, uint64(pw.idx*writeSize), payloads[pw.idx], st)
		}
		if st != stOK {
			t.Fatalf("WRITE %d failed with status %d", pw.idx, st)
		}
		if d := time.Since(pw.sent); d > maxWriteDur {
			maxWriteDur = d
		}
	}

	for i := range numWrites {
		for len(inFlight) >= window {
			waitOne()
		}
		ch := a.inLine(c, fh, uint64(i*writeSize), payloads[i])
		inFlight = append(inFlight, pendingWrite{idx: i, sent: time.Now(), reply: ch})
	}
	for len(inFlight) > 0 {
		waitOne()
	}
	realElapsed := time.Since(start)
	virtualSec := realElapsed.Seconds() * scale
	mbit := float64(totalMiB<<20) * 8 / (virtualSec * 1e6)

	// Verify exact byte-for-byte server contents (clear hooks first for fast readback).
	hp.onCall.Store(nil)
	got := a.volume("big.bin")
	if !bytes.Equal(got, want) {
		t.Fatalf("server content mismatch at byte %d", firstOther(got, want))
	}
	a.lineIsEmpty()

	sim.mu.Lock()
	peakConns, peakSlices := sim.peakConns, sim.peakSlices
	sim.mu.Unlock()

	return simFarResult{
		virtualSec:  virtualSec,
		mbitPerSec:  mbit,
		peakConns:   peakConns,
		peakSlices:  peakSlices,
		marks:       hp.count("marksofar"),
		ops:         ops.Load(),
		finalBound:  a.srv.Handler().gatherPace.most(),
		maxWriteSec: maxWriteDur.Seconds() * scale,
	}
}

// Reproduces the exact j16-debug.log.gz bound collapse:
// bound was 764,396 B; a small non-full tail round of 393,216 B took 4,546 ms
// and crushed bound to 302,677 B.
func TestPaceSmallSlowOpDoesNotCrushBound(t *testing.T) {
	var p gatherPace
	p.mu.Lock()
	p.room = 764396
	p.last = time.Now()
	p.mu.Unlock()

	// Single small non-full slow tail operation (exact j16-debug.log.gz numbers).
	p.note(393216, 4546*time.Millisecond, false)
	if got := p.most(); got < 700<<10 {
		t.Fatalf("single small slow op shrunk bound from 764396 to %d (want >= %d)", got, 700<<10)
	}

	// Subsequent normal full rounds recover cleanly toward link capacity.
	p.note(786432, 2000*time.Millisecond, true)
	if got := p.most(); got < 1200<<10 {
		t.Fatalf("bound did not recover cleanly after fast full round: got %d", got)
	}

	// Sustained genuinely slow small ops still shrink down to gatherLeastBytes.
	for range 20 {
		p.note(64<<10, 10*gatherAim, false)
	}
	if got := p.most(); got != gatherLeastBytes {
		t.Fatalf("sustained very slow small ops left bound at %d, want %d", got, gatherLeastBytes)
	}
}

// Deterministic simulated 10 Mbit/s 200 ms short-queue far link (the virtual Mac
// SPEED-15 case where one TCP connection carries 3.3 Mbit/s).
func TestSpeed15SimulatedFarLinkShortQueue(t *testing.T) {
	// scale=4 keeps the simulated 20 MiB / 25 s bar exact while avoiding 10x
	// amplification of macOS CI runner disk/scheduler jitter (~5.5 s real).
	res := runSimulatedFarInPlace(t, 9.0, 3.3, 200*time.Millisecond, 20, 4.0)
	t.Logf("SPEED-15 short-queue (10 Mbit/s, 200 ms, per-conn 3.3 Mbit/s, 20 MiB): %.2fs (%.2f Mbit/s), peak_conns=%d, peak_slices=%d, marks=%d, ops=%d, final_bound=%d, max_write=%.2fs",
		res.virtualSec, res.mbitPerSec, res.peakConns, res.peakSlices, res.marks, res.ops, res.finalBound, res.maxWriteSec)
	if res.virtualSec > 25.0 {
		t.Errorf("20 MiB took %.2fs (%.2f Mbit/s), want <= 25.0s (>= 6.7 Mbit/s)", res.virtualSec, res.mbitPerSec)
	}
	if res.peakConns < 2 {
		t.Errorf("peak concurrent upload connections = %d, want >= 2 to fill short-queue far link", res.peakConns)
	}
}

// Deterministic simulated 10 Mbit/s 200 ms long-queue far link (Linux lab case:
// one TCP connection already fills 9 Mbit/s). Must not regress.
func TestSpeed15SimulatedFarLinkLongQueue(t *testing.T) {
	res := runSimulatedFarInPlace(t, 9.0, 9.0, 200*time.Millisecond, 20, 4.0)
	t.Logf("SPEED-15 long-queue (10 Mbit/s, 200 ms, per-conn 9.0 Mbit/s, 20 MiB): %.2fs (%.2f Mbit/s), peak_conns=%d, peak_slices=%d, marks=%d, ops=%d, final_bound=%d, max_write=%.2fs",
		res.virtualSec, res.mbitPerSec, res.peakConns, res.peakSlices, res.marks, res.ops, res.finalBound, res.maxWriteSec)
	if res.virtualSec > 25.0 {
		t.Errorf("long-queue 20 MiB took %.2fs (%.2f Mbit/s), want <= 25.0s", res.virtualSec, res.mbitPerSec)
	}
}

// Near link (1 Gbit/s, 1 ms): fast completion, no unnecessary parallel round fragmentation.
func TestSpeed15SimulatedNearLink(t *testing.T) {
	res := runSimulatedFarInPlace(t, 900.0, 900.0, time.Millisecond, 20, 1.0)
	t.Logf("SPEED-15 near-link (1 Gbit/s, 1 ms, 20 MiB): %.3fs (%.1f Mbit/s), peak_conns=%d, peak_slices=%d, marks=%d, ops=%d, final_bound=%d",
		res.virtualSec, res.mbitPerSec, res.peakConns, res.peakSlices, res.marks, res.ops, res.finalBound)
	if res.virtualSec > 3.0 {
		t.Errorf("near-link 20 MiB took %.3fs, want <= 3.0s", res.virtualSec)
	}
}

// Overlapping writes and failures across parallel uploading rounds must keep
// strict order and never acknowledge any byte of a failed round or behind it.
func TestParallelRoundsOverlapAndFailureOrder(t *testing.T) {
	r := rounds(t)
	r.bound(8 * roundPiece)
	hp := r.helper()

	var failOnce atomic.Bool
	var maxInFlight atomic.Int32
	var inFlight atomic.Int32

	onSent := func(mark uint64) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(35 * time.Millisecond)
		inFlight.Add(-1)
	}
	onKept := func(mark uint64) error {
		if mark == 16 && failOnce.CompareAndSwap(false, true) {
			return syscall.EIO
		}
		return nil
	}
	hp.onSent.Store(&onSent)
	hp.onKept.Store(&onKept)

	// Overlapping offsets across all 48 writes so any out-of-order commit or
	// skipped retry corrupts the final file.
	place := func(i int) int { return (i * 3) % 16 }
	free := r.holdLine("x")
	answers := r.send(48, place)
	free()
	r.done(answers, place)
	r.same()
}

// A slow upload that exceeds roundsParallelAfter opens staggered parallel
// round uploads while still preserving FIFO commit and answer order.
func TestSlowUploadOpensParallelConnections(t *testing.T) {
	was := roundsParallelAfter
	roundsParallelAfter = 30 * time.Millisecond
	defer func() { roundsParallelAfter = was }()

	r := rounds(t)
	r.bound(8 * roundPiece)
	hp := r.helper()

	hold := make(chan struct{})
	var inFlight, peak atomic.Int32
	onSent := func(mark uint64) {
		cur := inFlight.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		<-hold
		inFlight.Add(-1)
	}
	hp.onSent.Store(&onSent)

	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()

	untilTrue(t, "a second round did not start uploading in parallel after roundsParallelAfter", func() bool {
		return peak.Load() >= 2
	})
	if got := haveAnswer(answers); got != 0 {
		t.Errorf("%d WRITEs answered while uploads still in flight", got)
	}
	close(hold)
	r.done(answers, inFileOrder)
	r.same()
}

// When a pipelined round finishes uploading quickly and only waits behind an
// earlier round's commit, pace.note must exclude that queue wait so the bound
// recovers instead of staying trapped small.
func TestPacePipelinedCommitQueueDoesNotTrapBound(t *testing.T) {
	wasAim, wasParallel := gatherAim, roundsParallelAfter
	gatherAim = 120 * time.Millisecond
	roundsParallelAfter = 5 * time.Millisecond
	defer func() { gatherAim, roundsParallelAfter = wasAim, wasParallel }()

	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)

	a, c := startQuietApp(t)
	const piece = 128 << 10
	fh := a.onVolume(c, "/x", patternedPayload(4<<20, 9))
	pace := &a.srv.Handler().gatherPace
	pace.mu.Lock()
	pace.room = 4 * piece // 512 KiB per round
	pace.last = time.Now()
	pace.mu.Unlock()

	hp := a.helper()
	// Round 1 (mark=4) commits slowly (220ms >> gatherAim=120ms); Round 2
	// (mark=8) uploads fast (15ms) and commits fast (20ms) after Round 1
	// commits. Without excluding the commit-queue wait behind Round 1, Round 2's
	// elapsed time is ~235ms (> gatherAim) and shrinks the bound further; with
	// queue-wait exclusion its own time is ~35ms and the bound recovers > 600 KiB.
	var commitMu sync.Mutex
	onSent := func(mark uint64) { time.Sleep(15 * time.Millisecond) }
	onKept := func(mark uint64) error {
		commitMu.Lock()
		defer commitMu.Unlock()
		if mark == 4 {
			time.Sleep(220 * time.Millisecond)
		} else {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	hp.onSent.Store(&onSent)
	hp.onKept.Store(&onKept)

	// Send 12 x 128 KiB = 1.5 MiB (3 rounds of 4 pieces: R1 full, R2 full, R3 tail).
	free := a.holdLine("x")
	answers := make([]chan uint32, 12)
	payloads := make([][]byte, 12)
	for i := range 12 {
		payloads[i] = bytes.Repeat([]byte{byte('A' + i)}, piece)
		answers[i] = a.inLine(c, fh, uint64(i*piece), payloads[i])
	}
	free()
	for i, ch := range answers {
		if st := a.resend(c, fh, uint64(i*piece), payloads[i], <-ch); st != stOK {
			t.Fatalf("WRITE %d: status %d", i, st)
		}
	}
	got := pace.most()
	t.Logf("bound after pipelined slow-commit R1 + fast R2 = %d", got)
	if got < 500<<10 {
		t.Fatalf("bound remained trapped at %d (want >= %d after fast pipelined R2)", got, 500<<10)
	}
}

// Review finding 1A: after a gatherForget idle pause, a single slow small op
// must persist the clamped room (gatherFirstBytes = 1 MiB) rather than leaving
// stale 16 MiB room intact while refreshing p.last.
func TestPaceGatherForgetNotResurrectedBySmallSlowOp(t *testing.T) {
	var p gatherPace
	p.mu.Lock()
	p.room = gatherMostBytes // 16 MiB from a prior fast LAN
	p.last = time.Now().Add(-(gatherForget + time.Second))
	p.mu.Unlock()

	if got := p.most(); got != gatherFirstBytes {
		t.Fatalf("precondition: after gatherForget, most() = %d, want %d", got, gatherFirstBytes)
	}

	// Single slow small op on a newly-degraded link must NOT resurrect 16 MiB.
	p.note(128<<10, 6*time.Second, false)
	if got := p.most(); got > gatherFirstBytes {
		t.Fatalf("gatherForget resurrected stale bound: most() = %d, want <= %d", got, gatherFirstBytes)
	}
}

// Review finding 1B: degraded links must still shrink room both when a full op
// carries fewer bytes than room (e.g. gatherMostParts hit) and when slow small
// ops alternate with tiny fast ops.
func TestPaceDegradedLinkFullSmallAndAlternatingOpsShrinkRoom(t *testing.T) {
	t.Run("full op smaller than room scales from bytes", func(t *testing.T) {
		var p gatherPace
		p.mu.Lock()
		p.room = 8 << 20
		p.last = time.Now()
		p.mu.Unlock()

		// 512 KiB full op taking 5 s -> actual 3.5 s fit is ~367 KiB.
		p.note(512<<10, 5*time.Second, true)
		got := p.most()
		if got > 400<<10 {
			t.Fatalf("full 512 KiB op in 5s left bound = %d, want <= %d (~367 KiB)", got, 400<<10)
		}
	})

	t.Run("alternating slow small ops and tiny fast ops still shrink room", func(t *testing.T) {
		var p gatherPace
		p.mu.Lock()
		p.room = 8 << 20
		p.last = time.Now()
		p.mu.Unlock()

		for range 10 {
			p.note(256<<10, 8*time.Second, false)
			p.note(16<<10, time.Second, false)
		}
		got := p.most()
		if got > 512<<10 {
			t.Fatalf("alternating slow small + tiny fast ops left bound stuck at %d, want <= %d", got, 512<<10)
		}
	})
}

// Review finding 1C: round completion timestamps must be captured when in.kept
// returns (in the goroutine), not when the writeRounds loop dequeues r.kept,
// so a stall in putMore/mark cannot subtract R1's own slow commit latency.
func TestPacePrevKeptStampedAtCompletionNotDequeue(t *testing.T) {
	wasAim, wasParallel := gatherAim, roundsParallelAfter
	gatherAim = 100 * time.Millisecond
	roundsParallelAfter = 5 * time.Millisecond
	defer func() { gatherAim, roundsParallelAfter = wasAim, wasParallel }()

	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)

	a, c := startQuietApp(t)
	const piece = 128 << 10
	fh := a.onVolume(c, "/x", patternedPayload(4<<20, 11))
	pace := &a.srv.Handler().gatherPace
	pace.mu.Lock()
	pace.room = 4 * piece // 512 KiB per round
	pace.last = time.Now()
	pace.mu.Unlock()

	hp := a.helper()
	var writeSeq atomic.Int32
	// Stall putMore on piece 9 (R2's first piece) for 350 ms so both R0.kept
	// and R1.kept finish while the writeRounds loop is blocked in putMore.
	refuse := func(_ uint64, _ int) error {
		if writeSeq.Add(1) == 9 {
			time.Sleep(350 * time.Millisecond)
		}
		return nil
	}
	var commitMu sync.Mutex
	onSent := func(mark uint64) { time.Sleep(10 * time.Millisecond) }
	onKept := func(mark uint64) error {
		commitMu.Lock()
		defer commitMu.Unlock()
		if mark == 8 { // R1 genuinely commits slowly (260 ms >> gatherAim 100 ms)
			time.Sleep(260 * time.Millisecond)
		} else {
			time.Sleep(10 * time.Millisecond)
		}
		return nil
	}
	hp.refuse.Store(&refuse)
	hp.onSent.Store(&onSent)
	hp.onKept.Store(&onKept)

	free := a.holdLine("x")
	answers := make([]chan uint32, 12)
	payloads := make([][]byte, 12)
	for i := range 12 {
		payloads[i] = bytes.Repeat([]byte{byte('a' + i)}, piece)
		answers[i] = a.inLine(c, fh, uint64(i*piece), payloads[i])
	}
	free()
	for i, ch := range answers {
		if st := a.resend(c, fh, uint64(i*piece), payloads[i], <-ch); st != stOK {
			t.Fatalf("WRITE %d: status %d", i, st)
		}
	}
	got := pace.most()
	t.Logf("bound after slow-commit R1 masked by R2 putMore stall = %d", got)
	if got > 350<<10 {
		t.Fatalf("loop-stamped prevKept erased R1's slow commit: bound = %d, want <= %d", got, 350<<10)
	}
}
