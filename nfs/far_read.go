package nfs

import (
	"errors"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// A READ THAT NEEDS THE FAR SERVER (far_line.go has the line).
//
// On a far link such a READ
//
//  1. gives its place among the 128 READs of the NFS server back. It only
//     waits. A READ of a file that is on this machine takes the place and is
//     answered at once. The place goes back before the first trip: the
//     question for the true size of the file (farAsk), which every READ of a
//     small file asks, because the client asks for more bytes than the file
//     has;
//  2. waits in a line, with a buffer of its own length and not of 1 MiB: the
//     small ones in farLine, the long ones for one of the bulk places
//     (readQoS), as before;
//  3. opens the file and reads the bytes in its turn. The open is the first of
//     the two trips. Before, every READ began it at once, ahead of the lane
//     (open_overlap.go); now only a few do (farOpensAheadMax), so that
//     hundreds of opens do not take the places of the helper from the reads.
//     For a folder of files the open is made by the question for the size,
//     and the turn finds the file open;
//  4. is told to come again after farSilence, wherever it is. Its turn stays:
//     the bytes come, and the READ that comes again joins it
//     (pendingFUSEReadResults) or finds them on this machine (a pass). When
//     nobody can take the bytes any more (the file was changed, the helper is
//     a new one, the volume stops) a turn that has not begun leaves the line;
//  5. gives its place in the line back when the read of the bytes takes too
//     long (farHoldSmall, farHoldLong). The read goes on.
//
// Without macFUSE the gate for FUSE calls (fusedatagate.go) is not asked: it
// protects macFUSE, and here is none. The width of the line and the places of
// the helper are the limits. With macFUSE the gate stays as it is, and the
// read waits for it (acquireFUSEDataWithin).

// farPlace is a place in a line for the far server.
type farPlace interface {
	// wait returns true when the turn begins, false when gone or stop closed first.
	wait(gone, stop <-chan struct{}) bool
	// back gives the place back while the read goes on; end follows all the same. false:
	// not now, too many reads do that already.
	back(atServer time.Duration) bool
	// end gives the place back. atServer is how long the trip for the bytes
	// took, 0 when the bytes were on this machine. pass: this READ was told to
	// come again and does not wait a second time.
	end(atServer time.Duration, pass *pendingReadKey)
}

// farLongWaitingMax bounds the long READs that wait for a bulk place. Each
// holds two buffers of up to 1 MiB: its own, and the one for the answer.
const farLongWaitingMax = 256

// farLongOverdueMax bounds the long reads that go on without their bulk place. With the
// four that have one they are the 8 that the gate of a far link lets through (fusedatagate.go),
// which was the limit before the line.
const farLongOverdueMax = 4

var farLongWaiting, farLongOverdue atomic.Int64

// bulkPlace is one of the places for long reads (readQoS.bulk), for a READ
// that waits for it without a place of the NFS server.
type bulkPlace struct {
	q       *readQoS
	waiting bool

	mu          sync.Mutex
	late, ended bool
}

func (b *bulkPlace) wait(gone, stop <-chan struct{}) bool {
	defer func() {
		if b.waiting {
			b.waiting = false
			farLongWaiting.Add(-1)
		}
	}()
	select {
	case b.q.bulk <- struct{}{}:
		return true
	case <-gone:
	case <-stop:
	}
	return false
}

func (b *bulkPlace) back(time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.late || b.ended {
		return true
	}
	if farLongOverdue.Add(1) > farLongOverdueMax {
		farLongOverdue.Add(-1)
		return false
	}
	b.late = true
	<-b.q.bulk
	return true
}

func (b *bulkPlace) end(time.Duration, *pendingReadKey) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ended = true
	if b.late {
		farLongOverdue.Add(-1)
	} else {
		<-b.q.bulk
	}
}

// farBackAgain is the time between two tries of back.
const farBackAgain = time.Second

// farHold gives the place back when the read that begins now has not ended after hold.
// learn: the line may learn from the read. The caller calls ended when it has.
func farHold(place farPlace, hold time.Duration, learn bool) (ended func()) {
	start, over := time.Now(), make(chan struct{})
	go func() {
		timer := time.NewTimer(hold)
		defer timer.Stop()
		for {
			select {
			case <-over:
				return
			case <-timer.C:
			}
			took := time.Duration(0)
			if learn {
				took = time.Since(start)
			}
			if place.back(took) {
				return
			}
			timer.Reset(farBackAgain)
		}
	}()
	return func() { close(over) }
}

// farOpenError is an open that failed in the turn of a READ. It is no failed read: there is
// no open file on which to try again, and the error leads somewhere ("replaced" to the new
// file, "helper away" to "come again").
type farOpenError struct{ err error }

func (e *farOpenError) Error() string { return "open for a far read: " + e.err.Error() }
func (e *farOpenError) Unwrap() error { return e.err }

// farRoute reports whether a read of n bytes at off waits for the far server
// in a line: the link is far or thin (the lanes are active), and the name is
// not one whose bytes also go into the cache of small metadata files. Offline
// nothing goes to the far server, so nothing waits for it.
func (f *cachedFile) farRoute(off int64, n int) bool {
	return farLineOn && n > 0 && !pin.IsOffline() && f.handler != nil && f.handler.farLine != nil && f.reads != nil && defaultReadQoS.active() &&
		!isAppleDoubleNFSPath(f.name) && !cacheableMetaName(path.Base(f.name))
}

// farKey names a read for the READ that comes again. The epoch of the engine
// is not in it: a new epoch forgets every pending read (flushStaleReads).
func (f *cachedFile) farKey(off int64, n int) *pendingReadKey {
	if f.cachedInfo == nil || f.inode == 0 || syntheticInode(f.inode) || !pendingReadJoinEnabled() {
		return nil
	}
	return &pendingReadKey{
		name: f.name, ino: f.inode, size: f.cachedInfo.size, mtime: f.cachedInfo.mtime.UnixNano(),
		version: f.cacheIdentity.Version, off: off, n: n,
	}
}

// farRead is the read of farRoute. took is the time of the read itself,
// without the wait in the line. notHere: the app's own reader of the block
// cache found that the block is not on this machine, so the read is a trip to
// the server, and the line may learn from it.
func (f *cachedFile) farRead(p []byte, off int64, notHere bool) (n int, took time.Duration, err error) {
	h := f.handler
	// From here the READ waits for the far server, also when it joins the
	// read of the READ before it.
	arrived := f.farArrive()
	whole, hold := farSilence, farHoldLong // read once: the call below may go on after this READ was answered
	silence := max(time.Until(arrived.Add(whole)), time.Millisecond)
	key := f.farKey(off, len(p))
	if key != nil {
		if n, err, ok := pendingFUSEReadResults.join(*key, p, silence); ok {
			if errors.Is(err, errFUSETimeout) {
				jmlog.Debug("a READ that came again waits for its bytes once more", "path", f.name, "offset", off, "len", len(p))
			}
			return n, 0, err
		}
	}
	var place farPlace
	if off == 0 && len(p) <= farSmallMax {
		turn, err := h.farLine.enter(key, len(p))
		if err != nil {
			return 0, 0, errFUSETimeout
		}
		place, hold = turn, farHoldSmall
	} else {
		if farLongWaiting.Add(1) > farLongWaitingMax {
			farLongWaiting.Add(-1)
			return 0, 0, errFUSETimeout
		}
		place = &bulkPlace{q: defaultReadQoS, waiting: true}
	}
	var epoch uint64
	if key != nil {
		epoch = pendingFUSEReadResults.epoch(key.ino, key.name) // before the read starts
	}
	// A buffer of the READ's own length, and its own: the call may go on after
	// the READ was told to come again.
	tmp := make([]byte, len(p))
	gone := make(chan struct{}) // nobody can take the bytes
	turn := &pendingTurn{leave: sync.OnceFunc(func() { close(gone) })}
	var readNS atomic.Int64
	var reading atomic.Bool // the trip for the bytes has begun
	reads, ref, fusePath, gated := f.reads, f.readRef(), f.fusePath, h.engine.Caps().UsesFUSE
	call := func(buf []byte, off int64) (int, error) {
		if !place.wait(gone, h.farStop) {
			return 0, errFUSETimeout
		}
		began := time.Now()
		turn.began.Store(&began)
		ok, atServer := false, time.Duration(0)
		defer func() {
			var pass *pendingReadKey
			if ok && key != nil && time.Since(arrived) >= whole {
				pass = key // the READ was told to come again: it does not wait again
			}
			place.end(atServer, pass)
		}()
		select {
		case <-gone: // at the same moment as the turn began
			return 0, errFUSETimeout
		default:
		}
		if pin.IsOffline() { // since the READ came: it comes again, and takes the way for that
			return 0, errFUSETimeout
		}
		l, err := f.farLease(reads, ref, fusePath)
		if err != nil {
			return 0, &farOpenError{err}
		}
		read, unused := leasedRead(l)
		if gated {
			release, admitted := acquireFUSEDataWithin(2 * whole) // from here, however long the READ waited for its turn
			if !admitted {
				unused()
				noteFUSEDataRefused()
				return 0, errFUSETimeout
			}
			defer release()
		}
		defer foregroundDemand.begin()()
		reading.Store(true)
		ended := farHold(place, hold, notHere)
		start := time.Now()
		n, err := read(buf, off)
		readTook := time.Since(start)
		ended()
		readNS.Store(int64(readTook))
		if n >= demandSlowPreadMin && readTook > demandSlowPread {
			noteDemandSlowPread() // demand_first.go, rule 4: two in a minute find the link slow
		}
		ok = n > 0 && (err == nil || errors.Is(err, io.EOF))
		// The line learns from the trip for the bytes. Bytes that the engine
		// had on this machine say nothing about the link, and one such read
		// that took 3 ms on a busy machine would make every real trip look a
		// hundred times too slow. So the block must be known to be absent.
		if ok && notHere && readTook >= coldSubreadDurFor(n) {
			atServer = readTook
		}
		return n, err
	}
	n, err, done, late := readAtCallBoundedLate(call, tmp, off, silence, nil)
	if !done {
		if key == nil || !pendingFUSEReadResults.adoptUntil(*key, tmp, late, epoch, turn) {
			turn.leave() // nobody can take its bytes: it leaves the line
		}
		if reading.Load() {
			noteDemandJukebox() // the read itself was too slow, not the line: rule 4
		}
		jmlog.Debug("a READ waited for the far server too long and comes again; its turn stays",
			"path", f.name, "offset", off, "len", len(p), "waited_ms", time.Since(arrived).Milliseconds())
		return 0, 0, errFUSETimeout
	}
	if n > 0 {
		copy(p, tmp[:n])
	}
	return n, time.Duration(readNS.Load()), err
}

// farArrive is the moment from which this READ waits for the far server. Its
// place in the NFS server goes back. The first call counts: farSilence runs
// from it, through the question for the size and the read.
func (f *cachedFile) farArrive() time.Time {
	if f.farArrived.IsZero() {
		f.farArrived = time.Now()
	}
	if f.leavePlace != nil {
		f.leavePlace()
	}
	return f.farArrived
}

// farAsksMax is how many READs ask the far server for the true size of their
// file at once (AuthoritativeSize: the open and the stat, one trip without
// macFUSE). Every READ of a small file asks: the client wants a whole block,
// and the app does not trust its own list for the end of a file.
//
// Before, the READ kept its place in the NFS server for this trip, and up to
// 128 asked at once: files that are on this machine waited behind them for a
// place (7 s with macFUSE in the lab), and on a full link a question that took
// longer than 2 s gave the program "input/output error" (2 to 12 of 500 files
// before the line, 84 with a line of 47).
//
// The open that a READ begins ahead (farOpensAheadMax) is the same trip; a
// file that has it is through here at once.
//
// 24: one question is one trip, so 24 at once are 120 files in a second on a
// link of 200 ms, more than the line of 64 reads. With 12 they were the
// narrow place (lab: 500 files in 7.5 s, and in 4.8 s without a limit).
const farAsksMax = 24

var (
	farAsks   = make(chan struct{}, farAsksMax)
	farAsking atomic.Int64 // READs that wait for one of farAsks
)

// farAsk waits for one of the farAsksMax questions, in the order of arrival,
// without a place in the NFS server. done gives it back; more calls do
// nothing. After farSilence, or with farWaitingMax READs before it, the READ is
// told to come again.
func (f *cachedFile) farAsk() (done func(), err error) {
	arrived := f.farArrive()
	done = sync.OnceFunc(func() { <-farAsks })
	select {
	case farAsks <- struct{}{}:
		return done, nil
	default:
	}
	if farAsking.Add(1) > farWaitingMax {
		farAsking.Add(-1)
		return nil, errFUSETimeout
	}
	defer farAsking.Add(-1)
	wait := time.NewTimer(max(time.Until(arrived.Add(farSilence)), time.Millisecond))
	defer wait.Stop()
	select {
	case farAsks <- struct{}{}:
		return done, nil
	case <-wait.C:
	case <-f.handler.farStop:
	}
	return nil, errFUSETimeout
}

// farLease is the open of the file, inside the turn. When the READ has gone
// (it was told to come again), the bytes still come: for the READ that comes
// again.
func (f *cachedFile) farLease(reads *readHandlePool, ref NodeRef, fusePath string) (*readHandleLease, error) {
	l, err := f.ensureLease()
	if err == nil || !errors.Is(err, os.ErrClosed) {
		return l, err
	}
	return openReadLease(reads, ref, fusePath)
}

// GiveReadPlace implements internal/nfs.ReadPlaceGiver: leave gives the place
// of this READ among those that the NFS server works on back.
func (f *cachedFile) GiveReadPlace(leave func()) { f.leavePlace = leave }

// farLineWidth is the most small READs at the far server at once, for this
// handler's engine.
func (h *JuiceMountHandler) farLineWidth() int {
	if farWidthEnv > 0 {
		return farWidthEnv
	}
	if h.engine.Caps().UsesFUSE {
		return farWidthMaxFUSE
	}
	return farWidthMaxDirect
}

var farLineStats struct {
	sync.Mutex
	line *farLine
}

// The line in /metrics: a limit that nobody can see cannot be tuned or
// trusted (see the same note in fusedatagate.go). The line is that of the
// handler that was made last.
func init() {
	metrics.Default().SetFarLineProvider(func() *metrics.FarLineSnapshot {
		farLineStats.Lock()
		l := farLineStats.line
		farLineStats.Unlock()
		if l == nil {
			return nil
		}
		width, running, waiting, best := l.state()
		return &metrics.FarLineSnapshot{
			Width: width, Running: running, Waiting: waiting, BestMS: best.Milliseconds(), AskMS: l.askCost().Milliseconds(),
			OpensAhead: farOpensAhead.Load(), LongWaiting: farLongWaiting.Load(),
			Overdue: int64(l.overdueNow()), LongOverdue: farLongOverdue.Load(),
			Asking: len(farAsks), AskWaiting: farAsking.Load(),
		}
	})
}
