package nfs

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// WHO HAS THE FILE OPEN?
//
// NFS has no "close". The end of a save was a guess: a COMMIT, and then silence
// (earlyLocked, front_early.go). macOS sends a COMMIT whenever it writes a file out, which
// it does every 30 s, and each time any program opens the file. So a program that writes,
// pauses and writes again looked like one that was done.
//
// The kernel of this Mac knows which program has which file open for writing, and it
// tells the programs of the same person (internal/openfiles). One goroutine here asks it,
// for all saves, and leaves what it heard on each save. The rule of the end reads that
// (whoLocked):
//
//	open       a program has the file open for writing. The save does not end, however
//	           long it is silent: a new file gets no name, a save over a file does not
//	           replace it. The bytes of a large one go up into the hidden file meanwhile,
//	           as for every large save that waits for its name. After whoLongest of
//	           silence it ends all the same, as it did by silence: a file that stays
//	           open for hours must reach the server
//	closed     a program was seen with the file open, its close is over with every WRITE,
//	           and two later looks saw nobody. The save ends now
//	not known  everything else. The rules of front_early.go decide, as before
//
// "Closed" is never said because nobody was seen. It needs all of this:
//
//   - A look saw a program with the file open for writing, by the number of the file that
//     the WRITEs of the save came through. Finder copies through a helper of root, and a
//     look of the person does not see the files of root: for such a save nobody is ever
//     seen, and that says nothing.
//   - Every WRITE of the save came from a user whose programs the look reads (the uid of
//     its credential). A WRITE that names no user counts as one of somebody else. So does
//     every WRITE of a mount that was made with AUTH_NONE.
//   - Nothing of the close is on its way: the last COMMIT is the one of the close, or each
//     program that was seen with the file has ended. macOS takes the file away from its
//     program first, and then sends the last WRITEs and one COMMIT (nfs_vnop_close, nfs_flush). A
//     COMMIT that comes while a program has the file is a flush, and it says nothing about
//     what follows: the last WRITEs of a close were seen to stand still on a Mac for up to
//     30 s. So the server asks who has the file before it answers a COMMIT
//     (askAtCommit): a program that waits for its flush cannot close the file meanwhile. Only
//     when nobody has it then was that COMMIT the one of a close. When no program is known
//     to have it, the question is a walk: one can have opened the file since the last look.
//     A program that flushes its file and then closes it without a change sends no COMMIT at
//     the close. While it runs, nothing tells that close from one whose last WRITEs stand
//     still. When it has ended, and its parent has taken note of it, all its closes are over,
//     with their WRITEs (proc_exit of macOS closes the files first): a copy tool, a script.
//   - A look after that read every program and saw nobody with the file, and so did a
//     second one that began whoSettle later or more. A program that opened the file again
//     and still has it is seen by the second one. macOS keeps some files of its own agents
//     secret; those are no file that a look saw before (openfiles.Look.Skipped), so such a
//     look counts, unless the secret one is the descriptor that the save was seen with.
//     The two lie five seconds apart, the usual silence after a COMMIT, for two reasons. A
//     program can have opened the file, written its header and closed it again between two
//     looks, with that last WRITE still on its way. And threads of the macOS kernel send a
//     COMMIT of their own while a close still sends (nfs_buf_commit_thread): nobody has the
//     file then, and its last WRITEs are to come.
//   - No WRITE came since the COMMIT, and none waits in line for its turn (writeInLine). A
//     WRITE after the COMMIT of a close is a new change, by a memory map or by a program
//     that opened the file again. It needs a program that a new look sees.
//   - All of it was heard about one mount. A volume that went away took the open files of
//     its programs along, and nobody closed them. What was seen on another mount is
//     forgotten (whoMount).
//
// Without either of the two the save ends by silence, and that counts from the moment
// at which a program can last have had the file (idleLocked), not from the last WRITE: a
// program can have paused for minutes before it closed the file.
//
// A file that got its last name or a date and stays open ends after nameQuiet of silence
// (idleLocked): an editor keeps its project open for hours.
//
// Only a save of whoFirstBytes or more asks. A smaller file that a program keeps open (a
// lock, a marker) must get its name at once: teammates read it. So must the files that
// other programs look at while they change (liveNameRe). And a file that a program writes
// in one piece is open for less time than a look takes: it is never seen, and it ends as
// before.
//
// The goroutine asks one question at a time and holds no lock while it does. Nobody waits
// for it: a WRITE, the sweeper, an eject and a Quit read what it left, and an answer that
// is older than whoFresh is "not known". A look can stand still in the kernel, at a file
// of a network volume whose server is silent; then nothing more is asked, and every save
// is "not known". Only a COMMIT waits for its own question, for whoCommitWait at most.
// It looks only while a save waits for an answer, and it pays for each look before the next:
// a walk over all programs waits until the looks before it are down to
// 1/whoShare of the time. The short question about a save that is open does not wait for
// that, or the save would be "not known" in the meantime and could end by silence. It
// costs some microseconds, and comes once a second for each such save then (whoPoor).
//
// The walks of COMMITs pay from the same budget (whoWatch.paid). Three rules keep them apart:
//
//   - Each walk reserves its likely cost in flight before it begins (whoWatch.book), and
//     releases that reservation when it settles its real cost (whoWatch.walked) or aborts
//     (whoWatch.unbook). At most one COMMIT walk runs at a time; concurrent COMMITs that
//     arrive while one is in flight coalesce onto one shared follow-up walk that begins
//     after them, so simultaneous closes are recognized promptly without walk spikes.
//   - The goroutine leaves whoKeep of the saved time to the COMMITs (and one walk's cost
//     plus a small margin while settling closing saves). A copy of many files wants a walk
//     for each new file, and would take every walk the moment it is paid for; the COMMIT
//     of a close would then never get one, and count as a flush.
//   - A save that no look has answered yet waits for its first walk whoFirstWait at most,
//     paid or not, and a 1–16 MiB save defers its 5 s small-file silence end until that
//     first look finishes (capped at whoFirstCap). Forced first walks never deepen budget
//     debt below zero (nor forgive pre-existing debt), keeping steady-state copies within
//     1 % CPU and leaving the COMMIT budget intact.
//
// The budget counts in Go's steady clock: a clock of the Mac that is set back stops no look.
//
// Nothing of this is written to disk. After a stop no save is known to be closed by it.

const (
	// whoFirstBytes: a save is looked at for the first time when it has this much, and
	// only such a save is held while its program has it open. Locks and markers are
	// smaller, and a teammate must see them at once.
	whoFirstBytes = int64(1) << 20
	// whoPoll lies between two short questions about a save that is silent.
	whoPoll = 250 * time.Millisecond
	// whoPoor lies between them for a save that is written, and for every save while the
	// looks have used up their share. It is well below whoFresh: a save whose program was
	// seen stays "open" as long as the kernel says so, whatever a walk has to wait for.
	whoPoor = time.Second
	// whoSoon: the last WRITE of a close is still being answered when its COMMIT comes.
	whoSoon = 20 * time.Millisecond
	// whoEnded is the longest time between two questions whether a program has ended.
	whoEnded = 2 * time.Second
	// whoFresh: "open" counts for so long after the kernel said it last.
	whoFresh = 3 * time.Second
	// whoSettle lies between the two looks that must both see nobody (whoWatch.settle).
	whoSettle      = smallSpoolFinalizeIdle // the usual silence after a COMMIT
	whoLongestWait = 10 * time.Minute       // whoLongest, unless a test changes it
	// whoShare and whoBank: looks take at most 1/whoShare of the time, and up to whoBank
	// of look time can be saved for a moment in which several saves end.
	whoShare = 100
	whoBank  = 200 * time.Millisecond
	// whoKeep of whoBank is for the walks of COMMITs: the goroutine walks only above it.
	whoKeep = whoBank / 2
	// whoWalkGuess is the least that a walk is booked at before it runs (whoWatch.walkCost).
	whoWalkGuess = 30 * time.Millisecond
	// whoClosingKeep is the bank floor reserved for COMMIT walks while the goroutine runs
	// settle walks for closing saves: one default walk plus a small jitter margin.
	whoClosingKeep = whoWalkGuess + 5*time.Millisecond
	// whoFirstWait is the longest that a save which no look has answered yet waits for a walk.
	// At 10 s even an 80–100 ms walk stays at <= 1 % CPU; 1–16 MiB saves defer their 5 s
	// small-file silence end until this first look runs (bounded by whoFirstCap).
	whoFirstWait = 10 * time.Second
	// whoFirstCap caps how long a 1–16 MiB save defers its 5 s silence end while waiting for
	// its first walk, so a broken or stuck walker can never hang a save.
	whoFirstCap = whoFirstWait + 3*time.Second
	// whoSecretNames: so many programs with secret files are named in the log at most.
	whoSecretNames = 64
	// whoLookLimit: a look that took longer saw the first program and the last one at
	// moments too far apart to say "nobody".
	whoLookLimit = 2 * time.Second
	// whoCommitRest: after a COMMIT that waited for whoCommitWait in vain, no COMMIT asks
	// for so long. whoCommitAsks is how many can ask at once.
	whoCommitRest = 10 * time.Second
	whoCommitAsks = 8
	// whoAwakeStep is the longest that one tick of the sweeper adds to the awake clock.
	whoAwakeStep = 2 * time.Second
)

// testWhoFirstWait and testWhoFirstCap override whoFirstWait / whoFirstCap when
// non-zero (tests only; atomic because whoStop does not join whoLoop).
var (
	testWhoFirstWait atomic.Int64
	testWhoFirstCap  atomic.Int64
)

func effectiveWhoFirstWait() time.Duration {
	if d := time.Duration(testWhoFirstWait.Load()); d > 0 {
		return d
	}
	return whoFirstWait
}

func effectiveWhoFirstCap() time.Duration {
	if d := time.Duration(testWhoFirstCap.Load()); d > 0 {
		return d
	}
	return whoFirstCap
}

// whoLongest is how long a save with its file open may be silent before it ends by
// silence: the time counts only while the Mac is awake (whoWatch.awake).
var whoLongest = whoLongestWait

// whoSlow: a question that takes longer is in the log.
var whoSlow = 10 * time.Second

// whoCommitWait is how long a COMMIT waits for the answer to its question. As a rule that
// takes less than the write to the local disk, which goes on at the same time.
var whoCommitWait = 100 * time.Millisecond

// OpenFiles answers which programs have files of the volume open for writing. Both calls
// can stand still in the kernel.
type OpenFiles interface {
	// Mount is the number of the mount that the answers are about. The next mount of the
	// same volume has another one.
	Mount() [2]int32
	Writers() (openfiles.Look, error)
	Holds(openfiles.Holder) (bool, error)
	// Ended reports whether none of the programs is there any more, not even one that is
	// closing its files at its end.
	Ended(pids []int32) (bool, error)
}

type volumeFiles struct{ v openfiles.Volume }

func (f volumeFiles) Mount() [2]int32                        { return f.v.FSID }
func (f volumeFiles) Writers() (openfiles.Look, error)       { return openfiles.Writers(f.v) }
func (f volumeFiles) Ended(pids []int32) (bool, error)       { return openfiles.Ended(pids) }
func (f volumeFiles) Holds(h openfiles.Holder) (bool, error) { return openfiles.Holds(f.v, h) }

// OpenFilesOf asks the kernel of this machine about volume v.
func OpenFilesOf(v openfiles.Volume) OpenFiles { return volumeFiles{v} }

// seesUser reports whether a look reads the programs of uid. A test puts its own rule here.
var seesUser = openfiles.Sees

// whoSays is what is known about the program of a save.
type whoSays int

const (
	whoNotKnown whoSays = iota
	whoOpen
	whoClosed
)

// writeSender is who sent a WRITE: the number of the file in its handle, which is the
// number that the kernel shows for the open file, and the user of its credential.
type writeSender struct {
	file  uint64
	uid   uint32
	named bool
}

// whoMount names one mount of the volume: its number, and how often the volume was gone
// before, because a number can come again.
type whoMount struct {
	number [2]int32
	gone   int64
}

// whoState is what the looks left on one save. Guarded by SpoolEntry.mu. Memory only.
type whoState struct {
	file   uint64 // the number that its WRITEs came through; 0: none yet
	hidden bool   // a WRITE came from a user that no look reads, or named none
	// hiddenUID and hiddenNamed are what that WRITE said, for the log (hiddenSaid).
	hiddenUID               uint32
	hiddenNamed, hiddenSaid bool
	watched                 bool               // the goroutine has a question about it
	mount                   whoMount           // where the program was seen
	looked                  time.Time          // the begin of the last look that had an answer about it; zero: look now
	seen                    time.Time          // the begin of the last look that saw a program with it; zero: never, or that says nothing now
	told                    time.Time          // when the kernel last said that a program has it
	maybe                   time.Time          // the last moment at which a program can have had it: the silence begins there (idleLocked)
	asked                   time.Time          // the last short question, with an answer or without
	holders                 []openfiles.Holder // who has it: the short question asks about them
	left                    time.Time          // the begin of the question that found it closed by all of them
	pids                    []int32            // each program that was seen with it
	ofClose                 bool               // its last COMMIT came after the program had closed it, or each program in pids has ended; and nothing came since
	nobody                  time.Time          // the begin of the first look after that which saw nobody; zero: none
	sure                    time.Time          // the begin of a second one, whoSettle later or more
	since                   time.Time          // when it was forgotten: a look that began before says nothing
	again                   bool               // it was forgotten with its mount: the next WRITE wants a look
	wrote                   time.Time          // the last WRITE
	commit                  time.Time          // the last COMMIT
	signed                  time.Time          // the last sign of its end: a new name or a date
	awake                   time.Duration      // the awake clock at the last WRITE
	said                    whoSays            // what the log said last
}

// whoWatch is the goroutine's state, one for a store.
type whoWatch struct {
	ask   atomic.Pointer[func() OpenFiles]
	wake  chan struct{}
	sweep chan struct{} // tells the sweeper to look now: a save can end
	stop  chan struct{}
	once  sync.Once
	ended sync.Once

	mu    sync.Mutex
	saves map[*SpoolEntry]struct{} // those that wait for an answer

	// inLine counts the WRITEs of each file that the server has read and not done yet.
	lineMu sync.Mutex
	inLine map[uint64]int

	settle        atomic.Int64 // whoSettle, unless a test changes it
	gone          atomic.Int64 // how often the volume was not there
	atCommit      atomic.Int64 // questions of COMMITs that run
	commitMu      sync.Mutex
	commitRunning bool         // a walk for a COMMIT is in flight: at most one at a time
	commitBegan   time.Time    // when the running COMMIT batch began
	commitDone    time.Time    // when the last COMMIT walk batch finished (brief tail so markCommitted lands before settle walk)
	commitNext    *commitBatch // at most one booked shared follow-up walk waiting behind it
	commitRest    atomic.Int64 // whoClock: no COMMIT asks before this
	commitLate    atomic.Int64 // COMMITs that waited for whoCommitWait in vain
	// paid is the settled budget of every look, of the goroutine and of COMMITs (whoClock):
	// when the completed looks so far are down to 1/whoShare of the time. Up to whoBank of
	// look time ahead of now is allowed, less in-flight booked walks (bankAt). payAt is the
	// latest moment of a payment or booking: a clock that reads earlier counts from there.
	budgetMu   sync.Mutex
	paid       atomic.Int64
	payAt      atomic.Int64
	booked     atomic.Int64 // ns of in-flight booked walk time
	walkTook   atomic.Int64 // ns of the last completed walk: what the next one books (walkCost)
	missedSaid atomic.Bool
	// secretSaid names each program whose secret files the log told of (whoSaySecret).
	secretMu   sync.Mutex
	secretSaid map[string]bool

	// awake counts the time in which the sweeper ran: a Mac that sleeps in the middle
	// of an export has not been silent for that long.
	awake  atomic.Int64
	ticked atomic.Int64 // UnixNano of the sweeper's last tick

	// Only the goroutine uses these.
	bank  time.Duration // bankAt of the last turn, less whoKeep
	pause time.Duration // after a question without an answer
	until time.Time
	first time.Time // since when a save that no look answered yet waits for a walk; zero: none

	looks, shorts atomic.Int64 // how many walks and short questions
	spent         atomic.Int64 // ns in them
	waited        atomic.Int64 // ns in which a save waited for an answer: the cost counts against that
	waitsSince    time.Time    // zero: none waits now. Only the goroutine uses it, and costSaid
	costSaid      int64
	userSaid      atomic.Bool
}

// SetOpenFiles names who knows which programs have files of the volume open. ask returns
// nil while the volume is not mounted. Without it nothing is known, and every save ends
// by the rules of front_early.go.
func (s *SpoolStore) SetOpenFiles(ask func() OpenFiles) {
	w := &s.who
	if ask == nil {
		w.ask.Store(nil)
		return
	}
	w.ask.Store(&ask)
	w.once.Do(func() {
		if w.stop == nil {
			return // a store that NewSpoolStore did not make asks nobody
		}
		w.bank = whoBank
		go s.whoLoop()
	})
	s.whoWake()
}

// whoStop ends the goroutine. It does not wait for it: a question can stand still in the
// kernel for ever.
func (s *SpoolStore) whoStop() {
	s.who.ended.Do(func() {
		s.who.once.Do(func() {}) // none starts after this
		if s.who.stop != nil {
			close(s.who.stop)
		}
	})
}

func (s *SpoolStore) whoWake() {
	if s == nil || s.who.wake == nil {
		return
	}
	select {
	case s.who.wake <- struct{}{}:
	default:
	}
}

// whoTick moves the awake clock. The sweeper calls it at each of its looks. It also wakes
// the goroutine while saves wait, so that one which ended leaves its list.
func (s *SpoolStore) whoTick(now time.Time) {
	w := &s.who
	if last := w.ticked.Swap(now.UnixNano()); last != 0 {
		w.awake.Add(int64(min(max(now.Sub(time.Unix(0, last)), 0), whoAwakeStep)))
	}
	w.mu.Lock()
	waiting := len(w.saves) != 0
	w.mu.Unlock()
	if waiting {
		s.whoWake()
	}
}

// whoCountsLocked: the save is one that asks who has it open. The caller holds e.mu.
func (e *SpoolEntry) whoCountsLocked() bool {
	return e.writtenEnd >= whoFirstBytes && !isAppleDoubleNFSPath(e.nfsPath) && !isDerivativePath(e.nfsPath) &&
		!liveNameRe.MatchString(e.nfsPath)
}

// coveredLocked: a COMMIT came after the last byte, and no WRITE waits. The caller holds e.mu.
func (e *SpoolEntry) coveredLocked() bool {
	return e.committed && !e.rec.open && len(e.rec.fresh) == 0 && e.parked == 0 && e.refcount == 0 && !e.awaitsWrite() &&
		!e.writeInLineLocked()
}

// WriteArrived implements internal/nfs.WriteArriver. A WRITE can wait for a place and for its
// turn long before its save hears of it, and the save must not count as closed meanwhile.
func (h *JuiceMountHandler) WriteArrived(handle []byte) (done func()) {
	s := h.spool.Load()
	if s == nil || s.who.ask.Load() == nil {
		return nil
	}
	file, err := h.export.inode(handle)
	if err != nil || file == 0 {
		return nil
	}
	w := &s.who
	w.lineMu.Lock()
	if w.inLine == nil {
		w.inLine = make(map[uint64]int)
	}
	w.inLine[file]++
	w.lineMu.Unlock()
	return func() {
		w.lineMu.Lock()
		if w.inLine[file]--; w.inLine[file] <= 0 {
			delete(w.inLine, file)
		}
		w.lineMu.Unlock()
	}
}

// writeInLineLocked: the server has a WRITE of the save that is not done. The caller holds e.mu.
func (e *SpoolEntry) writeInLineLocked() bool {
	if e.store == nil || e.who.file == 0 {
		return false
	}
	w := &e.store.who
	w.lineMu.Lock()
	defer w.lineMu.Unlock()
	return w.inLine[e.who.file] > 0
}

// settleTime lies between the two looks that must both see nobody.
func (w *whoWatch) settleTime() time.Duration {
	if d := w.settle.Load(); d != 0 {
		return time.Duration(d)
	}
	return whoSettle
}

// whoTrackingLocked reports that open-file tracking is actively monitoring this
// save (>= 1 MiB, known file number, non-hidden user, active walker).
// The caller holds e.mu.
func (e *SpoolEntry) whoTrackingLocked() bool {
	return e.store != nil && e.store.who.ask.Load() != nil && e.who.file != 0 && !e.who.hidden && e.whoCountsLocked()
}

// whoAwaitsFirstLookLocked reports that open-file tracking is active for this save and no
// walk has answered about it yet. While so, a 1–16 MiB save defers its 5 s small-file
// silence finalize (up to whoFirstCap) so a program that flushed and paused is seen first.
// The caller holds e.mu.
func (e *SpoolEntry) whoAwaitsFirstLookLocked() bool {
	w := &e.who
	return e.store != nil && e.store.who.ask.Load() != nil && w.file != 0 && !w.hidden &&
		w.looked.IsZero() && e.whoCountsLocked()
}

// whoNeedLook clears e.who.looked and advances e.who.since when a COMMIT needed a walk and
// did not get one, so any walk that began earlier cannot stamp it looked and the goroutine
// schedules a fresh walk for a reopened file instead of letting it finalize half-written.
func (e *SpoolEntry) whoNeedLook() {
	e.mu.Lock()
	if len(e.who.holders) == 0 {
		e.who.looked, e.who.since = time.Time{}, time.Now()
	}
	e.mu.Unlock()
}

// whoLocked is the answer for the rule of the end. The caller holds e.mu.
func (e *SpoolEntry) whoLocked() whoSays {
	w := &e.who
	if e.store == nil || e.store.who.ask.Load() == nil || w.file == 0 || w.hidden || w.seen.IsZero() || !e.whoCountsLocked() {
		return whoNotKnown
	}
	if e.writeInLineLocked() {
		return whoOpen // bytes of it are on their way
	}
	if !w.nobody.IsZero() {
		if !w.sure.IsZero() && e.coveredLocked() {
			return whoClosed
		}
		if time.Since(w.nobody) <= e.store.who.settleTime()+whoFresh {
			return whoOpen // not yet: the second look has not come
		}
		return whoNotKnown
	}
	if time.Since(w.told) <= whoFresh {
		return whoOpen
	}
	return whoNotKnown
}

// heldLongLocked: the Mac was awake for whoLongest since the last WRITE. The caller holds e.mu.
func (e *SpoolEntry) heldLongLocked() bool {
	return time.Duration(e.store.who.awake.Load())-e.who.awake >= whoLongest
}

// whoForgetLocked: the mount on which the program was seen is gone, or a WRITE came after the
// close. What was seen says nothing any more. The caller holds e.mu.
func (e *SpoolEntry) whoForgetLocked() {
	w := &e.who
	if w.since = time.Now(); !w.seen.IsZero() {
		w.maybe = w.since
	}
	w.seen, w.looked, w.left, w.nobody, w.sure = time.Time{}, time.Time{}, time.Time{}, time.Time{}, time.Time{}
	w.holders, w.pids, w.ofClose, w.again = nil, nil, false, true
	e.rec.fastRename = false
}

// writtenByLocked notes a WRITE of the save, before it changes anything. The caller holds e.mu.
func (e *SpoolEntry) writtenByLocked(from writeSender) {
	w := &e.who
	if from.file != w.file && from.file != 0 {
		// Another number is another open file for the kernel: what was seen is not of this one.
		*w = whoState{file: from.file, hidden: w.hidden, hiddenUID: w.hiddenUID, hiddenNamed: w.hiddenNamed, hiddenSaid: w.hiddenSaid, watched: w.watched}
	}
	if !from.named || !seesUser(from.uid) {
		w.hidden, w.hiddenUID, w.hiddenNamed = true, from.uid, from.named
	} else if e.store != nil && e.store.who.ask.Load() != nil && !e.store.who.userSaid.Swap(true) {
		jmlog.Info("spool: the WRITEs of this mount name their user, so a save can end when its program closes the file", "uid", from.uid)
	}
	switch {
	case w.ofClose || !w.nobody.IsZero():
		jmlog.Info("spool: a WRITE came after the COMMIT that counted as the one of a close; what was seen of its program does not count any more",
			"path", e.nfsPath, "after_the_commit_ms", time.Since(w.commit).Milliseconds(), "bytes", e.writtenEnd)
		// It came after the COMMIT of the close: what was seen is not the program of this
		// change. A new look finds that one, if it is one that a look can see.
		e.whoForgetLocked()
		w.again = false
	case w.again:
		w.again, w.looked, w.since = false, time.Time{}, time.Now() // on the mount that is there now, a program can have it
	}
	w.wrote = time.Now()
	e.rec.fastRename = false
	if e.store != nil {
		w.awake = time.Duration(e.store.who.awake.Load())
	}
}

// whoWatchLocked gives the save to the goroutine, if it is large enough and there is something
// to ask. The caller holds e.mu, after a WRITE or a COMMIT.
func (e *SpoolEntry) whoWatchLocked() {
	w := &e.who
	if w.watched || w.file == 0 || e.store == nil || e.store.who.ask.Load() == nil || !e.whoCountsLocked() {
		return
	}
	if w.hidden {
		if !w.hiddenSaid {
			w.hiddenSaid = true
			jmlog.Info("spool: a WRITE of this save came from a user whose programs cannot be asked; it ends by silence, as before",
				"path", e.nfsPath, "names_a_user", w.hiddenNamed, "uid", w.hiddenUID)
		}
		return
	}
	if ask, _ := e.whoNextLocked(time.Now(), whoPoll); ask == whoAskNothing {
		return
	}
	w.watched = true
	ww := &e.store.who
	ww.mu.Lock()
	if ww.saves == nil {
		ww.saves = make(map[*SpoolEntry]struct{})
	}
	ww.saves[e] = struct{}{}
	ww.mu.Unlock()
	e.store.whoWake()
}

// whoCommittedLocked notes a COMMIT that is answered next. A look before it does not count.
// closed: its question found that nobody had the file. A program that a look saw since then
// can have written after the question. The caller holds e.mu.
func (e *SpoolEntry) whoCommittedLocked(closed bool) {
	w := &e.who
	w.commit, w.nobody, w.sure = time.Now(), time.Time{}, time.Time{}
	w.ofClose = !w.seen.IsZero() && closed && len(w.holders) == 0
	e.whoWatchLocked()
	if w.watched {
		e.store.whoWake()
	}
}

// commitAsk is the question of one COMMIT.
type commitAsk struct {
	began  time.Time
	closed chan bool
}

type commitWaiter struct {
	e     *SpoolEntry
	mount whoMount
	q     *commitAsk
}

type commitBatch struct {
	booked  time.Duration
	waiters []commitWaiter
}

// askAtCommit asks whether a program has the save open, while a COMMIT of it is on its way:
// the programs that were seen with it, or all when none is known to have it. The answer must come before that of the COMMIT (closedNow):
// only then is it certain that a program which waits for its flush did not close the file
// in between. It holds no lock of the save. nil: there is nothing to ask.
func (e *SpoolEntry) askAtCommit() *commitAsk {
	s := e.store
	if s == nil {
		return nil
	}
	w := &s.who
	ask := w.ask.Load()
	if ask == nil {
		return nil
	}
	e.mu.RLock()
	holders, mount := e.who.holders, e.who.mount
	counts := !e.who.seen.IsZero() && !e.who.hidden && e.whoCountsLocked()
	e.mu.RUnlock()
	now := time.Now()
	if !counts {
		return nil
	}
	if whoClock(now) < w.commitRest.Load() {
		if len(holders) == 0 {
			e.whoNeedLook()
		}
		return nil
	}
	if w.atCommit.Add(1) > whoCommitAsks {
		w.atCommit.Add(-1)
		if len(holders) == 0 {
			e.whoNeedLook()
		}
		return nil
	}
	// At most one COMMIT walk runs at a time, and it reserves its cost now so the goroutine
	// sees it. COMMITs arriving while one runs coalesce onto one shared follow-up walk that
	// begins after them. Down to 0 of the bank is for COMMITs; the goroutine leaves them whoKeep.
	if len(holders) == 0 {
		var start *commitBatch
		var q *commitAsk
		dup := false
		w.commitMu.Lock()
		if !w.commitRunning {
			booked := w.walkCost()
			if w.book(now, 0, booked, false) {
				w.commitRunning = true
				w.commitBegan = now
				q = &commitAsk{began: now, closed: make(chan bool, 1)}
				start = &commitBatch{
					booked:  booked,
					waiters: []commitWaiter{{e: e, mount: mount, q: q}},
				}
			}
		} else if cost := w.walkCost(); max(cost-now.Sub(w.commitBegan), 0)+cost >= whoCommitWait*9/10 {
			// A follow-up walk cannot answer within whoCommitWait: return as a flush now
			// without timing out or triggering commitRest for subsequent closes.
		} else if w.commitNext != nil {
			for _, wt := range w.commitNext.waiters {
				if wt.e == e {
					dup = true
					break
				}
			}
			if !dup {
				q = &commitAsk{began: now, closed: make(chan bool, 1)}
				w.commitNext.waiters = append(w.commitNext.waiters, commitWaiter{e: e, mount: mount, q: q})
			}
		} else {
			booked := w.walkCost()
			if w.book(now, 0, booked, false) {
				q = &commitAsk{began: now, closed: make(chan bool, 1)}
				w.commitNext = &commitBatch{
					booked:  booked,
					waiters: []commitWaiter{{e: e, mount: mount, q: q}},
				}
			}
		}
		w.commitMu.Unlock()
		if q == nil {
			w.atCommit.Add(-1)
			if !dup {
				e.whoNeedLook()
			}
			return nil
		}
		if start != nil {
			go s.runCommitWalks(ask, start)
		}
		return q
	}
	q := &commitAsk{began: now, closed: make(chan bool, 1)}
	go func() {
		defer w.atCommit.Add(-1)
		files := (*ask)()
		if files == nil || s.mountOf(files) != mount {
			q.closed <- false // the goroutine finds that out too, and forgets the program
			return
		}
		holds := s.whoHolds(files, holders)
		w.shorts.Add(1)
		w.spent.Add(int64(time.Since(q.began)))
		e.mu.Lock()
		closed := e.whoToldLocked(holders, holds, q.began)
		e.mu.Unlock()
		q.closed <- closed
	}()
	return q
}

func (w *whoWatch) commitBusy(now time.Time) (bool, time.Duration) {
	w.commitMu.Lock()
	defer w.commitMu.Unlock()
	if w.commitRunning && now.Sub(w.commitBegan) < whoLookLimit {
		return true, whoSoon
	}
	if !w.commitDone.IsZero() {
		if rem := whoSoon - now.Sub(w.commitDone); rem > 0 {
			return true, rem
		}
	}
	return false, 0
}

func (s *SpoolStore) runCommitWalks(ask *func() OpenFiles, batch *commitBatch) {
	w := &s.who
	for batch != nil {
		s.runCommitBatch(ask, batch)
		w.commitMu.Lock()
		batch = w.commitNext
		w.commitNext = nil
		if batch == nil {
			w.commitRunning = false
			w.commitBegan = time.Time{}
			w.commitDone = time.Now()
		} else {
			w.commitBegan = time.Now()
		}
		w.commitMu.Unlock()
	}
}

func (s *SpoolStore) runCommitBatch(ask *func() OpenFiles, batch *commitBatch) {
	w := &s.who
	settled := false
	defer func() {
		if !settled {
			w.unbook(batch.booked)
		}
		for _, wt := range batch.waiters {
			select {
			case wt.q.closed <- false:
			default:
			}
			w.atCommit.Add(-1)
		}
	}()
	files := (*ask)()
	if files == nil {
		return // the goroutine finds that out too, and forgets the program
	}
	mount := s.mountOf(files)
	now := time.Now()
	var match []commitWaiter
	for _, wt := range batch.waiters {
		if wt.mount == mount && now.Sub(wt.q.began) < whoCommitWait {
			match = append(match, wt)
		} else {
			if wt.mount == mount {
				wt.e.whoNeedLook()
			}
			wt.q.closed <- false
		}
	}
	if len(match) == 0 {
		return
	}
	settled = true
	s.whoNobodyBatch(match, files, mount, batch.booked)
}

// whoNobodyBatch is the question of one or more coalesced COMMITs when no program is known
// to have those saves open: one walk answers them all. It pays from the same budget as the
// goroutine; booked is what askAtCommit booked for it.
func (s *SpoolStore) whoNobodyBatch(match []commitWaiter, files OpenFiles, mount whoMount, booked time.Duration) {
	w := &s.who
	settled := false
	defer func() {
		if !settled {
			w.unbook(booked)
		}
	}()
	done := whoTimed("a walk over all programs, for a COMMIT")
	look, err := files.Writers()
	done()
	took := look.Took
	if took <= 0 {
		took = time.Since(look.Began)
	}
	w.looks.Add(1)
	w.spent.Add(int64(took))
	settled = true
	w.walked(took, booked, err == nil, false)
	entries := make([]*SpoolEntry, len(match))
	for i, wt := range match {
		entries[i] = wt.e
	}
	if err != nil {
		if errors.Is(err, openfiles.ErrNoVolume) {
			s.whoNoVolume(entries)
		} else {
			for _, e := range entries {
				e.whoNeedLook()
			}
		}
		for _, wt := range match {
			wt.q.closed <- false
		}
		return
	}
	if mountAfter := s.mountOf(files); mountAfter != mount {
		s.whoForgetOtherMount(entries, mountAfter)
		for _, wt := range match {
			wt.q.closed <- false
		}
		return
	}
	s.whoHeard(entries, look, took, mount)
	for _, wt := range match {
		wt.e.mu.RLock()
		closed := look.Whole && took <= whoLookLimit && len(wt.e.who.holders) == 0 &&
			!wt.e.who.seen.IsZero() && !wt.e.who.since.After(look.Began)
		wt.e.mu.RUnlock()
		wt.q.closed <- closed
	}
}

// closedNow waits for the answer, for whoCommitWait at most. No answer in that time: the
// COMMIT counts as a flush, and for a while no other one waits.
func (q *commitAsk) closedNow(s *SpoolStore) bool {
	if q == nil {
		return false
	}
	select {
	case closed := <-q.closed:
		return closed
	default:
	}
	limit := time.NewTimer(whoCommitWait - time.Since(q.began))
	defer limit.Stop()
	select {
	case closed := <-q.closed:
		return closed
	case <-limit.C:
		s.who.commitRest.Store(whoClock(time.Now().Add(whoCommitRest)))
		if s.who.commitLate.Add(1) == 1 {
			jmlog.Info("spool: a COMMIT waited in vain for the answer who has its file open, and counts as a flush. The next lines about the cost have the number of these",
				"waited_ms", time.Since(q.began).Milliseconds())
		}
		return false
	}
}

func (s *SpoolStore) mountOf(files OpenFiles) whoMount {
	return whoMount{number: files.Mount(), gone: s.who.gone.Load()}
}

// whoTimed writes to the log when a question takes longer than whoSlow. The result ends that.
func whoTimed(question string) (done func() bool) {
	return time.AfterFunc(whoSlow, func() {
		jmlog.Warn("spool: the kernel does not answer who has a file open; until it does, large saves end by silence. "+
			"A file on a network volume whose server is silent can do that",
			"question", question, "waited_s", whoSlow.Seconds())
	}).Stop
}

// whoLoop is the goroutine.
func (s *SpoolStore) whoLoop() {
	w := &s.who
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		next := s.whoStep(time.Now())
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		var due <-chan time.Time
		if next > 0 {
			timer.Reset(next)
			due = timer.C
		}
		select {
		case <-w.stop:
			return
		case <-w.wake:
		case <-due:
		}
	}
}

// whoAsk is what the goroutine must find out about one save.
type whoAsk int

const (
	whoAskNothing whoAsk = iota // until a WRITE or a COMMIT comes
	whoAskLater                 // after a while
	whoAskHolders               // the short question about the programs that had it
	whoAskEnded                 // whether each program that had it has ended
	whoAskAll                   // a walk over all programs
)

// whoNextLocked is what to ask about the save now, or in how long. poll lies between two
// short questions about a save that is silent. The caller holds e.mu.
func (e *SpoolEntry) whoNextLocked(now time.Time, poll time.Duration) (ask whoAsk, in time.Duration) {
	w := &e.who
	if e.closed || e.retired.Load() || w.hidden || w.file == 0 {
		return whoAskNothing, 0
	}
	switch {
	case w.looked.IsZero():
		return whoAskAll, 0
	case len(w.holders) != 0:
		if now.Sub(w.wrote) < whoPoll && !e.coveredLocked() {
			poll = whoPoor // it is written
		}
		last := w.told
		if w.asked.After(last) {
			last = w.asked
		}
		if since := now.Sub(last); since < poll {
			return whoAskLater, poll - since
		}
		return whoAskHolders, 0
	case !w.seen.IsZero() && w.ofClose && w.sure.IsZero():
		if !e.coveredLocked() {
			return whoAskLater, whoSoon
		}
		if e.fastRenameClosedLocked() && !w.looked.After(w.signed) {
			return whoAskAll, 0
		}
		if since := now.Sub(w.nobody); !w.nobody.IsZero() && since < e.store.who.settleTime() {
			return whoAskLater, e.store.who.settleTime() - since
		}
		return whoAskAll, 0
	case !w.seen.IsZero() && !w.ofClose && !w.left.IsZero():
		if !e.coveredLocked() {
			if e.committed {
				return whoAskLater, whoPoll
			}
			return whoAskNothing, 0 // the COMMIT brings it back
		}
		if w.looked.Before(w.left) {
			return whoAskAll, 0 // another program can have it, one that is in no list yet
		}
		// A copy tool ends at once. For a program that runs on, the question comes less often.
		every := min(poll+now.Sub(w.left)/4, whoEnded)
		if since := now.Sub(w.asked); w.asked.After(w.looked) && since < every {
			return whoAskLater, every - since
		}
		return whoAskEnded, 0
	}
	return whoAskNothing, 0
}

// whoWant is a short question that is due.
type whoWant struct {
	e       *SpoolEntry
	holders []openfiles.Holder
	pids    []int32 // without holders: whether these have ended
}

// whoStep does what is due, and returns when it must be called again without a wake
// (0: only a wake). A save about which there is nothing to ask leaves the list: the next
// WRITE or COMMIT brings it back.
func (s *SpoolStore) whoStep(now time.Time) (next time.Duration) {
	w := &s.who
	ask := w.ask.Load()
	w.mu.Lock()
	saves := make([]*SpoolEntry, 0, len(w.saves))
	for e := range w.saves {
		saves = append(saves, e)
	}
	w.mu.Unlock()
	if !w.waitsSince.IsZero() {
		w.waited.Add(int64(now.Sub(w.waitsSince)))
		w.waitsSince = time.Time{}
	}
	if ask == nil || len(saves) == 0 {
		w.first = time.Time{}
		s.whoSayCost()
		return 0
	}
	w.waitsSince = now
	w.bank = w.bankAt(now) - whoKeep
	poll := whoPoll
	if w.bank < 0 {
		poll = whoPoor
	}
	sooner := func(d time.Duration) {
		if d = max(d, time.Millisecond); next == 0 || d < next {
			next = d
		}
	}
	var wants []whoWant
	wantLook, first, closing, left := false, false, false, 0
	for _, e := range saves {
		e.mu.Lock()
		switch ask, in := e.whoNextLocked(now, poll); ask {
		case whoAskNothing:
			e.who.watched = false
			w.mu.Lock()
			delete(w.saves, e)
			w.mu.Unlock()
			e.mu.Unlock()
			continue
		case whoAskLater:
			sooner(in)
		case whoAskHolders:
			wants = append(wants, whoWant{e: e, holders: e.who.holders})
		case whoAskEnded:
			wants = append(wants, whoWant{e: e, pids: e.who.pids})
		case whoAskAll:
			wantLook = true
			first = first || e.who.looked.IsZero()
			closing = closing || (e.who.ofClose && e.who.sure.IsZero())
		}
		left++
		e.mu.Unlock()
	}
	if !first {
		w.first = time.Time{}
	}
	if left == 0 {
		w.waited.Add(int64(time.Since(w.waitsSince)))
		w.waitsSince = time.Time{}
		s.whoSayCost()
		return 0
	}
	if len(wants) == 0 && !wantLook {
		return next
	}
	if now.Before(w.until) {
		sooner(w.until.Sub(now))
		return next
	}
	files := (*ask)()
	if files == nil {
		w.first = time.Time{}
		s.whoNoVolume(saves)
		sooner(s.whoNoAnswer(now))
		return next
	}
	mount := s.mountOf(files)
	for _, e := range saves {
		e.mu.Lock()
		if !e.who.seen.IsZero() && e.who.mount != mount {
			e.whoForgetLocked()
			wantLook, first = true, true
		}
		e.mu.Unlock()
	}
	// A save that no look has answered yet gets its first walk after whoFirstWait, paid or
	// not: the looks of COMMITs beside it can have booked more than that.
	switch {
	case !wantLook || !first:
		w.first = time.Time{}
	case w.first.IsZero():
		w.first = now
	}
	keep := whoKeep
	if closing {
		keep = min(whoKeep, whoClosingKeep) // leave room for a COMMIT walk while settling closes
	}
	firstWait := effectiveWhoFirstWait()
	avail := w.bankAt(now) - keep
	forced := !w.first.IsZero() && now.Sub(w.first) >= firstWait
	commitBusy, commitWait := false, time.Duration(0)
	if !forced {
		commitBusy, commitWait = w.commitBusy(now)
	}
	booked := w.walkCost()
	if !wantLook || commitBusy || !(avail >= 0 || forced) || !w.book(time.Now(), keep, booked, forced) {
		// The short questions do not wait for a walk that waits: without them a save
		// that is open would be "not known" after whoFresh, and could end by silence.
		for _, want := range wants {
			if s.whoShort(files, want) {
				sooner(time.Millisecond)
			}
		}
		if wantLook {
			if commitBusy {
				sooner(commitWait)
			} else {
				avail = w.bankAt(time.Now()) - keep
				sooner(max(-avail*whoShare, time.Millisecond)) // the looks before took their share already
			}
			if !w.first.IsZero() {
				sooner(w.first.Add(firstWait).Sub(now))
			}
		}
		sooner(whoPoll)
		return next
	}
	firstWas := w.first
	w.first = time.Time{}
	look, took, err := func() (openfiles.Look, time.Duration, error) {
		settled := false
		defer func() {
			if !settled {
				w.unbook(booked)
			}
		}()
		done := whoTimed("a walk over all programs")
		look, err := files.Writers()
		done()
		took := look.Took
		if took <= 0 {
			took = time.Since(look.Began)
		}
		settled = true
		w.walked(took, booked, err == nil, forced)
		return look, took, err
	}()
	w.bank -= took
	w.looks.Add(1)
	w.spent.Add(int64(took))
	if err != nil {
		if errors.Is(err, openfiles.ErrNoVolume) {
			s.whoNoVolume(saves)
		} else {
			w.first = firstWas // no answer: keep the save's wait so retry runs right after the pause
		}
		sooner(s.whoNoAnswer(now))
		return next
	}
	w.pause = 0
	if mountAfter := s.mountOf(files); mountAfter != mount {
		s.whoForgetOtherMount(saves, mountAfter)
		sooner(time.Millisecond)
		return next
	}
	s.whoHeard(saves, look, took, mount)
	sooner(time.Millisecond) // what the answers ask for next
	return next
}

// whoNoVolume: the volume is not there. It took the open files of its programs along, by
// force or not, and that is no close.
func (s *SpoolStore) whoNoVolume(saves []*SpoolEntry) {
	s.who.gone.Add(1)
	for _, e := range saves {
		e.mu.Lock()
		e.whoForgetLocked()
		e.mu.Unlock()
	}
}

// whoForgetOtherMount forgets open-file observations that belonged to a different
// mount than mount, preventing a remount-emptied walk from being treated as a close.
func (s *SpoolStore) whoForgetOtherMount(saves []*SpoolEntry, mount whoMount) {
	for _, e := range saves {
		e.mu.Lock()
		if !e.who.seen.IsZero() && e.who.mount != mount {
			e.whoForgetLocked()
		}
		e.mu.Unlock()
	}
}

// confirmFastRenameIfTracked checks synchronously, before RENAME returns to the
// NFS client, that no program holds a tracked (>= 1 MiB) save open. A program
// that closed, reopened, and renamed before an async walk would otherwise leave
// a stale w.ofClose observation and fast-finalize if it closed again shortly
// after RENAME (e.g. with late WRITEs still buffered in the kernel).
func (s *SpoolStore) confirmFastRenameIfTracked(newPath string) {
	if s == nil {
		return
	}
	ask := s.who.ask.Load()
	if ask == nil {
		return
	}
	e, ok := s.LookupActive(newPath)
	if !ok {
		return
	}
	e.mu.RLock()
	candidate := !e.closed && e.whoTrackingLocked() && e.rec.renamed && !e.rec.fastRename &&
		!isSillyRenameTarget(e.nfsPath) && (e.committed || e.writtenEnd == 0) && e.wrongEnds == 0 &&
		len(e.who.holders) == 0 && !e.who.seen.IsZero() && e.who.ofClose && !e.who.left.IsZero() &&
		!e.who.seen.After(e.who.left) && !e.who.told.After(e.who.left) &&
		!e.who.wrote.After(e.who.looked) && e.coveredLocked()
	e.mu.RUnlock()
	if !candidate {
		return
	}
	files := (*ask)()
	if files == nil {
		return
	}
	mountBefore := s.mountOf(files)
	type walkRes struct {
		look openfiles.Look
		took time.Duration
		err  error
	}
	ch := make(chan walkRes, 1)
	go func() {
		look, err := files.Writers()
		took := look.Took
		if took <= 0 {
			took = time.Since(look.Began)
		}
		ch <- walkRes{look: look, took: took, err: err}
	}()
	wait := min(whoCommitWait, 200*time.Millisecond)
	select {
	case res := <-ch:
		if res.err != nil {
			if errors.Is(res.err, openfiles.ErrNoVolume) {
				s.whoNoVolume([]*SpoolEntry{e})
			}
			return
		}
		mountAfter := s.mountOf(files)
		if mountAfter != mountBefore {
			s.whoForgetOtherMount([]*SpoolEntry{e}, mountAfter)
			return
		}
		s.whoHeard([]*SpoolEntry{e}, res.look, res.took, mountBefore)
		if !res.look.Whole || res.took > whoLookLimit {
			return
		}
		e.mu.Lock()
		if !e.closed && e.rec.renamed && !isSillyRenameTarget(e.nfsPath) &&
			len(e.who.holders) == 0 && !e.who.seen.IsZero() && e.who.ofClose &&
			!e.who.left.IsZero() && e.who.signed.After(e.who.left) &&
			!e.who.seen.After(e.who.left) && !e.who.told.After(e.who.left) &&
			!e.who.wrote.After(res.look.Began) && e.who.looked.After(e.who.signed) &&
			!e.who.maybe.After(e.who.signed) && e.coveredLocked() {
			e.rec.fastRename = true
		}
		e.mu.Unlock()
	case <-time.After(wait):
		// Walk did not finish within bound: fail closed (fastRename stays false).
	}
}

// whoNoAnswer: the volume is not there, or the kernel does not say. The next question
// waits, each time twice as long.
func (s *SpoolStore) whoNoAnswer(now time.Time) time.Duration {
	w := &s.who
	w.pause = min(max(2*w.pause, time.Second), 10*time.Second)
	w.until = now.Add(w.pause)
	return w.pause
}

// holds is the answer to a short question.
type holds int

const (
	holdsUnknown  holds = iota // the kernel did not say
	holdsOpen                  // one of the programs has it
	holdsNone                  // none of them has it any more
	holdsNoVolume              // the volume is not there
)

// whoHolds asks whether one of the programs still has the file.
func (s *SpoolStore) whoHolds(files OpenFiles, holders []openfiles.Holder) holds {
	defer whoTimed("does a program still have a file open: " + holders[0].Program)()
	answer := holdsNone
	for _, h := range holders {
		switch still, err := files.Holds(h); {
		case errors.Is(err, openfiles.ErrNoVolume):
			return holdsNoVolume
		case err != nil:
			answer = holdsUnknown
		case still:
			return holdsOpen
		}
	}
	return answer
}

// whoToldLocked puts the answer to a short question on the save, and reports whether the
// programs closed it. The caller holds e.mu.
func (e *SpoolEntry) whoToldLocked(asked []openfiles.Holder, answer holds, began time.Time) (closed bool) {
	w := &e.who
	w.asked = began
	if len(w.holders) == 0 {
		return !w.seen.IsZero() && !w.left.IsZero()
	}
	if w.holders[0] != asked[0] || len(w.holders) != len(asked) {
		return false // a walk saw another program in between
	}
	switch answer {
	case holdsOpen:
		if began.After(w.told) {
			w.told, w.maybe = began, began
		}
	case holdsNone:
		// Only a walk can say whether another program has it.
		w.holders, w.left, w.maybe = nil, began, time.Now()
	}
	e.whoSayLocked()
	return answer == holdsNone
}

// whoShort is a short question of the goroutine. It reports whether the answer makes the
// next question due.
func (s *SpoolStore) whoShort(files OpenFiles, want whoWant) (more bool) {
	began := time.Now()
	answer, ended := holdsUnknown, false
	if want.holders != nil {
		answer = s.whoHolds(files, want.holders)
	} else {
		done := whoTimed("which programs run")
		all, err := files.Ended(want.pids)
		done()
		ended = all && err == nil
	}
	took := time.Since(began)
	s.who.pay(took)
	s.who.shorts.Add(1)
	s.who.spent.Add(int64(took))
	if answer == holdsNoVolume {
		s.whoNoVolume([]*SpoolEntry{want.e}) // the others differ from the count now (whoMount)
		return true
	}
	e := want.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if want.holders != nil {
		return e.whoToldLocked(want.holders, answer, began)
	}
	w := &e.who
	w.asked = began
	if !ended || w.ofClose || w.left.IsZero() || !began.After(w.wrote) || !slices.Equal(w.pids, want.pids) {
		return false
	}
	w.ofClose = true
	return true
}

// whoHeard puts the answer of a walk on every save. The goroutine and a COMMIT call it.
func (s *SpoolStore) whoHeard(saves []*SpoolEntry, look openfiles.Look, took time.Duration, mount whoMount) {
	by := make(map[uint64][]openfiles.Holder, len(look.Writers))
	for _, h := range look.Writers {
		by[h.File] = append(by[h.File], h)
	}
	trusted := look.Whole && took <= whoLookLimit
	if look.Whole {
		s.who.missedSaid.Store(false)
	} else if !s.who.missedSaid.Swap(true) {
		jmlog.Info("spool: a look could not read every open file; while that is so, no save ends by the close of its program",
			"programs_refused", look.Refused, "open_files_missed", look.Missed, "program", look.MissedBy, "error", look.MissedErr)
	}
	if len(look.Skipped) != 0 {
		s.whoSaySecret(look.Skipped)
	}
	for _, e := range saves {
		e.mu.Lock()
		w := &e.who
		wasUnlooked := w.looked.IsZero()
		holders := by[w.file]
		switch {
		case w.file == 0 || w.hidden || e.closed || w.since.After(look.Began):
		case !w.seen.IsZero() && w.mount != mount:
			e.whoForgetLocked()
		case w.looked.After(look.Began) || w.told.After(look.Began):
			// A COMMIT asks beside the goroutine, and that answer is the newer one.
		case len(holders) != 0 && w.left.After(look.Began):
			w.looked = look.Began // a later question found it closed
		case len(holders) != 0:
			w.looked, w.seen, w.holders, w.mount = look.Began, look.Began, holders, mount
			e.rec.fastRename = false
			if look.Began.After(w.told) {
				w.told, w.maybe = look.Began, look.Began
			}
			w.left, w.nobody, w.sure, w.ofClose = time.Time{}, time.Time{}, time.Time{}, false
			for _, h := range holders {
				if !slices.Contains(w.pids, h.PID) {
					w.pids = append(slices.Clip(w.pids), h.PID)
				}
			}
		case !trusted || slices.ContainsFunc(w.holders, look.Skips):
			// It cannot say "nobody", and the next one cannot either.
			w.looked, w.nobody, w.sure, w.ofClose = look.Began, time.Time{}, time.Time{}, false
			w.left = time.Time{} // and nothing more is asked until a COMMIT
		case look.Began.After(w.wrote):
			w.looked = look.Began
			if len(w.holders) != 0 {
				w.holders, w.left, w.maybe = nil, look.Began, time.Now()
			}
			if w.seen.IsZero() || !w.ofClose || !look.Began.After(w.commit) || !e.coveredLocked() {
				break
			}
			if w.nobody.IsZero() {
				w.nobody = look.Began
			} else if look.Began.Sub(w.nobody) >= s.who.settleTime() {
				w.sure = look.Began
				s.whoSweepNow()
			}
			if e.fastRenameClosedLocked() && w.looked.After(w.signed) {
				if rem := e.fastRenameRemainingLocked(renameFinalizeIdle); rem <= 0 {
					s.whoSweepNow()
				} else {
					s.scheduleRenameSweep(rem + 5*time.Millisecond)
				}
			}
		case w.looked.IsZero():
			w.looked = look.Began // nobody had it when it began; a WRITE came since
		}
		if wasUnlooked && !w.looked.IsZero() && len(w.holders) == 0 && e.coveredLocked() {
			s.whoSweepNow()
			if e.fastRenameLocked() && w.maybe.IsZero() && !e.whoTrackingLocked() {
				if rem := e.fastRenameRemainingLocked(renameFinalizeIdle); rem > 0 {
					s.scheduleRenameSweep(rem + 5*time.Millisecond)
				}
			}
		}
		e.whoSayLocked()
		e.mu.Unlock()
	}
}

// whoSweepNow tells the sweeper that a save can end now.
func (s *SpoolStore) whoSweepNow() {
	if s.who.sweep == nil {
		return
	}
	select {
	case s.who.sweep <- struct{}{}:
	default:
	}
}

// whoSayLocked writes to the log when the answer for a save changes. The caller holds e.mu.
func (e *SpoolEntry) whoSayLocked() {
	w := &e.who
	says := whoNotKnown
	switch {
	case !w.sure.IsZero():
		says = whoClosed
	case len(w.holders) != 0:
		says = whoOpen
	}
	if says == w.said || !e.whoCountsLocked() {
		return
	}
	w.said = says
	switch says {
	case whoOpen:
		jmlog.Info("spool: a program has this save open for writing; it does not end while that is so",
			"path", e.nfsPath, "program", w.holders[0].Program, "pid", w.holders[0].PID, "bytes", e.writtenEnd)
	case whoClosed:
		jmlog.Info("spool: the program of this save closed it; the save ends",
			"path", e.nfsPath, "bytes", e.writtenEnd, "after_the_commit_ms", w.sure.Sub(w.commit).Milliseconds())
	}
}

// WhoCost reports what the looks took: how many walks and short questions, their time, and
// the time in which a save waited for an answer.
func (s *SpoolStore) WhoCost() (looks, shorts int64, spent, over time.Duration) {
	w := &s.who
	return w.looks.Load(), w.shorts.Load(), time.Duration(w.spent.Load()), time.Duration(w.waited.Load())
}

// whoSayCost writes the cost to the log when no save waits any more, if it grew.
func (s *SpoolStore) whoSayCost() {
	looks, shorts, spent, over := s.WhoCost()
	if looks+shorts == s.who.costSaid {
		return
	}
	s.who.costSaid = looks + shorts
	jmlog.Info("spool: what the looks at open files took, since the start",
		"walks", looks, "short_questions", shorts, "spent_ms", float64(spent.Microseconds())/1000, "while_saves_waited_s", over.Seconds(),
		"commits_without_an_answer", s.who.commitLate.Load())
}

// OpenFilesAt asks about the volume that this machine has mounted at path, when it has.
func OpenFilesAt(path string) func() OpenFiles {
	return func() OpenFiles {
		v, err := openfiles.MountedAt(path)
		if err != nil {
			return nil
		}
		return OpenFilesOf(v)
	}
}

// whyWaiting says, for the status, which program keeps the save from its end and until
// when. "": none that is known.
func (e *SpoolEntry) whyWaiting() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(e.who.holders) == 0 || e.whoLocked() != whoOpen {
		return ""
	}
	limit := "10 minutes"
	if e.endSignLocked() {
		limit = "45 seconds"
	}
	return fmt.Sprintf("%q has this file open. It goes to the server when that program closes it, or after %s without a change.",
		e.who.holders[0].Program, limit)
}

// whoSaySecret writes one line for each program that has secret files and was named in no
// line before, with how many it has: a program that nobody expected there is the first sign
// that the rule of the secret files skips one that it should not.
func (s *SpoolStore) whoSaySecret(skipped []openfiles.Holder) {
	w := &s.who
	w.secretMu.Lock()
	defer w.secretMu.Unlock()
	for _, h := range skipped {
		if w.secretSaid[h.Program] || len(w.secretSaid) >= whoSecretNames {
			continue
		}
		if w.secretSaid == nil {
			w.secretSaid = make(map[string]bool)
		}
		w.secretSaid[h.Program] = true
		n := 0
		for _, o := range skipped {
			if o.Program == h.Program {
				n++
			}
		}
		jmlog.Info("spool: macOS keeps some open files of its own programs secret; they are not files of this volume, and saves end by the close of their program all the same",
			"program", h.Program, "open_files", n, "open_files_of_all", len(skipped))
	}
}

// whoEpoch: the budget counts from here, in Go's steady clock (whoClock).
var whoEpoch = time.Now()

// whoClock is t in the steady clock: a clock of the Mac that is set back or forward does
// not move it.
func whoClock(t time.Time) int64 { return int64(t.Sub(whoEpoch)) }

// pay counts took against the settled budget of all looks.
func (w *whoWatch) pay(took time.Duration) {
	if took <= 0 {
		return
	}
	w.budgetMu.Lock()
	defer w.budgetMu.Unlock()
	w.payLocked(whoClock(time.Now()), took)
}

func (w *whoWatch) payLocked(at int64, took time.Duration) {
	if took <= 0 {
		return
	}
	at = max(at, w.payAt.Load())
	paid := w.paid.Load()
	w.paid.Store(max(paid, at) + int64(took)*whoShare)
	w.payAt.Store(at)
}

// book reserves est for a look that begins at now, if the bank holds keep or more then, or
// if force. It reports whether it did.
func (w *whoWatch) book(now time.Time, keep, est time.Duration, force bool) bool {
	at := whoClock(now)
	w.budgetMu.Lock()
	defer w.budgetMu.Unlock()
	if !force && w.bankFromLocked(at) < keep {
		return false
	}
	w.booked.Add(int64(est))
	if last := w.payAt.Load(); at > last {
		w.payAt.Store(at)
	}
	return true
}

// unbook releases an in-flight booking for a walk that did not run.
func (w *whoWatch) unbook(est time.Duration) {
	w.budgetMu.Lock()
	defer w.budgetMu.Unlock()
	if rem := w.booked.Load() - int64(est); rem > 0 {
		w.booked.Store(rem)
	} else {
		w.booked.Store(0)
	}
}

func (w *whoWatch) payForcedLocked(at int64, took time.Duration) {
	if took <= 0 {
		return
	}
	at = max(at, w.payAt.Load())
	w.payAt.Store(at)
	zero := at + int64(whoBank*whoShare)
	paid := w.paid.Load()
	if paid >= zero {
		return // already in debt: neither deepen nor forgive pre-existing debt
	}
	w.paid.Store(min(max(paid, at)+int64(took)*whoShare, zero))
}

// walked releases the walk's booking, pays what it took (without deepening debt when forced),
// and when ok notes its cost for the next walk.
func (w *whoWatch) walked(took, booked time.Duration, ok, forced bool) {
	w.budgetMu.Lock()
	if rem := w.booked.Load() - int64(booked); rem > 0 {
		w.booked.Store(rem)
	} else {
		w.booked.Store(0)
	}
	at := whoClock(time.Now())
	if forced {
		w.payForcedLocked(at, took)
	} else {
		w.payLocked(at, took)
	}
	w.budgetMu.Unlock()
	if ok {
		w.walkTook.Store(int64(took))
	}
}

// walkCost is what the next walk is likely to take: the last one, whoWalkGuess at least.
func (w *whoWatch) walkCost() time.Duration {
	return max(time.Duration(w.walkTook.Load()), whoWalkGuess)
}

// bankAt is the look time that may be spent at now: whoBank after a long quiet, below 0
// while the looks before, and those that run, are not paid for.
func (w *whoWatch) bankAt(now time.Time) time.Duration {
	at := whoClock(now)
	w.budgetMu.Lock()
	defer w.budgetMu.Unlock()
	return w.bankFromLocked(at)
}

func (w *whoWatch) bankFromLocked(at int64) time.Duration {
	at = max(at, w.payAt.Load()) // a clock that went back stands still
	settled := min(whoBank, time.Duration(at+int64(whoBank*whoShare)-w.paid.Load())/whoShare)
	return settled - time.Duration(w.booked.Load())
}
