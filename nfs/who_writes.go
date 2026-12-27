package nfs

import (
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
//	closed     a program was seen with the file open, and a later look saw nobody. The
//	           save ends now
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
//   - A later look read every program, saw nobody with the file, and began after the last
//     WRITE and after the COMMIT that covers all bytes.
//   - Nothing came for whoSettle after that look began. macOS takes the file away from
//     its program first, and then sends the last WRITEs and one COMMIT (nfs_vnop_close,
//     nfs_flush). A look in between sees nobody, and the bytes that an older COMMIT covers.
//     A WRITE after the look makes it worthless, and the next one waits twice as long.
//     After two such looks, or one WRITE after the save counted as closed, the save is
//     "not known" until a program is seen again: its writer is not among the programs
//     that the look reads (a memory map, another mount). So each change of a file needs
//     its own program that was seen.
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
// is "not known". It looks only while a save waits for an answer, and it pays for each look
// before the next: a walk over all programs waits until the looks before it are down to
// 1/whoShare of the time. The short question about a save that is open does not wait for
// that, or the save would be "not known" in the meantime and could end by silence. It
// costs some microseconds, and comes once a second for each such save then (whoPoor).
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
	// whoFresh: "open" counts for so long after the kernel said it last.
	whoFresh = 3 * time.Second
	// whoSettle: nothing may come for so long after the look that saw nobody. It doubles
	// with each such look that a WRITE followed, and two of them end the trust.
	whoSettle      = 500 * time.Millisecond
	whoWrongLooks  = 2
	whoLongestWait = 10 * time.Minute // whoLongest, unless a test changes it
	// whoShare and whoBank: looks take at most 1/whoShare of the time, and up to whoBank
	// of look time can be saved for a moment in which several saves end.
	whoShare = 100
	whoBank  = 200 * time.Millisecond
	// whoLookLimit: a look that took longer saw the first program and the last one at
	// moments too far apart to say "nobody".
	whoLookLimit = 2 * time.Second
	// whoAwakeStep is the longest that one tick of the sweeper adds to the awake clock.
	whoAwakeStep = 2 * time.Second
)

// whoLongest is how long a save with its file open may be silent before it ends by
// silence: the time counts only while the Mac is awake (whoWatch.awake).
var whoLongest = whoLongestWait

// OpenFiles answers which programs have files of the volume open for writing. Both calls
// can stand still in the kernel.
type OpenFiles interface {
	Writers() (openfiles.Look, error)
	Holds(openfiles.Holder) (bool, error)
}

type volumeFiles struct{ v openfiles.Volume }

func (f volumeFiles) Writers() (openfiles.Look, error)       { return openfiles.Writers(f.v) }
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

// whoState is what the looks left on one save. Guarded by SpoolEntry.mu. Memory only.
type whoState struct {
	file   uint64 // the number that its WRITEs came through; 0: none yet
	hidden bool   // a WRITE came from a user that no look reads, or named none
	// hiddenUID and hiddenNamed are what that WRITE said, for the log (hiddenSaid).
	hiddenUID               uint32
	hiddenNamed, hiddenSaid bool
	watched                 bool               // the goroutine knows of it
	looked                  time.Time          // the begin of the last look that had an answer about it
	seen                    time.Time          // the begin of the last look that saw a program with it; zero: never, or not since two wrong looks
	told                    time.Time          // when the kernel last said that a program has it
	holders                 []openfiles.Holder // who that was: the short question asks about them
	nobody                  time.Time          // the begin of a look that saw nobody, after the last WRITE and COMMIT; zero: none
	wrong                   int                // looks that saw nobody and a WRITE followed, since a program was seen
	wrote                   time.Time          // the last WRITE
	commit                  time.Time          // the last COMMIT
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

	// awake counts the time in which the sweeper ran: a Mac that sleeps in the middle
	// of an export has not been silent for that long.
	awake  atomic.Int64
	ticked atomic.Int64 // UnixNano of the sweeper's last tick

	// Only the goroutine uses these.
	bank   time.Duration
	banked time.Time
	pause  time.Duration // after a question without an answer
	until  time.Time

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
		w.bank, w.banked = whoBank, time.Now()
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
	return e.committed && !e.rec.open && len(e.rec.fresh) == 0 && e.parked == 0 && e.refcount == 0 && !e.awaitsWrite()
}

// whoSettleLocked is how long nothing may come after the look that saw nobody.
func (e *SpoolEntry) whoSettleLocked() time.Duration {
	return whoSettle << min(e.who.wrong, whoWrongLooks)
}

// whoLocked is the answer for the rule of the end. The caller holds e.mu.
func (e *SpoolEntry) whoLocked() whoSays {
	w := &e.who
	if e.store == nil || e.store.who.ask.Load() == nil || w.file == 0 || w.hidden || w.seen.IsZero() || !e.whoCountsLocked() {
		return whoNotKnown
	}
	if !w.nobody.IsZero() {
		if e.coveredLocked() && time.Since(w.nobody) >= e.whoSettleLocked() {
			return whoClosed
		}
		return whoOpen // not yet: the last WRITEs of a close can be on their way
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
	if !w.nobody.IsZero() {
		// The look that saw nobody was too early, or the writer is none that it reads.
		if w.wrong++; w.wrong >= whoWrongLooks || time.Since(w.nobody) >= e.whoSettleLocked()>>1 {
			// Twice, or the save counted as closed already: what was seen says nothing
			// about this change. It needs a program that a new look sees.
			w.wrong = whoWrongLooks
			w.seen, w.looked, w.holders = time.Time{}, time.Time{}, nil
		}
		w.nobody = time.Time{}
	}
	w.wrote = time.Now()
	if e.store != nil {
		w.awake = time.Duration(e.store.who.awake.Load())
	}
}

// whoWatchLocked gives the save to the goroutine once it is large enough to be seen. The
// caller holds e.mu, after a WRITE.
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

// whoCommittedLocked notes a COMMIT. A look before it does not count. The caller holds e.mu.
func (e *SpoolEntry) whoCommittedLocked() {
	e.who.commit, e.who.nobody = time.Now(), time.Time{}
	if e.who.watched {
		e.store.whoWake()
	}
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

// whoWant is what one save needs from the goroutine now.
type whoWant struct {
	e       *SpoolEntry
	look    bool               // a walk over all programs
	holders []openfiles.Holder // or the short question about these
}

// whoStep does what is due, and returns when it must be called again without a wake
// (0: only a wake).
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
		s.whoSayCost()
		return 0
	}
	w.waitsSince = now
	w.bank = min(w.bank+now.Sub(w.banked)/whoShare, whoBank)
	w.banked = now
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
	wantLook, left := false, len(saves)
	for _, e := range saves {
		e.mu.RLock()
		ws := e.who
		gone := e.closed || e.retired.Load() || ws.hidden || !ws.watched
		silent := now.Sub(ws.wrote)
		covered := e.coveredLocked()
		e.mu.RUnlock()
		switch {
		case gone:
			s.whoForget(e)
			left--
		case ws.looked.IsZero():
			wants, wantLook = append(wants, whoWant{e: e, look: true}), true
		case silent < whoPoll && !covered && (len(ws.holders) == 0 || now.Sub(ws.told) < whoPoor):
			sooner(whoPoll - silent) // it is written: nothing to ask now
		case len(ws.holders) != 0:
			if since := now.Sub(ws.told); since >= poll {
				wants = append(wants, whoWant{e: e, holders: ws.holders})
			} else {
				sooner(poll - since)
			}
		case !ws.nobody.IsZero():
			// It ends when nothing more comes: the sweeper is told at that moment.
		case !ws.seen.IsZero() && covered && (!ws.looked.After(ws.wrote) || !ws.looked.After(ws.commit)):
			wants, wantLook = append(wants, whoWant{e: e, look: true}), true
		}
	}
	if left == 0 {
		w.waited.Add(int64(time.Since(w.waitsSince)))
		w.waitsSince = time.Time{}
		s.whoSayCost()
		return 0
	}
	if len(wants) == 0 {
		return next
	}
	if now.Before(w.until) {
		sooner(w.until.Sub(now))
		return next
	}
	files := (*ask)()
	if files == nil {
		s.whoNoAnswer(now)
		sooner(w.pause)
		return next
	}
	if !wantLook || w.bank < 0 {
		// The short questions do not wait for a walk that waits: without them a save
		// that is open would be "not known" after whoFresh, and could end by silence.
		for _, want := range wants {
			if !want.look && !s.whoShort(files, want) {
				sooner(time.Millisecond) // nobody of them has it: the walk comes next
			}
		}
		if wantLook {
			sooner(-w.bank * whoShare) // the looks before took their share already
		}
		sooner(whoPoll)
		return next
	}
	look, err := files.Writers()
	took := time.Since(look.Began)
	w.bank -= took
	w.looks.Add(1)
	w.spent.Add(int64(took))
	if err != nil {
		s.whoNoAnswer(now)
		sooner(w.pause)
		return next
	}
	w.pause = 0
	s.whoHeard(saves, look, took)
	sooner(whoPoll)
	return next
}

func (s *SpoolStore) whoForget(e *SpoolEntry) {
	s.who.mu.Lock()
	delete(s.who.saves, e)
	s.who.mu.Unlock()
	e.mu.Lock()
	e.who.watched = false
	e.mu.Unlock()
}

// whoNoAnswer: the volume is not there, or the kernel does not say. The next question
// waits, each time twice as long.
func (s *SpoolStore) whoNoAnswer(now time.Time) {
	w := &s.who
	w.pause = min(max(2*w.pause, time.Second), 10*time.Second)
	w.until = now.Add(w.pause)
}

// whoShort asks whether the programs that had the save open still have it.
func (s *SpoolStore) whoShort(files OpenFiles, want whoWant) (still bool) {
	began := time.Now()
	for _, h := range want.holders {
		if holds, err := files.Holds(h); err == nil && holds {
			still = true
			break
		}
	}
	took := time.Since(began)
	s.who.bank -= took
	s.who.shorts.Add(1)
	s.who.spent.Add(int64(took))
	e := want.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.who.holders) == 0 || len(want.holders) == 0 || e.who.holders[0] != want.holders[0] {
		return true // the save changed in between
	}
	if still {
		e.who.told = began
		e.whoSayLocked()
		return true
	}
	// None of them: only a walk can say whether another program has it. The step after
	// this one asks for it when a COMMIT covers the bytes.
	e.who.holders = nil
	e.who.looked = time.Time{}.Add(1) // not zero: it was looked at; before every WRITE: look again
	return false
}

// whoHeard puts the answer of a walk on every save.
func (s *SpoolStore) whoHeard(saves []*SpoolEntry, look openfiles.Look, took time.Duration) {
	by := make(map[uint64][]openfiles.Holder, len(look.Writers))
	for _, h := range look.Writers {
		by[h.File] = append(by[h.File], h)
	}
	trusted := look.Whole && took <= whoLookLimit
	for _, e := range saves {
		e.mu.Lock()
		w := &e.who
		holders := by[w.file]
		switch {
		case w.file == 0 || w.hidden || e.closed:
		case len(holders) != 0:
			w.looked, w.seen, w.told, w.holders = look.Began, look.Began, look.Began, holders
			w.nobody, w.wrong = time.Time{}, 0
		case trusted:
			w.looked, w.holders = look.Began, nil
			if !w.seen.IsZero() && look.Began.After(w.wrote) && look.Began.After(w.commit) && e.coveredLocked() {
				w.nobody = look.Began
				settle := e.whoSettleLocked()
				time.AfterFunc(settle+10*time.Millisecond, s.whoSweepNow)
			}
		default:
			w.looked = look.Began // it could not say "nobody", and the next one cannot either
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
	case !w.nobody.IsZero():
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
		jmlog.Info("spool: the program of this save closed it; the save ends when nothing comes for a moment",
			"path", e.nfsPath, "bytes", e.writtenEnd, "after_the_commit_ms", w.nobody.Sub(w.commit).Milliseconds(),
			"wait_ms", e.whoSettleLocked().Milliseconds(), "wrong_looks", w.wrong)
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
		"walks", looks, "short_questions", shorts, "spent_ms", float64(spent.Microseconds())/1000, "while_saves_waited_s", over.Seconds())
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
