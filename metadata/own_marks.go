package metadata

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// OWN MARKS: this process changed an inode itself, so the attr push must not
// take the echo of that change for another client's late commit
// (mtime_span.go). Two kinds, one mark per own operation:
//
//   - An echo mark (a chmod, an NFS rename, the stage of an app's temp-file
//     save renamed over the file) covers one ctime-only event whose slice
//     signature cannot decide. Any event of the inode uses it up; an event
//     whose row goes to a Store write uses it up only once that write
//     commits, and only the mark it was judged with (its generation), so a
//     row skipped because a foreground operation holds the path keeps the
//     mark, and a mark set during the write survives. While the path is
//     held, the deferral renews the mark, so its 30 s run from the release.
//   - A content mark (an in-place WRITE or truncate, an in-place drain)
//     records the exact size the Mac's own change left and the mtime
//     JuiceFS gave it: a drain sets it (Chtimes, one exact value, marked
//     before the Chtimes); a WRITE or truncate gets the time JuiceFS stamps
//     inside the Mac's own syscall, so the mark holds that one operation's
//     interval, from its syscall to the end of its sync, on the clock
//     JuiceFS stamps with (the same host). An fstat cannot give the exact
//     value: JuiceFS answers from the open file's cached attributes, which
//     still hold the previous WRITE's mtime (lab 2026-11-16). A row from
//     Redis is the Mac's own bytes only with exactly that size and an mtime
//     inside that interval: then its true mtime is reported (a changed
//     row), or a later ctime-only part under it is the Mac's own. The span
//     this leaves: a teammate's save of the same size whose write time, on
//     the teammate's own clock, falls inside the interval of one of the
//     Mac's own operations on the file (its commit can come later, within
//     the 2 min the mark lasts). Any other save counts. Under one exact date
//     (a drain, a date that an application set) also the slices count, so there
//     the span is only what the attr push joins into one event.
//
// The push judges marks before the Store write; the Store write judges
// them again under its lock (review 99e M1), so a WRITE that marks and
// releases its path in between is still the Mac's own.
//
// Marks are kept in time order: each call drops the expired heads, so its
// cost is the number of marks that expired since, and past ownMarksMax the
// oldest go. A dropped mark costs at most one +1 ns over-count. The lock is
// a leaf: no caller holds it across anything else.

const (
	ownWindow        = 30 * time.Second
	ownContentWindow = 2 * time.Minute
	ownContentKeep   = 4
	ownMarksMax      = 1 << 14
	ownRingSize      = 4 * ownMarksMax // touches kept in time order
)

type ownWrite struct {
	size         int64
	fromNS, toNS int64 // the interval JuiceFS stamped the mtime in
	// sig is the file's slices under one exact date (from == to). For a
	// content upload, the first event under that date brings the slices, and
	// later only they are this change. For a metadata-only mtime change
	// (fixedSig), sig is seeded from what the mirror last observed and never
	// lazily adopts an unknown incoming event's slices.
	sig      sliceSig
	fixedSig bool
	// ctimeNS, when it is not 0, is the date of the attributes that this change left.
	// Another one: somebody changed the file since, whatever date they gave it.
	ctimeNS int64
	run     OwnRun // the run of changes that it belongs to; only with ctimeNS
}

// OwnRun is the changes of a file that one juicefs process made without a change of another
// client in between. ID 0: not known.
type OwnRun struct {
	Process, ID uint64
	Start, End  FileDates
}

// FileDates is a state of a file on the server: the date of its bytes and that of its
// attributes, in nanoseconds. Each change sets the second one.
type FileDates struct{ Mtime, Ctime int64 }

type ownMark struct {
	echoAt    time.Time
	echoGen   uint64
	contentAt time.Time
	writes    [ownContentKeep]ownWrite
	n, next   int
	touched   time.Time // the newest fifo entry of this mark
}

type ownTouch struct {
	inode uint64
	at    time.Time
}

type ownMarks struct {
	mu         sync.Mutex
	m          map[uint64]*ownMark
	ring       []ownTouch // the time order: oldest at head, count entries
	head, size int
	gen        uint64
	now        func() time.Time // tests
}

// init sizes the map for the cap and the time order as a fixed ring, so no
// call pays for a map or slice growing (review 99d H2). Store open calls it.
func (o *ownMarks) init() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.m == nil {
		o.initLocked()
	}
}

func (o *ownMarks) initLocked() {
	o.m = make(map[uint64]*ownMark, ownMarksMax)
	o.ring = make([]ownTouch, ownRingSize)
}

func (o *ownMarks) clock() time.Time {
	if o.now != nil {
		return o.now()
	}
	return time.Now()
}

// touchLocked returns inode's mark, creating it, and records the touch.
func (o *ownMarks) touchLocked(inode uint64, now time.Time) *ownMark {
	if o.m == nil {
		o.initLocked()
	}
	mk := o.m[inode]
	if mk == nil {
		mk = &ownMark{}
		o.m[inode] = mk
	}
	mk.touched = now
	if o.size == len(o.ring) {
		o.popLocked() // the ring is full: the oldest entry goes
	}
	o.ring[(o.head+o.size)%len(o.ring)] = ownTouch{inode, now}
	o.size++
	o.pruneLocked(now)
	return mk
}

// popLocked drops the oldest entry, and its mark unless it was touched
// again later.
func (o *ownMarks) popLocked() {
	t := o.ring[o.head]
	o.head = (o.head + 1) % len(o.ring)
	o.size--
	if mk := o.m[t.inode]; mk != nil && mk.touched.Equal(t.at) {
		delete(o.m, t.inode)
	}
}

// pruneLocked drops expired marks from the head of the time order, and the
// oldest past the cap. Its cost is the number of entries it drops.
func (o *ownMarks) pruneLocked(now time.Time) {
	for o.size > 0 && (len(o.m) > ownMarksMax || now.Sub(o.ring[o.head].at) > ownContentWindow) {
		o.popLocked()
	}
}

func (o *ownMarks) noteEcho(inode uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.clock()
	mk := o.touchLocked(inode, now)
	o.gen++
	mk.echoAt, mk.echoGen = now, o.gen
}

func (o *ownMarks) noteContent(inode uint64, size int64, from, to time.Time) {
	o.note(ownWrite{size: size, fromNS: from.UnixNano(), toNS: to.UnixNano(), sig: unknownSig}, inode, false)
}

// noteDone is noteContent after the change: an event can have used the mark
// that was set before it, and what it brought stays.
func (o *ownMarks) noteDone(inode uint64, size int64, date time.Time) {
	o.note(ownWrite{size: size, fromNS: date.UnixNano(), toNS: date.UnixNano(), sig: unknownSig}, inode, true)
}

// OwnMtimeMark captures the slice signature observed for an inode before a
// metadata-only mtime syscall (NoteOwnMtime) so SetOwnMtimeObserved can seed a
// truncated post-syscall mtime without re-reading a post-race attrObs.
type OwnMtimeMark struct {
	sig sliceSig
	set bool
}

// noteMtime records a metadata-only mtime change (no bytes changed), seeded
// with the slice signature the mirror last saw for inode.
func (o *ownMarks) noteMtime(inode uint64, size int64, date time.Time, sig sliceSig) {
	o.note(ownWrite{size: size, fromNS: date.UnixNano(), toNS: date.UnixNano(), sig: sig, fixedSig: true}, inode, false)
}

// noteMtimeDone is noteMtime after Setattr/Chtimes returns: preserves a prior
// fixedSig mark set before the syscall so a racing teammate edit cannot
// overwrite the pre-syscall signature, and records the verified post-Chtimes
// ctime when known.
func (o *ownMarks) noteMtimeDone(inode uint64, size int64, date, ctime time.Time, sig sliceSig) {
	var ctimeNS int64
	if !ctime.IsZero() {
		ctimeNS = ctime.UnixNano()
	}
	o.note(ownWrite{size: size, fromNS: date.UnixNano(), toNS: date.UnixNano(), sig: sig, fixedSig: true, ctimeNS: ctimeNS}, inode, true)
}

func (o *ownMarks) note(w ownWrite, inode uint64, done bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.clock()
	mk := o.touchLocked(inode, now)
	mk.contentAt = now
	if w.ctimeNS != 0 && !w.fixedSig {
		// An exact post-commit server state (NoteOwnState) supersedes earlier
		// ctime-less marks (such as a drain upload mark whose slice signature was
		// never observed): otherwise a teammate restoring that earlier mtime would
		// match the stale mark and hide their edit from macOS.
		kept := 0
		for i := 0; i < mk.n; i++ {
			if mk.writes[i].ctimeNS != 0 {
				mk.writes[kept] = mk.writes[i]
				kept++
			}
		}
		for i := kept; i < mk.n; i++ {
			mk.writes[i] = ownWrite{}
		}
		mk.n = kept
		mk.next = kept % ownContentKeep
	}
	for i := 0; i < mk.n; i++ {
		if old := &mk.writes[i]; old.size == w.size && old.fromNS == w.fromNS && old.toNS == w.toNS {
			if w.fixedSig && !old.fixedSig {
				// Do not clobber an in-flight content/state mark on the same
				// (size, date) with a stale pre-upload attrObs signature or
				// zero out its ctimeNS/run.
				if w.ctimeNS != 0 {
					old.ctimeNS = w.ctimeNS
				}
				return
			}
			if !done {
				old.sig, old.fixedSig = w.sig, w.fixedSig
			}
			if w.ctimeNS != 0 {
				old.ctimeNS = w.ctimeNS
				if w.run.ID != 0 {
					old.run = w.run
				}
			} else if !w.fixedSig && !done {
				old.ctimeNS, old.run = 0, OwnRun{}
			}
			return
		}
	}
	mk.writes[mk.next] = w
	mk.next = (mk.next + 1) % ownContentKeep
	if mk.n < ownContentKeep {
		mk.n++
	}
}

func (o *ownMarks) echoLocked(inode uint64) *ownMark {
	mk := o.m[inode]
	if mk == nil || mk.echoGen == 0 || o.clock().Sub(mk.echoAt) > ownWindow {
		return nil
	}
	return mk
}

// echoGen is inode's fresh echo mark (0: none), not used up.
func (o *ownMarks) echoGen(inode uint64) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	if mk := o.echoLocked(inode); mk != nil {
		return mk.echoGen
	}
	return 0
}

// takeEcho uses up inode's echo mark: true if it was fresh.
func (o *ownMarks) takeEcho(inode uint64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	mk := o.m[inode]
	if mk == nil || mk.echoGen == 0 {
		return false
	}
	fresh := o.clock().Sub(mk.echoAt) <= ownWindow
	mk.echoAt, mk.echoGen = time.Time{}, 0
	return fresh
}

// takeEchoIf uses up inode's echo mark only if it is still generation gen.
func (o *ownMarks) takeEchoIf(inode uint64, gen uint64) {
	if gen == 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if mk := o.m[inode]; mk != nil && mk.echoGen == gen {
		mk.echoAt, mk.echoGen = time.Time{}, 0
	}
}

// renewEcho restarts a fresh echo mark's window (its path is held).
func (o *ownMarks) renewEcho(inode uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if mk := o.echoLocked(inode); mk != nil {
		now := o.clock()
		mk.echoAt = now
		o.touchLocked(inode, now)
	}
}

// exact reports whether (size, mtime) is what the Mac's own change left: the
// same size, the mtime inside the interval JuiceFS stamped it in, and under one
// exact date the same slices, as far as they are known.
func (o *ownMarks) exact(inode uint64, size int64, mtime time.Time, sig sliceSig) bool {
	return o.exactAt(inode, size, mtime, time.Time{}, sig)
}

// stateOf is our change that left this size and date, when its mark has the date of the
// attributes and an OwnRun too.
func (o *ownMarks) stateOf(inode uint64, size int64, mtime time.Time) (ownWrite, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	mk := o.m[inode]
	for i := 0; mk != nil && i < mk.n; i++ {
		if w := mk.writes[i]; w.ctimeNS != 0 && w.run.ID != 0 && w.size == size && w.fromNS == mtime.UnixNano() {
			return w, true
		}
	}
	return ownWrite{}, false
}

// exactAt is exact for a caller that has read the date of the attributes too.
func (o *ownMarks) exactAt(inode uint64, size int64, mtime, ctime time.Time, sig sliceSig) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	mk := o.m[inode]
	if mk == nil || mk.n == 0 || o.clock().Sub(mk.contentAt) > ownContentWindow {
		return false
	}
	ns := mtime.UnixNano()
	for i := 0; i < mk.n; i++ {
		w := &mk.writes[i]
		if w.size != size || ns < w.fromNS || w.toNS < ns {
			continue
		}
		if w.ctimeNS != 0 && !ctime.IsZero() {
			if w.ctimeNS != ctime.UnixNano() {
				continue
			}
			// For a metadata-only mtime mark with a known prior slice
			// signature, still require unchanged slices: a teammate edit
			// between asKnown() and Chtimes() leaves our ctime on their bytes.
			if w.fixedSig && w.sig.known() && sig.known() && w.sig != sig {
				continue
			}
			return true
		}
		if w.fromNS == w.toNS && sig.known() {
			if !w.sig.known() {
				if w.fixedSig {
					continue
				}
				w.sig = sig
			}
			if w.sig != sig {
				continue
			}
		}
		return true
	}
	return false
}

// dated reports that this client gave the file inode, with this size, the date ns
// itself, in the last two minutes.
func (o *ownMarks) dated(inode uint64, size, ns int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	mk := o.m[inode]
	if mk == nil || o.clock().Sub(mk.contentAt) > ownContentWindow {
		return false
	}
	return slices.ContainsFunc(mk.writes[:mk.n], func(w ownWrite) bool {
		return w.size == size && w.fromNS == ns && w.toNS == ns
	})
}

func (o *ownMarks) len() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.m)
}

// ownFile is path's file row (an NFS path may carry a leading slash).
func (s *Store) ownFile(path string) *Entry {
	e := s.LookupByPath(path)
	if e == nil && strings.HasPrefix(path, "/") {
		e = s.LookupByPath(strings.TrimPrefix(path, "/"))
	}
	if e == nil || e.IsDir || e.Inode == 0 {
		return nil
	}
	return e
}

// NoteOwnAttrChange records that this process is about to change the mode or
// owner of path through juicefs (an echo mark).
func (s *Store) NoteOwnAttrChange(path string) { s.NoteOwnWrite(path) }

// NoteOwnWrite records an echo mark for path's inode (a chmod, a rename).
func (s *Store) NoteOwnWrite(path string) {
	if s == nil {
		return
	}
	if e := s.ownFile(path); e != nil {
		s.own.noteEcho(e.Inode)
	}
}

// NoteOwnInode records an echo mark for an inode the mirror may not show yet
// (the stage of a temp-file save, before its rename over the file).
func (s *Store) NoteOwnInode(inode uint64) {
	if s != nil && inode != 0 {
		s.own.noteEcho(inode)
	}
}

// NoteOwnBytes records a content mark for path: this process's own change
// left size bytes, and JuiceFS stamped the mtime between from and to (from ==
// to: exactly that mtime, as a drain sets it).
func (s *Store) NoteOwnBytes(path string, size int64, from, to time.Time) {
	if s == nil {
		return
	}
	if e := s.ownFile(path); e != nil {
		s.own.noteContent(e.Inode, size, from, to)
	}
}

// NoteOwnContent is NoteOwnBytes with one exact mtime.
func (s *Store) NoteOwnContent(path string, size int64, mtime time.Time) {
	s.NoteOwnBytes(path, size, mtime, mtime)
}

// NoteOwnMtime records a metadata-only mtime mark for path (this process is
// setting the file's mtime without modifying its bytes). Seeds the mark with
// the slice signature the mirror last observed for the inode so a teammate's
// concurrent same-length content edit under that mtime is never swallowed as
// our own echo, and returns that pre-syscall snapshot for SetOwnMtimeObserved.
func (s *Store) NoteOwnMtime(path string, size int64, mtime time.Time) OwnMtimeMark {
	if s == nil {
		return OwnMtimeMark{}
	}
	if e := s.ownFile(path); e != nil {
		obs, _ := s.attrObs.get(e.Inode)
		s.own.noteMtime(e.Inode, size, mtime, obs.sig)
		return OwnMtimeMark{sig: obs.sig, set: true}
	}
	return OwnMtimeMark{}
}

func (s *Store) takeOwnChange(inode uint64) bool { return s.own.takeEcho(inode) }

func (s *Store) ownEchoGen(inode uint64) uint64 { return s.own.echoGen(inode) }

func (s *Store) renewOwnEcho(inode uint64) { s.own.renewEcho(inode) }

// NoteOwnState is NoteOwnContent for a change whose state on the server is known: it is the
// end of run. So a change of a teammate who gives the file our date again is not taken for
// ours.
func (s *Store) NoteOwnState(path string, size int64, run OwnRun) {
	if s == nil {
		return
	}
	if e := s.ownFile(path); e != nil {
		at := run.End
		s.own.note(ownWrite{size: size, fromNS: at.Mtime, toNS: at.Mtime, sig: unknownSig, ctimeNS: at.Ctime, run: run}, e.Inode, false)
		s.attrObs.put(e.Inode, attrObs{mtimeNS: at.Mtime, ctimeNS: at.Ctime, sig: unknownSig}, false)
	}
}

// SetOwnState sets the question for the last run of changes that this Mac made to a file.
func (s *Store) SetOwnState(fn func(inode uint64) OwnRun) { s.ownState.Store(&fn) }

// ownChangeOf decides about an event of a file with the size and the date that we know,
// and whose slices do not tell whose change it is. An echo mark is only a guess: the event
// of a teammate who gives the file our date again can come first. So where we know the state
// that our change left, the server's state must be the one of our last change of any kind,
// and nobody else may have changed the file between the two: it is the same run, or a
// new one (another juicefs) that began at the state that we know.
func (s *Store) ownChangeOf(inode uint64, size int64, mtime, ctime time.Time) bool {
	ask := s.ownState.Load()
	if ask == nil {
		return s.takeOwnChange(inode)
	}
	ours, known := s.own.stateOf(inode, size, mtime)
	if !known {
		return s.takeOwnChange(inode)
	}
	now := (*ask)(inode)
	if now.ID == 0 || now.End != (FileDates{mtime.UnixNano(), ctime.UnixNano()}) ||
		(now.Process != ours.run.Process || now.ID != ours.run.ID) && now.Start != ours.run.End {
		return false
	}
	s.takeOwnChange(inode)
	return true
}

// ownBytes: Redis's size, dates and slices of inode are exactly the Mac's own. ctime is
// zero when it was not read.
func (s *Store) ownBytes(inode uint64, size int64, mtime, ctime time.Time, sig sliceSig) bool {
	return s.own.exactAt(inode, size, mtime, ctime, sig)
}

// settleOwnMarks runs once a push row e is published (not skipped as
// owned): the event used up the echo mark it was judged with (review N4).
func (s *Store) settleOwnMarks(e *Entry) {
	if e.span != nil {
		s.own.takeEchoIf(e.Inode, e.span.echoGen)
	}
}

// OwnBytesMarked reports whether path's (size, mtime) is marked as the Mac's
// own bytes (tests and diagnostics; the push uses ownBytes).
func (s *Store) OwnBytesMarked(path string, size int64, mtime time.Time) bool {
	if s == nil {
		return false
	}
	e := s.ownFile(path)
	return e != nil && s.ownBytes(e.Inode, size, mtime, time.Time{}, unknownSig)
}
