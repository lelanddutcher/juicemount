package nfs

import (
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// IS THE VOLUME STILL THERE?
//
// NFS has no "close", so a save counts as finished when nothing came for some seconds
// (idleLocked). A volume that goes away by force in the middle of a save is just as
// silent: Force Eject in Finder, `umount -f`, a mount that macOS gave up or dropped.
// Nobody tells the service, or it hears of it later than those seconds.
//
// A program writes a small new file in one piece, so the silence is a good sign of its end.
// A save into a whole file of the server would replace that file with a half one, and a
// large new file takes long enough to be cut. So before the silence ends such a save
// (halfDoesHarm), the kernel is asked:
//
//	the volume is there      the silence counts, as for any save. The question must have
//	                         begun after the silence had lasted long enough
//	it left with a goodbye   an ordinary unmount. macOS refuses it while a file is open,
//	                         so the program had closed the file: the save is whole
//	it left by force         the save needs a sign of its end (endedBefore). Without one it
//	                         is set aside, in the menu's list, and the server's file stays.
//	                         For a small new file a COMMIT after its last byte is enough
//	no answer                nothing is decided, and the next look asks again. The save is
//	                         on this Mac meanwhile
//
// One question serves every save that waits for it. It runs on its own and holds no
// lock, because the kernel can take seconds.

// VolumeState is an answer to that question.
type VolumeState int

const (
	VolumeUnknown     VolumeState = iota // not known now, or a step of our own is under way
	VolumeThere                          // mounted, and its client is alive
	VolumeLeftCleanly                    // an ordinary unmount
	VolumeCut                            // force, or macOS gave it up
)

const (
	volumeAskPause   = time.Second      // to the next question after one without an answer
	volumeAskLongest = 10 * time.Second // each time twice as long, up to this
	volumeAskWarn    = time.Minute      // without an answer; then the log says so
)

type volumeWatch struct {
	mu       sync.Mutex
	there    time.Time // the last question that found the volume began then
	wanted   bool
	asking   bool
	began    time.Time     // the question that is on its way, or was last
	next     time.Time     // no question before this
	pause    time.Duration // the last pause; zero: the last question had an answer
	silent   time.Time     // no answer since; zero: the last question had one
	answered chan struct{} // wakes the sweeper
}

// SetVolumeAsk names who knows whether the volume is there. ask may take seconds. Without
// it the volume counts as there.
func (h *JuiceMountHandler) SetVolumeAsk(ask func() VolumeState) { h.volumeAsk.Store(&ask) }

// CheckVolume asks at the next look, also when no save waits for the answer.
func (h *JuiceMountHandler) CheckVolume() {
	if s := h.spool.Load(); s != nil {
		s.volume.mu.Lock()
		s.volume.wanted = true
		s.volume.mu.Unlock()
	}
}

// VolumeMounted tells that the volume is mounted again. The programs of the mount before
// are gone, so what their half saves refuse to the file (endedOver) ends.
func (h *JuiceMountHandler) VolumeMounted() {
	if s := h.spool.Load(); s != nil {
		s.endedOver.forgetCut()
	}
}

// VolumeLeft tells that the volume went away. clean: an unmount without force did it, so
// no program had a file open. Otherwise a save can be cut in its middle (halfDoesHarm), and
// nobody can send the rest. It is set aside at once, unless it has a
// sign of its end: the app can live on, and after the idle time the part would be uploaded.
func (h *JuiceMountHandler) VolumeLeft(clean bool) { h.volumeLeft(clean, time.Now()) }

// volumeLeft judges the saves that got nothing after the time `by`. A later one can be of
// the next mount.
func (h *JuiceMountHandler) volumeLeft(clean bool, by time.Time) {
	s := h.spool.Load()
	if s == nil {
		return
	}
	for _, e := range s.index.Snapshot() {
		if !clean {
			s.setAsideCut(e, by)
			continue
		}
		e.mu.Lock()
		if !e.cut && !e.lastWrite.Load().After(by) {
			e.programDone = true
		}
		e.mu.Unlock()
	}
}

// SavesThatCanBeCut reports that a save is open whose half does harm (halfDoesHarm), or
// that has bytes which no COMMIT followed, and nobody has said yet that its program is done.
func (h *JuiceMountHandler) SavesThatCanBeCut() bool {
	s := h.spool.Load()
	if s == nil {
		return false
	}
	for _, e := range s.index.Snapshot() {
		e.mu.RLock()
		open := !e.closed && (e.halfDoesHarm() || e.bytesFollow() || e.maybeOpen()) && !e.programDone
		e.mu.RUnlock()
		if open {
			return true
		}
	}
	return false
}

// inPlace: half of this save would replace a whole file of the server. The caller holds
// e.mu. It asks no database, so a copy of many small files pays nothing.
func (e *SpoolEntry) inPlace() bool { return e.over || intoServerFile(e.base) }

// halfDoesHarm: an upload of this save needs more than silence, because half of it would
// replace a whole file of the server, or stand there as a large new file that nothing
// marks as half. A small new file ends with the silence when its program closed it: many
// are made at once, and each has its COMMIT (bytesFollow). The caller holds e.mu.
func (e *SpoolEntry) halfDoesHarm() bool {
	return e.inPlace() || e.writtenEnd > smallSpoolFinalizeBytes
}

// bytesFollow: bytes came after the last COMMIT, or wait for room. macOS sends a COMMIT
// when the program closes the file, so it had not. The caller holds e.mu.
func (e *SpoolEntry) bytesFollow() bool {
	return e.parked > 0 || e.rec.open || len(e.rec.fresh) != 0
}

// EjectAsked: somebody ejects the volume, which takes that long at most. macOS or the app
// begins after this. Before macOS refuses an unmount because a file is open, it writes out
// all that it holds and sends a COMMIT for each file. So until the eject is over a COMMIT no
// longer shows that a program closed its file, neither for a save that is open now nor for
// one that begins meanwhile (syncAs). Such a save asks for the volume, and ends when that
// stays. A COMMIT after the eject counts again.
func (s *SpoolStore) EjectAsked(takes time.Duration) {
	until := time.Now().Add(takes)
	for {
		was := s.ejectUntil.Load()
		if was != nil && was.After(until) || s.ejectUntil.CompareAndSwap(was, &until) {
			break
		}
	}
	for _, e := range s.index.Snapshot() {
		e.mu.Lock()
		if !e.closed && !e.programDone && !e.rec.adopt && (!e.committed || e.bytesFollow()) {
			e.openAtEject = true
		}
		e.mu.Unlock()
	}
}

// EjectOver: that eject has ended, or somebody took it back, and its last COMMITs come
// within the time after. The volume is there, or mounted again. It never makes an eject longer.
func (s *SpoolStore) EjectOver(after time.Duration) {
	until := time.Now().Add(after)
	for {
		was := s.ejectUntil.Load()
		if was == nil || was.Before(until) || s.ejectUntil.CompareAndSwap(was, &until) {
			return
		}
	}
}

// EjectUnderWay reports whether the volume can go at any moment, although it is there now.
func (s *SpoolStore) EjectUnderWay() bool {
	until := s.ejectUntil.Load()
	return until != nil && time.Now().Before(*until)
}

// maybeOpen: nobody can say whether its program closed it, because the last COMMIT can be
// macOS's own (EjectAsked). A date is what programs set last. The caller holds e.mu.
func (e *SpoolEntry) maybeOpen() bool { return e.openAtEject && !e.dated }

// stillOpen: its program had not closed it, or nobody can say so. A "._" file is whole
// after each step of the system. The caller holds e.mu.
func (e *SpoolEntry) stillOpen() bool {
	return (e.bytesFollow() || e.maybeOpen()) && !e.rec.adopt && !isAppleDoubleNFSPath(e.nfsPath)
}

// unsureLocked: the save was silent for `quiet`, and it is not known whether the volume
// was still there at the end of that. The next look asks. The caller holds e.mu.
func (e *SpoolEntry) unsureLocked(quiet time.Duration) bool {
	if e.programDone || e.rec.adopt || !e.halfDoesHarm() && !e.stillOpen() || e.store == nil {
		return false // adopt: it was closed, and no byte came since
	}
	h := e.store.handler.Load()
	if h == nil || h.volumeAsk.Load() == nil {
		return false
	}
	v := &e.store.volume
	v.mu.Lock()
	defer v.mu.Unlock()
	since := e.lastWrite.Load().Add(quiet)
	if !v.there.Before(since) {
		return false
	}
	if !v.asking || v.began.Before(since) { // else the answer is on its way
		v.wanted = true
	}
	return true
}

// askVolume starts the question that a save waits for, unless one is on its way.
func (s *SpoolStore) askVolume() {
	h, v := s.handler.Load(), &s.volume
	if h == nil {
		return
	}
	ask := h.volumeAsk.Load()
	v.mu.Lock()
	defer v.mu.Unlock()
	began := time.Now()
	if !v.wanted || v.asking || ask == nil || began.Before(v.next) {
		return
	}
	v.wanted, v.asking, v.began = false, true, began
	go func() {
		state := (*ask)()
		switch state {
		case VolumeLeftCleanly, VolumeCut:
			h.volumeLeft(state == VolumeLeftCleanly, began)
		}
		s.volumeAnswered(state, began)
	}()
}

func (s *SpoolStore) volumeAnswered(state VolumeState, began time.Time) {
	v := &s.volume
	v.mu.Lock()
	defer v.mu.Unlock()
	v.asking = false
	if state == VolumeUnknown {
		now := time.Now()
		v.pause = min(max(2*v.pause, volumeAskPause), volumeAskLongest)
		v.next = now.Add(v.pause)
		if until := s.ejectUntil.Load(); until != nil && now.Before(*until) && v.next.After(*until) {
			v.next = *until // the saves wait for the end of the eject only
		}
		if v.silent.IsZero() {
			v.silent = now
		} else if now.Sub(v.silent) >= volumeAskWarn {
			v.silent = now // once a minute
			jmlog.Warn("macOS does not say whether the volume is still there; saves that can be cut wait on this Mac")
		}
		return
	}
	v.silent, v.pause = time.Time{}, 0
	if state == VolumeThere {
		v.there = began
	}
	select {
	case v.answered <- struct{}{}:
	default:
	}
}

// setAsideCut sets save e aside while the service runs, if it can be a part of a file. One
// that ended is uploaded without another question.
func (s *SpoolStore) setAsideCut(e *SpoolEntry, by time.Time) {
	name := e.NFSPath()
	shard := s.pathShard(name)
	shard.Lock()
	defer shard.Unlock()
	if now, ok := s.index.Lookup(name); !ok || now != e || s.closed.Load() || s.hasPendingBoundContinuation(e.id) {
		return
	}
	e.mu.Lock()
	if e.closed || e.file == nil || e.programDone || e.lastWrite.Load().After(by) {
		e.mu.Unlock()
		return
	}
	// Known to be by force, so a small new file must have been closed, too.
	if !e.cut && !e.stillOpen() && e.endedForQuit() { // cut: judged before, and only the move into the list failed
		e.programDone = true
		e.mu.Unlock()
		return
	}
	reason := cutMaybeHalf
	switch {
	case e.lost.some.Load():
		reason = savedNoRoom
	case e.bytesFollow():
		reason = cutNotFinished
	}
	e.cut = true // until it is set aside, nothing may upload it
	size := e.writtenEnd
	err := e.file.Sync()
	e.mu.Unlock()
	if err == nil {
		err = s.meta.SetAside(e.id, reason)
	}
	if err != nil {
		jmlog.Error("a save that was cut when the volume went away is not set aside yet; it is tried again", "path", name, "error", err.Error())
		return
	}
	s.blockHeld(name, e.id)
	// The kernel can have sent WRITEs that are still on their way here. They would go into
	// the server's file, which must stay whole.
	s.endedOver.addCut(e.Inode(), &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale})
	e.retired.Store(true)
	s.index.DeleteIfMatches(name, e)
	e.cancelClose()
	s.releaseCapacity(size)
	s.namesToShow.add(name, e.id)
	s.signalReady()
	jmlog.Warn("the volume went away by force in the middle of a save; it is set aside", "path", name, "bytes", size)
}

// endedForQuit reports that a save that is still open when the volume is gone may be
// uploaded as it is. A small new file is what its program left. The volume can have left
// by force, so a save whose half does harm (halfDoesHarm) needs a sign of its end, as
// after a crash (endedBefore), unless the volume left cleanly. The caller holds e.mu.
func (e *SpoolEntry) endedForQuit() bool {
	base, _, err := e.store.meta.DrainBase(e.id)
	if err != nil {
		return false
	}
	inPlace := e.over || intoServerFile(base)
	if !inPlace && !e.halfDoesHarm() || e.rec.adopt {
		return true // adopt: it was closed, and no byte came since
	}
	if e.cut || e.lost.some.Load() || e.parked > 0 {
		return false
	}
	if e.programDone {
		return true
	}
	if e.bytesFollow() {
		return false
	}
	rec, _, _, err := readSpoolRecord(e.file)
	if err != nil {
		return false
	}
	note, noted := e.endedLog().noteOf(e.spoolFile)
	return endedBefore(rec, e.nfsPath, noted, note, inPlace)
}

// intoServerFile: the save writes into a file that the server has, or it emptied that
// file and writes it again (Keep), also when the file got another name since (moved). An
// empty file is no whole one: often it is the CREATE of this very save, which was
// uploaded while the client waited to send its request again. A save in place beside a
// version that nobody read can take the place of the whole copy that this Mac made
// before (besideName).
func intoServerFile(base metadata.SpoolBase) bool {
	switch base.Kind {
	case metadata.SpoolBasePresent, metadata.SpoolBaseWeak, metadata.SpoolBaseMoved:
		return base.Len > 0
	case metadata.SpoolBaseReplace:
		return base.Len > 0 && base.Keep
	case metadata.SpoolBaseAtomicConflict:
		return base.Keep
	}
	return false
}
