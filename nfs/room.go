package nfs

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// THE ROOM: how many bytes of saves may wait on this Mac for their upload.
//
// used counts them. A local copy whose first part is on the server already does not have
// all its blocks (front.go), so it counts less than its length: localCopies knows how
// much less.
//
// A WRITE that finds no room waits a short time (roomPatience) and is then told to come
// later, which a Mac does by itself. So no call hangs, and the program goes on as soon as
// an upload has made room. Only when not one byte went up to the server for
// capacityWaitDeadline does the program get "no space left on device".
//
// macOS has 128 places for WRITEs in one mount, and a file whose WRITEs wait takes them
// all. No other program could save then. So large saves get the last part of their room
// drop by drop (goesOn): each answer frees a place.

var (
	capacityWaitPoll = 25 * time.Millisecond

	// capacityWaitDeadline is that limit, on a link that is dead and on one that stands
	// still. It is short, because other programs wait too when all of the room is taken.
	// While there is a last part, they do not, and the limit is dropPatience times as long.
	// JM_SPOOL_WEDGE_BACKSTOP_SEC changes it for a test; 0: no limit.
	//
	// The time in which the Mac sleeps does not count: Go measures time between two
	// moments with mach_absolute_time on macOS and CLOCK_MONOTONIC on Linux, and both
	// stand still in a sleep. Never compare UnixNano here.
	capacityWaitDeadline = envBackstop("JM_SPOOL_WEDGE_BACKSTOP_SEC", 3*time.Minute)

	// roomPatience is how long one call waits. macOS reports a server that is silent for
	// about 12 s, and the answer needs a moment too.
	roomPatience = 8 * time.Second
)

const (
	// largeSaveBytes: what is larger never takes the last part of the room.
	largeSaveBytes = smallSpoolFinalizeBytes
	// smallRoomPart, smallRoomMax: the part that is only for smaller saves.
	smallRoomPart = 8
	smallRoomMax  = int64(1) << 30
	// dropRoomPart, dropRoomMax: the part that large saves get drop by drop, one WRITE in
	// dropEvery. Measured on macOS 26 beside a file that waits: with 4 WRITEs in a second a
	// new small file takes at most 4 s, with 1 it takes up to 34 s, and with none it never
	// ends. 3 GiB last for 12 minutes when a WRITE has 1 MiB.
	dropRoomPart = 16
	dropRoomMax  = int64(3) << 30
	dropEvery    = 250 * time.Millisecond
	dropPatience = 4
	// roomAskGap: longer than the longest wait of macOS before it asks again (30 s). Who
	// asks after that is another WRITE, and its time begins anew.
	roomAskGap = time.Minute
)

// errRoomLater: no room at this moment. The client asks again.
var errRoomLater = pin.ErrSpoolNoRoom

// roomClock remembers since when the room is full and nothing goes up.
type roomClock struct {
	progress atomic.Pointer[time.Time] // when the last bytes went up
	freed    atomic.Pointer[time.Time] // when room got free, for any reason
	mu       sync.Mutex
	since    time.Time // the first call without room after that
	asked    time.Time // the last one
	offline  bool
	put, bad int64 // what JuiceFS had sent, and how many requests had failed, at the last look

	told  map[roomCall]time.Time // the calls that were told to come later, and did not come yet
	telln atomic.Int32           // how many, to spare each WRITE the lock
}

// roomCall is a call that needs room: a WRITE at off of the save id, or the start of a save.
type roomCall struct {
	id, off int64
	name    string
}

func (c *roomClock) toldLater(call roomCall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.told == nil {
		c.told = make(map[roomCall]time.Time)
	}
	c.told[call] = time.Now()
	c.telln.Store(int32(len(c.told)))
}

// came: it is here again, or it needs no room any more.
func (c *roomClock) came(call roomCall) {
	if c.telln.Load() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.told, call)
	c.telln.Store(int32(len(c.told)))
}

// away counts the calls that come again: macOS sleeps up to 30 s before that. When room got
// free after their answer, nothing holds them.
func (c *roomClock) away() (n int64) {
	if c.telln.Load() == 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	freed := c.freed.Load()
	for call, at := range c.told {
		if time.Since(at) >= refusedWriteGap {
			delete(c.told, call)
		} else if freed == nil || freed.Before(at) {
			n++
		}
	}
	c.telln.Store(int32(len(c.told)))
	return n
}

// sleeps reports whether a WRITE of the save id was told to come later and did not come yet,
// also when there is room for it now.
func (c *roomClock) sleeps(id int64) bool {
	if c.telln.Load() == 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for call, at := range c.told {
		if call.id == id && time.Since(at) < refusedWriteGap {
			return true
		}
	}
	return false
}

// roomMoves says that an upload brought bytes to the server.
func (s *SpoolStore) roomMoves() {
	now := time.Now()
	s.clock.progress.Store(&now)
}

// stoodStill is the time in which calls found no room and nothing went up.
func (s *SpoolStore) stoodStill() time.Duration {
	c := &s.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	now, offline := time.Now(), pin.IsOffline()
	last := c.progress.Load()
	if c.asked.IsZero() || now.Sub(c.asked) > roomAskGap || last != nil && !last.Before(c.since) || c.offline && !offline {
		c.since = now
	}
	c.asked, c.offline = now, offline
	return now.Sub(c.since)
}

// sentMore looks at the counters of JuiceFS. On a link that became slow, one flush can take
// longer than the limit while bytes go up all the time.
func (s *SpoolStore) sentMore() bool {
	now, ok := pin.BackendStatsSnapshot() // it asks at most every 2 s
	if !ok || pin.IsOffline() {
		return false
	}
	c := &s.clock
	c.mu.Lock()
	more := c.put != 0 && now.ObjectPutBytes > c.put && now.ObjectErrors == c.bad
	c.put, c.bad = now.ObjectPutBytes, now.ObjectErrors
	c.mu.Unlock()
	return more
}

// waitForRoom blocks until try has succeeded, but not longer than roomPatience after began.
// ErrSpoolFull: nothing went up for the whole limit. The caller holds no shard and no
// e.mu. touch, which can be nil, runs at each look: a save whose WRITE waits is not idle.
func (s *SpoolStore) waitForRoom(call roomCall, began time.Time, try func() bool, touch func()) error {
	s.clock.came(call)
	if try() {
		return nil
	}
	s.stallWaiters.Add(1)
	defer s.stallWaiters.Add(-1)
	s.wakeFronts()
	for ; ; time.Sleep(capacityWaitPoll) {
		if s.closed.Load() {
			return fmt.Errorf("spool: store is closed") // the app quits: no room is not the reason
		}
		if touch != nil {
			touch()
		}
		if try() {
			return nil
		}
		still := s.stoodStill()
		if capacityWaitDeadline > 0 && still >= capacityWaitDeadline/3 &&
			time.Since(began) < roomPatience-3*time.Second && s.sentMore() { // the look can take 3 s
			s.roomMoves()
			continue
		}
		limit := capacityWaitDeadline
		if s.roomFor(1<<20, true) {
			limit *= dropPatience
		}
		if limit > 0 && still >= limit {
			jmlog.Warn("spool: a write gets \"no space left\": the room for waiting uploads is full, and nothing went up to the server",
				"for", still.Round(time.Second).String(), "offline", pin.IsOffline(), "used", s.used.Load())
			return ErrSpoolFull
		}
		if time.Since(began) >= roomPatience {
			s.clock.toldLater(call)
			return errRoomLater
		}
	}
}

// waitForHeadroom is waitForRoom for a new save.
func (s *SpoolStore) waitForHeadroom(name string) error {
	return s.waitForRoom(roomCall{name: name}, time.Now(), func() bool {
		ec := s.effectiveCapacity()
		return ec <= 0 || s.used.Load() < ec
	}, nil)
}

// StallWaiters returns the number of calls that wait for room, also those that were just
// told to come later.
func (s *SpoolStore) StallWaiters() int64 { return s.stallWaiters.Load() + s.clock.away() }

// roomFor reports whether delta bytes of the room are free. leave: the save leaves the last
// part to small ones (leavesRoom).
func (s *SpoolStore) roomFor(delta int64, leave bool) bool {
	ec := s.effectiveCapacity()
	if ec > 0 && leave {
		ec -= roomForSmall(ec)
	}
	return ec <= 0 || s.used.Load()+delta <= ec
}

// leavesRoom reports that the save, size bytes long, never takes the last part of the room:
// its bytes go up while it is written. One that must stay whole here can have all of it.
// The caller holds e.mu.
func (e *SpoolEntry) leavesRoom(size int64) bool {
	return size > largeSaveBytes && e.staysHere == ""
}

// roomForSmall is the last part of a room of ec bytes, which a large save cannot have.
func roomForSmall(ec int64) int64 { return min(ec/smallRoomPart, smallRoomMax) }

// roomLine is the line of the WRITEs of large saves that wait for room. Who comes later
// leaves the room of those before it alone. Else one WRITE can wait until it is told to come
// later while newer ones pass it, and macOS then sleeps for up to 30 s before it asks again.
type roomLine struct {
	mu      sync.Mutex
	waiting []*roomPlace
	drop    time.Time // when the last WRITE got room of the last part
}

type roomPlace struct{ need int64 }

func (l *roomLine) join(p *roomPlace, need int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p.need = need; !slices.Contains(l.waiting, p) {
		l.waiting = append(l.waiting, p)
	}
}

func (l *roomLine) leave(p *roomPlace) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if i := slices.Index(l.waiting, p); i >= 0 {
		l.waiting = slices.Delete(l.waiting, i, i+1)
	}
}

// ahead is the room that those before p wait for; everybody, when p is not in the line.
func (l *roomLine) ahead(p *roomPlace) (n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, w := range l.waiting {
		if w == p {
			break
		}
		n += w.need
	}
	return n
}

// goesOn reports whether a WRITE of a large save can take need bytes now. drop: they are of
// the last part.
func (s *SpoolStore) goesOn(need int64, p *roomPlace) (ok, drop bool) {
	ahead := s.line.ahead(p)
	last := int64(0)
	if ec := s.effectiveCapacity(); ec > 0 {
		last = min(ec/dropRoomPart, dropRoomMax)
	}
	if s.roomFor(ahead+need+last, true) {
		return true, false
	}
	s.line.mu.Lock()
	due := time.Since(s.line.drop) >= dropEvery
	s.line.mu.Unlock()
	return ahead == 0 && due && s.roomFor(need, true), true
}

func (l *roomLine) dropped() {
	l.mu.Lock()
	l.drop = time.Now()
	l.mu.Unlock()
}

// ---- local copies without all their blocks ---------------------------------

// localCopies has the local copies that do not have a block for each of their bytes.
type localCopies struct {
	mu     sync.Mutex
	byFile map[string]*localCopy
}

type localCopy struct {
	freed   int64 // bytes of its length that have no block here
	counted bool  // used has the rest
}

// openLocal says that freed bytes of the local copy file have no block. A copy that is new
// here is not counted yet.
func (s *SpoolStore) openLocal(file string, freed int64) {
	s.copies.mu.Lock()
	defer s.copies.mu.Unlock()
	c := s.copies.byFile[file]
	if c == nil {
		s.addLocalLocked(file, &localCopy{freed: freed})
		return
	}
	if c.counted {
		s.used.Add(c.freed - freed)
	}
	c.freed = freed
}

func (s *SpoolStore) addLocalLocked(file string, c *localCopy) {
	if s.copies.byFile == nil {
		s.copies.byFile = make(map[string]*localCopy)
	}
	s.copies.byFile[file] = c
}

// changeLocal: n more bytes of the copy have no block, or fewer if n is negative. Bytes
// that lose their block give their room back. For those that get one the caller has it.
func (s *SpoolStore) changeLocal(file string, n int64) {
	s.copies.mu.Lock()
	c := s.copies.byFile[file]
	release := c != nil && c.counted && n > 0
	if c != nil {
		c.freed += n
	}
	s.copies.mu.Unlock()
	if release {
		s.releaseCapacity(n)
	}
}

// localBytes is what a copy of size bytes takes of the disk.
func (s *SpoolStore) localBytes(file string, size int64) int64 {
	s.copies.mu.Lock()
	defer s.copies.mu.Unlock()
	if c := s.copies.byFile[file]; c != nil {
		return max(0, size-c.freed)
	}
	return size
}

// releaseLocal gives back the room of a copy of size bytes that waits no longer.
func (s *SpoolStore) releaseLocal(file string, size int64) {
	s.copies.mu.Lock()
	if c := s.copies.byFile[file]; c != nil {
		if !c.counted {
			size = 0
		}
		size, c.counted = max(0, size-c.freed), false
	}
	s.copies.mu.Unlock()
	s.releaseCapacity(size)
}

// countLocal takes room for a copy of size bytes, whether there is some or not.
func (s *SpoolStore) countLocal(file string, size int64) {
	s.copies.mu.Lock()
	if c := s.copies.byFile[file]; c != nil {
		if c.counted {
			size = 0
		}
		size, c.counted = max(0, size-c.freed), true
	}
	s.copies.mu.Unlock()
	s.used.Add(size)
}

// markUncountedLocal records that file is not counted in s.used (e.g. a held
// DrainDone row whose local copy was already unlinked before a restart) so a
// subsequent releaseLocal releases 0 bytes instead of subtracting from other
// queued saves.
func (s *SpoolStore) markUncountedLocal(file string) {
	s.copies.mu.Lock()
	if c := s.copies.byFile[file]; c != nil {
		c.counted = false
	} else {
		s.addLocalLocked(file, &localCopy{counted: false})
	}
	s.copies.mu.Unlock()
}

// forgetLocal: the copy is gone.
func (s *SpoolStore) forgetLocal(file string) {
	s.copies.mu.Lock()
	delete(s.copies.byFile, file)
	s.copies.mu.Unlock()
}

// stretchLocal: n more bytes of the copy have no block, and never had any.
func (s *SpoolStore) stretchLocal(file string, n int64) {
	s.copies.mu.Lock()
	defer s.copies.mu.Unlock()
	c := s.copies.byFile[file]
	if c == nil {
		c = &localCopy{counted: true}
		s.addLocalLocked(file, c)
	}
	c.freed += n
}
