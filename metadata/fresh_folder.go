package metadata

import (
	"time"
)

// A FOLDER THAT A TEAMMATE HAS JUST CHANGED.
//
// Redis tells this Mac that a folder changed, not what changed in it. The feed
// reads such a folder after a pause (200 ms on a cable, 1.5 s through a tunnel,
// tuningForClass), so that a hundred changes cost one read. Until then the
// mirror has the old list.
//
// A request that comes in that pause got its answer from the old list. For a
// new file that answer is "no such file", and the NFS client keeps it for one
// to two seconds (its folder attributes say that nothing changed). For a file
// that a teammate replaced it is the old file.
//
// So a request about a folder with a change that is not read has that folder
// read now, and the requests whose answer the client would keep wait for the
// read: a name that the mirror does not have, the folder's own attributes, and
// its list. The read is the one that the feed owed anyway. No request asks
// Redis about a folder that the feed has no change of, so a user who works
// alone, or offline, sends nothing more.
//
// A request waits for ONE read of its folder that began after the request
// came. That read has all that Redis had at that moment. A save changes its
// folder several times; a request does not wait for the read of a change that
// comes while its own read runs.
//
// Only an event of Redis counts as such a change. The app also reads folders
// again for itself (a "._" file that the server lost, a folder found below a
// new one). No request waits for those: they are no news from a teammate, and
// a LOOKUP must not stand still while such a read hangs.
//
// A folder that a request waits for is read first: before the other folders of
// its flush, and next when a flush already runs (on a far link the folders are
// read one after the other, two round trips each).
//
// One folder is read for requests twice in two seconds (urgentRepeat), and for
// at most one part in freshFolderShare of the time: a teammate who copies a
// thousand files into a folder changes it the whole time, and each read costs
// the whole list. Only the folders that requests asked for are read early; the
// others wait for the pause as before.
//
// How long programs stand still for all this is for folderWaits to say
// (folder_waits.go), and for nobody else.

const (
	// freshFolderShare: a folder whose read takes t is read for requests
	// freshFolderBurst times in freshFolderBurst*freshFolderShare*t, so that
	// these reads take at most one part in freshFolderShare of the time. The
	// same holds for urgentRepeat: twice in two seconds.
	freshFolderShare = 4
	freshFolderBurst = 2
	// freshFolderRow: after so many folders that requests asked for, a flush
	// reads one of the others. Eight busy folders that programs look at all the
	// time would else keep the rest from being read for ever.
	freshFolderRow  = 4
	freshFolderKept = 4096 // folders that the limits above remember
)

func (c *inodeCoalescer) countLocked() {
	c.unread.Store(int64(len(c.told) + len(c.toldRunning)))
}

// wakeLocked tells the requests that wait that a folder was read.
func (c *inodeCoalescer) wakeLocked() {
	if c.read != nil {
		close(c.read)
		c.read = nil
	}
}

// wantLocked notes that a request asked for folder inode: a due flush reads it,
// and a flush that runs reads it next. It counts until the read begins.
func (c *inodeCoalescer) wantLocked(inode uint64) {
	if c.wanted == nil {
		c.wanted = make(map[uint64]struct{})
	}
	c.wanted[inode] = struct{}{}
}

// takeLocked takes the folders that a flush reads now out of those that
// changed. When the pause is over it takes all. When a request is due it takes
// only the folders that requests asked for: a large folder that changes the
// whole time is not read each time somebody looks at a small one. The others
// keep their pause.
func (c *inodeCoalescer) takeLocked(now time.Time) (batch, told map[uint64]struct{}) {
	if len(c.slowQuiet) == 0 {
		if c.quietAt.IsZero() || !now.Before(c.quietAt) {
			batch, told = c.dirty, c.told
			c.dirty, c.told = make(map[uint64]struct{}), nil
			c.batchStart, c.quietAt, c.due = time.Time{}, time.Time{}, time.Time{}
			return batch, told
		}
		if !c.due.IsZero() && !now.Before(c.due) {
			c.due = time.Time{}
			batch, told = make(map[uint64]struct{}), make(map[uint64]struct{})
			for inode := range c.wanted {
				c.moveLocked(inode, batch, told)
			}
		}
		if len(c.dirty) > 0 {
			if next := c.earliestDueLocked(); !next.IsZero() {
				c.armLocked(max(0, next.Sub(now)))
			}
		}
		return batch, told
	}

	batch, told = make(map[uint64]struct{}), make(map[uint64]struct{})
	if !c.quietAt.IsZero() && !now.Before(c.quietAt) {
		c.batchStart, c.quietAt = time.Time{}, time.Time{}
		for inode := range c.dirty {
			if _, slow := c.slowQuiet[inode]; !slow {
				c.moveLocked(inode, batch, told)
			}
		}
	}
	if !c.due.IsZero() && !now.Before(c.due) {
		c.due = time.Time{}
		for inode := range c.wanted {
			c.moveLocked(inode, batch, told)
		}
	}
	for inode, at := range c.slowQuiet {
		if !now.Before(at) {
			c.moveLocked(inode, batch, told)
		}
	}
	if len(c.dirty) > 0 {
		if next := c.earliestDueLocked(); !next.IsZero() {
			c.armLocked(max(0, next.Sub(now)))
		}
	}
	return batch, told
}

// moveLocked moves folder inode from the changed ones into a flush.
func (c *inodeCoalescer) moveLocked(inode uint64, batch, told map[uint64]struct{}) bool {
	if _, ok := c.dirty[inode]; !ok {
		return false
	}
	delete(c.dirty, inode)
	delete(c.slowStart, inode)
	delete(c.slowQuiet, inode)
	batch[inode] = struct{}{}
	if _, ok := c.told[inode]; ok {
		delete(c.told, inode)
		told[inode] = struct{}{}
	}
	if len(c.dirty) == len(c.slowQuiet) {
		c.batchStart, c.quietAt = time.Time{}, time.Time{}
	}
	return true
}

// jumpTheQueue puts the folders that requests asked for before the others that
// the running flush has left to read: those of its queue, and changed ones that
// are not in it yet. It reports how many of the queue they are.
//
// While programs go on asking for folders that go on changing, this flush does not end,
// and the next one waits for it. So when the pause of the other changed folders is over they
// join the queue, at its end, and get their turn there (freshFolderRow). When that
// would be more than a flush reads folder by folder, it takes no more, not even one
// that a request asked for: it ends, and the next one has a full SCAN.
func (c *inodeCoalescer) jumpTheQueue(queue []uint64) ([]uint64, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.wanted) == 0 || c.stopped || c.running == nil {
		return queue, 0
	}
	if c.toldRunning == nil {
		c.toldRunning = make(map[uint64]struct{})
	}
	first := make([]uint64, 0, len(c.wanted))
	var rest []uint64
	for _, inode := range queue {
		if _, ok := c.wanted[inode]; ok {
			first = append(first, inode)
		} else {
			rest = append(rest, inode)
		}
	}
	now := time.Now()
	over := !c.quietAt.IsZero() && !now.Before(c.quietAt)
	readyExtra := 0
	if over {
		readyExtra += len(c.dirty) - len(c.slowQuiet)
	}
	for _, at := range c.slowQuiet {
		if !now.Before(at) {
			readyExtra++
		}
	}
	if readyExtra > 0 && len(queue)+readyExtra > c.tuning().burstCeiling {
		return append(first, rest...), len(first)
	}
	for inode := range c.wanted {
		_, queued := c.running[inode]
		// One that is in the queue too is read once: that read is still to begin.
		if c.moveLocked(inode, c.running, c.toldRunning) && !queued {
			first = append(first, inode)
		}
	}
	if over {
		for inode := range c.dirty {
			if _, slow := c.slowQuiet[inode]; slow {
				continue
			}
			_, queued := c.running[inode]
			if c.moveLocked(inode, c.running, c.toldRunning) && !queued {
				rest = append(rest, inode)
			}
		}
	}
	for inode, at := range c.slowQuiet {
		if now.Before(at) {
			continue
		}
		_, queued := c.running[inode]
		if c.moveLocked(inode, c.running, c.toldRunning) && !queued {
			rest = append(rest, inode)
		}
	}
	c.due = time.Time{} // the flush that it stood for is this one
	return append(first, rest...), len(first)
}

// beginRead notes that the read of these folders begins now: what Redis
// reported before this moment is in the read.
func (c *inodeCoalescer) beginRead(inodes ...uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	if c.begun == nil {
		c.begun = make(map[uint64]uint64)
	}
	for _, inode := range inodes {
		c.begun[inode] = c.seq
		delete(c.wanted, inode)
	}
}

// endReadLocked notes that the read of folder inode ended.
func (c *inodeCoalescer) endReadLocked(inode uint64) {
	at, ok := c.begun[inode]
	if !ok {
		return
	}
	delete(c.begun, inode)
	if c.readAt == nil || len(c.readAt) >= freshFolderKept {
		c.readAt = make(map[uint64]uint64)
	}
	c.readAt[inode] = at
}

func (c *inodeCoalescer) oneRead(inode uint64, took time.Duration, err error) {
	c.rc.folderWaits.read(inode, took, err)
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.running, inode)
	delete(c.toldRunning, inode)
	c.endReadLocked(inode)
	c.countLocked()
	c.wakeLocked()
}

func (c *inodeCoalescer) allRead() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for inode := range c.running {
		if _, again := c.dirty[inode]; !again { // else a request waits for the next read
			delete(c.wanted, inode) // a full SCAN reads it
		}
		c.endReadLocked(inode)
	}
	c.running, c.toldRunning = nil, nil
	c.countLocked()
	c.wakeLocked()
}

// hurry has folder inode read without the debounce when Redis reported a
// change of it that the mirror does not have. It returns nil when there is no
// such change, when the folder was read for a request a moment ago and the
// debounce decides again, or when the request has its read. Else the channel
// is closed when a folder has been read; the caller asks again then.
//
// need is the request's own: 0 at its first call. The request is owed ONE read
// that began after it came: that read has all that Redis had at that moment.
// A save changes its folder several times, and a change that comes during the
// read is later news; a request that waited for it too stood still for two
// reads (at 200 ms: 0.4 s and then 1.4 s).
func (c *inodeCoalescer) hurry(inode uint64, need *uint64) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return nil
	}
	// Only a change that Redis reported: a folder that the app reads again
	// for itself is no news from a teammate, and its read can hang.
	_, dirty := c.told[inode]
	_, running := c.toldRunning[inode]
	if !dirty && !running {
		return nil
	}
	at, begun := c.begun[inode]
	if *need == 0 {
		*need = c.seq + 1 // the next read that begins
		if begun && !dirty {
			*need = at // nothing came since the read that runs began: it is that one
		}
	} else if c.readAt[inode] >= *need {
		return nil
	}
	switch {
	case begun && at >= *need: // the read that runs is the request's
	case running && !begun: // in the queue of the flush: it is next
		c.wantLocked(inode)
	case dirty:
		if _, asked := c.wanted[inode]; !asked {
			// Two reads for requests in each span, not one: a save is several
			// changes of its folder (a temporary name, the rename, the old file
			// gone), and the first read can come between them.
			now := time.Now()
			span := freshFolderBurst * max(urgentRepeat, freshFolderShare*c.rc.folderWaits.took(inode))
			at := c.hurried[inode]
			if !at[0].IsZero() && now.Sub(at[0]) < span {
				return nil // read for requests a moment ago
			}
			if c.hurried == nil || len(c.hurried) >= freshFolderKept {
				c.hurried = make(map[uint64][freshFolderBurst]time.Time)
			}
			c.hurried[inode] = [freshFolderBurst]time.Time{at[1], now}
			c.wantLocked(inode)
		}
		if c.due.IsZero() {
			c.due = time.Now().Add(urgentDelay)
			c.armLocked(urgentDelay)
		}
	default:
		return nil
	}
	if c.read == nil {
		c.read = make(chan struct{})
	}
	return c.read
}

// AnyFolderUnread reports that the feed knows of a changed folder that it has
// not read. It costs one atomic load.
func (rc *RedisClient) AnyFolderUnread() bool {
	co := rc.dirFeed.Load()
	return co != nil && co.unread.Load() != 0
}

// HurryFolder has the feed read folder inode now when it knows of a change of
// the folder that the mirror does not have. The request waits for that read for
// at most wait, and only for as long as folderWaits allows: for one read that
// began after this call, not for the reads of changes that come later. It
// reports whether the folder was read meanwhile. Nothing is asked for a folder
// that the feed has no change of.
//
// The mirror can have changed during the wait in every case, also when this
// says no: the caller looks again.
func (rc *RedisClient) HurryFolder(inode uint64, wait time.Duration) (read bool) {
	co := rc.dirFeed.Load()
	if co == nil || co.unread.Load() == 0 || inode == 0 || syntheticInode(inode) {
		return false
	}
	var need uint64
	done := co.hurry(inode, &need)
	if done == nil || wait <= 0 {
		return false
	}
	left, end := rc.folderWaits.begin(inode)
	if end == nil {
		return false
	}
	inVain := false
	defer func() { end(inVain) }()
	if left < wait {
		wait = left
	}
	limit := time.NewTimer(wait)
	defer limit.Stop()
	for ; done != nil; done = co.hurry(inode, &need) {
		select {
		case <-done:
			read = true
		case <-limit.C:
			inVain = true
			return false
		case <-rc.stopCh:
			return false
		}
	}
	return read
}

// FolderFeedForTest gives rc a feed of changed folders that calls read with
// each batch instead of asking Redis, with a debounce of an hour: only a
// request has a folder read. change reports a change of a folder, as an event
// of Redis does. A request may wait for ten seconds, so that a busy machine
// does not decide a test. It is for the tests of other packages.
func (rc *RedisClient) FolderFeedForTest(read func(inodes []uint64)) (change func(inode uint64), stop func()) {
	co := newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 1 << 20}
	}
	co.apply = read
	rc.folderWaits.one, rc.folderWaits.all = 10*time.Second, 10*time.Second
	rc.dirFeed.Store(co)
	return co.event, func() {
		rc.dirFeed.Store(nil)
		co.stop()
	}
}
