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
// the whole list.

const (
	// freshFolderShare: a folder whose read takes t is read for requests
	// freshFolderBurst times in freshFolderBurst*freshFolderShare*t, so that
	// these reads take at most one part in freshFolderShare of the time. The
	// same holds for urgentRepeat: twice in two seconds.
	freshFolderShare = 4
	freshFolderBurst = 2
	// freshFolderQuiet: after a request waited for a folder in vain, none
	// waits for it until it is read, or for this long.
	freshFolderQuiet = 10 * time.Second
	freshFolderKept  = 4096 // folders that the limits above remember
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

// wantedFirstLocked is the order in which a flush reads its folders: those
// that a request asked for come first.
func (c *inodeCoalescer) wantedFirstLocked(batch map[uint64]struct{}) []uint64 {
	order := make([]uint64, 0, len(batch))
	for inode := range batch {
		if _, ok := c.asked[inode]; ok {
			order = append(order, inode)
		}
	}
	for inode := range batch {
		if _, ok := c.asked[inode]; !ok {
			order = append(order, inode)
		}
	}
	return order
}

// jumpTheQueue puts the changed folders that a request asked for a moment ago
// before the folders that the running flush has left to read.
func (c *inodeCoalescer) jumpTheQueue(queue []uint64) []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.due.IsZero() || c.stopped || c.running == nil {
		return queue // no request waits
	}
	now := time.Now()
	var first []uint64
	for inode := range c.dirty {
		if at, ok := c.asked[inode]; ok && now.Sub(at) < urgentRepeat {
			first = append(first, inode)
		}
	}
	for _, inode := range first {
		delete(c.dirty, inode)
		c.running[inode] = struct{}{}
		if _, ok := c.told[inode]; ok {
			delete(c.told, inode)
			if c.toldRunning == nil {
				c.toldRunning = make(map[uint64]struct{})
			}
			c.toldRunning[inode] = struct{}{}
		}
	}
	if len(c.dirty) == 0 {
		c.batchStart = time.Time{}
	}
	c.due = time.Time{} // the flush that it stood for is this one
	return append(first, queue...)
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

func (c *inodeCoalescer) oneRead(inode uint64, took time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.running, inode)
	delete(c.toldRunning, inode)
	delete(c.late, inode)
	c.endReadLocked(inode)
	if c.took == nil || len(c.took) >= freshFolderKept {
		c.took = make(map[uint64]time.Duration)
	}
	c.took[inode] = took
	c.countLocked()
	c.wakeLocked()
}

func (c *inodeCoalescer) allRead() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for inode := range c.running {
		delete(c.late, inode)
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
	if *need == 0 {
		*need = c.seq + 1 // the next read that begins
		if at, begun := c.begun[inode]; begun && !dirty {
			*need = at // nothing came since the read that runs began: it is that one
		}
	} else if c.readAt[inode] >= *need {
		return nil
	}
	now := time.Now()
	if at, ok := c.late[inode]; ok && now.Sub(at) < freshFolderQuiet {
		return nil
	}
	if dirty {
		// Two reads for requests in each span, not one: a save is several
		// changes of its folder (a temporary name, the rename, the old file
		// gone), and the first read can come between them.
		span := freshFolderBurst * max(urgentRepeat, freshFolderShare*c.took[inode])
		if at := c.hurried[inode]; !at[0].IsZero() && now.Sub(at[0]) < span {
			// Read for requests a moment ago. A flush that is due for
			// another request, or that runs, reads it all the same.
			if !running && c.due.IsZero() {
				return nil
			}
		} else {
			if c.hurried == nil || len(c.hurried) >= freshFolderKept {
				c.hurried = make(map[uint64][freshFolderBurst]time.Time)
			}
			if c.asked == nil || len(c.asked) >= freshFolderKept {
				c.asked = make(map[uint64]time.Time)
			}
			c.hurried[inode], c.asked[inode] = [freshFolderBurst]time.Time{at[1], now}, now
			if c.due.IsZero() {
				c.due = now.Add(urgentDelay)
				c.armLocked(urgentDelay)
			}
		}
	}
	if c.read == nil {
		c.read = make(chan struct{})
	}
	return c.read
}

// gaveUp notes that a request waited for folder inode until its limit.
func (c *inodeCoalescer) gaveUp(inode uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.late == nil || len(c.late) >= freshFolderKept {
		c.late = make(map[uint64]time.Time)
	}
	c.late[inode] = time.Now()
}

// AnyFolderUnread reports that the feed knows of a changed folder that it has
// not read. It costs one atomic load.
func (rc *RedisClient) AnyFolderUnread() bool {
	co := rc.dirFeed.Load()
	return co != nil && co.unread.Load() != 0
}

// HurryFolder has the feed read folder inode now when it knows of a change of
// the folder that the mirror does not have, and waits for that read for at
// most wait: for one read that began after this call, not for the reads of
// changes that come later. It reports whether the folder was read meanwhile.
// Nothing is asked for a folder that the feed has no change of.
func (rc *RedisClient) HurryFolder(inode uint64, wait time.Duration) (read bool) {
	co := rc.dirFeed.Load()
	if co == nil || co.unread.Load() == 0 || inode == 0 || syntheticInode(inode) {
		return false
	}
	var limit *time.Timer
	var need uint64
	for {
		done := co.hurry(inode, &need)
		if done == nil {
			return read
		}
		if wait <= 0 {
			return false
		}
		if limit == nil {
			limit = time.NewTimer(wait)
			defer limit.Stop()
		}
		select {
		case <-done:
			read = true
		case <-limit.C:
			co.gaveUp(inode)
			return false
		case <-rc.stopCh:
			return false
		}
	}
}

// FolderFeedForTest gives rc a feed of changed folders that calls read with
// each batch instead of asking Redis, with a debounce of an hour: only a
// request has a folder read. change reports a change of a folder, as an event
// of Redis does. It is for the tests of other packages.
func (rc *RedisClient) FolderFeedForTest(read func(inodes []uint64)) (change func(inode uint64), stop func()) {
	co := newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 1 << 20}
	}
	co.apply = read
	rc.dirFeed.Store(co)
	return co.event, func() {
		rc.dirFeed.Store(nil)
		co.stop()
	}
}
