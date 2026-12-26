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
// One folder is read for a request once in urgentRepeat, and for at most one
// part in freshFolderShare of the time: a teammate who copies a thousand files
// into a folder changes it the whole time, and each read costs the whole list.

const (
	// freshFolderShare: after a read that took t, the next read for a
	// request comes no sooner than freshFolderShare*t later.
	freshFolderShare = 4
	// freshFolderQuiet: after a request waited for a folder in vain, none
	// waits for it for this long.
	freshFolderQuiet = 10 * time.Second
	freshFolderKept  = 4096 // folders that the limits above remember
)

func (c *inodeCoalescer) countLocked() {
	c.unread.Store(int64(len(c.dirty) + len(c.running)))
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

func (c *inodeCoalescer) oneRead(inode uint64, took time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.running, inode)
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
	c.running = nil
	c.countLocked()
	c.wakeLocked()
}

// hurry has folder inode read without the debounce when the feed knows of a
// change of it that the mirror does not have. It returns nil when there is no
// such change, or when the folder was read for a request a moment ago and the
// debounce decides again. Else the channel is closed when a folder has been
// read; the caller asks again then.
func (c *inodeCoalescer) hurry(inode uint64) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return nil
	}
	_, dirty := c.dirty[inode]
	_, running := c.running[inode]
	if !dirty && !running {
		return nil
	}
	now := time.Now()
	if at, ok := c.late[inode]; ok && now.Sub(at) < freshFolderQuiet {
		return nil
	}
	if dirty && c.due.IsZero() {
		if at, ok := c.hurried[inode]; ok && now.Sub(at) < max(urgentRepeat, freshFolderShare*c.took[inode]) {
			if !running {
				return nil
			}
		} else {
			if c.hurried == nil || len(c.hurried) >= freshFolderKept {
				c.hurried = make(map[uint64]time.Time)
			}
			if c.asked == nil || len(c.asked) >= freshFolderKept {
				c.asked = make(map[uint64]time.Time)
			}
			c.hurried[inode], c.asked[inode] = now, now
			c.due = now.Add(urgentDelay)
			c.armLocked(urgentDelay)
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
// most wait. It reports whether the folder was read meanwhile. Nothing is
// asked for a folder that the feed has no change of.
func (rc *RedisClient) HurryFolder(inode uint64, wait time.Duration) (read bool) {
	co := rc.dirFeed.Load()
	if co == nil || co.unread.Load() == 0 || inode == 0 || syntheticInode(inode) {
		return false
	}
	var limit *time.Timer
	for {
		done := co.hurry(inode)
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
	return co.add, func() {
		rc.dirFeed.Store(nil)
		co.stop()
	}
}
