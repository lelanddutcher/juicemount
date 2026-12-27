/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package vfs

import (
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

// WHAT IS WRITTEN SO FAR (patch 0055).
//
// A flush of JuiceFS holds every later write of the file until the engine has all
// of it. Who changes many bytes inside a file, group after group, and wants to
// know of each group when the server has it, therefore waits with the next group
// until the last one is committed: the link carries nothing during the round trips
// to the engine, two or more for each group.
//
// JMMarkSoFar is the first half of a flush of what the file has at the call. Its
// slices take no more bytes and their upload starts. The call does not wait: it
// returns a mark. JMKeptSoFar waits until the engine has all slices up to a mark.
// Writes go on meanwhile: they make new slices, which are committed after these
// (commitThread keeps the order of a chunk, so bytes that are written later over
// the same place win, as before). Several calls can wait at once.
//
// JMSentSoFar waits until the object store has the blocks of all slices up to a
// mark, and not for their commit. That is the moment for the next group: its
// upload then has the link to itself, while the group before is committed.
//
// The next group can be written before that moment, so that its slice has its
// number (a round trip to the engine) when the link is free. JuiceFS closes a slice
// that nobody wrote for a second, and would upload it beside the group before:
// while a call waits for a mark, it leaves that to the next mark (jmTakesTurns).
// A slice that is older than the flush time of upstream (5 s) is closed as before.
//
// The answer is the first error of the writer, also when a later slice made it:
// a caller then knows of none of its bytes whether the server has them.

// jmNextSlice numbers the slices of f in the order in which they are made.
// Locked by f.
func (f *fileWriter) jmNextSlice() uint64 {
	f.jmSlices++
	return f.jmSlices
}

// jmMoved tells the calls that wait that a slice is uploaded or left its chunk.
// Locked by f.
func (f *fileWriter) jmMoved() {
	if f.jmKept != nil {
		f.jmKept.Broadcast()
	}
}

// jmWaitsFor reports whether a slice up to last is still there. Locked by f.
func (f *fileWriter) jmWaitsFor(last uint64) bool {
	for _, c := range f.chunks {
		// the oldest of a chunk is its first
		if len(c.slices) > 0 && c.slices[0].jmSeq <= last {
			return true
		}
	}
	return false
}

// jmMarkSoFar closes the slices that f has now and starts their upload. The mark is
// the last of them.
func (f *fileWriter) jmMarkSoFar() uint64 {
	f.Lock()
	defer f.Unlock()
	for _, c := range f.chunks {
		for _, s := range c.slices {
			jmMarkSmallSave(f, s)
			if !s.freezed {
				s.freezed = true
				go s.flushData()
			}
		}
	}
	return f.jmSlices
}

// jmTakesTurns reports that a call waits for a mark of f: the slices after it are closed
// by the next mark, and not for being idle. Locked by f.
func (f *fileWriter) jmTakesTurns() bool { return f.jmWaits > 0 }

// jmUploads reports whether the upload of a slice up to last still runs. Locked by f.
func (f *fileWriter) jmUploads(last uint64) bool {
	for _, c := range f.chunks {
		for _, s := range c.slices {
			if s.jmSeq > last {
				break
			}
			if !s.done {
				return true
			}
		}
	}
	return false
}

// jmKeptSoFar is the wait of flush, for the slices up to last. It holds no write.
// sent: it ends when their blocks are uploaded, and says nothing about an error of them.
func (f *fileWriter) jmKeptSoFar(ctx meta.Context, last uint64, sent bool) syscall.Errno {
	start := time.Now()
	f.Lock()
	defer f.Unlock()
	if f.jmKept == nil {
		f.jmKept = utils.NewCond(f)
	}
	f.jmWaits++
	defer func() { f.jmWaits-- }()
	// the limits of flush
	retries := jmLiveRetries(f.w.store, f.w.maxRetries)
	wait := time.Second * time.Duration((retries+2)*(retries+2)/2)
	if wait < jmFlushWait {
		wait = jmFlushWait
	}
	deadline := time.Now().Add(wait)
	for sent && f.jmUploads(last) || !sent && f.jmWaitsFor(last) {
		if f.jmGiveUpLocked() {
			return syscall.EIO
		}
		if f.jmKept.WaitWithTimeout(jmLinkLook) && ctx.Canceled() && time.Since(start) > jmLivePutTimeout(f.w.store, f.w.conf.Chunk.PutTimeout)*2 {
			logger.Warnf("flush so far of %d interrupted after %s", f.inode, time.Since(start))
			return syscall.EINTR
		}
		if deadline = jmFlushDeadline(f.w.store, deadline, wait); time.Now().After(deadline) {
			logger.Errorf("flush so far of %d: nothing left for %s", f.inode, wait)
			return syscall.EIO
		}
	}
	if sent {
		return 0
	}
	return f.err
}

// JMMarkSoFar closes what was written through fh up to now and starts its upload
// (jm_so_far.go). It does not wait. The mark is for JMKeptSoFar.
func (v *VFS) JMMarkSoFar(ctx Context, ino Ino, fh uint64) (mark uint64, err syscall.Errno) {
	defer func() { logit(ctx, "fsync", err, "(%d,mark %d)", ino, mark) }()
	h := v.findHandle(ino, fh)
	if h == nil || IsSpecialNode(ino) {
		return 0, syscall.EBADF
	}
	if f, ok := h.writer.(*fileWriter); ok {
		mark = f.jmMarkSoFar()
	}
	return mark, 0
}

// JMSentSoFar waits until the object store has the blocks of what was written through
// fh up to mark. It says nothing about them: JMKeptSoFar tells an error.
func (v *VFS) JMSentSoFar(ctx Context, ino Ino, fh uint64, mark uint64) (err syscall.Errno) {
	defer func() { logit(ctx, "fsync", err, "(%d,sent %d)", ino, mark) }()
	h := v.findHandle(ino, fh)
	if h == nil || IsSpecialNode(ino) {
		return syscall.EBADF
	}
	if f, ok := h.writer.(*fileWriter); ok {
		err = f.jmKeptSoFar(ctx, mark, true)
	}
	return
}

// JMKeptSoFar waits until the engine has what was written through fh up to mark, and
// holds no later write. The errors are those of Fsync.
func (v *VFS) JMKeptSoFar(ctx Context, ino Ino, fh uint64, mark uint64) (err syscall.Errno) {
	defer func() { logit(ctx, "fsync", err, "(%d,kept %d)", ino, mark) }()
	h := v.findHandle(ino, fh)
	if h == nil || IsSpecialNode(ino) {
		return syscall.EBADF
	}
	f, ok := h.writer.(*fileWriter)
	if !ok {
		return v.Fsync(ctx, ino, 0, fh)
	}
	err = f.jmKeptSoFar(ctx, mark, false)
	if err == syscall.ENOENT || err == syscall.EPERM || err == syscall.EINVAL {
		err = syscall.EBADF
	}
	return
}
