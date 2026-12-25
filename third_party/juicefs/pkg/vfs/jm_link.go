/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package vfs

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/jmlink"
	"github.com/juicedata/juicefs/pkg/meta"
)

// READ, WRITE, FLUSH and FSYNC end when the server is gone (patch 0051, pkg/jmlink).
// The blocks of the object store are not cut: a download goes on by itself and can
// still fill the cache.

const (
	// jmLinkLook is how often a waiting call looks.
	jmLinkLook = 250 * time.Millisecond
	// jmWorthKeeping: a file that has sent this much waits for the link, as before.
	// JuiceFS keeps the first error of an open file, so to end it means to send the
	// file again, and nobody but the app's uploader writes this much. A program that
	// saves inside a file of the server waits for its fsync, and gets the error.
	jmWorthKeeping = 64 << 20
)

// jmReadEnds reports that the read of s ends now. While the cache of this Mac gives the
// block it does not, however slow the disk is: how long a program waits for that is for
// the app to say.
func (s *sliceReader) jmReadEnds() bool { return !s.jmDisk.Load() && jmlink.Down() }

// jmFromDisk is ctx for a read of blocks. disk is true until one is not in the cache.
func jmFromDisk(ctx context.Context, disk *atomic.Bool) context.Context {
	disk.Store(true)
	return jmlink.WithNotHere(ctx, func() { disk.Store(false) })
}

// THE WRITER AFTERWARDS. JuiceFS has one writer for each open file, however many
// descriptors have it open, and it keeps its first error until the last of them is closed.
// That is right for a descriptor whose bytes are lost: each fsync has to say so. But a
// descriptor that is opened later has lost nothing. So it gets a new writer (jmReplaced), as
// soon as nothing of the old one can reach the server any more. The old one goes on giving
// its error to those that had the file open before.
// Its length counts bytes that never came, so nobody is told it (jmLength).

// jmEnd is the end of f: nothing is committed after it. Locked by f.
func (f *fileWriter) jmEnd() {
	f.jmGaveUp.Store(true)
	if len(f.chunks) == 0 {
		f.jmDone.Store(true)
	}
}

func (f *fileWriter) jmReplaced() bool { return f.jmDone.Load() }

func (f *fileWriter) jmLength() uint64 {
	if f.jmGaveUp.Load() {
		return 0
	}
	return f.GetLength()
}

func (f *fileWriter) jmGiveUp() bool {
	f.Lock()
	defer f.Unlock()
	return f.jmGiveUpLocked()
}

// jmGiveUpLocked reports that the call that writes f ends now. What is not committed
// yet never will be: the caller gets an error and the app looks at the server when the
// link is back, so nothing may come after that.
func (f *fileWriter) jmGiveUpLocked() bool {
	if !f.jmGaveUp.Load() && f.jmCommitted < jmWorthKeeping && jmlink.Down() {
		f.jmEnd()
	}
	return f.jmGaveUp.Load()
}

// jmCommitContext is the context of a commit of f.
func (f *fileWriter) jmCommitContext() meta.Context {
	if f.jmCommitted >= jmWorthKeeping {
		return meta.JMWaitsForLink(meta.Background())
	}
	return meta.Background()
}
