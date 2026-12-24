/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package vfs

import (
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
	// jmReadLocal: a block of the local cache needs no server, and a busy disk gets
	// this long for it.
	jmReadLocal = time.Second
	// jmWorthKeeping: a file that has sent this much waits for the link, as before.
	// JuiceFS keeps the first error of an open file, so to end it means to send the
	// file again, and nobody but the app's uploader writes this much. A program that
	// saves inside a file of the server waits for its fsync, and gets the error.
	jmWorthKeeping = 64 << 20
)

func jmLinkDown(start time.Time) bool {
	return time.Since(start) >= jmReadLocal && jmlink.Down()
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
	if !f.jmGaveUp && f.jmCommitted < jmWorthKeeping && jmlink.Down() {
		f.jmGaveUp = true
	}
	return f.jmGaveUp
}

// jmCommitContext is the context of a commit of f.
func (f *fileWriter) jmCommitContext() meta.Context {
	if f.jmCommitted >= jmWorthKeeping {
		return meta.JMWaitsForLink(meta.Background())
	}
	return meta.Background()
}
