package vfs

// JuiceMount (patch 0053): the end of a flush that waits for a slow link. See
// pkg/chunk/jm_upload_moves.go.

import (
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/jmlink"
)

// jmFlushWait is the shortest wait of a flush, as upstream has it. Tests make it
// shorter.
var jmFlushWait = 5 * time.Minute

// jmFlushDeadline is when a flush gives up: wait after its start, or after the
// last bytes that any upload of the store sent. The time in which the app says that the
// server is gone does not count (patch 0051): a flush that still waits then is one of a
// large upload, which goes on where it was, and it has the whole wait again when the link
// is back.
func jmFlushDeadline(store chunk.ChunkStore, deadline time.Time, wait time.Duration) time.Time {
	if jmlink.Down() {
		return time.Now().Add(wait)
	}
	if s, ok := store.(interface{ JMLastSent() time.Time }); ok {
		if at := s.JMLastSent().Add(wait); at.After(deadline) {
			return at
		}
	}
	return deadline
}
