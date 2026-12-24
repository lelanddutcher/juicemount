package vfs

// JuiceMount (patch 0051): the end of a flush that waits for a slow link. See
// pkg/chunk/jm_upload_moves.go.

import (
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
)

// jmFlushWait is the shortest wait of a flush, as upstream has it. Tests make it
// shorter.
var jmFlushWait = 5 * time.Minute

// jmFlushDeadline is when a flush gives up: wait after its start, or after the
// last bytes that any upload of the store sent.
func jmFlushDeadline(store chunk.ChunkStore, deadline time.Time, wait time.Duration) time.Time {
	if s, ok := store.(interface{ JMLastSent() time.Time }); ok {
		if at := s.JMLastSent().Add(wait); at.After(deadline) {
			return at
		}
	}
	return deadline
}
