package chunk

// JuiceMount (patch 0053): a slow link is no error.
//
// Upstream gives one object PUT --put-timeout, and one flush of a file five
// minutes. Both count from the start, whatever has been sent since. On a slow
// link that other transfers use too, 16 MiB took longer than five minutes. The
// flush then failed with EIO, and the app began the upload of a file of 2 GB
// again, from its first byte.
//
// Now both count from the last byte that left. A PUT ends when nothing of its
// body went out, and no answer came, for --put-timeout. A flush ends when no
// PUT of this store sent anything for five minutes: its own blocks can wait
// behind those of another file. A link that is gone ends both: a PUT that fails at
// once counts here too, so a flush then ends when its own blocks have used their
// tries, or at once when the app says that the server is gone (patch 0051). What the
// app says comes first: a flush does not look at this file then.

import (
	"bytes"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/utils"
)

// jmMoving is when the last bytes left, in Unix nanoseconds.
type jmMoving struct{ at atomic.Int64 }

func (m *jmMoving) now() { m.at.Store(time.Now().UnixNano()) }

func (m *jmMoving) last() time.Time { return time.Unix(0, m.at.Load()) }

// JMLastSent is when a PUT of this store last sent a part of its body.
func (store *cachedStore) JMLastSent() time.Time { return store.sent.last() }

// jmBody is the body of one PUT. The client takes the next part when the
// connection has room for it, so each part that it takes shows that the ones
// before it move.
type jmBody struct {
	*bytes.Reader
	marks []*jmMoving
}

func (b *jmBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if n > 0 {
		for _, m := range b.marks {
			m.now()
		}
	}
	return n, err
}

// WriteTo hides the one of bytes.Reader, which gives the whole body away in one
// call.
func (b *jmBody) WriteTo(w io.Writer) (int64, error) {
	return io.Copy(w, struct{ io.Reader }{b})
}

// Again is the same body with other bytes: the encrypted ones, which are what
// is sent (pkg/object/encrypt.go).
func (b *jmBody) Again(data []byte) io.ReadSeeker {
	return &jmBody{bytes.NewReader(data), b.marks}
}

// jmPut runs put with a body of data, until it ends or nothing moved for limit.
// As with utils.WithTimeout, a put that is given up goes on by itself.
func (store *cachedStore) jmPut(data []byte, limit time.Duration, put func(in io.Reader) error) error {
	mine, start := &jmMoving{}, time.Now()
	mine.now()
	done := make(chan error, 1)
	go func() { done <- put(&jmBody{bytes.NewReader(data), []*jmMoving{mine, &store.sent}}) }()
	for left := limit; left > 0; left = limit - time.Since(mine.last()) {
		timer := time.NewTimer(left)
		select {
		case err := <-done:
			timer.Stop()
			store.sent.now() // also an answer shows that the link works
			return err
		case <-timer.C:
		}
	}
	return fmt.Errorf("nothing was sent for %s, %s after the start: %w", limit, time.Since(start).Round(time.Second), utils.ErrFuncTimeout)
}
