package nfs

import (
	"context"
	"errors"
	"time"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

const (
	// readPlacePause is the time between two tries for a place at the helper.
	readPlacePause = 3 * time.Millisecond
	// readPlaceLimit is how long a read tries. After it the client is told to come
	// again.
	readPlaceLimit = 2 * time.Second
)

// readWhenFree makes a call of a read through the helper, and again while the
// helper has no place for one more. Such a call was never sent, so it is no
// answer: without this a program that opened more files at the same moment than
// the helper has places got "input/output error" for the rest.
func readWhenFree[T any](ctx context.Context, do func() (T, error)) (T, error) {
	var end <-chan time.Time
	for {
		v, err := do()
		if !errors.Is(err, enginehost.ErrNoPlace) {
			return v, err
		}
		if end == nil {
			timer := time.NewTimer(readPlaceLimit)
			defer timer.Stop()
			end = timer.C
		}
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-end:
			return v, errFUSETimeout
		case <-time.After(readPlacePause):
		}
	}
}
