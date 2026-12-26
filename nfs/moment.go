package nfs

import (
	"sync/atomic"
	"time"
)

// moment is when something last happened. It keeps the time.Time and not its number
// of nanoseconds: only that has the steady clock, which a sleep of the Mac or a new
// setting of the clock does not move. Silence is measured with it.
type moment struct{ at atomic.Pointer[time.Time] }

func (m *moment) Store(at time.Time) { m.at.Store(&at) }

// Load returns the zero time if nothing was stored.
func (m *moment) Load() time.Time {
	if at := m.at.Load(); at != nil {
		return *at
	}
	return time.Time{}
}
