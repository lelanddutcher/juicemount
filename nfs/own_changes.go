package nfs

import (
	"errors"
	"os"
	"path"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// ownChanges knows the server folders in which this Mac changes a name now, or did when
// the link went and got no clear answer. juicefs goes on with such a change when the
// link is back, and that moves the date of the folder. A date that is set on the folder
// in between is the later one, and the server's clock would say the opposite.
type ownChanges struct {
	mu      sync.Mutex
	running map[string]int
	unsure  map[string]time.Time
}

// unsureFor is how long before the app knows that the link is gone a change can have
// failed because of that.
const unsureFor = time.Minute

// begin notes that names change on the server. The caller calls end with the outcome.
func (c *ownChanges) begin(names ...string) (end func(error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running == nil {
		c.running, c.unsure = map[string]int{}, map[string]time.Time{}
	}
	for _, name := range names {
		c.running[path.Dir(name)]++
	}
	return func(err error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, name := range names {
			dir := path.Dir(name)
			if c.running[dir]--; c.running[dir] <= 0 {
				delete(c.running, dir)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				c.unsure[dir] = time.Now()
			}
		}
		for dir, at := range c.unsure {
			if since := pin.OfflineSince(); since.IsZero() && time.Since(at) > unsureFor {
				delete(c.unsure, dir)
			}
		}
	}
}

// in reports that a change in dir can still arrive on the server.
func (c *ownChanges) in(dir string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running[dir] > 0 {
		return true
	}
	at, ok := c.unsure[dir]
	return ok && at.After(pin.OfflineSince().Add(-unsureFor))
}

// ownChange is ownChanges.begin for a change that a program asks for.
func (h *JuiceMountHandler) ownChange(names ...string) (end func(error)) {
	if d := h.drainer.Load(); d != nil {
		return d.ownChanges.begin(names...)
	}
	return func(error) {}
}
