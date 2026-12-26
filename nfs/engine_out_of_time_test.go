package nfs

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// The helper ends a call when the caller's time is over, and its clock can be a moment
// before the caller's. The program hears "try later", not that its file has a fault.
func TestAHelperThatIsFirstToSeeTheTimeIsOver(t *testing.T) {
	body := patternedPayload(9000, 3)
	read := func(c *macClient, fh []byte) uint32 { // more than the file holds: the app asks for the size first
		st, got := c.readBy(fh)
		if st == stOK && !slices.Equal(got, body) {
			c.t.Errorf("read %d other bytes", len(got))
		}
		return st
	}
	write := func(c *macClient, fh []byte) uint32 { return c.writeOnceAt(fh, 9000, oneLine) }
	for op, call := range map[string]func(*macClient, []byte) uint32{"open": read, "getattr": read, "read": read, "openwrite": write, "write": write} {
		t.Run(op, func(t *testing.T) {
			a, c, fh := folderApp(t, body)
			var ended atomic.Bool
			a.helper().at(op, 1, func() error { ended.Store(true); return syscall.ETIMEDOUT })
			c.end = time.Now()                                                     // send nothing again
			if st := call(c, fh); st != stJukebox && st != stOK || !ended.Load() { // the app itself can ask again
				t.Errorf("the first answer: %d; the helper was asked: %v", st, ended.Load())
			}
			c.end = time.Time{}
			if st := call(c, fh); st != stOK {
				t.Errorf("the second answer: %d", st)
			}
		})
	}
}

func TestTheHelpersTimeoutIsTheCallers(t *testing.T) {
	for _, err := range []error{syscall.ETIMEDOUT, &enginehost.StatusError{Status: syscall.ETIMEDOUT}} {
		if out, done := answered(context.Background(), err); !errors.Is(out, context.DeadlineExceeded) || !done {
			t.Errorf("%v: %v, answered %v", err, out, done)
		}
	}
}
