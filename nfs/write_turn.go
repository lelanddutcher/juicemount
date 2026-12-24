package nfs

import (
	"context"
	"strings"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// WRITEs IN PLACE TAKE TURNS.
//
// macOS sends up to 128 WRITEs of a file at once. One that goes into the server's
// file owns its name from the open until its bytes are on the server. The others
// were refused at once, with "try later", and macOS then waits 4 s, 8 s, 16 s and
// 30 s before it sends all of them again: one more WRITE got through each time. A
// file of 60 MB took more than ten minutes on a Mac, on every link.
// Now they wait in the order in which they came.
//
// A save that waits in the local copy needs no turn: its WRITEs do not wait for
// the server, and continuation_open.go orders their opens.

// writeTurnPatience: a WRITE waits as long as the line moves. When one WRITE has
// had the turn for this long, those behind it are refused and the client sends
// them again. A limit for the whole wait would refuse the end of a long line on
// a slow link, and the server would then have nothing to do for up to 30 s.
var writeTurnPatience = 15 * time.Second

const (
	// writeTurnWaiterCap is twice what one macOS client sends. A WRITE that waits
	// costs its bytes in memory and none of the server's slots.
	writeTurnWaiterCap = 256
	// lookWaiterCap: a look that waits keeps its slot (internal/nfs/server.go).
	// When no slot is left for looks, the whole volume stands still, so they are
	// fewer than the smallest kind has (COMMIT, 32).
	lookWaiterCap = nfslib.MutationRPCSemaphoreSize - 8
)

// WriteTurn implements internal/nfs.WriteOrderer.
func (jfs *juiceFS) WriteTurn(ctx context.Context, filename string, waits func()) (done func(), err error) {
	name := strings.TrimPrefix(filename, "/")
	if spool := jfs.handler.spool.Load(); spool != nil {
		if _, saved := spool.LookupActive(name); saved {
			return func() {}, nil
		}
	}
	done, err = jfs.handler.writeTurns.acquireAs(cleanNamespaceName(name), gateWait{patience: writeTurnPatience, gone: ctx.Done(), onQueued: waits})
	if err == nil && ctx.Err() != nil {
		// The client has sent this WRITE again, and maybe a newer one, on
		// another connection.
		done()
		return nil, errFUSETimeout
	}
	jfs.noteWait(err)
	return done, err
}

// lookTurnWait is how long a look at a file (GETATTR, LOOKUP, ACCESS, READ,
// COMMIT) waits for the WRITE that runs. It goes before the WRITEs that wait: a
// big save must not keep Finder from showing the file.
var lookTurnWait = 4 * time.Second

// busyName is errFUSETimeout for a name that an operation holds right now. It
// implements internal/nfs.BusyName.
type busyName struct {
	turns *continuationGate
	name  string
}

func (c *namespaceCoordinator) busy(name string) error {
	if c.turns == nil {
		return errFUSETimeout
	}
	return &busyName{turns: c.turns, name: name}
}

func (b *busyName) Error() string        { return "nfs: another request changes " + b.name }
func (b *busyName) Is(target error) bool { return target == errFUSETimeout }

func (b *busyName) AwaitName(ctx context.Context) (done func(), err error) {
	return b.turns.acquireAs(b.name, gateWait{deadline: time.Now().Add(lookTurnWait), look: true, gone: ctx.Done()})
}
