package nfs

import (
	"strings"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// WRITEs IN PLACE TAKE TURNS.
//
// macOS sends up to 16 WRITEs of a file at once. One that goes into the server's
// file owns its name from the open until its bytes are on the server. The others
// were refused at once, with "try later", and macOS then waits 4 s, 8 s, 16 s and
// 30 s before it sends all of them again: one more WRITE got through each time. A
// file of 60 MB took more than ten minutes on a Mac, on every link.
// Now they wait in the order in which they came.
//
// A save that waits in the local copy needs no turn: its WRITEs do not wait for
// the server, and continuation_open.go orders their opens.

// writeTurnWait is how long a WRITE waits. It is longer than 16 WRITEs of 1 MB
// need on a usual slow link, and short enough that a WRITE that gets its turn at
// the end is not taken for one that hangs (internal/nfs/inflight.go). A WRITE that
// waited in vain is sent again by the client.
var writeTurnWait = 15 * time.Second

// A request that waits holds one of the slots of its kind (internal/nfs/server.go).
// WRITEs in place may hold half of the slots for WRITEs, so that a copy of other
// files goes on. Looks may hold fewer than the smallest kind has (COMMIT, 32):
// when no slot is left for looks, the whole volume stands still. A request that
// finds the line full is refused, as all were before.
const (
	writeTurnWaiterCap = (nfslib.DefaultRPCSemaphoreSize - nfslib.WriteRPCReserve) / 2
	lookWaiterCap      = nfslib.MutationRPCSemaphoreSize - 8
)

// WriteTurn implements internal/nfs.WriteOrderer.
func (jfs *juiceFS) WriteTurn(filename string) (done func(), err error) {
	name := strings.TrimPrefix(filename, "/")
	if spool := jfs.handler.spool.Load(); spool != nil {
		if _, saved := spool.LookupActive(name); saved {
			return func() {}, nil
		}
	}
	done, err = jfs.handler.writeTurns.acquire(cleanNamespaceName(name), time.Now().Add(writeTurnWait), nil)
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

func (b *busyName) AwaitName() (done func(), err error) {
	return b.turns.acquireAt(b.name, time.Now().Add(lookTurnWait), nil, true)
}
