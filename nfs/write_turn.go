package nfs

import (
	"context"
	"os"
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
// a slow link, and the server would then have nothing to do for up to 30 s. One
// WRITE of 1 MB took 12 s at 10 Mbit/s next to a big copy.
var writeTurnPatience = 30 * time.Second

// lookPatience is the same for a look. A request that runs for 22 s is reported as
// one that hangs (internal/nfs/inflight.go).
const lookPatience = 15 * time.Second

const (
	// writeTurnWaiterCap is twice what one macOS client sends. A WRITE that waits
	// costs its bytes in memory and none of the server's slots.
	writeTurnWaiterCap = 256
	// lookWaiterCap: a look that waits keeps its slot (internal/nfs/server.go).
	// When no slot is left for looks, the whole volume stands still, so they are
	// fewer than the smallest kind has (COMMIT, 32).
	lookWaiterCap = nfslib.MutationRPCSemaphoreSize - 8
)

// turnOpenWait is how long a WRITE that has the turn waits for the open. The open
// goes on after a time-out and still owns the name, so giving up early only costs
// time: the client comes again after 4 s, and the next WRITE has to wait for the
// same open. On a busy slow link the first open of a file took over 2 s.
const turnOpenWait = 10 * time.Second

// WriteTurn implements internal/nfs.WriteOrderer.
func (jfs *juiceFS) WriteTurn(ctx context.Context, filename string, waits func()) (done func(), err error) {
	name := cleanNamespaceName(filename)
	if spool := jfs.handler.spool.Load(); spool != nil {
		if _, saved := spool.LookupActive(name); saved {
			return func() {}, nil
		}
	}
	wait := gateWait{patience: writeTurnPatience, gone: ctx.Done(), onQueued: waits}
	if done, err = jfs.handler.writeTurns.acquireAs(name, wait); err == nil {
		if err = jfs.handler.namespace.awaitFree(name, wait); err == nil && ctx.Err() != nil {
			// The client has sent this WRITE again, and maybe a newer one, on
			// another connection.
			err = errFUSETimeout
		}
		if err != nil {
			done()
		}
	}
	jfs.noteWait(err)
	jfs.hasTurn = err == nil
	return done, err
}

// awaitFree waits until no operation holds name. The operation of a request that
// timed out goes on (runNamespaceOperation), and other requests change the file
// too: SETATTR, or a rename of its folder. A failed operation that nothing
// settles is not waited for; the open tells what is wrong.
func (c *namespaceCoordinator) awaitFree(name string, wait gateWait) error {
	timer := time.NewTimer(wait.patience)
	defer timer.Stop()
	for {
		changed, quit := c.changes()
		if !c.held(name) {
			return nil
		}
		if wait.onQueued != nil {
			wait.onQueued()
		}
		select {
		case <-changed:
		case <-timer.C:
			return errFUSETimeout
		case <-wait.gone:
			return errFUSETimeout
		case <-quit:
			return errFUSETimeout
		}
	}
}

func (c *namespaceCoordinator) held(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for op, names := range c.active {
		for _, other := range names {
			if (!op.failed || op.settling) && namespaceConflict(name, false, other, op.shallow) {
				return true
			}
		}
	}
	return false
}

// A LOOK (GETATTR, LOOKUP, ACCESS, READ, COMMIT) that meets a running WRITE.
//
// When the WRITE stays inside the file, its size does not change, and GETATTR and
// LOOKUP answer with the row, as if they had come before the WRITE. On a slow link
// one WRITE takes seconds, and "ls -l" needs several looks.
//
// When it makes the file longer, they wait: an answer with the old size that
// arrives after the reply of the WRITE would cut the file in the Mac's memory.
// READ always waits, for the bytes. The wait goes before the WRITEs that wait, so
// it lasts for one WRITE and not for the save.

// busyName is errFUSETimeout for a name that an operation holds right now. It
// implements internal/nfs.BusyName.
type busyName struct {
	owner *namespaceCoordinator
	name  string
	shown bool // the row still shows the file as it was before the WRITE
}

func (c *namespaceCoordinator) busy(name string, shown bool) error {
	return &busyName{owner: c, name: name, shown: shown}
}

func (b *busyName) Error() string        { return "nfs: another request changes " + b.name }
func (b *busyName) Is(target error) bool { return target == errFUSETimeout }

func (b *busyName) AwaitName(ctx context.Context) (done func(), err error) {
	turns := b.owner.turns
	if turns == nil {
		return nil, b
	}
	wait := gateWait{patience: lookPatience, look: true, gone: ctx.Done()}
	if done, err = turns.acquireAs(b.name, wait); err != nil {
		return nil, err
	}
	if err = b.owner.awaitFree(b.name, wait); err != nil {
		done()
	}
	return done, err
}

// beforeTheWrite answers a look at a name that the coordinator refused.
func (jfs *juiceFS) beforeTheWrite(filename string, refused error) (os.FileInfo, error) {
	if busy, ok := refused.(*busyName); ok && busy.shown {
		if e := jfs.handler.store.LookupByPath(busy.name); e != nil && !e.IsDir {
			return jfs.entryToFileInfo(e), nil
		}
	}
	return nil, refused
}
