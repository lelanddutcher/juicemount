package nfs

import (
	"context"
	"os"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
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
// A save that is open in the local copy needs no turn: its WRITEs do not wait for
// the server, and continuation_open.go orders their opens. A closed one does: the
// first WRITE stops its upload (take_back.go), and can wait for the step in which
// the upload gives the file its name.

// writeTurnPatience: a WRITE waits as long as the line moves. When one WRITE has
// had the turn for this long, those behind it are refused and the client sends
// them again. A limit for the whole wait would refuse the end of a long line on
// a slow link, and the server would then have nothing to do for up to 30 s. One
// WRITE of 1 MB took 12 s at 10 Mbit/s next to a big copy.
var writeTurnPatience = 30 * time.Second

// lookPatience is the same for a look. A request that runs for 22 s is reported as
// one that hangs (internal/nfs/inflight.go).
var lookPatience = 15 * time.Second

const (
	// writeTurnWaiterCap is twice what one macOS client sends. A WRITE that waits
	// costs its bytes in memory and none of the server's slots.
	writeTurnWaiterCap = 256
	// lookWaiterCap: a look that waits keeps its slot (internal/nfs/server.go).
	// When no slot is left for looks, the whole volume stands still, so all that
	// wait on the volume are fewer than the smallest kind has (COMMIT, 32).
	lookWaiterCap = nfslib.MutationRPCSemaphoreSize - 8
)

// turnOpenWait is how long a WRITE that has the turn waits for the open. The open
// goes on after a time-out and still owns the name, so giving up early only costs
// time: the client comes again after 4 s, and the next WRITE has to wait for the
// same open. On a busy slow link the first open of a file took over 2 s.
const turnOpenWait = 10 * time.Second

// WriteTurn implements internal/nfs.WriteOrderer.
func (jfs *juiceFS) WriteTurn(ctx context.Context, filename string, waits func()) (done func(), err error) {
	done, _, err = jfs.writeTurn(ctx, filename, nil, waits)
	return done, err
}

// writeTurn waits for the turn of a WRITE. part is what it writes, when the WRITE
// before it may take it along (write_gather.go); taken: that one did.
func (jfs *juiceFS) writeTurn(ctx context.Context, filename string, part *gatherPart, waits func()) (done func(), taken bool, err error) {
	name := cleanNamespaceName(filename)
	open, gone := func() bool { return false }, func() {}
	if spool := jfs.handler.spool.Load(); spool != nil {
		open = func() bool {
			save, saved := spool.LookupActive(name)
			return saved && !save.IsClosed() && !save.orderedWrites
		}
		if open() {
			return func() {}, false, nil
		}
		gone = spool.coming.add(name)
	}
	wait := gateWait{patience: writeTurnPatience, gone: ctx.Done(), onQueued: waits, part: part}
	turn, err := jfs.handler.writeTurns.acquireAs(name, wait)
	if err == nil && turn.taken {
		gone()
		return nil, true, nil // the server has the bytes
	}
	wait.part = nil
	if err == nil {
		if err = jfs.handler.namespace.awaitFree(name, wait, turn.moved); err == nil && ctx.Err() != nil {
			// The client has sent this WRITE again, and maybe a newer one, on
			// another connection.
			err = errFUSETimeout
		}
		if err != nil {
			turn.giveUp()
		}
	}
	jfs.noteWait(err)
	jfs.hasTurn = err == nil
	if err != nil {
		gone()
		return nil, false, err
	}
	if open() {
		gone()
		turn.done() // the WRITE before this one opened the save again (take_back.go)
		return func() {}, false, nil
	}
	if part == nil {
		return func() { gone(); turn.done() }, false, nil
	}
	lead := &writeLead{h: jfs.handler, name: name}
	jfs.lead = lead
	return func() { lead.end(); gone(); turn.done() }, false, nil
}

// awaitFree waits until no operation holds name, from since on for as long as the
// patience of wait. The operation of a request that timed out goes on
// (runNamespaceOperation), and other requests change the file too: SETATTR, or a
// rename of its folder.
//
// A WRITE also waits while the names of a failed operation are settled, up to
// settleGrace. When one WRITE of a save fails because the server is away for a
// moment, an error for those behind it would make the Mac throw their bytes away.
// After that the open tells what is wrong, and so it does without a link: the write is
// refused then in any case. A look does not wait for that: the
// answer is "try later" or an I/O error, at once (readErrorLocked).
func (c *namespaceCoordinator) awaitFree(name string, wait gateWait, since time.Time) error {
	for {
		changed, quit := c.changes()
		held, settled := c.held(name, wait.look)
		if !held {
			return nil
		}
		left := wait.patience - time.Since(since)
		if left <= 0 {
			return errFUSETimeout
		}
		if wait.onQueued != nil {
			wait.onQueued()
		}
		timer := time.NewTimer(min(left, settled))
		select {
		case <-changed:
		case <-timer.C:
		case <-wait.gone:
			left = 0
		case <-quit:
			left = 0
		}
		timer.Stop()
		if left == 0 {
			return errFUSETimeout
		}
	}
}

// held reports whether an operation holds name, and when to look again if nothing
// changes.
func (c *namespaceCoordinator) held(name string, look bool) (held bool, again time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	again = settleGrace
	for op, names := range c.active {
		// The settle loop works on the names, or the drainer will (settles).
		if op.failed && (look || !op.settling && !op.settles || op.settles && pin.IsOffline() || op.graceLeftLocked() <= 0) {
			continue
		}
		for _, other := range names {
			if namespaceConflict(name, false, other, op.shallow) {
				held = true
				if op.failed {
					again = min(again, op.graceLeftLocked())
				}
			}
		}
	}
	return held, again
}

// A LOOK (GETATTR, LOOKUP, READ, COMMIT) that meets a running WRITE. ACCESS always
// answers at once, without the attributes when it cannot have them.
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

func (b *busyName) Error() string { return "nfs: another request changes " + b.name }
func (b *busyName) Is(target error) bool {
	return target == errFUSETimeout || target == nfslib.ErrNameBusy
}

func (b *busyName) AwaitName(ctx context.Context) (done func(), err error) {
	turns := b.owner.turns
	if turns == nil || !turns.lookEnters() {
		return nil, b
	}
	defer turns.lookLeaves()
	wait := gateWait{patience: lookPatience, look: true, gone: ctx.Done()}
	turn, err := turns.acquireAs(b.name, wait)
	if err != nil {
		return nil, err
	}
	if err = b.owner.awaitFree(b.name, wait, turn.moved); err != nil {
		turn.giveUp()
		return nil, err
	}
	return turn.done, nil
}

// beforeTheWrite answers a look at a name that the coordinator refused.
func (jfs *juiceFS) beforeTheWrite(filename string, refused error) (os.FileInfo, error) {
	if busy, ok := refused.(*busyName); ok && busy.shown {
		if e := jfs.handler.store.LookupByPath(busy.name); e != nil && !e.IsDir {
			if size := jfs.handler.markedSize(busy.name, e); size > e.Size {
				clone := *e
				clone.Size = size
				clone.ResetGetAttrCache()
				e = &clone
			}
			return jfs.entryToFileInfo(e), nil
		}
	}
	return nil, refused
}
