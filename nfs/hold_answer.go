package nfs

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// WHEN THE LINK DIES DURING A SAVE.
//
// A rename or delete is on its way to the server, and no answer comes. After 0.8 s
// the client is told to try later, and it does so 4 s later or more, then again after
// twice that. Meanwhile the app finds out that the server is gone, the call ends
// (health/server_gone.go), and the save could go on without the server
// (offline_names.go). The program would wait for nothing but the client's next try.
// So the answer is held back while the server's state is in doubt, and the request then
// runs again (internal/nfs/hold_answer.go). It waits here for the first call to end,
// which still holds the names.
//
// An ended call can have taken effect. When the link is back by the time it ends, the
// server is asked which file has the name (askAgain). Else the names are settled when
// the link is back (waiting_moves.go).

// holdFor is far below the 40 s after which the client takes the app for dead.
var holdFor = 12 * time.Second

const (
	holdLook = 50 * time.Millisecond
	// maxHeld and the limit of internal/nfs leave a quarter of the slots for changes.
	maxHeld = nfslib.MutationRPCSemaphoreSize * 3 / 8
)

var heldAnswers atomic.Int32

type heldAnswer struct {
	began time.Time
	quit  <-chan struct{}
	holds bool
}

func (h *JuiceMountHandler) holdAnswer() *heldAnswer {
	_, quit := h.namespace.changes()
	return &heldAnswer{began: time.Now(), quit: quit}
}

// wait waits a moment and reports true, or false when the client gets its answer now.
// It never waits while the server answers.
func (a *heldAnswer) wait() bool { return liveness.InDoubt() && a.pause() }

// pause is wait for something else than the server's state.
func (a *heldAnswer) pause() bool {
	if time.Since(a.began) > holdFor {
		return false
	}
	if !a.holds {
		if heldAnswers.Add(1) > maxHeld {
			heldAnswers.Add(-1)
			return false
		}
		a.holds = true
	}
	select {
	case <-a.quit:
		return false
	case <-time.After(holdLook):
		return true
	}
}

func (a *heldAnswer) end() {
	if a.holds {
		heldAnswers.Add(-1)
	}
}

// lostAnswer reports that err is that of a call that ended because the link died, or
// was away for a moment. It is not the answer to the program: the same request again
// goes the way without the server, or the server answers it.
func (a *heldAnswer) lostAnswer(err error) bool {
	if !noAnswer(err) {
		return false
	}
	if pin.IsOffline() {
		return pin.OfflineSince().After(a.began)
	}
	return liveness.InDoubt() || pin.WasOffline(a.began)
}

// noAnswer reports an error that says nothing about what the server did. juicefs gives
// one when it cannot connect for 5 s, and that can be before the app knows more. The
// helper of the engine without a mount is busy when too many calls wait already.
func noAnswer(err error) bool {
	return errors.Is(err, syscall.EIO) || errors.Is(err, syscall.ENOTCONN) || errors.Is(err, enginehost.ErrNoPlace)
}

// errNotSaid stands for a call that ended while the server did not say what became of
// it. The client may try later: the names are settled by then.
var errNotSaid = fmt.Errorf("%w, and the server does not say what it did", errCallEnded)

// became is what the server shows after a call that ended without an answer.
type became int

const (
	notSaid  became = iota // no answer, or nobody knows which file was meant
	asBefore               // the file still has the name
	decided                // the call did it, or the name has another file by now
)

// askAgain makes a call to the volume. When it ends without an answer because the
// server was away, and the link is back now, the call can have taken effect, and a
// teammate can have a new file at the name. So look asks the server first, by the
// file's number (renameBecame, deleteBecame). Only when nothing has changed the call is
// made again.
// gone: it ended, and there is no link, or no answer to that question. Then the change
// waits for the server (waiting_moves.go).
func askAgain(call func() error, look func() (became, error)) (gone bool, err error) {
	return askAgainOn(nil, call, look)
}

func askAgainOn(op *namespaceOperation, call func() error, look func() (became, error)) (gone bool, err error) {
	for try := 0; ; try++ {
		began := time.Now()
		if err = call(); err == nil {
			return false, nil
		}
		if !noAnswer(err) {
			return pin.IsOffline(), err
		}
		// Nobody but the app says whether the server is there.
		doubted, waits := false, time.Now()
		for !pin.IsOffline() && liveness.InDoubt() && time.Since(waits) < holdFor {
			if !doubted {
				op.beginDoubtWait()
				doubted = true
			}
			time.Sleep(holdLook)
		}
		if doubted || pin.IsOffline() {
			op.endDoubtWait()
		}
		if gone = pin.IsOffline(); gone || !doubted && !pin.WasOffline(began) {
			return gone, err
		}
		is, answer := look()
		if is == decided {
			return false, answer
		}
		if is == notSaid || try == maxAgain {
			return true, errNotSaid
		}
	}
}

// maxAgain is how often a call is made again.
const maxAgain = 3

// numberAt asks the server which file has name now. 0: none.
func (h *JuiceMountHandler) numberAt(name string) (uint64, error) {
	fi, err := h.volumeLstat(name)
	if err != nil {
		return 0, err
	}
	var file uint64
	if fi != nil {
		file = statInode(fi)
	}
	d := h.drainer.Load()
	if d == nil || d.nsRoute().active() || h.redisClient.Load() == nil {
		return file, nil
	}
	// The kernel can still have what it knew before the link died (fresh_look.go).
	now, err := d.fileInRedis(d.backendPath(name), file)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	return now.Inode, err
}

// numberOf is the number of the server's file that name stands for here, or 0.
func (h *JuiceMountHandler) numberOf(name string, row *metadata.Entry, save localSave) uint64 {
	if spool := h.spool.Load(); spool != nil {
		if m, known := h.fileOnServer(spool, name, row, save); known {
			return m.File.Ino
		}
	}
	if row == nil || save.waits {
		return 0
	}
	if file := h.fileOf(row.Inode); !syntheticInode(file) {
		return file
	}
	return 0
}

// renameBecame says what the rename of file did. Between its look at oldpath and the
// second rename a teammate can still take the name: about one trip to the server.
func (h *JuiceMountHandler) renameBecame(oldpath, newpath string, file uint64) (became, error) {
	if file == 0 {
		return notSaid, nil
	}
	old, err := h.numberAt(oldpath)
	if err != nil {
		return notSaid, nil //nolint:nilerr // that is what notSaid says
	}
	if old == file {
		return asBefore, nil
	}
	now, err := h.numberAt(newpath)
	switch {
	case err != nil:
		return notSaid, nil
	case now == file:
		return decided, nil
	}
	return decided, &os.PathError{Op: "rename", Path: oldpath, Err: syscall.ENOENT} // a teammate moved or deleted it
}

// deleteBecame says what the delete of file did. taken: a teammate has a new file at
// the name. A file that is still there is not deleted by its name again: the uploader
// does that by its number (deleteAlone). A folder or a link is, and between the look and
// that call is about one trip.
func (h *JuiceMountHandler) deleteBecame(name string, row *metadata.Entry, file uint64) (is became, taken bool) {
	now, err := h.numberAt(name)
	switch {
	case err != nil:
		return notSaid, false
	case now == 0:
		return decided, false
	case file != 0 && now != file:
		jmlog.Info("a teammate has a new file at a name that was deleted here; it stays", "path", name)
		return decided, true
	case row != nil && !row.Mode.IsRegular() || h.spool.Load() == nil:
		return asBefore, false
	}
	return notSaid, false
}

// linkBecame says what the creation of a symbolic link did.
func (h *JuiceMountHandler) linkBecame(target, link string) (became, error) {
	now, err := h.numberAt(link)
	switch {
	case err != nil:
		return notSaid, nil //nolint:nilerr // that is what notSaid says
	case now == 0:
		return asBefore, nil
	}
	if there, err := h.readlinkRel(link); err != nil || there != target {
		return decided, os.ErrExist // a teammate's
	}
	return decided, nil
}
