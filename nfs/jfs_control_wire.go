package nfs

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// How one message and its answer go through a control file.
//
// The answer must be the one to this message. On macOS that is not a matter
// of course: juicefs keeps one buffer per process and control file, and drops
// it at the FLUSH of our close. When this app starts a child process at that
// moment (the mount observer does every 9 s or so), the child holds a copy of
// the descriptor until its exec; its close is then the last one, and the
// FLUSH drops the child's buffer instead of ours. The next exchange read the
// old answer. "Not supported" for a file that juicefs did create made a false
// conflict copy; "done" for a folder that was not made would have lost it.
//
// The bundled juicefs starts each exchange with an empty buffer, and an
// answer repeats the id of its message (patch 0044,
// third_party/juicefs/pkg/vfs/jm_control_exchange.go). An answer with another
// id, or none, says nothing about our message: the outcome is unknown
// (errControlUnknown).
//
// A juicefs from before that patch knows no ids. There, each exchange first
// sends a message that changes nothing but carries a number of its own, and
// looks whether the buffer starts with it. If it does not, the buffer is an
// old one; nothing was sent yet, and the exchange starts again. The real
// message follows on the same descriptor.
//
// A message can be longer than one WRITE of the kernel (64 KiB on macOS), and
// the bundled juicefs refuses a part that does not follow the one before. So
// before the first such message a mount gets one of the greatest length that
// does nothing. If that is not answered, the kernel hands the parts on in
// another way than expected: long messages are then not sent at all, and small
// saves go in short messages or by the stage path.
//
// syscall.ForkLock is no answer to this: an exchange can take seconds, and a
// fork that waits for the lock stops every new socket of the app.

const (
	jfsControlTagged   = 1 << 31 // vfs.JMControlTagged
	jfsControlTagMark  = 0xA6    // vfs.JMControlTagMark
	jfsControlTagHead  = 1 + 8 + 4
	jfsControlStart    = 4 + 4 + 4 + 8 // of a message: enough to have its number in it
	jfsControlAttempts = 5             // to get past an old buffer
	// jfsControlHelloTimeout bounds the answer to a message that needs no
	// server.
	jfsControlHelloTimeout = 10 * time.Second
	// jfsControlFirstWait is the pause after a read that came before the
	// answer; it doubles up to 20 ms. On a near server the answer is some 0.1 ms
	// late, and a first pause of 1 ms was most of the time of an exchange.
	jfsControlFirstWait = 100 * time.Microsecond
	// jfsControlLookAgain: after this long without an answer, look whether the
	// buffer still is the one of this exchange.
	jfsControlLookAgain = time.Second
	// A message of at most jfsControlPart bytes is one WRITE everywhere.
	jfsControlPart = 60 << 10
	// jfsControlLongest is the length of the trial: a full batch of new files.
	jfsControlLongest = directBatchBytes + directBatchFiles*(jfsNewFileHead+255) + 64
	// jfsControlLongAgain is when a mount that failed the trial gets another one.
	jfsControlLongAgain = 10 * time.Minute
)

// jfsControlWire is what is known about the juicefs behind a control file.
type jfsControlWire struct {
	known, tagged bool
	dev           uint64 // of the mount it was learned on
	long          bool   // a message of many parts arrives whole
}

// errControlNotSent: no byte of the message reached juicefs. The cause is not
// unwrapped: an errno in it is the kernel's, not an answer of juicefs.
type errControlNotSent struct{ err error }

func (e *errControlNotSent) Error() string { return "juicefs control: not sent: " + e.err.Error() }

// errControlUnknown: the message was sent, and no answer to it was read. It
// may have been carried out, wholly or in part, or may still be. The cause is
// not unwrapped, as above.
type errControlUnknown struct{ err error }

func (e *errControlUnknown) Error() string {
	return "juicefs control: outcome unknown: " + e.err.Error()
}

// controlUnanswered reports an error that is not juicefs's answer: the
// message was not sent, or its outcome is unknown.
func controlUnanswered(err error) bool {
	var notSent *errControlNotSent
	var unknown *errControlUnknown
	return errors.As(err, &notSent) || errors.As(err, &unknown)
}

// controlFileMissing reports that the mount has no control file: no juicefs
// serves it (now), or it has no control lane.
func controlFileMissing(err error) bool {
	var notSent *errControlNotSent
	return errors.As(err, &notSent) && errors.Is(notSent.err, fs.ErrNotExist)
}

var (
	errControlOldBuffer = errors.New("the control file still holds an earlier exchange")
	errControlNotOurs   = errors.New("the answer belongs to another message")
	errControlLost      = errors.New("juicefs dropped the buffer of this exchange")
	errControlLong      = errors.New("the kernel does not hand on a long message in order")
)

var controlID atomic.Uint64

func init() {
	var b [8]byte
	_, _ = rand.Read(b[:])
	controlID.Store(binary.BigEndian.Uint64(b[:])) // never the ids of an earlier process with our number
}

// controlExchangeHook runs before the descriptor of an exchange is closed.
// Tests start a child there that shares it.
var controlExchangeHook func(controlFile)

// exchangeLocked sends msg and returns its answer. want is only needed for a
// juicefs without ids: its answer does not say how long it is.
func (c *jfsControl) exchangeLocked(msg []byte, maxLen int, want func([]byte) int, timeout time.Duration) ([]byte, error) {
	// juicefs keys the macOS control handle by the caller's pid, and FUSE
	// requests carry the thread's identity on Linux. Keep the whole exchange
	// on one thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	deadline := time.Now().Add(timeout)
	for try := 1; ; try++ {
		reply, err := c.exchangeOnce(msg, maxLen, want, deadline)
		var notSent *errControlNotSent
		if errors.As(err, &notSent) && errors.Is(notSent.err, errControlLong) && !c.onlyShort() && try < jfsControlAttempts {
			c.tryLong(deadline)
			continue
		}
		if !errors.As(err, &notSent) || !errors.Is(notSent.err, errControlOldBuffer) || try == jfsControlAttempts || time.Now().After(deadline) {
			return reply, err
		}
		time.Sleep(time.Duration(try) * 2 * time.Millisecond) // the close dropped the old buffer, unless a child shares this one too
	}
}

// tryLong finds out whether a message of many parts arrives whole, with one
// that does nothing. It starts at the beginning of a descriptor of its own, as
// every message that follows.
func (c *jfsControl) tryLong(deadline time.Time) {
	if d := time.Now().Add(jfsControlHelloTimeout); d.Before(deadline) {
		deadline = d
	}
	f, dev, err := c.openControl()
	if err != nil {
		return // the message itself meets this next
	}
	if dev != c.wire.dev {
		_ = f.Close()
		c.wire.known = false // another mount: ask from the start
		return
	}
	_, err = exchangeTagged(f, nil, append(controlHeader(0, jfsControlLongest), make([]byte, jfsControlLongest)...), 0, deadline)
	_ = f.Close()
	if c.wire.long = err == nil; err != nil {
		c.shortUntil.Store(time.Now().Add(jfsControlLongAgain).UnixNano())
		jmlog.Warn("juicefs control: a long message did not arrive whole; small saves over one part use the stage path",
			"root", c.root, "error", err.Error())
	}
}

// controlFile is an open control file.
type controlFile interface {
	io.ReadWriteCloser
	io.ReaderAt
}

// openControl opens the control file and returns the mount's device.
func (c *jfsControl) openControl() (controlFile, uint64, error) {
	if c.testOpen != nil {
		return c.testOpen()
	}
	f, err := os.OpenFile(filepath.Join(c.root, c.controlFile()), os.O_RDWR, 0)
	if err != nil {
		return nil, 0, err
	}
	// Never send a message to a plain folder that stands in for a missing
	// mount (the V2.3 G0 identity rule): it is not juicefs. The device check
	// answers from fstat; fstatfs would cost juicefs a metadata round trip.
	var st syscall.Stat_t
	err = syscall.Fstat(int(f.Fd()), &st)
	dev := uint64(st.Dev) //nolint:unconvert // int32 on Darwin
	if err == nil {
		err = pin.FUSEIdentityCheckDev(dev)
	}
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, dev, nil
}

func (c *jfsControl) exchangeOnce(msg []byte, maxLen int, want func([]byte) int, deadline time.Time) ([]byte, error) {
	f, dev, err := c.openControl()
	if err != nil {
		return nil, &errControlNotSent{err}
	}
	defer func() {
		if controlExchangeHook != nil {
			controlExchangeHook(f)
		}
		_ = f.Close()
	}()
	var first []byte // the first message of this descriptor
	if !c.wire.known || c.wire.dev != dev {
		var tagged bool
		tagged, first, err = controlHello(f, deadline)
		if err != nil {
			return nil, &errControlNotSent{err}
		}
		if !tagged {
			jmlog.Info("juicefs control: this juicefs does not repeat message ids (patch 0044); each exchange checks for an old answer first",
				"root", c.root, "file", c.controlFile())
		}
		c.wire = jfsControlWire{known: true, tagged: tagged, dev: dev}
		c.noIDs.Store(!tagged)
		c.shortUntil.Store(0)
	} else if !c.wire.tagged {
		if first, err = controlPreface(f, deadline); err != nil {
			return nil, &errControlNotSent{err}
		}
	}
	if c.wire.tagged && !c.wire.long && len(msg) > jfsControlPart {
		return nil, &errControlNotSent{errControlLong}
	}
	if c.wire.tagged {
		reply, err := exchangeTagged(f, first, msg, maxLen, deadline)
		if errors.Is(err, errControlNotOurs) {
			c.wire.known = false // ask again: another juicefs may serve the mount now
		}
		if err != nil {
			if len(msg) > jfsControlPart {
				c.wire.long = false // try the next one again
			}
			return nil, &errControlUnknown{err}
		}
		return reply, nil
	}
	if _, err := f.Write(msg); err != nil {
		return nil, &errControlUnknown{err}
	}
	reply, err := readControl(f, first, maxLen, want, deadline)
	if err != nil {
		return nil, &errControlUnknown{err}
	}
	return reply, nil
}

// readControl reads want(reply so far) bytes, at most maxLen, at the
// descriptor's position. Nothing follows the answer, so it asks for all the
// room there is. first is the first message of the descriptor: a buffer that
// no longer starts with it is another one, and the answer will never be in it.
func readControl(f controlFile, first []byte, maxLen int, want func([]byte) int, deadline time.Time) ([]byte, error) {
	reply := make([]byte, 0, maxLen)
	buf := make([]byte, maxLen)
	wait := jfsControlFirstWait
	look := time.Now().Add(jfsControlLookAgain)
	first = first[:min(len(first), jfsControlStart)]
	for len(reply) < want(reply) {
		n, err := f.Read(buf[:maxLen-len(reply)])
		reply = append(reply, buf[:n]...)
		if n > 0 {
			continue
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		if time.Now().After(deadline) {
			return nil, errors.New("no answer in time")
		}
		if len(first) > 0 && time.Now().After(look) {
			look = time.Now().Add(jfsControlLookAgain)
			if err := bufferStartsWith(f, first); errors.Is(err, errControlOldBuffer) {
				return nil, errControlLost
			} else if err != nil {
				first = nil // juicefs no longer has the start of a very long message
			}
		}
		// The answer is written when the transaction ends; poll briefly.
		time.Sleep(wait)
		if wait < 20*time.Millisecond {
			wait *= 2
		}
	}
	return reply[:want(reply)], nil
}

// controlTag is msg with id.
func controlTag(msg []byte, id uint64) []byte {
	out := make([]byte, 0, len(msg)+8)
	out = binary.BigEndian.AppendUint32(out, binary.BigEndian.Uint32(msg)|jfsControlTagged)
	out = binary.BigEndian.AppendUint32(out, uint32(len(msg)-8+8))
	out = binary.BigEndian.AppendUint64(out, id)
	return append(out, msg[8:]...)
}

// exchangeTagged sends msg with a new id and reads the answer that has it.
// first is the message before it on the descriptor, if there is one.
func exchangeTagged(f controlFile, first, msg []byte, maxLen int, deadline time.Time) ([]byte, error) {
	if len(msg) < 8 {
		return nil, syscall.EINVAL
	}
	id := controlID.Add(1)
	tagged := controlTag(msg, id)
	if _, err := f.Write(tagged); err != nil {
		return nil, err
	}
	if len(first) == 0 {
		first = tagged
	}
	reply, err := readControl(f, first, jfsControlTagHead+maxLen, func(r []byte) int {
		if ours, complete := controlTagOf(r, id); !ours {
			return len(r)
		} else if !complete {
			return jfsControlTagHead
		}
		return jfsControlTagHead + min(int(binary.BigEndian.Uint32(r[9:])), maxLen)
	}, deadline)
	if err != nil {
		return nil, err
	}
	if ours, _ := controlTagOf(reply, id); !ours {
		return nil, fmt.Errorf("%w (it starts with %x)", errControlNotOurs, reply[:min(len(reply), jfsControlTagHead)])
	}
	return reply[jfsControlTagHead:], nil
}

// controlTagOf reports whether r can be the start of the answer to message
// id, and whether the whole head is there.
func controlTagOf(r []byte, id uint64) (ours, complete bool) {
	head := binary.BigEndian.AppendUint64([]byte{jfsControlTagMark}, id)
	n := min(len(r), len(head))
	return bytes.Equal(r[:n], head[:n]), len(r) >= jfsControlTagHead
}

// controlHello asks, as the first message of a descriptor, whether this
// juicefs knows ids. An error: not known, because the buffer is an old one.
func controlHello(f controlFile, deadline time.Time) (tagged bool, hello []byte, err error) {
	id := controlID.Add(1)
	hello = controlTag(controlHeader(0, 0), id)
	r, err := askFirst(f, hello, jfsControlTagHead, deadline)
	if err != nil {
		return false, nil, err
	}
	if ours, complete := controlTagOf(r, id); ours && complete {
		return true, hello, nil
	}
	if err := bufferStartsWith(f, hello); err != nil {
		return false, nil, err
	}
	if len(r) != 1 || syscall.Errno(r[0]) != syscall.EINVAL {
		return false, nil, fmt.Errorf("odd answer %x", r)
	}
	return false, hello, nil // the answer of every older juicefs to an unknown message
}

// controlPreface shows, on a juicefs without ids, that the descriptor has a
// buffer of its own: it asks for 0 folder numbers, which is refused without a
// look at the server. The bytes behind the count are not read by juicefs.
func controlPreface(f controlFile, deadline time.Time) ([]byte, error) {
	msg := controlHeader(jfsMsgReserveInodes, 12)
	msg = binary.BigEndian.AppendUint32(msg, 0)
	msg = binary.BigEndian.AppendUint64(msg, controlID.Add(1))
	if _, err := askFirst(f, msg, 13, deadline); err != nil {
		return nil, err
	}
	return msg, bufferStartsWith(f, msg)
}

// askFirst writes msg and returns what one read finds behind it. juicefs adds
// an answer in one piece, so that is the whole answer.
func askFirst(f controlFile, msg []byte, maxLen int, deadline time.Time) ([]byte, error) {
	if d := time.Now().Add(jfsControlHelloTimeout); d.Before(deadline) {
		deadline = d
	}
	if _, err := f.Write(msg); err != nil {
		return nil, err
	}
	return readControl(f, msg, maxLen, func(r []byte) int {
		if len(r) == 0 {
			return maxLen
		}
		return len(r)
	}, deadline)
}

// bufferStartsWith: juicefs keeps a message before its answer, so a buffer
// that began with this exchange starts with its first message.
func bufferStartsWith(f controlFile, msg []byte) error {
	got := make([]byte, len(msg))
	n, err := f.ReadAt(got, 0)
	if err != nil && err != io.EOF {
		return err
	}
	if !bytes.Equal(got[:n], msg) {
		return errControlOldBuffer
	}
	return nil
}
