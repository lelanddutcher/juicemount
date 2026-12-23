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
// syscall.ForkLock is no answer to this: an exchange can take seconds, and a
// fork that waits for the lock stops every new socket of the app.

const (
	jfsControlTagged   = 1 << 31 // vfs.JMControlTagged
	jfsControlTagMark  = 0xA6    // vfs.JMControlTagMark
	jfsControlTagHead  = 1 + 8 + 4
	jfsControlAttempts = 5 // to get past an old buffer
	// jfsControlHelloTimeout bounds the answer to a message that needs no
	// server.
	jfsControlHelloTimeout = 10 * time.Second
	// jfsControlFirstWait is the pause after a read that came before the
	// answer; it doubles up to 20 ms. On a near server the answer is some 0.1 ms
	// late, and a first pause of 1 ms was most of the time of an exchange.
	jfsControlFirstWait = 100 * time.Microsecond
)

// jfsControlWire is what is known about the juicefs behind a control file.
type jfsControlWire struct {
	known, tagged bool
	dev           uint64 // of the mount it was learned on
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
		if !errors.As(err, &notSent) || !errors.Is(notSent.err, errControlOldBuffer) || try == jfsControlAttempts || time.Now().After(deadline) {
			return reply, err
		}
		time.Sleep(time.Duration(try) * 2 * time.Millisecond) // the close dropped the old buffer, unless a child shares this one too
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
	if !c.wire.known || c.wire.dev != dev {
		tagged, err := controlHello(f, deadline)
		if err != nil {
			return nil, &errControlNotSent{err}
		}
		if !tagged {
			jmlog.Info("juicefs control: this juicefs does not repeat message ids (patch 0044); each exchange checks for an old answer first",
				"root", c.root, "file", c.controlFile())
		}
		c.wire = jfsControlWire{known: true, tagged: tagged, dev: dev}
		c.noIDs.Store(!tagged)
	} else if !c.wire.tagged {
		if err := controlPreface(f, deadline); err != nil {
			return nil, &errControlNotSent{err}
		}
	}
	if c.wire.tagged {
		reply, err := exchangeTagged(f, msg, maxLen, deadline)
		if errors.Is(err, errControlNotOurs) {
			c.wire.known = false // ask again: another juicefs may serve the mount now
		}
		if err != nil {
			return nil, &errControlUnknown{err}
		}
		return reply, nil
	}
	if _, err := f.Write(msg); err != nil {
		return nil, &errControlUnknown{err}
	}
	reply, err := readControl(f, maxLen, want, deadline)
	if err != nil {
		return nil, &errControlUnknown{err}
	}
	return reply, nil
}

// readControl reads want(reply so far) bytes, at most maxLen, at the
// descriptor's position. Nothing follows the answer, so it asks for all the
// room there is.
func readControl(f controlFile, maxLen int, want func([]byte) int, deadline time.Time) ([]byte, error) {
	reply := make([]byte, 0, maxLen)
	buf := make([]byte, maxLen)
	wait := jfsControlFirstWait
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
func exchangeTagged(f controlFile, msg []byte, maxLen int, deadline time.Time) ([]byte, error) {
	if len(msg) < 8 {
		return nil, syscall.EINVAL
	}
	id := controlID.Add(1)
	if _, err := f.Write(controlTag(msg, id)); err != nil {
		return nil, err
	}
	reply, err := readControl(f, jfsControlTagHead+maxLen, func(r []byte) int {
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
func controlHello(f controlFile, deadline time.Time) (tagged bool, err error) {
	id := controlID.Add(1)
	hello := controlTag(controlHeader(0, 0), id)
	r, err := askFirst(f, hello, jfsControlTagHead, deadline)
	if err != nil {
		return false, err
	}
	if ours, complete := controlTagOf(r, id); ours && complete {
		return true, nil
	}
	if err := bufferStartsWith(f, hello); err != nil {
		return false, err
	}
	if len(r) != 1 || syscall.Errno(r[0]) != syscall.EINVAL {
		return false, fmt.Errorf("odd answer %x", r)
	}
	return false, nil // the answer of every older juicefs to an unknown message
}

// controlPreface shows, on a juicefs without ids, that the descriptor has a
// buffer of its own: it asks for 0 folder numbers, which is refused without a
// look at the server. The bytes behind the count are not read by juicefs.
func controlPreface(f controlFile, deadline time.Time) error {
	msg := controlHeader(jfsMsgReserveInodes, 12)
	msg = binary.BigEndian.AppendUint32(msg, 0)
	msg = binary.BigEndian.AppendUint64(msg, controlID.Add(1))
	if _, err := askFirst(f, msg, 13, deadline); err != nil {
		return err
	}
	return bufferStartsWith(f, msg)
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
	return readControl(f, maxLen, func(r []byte) int {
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
