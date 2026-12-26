/*
 * JuiceMount: one exchange on a control file never sees another (patch 0044).
 *
 * An exchange is: open a control file (.control or .jmcontrol), write one
 * message, read the answer behind it, close. The answer is kept in the
 * handle. On macOS all descriptors of the file share one FUSE handle, so
 * juicefs picks its own by the caller's process number, and drops it at the
 * FLUSH of the close. macOS sends that FLUSH only for the last close, with
 * the number of the process that closes. A child process that the caller
 * starts holds a copy of the descriptor until its exec. When it closes last,
 * the FLUSH comes later and drops the child's handle, not the caller's. The
 * caller's next exchange was then added behind the old one in the same
 * handle, and read the old answer as its own. One result was a "conflict"
 * copy of a file that nobody else had written.
 *
 * Three rules here:
 *
 *  1. A write at offset 0 starts an exchange. A descriptor starts there, and
 *     no other write of a client is there: further messages, and the later
 *     parts of a long one, follow what was written and read. The handle is
 *     then emptied, and an older message that still runs can no longer write
 *     its answer into it (jmControlSink). A write that does not follow what
 *     the handle holds is refused (EIO), so a part of one message is never
 *     taken for the start of another.
 *
 *  2. A message can carry an id, and its answer repeats it. This is for the
 *     case the handle cannot tell apart: two descriptors of one process, both
 *     used at the same moment on macOS. A client that reads an answer with
 *     another id, or none, knows that it does not know the outcome.
 *
 *  3. Only the last close ends a message that still runs (jmControlEnd).
 *
 * A message with an id: the message number with the bit JMControlTagged, the
 * length, the id (8 bytes, chosen by the client), then the body as without
 * an id. The answer: JMControlTagMark (1 byte), the id (8), the length of the
 * answer (4), the answer. Only the messages of IsAllowedJMControlCmd can
 * carry an id, JMAskAhead (patch 0046, which only a mount takes: no engine
 * socket), and message 0: it does nothing, has an empty answer, and tells
 * the client that this juicefs knows ids. An older juicefs answers it with
 * the one byte EINVAL, as every message it does not know.
 */

package vfs

import (
	"bytes"
	"runtime"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	// JMControlTagged marks a message that carries an id.
	JMControlTagged = 1 << 31
	// JMControlTagMark is the first byte of an answer that carries one.
	JMControlTagMark = 0xA6
	// JMControlTagHead is the length of what precedes the answer itself.
	JMControlTagHead = 1 + 8 + 4
)

// jmControlPerProcess: the kernel does not tell two descriptors of a control
// file apart, so the handle is chosen by process number. Tests set it.
var jmControlPerProcess = runtime.GOOS == "darwin"

// jmControlFH is the handle that a request on a control file means.
func (v *VFS) jmControlFH(ctx Context, ino Ino, fh uint64) uint64 {
	if jmControlPerProcess {
		return v.getControlHandle(ino, ctx.Pid())
	}
	return fh
}

// jmControlSink takes the answers of the messages of one exchange. It lets
// them into the handle only while that exchange is the handle's current one.
type jmControlSink struct{ h *handle }

func (s *jmControlSink) Write(buf []byte) (int, error) {
	s.h.Lock()
	defer s.h.Unlock()
	if s.h.jmSink == s {
		s.h.data = append(s.h.data, buf...)
	}
	return len(buf), nil
}

// jmControlEnd cancels the message that runs for the handle: its client closed
// the last descriptor. That is the FLUSH on macOS and the RELEASE elsewhere:
// Linux also sends a FLUSH when a child closes its copy, and the message of
// the parent goes on then. (An rmr of a process that starts children ended in
// the middle, with "interrupted".)
func (h *handle) jmControlEnd() {
	h.Lock()
	defer h.Unlock()
	if h.bctx != nil {
		h.bctx.Cancel()
	}
}

// jmControlWrite takes one write on a control file, and starts the message
// once it is complete.
func (v *VFS) jmControlWrite(ctx Context, h *handle, buf []byte, off uint64) syscall.Errno {
	h.Lock()
	defer h.Unlock()
	end := h.off + uint64(len(h.data))
	switch {
	case off == 0:
		if h.bctx != nil {
			h.bctx.Cancel() // as the FLUSH that did not come
		}
		h.off, h.data, h.pending, h.bctx = 0, nil, nil, nil
		h.jmSink, h.jmPendingAt = &jmControlSink{h}, 0
	case len(h.pending) > 0:
		if off != h.jmPendingAt+uint64(len(h.pending)) {
			return syscall.EIO
		}
	case h.jmSink == nil || off > end:
		return syscall.EIO
	default:
		h.jmPendingAt = off
	}
	h.pending = append(h.pending, buf...)
	rb := utils.ReadBuffer(h.pending)
	cmd := rb.Get32()
	size := int(rb.Get32())
	if rb.Left() < size {
		logger.Debugf("message not complete: %d %d > %d", cmd, size, rb.Left())
		return 0
	}
	h.data = append(h.data, h.pending...)
	h.pending = nil // the message reads it while it runs
	if rb.Left() != size {
		logger.Warnf("broken message: %d %d < %d", cmd, size, rb.Left())
		h.data = append(h.data, uint8(syscall.EIO&0xff))
		return 0
	}
	h.bctx = meta.NewContext(ctx.Pid(), ctx.Uid(), ctx.Gids())
	if cmd&JMControlTagged != 0 {
		go v.jmTaggedMsg(h.bctx, cmd&^JMControlTagged, rb, h.jmSink)
	} else {
		go v.handleInternalMsg(h.bctx, cmd, rb, h.jmSink)
	}
	return 0
}

// jmTaggedMsg runs a message that carries an id.
func (v *VFS) jmTaggedMsg(ctx meta.Context, cmd uint32, r *utils.Buffer, out *jmControlSink) {
	if r.Left() < 8 {
		_, _ = out.Write([]byte{uint8(syscall.EINVAL)})
		return
	}
	id := r.Get64()
	var answer bytes.Buffer
	switch {
	case cmd == 0:
	case IsAllowedJMControlCmd(cmd), jmIsMountControlCmd(cmd):
		v.handleInternalMsg(ctx, cmd, utils.ReadBuffer(r.Buffer()), &answer)
	default:
		answer.WriteByte(uint8(syscall.EINVAL))
	}
	w := utils.NewBuffer(uint32(JMControlTagHead + answer.Len()))
	w.Put8(JMControlTagMark)
	w.Put64(id)
	w.Put32(uint32(answer.Len()))
	w.Put(answer.Bytes())
	_, _ = out.Write(w.Bytes())
}
