package nfs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE LOOK AND THE RENAME ARE ONE STEP.
//
// A save takes its name with a rename that replaces the file there. Before it,
// the app looks whether that is still the file that the save was made from
// (fresh_look.go). Two people who save in the same moment both see the old file,
// and the second rename then removed the first one's version for good: nobody had
// looked at it.
//
// rename(2) cannot say which file it expects. So the app tells juicefs directly
// before, for the file that it renames, and juicefs compares inside the
// transaction that does the rename (third_party/juicefs patch 0048). When the
// name holds another file by then, or the same one in another state, the rename
// fails with EBUSY and has changed nothing. The app looks again and decides
// again.
//
//	the message gets no answer       nothing is renamed; the save is tried again
//	juicefs restarts in between      it replaces nothing for an upload whose
//	                                 message it did not get
//	juicefs without the patch        the look and the rename are two steps, as before

// jfsMsgRenameExpect is meta.JMRenameExpect (patch 0048). It must go to the
// juicefs process that does the rename.
const jfsMsgRenameExpect = 1109

const (
	renameExpectSet    = 1
	renameExpectForget = 2
)

// renameExpectTimeout bounds one message. juicefs answers it without the server.
const renameExpectTimeout = 10 * time.Second

// errNameTaken: the name holds another file than the look found.
const errNameTaken = syscall.EBUSY

// nameTaken reports that answer. A helper without a free place says EBUSY too, and has
// not looked at anything (enginehost.ErrNoPlace).
func nameTaken(err error) bool {
	return errors.Is(err, errNameTaken) && !errors.Is(err, enginehost.ErrNoPlace)
}

// errExpectNotSaid: juicefs did not confirm the message, so nothing was renamed.
var errExpectNotSaid = errors.New("juicefs did not confirm what the rename may replace")

var renameExpectMissing atomic.Bool // the log line is written

// Tests: tellRename stands for the message, and betweenLookAndRename runs when the
// message is confirmed and the rename did not start.
var (
	tellRename           = (*JuiceMountHandler).tellRename
	betweenLookAndRename func(over metadata.FileNow)
)

// renameOver runs rename, which must rename the file src over the file that was
// looked at. It returns errNameTaken when the name holds something else by then.
func (h *JuiceMountHandler) renameOver(src uint64, over metadata.FileNow, rename func() error) error {
	return h.renameOverChecked(src, over, false, rename)
}

// renameOverChecked is renameOver with optional enforcement that juicefs accepts
// the expectation (patch 0048). When requireExpect is true and juicefs answers
// errControlUnsupported, it returns errControlUnsupported without running rename
// so the caller can compare against the live server state via lookNow first.
func (h *JuiceMountHandler) renameOverChecked(src uint64, over metadata.FileNow, requireExpect bool, rename func() error) error {
	err := tellRename(h, renameExpectSet, src, over.Inode, uint64(over.MtimeNs), uint64(over.CtimeNs), uint64(over.Size)) //nolint:gosec // two's complement on the wire
	if err != nil {
		if errors.Is(err, errControlUnsupported) {
			if requireExpect {
				return errControlUnsupported
			}
		} else {
			return fmt.Errorf("%w: %w", errExpectNotSaid, err)
		}
	}
	said := err == nil
	if betweenLookAndRename != nil {
		betweenLookAndRename(over)
	}
	err = rename()
	if err != nil && said && !nameTaken(err) && !mayStillRun(err) {
		// The rename may not have come as far as the transaction, which ends the
		// message. A later rename of the same file must not meet it.
		_ = tellRename(h, renameExpectForget, src)
	}
	return err
}

// mayStillRun: the call ended for us, and juicefs can still be at work on it.
func mayStillRun(err error) bool {
	return errors.Is(err, errFUSETimeout) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.ETIMEDOUT)
}

func (h *JuiceMountHandler) tellRename(what byte, fields ...uint64) error {
	if h == nil {
		return errControlUnsupported // a folder that stands for the volume (tests)
	}
	msg := make([]byte, 8, 64)
	binary.BigEndian.PutUint32(msg, jfsMsgRenameExpect)
	binary.BigEndian.PutUint32(msg[4:], uint32(1+8*len(fields))) //nolint:gosec // 9 or 41
	msg = append(msg, what)
	for _, v := range fields {
		msg = binary.BigEndian.AppendUint64(msg, v)
	}
	err := h.tellJuicefs(msg)
	if errors.Is(err, errControlUnsupported) && !renameExpectMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot compare the file that a save replaces inside the rename (patch 0048); two saves in the same moment can lose one version")
	}
	return err
}

// tellJuicefs sends msg, a message that juicefs answers with an errno and without the
// server, to the juicefs process that makes the changes of this Mac.
// errControlUnsupported: that juicefs does not know the message.
func (h *JuiceMountHandler) tellJuicefs(msg []byte) error {
	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		ch = refreshJFSControl(h.fusePath)
	}
	reply, err := exchangeOver(ch, msg, 1, func([]byte) int { return 1 }, renameExpectTimeout)
	switch {
	case controlFileMissing(err), errors.Is(err, syscall.ENOSYS), errors.Is(err, errControlUnsupported):
		return errControlUnsupported
	case err != nil:
		return err
	case len(reply) == 0:
		return errControlLost
	case syscall.Errno(reply[0]) == syscall.EINVAL, syscall.Errno(reply[0]) == syscall.ENOTSUP:
		return errControlUnsupported
	}
	return controlErrno(reply[0])
}

// fileNow is st as a look at the server reports it.
func fileNow(st *unix.Stat_t) metadata.FileNow {
	return metadata.FileNow{Inode: uint64(st.Ino), Regular: st.Mode&unix.S_IFMT == unix.S_IFREG, //nolint:unconvert // int types differ on Darwin
		Size: st.Size, MtimeNs: st.Mtim.Nano(), CtimeNs: st.Ctim.Nano()}
}
