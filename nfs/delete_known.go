package nfs

import (
	"encoding/binary"
	"errors"
	"sync/atomic"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// AN UNLINK REMOVES ONLY THE FILE THAT THE APP NAMES.
//
// unlink(2) takes a name. A teammate can save another file under it between the look
// of the app and the unlink, or rename the folder above it, or the helper can restart.
// So the app asks juicefs (third_party/juicefs patch 0058, message 1112, what=3) to
// execute the conditional unlink atomically inside the Redis transaction by
// (parent inode, name, expected inode/mtime/ctime/length). Another file, a directory,
// or the same file in another state makes the unlink fail with EBUSY, and nothing has
// changed. what=1 (Set) and what=2 (Forget) remain supported for backward compatibility.

// jfsMsgUnlinkExpect is meta.JMUnlinkExpect (patch 0058). It must go to the juicefs
// process that does the unlink.
const jfsMsgUnlinkExpect = 1112

const (
	unlinkExpectSet    = 1
	unlinkExpectForget = 2
	unlinkExpectNow    = 3
	unlinkNowReplyMark = 0xA6
)

var unlinkExpectMissing atomic.Bool // the log line is written

// Tests: tellUnlink stands for the message.
var tellUnlink = (*JuiceMountHandler).tellUnlink

func (h *JuiceMountHandler) tellUnlink(what byte, parent uint64, name string, fields ...uint64) error {
	if h == nil {
		return errControlUnsupported // a folder that stands for the volume (tests)
	}
	msg := make([]byte, 8, 9+8+8*len(fields)+len(name))
	binary.BigEndian.PutUint32(msg, jfsMsgUnlinkExpect)
	binary.BigEndian.PutUint32(msg[4:], uint32(1+8+8*len(fields)+len(name))) //nolint:gosec // below 300
	msg = append(msg, what)
	msg = binary.BigEndian.AppendUint64(msg, parent)
	for _, v := range fields {
		msg = binary.BigEndian.AppendUint64(msg, v)
	}
	msg = append(msg, name...)
	var err error
	if what == unlinkExpectNow {
		err = h.tellJuicefsUnlinkNow(msg)
	} else {
		err = h.tellJuicefs(msg)
	}
	if errors.Is(err, errControlUnsupported) && !unlinkExpectMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot compare the file that a delete removes inside the unlink (patch 0058); held deletes wait for a compatible juicefs")
	}
	return err
}

// tellJuicefsUnlinkNow sends a what=3 atomic conditional unlink (message 1112).
// Reply is [0xA6, errno]; an older juicefs without what=3 answers 1-byte EINVAL
// (or EINVAL from engine payload validation), mapped to errControlUnsupported.
func (h *JuiceMountHandler) tellJuicefsUnlinkNow(msg []byte) error {
	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		ch = refreshJFSControl(h.fusePath)
	}
	want := func(got []byte) int {
		if len(got) >= 1 && got[0] != unlinkNowReplyMark {
			return 1 // older juicefs without what=3: one errno byte
		}
		return 2
	}
	reply, err := exchangeOver(ch, msg, 2, want, renameExpectTimeout)
	switch {
	case controlFileMissing(err), errors.Is(err, syscall.ENOSYS), errors.Is(err, errControlUnsupported), errors.Is(err, syscall.EINVAL):
		return errControlUnsupported
	case err != nil:
		return err
	case len(reply) == 0:
		return errControlLost
	case len(reply) == 1 && (syscall.Errno(reply[0]) == syscall.EINVAL || syscall.Errno(reply[0]) == syscall.ENOTSUP):
		return errControlUnsupported
	case len(reply) != 2 || reply[0] != unlinkNowReplyMark:
		return errControlLost
	}
	return controlErrno(reply[1])
}
