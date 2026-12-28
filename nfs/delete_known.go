package nfs

import (
	"encoding/binary"
	"errors"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// AN UNLINK REMOVES ONLY THE FILE THAT THE APP NAMES.
//
// unlink(2) takes a name. A teammate can save another file under it between the look
// of the app and the unlink. So the app tells juicefs directly before which file the
// name must have: the folder, the name, and the number, dates and length of the file
// (third_party/juicefs patch 0058). juicefs compares inside the transaction that
// removes the name, as a rename does since patch 0048 (rename_expect.go). Another
// file, or the same one in another state, makes the unlink fail with EBUSY, and
// nothing has changed.

// jfsMsgUnlinkExpect is meta.JMUnlinkExpect (patch 0058). It must go to the juicefs
// process that does the unlink.
const jfsMsgUnlinkExpect = 1112

const (
	unlinkExpectSet    = 1
	unlinkExpectForget = 2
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
	err := h.tellJuicefs(msg)
	if errors.Is(err, errControlUnsupported) && !unlinkExpectMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot compare the file that a delete removes inside the unlink (patch 0058); a delete in the moment of a teammate's save can remove that version")
	}
	return err
}
