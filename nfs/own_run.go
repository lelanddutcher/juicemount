package nfs

import (
	"encoding/binary"
	"errors"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// WHO CHANGED THE FILE.
//
// The app shows the date of its own change inside a file of the server so that the Mac
// keeps the bytes that it has of the file (in_place_date.go). It may do that only when
// nobody else changed the file in between. The date does not say it: each change sets
// its own date and hides the one before. The juicefs that wrote the bytes knows it
// exactly, because its transactions have read what they replace
// (third_party/juicefs patch 0056).

// jfsMsgOwnChanges is meta.JMOwnChanges (patch 0056). It must go to the juicefs
// process that wrote the bytes.
const jfsMsgOwnChanges = 1110

// ownRunTimeout bounds the question. juicefs answers it without the server.
const ownRunTimeout = 2 * time.Second

const ownRunReply = 1 + 1 + 6*8

// ownFileState is a state of a file on the server: the date of its bytes and that of its
// attributes, in nanoseconds. Each change of the bytes sets the second one.
type ownFileState struct{ mtime, ctime int64 }

// ownRun is the changes of a file that one juicefs process made without a change of
// another client in between. The zero value: nothing is known.
type ownRun struct {
	process, id uint64
	born        bool // it began when that process made the file
	seen        bool // start matches the exact (mtime, ctime) juicefs saw when opening/listing the file (patch 0060)
	start, end  ownFileState
}

func (r ownRun) known() bool { return r.id != 0 }

func (r ownRun) sameAs(o ownRun) bool { return r.known() && r.process == o.process && r.id == o.id }

func (r ownRun) forFeed() metadata.OwnRun {
	return metadata.OwnRun{Process: r.process, ID: r.id, Start: metadata.FileDates{Mtime: r.start.mtime, Ctime: r.start.ctime},
		End: metadata.FileDates{Mtime: r.end.mtime, Ctime: r.end.ctime}}
}

// askOwnRun is the last run of changes of the file inode.
func (h *JuiceMountHandler) askOwnRun(inode uint64) ownRun {
	if h.testOwnRun != nil {
		return h.testOwnRun(inode)
	}
	msg := binary.BigEndian.AppendUint64(controlHeader(jfsMsgOwnChanges, 8), inode)
	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		if h.fusePath == "" {
			return ownRun{}
		}
		ch = refreshJFSControl(h.fusePath)
	}
	reply, err := exchangeOver(ch, msg, ownRunReply, func(r []byte) int {
		if len(r) > 0 && r[0] != 0 {
			return 1 // an error, or a juicefs without the message
		}
		return ownRunReply
	}, ownRunTimeout)
	if err != nil {
		return ownRun{}
	}
	run, _ := decodeOwnRun(reply)
	return run
}

func decodeOwnRun(reply []byte) (run ownRun, err error) {
	if len(reply) > 0 && reply[0] != 0 {
		return run, syscall.Errno(reply[0])
	}
	if len(reply) != ownRunReply {
		return run, errors.New("juicefs: an answer of another length")
	}
	var n [6]uint64
	for i := range n {
		n[i] = binary.BigEndian.Uint64(reply[2+8*i:])
	}
	at := func(i int) int64 { return int64(n[i]) } //nolint:gosec // two's complement on the wire
	return ownRun{process: n[0], id: n[1], born: reply[1]&1 != 0, seen: reply[1]&2 != 0,
		start: ownFileState{at(2), at(3)}, end: ownFileState{at(4), at(5)}}, nil
}
