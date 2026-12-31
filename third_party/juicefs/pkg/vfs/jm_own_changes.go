/*
 * JuiceMount: the JMOwnChanges control message (patch 0056).
 *
 * The app sends it after it wrote inside a file of the server. The answer says
 * which changes of the file only this process made, without one of another client
 * in between (pkg/meta/jm_own_run.go). It asks the server nothing.
 *
 * Body: the inode(8).
 *
 * Reply: errno(1). On errno 0 also flags(1; bit 0: this process made the file and
 * nobody else changed it since; bit 1: Start matches the exact (mtime, ctime) this
 * process observed when opening/listing the file, patch 0060), a number for this
 * process(8), the number of the run(8), and the mtime and ctime in nanoseconds before
 * the run(8, 8) and after it(8, 8). ENODATA: it knows of no change. ENOTSUP: the
 * metadata engine does not note them. EINVAL for a malformed body, and from a juicefs
 * without this patch.
 */

package vfs

import (
	"encoding/binary"
	"io"
	"math/rand/v2"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

// jmProcess tells the runs of this process from those of an earlier one.
var jmProcess = rand.Uint64() | 1

type jmOwnRunner interface {
	JMOwnRun(inode meta.Ino) (meta.JMOwnRun, bool)
}

func validateJMOwnChanges(payload []byte) syscall.Errno {
	if len(payload) != 8 || IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload))) {
		return syscall.EINVAL
	}
	return 0
}

func (v *VFS) jmOwnChangesMsg(r *utils.Buffer, out io.Writer) {
	body := r.Get(r.Left())
	st := validateJMOwnChanges(body)
	var run meta.JMOwnRun
	if st == 0 {
		if m, ok := v.Meta.(jmOwnRunner); !ok {
			st = syscall.ENOTSUP
		} else if run, ok = m.JMOwnRun(Ino(binary.BigEndian.Uint64(body))); !ok {
			st = syscall.ENODATA
		}
	}
	if st != 0 {
		_, _ = out.Write([]byte{uint8(st)})
		return
	}
	reply := []byte{0, 0}
	if run.Born {
		reply[1] |= 1
	}
	if run.Seen {
		reply[1] |= 2
	}
	for _, n := range []uint64{jmProcess, run.ID, uint64(run.Start.Mtime), uint64(run.Start.Ctime), uint64(run.End.Mtime), uint64(run.End.Ctime)} {
		reply = binary.BigEndian.AppendUint64(reply, n)
	}
	_, _ = out.Write(reply)
}
