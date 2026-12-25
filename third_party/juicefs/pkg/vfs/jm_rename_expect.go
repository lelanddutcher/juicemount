/*
 * JuiceMount: the JMRenameExpect control message (patch 0048).
 *
 * The app sends it directly before a rename that replaces a file, and says
 * what that file must still be (pkg/meta/redis_jm_rename_expect.go). It asks
 * the server nothing and answers at once.
 *
 * Body: what(1), the inode that will be renamed(8). what 1 also has the inode
 * of the file that it may replace(8), its mtime and ctime in nanoseconds(8, 8;
 * ctime 0: not known), and its length(8). what 2 takes it back.
 *
 * Reply: errno(1). EINVAL for a malformed body, and from a juicefs without this
 * patch for any. ENOTSUP: the metadata engine cannot compare.
 */

package vfs

import (
	"encoding/binary"
	"io"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	jmRenameExpectSet    = 1
	jmRenameExpectForget = 2
)

// jmRenameExpecter is implemented by the Redis engine.
type jmRenameExpecter interface {
	JMRenameExpect(src meta.Ino, want meta.JMRenameExpectation)
	JMRenameForget(src meta.Ino)
}

func validateJMRenameExpect(payload []byte) syscall.Errno {
	if len(payload) < 9 || IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[1:9]))) {
		return syscall.EINVAL
	}
	switch {
	case payload[0] == jmRenameExpectForget && len(payload) == 9:
		return 0
	case payload[0] == jmRenameExpectSet && len(payload) == 9+4*8 && !IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[9:17]))):
		return 0
	}
	return syscall.EINVAL
}

func (v *VFS) jmRenameExpectMsg(r *utils.Buffer, out io.Writer) {
	body := r.Get(r.Left())
	st := validateJMRenameExpect(body)
	e, ok := v.Meta.(jmRenameExpecter)
	switch {
	case st != 0:
	case !ok:
		st = syscall.ENOTSUP
	case body[0] == jmRenameExpectForget:
		e.JMRenameForget(Ino(binary.BigEndian.Uint64(body[1:])))
	default:
		at := func(n int) uint64 { return binary.BigEndian.Uint64(body[9+8*n:]) }
		e.JMRenameExpect(Ino(binary.BigEndian.Uint64(body[1:])), meta.JMRenameExpectation{
			Inode: Ino(at(0)), MtimeNs: int64(at(1)), CtimeNs: int64(at(2)), Length: at(3)})
	}
	_, _ = out.Write([]byte{uint8(st)})
}
