/*
 * JuiceMount: the JMUnlinkExpect control message (patch 0058).
 *
 * The app sends it directly before an unlink, and says which file the unlink
 * may remove (pkg/meta/redis_jm_unlink_expect.go). It asks the server nothing
 * and answers at once.
 *
 * Body: what(1), the inode of the folder(8). what 1 then has the inode of the
 * file that may go(8), its mtime and ctime in nanoseconds(8, 8; ctime 0: not
 * known) and its length(8). Last, for both, the name in the folder (1 to 255
 * bytes, no "/" and no NUL). what 2 takes it back.
 *
 * Reply: errno(1). EINVAL for a malformed body, and from a juicefs without this
 * patch for any. ENOTSUP: the metadata engine cannot compare.
 */

package vfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	jmUnlinkExpectSet    = 1
	jmUnlinkExpectForget = 2
	jmUnlinkFixedSet     = 1 + 8 + 4*8
	jmUnlinkFixedForget  = 1 + 8
)

// jmUnlinkExpecter is implemented by the Redis engine.
type jmUnlinkExpecter interface {
	JMUnlinkExpect(parent meta.Ino, name string, want meta.JMRenameExpectation)
	JMUnlinkForget(parent meta.Ino, name string)
}

// jmUnlinkName is the name at the end of a body, or nil when it is not one.
func jmUnlinkName(payload []byte) []byte {
	fixed := 0
	switch {
	case len(payload) < 1:
		return nil
	case payload[0] == jmUnlinkExpectSet:
		fixed = jmUnlinkFixedSet
	case payload[0] == jmUnlinkExpectForget:
		fixed = jmUnlinkFixedForget
	default:
		return nil
	}
	if len(payload) <= fixed || len(payload)-fixed > 255 {
		return nil
	}
	name := payload[fixed:]
	if bytes.IndexByte(name, '/') >= 0 || bytes.IndexByte(name, 0) >= 0 || string(name) == "." || string(name) == ".." {
		return nil
	}
	return name
}

func validateJMUnlinkExpect(payload []byte) syscall.Errno {
	if jmUnlinkName(payload) == nil || IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[1:9]))) {
		return syscall.EINVAL
	}
	if payload[0] == jmUnlinkExpectSet && IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[9:17]))) {
		return syscall.EINVAL
	}
	return 0
}

func (v *VFS) jmUnlinkExpectMsg(r *utils.Buffer, out io.Writer) {
	body := r.Get(r.Left())
	st := validateJMUnlinkExpect(body)
	e, ok := v.Meta.(jmUnlinkExpecter)
	switch {
	case st != 0:
	case !ok:
		st = syscall.ENOTSUP
	default:
		parent, name := Ino(binary.BigEndian.Uint64(body[1:9])), string(jmUnlinkName(body))
		if body[0] == jmUnlinkExpectForget {
			e.JMUnlinkForget(parent, name)
			break
		}
		at := func(n int) uint64 { return binary.BigEndian.Uint64(body[9+8*n:]) }
		e.JMUnlinkExpect(parent, name, meta.JMRenameExpectation{
			Inode: Ino(at(0)), MtimeNs: int64(at(1)), CtimeNs: int64(at(2)), Length: at(3)})
	}
	_, _ = out.Write([]byte{uint8(st)})
}
