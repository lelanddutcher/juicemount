/*
 * JuiceMount: the JMUnlinkExpect control message (patch 0058).
 *
 * Body: what(1), the inode of the folder(8).
 *   what 1 (Set):    inode(8), mtime_ns(8), ctime_ns(8; 0 = any), length(8), name(1..255).
 *                    Registers an expectation for the next unlink (kept for compatibility).
 *   what 2 (Forget): name(1..255). Takes back a what 1 expectation.
 *   what 3 (Now):    same body as what 1. Executes the WATCH-checked unlink atomically
 *                    inside JuiceFS by (parent, name, expectation) and invalidates caches.
 *
 * Reply:
 *   what 1, 2: errno(1). EINVAL for a malformed body or an older juicefs without patch 0058;
 *              ENOTSUP when the metadata engine cannot compare.
 *   what 3:    marker(1, 0xA6), errno(1). An older juicefs without what 3 answers 1 byte
 *              (EINVAL), so the marker cleanly tells the two apart.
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
	jmUnlinkExpectNow    = 3
	jmUnlinkFixedSet     = 1 + 8 + 4*8
	jmUnlinkFixedForget  = 1 + 8
	jmUnlinkNowReplyMark = 0xA6
)

// jmUnlinkExpecter is implemented by the Redis engine.
type jmUnlinkExpecter interface {
	JMUnlinkExpect(parent meta.Ino, name string, want meta.JMRenameExpectation)
	JMUnlinkForget(parent meta.Ino, name string)
}

// jmUnlinkIfer executes an atomic conditional unlink directly in the metadata engine.
type jmUnlinkIfer interface {
	JMUnlinkIf(ctx meta.Context, parent meta.Ino, name string, want meta.JMRenameExpectation) syscall.Errno
}

// jmUnlinkName is the name at the end of a body, or nil when it is not one.
func jmUnlinkName(payload []byte) []byte {
	fixed := 0
	switch {
	case len(payload) < 1:
		return nil
	case payload[0] == jmUnlinkExpectSet, payload[0] == jmUnlinkExpectNow:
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
	name := jmUnlinkName(payload)
	if name == nil || IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[1:9]))) {
		return syscall.EINVAL
	}
	parent := Ino(binary.BigEndian.Uint64(payload[1:9]))
	if (payload[0] == jmUnlinkExpectSet || payload[0] == jmUnlinkExpectNow) && IsBadJMMetaInode(Ino(binary.BigEndian.Uint64(payload[9:17]))) {
		return syscall.EINVAL
	}
	if payload[0] == jmUnlinkExpectNow && IsForbiddenJMMetaName(parent, string(name)) {
		return syscall.EPERM
	}
	return 0
}

func (v *VFS) jmUnlinkExpectMsg(ctx meta.Context, r *utils.Buffer, out io.Writer) {
	body := r.Get(r.Left())
	st := validateJMUnlinkExpect(body)
	if len(body) > 0 && body[0] == jmUnlinkExpectNow {
		if st == 0 {
			parent, name := Ino(binary.BigEndian.Uint64(body[1:9])), string(jmUnlinkName(body))
			if v.Conf != nil && v.Conf.Meta != nil && v.Conf.Meta.ReadOnly {
				st = syscall.EROFS
			} else if parent == rootID && IsSpecialName(name) {
				st = syscall.EPERM
			} else if u, ok := v.Meta.(jmUnlinkIfer); !ok {
				st = syscall.ENOTSUP
			} else {
				at := func(n int) uint64 { return binary.BigEndian.Uint64(body[9+8*n:]) }
				st = u.JMUnlinkIf(ctx, parent, name, meta.JMRenameExpectation{
					Inode: Ino(at(0)), MtimeNs: int64(at(1)), CtimeNs: int64(at(2)), Length: at(3)})
				if st == 0 {
					v.invalidateDirHandle(parent, name, 0, nil)
					if v.InvalidateEntry != nil {
						if inv := v.InvalidateEntry(parent, name); inv != 0 {
							logger.Debugf("Invalidate entry %d/%s: %s", parent, name, inv)
						}
					}
				}
			}
		}
		_, _ = out.Write([]byte{jmUnlinkNowReplyMark, uint8(st)})
		return
	}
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
