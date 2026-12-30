/*
 * JuiceMount: the JMRescueTrash control message (patch 0060).
 *
 * Moves a trashed regular file back into its original folder under a new name
 * without replacing any existing file. Used when a teammate's open descriptor
 * writes into an inode after an upload replaced its name.
 *
 * Request body:
 *   version (1 byte)       = 1
 *   trashDir (8 bytes)     = hourly trash directory inode (> meta.TrashInode)
 *   expectedIno (8 bytes)  = regular file inode (> RootInode, < TrashInode)
 *   destParent (8 bytes)   = original parent directory inode (>= RootInode, < TrashInode)
 *   trashNameLen (1 byte)  = 1..255
 *   trashName              = "<resolvedDestParent>-<expectedIno>-<name>" (truncated to 255 bytes if needed)
 *   destNameLen (1 byte)   = 1..255
 *   destName               = conflict copy filename in destParent
 *
 * Reply:
 *   marker (1 byte)        = 0xA7
 *   errno  (1 byte)        = syscall.Errno
 * An older juicefs without patch 0060 answers 1 byte (EINVAL), so the marker
 * cleanly distinguishes unsupported builds from real errnos.
 */

package vfs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"strings"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	jmRescueTrashVersion   = 1
	jmRescueTrashReplyMark = 0xA7
	jmRescueTrashHeaderLen = 1 + 8 + 8 + 8 + 1 // version + trashDir + expectedIno + destParent + trashNameLen
)

// jmTrashRescuer is implemented by the Redis metadata engine.
type jmTrashRescuer interface {
	JMRescueTrash(ctx meta.Context, trashDir meta.Ino, trashName string, expectedIno meta.Ino, destParent meta.Ino, destName string, attr *meta.Attr) syscall.Errno
}

func parseJMRescueTrash(payload []byte) (trashDir, expectedIno, destParent Ino, trashName, destName string, st syscall.Errno) {
	if len(payload) < jmRescueTrashHeaderLen+2 || payload[0] != jmRescueTrashVersion {
		return 0, 0, 0, "", "", syscall.EINVAL
	}
	trashDir = Ino(binary.BigEndian.Uint64(payload[1:9]))
	expectedIno = Ino(binary.BigEndian.Uint64(payload[9:17]))
	destParent = Ino(binary.BigEndian.Uint64(payload[17:25]))
	if trashDir <= meta.TrashInode || uint64(trashDir) >= 1<<63 ||
		IsBadJMMetaInode(expectedIno) || expectedIno == rootID ||
		IsBadJMMetaInode(destParent) {
		return 0, 0, 0, "", "", syscall.EINVAL
	}
	tLen := int(payload[25])
	if tLen == 0 || len(payload) < jmRescueTrashHeaderLen+tLen+1 {
		return 0, 0, 0, "", "", syscall.EINVAL
	}
	tBytes := payload[jmRescueTrashHeaderLen : jmRescueTrashHeaderLen+tLen]
	dOff := jmRescueTrashHeaderLen + tLen
	dLen := int(payload[dOff])
	if dLen == 0 || len(payload) != dOff+1+dLen {
		return 0, 0, 0, "", "", syscall.EINVAL
	}
	dBytes := payload[dOff+1:]
	if bytes.IndexByte(tBytes, '/') >= 0 || bytes.IndexByte(tBytes, 0) >= 0 ||
		string(tBytes) == "." || string(tBytes) == ".." {
		return 0, 0, 0, "", "", syscall.EINVAL
	}
	trashName = string(tBytes)
	if destParent != rootID {
		prefix := fmt.Sprintf("%d-%d-", destParent, expectedIno)
		if !strings.HasPrefix(trashName, prefix) || len(trashName) <= len(prefix) {
			return 0, 0, 0, "", "", syscall.EINVAL
		}
	} else {
		// When destParent == rootID, --subdir mounts resolve rootID to m.root
		// inside meta.JMRescueTrash. Validate the "<parentIno>-<expectedIno>-<name>"
		// syntax here; meta.JMRescueTrash enforces exact equality with m.checkRoot(destParent).
		parts := strings.SplitN(trashName, "-", 3)
		if len(parts) != 3 || parts[2] == "" {
			return 0, 0, 0, "", "", syscall.EINVAL
		}
		origParent, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil || IsBadJMMetaInode(Ino(origParent)) {
			return 0, 0, 0, "", "", syscall.EINVAL
		}
		origIno, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil || Ino(origIno) != expectedIno {
			return 0, 0, 0, "", "", syscall.EINVAL
		}
	}
	if st = ValidateJMMutateName(destParent, dBytes); st != 0 {
		return 0, 0, 0, "", "", st
	}
	return trashDir, expectedIno, destParent, trashName, string(dBytes), 0
}

func validateJMRescueTrash(payload []byte) syscall.Errno {
	_, _, _, _, _, st := parseJMRescueTrash(payload)
	return st
}

func (v *VFS) jmRescueTrashMsg(ctx meta.Context, r *utils.Buffer, out io.Writer) {
	body := r.Get(r.Left())
	trashDir, expectedIno, destParent, trashName, destName, st := parseJMRescueTrash(body)
	if st == 0 {
		if v.Conf != nil && v.Conf.Meta != nil && v.Conf.Meta.ReadOnly {
			st = syscall.EROFS
		} else if rescuer, ok := v.Meta.(jmTrashRescuer); !ok {
			st = syscall.ENOTSUP
		} else {
			var attr meta.Attr
			st = rescuer.JMRescueTrash(ctx, trashDir, trashName, expectedIno, destParent, destName, &attr)
			if st == 0 {
				if dr, ok := v.reader.(*dataReader); ok {
					dr.jmRefresh(expectedIno, attr.Length, nil)
				} else if v.reader != nil {
					v.reader.Truncate(expectedIno, attr.Length)
				}
				v.invalidateDirHandle(destParent, destName, expectedIno, &attr)
				if v.InvalidateEntry != nil {
					if inv := v.InvalidateEntry(destParent, destName); inv != 0 {
						logger.Debugf("Invalidate entry %d/%s: %s", destParent, destName, inv)
					}
				}
			}
		}
	}
	_, _ = out.Write([]byte{jmRescueTrashReplyMark, uint8(st)})
}
