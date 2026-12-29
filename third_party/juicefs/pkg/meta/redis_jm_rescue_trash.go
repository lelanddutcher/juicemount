//go:build !noredis
// +build !noredis

package meta

import (
	"fmt"
	"strings"
	"syscall"
)

// Rescue a regular file from the trash back into its original folder (JuiceMount
// patch 0060).
//
// When a replacing upload renames a stage over an existing file, JuiceFS moves
// the old inode into .trash/<hour>/<parent>-<inode>-<name>. A teammate with an
// open descriptor to that inode can still flush writes into it afterwards
// (doWrite does not refuse trashed inodes). Upstream baseMeta.Rename refuses
// renames out of .trash unless ctx.Uid() == 0, and hourly trash directories are
// mode 0555 owned by root, so a non-root desktop client cannot move the file
// back directly.
//
// JMRescueTrash checks the caller's write permission on destParent with the
// caller's own context, verifies that trashName belongs to (destParent,
// expectedIno) and still names expectedIno as a regular file inside trashDir,
// and renames it back into destParent under destName with RenameNoReplace.
func (m *redisMeta) JMRescueTrash(ctx Context, trashDir Ino, trashName string, expectedIno Ino, destParent Ino, destName string, attr *Attr) syscall.Errno {
	if m.conf.ReadOnly {
		return syscall.EROFS
	}
	if trashDir <= TrashInode || uint64(trashDir) >= 1<<63 ||
		destParent == 0 || isTrash(destParent) || uint64(destParent) >= 1<<63 ||
		expectedIno <= RootInode || isTrash(expectedIno) || uint64(expectedIno) >= 1<<63 {
		return syscall.EINVAL
	}
	if err := checkInodeName(trashName); err != 0 {
		return err
	}
	if err := checkInodeName(destName); err != 0 {
		return err
	}
	if destParent == RootInode && destName == TrashName {
		return syscall.EPERM
	}
	prefix := fmt.Sprintf("%d-%d-", destParent, expectedIno)
	if !strings.HasPrefix(trashName, prefix) || len(trashName) <= len(prefix) {
		return syscall.EINVAL
	}
	if st := m.Access(ctx, destParent, MODE_MASK_W|MODE_MASK_X, nil); st != 0 {
		return st
	}
	rootCtx := WrapContext(ctx)
	var found Ino
	var fattr Attr
	if st := m.doLookup(rootCtx, trashDir, trashName, &found, &fattr); st != 0 {
		return st
	}
	if found != expectedIno || fattr.Typ != TypeFile {
		return syscall.ENOENT
	}
	var moved Ino
	var out Attr
	st := m.Rename(rootCtx, trashDir, trashName, destParent, destName, RenameNoReplace, &moved, &out)
	if st == 0 {
		// Drop any stale chunk list cached before the teammate's late write
		// and refresh openfiles with the post-rescue Parent/Ctime/Length.
		m.of.InvalidateChunk(moved, invalidateAllChunks)
		m.of.Update(moved, &out)
		if attr != nil {
			*attr = out
		}
	}
	return st
}
