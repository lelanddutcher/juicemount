//go:build !noredis
// +build !noredis

package meta

import (
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

// minInternalMetaInode mirrors vfs.minInternalNode: all JuiceFS internal
// special inodes (including TrashInode and hourly trash buckets) lie at or
// above this boundary.
const minInternalMetaInode Ino = 0x7FFFFFFF00000000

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
// JMRescueTrash resolves destParent through m.checkRoot first (enforcing
// --subdir isolation), validates names strictly, and executes a single atomic
// Redis WATCH transaction that:
//   - checks (trashDir, trashName) still resolves to (TypeFile, expectedIno);
//   - checks destName does not exist in destParent (RenameNoReplace);
//   - checks caller write+exec permission on the fresh WATCHed destParent attr,
//     sticky-bit rules on destParent, and ownership/read permission on the file;
//   - restores the entry into destParent and updates dirStats/dirQuota on
//     destParent only (never touching trashDir dirStats).
func (m *redisMeta) JMRescueTrash(ctx Context, trashDir Ino, trashName string, expectedIno Ino, destParent Ino, destName string, attr *Attr) syscall.Errno {
	if m.conf.ReadOnly {
		return syscall.EROFS
	}
	if trashDir <= TrashInode || uint64(trashDir) >= 1<<63 ||
		destParent == 0 || destParent >= minInternalMetaInode ||
		expectedIno <= RootInode || expectedIno >= minInternalMetaInode {
		return syscall.EINVAL
	}
	// Resolve mount root (--subdir) before checking the trash entry prefix so
	// a subdir mount can rescue from its own root (m.root) and cannot reach
	// entries trashed from the real volume root (1).
	destParent = m.checkRoot(destParent)
	if destParent == 0 || destParent >= minInternalMetaInode || expectedIno == destParent || expectedIno == m.root {
		return syscall.EINVAL
	}
	if st := checkJMRescueName(trashName); st != 0 {
		return st
	}
	if st := checkJMRescueName(destName); st != 0 {
		return st
	}
	if destName == ".control" || destName == ".jmcontrol" ||
		((destParent == RootInode || destParent == m.root) && destName == TrashName) {
		return syscall.EPERM
	}
	prefix := fmt.Sprintf("%d-%d-", destParent, expectedIno)
	if !strings.HasPrefix(trashName, prefix) || len(trashName) <= len(prefix) {
		return syscall.EINVAL
	}

	defer m.timeit("JMRescueTrash", time.Now())
	quotaDst, _ := m.getQuotaParent(ctx, destParent)

	var out Attr
	keys := []string{
		m.inodeKey(destParent),
		m.entryKey(destParent),
		m.inodeKey(trashDir),
		m.entryKey(trashDir),
		m.inodeKey(expectedIno),
	}
	err := m.txn(ctx, func(tx *redis.Tx) error {
		var srcCmd, dstCmd *redis.StringCmd
		var acmd *redis.SliceCmd
		if _, err := tx.Pipelined(ctx, func(p redis.Pipeliner) error {
			srcCmd = p.HGet(ctx, m.entryKey(trashDir), trashName)
			dstCmd = p.HGet(ctx, m.entryKey(destParent), destName)
			acmd = p.MGet(ctx, m.inodeKey(trashDir), m.inodeKey(destParent), m.inodeKey(expectedIno))
			return nil
		}); err != nil && !isReplyError(err) {
			return err
		}

		sbuf, err := srcCmd.Bytes()
		if err != nil {
			return err
		}
		typ, ino := m.parseEntry(sbuf)
		if ino != expectedIno || typ != TypeFile {
			return syscall.ENOENT
		}

		_, derr := dstCmd.Bytes()
		if derr == nil {
			return syscall.EEXIST
		}
		if derr != redis.Nil {
			return derr
		}
		if m.conf.CaseInsensi {
			if e := m.resolveCase(ctx, destParent, destName); e != nil {
				return syscall.EEXIST
			}
		}

		rs, err := acmd.Result()
		if err != nil {
			return err
		}
		if len(rs) < 3 || rs[0] == nil || rs[1] == nil || rs[2] == nil {
			return redis.Nil
		}

		var sattr, dattr, iattr Attr
		m.parseAttr([]byte(rs[0].(string)), &sattr)
		if sattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		m.parseAttr([]byte(rs[1].(string)), &dattr)
		if dattr.Typ != TypeDirectory {
			return syscall.ENOTDIR
		}
		if dattr.Parent > TrashInode {
			return syscall.ENOENT
		}
		m.parseAttr([]byte(rs[2].(string)), &iattr)
		if iattr.Typ != TypeFile {
			return syscall.ENOENT
		}

		if (sattr.Flags&FlagAppend) != 0 || (sattr.Flags&FlagImmutable) != 0 ||
			(dattr.Flags&FlagImmutable) != 0 ||
			(iattr.Flags&FlagAppend) != 0 || (iattr.Flags&FlagImmutable) != 0 {
			return syscall.EPERM
		}

		// Live permission checks against the fresh WATCHed attributes using
		// the caller's own context (never cached OpenCache attrs or uid 0).
		if st := m.Access(ctx, destParent, MODE_MASK_W|MODE_MASK_X, &dattr); st != 0 {
			return st
		}
		if dattr.Mode&0o1000 != 0 && !m.jmOwns(ctx, &dattr) && !m.jmOwns(ctx, &iattr) {
			return syscall.EACCES
		}
		if !m.jmOwns(ctx, &iattr) && m.Access(ctx, expectedIno, MODE_MASK_R, &iattr) != 0 {
			return syscall.EACCES
		}
		if quotaDst > 0 && m.checkDirQuota(ctx, destParent, align4K(iattr.Length), 1) {
			return syscall.EDQUOT
		}

		jmFrom := iattr
		now := time.Now()
		if iattr.Parent > 0 {
			iattr.Parent = destParent
		}
		iattr.Ctime = now.Unix()
		iattr.Ctimensec = uint32(now.Nanosecond())

		dupdate := false
		if now.Sub(time.Unix(dattr.Mtime, int64(dattr.Mtimensec))) >= m.conf.SkipDirMtime {
			dattr.Mtime = now.Unix()
			dattr.Mtimensec = uint32(now.Nanosecond())
			dattr.Ctime = now.Unix()
			dattr.Ctimensec = uint32(now.Nanosecond())
			dupdate = true
		}

		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.HDel(ctx, m.entryKey(trashDir), trashName)
			if iattr.Parent == 0 {
				pipe.HIncrBy(ctx, m.parentKey(expectedIno), destParent.String(), 1)
				pipe.HIncrBy(ctx, m.parentKey(expectedIno), trashDir.String(), -1)
			}
			pipe.Set(ctx, m.inodeKey(expectedIno), m.marshal(&iattr), 0)
			pipe.HSet(ctx, m.entryKey(destParent), destName, sbuf)
			if dupdate {
				pipe.Set(ctx, m.inodeKey(destParent), m.marshal(&dattr), 0)
			}
			return nil
		})
		if err == nil {
			m.jmOwn.note(expectedIno, &jmFrom, &iattr)
			out = iattr
		}
		return err
	}, keys...)

	st := errno(err)
	if st == 0 {
		diffLength := out.Length
		// Update dirStats/dirQuota on destParent ONLY (never trashDir: trash
		// buckets are not tracked as positive dirStats and touching them causes
		// underflow and BG_ONLY denials behind respproxy).
		m.updateDirStat(ctx, destParent, int64(diffLength), align4K(diffLength), 1)
		if quotaDst > 0 {
			m.updateDirQuota(ctx, destParent, align4K(diffLength), 1)
		}
		// Drop any stale chunk list cached before the teammate's late write
		// and refresh openfiles with the post-rescue Parent/Ctime/Length.
		m.of.InvalidateChunk(expectedIno, invalidateAllChunks)
		m.of.Update(expectedIno, &out)
		if attr != nil {
			*attr = out
		}
	}
	return st
}

func checkJMRescueName(name string) syscall.Errno {
	if st := checkInodeName(name); st != 0 {
		return st
	}
	if name == "." || name == ".." {
		return syscall.EINVAL
	}
	if len(name) > MaxName {
		return syscall.ENAMETOOLONG
	}
	return 0
}
