//go:build darwin && cgo

package nfscustody

import (
	"errors"
	"io"
	"os"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/dirsafety"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"golang.org/x/sys/unix"
)

// provisionACL is the shared ACL rule of every privileged /Volumes step
// (internal/dirsafety; the eject helper's mountpoint preparation uses it too).
func provisionACL(fd int, leaf bool) error { return dirsafety.ACL(fd, leaf) }
func rootDirectoryEmpty(fd int) error {
	dup, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(dup), "privileged exact NFS directory")
	names, readErr := f.Readdirnames(1)
	closeErr := f.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if len(names) > 0 {
		return errors.New("NFS directory is not empty")
	}
	return nil
}
func rootProvisionSnapshot(req provisionRequest) error {
	snapshot, err := mounttable.CaptureSnapshot()
	if err != nil {
		return err
	}
	if snapshot.Version != 1 || snapshot.BootID != req.Boot || snapshot.Entries == nil {
		return errors.New("provision mount snapshot incomplete or boot changed")
	}
	for _, e := range snapshot.Entries {
		if e.Path == req.Path || strings.HasPrefix(e.Path, req.Path+"/") {
			return errors.New("provision target or descendant is mounted")
		}
		if (e.Path == "/Volumes" || e.Path == "/" || strings.HasPrefix("/Volumes/", e.Path+"/")) && e.Type != "apfs" && e.Type != "hfs" {
			return errors.New("provision ancestry is not a local filesystem")
		}
	}
	return nil
}
func nativeProvision(req provisionRequest) (provisionReceipt, bool, error) {
	result := provisionReceipt{Request: req}
	if !req.valid() {
		return result, false, errors.New("invalid provision request")
	}
	if err := rootProvisionSnapshot(req); err != nil {
		return result, false, err
	}
	parent, err := unix.Open("/Volumes", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return result, false, err
	}
	defer unix.Close(parent)
	if err := unix.Flock(parent, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return result, false, errors.New("/Volumes provision lock busy or unsupported")
	}
	defer unix.Flock(parent, unix.LOCK_UN)
	var parentStat, namedParent unix.Stat_t
	var parentFS unix.Statfs_t
	if err := unix.Fstat(parent, &parentStat); err != nil {
		return result, false, err
	}
	if err := unix.Lstat("/Volumes", &namedParent); err != nil {
		return result, false, err
	}
	if err := unix.Fstatfs(parent, &parentFS); err != nil {
		return result, false, err
	}
	if parentStat.Dev != namedParent.Dev || parentStat.Ino != namedParent.Ino || parentStat.Uid != 0 || parentStat.Mode&unix.S_IFMT != unix.S_IFDIR || parentStat.Mode&0022 != 0 {
		return result, false, errors.New("/Volumes parent identity or permissions unsafe")
	}
	if uint64(parentStat.Dev) != req.ExpectedParentDev || parentStat.Ino != req.ExpectedParentIno {
		return result, false, errors.New("/Volumes parent changed after authorization")
	}
	if fsType := unix.ByteSliceToString(parentFS.Fstypename[:]); fsType != "apfs" && fsType != "hfs" {
		return result, false, errors.New("/Volumes parent is not local")
	}
	if err := provisionACL(parent, false); err != nil {
		return result, false, err
	}
	result.ParentDev = uint64(parentStat.Dev)
	result.ParentIno = parentStat.Ino
	leafName := strings.TrimPrefix(req.Path, "/Volumes/")
	var before unix.Stat_t
	err = unix.Fstatat(parent, leafName, &before, unix.AT_SYMLINK_NOFOLLOW)
	if req.Mode == "create" {
		if err == nil {
			return result, false, errors.New("create target already exists")
		}
		if !errors.Is(err, unix.ENOENT) {
			return result, false, err
		}
	} else {
		if err != nil {
			return result, false, err
		}
		if before.Mode&unix.S_IFMT != unix.S_IFDIR || before.Uid != 0 {
			return result, false, errors.New("migration target must be root-owned directory")
		}
		if uint64(before.Dev) != req.ExpectedLeafDev || before.Ino != req.ExpectedLeafIno {
			return result, false, errors.New("migration target changed after authorization")
		}
	}
	effect := false
	if req.Mode == "create" {
		if err := unix.Mkdirat(parent, leafName, 0700); err != nil {
			return result, false, err
		}
		effect = true
	}
	leaf, err := unix.Openat(parent, leafName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return result, effect, err
	}
	defer unix.Close(leaf)
	var st, namedLeaf unix.Stat_t
	var leafFS unix.Statfs_t
	if err := unix.Fstat(leaf, &st); err != nil {
		return result, effect, err
	}
	result.LeafDev = uint64(st.Dev)
	result.LeafIno = st.Ino
	result.BeforeUID = st.Uid
	result.BeforeGID = st.Gid
	result.BeforeMode = uint32(st.Mode & 07777)
	if err := unix.Fstatat(parent, leafName, &namedLeaf, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return result, effect, err
	}
	if err := unix.Fstatfs(leaf, &leafFS); err != nil {
		return result, effect, err
	}
	if st.Dev != namedLeaf.Dev || st.Ino != namedLeaf.Ino || leafFS.Fsid != parentFS.Fsid || st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return result, effect, errors.New("provision leaf identity or filesystem changed")
	}
	if req.Mode == "migrate" && (st.Dev != before.Dev || st.Ino != before.Ino) {
		return result, effect, errors.New("migration leaf replaced")
	}
	if err := rootDirectoryEmpty(leaf); err != nil {
		return result, effect, err
	}
	if err := provisionACL(leaf, true); err != nil {
		return result, effect, err
	}
	if err := rootProvisionSnapshot(req); err != nil {
		return result, effect, err
	}
	if err := unix.Lstat("/Volumes", &namedParent); err != nil {
		return result, effect, err
	}
	if namedParent.Dev != parentStat.Dev || namedParent.Ino != parentStat.Ino {
		return result, effect, errors.New("/Volumes parent changed before mutation")
	}
	if err := unix.Fstatat(parent, leafName, &namedLeaf, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return result, effect, err
	}
	if err := unix.Fstat(leaf, &st); err != nil {
		return result, effect, err
	}
	if st.Dev != namedLeaf.Dev || st.Ino != namedLeaf.Ino || st.Uid != 0 {
		return result, effect, errors.New("provision leaf changed before mutation")
	}
	result.BeforeUID = st.Uid
	result.BeforeGID = st.Gid
	result.BeforeMode = uint32(st.Mode & 07777)
	// Every potentially mutating syscall follows all refusal checks. A failed
	// fchown may still have had an effect, so mark the operation uncertain.
	effect = true
	if err := unix.Fchown(leaf, int(req.UID), int(req.GID)); err != nil {
		return result, effect, err
	}
	if err := unix.Fchmod(leaf, 0700); err != nil {
		return result, effect, err
	}
	if err := unix.Fstat(leaf, &st); err != nil {
		return result, effect, err
	}
	if err := unix.Fstatat(parent, leafName, &namedLeaf, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return result, effect, err
	}
	if st.Dev != namedLeaf.Dev || st.Ino != namedLeaf.Ino || st.Uid != req.UID || st.Gid != req.GID || st.Mode&0777 != 0700 {
		return result, effect, errors.New("provision postcondition mismatch")
	}
	if err := provisionACL(leaf, true); err != nil {
		return result, effect, err
	}
	if err := rootDirectoryEmpty(leaf); err != nil {
		return result, effect, err
	}
	if err := unix.Fsync(leaf); err != nil {
		return result, effect, err
	}
	if err := unix.Fsync(parent); err != nil {
		return result, effect, err
	}
	if err := rootProvisionSnapshot(req); err != nil {
		return result, effect, err
	}
	if err := unix.Lstat("/Volumes", &namedParent); err != nil {
		return result, effect, err
	}
	if namedParent.Dev != parentStat.Dev || namedParent.Ino != parentStat.Ino {
		return result, effect, errors.New("/Volumes parent rebound during provision")
	}
	result.LeafDev = uint64(st.Dev)
	result.LeafIno = st.Ino
	result.AfterUID = st.Uid
	result.AfterGID = st.Gid
	result.AfterMode = uint32(st.Mode & 07777)
	if req.Mode == "create" {
		result.State = "created"
	} else {
		result.State = "migrated"
	}
	return result, effect, nil
}
