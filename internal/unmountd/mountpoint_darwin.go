//go:build darwin

package unmountd

import (
	"errors"
	"os/user"
	"strconv"

	"github.com/lelanddutcher/juicemount/internal/dirsafety"
	"golang.org/x/sys/unix"
)

// DefaultMountpointConfig is production: /Volumes, owned by root, the shared
// ACL rule (which refuses everything in a build without cgo).
func DefaultMountpointConfig() *MountpointConfig {
	return &MountpointConfig{Parent: "/Volumes", ParentOwner: 0, ACL: dirsafety.ACL, PrimaryGID: primaryGID, LocalFS: localFS}
}

func primaryGID(uid uint32) (uint32, error) {
	u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil {
		return 0, err
	}
	gid, err := strconv.ParseUint(u.Gid, 10, 32)
	return uint32(gid), err
}

func localFS(fd int) ([2]int32, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return [2]int32{}, err
	}
	if !localTypes[unix.ByteSliceToString(fs.Fstypename[:])] {
		return [2]int32{}, errors.New("not a local filesystem")
	}
	return fs.Fsid.Val, nil
}
