//go:build !linux

package nfs

import (
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"golang.org/x/sys/unix"
)

// chmodNoOpen changes the mode of a node that cannot be opened for reading (mode 0,
// or a socket): the node is lstat-checked to be the one pre named, then changed by
// path without following a symlink (fchmodat with AT_SYMLINK_NOFOLLOW is native on Darwin).
func chmodNoOpen(full string, pre EngineMetaAttr, mode uint32) error {
	var st unix.Stat_t
	if err := unix.Lstat(full, &st); err != nil {
		return err
	}
	if uint64(st.Ino) != pre.Ino || pre.Dev != 0 && uint64(st.Dev) != pre.Dev || fuseFileMode(uint32(st.Mode)).Type() != pre.Mode.Type() { //nolint:unconvert
		return syscall.ESTALE
	}
	if err := pin.FUSEIdentityCheckDev(uint64(st.Dev)); err != nil { //nolint:unconvert
		return err
	}
	return unix.Fchmodat(unix.AT_FDCWD, full, mode, unix.AT_SYMLINK_NOFOLLOW)
}
