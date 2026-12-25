//go:build linux

package nfs

import (
	"strconv"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"golang.org/x/sys/unix"
)

// chmodNoOpen changes the mode of a node that cannot be opened for reading (mode 0,
// or a socket). The node is held by an O_PATH descriptor, checked to be the one pre
// named, and changed through /proc/self/fd, which every Linux since 3.x honours
// (fchmodat2 needs 6.6 and a permissive seccomp policy).
func chmodNoOpen(full string, pre EngineMetaAttr, mode uint32) error {
	fd, err := unix.Open(full, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if uint64(st.Ino) != pre.Ino || pre.Dev != 0 && uint64(st.Dev) != pre.Dev || fuseFileMode(uint32(st.Mode)).Type() != pre.Mode.Type() { //nolint:unconvert
		return syscall.ESTALE
	}
	if err := pin.FUSEIdentityCheckDev(uint64(st.Dev)); err != nil { //nolint:unconvert
		return err
	}
	return unix.Fchmodat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd), mode, 0)
}
