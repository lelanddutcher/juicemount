//go:build darwin && cgo

package mounttable

/*
#cgo CFLAGS: -mmacosx-version-min=26.0
#cgo LDFLAGS: -mmacosx-version-min=26.0
#include <sys/param.h>
#include <sys/mount.h>
#include <sys/sysctl.h>
#include <arpa/inet.h>
#include <errno.h>
#include <string.h>

// NFS_MOUNTINFO of <nfs/nfs.h>.
#define JM_NFS_MOUNTINFO 6

// The buffer goes in with the fsid in its first two words, in network order, and
// comes back with the answer. *len is the size of the whole answer, which can be
// larger than the buffer (ENOMEM).
static int jm_nfs_mountinfo(int32_t v0, int32_t v1, void *buf, size_t *len) {
	struct vfsconf vfc;
	if (getvfsbyname("nfs", &vfc) != 0) return errno;
	int name[3] = { CTL_VFS, vfc.vfc_typenum, JM_NFS_MOUNTINFO };
	uint32_t id[2] = { htonl((uint32_t)v0), htonl((uint32_t)v1) };
	memcpy(buf, id, sizeof(id));
	if (sysctl(name, 3, buf, len, NULL, 0) != 0) return errno;
	return 0;
}
*/
import "C"

import (
	"errors"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// CaptureNFSState is for the mount-probe program only, like CaptureSnapshot.
func CaptureNFSState(fsid [2]int32) (NFSState, error) {
	boot, err := unix.Sysctl("kern.bootsessionuuid")
	if err != nil {
		return NFSState{}, err
	}
	if boot = strings.TrimSpace(strings.Trim(boot, "\x00")); boot == "" {
		return NFSState{}, errors.New("empty boot session UUID")
	}
	buf := make([]byte, 64<<10)
	n := C.size_t(len(buf))
	if e := C.jm_nfs_mountinfo(C.int32_t(fsid[0]), C.int32_t(fsid[1]), unsafe.Pointer(&buf[0]), &n); e != 0 {
		return NFSState{}, syscall.Errno(e)
	}
	if int(n) > len(buf) {
		return NFSState{}, syscall.ENOMEM
	}
	s := NFSState{Version: snapshotVersion, BootID: boot, FSID: fsid}
	s.Dead, s.Waiting, err = parseNFSMountInfo(buf[:n])
	return s, err
}
