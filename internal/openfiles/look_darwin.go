//go:build darwin && cgo

package openfiles

/*
#cgo CFLAGS: -mmacosx-version-min=26.0
#cgo LDFLAGS: -mmacosx-version-min=26.0
#include <sys/types.h>
#include <sys/fcntl.h>
#include <sys/proc_info.h>
#include <errno.h>
#include <libproc.h>
#include <stdlib.h>
#include <string.h>

struct jm_holder {
	int32_t  pid;
	int32_t  fd;
	uint64_t ino;
	char     name[32];
};

// jm_scratch is the list of descriptors of one program. It grows, and one walk uses it for
// every program.
struct jm_scratch {
	struct proc_fdinfo *fds;
	int                 cap; // in bytes
};

static int jm_list_pids(int *buf, int cap) {
	return proc_listallpids(buf, cap * (int)sizeof(int));
}

enum { JM_GONE = -1, JM_REFUSED = -2, JM_OTHER = -3, JM_NO_MEMORY = -4 };

// jm_pid_writers writes the descriptors of pid on the volume (v0, v1) that are open for
// writing to out, and returns how many there are. It can be more than cap: then the
// caller comes again with more room. all: also read the programs of other users (root).
// files counts the descriptors that were looked at.
//
// PROC_PIDFDVNODEINFO makes the kernel read the attributes of the file (vn_stat), so the
// call can wait for a network volume.
static int jm_pid_writers(int pid, uint32_t me, int all, int32_t v0, int32_t v1,
                          struct jm_holder *out, int cap, int *files, struct jm_scratch *s) {
	struct proc_bsdshortinfo who;
	if (proc_pidinfo(pid, PROC_PIDT_SHORTBSDINFO, 0, &who, sizeof(who)) != (int)sizeof(who)) return JM_GONE;
	if (!all && who.pbsi_uid != me) return JM_OTHER;
	int need = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, NULL, 0);
	if (need <= 0) return errno == EPERM ? JM_REFUSED : JM_GONE;
	need += 32 * (int)sizeof(struct proc_fdinfo);
	if (need > s->cap) {
		struct proc_fdinfo *grown = realloc(s->fds, (size_t)need);
		if (grown == NULL) return JM_NO_MEMORY;
		s->fds = grown;
		s->cap = need;
	}
	int got = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, s->fds, s->cap);
	if (got <= 0) return errno == EPERM ? JM_REFUSED : JM_GONE;
	int n = 0, nfds = got / (int)sizeof(struct proc_fdinfo);
	for (int i = 0; i < nfds; i++) {
		if (s->fds[i].proc_fdtype != PROX_FDTYPE_VNODE) continue;
		struct vnode_fdinfo v;
		if (proc_pidfdinfo(pid, s->fds[i].proc_fd, PROC_PIDFDVNODEINFO, &v, sizeof(v)) != (int)sizeof(v)) continue;
		(*files)++;
		if (v.pvi.vi_fsid.val[0] != v0 || v.pvi.vi_fsid.val[1] != v1) continue;
		if (!(v.pfi.fi_openflags & FWRITE)) continue;
		if (n < cap) {
			out[n].pid = pid;
			out[n].fd = s->fds[i].proc_fd;
			out[n].ino = v.pvi.vi_stat.vst_ino;
			strlcpy(out[n].name, who.pbsi_comm, sizeof(out[n].name));
		}
		n++;
	}
	return n;
}

// jm_holds: 1 when descriptor fd of pid is open for writing on file ino of the volume,
// 0 when it is not, and -errno when the kernel does not say.
static int jm_holds(int pid, int fd, uint64_t ino, int32_t v0, int32_t v1) {
	struct vnode_fdinfo v;
	errno = 0;
	if (proc_pidfdinfo(pid, fd, PROC_PIDFDVNODEINFO, &v, sizeof(v)) != (int)sizeof(v)) {
		return errno == EPERM ? -EPERM : 0; // the program or the descriptor is gone, or it is no file
	}
	return v.pvi.vi_fsid.val[0] == v0 && v.pvi.vi_fsid.val[1] == v1 && v.pvi.vi_stat.vst_ino == ino &&
	       (v.pfi.fi_openflags & FWRITE) ? 1 : 0;
}
*/
import "C"

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// listPIDs returns the programs that run now.
func listPIDs() ([]C.int, error) {
	n := int(C.jm_list_pids(nil, 0))
	if n <= 0 {
		return nil, errors.New("openfiles: the kernel does not list its programs")
	}
	buf := make([]C.int, n+64)
	got := int(C.jm_list_pids(&buf[0], C.int(len(buf))))
	if got <= 0 {
		return nil, errors.New("openfiles: the kernel does not list its programs")
	}
	return buf[:min(got, len(buf))], nil
}

// Writers walks over the programs once.
//
// The walk is not one moment. A program that begins while it runs is read at its end, and
// that is done up to three times, so that a child which inherits a descriptor is not
// missed when its parent closes its own. A descriptor that one program hands to another
// through a socket can still be missed.
func Writers(v Volume) (Look, error) {
	look := Look{Began: time.Now()}
	if !mounted(v.FSID) {
		return look, ErrNoVolume
	}
	me, all := uint32(os.Geteuid()), os.Geteuid() == 0
	var scratch C.struct_jm_scratch
	defer func() { C.free(unsafe.Pointer(scratch.fds)) }()
	out := make([]C.struct_jm_holder, 64)
	walked := make(map[C.int]struct{})
	whole := true
	for round := 0; round < 3; round++ {
		pids, err := listPIDs()
		if err != nil {
			look.Took = time.Since(look.Began)
			return look, err
		}
		fresh := 0
		for _, pid := range pids {
			if _, done := walked[pid]; done || pid <= 0 {
				continue
			}
			walked[pid] = struct{}{}
			fresh++
			var files C.int
			n := int(C.jm_pid_writers(pid, C.uint32_t(me), boolInt(all), C.int32_t(v.FSID[0]), C.int32_t(v.FSID[1]),
				&out[0], C.int(len(out)), &files, &scratch))
			if n > len(out) { // more than there was room for: once more, with room
				out = make([]C.struct_jm_holder, n+64)
				files = 0
				n = int(C.jm_pid_writers(pid, C.uint32_t(me), boolInt(all), C.int32_t(v.FSID[0]), C.int32_t(v.FSID[1]),
					&out[0], C.int(len(out)), &files, &scratch))
			}
			look.Files += int(files)
			switch {
			case n == C.JM_GONE:
			case n == C.JM_OTHER:
				look.Others++
			case n == C.JM_REFUSED:
				look.Refused++
				whole = false
			case n < 0 || n > len(out):
				whole = false
			default:
				look.Programs++
				for _, h := range out[:n] {
					look.Writers = append(look.Writers, Holder{PID: int32(h.pid), FD: int32(h.fd), File: uint64(h.ino), Program: C.GoString(&h.name[0])})
				}
			}
		}
		if fresh == 0 {
			look.Whole = whole
			break
		}
	}
	look.Took = time.Since(look.Began)
	// A volume that went away in the middle took the open files of its programs along,
	// by force or not. "Nobody" would then say nothing about a close.
	if !mounted(v.FSID) {
		return look, ErrNoVolume
	}
	return look, nil
}

// mounted reports whether the kernel's list of mounts has the volume.
func mounted(fsid [2]int32) bool {
	if fsid == [2]int32{} {
		return false
	}
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil || n <= 0 {
		return false
	}
	rows := make([]unix.Statfs_t, n+16)
	if n, err = unix.Getfsstat(rows, unix.MNT_NOWAIT); err != nil {
		return false
	}
	for _, row := range rows[:min(n, len(rows))] {
		if row.Fsid.Val == fsid {
			return true
		}
	}
	return false
}

// MountedAt names the volume that is mounted at exactly path.
func MountedAt(path string) (Volume, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return Volume{}, err
	}
	if at := unix.ByteSliceToString(st.Mntonname[:]); at != path {
		return Volume{}, ErrNoVolume
	}
	return Volume{FSID: st.Fsid.Val, Path: path}, nil
}

// Holds reports whether the descriptor of h is still open for writing on its file.
func Holds(v Volume, h Holder) (bool, error) {
	switch r := int(C.jm_holds(C.int(h.PID), C.int(h.FD), C.uint64_t(h.File), C.int32_t(v.FSID[0]), C.int32_t(v.FSID[1]))); {
	case r < 0:
		return false, fmt.Errorf("openfiles: program %d: %w", h.PID, syscall.Errno(-r))
	default:
		return r == 1, nil
	}
}

// VolumeAt names the volume that holds path. It asks the file system, so it is for a path
// that answers: a test, or a mount that was made a moment ago.
func VolumeAt(path string) (Volume, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return Volume{}, err
	}
	return Volume{FSID: st.Fsid.Val, Path: path}, nil
}

func boolInt(b bool) C.int {
	if b {
		return 1
	}
	return 0
}
