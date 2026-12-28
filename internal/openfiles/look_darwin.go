//go:build darwin && cgo

package openfiles

/*
#cgo CFLAGS: -mmacosx-version-min=26.0
#cgo LDFLAGS: -mmacosx-version-min=26.0
#include "look_darwin.h"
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

// listPIDs returns the programs that run now. all is false when there can be more of them than the kernel had room for.
func listPIDs() (pids []C.int, all bool, err error) {
	n := int(C.jm_list_pids(nil, 0))
	if n <= 0 {
		return nil, false, errors.New("openfiles: the kernel does not list its programs")
	}
	for range 3 {
		buf := make([]C.int, n+64)
		got := int(C.jm_list_pids(&buf[0], C.int(len(buf))))
		if got <= 0 {
			return nil, false, errors.New("openfiles: the kernel does not list its programs")
		}
		if got < len(buf) {
			return buf[:got], true, nil
		}
		pids, n = buf, 2*len(buf)
	}
	return pids, false, nil
}

// running lists every program, also those that are closing their files at their end, and those
// whose parent has not taken note of it (proc_listpids: allproc, then zombproc).
func running() (map[int32]struct{}, error) {
	pids, all, err := listPIDs()
	if err != nil {
		return nil, err
	}
	if !all {
		return nil, errors.New("openfiles: the list of programs was cut off")
	}
	there := make(map[int32]struct{}, len(pids))
	for _, pid := range pids {
		there[int32(pid)] = struct{}{}
	}
	return there, nil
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
		pids, allPIDs, err := listPIDs()
		if err != nil {
			look.Took = time.Since(look.Began)
			return look, err
		}
		whole = whole && allPIDs
		fresh := 0
		for _, pid := range pids {
			if _, done := walked[pid]; done || pid <= 0 {
				continue
			}
			walked[pid] = struct{}{}
			fresh++
			var count C.struct_jm_count
			walk := func() int {
				count = C.struct_jm_count{}
				return int(C.jm_pid_writers(pid, C.uint32_t(me), boolInt(all), C.int32_t(v.FSID[0]), C.int32_t(v.FSID[1]),
					&out[0], C.int(len(out)), &count, &scratch))
			}
			n := walk()
			if n > len(out) { // more than there was room for: once more, with room
				out = make([]C.struct_jm_holder, n+64)
				n = walk()
			}
			look.Files += int(count.files)
			if count.missed != 0 {
				look.Missed += int(count.missed)
				look.MissedBy, look.MissedErr = C.GoString(&count.program[0]), "the list of its open files was cut off"
				if count.err != 0 {
					look.MissedErr = syscall.Errno(count.err).Error()
				}
				whole = false
			}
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
					holder := Holder{PID: int32(h.pid), FD: int32(h.fd), File: uint64(h.ino), Program: C.GoString(&h.name[0])}
					if h.secret != 0 {
						look.Skipped = append(look.Skipped, holder)
					} else {
						look.Writers = append(look.Writers, holder)
					}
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
