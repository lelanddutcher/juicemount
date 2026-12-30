//go:build darwin

package nfs

import "syscall"

// engineStatT is a as the *syscall.Stat_t every nfs caller of FileInfo.Sys reads.
func engineStatT(a EngineMetaAttr) *syscall.Stat_t {
	return &syscall.Stat_t{Dev: int32(a.Dev), Ino: a.Ino, Nlink: clampU16(a.Nlink), Mode: uint16(engineStMode(a.Mode)), Uid: a.Uid, Gid: a.Gid, //nolint:gosec // st_dev and st_nlink are narrower on Darwin
		Size: a.Size, Atimespec: engineTimespec(a.Atime), Mtimespec: engineTimespec(a.Mtime), Ctimespec: engineTimespec(a.Ctime)}
}

func statCtimeNs(st *syscall.Stat_t) int64 { return st.Ctimespec.Nano() }
