//go:build linux

package nfs

import "syscall"

// engineStatT is a as the *syscall.Stat_t every nfs caller of FileInfo.Sys reads.
func engineStatT(a EngineMetaAttr) *syscall.Stat_t {
	return &syscall.Stat_t{Dev: a.Dev, Ino: a.Ino, Nlink: uint64(a.Nlink), Mode: engineStMode(a.Mode), Uid: a.Uid, Gid: a.Gid,
		Size: a.Size, Atim: engineTimespec(a.Atime), Mtim: engineTimespec(a.Mtime), Ctim: engineTimespec(a.Ctime)}
}
