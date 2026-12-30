//go:build linux

package nfs

import "syscall"

// engineStatT is a as the *syscall.Stat_t every nfs caller of FileInfo.Sys reads.
func engineStatT(a EngineMetaAttr) *syscall.Stat_t {
	st := &syscall.Stat_t{Dev: a.Dev, Ino: a.Ino, Mode: engineStMode(a.Mode), Uid: a.Uid, Gid: a.Gid,
		Size: a.Size, Atim: engineTimespec(a.Atime), Mtim: engineTimespec(a.Mtime), Ctim: engineTimespec(a.Ctime)}
	setNlink(&st.Nlink, a.Nlink)
	return st
}

// setNlink stores n in a Stat_t link count, which is 64-bit on linux/amd64 and
// 32-bit on linux/arm64.
func setNlink[T uint32 | uint64](dst *T, n uint32) { *dst = T(n) }

func statCtimeNs(st *syscall.Stat_t) int64 { return st.Ctim.Nano() }
