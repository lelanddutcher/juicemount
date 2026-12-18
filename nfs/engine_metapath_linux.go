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

// setNlink stores v in st_nlink, which is uint64 on linux/amd64 but uint32 on
// linux/arm64 (and most other Linux ports).
func setNlink[T uint32 | uint64](p *T, v uint32) { *p = T(v) }
