#pragma once
#include <stdint.h>
#define PROC_PIDT_SHORTBSDINFO 13
#define PROC_PIDLISTFDS 1
#define PROC_PIDFDVNODEINFO 1
#define PROX_FDTYPE_VNODE 1
struct proc_bsdshortinfo { uint32_t pbsi_uid; char pbsi_comm[17]; };
struct proc_fdinfo { int32_t proc_fd; uint32_t proc_fdtype; };
struct vnode_fdinfo {
	struct { uint32_t fi_openflags; } pfi;
	struct { struct { uint64_t vst_ino; } vi_stat; struct { int32_t val[2]; } vi_fsid; } pvi;
};
