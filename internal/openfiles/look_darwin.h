// The questions of look_darwin.go to libproc. They stand in a file of their own so that a test
// can run them on any system, with a libproc of its own (testdata/libproc).
//
// One rule holds for all of them: only ESRCH (no such program) and EBADF (no such
// descriptor) say that something is gone. After any other error the program can still have
// its file open, and the caller must not hear "closed".
//
// A file that macOS keeps secret (EPERM) in a program of Apple is told apart: see jm_secret.
#ifndef JM_LOOK_DARWIN_H
#define JM_LOOK_DARWIN_H

#include <sys/types.h>
#include <sys/fcntl.h>
#include <sys/proc_info.h>
#include <errno.h>
#include <libproc.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

struct jm_holder {
	int32_t  pid;
	int32_t  fd;
	uint64_t ino;
	int      secret; // macOS does not say which file it is (jm_secret); ino is 0
	char     name[32];
};

// jm_count is what a walk over one program counted: files are the descriptors that were
// looked at, missed those of which the kernel did not say what they are. err is the error of
// the last one of these, 0 when the list of descriptors was cut off.
struct jm_count {
	int  files;
	int  missed;
	int  err;
	char program[32];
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

static int jm_gone(int err) { return err == ESRCH || err == EBADF; }

// In libSystem; its header (sys/codesign.h) is not in the SDK.
int csops(pid_t pid, unsigned int ops, void *useraddr, size_t usersize);
#define JM_CS_OPS_STATUS      0
#define JM_CS_PLATFORM_BINARY 0x04000000u

// jm_apple: pid is a program of macOS itself. 0 also when the kernel does not say.
static int jm_apple(int pid) {
	uint32_t flags = 0;
	return csops(pid, JM_CS_OPS_STATUS, &flags, sizeof(flags)) == 0 && (flags & JM_CS_PLATFORM_BINARY) != 0;
}

// jm_secret: the refusal err of a descriptor of pid is that of a file which macOS keeps
// secret. Its agents have such files open on every Mac: the places a person was at, Screen
// Time. The kernel refuses them because of the file and of who asks (pid_vnodeinfo: vn_stat:
// mac_vnode_check_stat), not because of the program that has it open. So a file of the
// volume that this process was told about once is not refused in another program.
static int jm_secret(int err, int pid) { return err == EPERM && jm_apple(pid); }

// jm_pid_writers writes the descriptors of pid on the volume (v0, v1) that are open for
// writing to out, and those of secret files, and returns how many there are. It can be
// more than cap: then the caller comes again with more room. all: also read the programs
// of other users (root).
//
// PROC_PIDFDVNODEINFO makes the kernel read the attributes of the file (vn_stat), so the
// call can wait for a network volume, and it fails with the error of that volume.
static int jm_pid_writers(int pid, uint32_t me, int all, int32_t v0, int32_t v1,
                          struct jm_holder *out, int cap, struct jm_count *count, struct jm_scratch *s) {
	struct proc_bsdshortinfo who;
	errno = 0;
	if (proc_pidinfo(pid, PROC_PIDT_SHORTBSDINFO, 0, &who, sizeof(who)) != (int)sizeof(who)) {
		return jm_gone(errno) ? JM_GONE : JM_REFUSED;
	}
	if (!all && who.pbsi_uid != me) return JM_OTHER;
	strlcpy(count->program, who.pbsi_comm, sizeof(count->program));
	errno = 0;
	int need = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, NULL, 0);
	if (need <= 0) return errno == 0 ? 0 : jm_gone(errno) ? JM_GONE : JM_REFUSED;
	need += 32 * (int)sizeof(struct proc_fdinfo);
	int got = 0;
	for (int tries = 0; tries < 3; tries++) {
		if (need > s->cap) {
			struct proc_fdinfo *grown = realloc(s->fds, (size_t)need);
			if (grown == NULL) return JM_NO_MEMORY;
			s->fds = grown;
			s->cap = need;
		}
		errno = 0;
		got = proc_pidinfo(pid, PROC_PIDLISTFDS, 0, s->fds, s->cap);
		if (got <= 0) return errno == 0 ? 0 : jm_gone(errno) ? JM_GONE : JM_REFUSED;
		if (got + (int)sizeof(struct proc_fdinfo) <= s->cap) break;
		need = 2 * s->cap; // the list fills its room: there can be more
	}
	if (got + (int)sizeof(struct proc_fdinfo) > s->cap) count->missed++;
	int n = 0, nfds = got / (int)sizeof(struct proc_fdinfo);
	for (int i = 0; i < nfds; i++) {
		if (s->fds[i].proc_fdtype != PROX_FDTYPE_VNODE) continue;
		struct vnode_fdinfo v;
		errno = 0;
		if (proc_pidfdinfo(pid, s->fds[i].proc_fd, PROC_PIDFDVNODEINFO, &v, sizeof(v)) != (int)sizeof(v)) {
			int err = errno;
			if (jm_gone(err)) continue;
			if (!jm_secret(err, pid)) {
				count->missed++;
				count->err = err;
				continue;
			}
			if (n < cap) {
				memset(&out[n], 0, sizeof(out[n]));
				out[n].pid = pid;
				out[n].fd = s->fds[i].proc_fd;
				out[n].secret = 1;
				strlcpy(out[n].name, who.pbsi_comm, sizeof(out[n].name));
			}
			n++;
			continue;
		}
		count->files++;
		if (v.pvi.vi_fsid.val[0] != v0 || v.pvi.vi_fsid.val[1] != v1) continue;
		if (!(v.pfi.fi_openflags & FWRITE)) continue;
		if (n < cap) {
			out[n].pid = pid;
			out[n].fd = s->fds[i].proc_fd;
			out[n].ino = v.pvi.vi_stat.vst_ino;
			out[n].secret = 0;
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
		if (jm_gone(errno)) return 0; // the program or the descriptor is gone
		return errno == 0 ? -EIO : -errno;
	}
	return v.pvi.vi_fsid.val[0] == v0 && v.pvi.vi_fsid.val[1] == v1 && v.pvi.vi_stat.vst_ino == ino &&
	       (v.pfi.fi_openflags & FWRITE) ? 1 : 0;
}

#endif
