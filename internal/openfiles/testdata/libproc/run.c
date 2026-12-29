// Runs the questions of look_darwin.h against a program that has descriptor 5 open for writing
// on file 77 of volume (1,2) all the time. Each line of the output is one case: what the
// kernel does, what the walk over the program says, and what the short question says.
#include <stdio.h>
#include "look_darwin.h"

size_t jm_strlcpy(char *to, const char *from, size_t size) { return (size_t)snprintf(to, size, "%s", from); }

static int attr_err;  // the error of the attributes of the file
static int who_err;   // the error of the question who the program is
static int list_err;  // the error of its list of descriptors
static int list_len = 1;  // how many descriptors it has; the file is the last one
static int grows;     // its list is longer each time that it is asked for
static int apple;     // it is a program of Apple
static int csops_err; // the error of the question whether it is
static int refused_fd; // when set: the descriptor whose attributes fail, after descriptor 5

int proc_listallpids(void *buf, int size) { (void)buf; (void)size; return 1; }

int proc_pidinfo(int pid, int flavor, uint64_t arg, void *buf, int size) {
	(void)pid; (void)arg;
	const int one = sizeof(struct proc_fdinfo);
	if (flavor == PROC_PIDT_SHORTBSDINFO) {
		if (who_err) { errno = who_err; return 0; }
		struct proc_bsdshortinfo *who = buf;
		memset(who, 0, sizeof(*who));
		who->pbsi_uid = 501;
		strcpy(who->pbsi_comm, "export");
		return sizeof(*who);
	}
	if (list_err) { errno = list_err; return 0; }
	if (buf == NULL) return one; // it opened the rest after this answer
	int room = size / one, n = grows ? room : list_len < room ? list_len : room;
	struct proc_fdinfo *fds = buf;
	for (int i = 0; i < n; i++) {
		fds[i].proc_fdtype = PROX_FDTYPE_VNODE;
		fds[i].proc_fd = !grows && i == list_len - 1 ? 5 : 100 + i;
		if (refused_fd) fds[i].proc_fd = i == 0 ? 5 : refused_fd;
	}
	return n * one;
}

int proc_pidfdinfo(int pid, int fd, int flavor, void *buf, int size) {
	(void)pid; (void)flavor; (void)size;
	if (fd == (refused_fd ? refused_fd : 5) && attr_err) { errno = attr_err; return 0; }
	struct vnode_fdinfo *v = buf;
	memset(v, 0, sizeof(*v));
	v->pfi.fi_openflags = FWRITE;
	v->pvi.vi_stat.vst_ino = fd == 5 ? 77 : 1;
	v->pvi.vi_fsid.val[0] = fd == 5 ? 1 : 9;
	v->pvi.vi_fsid.val[1] = 2;
	return sizeof(*v);
}

int csops(pid_t pid, unsigned int ops, void *flags, size_t size) {
	(void)pid;
	if (csops_err) { errno = csops_err; return -1; }
	if (ops != 0 || size != sizeof(uint32_t)) { errno = EINVAL; return -1; }
	*(uint32_t *)flags = apple ? 0x26000201 : 0x22000201; // as a Mac says them: with and without the bit
	return 0;
}

static void say(const char *what) {
	struct jm_holder out[4];
	memset(out, 0xff, sizeof(out)); // the caller uses its room again for each program
	struct jm_count count = {0};
	struct jm_scratch s = {0};
	int n = jm_pid_writers(9, 501, 0, 1, 2, out, 4, &count, &s);
	int writers = n < 0 ? n : 0, skipped = 0;
	for (int i = 0; i < n && i < 4; i++) {
		if (out[i].secret) skipped++;
		else writers++;
	}
	printf("%s: writers %d skipped %d missed %d err %d holds %d\n", what, writers, skipped, count.missed, count.err, jm_holds(9, 5, 77, 1, 2));
	free(s.fds);
}

int main(void) {
	struct { const char *what; int err; } errs[] = {
		{"answered", 0}, {"EIO", EIO}, {"ESTALE", ESTALE}, {"ENOSPC", ENOSPC}, {"EACCES", EACCES}, {"EINTR", EINTR},
		{"EPERM", EPERM}, {"ENOENT", ENOENT}, {"EBADF", EBADF}, {"ESRCH", ESRCH}};
	char line[64];
	for (unsigned i = 0; i < sizeof(errs) / sizeof(*errs); i++) {
		snprintf(line, sizeof(line), "attributes %s", errs[i].what);
		attr_err = errs[i].err;
		say(line);
		attr_err = 0;
		if (errs[i].err == 0) continue;
		snprintf(line, sizeof(line), "program %s", errs[i].what);
		who_err = errs[i].err;
		say(line);
		who_err = 0;
		snprintf(line, sizeof(line), "list %s", errs[i].what);
		list_err = errs[i].err;
		say(line);
		list_err = 0;
	}
	apple = 1;
	for (unsigned i = 1; i < sizeof(errs) / sizeof(*errs); i++) { // only EPERM is a secret file
		snprintf(line, sizeof(line), "apple attributes %s", errs[i].what);
		attr_err = errs[i].err;
		say(line);
	}
	attr_err = EPERM;
	refused_fd = 6; // the program has the file open, and a secret one after it
	list_len = 2;
	say("apple writer and secret");
	refused_fd = 0;
	list_len = 1;
	say("apple secret");
	list_len = 2; // the first one is another file, which is described
	say("apple secret and another");
	list_len = 1;
	csops_err = ESRCH;
	say("apple unknown");
	csops_err = 0;
	attr_err = EIO;
	say("apple silent");
	attr_err = 0;
	list_err = EPERM;
	say("apple list");
	list_err = 0;
	apple = 0;
	list_len = 100; // more than there was room for at first
	say("a list that grew");
	grows = 1;
	say("a list that always fills its room");
	return 0;
}
