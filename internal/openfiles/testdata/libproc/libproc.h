// A stand-in for the libproc of macOS: what look_darwin.h needs of it.
#pragma once
#include <stdint.h>
int proc_listallpids(void *buf, int size);
int proc_pidinfo(int pid, int flavor, uint64_t arg, void *buf, int size);
int proc_pidfdinfo(int pid, int fd, int flavor, void *buf, int size);
#ifndef __APPLE__
size_t jm_strlcpy(char *to, const char *from, size_t size);
#define strlcpy jm_strlcpy
#endif
