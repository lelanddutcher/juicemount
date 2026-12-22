package main

import "syscall"

// allowTrace lets the lab attach strace to this process on systems that allow
// it only for a parent.
func allowTrace() {
	const setPtracer = 0x59616d61
	_, _, _ = syscall.RawSyscall(syscall.SYS_PRCTL, setPtracer, ^uintptr(0), 0)
}
