package serve

import "golang.org/x/sys/unix"

// networkBuffers is how many bytes the kernel's network buffers may have. 0: not known.
func networkBuffers() uint64 {
	clusters, err := unix.SysctlUint32("kern.ipc.nmbclusters")
	if err != nil {
		return 0
	}
	return uint64(clusters) * 2048
}
