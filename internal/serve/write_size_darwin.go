package serve

import (
	"time"

	"golang.org/x/sys/unix"
)

// networkBuffers is how many bytes the kernel's network buffers may have (0: not known),
// and how many bytes of the large ones are in use when nothing happens. A copy can run at
// this moment, so the smallest of a few looks counts.
func networkBuffers() (pool, inUse uint64) {
	clusters, err := unix.SysctlUint32("kern.ipc.nmbclusters")
	if err != nil {
		return 0, 0
	}
	for i := range 4 {
		if i > 0 {
			time.Sleep(25 * time.Millisecond)
		}
		stat, err := unix.SysctlRaw("kern.ipc.mb_stat")
		if err != nil {
			break
		}
		if now := clustersInUse(stat); i == 0 || now < inUse {
			inUse = now
		}
	}
	return uint64(clusters) * 2048, inUse
}
