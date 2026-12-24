package serve

// THE SIZE OF ONE WRITE.
//
// macOS sends up to 128 WRITEs of a mount at once, and keeps the bytes of each one in the
// kernel's network buffers until the server has taken them. "Come again later" does not
// count: the bytes stay. All programs of the Mac share these buffers, and a large WRITE
// may use one third of them (the clusters of 16 KB). With 1 MB for each WRITE that third
// was full on a Mac with little memory, and what needs one then waits in the kernel. A
// plain copy of 500 MB ran at 5 MB/s there or stopped (test/volume-wait, on macOS 26 with
// 7 GB).
//
// So all WRITEs together get at most three quarters of that third, a quarter of all
// buffers. At that size the same Mac copied at full speed, also beside a file that waits.

const (
	macWritesAtOnce = 128 // vfs.generic.nfs.client.max_async_writes
	minWriteSize    = 128 << 10
	maxWriteSize    = 1 << 20
)

// writeSizeFor is the size for a Mac with pool bytes of network buffers, a power of two.
func writeSizeFor(pool uint64) int {
	size := maxWriteSize
	for size > minWriteSize && uint64(size)*macWritesAtOnce > pool/4 {
		size /= 2
	}
	return size
}
