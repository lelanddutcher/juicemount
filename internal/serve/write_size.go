package serve

// THE SIZE OF ONE WRITE.
//
// macOS sends up to 128 WRITEs of a mount at once, and keeps the bytes of each one in the
// kernel's network buffers until the server has taken them. "Come again later" does not
// count: the bytes stay. All programs of the Mac share these buffers, and a large WRITE
// may use one third of them (the clusters of 16 KB). When that third is used up, the
// program that writes sleeps in the kernel until a cluster comes back, without a time
// limit (mbuf_getcluster), and macOS can miss that moment: the program then slept for 19
// to 30 s with 88 to 98 % of the clusters free again.
//
// How often that happened (test/volume-wait/standstill.py, on macOS 26):
//
//	all WRITEs together    files with a standstill of 19 to 30 s
//	 50 % of the clusters   0 of 32  (128 KB, 7 GB of memory)
//	 75 %                   3 of 24  (256 KB, 8 GB)
//	100 %                  14 of 32  (256 KB, 7 GB)
//	400 %                   2 of 2   (1 MB, 7 GB)
//
// So all WRITEs together get at most half of the clusters. The rest is for the other
// programs and for our own uploads, which take from the same store.

const (
	macWritesAtOnce = 128 // vfs.generic.nfs.client.max_async_writes
	minWriteSize    = 128 << 10
	maxWriteSize    = 1 << 20
)

// writeSizeFor is the size for a Mac with pool bytes of network buffers, a power of two.
// A third of the pool is in clusters of 16 KB.
func writeSizeFor(pool uint64) int {
	size := maxWriteSize
	for size > minWriteSize && uint64(size)*macWritesAtOnce > pool/3/2 {
		size /= 2
	}
	return size
}
