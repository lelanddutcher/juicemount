package serve

// THE SIZE OF ONE WRITE.
//
// macOS sends up to 128 WRITEs of a mount at once, and keeps the bytes of each one in the
// kernel's network buffers until the server has taken them. "Come again later" does not
// count: the bytes stay. All programs of the Mac share these buffers, and a large WRITE
// may use one third of them (the clusters of 16 KB). When macOS has handed out the last
// one, the program that writes sleeps in the kernel without a time limit
// (mbuf_getcluster), and the clusters that come back do not wake it: they go into the
// store of a processor first. It slept for 19 to 30 s with 60 to 98 % of the clusters free
// again, until macOS cleaned those stores.
//
// How often that happened (test/volume-wait/standstill.py and copies of 3 GB, macOS 26).
// Some clusters are in use all the time, so what counts is their number and the WRITEs
// together:
//
//	in use at the most     files with a standstill of 19 to 30 s
//	 53 % of the clusters   0 of 50  (128 KB, 7 GB of memory, 3 % in use at rest)
//	 78 %                   0 of 12  (192 KB, the same Mac)
//	 79 %                   4 in two copies (128 KB, 8 GB, 40 % in use at rest)
//	100 % and more         19 of 58  (256 KB and 1 MB)
//
// Two others take from the same store, so all WRITEs together leave 42 MB:
//   - What is in use all the time climbs while the Mac receives much data from the network,
//     and stays. A virtual Mac with 8 GB had 192 clusters after its start, then 560, 972 and
//     1,100. So a look at the moment of the mount protects nobody. (A Mac with 256 GB keeps
//     14.)
//   - An upload over a slow link had 15 MB on its way, and there are other programs.
//
// With 7 and 8 GB no size leaves that much. 64 KB leave 24 and 35 MB there. With what is in
// use at rest that makes 28 and 59 % at the most, below the 78 % at which nothing stood
// still. Smaller WRITEs would cost each copy more than that is worth.

const (
	macWritesAtOnce  = 128 // vfs.generic.nfs.client.max_async_writes
	leastWriteSize   = 64 << 10
	defaultWriteSize = 128 << 10 // when the number of buffers is not known
	maxWriteSize     = 1 << 20
	leftForOthers    = 42 << 20
)

// writeSizeFor is the size for a Mac with pool bytes of network buffers, a power of two.
// A third of the pool is in clusters of 16 KB.
func writeSizeFor(pool uint64) int {
	if pool == 0 {
		return defaultWriteSize
	}
	size := maxWriteSize
	for size > leastWriteSize && uint64(size)*macWritesAtOnce+leftForOthers > pool/3 {
		size /= 2
	}
	return size
}
