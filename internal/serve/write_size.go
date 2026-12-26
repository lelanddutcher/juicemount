package serve

import "encoding/binary"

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
// Some clusters are in use all the time, for example by the network driver, so what counts
// is their number and the WRITEs together:
//
//	in use at the most     files with a standstill of 19 to 30 s
//	 53 % of the clusters   0 of 50  (128 KB, 7 GB of memory, 3 % in use at rest)
//	 78 %                   0 of 12  (192 KB, the same Mac)
//	 79 %                   4 in two copies (128 KB, 8 GB, 40 % in use at rest)
//	100 % and more         19 of 58  (256 KB and 1 MB)
//
// So all WRITEs together get at most half of the clusters, and stay below 60 % with those
// in use. The rest is for the other programs and for our own uploads, which take from the
// same store. In numbers and not in shares, others need about 24 MB: an upload over a slow
// link had 15 MB on its way. A Mac with much memory has that beside WRITEs of 1 MB, too.

const (
	macWritesAtOnce  = 128 // vfs.generic.nfs.client.max_async_writes
	leastWriteSize   = 64 << 10
	defaultWriteSize = 128 << 10 // when the number of buffers is not known
	maxWriteSize     = 1 << 20
	clusterSize      = 16 << 10
	leftForOthers    = 24 << 20
)

// writeSizeFor is the size for a Mac with pool bytes of network buffers, a power of two.
// A third of the pool is in clusters of 16 KB, and inUse bytes of that third are taken
// before the first WRITE.
func writeSizeFor(pool, inUse uint64) int {
	if pool == 0 {
		return defaultWriteSize
	}
	clusters := pool / 3
	room := clusters / 2
	if most := clusters / 5 * 3; most < inUse+room {
		room = max(most, inUse) - inUse
	}
	if taken := inUse + leftForOthers; clusters > taken {
		room = max(room, clusters-taken)
	}
	size := maxWriteSize
	for size > leastWriteSize && uint64(size)*macWritesAtOnce > room {
		size /= 2
	}
	return size
}

// clustersInUse reads the bytes of the 16 KB clusters in use from kern.ipc.mb_stat
// (mb_stat_t in Apple's bsd/sys/mbuf.h), as netstat -m counts them: those that were handed
// out, without those that lie in the store of small buffers joined with a cluster. 0: not
// known.
func clustersInUse(stat []byte) uint64 {
	const head, class = 8, 136 // of a 64-bit program
	if len(stat) < head {
		return 0
	}
	var out, all, joinedFree uint32
	for n := binary.LittleEndian.Uint32(stat); n > 0 && len(stat) >= head+class; n-- {
		c := stat[head : head+class]
		size, total, active := binary.LittleEndian.Uint32(c[16:]), binary.LittleEndian.Uint32(c[20:]), binary.LittleEndian.Uint32(c[24:])
		switch {
		case active > total: // the kernel does not write all numbers at once
		case size == clusterSize:
			out, all = active, total
		case size > clusterSize && size < clusterSize+2048:
			joinedFree = total - active
		}
		stat = stat[class:]
	}
	if out > all || out < joinedFree {
		return 0
	}
	return uint64(out-joinedFree) * clusterSize
}
