package serve

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

// The network buffers that macOS has for each size of its memory (mbuf_default_ncl in
// Apple's bsd/kern/uipc_mbuf.c).
func TestTheWritesOfAMountLeaveNetworkBuffersForTheMac(t *testing.T) {
	const mb, cl = 1 << 20, clusterSize
	for _, tc := range []struct {
		memory      string
		pool, inUse uint64
		want        int
	}{
		{"not known", 0, 0, 128 << 10},
		{"7 GB", 96 * mb, 60 * cl, 128 << 10},
		{"8 GB", 128 * mb, 0, 128 << 10},
		{"8 GB, a driver holds many", 128 * mb, 1100 * cl, 64 << 10},
		{"8 GB, nearly all in use", 128 * mb, 2700 * cl, 64 << 10},
		{"16 GB", 256 * mb, 60 * cl, 256 << 10},
		{"16 GB, a driver holds many", 256 * mb, 1100 * cl, 256 << 10},
		{"32 GB and more", 512 * mb, 14 * cl, 1 << 20},
		{"32 GB and more, a driver holds many", 512 * mb, 1300 * cl, 512 << 10},
		{"set by hand", 2048 * mb, 0, 1 << 20},
	} {
		got := writeSizeFor(tc.pool, tc.inUse)
		if got != tc.want {
			t.Errorf("%s: %d KB, want %d KB", tc.memory, got>>10, tc.want>>10)
		}
		all, clusters := uint64(got)*macWritesAtOnce, tc.pool/3
		small, others := all <= clusters/2 && all+tc.inUse <= clusters*3/5, all+tc.inUse+24*mb <= clusters
		if tc.pool != 0 && got > leastWriteSize && !small && !others {
			t.Errorf("%s: the WRITEs can take %d MB of the %d MB in large clusters, and %d MB are in use", tc.memory, all/mb, clusters/mb, tc.inUse/mb)
		}
	}
	if opts, want := NFSMountOpts("11049"), fmt.Sprintf("rsize=1048576,wsize=%d,dsize=1048576", writeSizeFor(networkBuffers())); !strings.Contains(opts, want) {
		t.Errorf("the mount options are %s, want %s", opts, want)
	}
}

func TestClustersInUse(t *testing.T) {
	class := func(size, total, active uint32) []byte {
		c := make([]byte, 136)
		for at, v := range map[int]uint32{16: size, 20: total, 24: active, 80: total / 2} {
			binary.LittleEndian.PutUint32(c[at:], v)
		}
		return c
	}
	stat := func(n uint32, classes ...[]byte) []byte {
		out := binary.LittleEndian.AppendUint32(nil, n)
		out = append(out, 0, 0, 0, 0)
		for _, c := range classes {
			out = append(out, c...)
		}
		return out
	}
	small, large := class(2048, 1000, 200), class(clusterSize, 2731, 1108)
	for name, tc := range map[string]struct {
		stat []byte
		want uint64
	}{
		"nothing":                    {nil, 0},
		"no large clusters":          {stat(1, small), 0},
		"cut off":                    {stat(2, small, large[:100]), 0},
		"more than it holds":         {stat(9, small), 0},
		"more out than there are":    {stat(1, class(clusterSize, 10, 11)), 0},
		"all in use":                 {stat(2, small, large), 1108 * clusterSize},
		"8 of them lie in the store": {stat(3, small, large, class(clusterSize+256, 40, 32)), 1100 * clusterSize},
		"more in the store than out": {stat(2, class(clusterSize, 2731, 5), class(clusterSize+256, 40, 0)), 0},
	} {
		if got := clustersInUse(tc.stat); got != tc.want {
			t.Errorf("%s: %d, want %d", name, got/clusterSize, tc.want/clusterSize)
		}
	}
}
