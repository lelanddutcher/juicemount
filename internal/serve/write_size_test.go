package serve

import (
	"fmt"
	"strings"
	"testing"
)

// The network buffers that macOS has for each size of its memory (mbuf_default_ncl in
// Apple's bsd/kern/uipc_mbuf.c).
func TestTheWritesOfAMountLeaveNetworkBuffersForTheMac(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		memory string
		pool   uint64
		want   int
	}{
		{"not known", 0, 128 << 10},
		{"7 GB", 96 * mb, 64 << 10},
		{"8 GB", 128 * mb, 64 << 10},
		{"16 GB", 256 * mb, 256 << 10},
		{"32 GB and more", 512 * mb, 1 << 20},
		{"set by hand", 2048 * mb, 1 << 20},
	} {
		got := writeSizeFor(tc.pool)
		if got != tc.want {
			t.Errorf("%s: %d KB, want %d KB", tc.memory, got>>10, tc.want>>10)
		}
		if all := uint64(got) * macWritesAtOnce; tc.pool != 0 && got > leastWriteSize && all+42*mb > tc.pool/3 {
			t.Errorf("%s: the WRITEs can take %d MB of the %d MB in large clusters", tc.memory, all/mb, tc.pool/3/mb)
		}
	}
	if opts, want := NFSMountOpts("11049"), fmt.Sprintf("rsize=1048576,wsize=%d,dsize=1048576", writeSizeFor(networkBuffers())); !strings.Contains(opts, want) {
		t.Errorf("the mount options are %s, want %s", opts, want)
	}
}
