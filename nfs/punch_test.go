//go:build darwin || linux

package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// diskBytes is the space that a file takes. Its length does not change when blocks are
// freed.
func diskBytes(t *testing.T, path string) int64 {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return int64(st.Blocks) * 512 //nolint:unconvert // int types differ on Darwin
}

// The blocks come back to the disk, the rest of the file stays, and the holes are found
// again after a start.
func TestPunchedBlocks(t *testing.T) {
	const size, block = 8 << 20, punchBlockSize
	path := filepath.Join(t.TempDir(), "copy")
	body := patternedPayload(size, 3)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	before := diskBytes(t, path)
	// Not at a block at either end: the bytes outside must stay.
	want := []spoolExtent{{block, 4 << 20}, {5 << 20, 6 << 20}}
	freed, err := punchBlocks(f, blocksIn([]spoolExtent{{100, 4<<20 + 100}, {5 << 20, 6 << 20}, {7 << 20, 7<<20 + 100}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(freed) != 2 || freed[0] != want[0] || freed[1] != want[1] {
		t.Fatalf("freed %v, want %v", freed, want)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := before - diskBytes(t, path); got < extentBytes(want)*9/10 {
		t.Errorf("the disk got %d bytes back, want about %d", got, extentBytes(want))
	}
	for _, x := range want {
		clear(body[x.start:x.end])
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("bytes outside of the freed ranges changed, or the length did (%v)", err)
	}
	if holes := holesOf(f, size); len(holes) != 2 || holes[0] != want[0] || holes[1] != want[1] {
		t.Errorf("holes %v, want %v", holes, want)
	}
}

func TestBlocksIn(t *testing.T) {
	for _, x := range []spoolExtent{{0, 100}, {100, 4000}, {4096, 4096}, {100, 8191}} {
		if got := blocksIn([]spoolExtent{x}); len(got) != 0 {
			t.Errorf("%v has no whole block, got %v", x, got)
		}
	}
}
