package nfs

import (
	"fmt"
	"os"
)

// punchBlockSize is the size of a block on APFS and on ext4. A range is freed only in
// whole blocks: to free one too few wastes 4 KiB, one too many loses data.
const punchBlockSize = 4096

// punchBlocks frees the blocks of ranges, which begin and end at a block, and returns the
// ranges that it freed. The length of the file stays, and the ranges read as zeros. So the
// bytes must be somewhere else already, and no reader may look for them here.
func punchBlocks(f *os.File, ranges []spoolExtent) (freed []spoolExtent, err error) {
	for _, x := range ranges {
		if err := punchHole(f, x.start, x.end-x.start); err != nil {
			size := int64(-1)
			if fi, statErr := f.Stat(); statErr == nil {
				size = fi.Size()
			}
			return freed, fmt.Errorf("free %d bytes at %d of a file with %d: %w", x.end-x.start, x.start, size, err)
		}
		freed = append(freed, x)
	}
	return freed, nil
}

var punchHole = punchHoleOS // tests

// holesOf returns the ranges below size that have no block. Without an answer of the file
// system there are none: the copy then counts for more than it takes.
func holesOf(f *os.File, size int64) []spoolExtent {
	var out []spoolExtent
	for off := int64(0); off < size; {
		hole, err := f.Seek(off, seekHole)
		if err != nil || hole >= size {
			break
		}
		data, err := f.Seek(hole, seekData)
		if err != nil { // ENXIO: a hole up to the end
			data = size
		}
		data = min(data, size)
		out = append(out, spoolExtent{hole, data})
		off = data
	}
	return blocksIn(out)
}
