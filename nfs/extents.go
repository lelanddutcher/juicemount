package nfs

import "slices"

// Sets of byte ranges: sorted, no two touch. No function here changes its argument, so a
// set that somebody holds stays what it was.

// addExtent returns exts with [start,end) in it.
func addExtent(exts []spoolExtent, start, end int64) []spoolExtent {
	if start >= end {
		return exts
	}
	return joinExtents(append(slices.Clone(exts), spoolExtent{start, end}))
}

// addExtents returns the ranges that are in a or in b.
func addExtents(a, b []spoolExtent) []spoolExtent {
	return joinExtents(append(slices.Clone(a), b...))
}

// cutExtent returns exts without [start,end).
func cutExtent(exts []spoolExtent, start, end int64) []spoolExtent {
	if start >= end || sharedBytes(exts, start, end) == 0 {
		return exts
	}
	out := make([]spoolExtent, 0, len(exts)+1)
	for _, x := range exts {
		if before := (spoolExtent{x.start, min(x.end, start)}); before.start < before.end {
			out = append(out, before)
		}
		if behind := (spoolExtent{max(x.start, end), x.end}); behind.start < behind.end {
			out = append(out, behind)
		}
	}
	return out
}

// cutExtents returns the ranges of a that are not in b.
func cutExtents(a, b []spoolExtent) []spoolExtent {
	for _, x := range b {
		a = cutExtent(a, x.start, x.end)
	}
	return a
}

// sharedBytes is how many bytes of [start,end) are in exts.
func sharedBytes(exts []spoolExtent, start, end int64) (n int64) {
	for _, x := range exts {
		if from, to := max(x.start, start), min(x.end, end); from < to {
			n += to - from
		}
	}
	return n
}

// extentBytes is the number of bytes in exts.
func extentBytes(exts []spoolExtent) (n int64) {
	for _, x := range exts {
		n += x.end - x.start
	}
	return n
}

// runAt says whether off is in exts, and up to where that is so.
func runAt(exts []spoolExtent, off int64) (in bool, end int64) {
	for _, x := range exts {
		if off < x.start {
			return false, x.start
		}
		if off < x.end {
			return true, x.end
		}
	}
	return false, 1<<63 - 1
}

// blocksAround is [start,end) with the whole of its first and its last block.
func blocksAround(start, end int64) (int64, int64) {
	return start &^ (punchBlockSize - 1), (end + punchBlockSize - 1) &^ (punchBlockSize - 1)
}

// blocksIn returns the whole blocks of the local disk that lie in exts.
func blocksIn(exts []spoolExtent) []spoolExtent {
	var out []spoolExtent
	for _, x := range exts {
		start, end := (x.start+punchBlockSize-1)&^(punchBlockSize-1), x.end&^(punchBlockSize-1)
		if start < end {
			out = append(out, spoolExtent{start, end})
		}
	}
	return out
}
