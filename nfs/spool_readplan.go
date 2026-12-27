package nfs

import "strings"

// readPlan says where a read of a save that waits on this Mac goes.
type readPlan int

const (
	planSpool readPlan = iota // the bytes are there: the local copy, or the front
	planHold                  // a gap that WRITEs still fill: "try later"
	planEOF                   // behind the end
)

func (p readPlan) String() string {
	switch p {
	case planSpool:
		return "spool"
	case planHold:
		return "hold"
	case planEOF:
		return "eof"
	}
	return "unknown"
}

// readPlanInputs is what the decision needs, taken from the entry in one moment.
type readPlanInputs struct {
	contiguousEnd int64 // the end of what was written without a gap
	writtenEnd    int64 // the highest byte that was written; there can be a gap below it
	writerActive  bool  // a WRITE came inside the stall window
	isAppleDouble bool  // or another file of neverHeld: that cost 73 s for each copied file
}

// neverHeld names the files whose unwritten parts are read as zeros, as on any server:
// the "._" files (#100), and the "-shm" file of an SQLite database. SQLite reserves that
// one by writing the last byte of each page, and reads the pages at once: they are its
// memory, and zeros are what it expects. Held, each new database with a journal of the
// kind WAL took more than 90 s to open.
func neverHeld(name string) bool {
	return isAppleDoubleNFSPath(name) || strings.HasSuffix(name, "-shm")
}

// planReadAt decides for the byte at off.
func planReadAt(off int64, in readPlanInputs) readPlan {
	if off < 0 {
		return planEOF
	}
	readEnd := in.contiguousEnd
	if in.isAppleDouble {
		readEnd = in.writtenEnd // gaps in it are zeros
	}
	if off < readEnd {
		return planSpool
	}
	if !in.isAppleDouble && off < in.writtenEnd && in.writerActive {
		return planHold // a short answer would look like a whole file
	}
	return planEOF
}
