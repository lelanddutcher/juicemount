package nfs

import (
	"fmt"
	"syscall"
)

// A WRITE that finds the local buffer full waits for room, with the server away
// for as long as it takes. macOS ends an unmount only when each WRITE has its
// answer. So a stop must first end these waits: they would hold the unmount for
// minutes, and Finder with it.

// errVolumeEnds: there was no room, and the volume is being taken away. The WRITE
// was not acknowledged; the program gets an error.
var errVolumeEnds = fmt.Errorf("spool: the volume is being unmounted: %w", syscall.EIO)

// WaitsEndedBy says who ends the waits. Each one takes back only its own word.
type WaitsEndedBy int

const (
	WaitsEndedByStop  WaitsEndedBy = iota // a Stop or a Quit
	WaitsEndedByEject                     // macOS unmounts the volume, and nobody asked us
	waitsEndedReasons
)

// EndWaits answers every WRITE that waits for room with an error now, and so each
// one that comes later and finds none. WRITEs that find room go on: macOS sends
// its last ones during the unmount.
func (s *SpoolStore) EndWaits(by WaitsEndedBy) { s.waitsEnded[by].Store(true) }

// AllowWaits is for a volume that stays, or that is mounted again.
func (s *SpoolStore) AllowWaits(by WaitsEndedBy) { s.waitsEnded[by].Store(false) }

func (s *SpoolStore) mayWait() bool {
	for i := range s.waitsEnded {
		if s.waitsEnded[i].Load() {
			return false
		}
	}
	return !s.closed.Load()
}

// noRoom is the error of a WRITE that got no room.
func (s *SpoolStore) noRoom() error {
	if !s.mayWait() {
		return errVolumeEnds
	}
	return ErrSpoolFull
}
