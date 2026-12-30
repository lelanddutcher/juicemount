package nfs

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"golang.org/x/sys/unix"
)

// "Save to this Mac" for a failed save that is in two parts (front.go): the part on the
// server comes back into the local copy, and then the file moves as any other.

// backPiece is how much comes back before the record says so. A stop costs that much.
const backPiece = int64(64) << 20

// backReserve stays free on the disk of the local copies.
const backReserve = int64(1) << 30

// partsOf returns the save of a failed row, or of a listed file without a row, that has a
// part on the server, and which ranges of it must come from there. nil: it has no part there.
//
// What went up keeps its blocks here while there is room, and need not come back. Our own
// record says so (recordAllHere), not the file system (freeMovedLocked). But when
// bytes followed the last record, these blocks can have some of them and not others. Then
// all that went up comes back, as the program had it at its last COMMIT.
func (s *SpoolStore) partsOf(file, name string) (_ *SpoolEntry, _ *spoolRecord, away []spoolExtent, _ error) {
	row, found, err := s.meta.Front(file)
	if err != nil || !found {
		return nil, nil, nil, err
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, nil, nil, err
	}
	defer f.Close()
	rec, openSeq, open, err := readSpoolRecord(f)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("a part of this file is on the server, and the note about it on this Mac cannot be read: %w", err)
	}
	if len(rec.Moved) == 0 {
		return nil, nil, nil, nil
	}
	ino, same := frontNumber(row, rec)
	if !same {
		return nil, nil, nil, errors.New("a part of this file is on the server, and the notes about it on this Mac do not fit")
	}
	away = rec.Moved
	if rec.Flags&recordAllHere != 0 && (!open || openSeq != rec.Seq) {
		away = nil
	}
	return &SpoolEntry{nfsPath: name, spoolFile: file, store: s, closed: true,
		front: newFront(ino, rec.Moved, row.Placed)}, rec, away, nil
}

// onServer is how much of a failed save must come from its hidden file.
func (s *SpoolStore) onServer(file, name string) int64 {
	_, _, away, err := s.partsOf(file, name)
	if err != nil {
		return 0
	}
	return extentBytes(away)
}

// bringBack makes the local copy at file whole again. It can take long; a stop loses
// nothing, and the next call goes on from there.
func (s *SpoolStore) bringBack(file, name string) error {
	e, rec, away, err := s.partsOf(file, name)
	if err != nil || e == nil {
		return err
	}
	size := extentBytes(away)
	d := s.fronts.drainer.Load()
	if size > 0 && (d == nil || pin.IsOffline()) {
		return fmt.Errorf("%s of this file are on the server, and the server does not answer. Try again when it is back", sizeText(size))
	}
	if free, err := freeBytes(file); err != nil {
		return err
	} else if size > 0 && free < size+backReserve {
		return fmt.Errorf("%s of this file are on the server. This Mac needs %s of free disk space to put the file together, and has %s", sizeText(size), sizeText(size+backReserve), sizeText(free))
	}
	rw, err := os.OpenFile(file, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer rw.Close()
	fi, err := rw.Stat()
	if err != nil {
		return err
	}
	defer e.front.closeFiles()
	jmlog.Info("spool: the part of a save that is on the server comes back to this Mac", "path", name, "bytes", size)
	holes := holesOf(rw, rec.Size)
	for len(away) > 0 {
		x := away[0]
		x.end = min(x.end, x.start+backPiece)
		buf := make([]byte, 1<<20)
		for off := x.start; off < x.end; {
			part := buf[:min(int64(len(buf)), x.end-off)]
			if _, err := e.readFront(part, off); err != nil {
				return fmt.Errorf("%s of this file are still on the server: %w", sizeText(extentBytes(away)), err)
			}
			if _, err := rw.WriteAt(part, off); err != nil {
				return err
			}
			off += int64(len(part))
		}
		if err := errors.Join(rw.Sync(), unix.Futimes(int(rw.Fd()), timevals(fi.ModTime()))); err != nil {
			return err
		}
		s.changeLocal(file, -sharedBytes(holes, x.start, x.end))
		away = cutExtent(away, x.start, x.end)
		rec.Moved = cutExtent(rec.Moved, x.start, x.end)
		if err := setFileAttr(rw, spoolRecordAttr, rec.encode()); err != nil {
			return err
		}
	}
	rec.Moved = nil // the rest has its blocks here
	if err := setFileAttr(rw, spoolRecordAttr, rec.encode()); err != nil {
		return err
	}
	return rw.Sync()
}

func timevals(t time.Time) []unix.Timeval {
	at := unix.NsecToTimeval(t.UnixNano())
	return []unix.Timeval{at, at}
}

func freeBytes(file string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(file, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil //nolint:unconvert // types differ on Darwin
}

// hasPart reports that the local copy at file is not all of the save.
func (s *SpoolStore) hasPart(file string) bool {
	_, found, err := s.meta.Front(file)
	return found || err != nil
}
