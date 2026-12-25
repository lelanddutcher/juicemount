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
// part on the server. nil: all of it is here.
func (s *SpoolStore) partsOf(file, name string) (*SpoolEntry, *spoolRecord, error) {
	row, found, err := s.meta.Front(file)
	if err != nil || !found || row.Ino == 0 {
		return nil, nil, err
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	rec, _, _, err := readSpoolRecord(f)
	if err != nil {
		return nil, nil, fmt.Errorf("a part of this file is on the server, and the note about it on this Mac cannot be read: %w", err)
	}
	if len(rec.Moved) == 0 {
		return nil, nil, nil
	}
	if rec.Front != row.Ino {
		return nil, nil, errors.New("a part of this file is on the server, and the notes about it on this Mac do not fit")
	}
	return &SpoolEntry{nfsPath: name, spoolFile: file, store: s, closed: true,
		front: &front{ino: row.Ino, moved: rec.Moved, placed: row.Placed}}, rec, nil
}

// onServer is how much of a failed save is only in its hidden file.
func (s *SpoolStore) onServer(file, name string) int64 {
	e, _, err := s.partsOf(file, name)
	if err != nil || e == nil {
		return 0
	}
	return extentBytes(e.front.moved)
}

// bringBack makes the local copy at file whole again. It can take long; a stop loses
// nothing, and the next call goes on from there.
func (s *SpoolStore) bringBack(file, name string) error {
	e, rec, err := s.partsOf(file, name)
	if err != nil || e == nil {
		return err
	}
	size := extentBytes(rec.Moved)
	d := s.fronts.drainer.Load()
	if d == nil || pin.IsOffline() {
		return fmt.Errorf("%s of this file are on the server, and the server does not answer. Try again when it is back", sizeText(size))
	}
	if free, err := freeBytes(file); err != nil {
		return err
	} else if free < size+backReserve {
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
	for len(rec.Moved) > 0 {
		x := rec.Moved[0]
		x.end = min(x.end, x.start+backPiece)
		buf := make([]byte, 1<<20)
		for off := x.start; off < x.end; {
			part := buf[:min(int64(len(buf)), x.end-off)]
			if _, err := e.readFront(part, off); err != nil {
				return fmt.Errorf("%s of this file are still on the server: %w", sizeText(extentBytes(rec.Moved)), err)
			}
			if _, err := rw.WriteAt(part, off); err != nil {
				return err
			}
			off += int64(len(part))
		}
		if err := errors.Join(rw.Sync(), unix.Futimes(int(rw.Fd()), timevals(fi.ModTime()))); err != nil {
			return err
		}
		s.changeLocal(file, -sharedBytes(blocksIn(rec.Moved), x.start, x.end))
		rec.Moved = cutExtent(rec.Moved, x.start, x.end)
		if err := setFileAttr(rw, spoolRecordAttr, rec.encode()); err != nil {
			return err
		}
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
