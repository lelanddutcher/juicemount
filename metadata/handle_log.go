package metadata

// THE HANDLE LOG.
//
// A file that is not on the volume yet has a local number, and an NFS client
// holds that number in its handle for as long as it has the file open. Which
// name a local number means, and which numbers are one file (file_identity.go),
// was only in memory: after a crash of the service every such handle was
// stale, and a program in the middle of a copy got an error.
//
// The log is a file beside the database. Each change of those maps is appended
// to it before the request that made it is answered, without a flush: the
// operating system keeps the bytes when the service dies. A start that serves
// the same NFS export again (nfs/export_identity.go) reads the log back. Every
// other start empties it: the handles of an export that ended mean nothing.

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

const (
	logHandleSet     = 'H' // local number a -> path
	logHandleDrop    = 'h'
	logLocalSet      = 'L' // local number a -> file id b
	logLocalDrop     = 'l'
	logVolumeSet     = 'V' // later volume inode a -> file id b
	logNewestSet     = 'N' // file id a -> inode now b
	logApartSet      = 'A' // local number a -> volume inode b
	logApartDrop     = 'a'
	logShownSet      = 'S'      // file id a -> the local number b that programs see
	handleLogRewrite = 64 << 20 // the log is not written anew below this size
)

type handleLog struct {
	f    *os.File
	size int64
	base int64 // the size after the last rewrite
}

// OpenHandleLog starts the log at path. replay: this start serves the export
// of the start before, so what the log holds is true again.
func (s *Store) OpenHandleLog(path string, replay bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handles != nil {
		_ = s.handles.f.Close()
		s.handles = nil
	}
	if replay {
		if n, err := s.replayHandleLogLocked(path); err != nil {
			jmlog.Warn("the handle log of the last run could not be read; open files of that time can fail", "error", err.Error())
		} else if n > 0 {
			jmlog.Info("handle log read", "records", n, "local_numbers", len(s.syntheticHandles))
		}
	}
	return s.rewriteHandleLogLocked(path)
}

// CloseHandleLog ends the log and removes it: the export ends.
func (s *Store) CloseHandleLog() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handles == nil {
		return
	}
	name := s.handles.f.Name()
	_ = s.handles.f.Close()
	s.handles = nil
	_ = os.Remove(name)
}

func appendHandleRecord(b []byte, kind byte, a, v uint64, path string) []byte {
	b = append(b, kind)
	b = binary.AppendUvarint(b, a)
	b = binary.AppendUvarint(b, v)
	b = binary.AppendUvarint(b, uint64(len(path)))
	return append(b, path...)
}

// logHandleLocked appends one change. The caller holds s.mu.
func (s *Store) logHandleLocked(kind byte, a, v uint64, path string) {
	if s.handles == nil {
		return
	}
	s.writeHandleLogLocked(appendHandleRecord(make([]byte, 0, 32+len(path)), kind, a, v, path))
}

// logIdentitiesLocked appends changes that belong together, in one write.
func (s *Store) logIdentitiesLocked(changes []identityChange) {
	if s.handles == nil || len(changes) == 0 {
		return
	}
	var b []byte
	for _, c := range changes {
		b = appendHandleRecord(b, c.kind, c.a, c.v, "")
	}
	s.writeHandleLogLocked(b)
}

func (s *Store) writeHandleLogLocked(records []byte) {
	h := s.handles
	n, err := h.f.Write(records)
	h.size += int64(n)
	if err != nil {
		jmlog.Warn("the handle log cannot be written; it ends here", "error", err.Error())
		_ = h.f.Close()
		s.handles = nil
		return
	}
	// With a million numbers the log has 110 MB when it is new, and 220 MB here. The
	// list stands still for half a second then, once in about a million new files.
	if h.size > handleLogRewrite && h.size > 2*h.base {
		if err := s.rewriteHandleLogLocked(h.f.Name()); err != nil {
			jmlog.Warn("the handle log cannot be rewritten", "error", err.Error())
		}
	}
}

// rewriteHandleLogLocked writes the maps as they are now to a new log.
func (s *Store) rewriteHandleLogLocked(path string) error {
	var b []byte
	for _, inode := range s.syntheticOrder {
		if p, ok := s.syntheticHandles[inode]; ok {
			b = appendHandleRecord(b, logHandleSet, inode, 0, p)
		}
	}
	f := &s.fileInodes
	for a, v := range f.local {
		b = appendHandleRecord(b, logLocalSet, a, v, "")
	}
	for a, v := range f.volume {
		b = appendHandleRecord(b, logVolumeSet, a, v, "")
	}
	for a, v := range f.newest {
		b = appendHandleRecord(b, logNewestSet, a, v, "")
	}
	for a, v := range f.apart {
		b = appendHandleRecord(b, logApartSet, a, v, "")
	}
	for a, v := range f.shown {
		b = appendHandleRecord(b, logShownSet, a, v, "")
	}
	tmp := path + ".new"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if s.handles != nil {
		_ = s.handles.f.Close()
	}
	s.handles = &handleLog{f: file, size: int64(len(b)), base: int64(len(b))}
	return nil
}

// replayHandleLogLocked applies the log of the run before. A torn last record
// (the service died while it wrote it) ends the reading; its request was never
// answered.
func (s *Store) replayHandleLogLocked(path string) (int, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()
	in := bufio.NewReaderSize(file, 1<<20)
	f := &s.fileInodes
	n := 0
	for {
		kind, err := in.ReadByte()
		if err != nil {
			return n, nil
		}
		a, err1 := binary.ReadUvarint(in)
		v, err2 := binary.ReadUvarint(in)
		length, err3 := binary.ReadUvarint(in)
		if err1 != nil || err2 != nil || err3 != nil || length > 1<<16 {
			return n, nil
		}
		name := make([]byte, length)
		if _, err := io.ReadFull(in, name); err != nil {
			return n, nil
		}
		n++
		switch kind {
		case logHandleSet:
			if _, ok := s.syntheticHandles[a]; !ok {
				s.syntheticOrder = append(s.syntheticOrder, a)
			}
			if s.syntheticHandles == nil {
				s.syntheticHandles = make(map[uint64]string)
			}
			s.syntheticHandles[a] = string(name)
		case logHandleDrop:
			delete(s.syntheticHandles, a)
		default:
			if !f.apply(kind, a, v) {
				return n, nil
			}
		}
	}
}
