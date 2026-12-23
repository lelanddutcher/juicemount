package metadata

import (
	"strconv"
	"strings"
)

// ONE FILE, SEVERAL INODE NUMBERS.
//
// An NFS handle carries the inode of the mirror row at the time it was given
// out. The number can change while the file stays the same for the application
// that holds it: a new file has a local (synthetic) number until its upload,
// and the upload of a save over a file can put a new inode at the name. A file
// of another client, or one that this client renamed over the name, has another
// number too, but is another file: a write through the old handle must not
// reach it. So the changes that this client makes itself are recorded here.
//
// A file's id is the first inode that is known for it on the volume. Each
// other number of the file leads to the id. JuiceFS never gives a number to a
// second file, so a volume inode is of one file for good.
//
// The entry of a local number lives and ends with the handle that carries it
// (syntheticHandles): no handle that still leads to a file loses its entry. An
// entry of a volume inode is made only when a save of a file that had one is
// uploaded as a new inode, and stays.

const localInode = 1 << 63 // set in the numbers that are not from the volume

// fileIdentities is guarded by Store.mu.
type fileIdentities struct {
	local  map[uint64]uint64 // local number of a handle -> file id
	volume map[uint64]uint64 // later volume inode -> file id
	newest map[uint64]uint64 // file id -> the file's inode now, if it is another
}

// of returns the id of inode's file, or inode itself and false while only a
// local number is known.
func (f *fileIdentities) of(inode uint64) (file uint64, known bool) {
	if inode&localInode != 0 {
		id, ok := f.local[inode]
		if !ok {
			return inode, false
		}
		inode = id
	}
	// One step at most, but for two ids that turned out to be one file.
	for {
		id, ok := f.volume[inode]
		if !ok {
			return inode, true
		}
		inode = id
	}
}

func (f *fileIdentities) now(file uint64) uint64 {
	if inode, ok := f.newest[file]; ok {
		return inode
	}
	return file
}

func set(m *map[uint64]uint64, key, value uint64) {
	if *m == nil {
		*m = make(map[uint64]uint64)
	}
	(*m)[key] = value
}

// noteFileLocked is NoteFileInode for a caller that holds s.mu. Without a name
// it leaves out a local number that no handle carries.
func (s *Store) noteFileLocked(name string, inode, volumeInode uint64) {
	if inode <= 1 || volumeInode <= 1 || volumeInode&localInode != 0 {
		return
	}
	f := &s.fileInodes
	file, known := f.of(inode)
	to, _ := f.of(volumeInode)
	if file == to {
		return
	}
	if !known {
		if _, held := s.syntheticHandles[inode]; !held {
			if name == "" {
				return
			}
			s.recordSyntheticHandleLocked(inode, strings.TrimPrefix(name, "/"))
		}
		set(&f.local, inode, to)
		return
	}
	set(&f.newest, file, f.now(to))
	delete(f.newest, to)
	set(&f.volume, to, file)
}

// NoteFileInode records that the file at name, which the mirror and its handles
// know as inode, is volumeInode on the volume.
func (s *Store) NoteFileInode(name string, inode, volumeInode uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.noteFileLocked(name, inode, volumeInode)
}

// AdoptFileInode is NoteFileInode for a file whose inode on the volume is not
// known yet: volumeInode is the first that is seen for it.
func (s *Store) AdoptFileInode(name string, inode, volumeInode uint64) {
	if _, known := s.FileOnVolume(inode); known {
		return // most writes: no writer lock
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, known := s.fileInodes.of(inode); !known {
		s.noteFileLocked(name, inode, volumeInode)
	}
}

// backingInode is the inode of a DrainCommitItem.BackingIdentity
// ("device:inode"), or 0.
func backingInode(identity string) uint64 {
	_, number, _ := strings.Cut(identity, ":")
	inode, err := strconv.ParseUint(number, 10, 64)
	if err != nil {
		return 0
	}
	return inode
}

func (s *Store) sameFileLocked(a, b uint64) bool {
	if a == b {
		return true
	}
	fa, _ := s.fileInodes.of(a)
	fb, _ := s.fileInodes.of(b)
	return fa == fb
}

// SameFile reports that a and b are numbers of one file.
func (s *Store) SameFile(a, b uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sameFileLocked(a, b)
}

// FileOnVolume returns the inode that inode's file has on the volume, or
// false while only a local number is known.
func (s *Store) FileOnVolume(inode uint64) (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	file, known := s.fileInodes.of(inode)
	return s.fileInodes.now(file), known
}
