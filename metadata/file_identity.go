package metadata

import (
	"strconv"
	"strings"
	"sync"
)

// ONE FILE, SEVERAL INODE NUMBERS.
//
// An NFS handle carries the inode of the mirror row at the time it was given
// out. The number can change while the file stays the same for the application
// that holds it: a new file has a local (synthetic) number until its upload,
// and the upload of a save over a file puts a new inode at the name. A file of
// another client, or one that this client renamed over the name, has another
// number too, but is another file: a write through the old handle must not
// reach it. So the changes that this client makes itself are recorded here.
// The record lasts as long as the handles do: this server's lifetime.

// maxFileIdentities bounds the record. A handle whose entry was dropped can no
// longer write once its file has another number; a new LOOKUP can.
const maxFileIdentities = 1 << 20

type fileIdentities struct {
	mu    sync.Mutex // a leaf: nothing is called under it
	next  map[uint64]uint64
	order []uint64
}

// walk returns the last number of inode's file, and whether want is on the way.
func (f *fileIdentities) walk(inode, want uint64) (last uint64, met bool) {
	for {
		met = met || inode == want
		n, ok := f.next[inode]
		if !ok {
			return inode, met
		}
		inode = n
	}
}

// NoteFileInode records that the file the mirror and its handles know as
// inode is volumeInode on the volume.
func (s *Store) NoteFileInode(inode, volumeInode uint64) {
	if inode <= 1 || volumeInode <= 1 || volumeInode&(1<<63) != 0 {
		return
	}
	f := &s.fileInodes
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, met := f.walk(inode, volumeInode); met {
		return
	}
	// The volume has a new file with this number, so an entry that leads away
	// from it is of a former file. Without it there can be no loop.
	delete(f.next, volumeInode)
	last, _ := f.walk(inode, volumeInode)
	if f.next == nil {
		f.next = make(map[uint64]uint64)
	}
	f.next[last] = volumeInode
	if f.order = append(f.order, last); len(f.order) > maxFileIdentities {
		for _, old := range f.order[:maxFileIdentities/4] {
			delete(f.next, old)
		}
		f.order = append([]uint64(nil), f.order[maxFileIdentities/4:]...)
	}
}

// AdoptFileInode is NoteFileInode for a file whose inode on the volume is not
// known yet: volumeInode is the first that is seen for it.
func (s *Store) AdoptFileInode(inode, volumeInode uint64) {
	if _, known := s.FileOnVolume(inode); !known {
		s.NoteFileInode(inode, volumeInode)
	}
}

// NoteUploaded is NoteFileInode for a save that has landed as backing
// ("device:inode"). inode is the save's own. The mirror row can have another:
// a folder read brings back the file that the save replaces.
func (s *Store) NoteUploaded(inode uint64, backing string) {
	if _, number, ok := strings.Cut(backing, ":"); ok {
		if volumeInode, err := strconv.ParseUint(number, 10, 64); err == nil {
			s.NoteFileInode(inode, volumeInode)
		}
	}
}

// SameFile reports that a and b are numbers of one file.
func (s *Store) SameFile(a, b uint64) bool {
	if a == b {
		return true
	}
	f := &s.fileInodes
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, met := f.walk(a, b); met {
		return true
	}
	_, met := f.walk(b, a)
	return met
}

// FileOnVolume returns the inode that inode's file has on the volume, or
// false while only a local number is known.
func (s *Store) FileOnVolume(inode uint64) (uint64, bool) {
	f := &s.fileInodes
	f.mu.Lock()
	defer f.mu.Unlock()
	last, _ := f.walk(inode, 0)
	return last, last&(1<<63) == 0
}
