package metadata

import (
	"strconv"
	"strings"
	"time"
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
// Programs see one number of a file for as long as this export lives: the first that
// they saw (ShownInode).
//
// The entry of a local number lives and ends with the handle that carries it
// (syntheticHandles): no handle that still leads to a file loses its entry. An
// entry of a volume inode is made only when a save of a file that had one is
// uploaded as a new inode, and stays.
//
// One number can mean two files for a while. This client's save over a file
// keeps the file's volume inode as its handle, and a teammate has renamed the
// file, so that the volume still has that inode (saved_names.go). The records
// above speak for the save. The file under its new name is listed with a local
// number, and that number is recorded apart from them: it means the volume's
// inode itself and nothing that the save becomes. The names of a file with
// several links are kept the same way.

const localInode = 1 << 63 // set in the numbers that are not from the volume

// fileIdentities is guarded by Store.mu.
type fileIdentities struct {
	local  map[uint64]uint64 // local number of a handle -> file id
	volume map[uint64]uint64 // later volume inode -> file id
	newest map[uint64]uint64 // file id -> the file's inode now, if it is another
	apart  map[uint64]uint64 // local number of a file whose inode another row holds -> that inode
	shown  map[uint64]uint64 // file id -> the local number under which programs saw the file first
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

// onVolume returns the volume's inode of inode's file now, or inode itself and
// false while only a local number is known.
func (f *fileIdentities) onVolume(inode uint64) (now uint64, known bool) {
	if at, ok := f.apart[inode]; ok {
		return at, true
	}
	file, known := f.of(inode)
	return f.now(file), known
}

// forget drops what is known for a local number. The caller logs it.
func (f *fileIdentities) forget(inode uint64) {
	f.dropLocal(inode)
	delete(f.apart, inode)
}

func (f *fileIdentities) dropLocal(inode uint64) {
	if id, _ := f.of(inode); f.shown[id] == inode {
		delete(f.shown, id)
	}
	delete(f.local, inode)
}

func set(m *map[uint64]uint64, key, value uint64) {
	if *m == nil {
		*m = make(map[uint64]uint64)
	}
	(*m)[key] = value
}

// noteFileLocked is NoteFileInode for a caller that holds s.mu. Without a name
// it leaves out a local number that no handle carries.
func (s *Store) noteFileLocked(name string, inode, volumeInode uint64) []identityChange {
	return s.noteNumbersLocked(name, inode, volumeInode, s.hasRowLocked(inode))
}

// noteNumbersLocked does it. seen: programs see the file as inode, by its name.
func (s *Store) noteNumbersLocked(name string, inode, volumeInode uint64, seen bool) []identityChange {
	if inode <= 1 || volumeInode <= 1 || volumeInode&localInode != 0 {
		return nil
	}
	changes := s.fileInodes.sameFile(inode, volumeInode, seen)
	if len(changes) == 0 {
		return nil
	}
	if changes[0].kind == logLocalSet {
		if _, held := s.syntheticHandles[inode]; !held {
			if name == "" {
				return nil
			}
			s.recordSyntheticHandleLocked(inode, name)
		}
	}
	for _, c := range changes {
		s.fileInodes.apply(c.kind, c.a, c.v)
	}
	s.logIdentitiesLocked(changes)
	return changes
}

// identityChange is one change of fileIdentities, as the handle log has it.
type identityChange struct {
	kind byte
	a, v uint64
}

// sameFile returns the changes that make inode and volumeInode, the volume's number of
// it, numbers of one file. seen: programs see it as inode, and go on with that if it is
// a local number (ShownInode).
func (f *fileIdentities) sameFile(inode, volumeInode uint64, seen bool) []identityChange {
	to, _ := f.of(volumeInode)
	local := []identityChange{{logLocalSet, inode, to}}
	if _, other := f.shown[to]; seen && !other {
		local = append(local, identityChange{logShownSet, to, inode})
	}
	if was, ok := f.apart[inode]; ok {
		if was == volumeInode {
			return nil
		}
		// A save of this file was uploaded as a new one.
		return append([]identityChange{{logApartDrop, inode, 0}}, local...)
	}
	file, known := f.of(inode)
	if file == to {
		return nil
	}
	if !known {
		return local
	}
	return []identityChange{{logNewestSet, file, f.now(to)}, {logVolumeSet, to, file}}
}

// apply makes one change. false: it is not one of fileIdentities.
func (f *fileIdentities) apply(kind byte, a, v uint64) bool {
	switch kind {
	case logLocalSet:
		set(&f.local, a, v)
	case logLocalDrop:
		f.dropLocal(a)
	case logVolumeSet:
		set(&f.volume, a, v)
	case logNewestSet:
		set(&f.newest, a, v)
	case logApartSet:
		set(&f.apart, a, v)
	case logApartDrop:
		delete(f.apart, a)
	case logShownSet:
		set(&f.shown, a, v)
	default:
		return false
	}
	return true
}

// logUploads writes to the handle log, before the commit, which new numbers the
// uploads that it ends have made, and returns those identity changes so the
// caller can persist them inside the same SQLite transaction. If the service
// dies between the commit and the change of the maps, the row has the new
// number already, and a program that has the file open still has the old one.
// The uploads are on the volume, so it is true in any case.
func (s *Store) logUploads(items []DrainCommitItem, results []DrainCommitResult) []identityChange {
	s.mu.Lock()
	defer s.mu.Unlock()
	var all []identityChange
	for i, it := range items {
		if !results[i].Done {
			continue
		}
		landed := backingInode(it.BackingIdentity)
		if landed <= 1 || landed&localInode != 0 {
			continue
		}
		save := it.Inode
		if e := s.pathCache[it.NFSPath]; e != nil {
			save = it.saveInode(e.Inode)
		}
		if save <= 1 {
			continue
		}
		changes := s.fileInodes.sameFile(save, landed, true)
		if len(changes) > 0 {
			s.logIdentitiesLocked(changes)
			all = append(all, changes...)
		}
	}
	return all
}

// NoteFileInode records that the file at name, which the mirror and its handles
// know as inode, is volumeInode on the volume.
func (s *Store) NoteFileInode(name string, inode, volumeInode uint64) {
	if inode <= 1 || volumeInode <= 1 || volumeInode&localInode != 0 {
		return
	}
	if s.db == nil {
		s.mu.Lock()
		s.noteFileLocked(name, inode, volumeInode)
		s.mu.Unlock()
		return
	}
	s.mu.RLock()
	if len(s.fileInodes.sameFile(inode, volumeInode, s.hasRowLocked(inode))) == 0 {
		s.mu.RUnlock()
		return
	}
	s.mu.RUnlock()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	changes := s.noteFileLocked(name, inode, volumeInode)
	s.mu.Unlock()
	s.persistFileIdentitiesWriteLocked(changes)
}

// AdoptFileInode is NoteFileInode for a file whose inode on the volume is not
// known yet: volumeInode is the first that is seen for it.
func (s *Store) AdoptFileInode(name string, inode, volumeInode uint64) {
	if _, known := s.FileOnVolume(inode); known {
		return // most writes: no writer lock
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, known := s.fileInodes.onVolume(inode); known {
			return
		}
		if holder := s.inodeCache[volumeInode]; holder != nil && holder.Path != name {
			s.noteApartLocked(name, inode, volumeInode)
			return
		}
		s.noteFileLocked(name, inode, volumeInode)
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	var changes []identityChange
	if _, known := s.fileInodes.onVolume(inode); !known {
		if holder := s.inodeCache[volumeInode]; holder != nil && holder.Path != name {
			changes = s.noteApartLocked(name, inode, volumeInode)
		} else {
			changes = s.noteFileLocked(name, inode, volumeInode)
		}
	}
	s.mu.Unlock()
	s.persistFileIdentitiesWriteLocked(changes)
}

// noteApartLocked records that the local number inode lists the volume's file
// volumeInode, which is the number of another row too.
func (s *Store) noteApartLocked(name string, inode, volumeInode uint64) []identityChange {
	if inode&localInode == 0 || volumeInode <= 1 || volumeInode&localInode != 0 {
		return nil
	}
	s.recordSyntheticHandleLocked(inode, name)
	s.fileInodes.dropLocal(inode)
	set(&s.fileInodes.apart, inode, volumeInode)
	s.logHandleLocked(logLocalDrop, inode, 0, "")
	s.logHandleLocked(logApartSet, inode, volumeInode, "")
	return []identityChange{{logLocalDrop, inode, 0}, {logApartSet, inode, volumeInode}}
}

// volumeOnly is onVolume for a local number. A number of the volume is itself.
func (f *fileIdentities) volumeOnly(inode uint64) uint64 {
	if inode&localInode == 0 {
		return inode
	}
	now, _ := f.onVolume(inode)
	return now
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

// ShownInode is the number under which programs on this Mac see the file of
// inode: the first that they saw. A file that was on the volume has its id, also
// after a save put a new inode at the name. A file that was made here has the local
// number of its first save, also after its upload. An NFS client takes a file whose
// number changes for another file: a program that has it open gets "stale file
// handle", and SQLite refuses each further change of a database. The handle, the
// attributes and the folder listing of a name all have this number.
// It lives as long as the export: after a stop every handle is new. After a crash with
// the mount still there the handle log brings it back (handle_log.go).
//
// A row that has a local number shows that. No number is shown for two rows: while
// another row has the shown number, or the file's present inode, inode is the former
// version, which the volume can still have under another name, and is shown as it is.
func (s *Store) ShownInode(inode uint64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f := &s.fileInodes
	if inode&localInode != 0 || (len(f.volume) == 0 && len(f.shown) == 0) {
		return inode
	}
	id, _ := f.of(inode)
	number, born := f.shown[id]
	if !born {
		number = id
	}
	if number == inode || s.hasRowLocked(number) {
		return inode
	}
	if now := f.now(id); born && now != inode && s.hasRowLocked(now) {
		return inode
	}
	return number
}

// hasRowLocked reports that a listed name has inode as its own number.
func (s *Store) hasRowLocked(inode uint64) bool {
	row := s.inodeCache[inode]
	return row != nil && row.Inode == inode && s.pathCache[row.Path] == row
}

func (s *Store) sameFileLocked(a, b uint64) bool {
	if a == b {
		return true
	}
	f := &s.fileInodes
	if at, ok := f.apart[a]; ok {
		return at == f.volumeOnly(b)
	}
	if at, ok := f.apart[b]; ok {
		return at == f.volumeOnly(a)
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
	return s.fileInodes.onVolume(inode)
}

// VolumeInodeOf is FileOnVolume for a number that is not apart. The row with
// the volume's inode can be a save's then, and an apart handle never means that.
func (s *Store) VolumeInodeOf(inode uint64) uint64 {
	return s.volumeInodeOf(inode)
}

// volumeInodeOf is FileOnVolume for a number that is not apart. The row with the
// volume's inode can be a save's then, and the number never means that.
func (s *Store) volumeInodeOf(inode uint64) uint64 {
	now, _, _ := s.supersededInodeOf(inode)
	return now
}

// supersededInodeOf returns the current volume inode for a non-apart inode along
// with its born local shown handle, if any. When born && shown != inode and a
// live row exists under shown or now, ShownInode hands out inode itself for a
// distinct row at inode (such as a refused offline move restored to its former path).
func (s *Store) supersededInodeOf(inode uint64) (now, shown uint64, born bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, apart := s.fileInodes.apart[inode]; apart {
		return inode, 0, false
	}
	id, known := s.fileInodes.of(inode)
	if !known {
		return inode, 0, false
	}
	now = s.fileInodes.now(id)
	shown, born = s.fileInodes.shown[id]
	return now, shown, born
}

// SetClientsKept records that this start serves the NFS export of the start
// before, which ended without an orderly stop: its client can go on.
func (s *Store) SetClientsKept(kept bool) { s.clientsKept.Store(kept) }

// ClientsKept reports what SetClientsKept recorded.
func (s *Store) ClientsKept() bool { return s.clientsKept.Load() }

// SetOpenCreates records which CREATE requests the run before had received and
// not answered when it died. was reports it for a path.
func (s *Store) SetOpenCreates(was func(path string) bool) { s.openCreates.Store(&was) }

// CreateWasOpen reports that the run before died inside a CREATE of path.
func (s *Store) CreateWasOpen(path string) bool {
	was := s.openCreates.Load()
	return was != nil && (*was)(path)
}

// NoteClientRequest records that an NFS client has sent a request to this
// start. A client that kept its mount over a crash sends its open requests
// again from this moment.
func (s *Store) NoteClientRequest() {
	if s.clientBack.Load() == nil {
		now := time.Now()
		s.clientBack.CompareAndSwap(nil, &now)
	}
}

// ClientBack reports when NoteClientRequest was first called, the zero time if
// never. It has the steady clock, for time.Since.
func (s *Store) ClientBack() time.Time {
	if at := s.clientBack.Load(); at != nil {
		return *at
	}
	return time.Time{}
}
