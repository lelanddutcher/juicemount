package metadata

import (
	"fmt"
	"io/fs"
	"sync"
)

// folder_rights.go: the rights of a folder that wait for the uploads into it.
//
// WHY. A copy of a read-only folder makes the folder, fills it and closes it at the
// end (0555). The files are uploaded later, and the volume refused each of them
// when the folder was closed there first. So a folder with uploads below it gets
// its new rights with the owner's "write" and "search" left open, and the exact
// ones after the last upload (nfs/folder_rights.go). The mirror shows them at once.
//
// The wish outlives a restart. It belongs to the folder's number, so a rename does
// not touch it.
const folderRightsSchema = `CREATE TABLE IF NOT EXISTS folder_rights (
 inode INTEGER PRIMARY KEY, dir_path TEXT NOT NULL, mode INTEGER NOT NULL, open_mode INTEGER NOT NULL)`

// FolderRights is one such wish.
type FolderRights struct {
	Inode uint64
	Path  string      // when the wish was made
	Mode  fs.FileMode // what the folder gets
	Open  fs.FileMode // what the volume has until then
}

type folderRights struct {
	mu sync.RWMutex
	m  map[uint64]FolderRights
}

func (s *Store) loadFolderRights() error {
	if _, err := s.db.Exec(folderRightsSchema); err != nil {
		return err
	}
	rows, err := s.db.Query(`SELECT inode, dir_path, mode, open_mode FROM folder_rights`)
	if err != nil {
		return err
	}
	defer rows.Close()
	m := make(map[uint64]FolderRights)
	for rows.Next() {
		var ino int64
		var mode, open uint32
		var w FolderRights
		if err := rows.Scan(&ino, &w.Path, &mode, &open); err != nil {
			return err
		}
		w.Inode, w.Mode, w.Open = uint64(ino), fs.FileMode(mode), fs.FileMode(open)
		m[w.Inode] = w
	}
	s.folderRights.m = m
	return rows.Err()
}

// WaitingFolderRights returns the wish for the folder with this number.
func (s *Store) WaitingFolderRights(inode uint64) (FolderRights, bool) {
	s.folderRights.mu.RLock()
	defer s.folderRights.mu.RUnlock()
	w, ok := s.folderRights.m[inode]
	return w, ok
}

// ListFolderRights returns every wish.
func (s *Store) ListFolderRights() []FolderRights {
	s.folderRights.mu.RLock()
	defer s.folderRights.mu.RUnlock()
	out := make([]FolderRights, 0, len(s.folderRights.m))
	for _, w := range s.folderRights.m {
		out = append(out, w)
	}
	return out
}

// PutFolderRights records w in place of an earlier wish for the folder.
func (s *Store) PutFolderRights(w FolderRights) error {
	return s.changeFolderRights(w.Inode, &w)
}

// DropFolderRights ends the wish for a folder.
func (s *Store) DropFolderRights(inode uint64) error {
	if _, ok := s.WaitingFolderRights(inode); !ok {
		return nil
	}
	return s.changeFolderRights(inode, nil)
}

// MoveFolderRights is for a folder that got another number when it was made on the
// volume than the one that was reserved for it.
func (s *Store) MoveFolderRights(from, to uint64) error {
	w, ok := s.WaitingFolderRights(from)
	if !ok || from == to {
		return nil
	}
	w.Inode = to
	return s.changeFolderRights(from, &w)
}

// changeFolderRights replaces the wish of inode by w, or drops it (nil).
func (s *Store) changeFolderRights(inode uint64, w *FolderRights) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec(`DELETE FROM folder_rights WHERE inode=?`, int64(inode)); err == nil && w != nil {
		_, err = tx.Exec(`INSERT OR REPLACE INTO folder_rights (inode, dir_path, mode, open_mode) VALUES (?, ?, ?, ?)`,
			int64(w.Inode), w.Path, uint32(w.Mode.Perm()), uint32(w.Open.Perm()))
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		return fmt.Errorf("the rights that wait for a folder: %w", err)
	}
	s.folderRights.mu.Lock()
	defer s.folderRights.mu.Unlock()
	delete(s.folderRights.m, inode)
	if w != nil {
		s.folderRights.m[w.Inode] = *w
	}
	return nil
}

// UploadWaitsBelow reports whether a save, a folder or a link below dir is still to
// be sent to the volume, or a file there still gets its new name or is deleted: each
// needs the folder open. A save that failed is not: nothing sends it now.
func (s *SpoolStore) UploadWaitsBelow(dir string) (bool, error) {
	from, to := dir+"/", dir+"0" // '0' follows '/': the names below dir, by the index
	var waits bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries WHERE nfs_path>?1 AND nfs_path<?2
	  AND retired_by=0 AND drain_state IN ('writing','ready','draining'))
	 OR EXISTS(SELECT 1 FROM pending_dirs WHERE dir_path>?1 AND dir_path<?2)
	 OR EXISTS(SELECT 1 FROM pending_symlinks WHERE link_path>?1 AND link_path<?2)
	 OR EXISTS(SELECT 1 FROM spool_sent_files WHERE moved=1 AND name>?1 AND name<?2)
	 OR EXISTS(SELECT 1 FROM waiting_moves WHERE to_name>?1 AND to_name<?2)
	 OR EXISTS(SELECT 1 FROM waiting_moves, json_each(waiting_moves.places) AS at WHERE at.value>?1 AND at.value<?2)`, from, to).Scan(&waits)
	if err != nil {
		return false, fmt.Errorf("uploads below %q: %w", dir, err)
	}
	return waits, nil
}
