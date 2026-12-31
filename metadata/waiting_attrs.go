package metadata

import (
	"fmt"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"
)

// waiting_attrs.go: the rights and the date that a program here set on a file or a
// folder, and that the server does not have yet (nfs/waiting_attrs.go).
//
// WHY. Without a link the server cannot be asked. And with one, the end of a folder's
// uploads comes after the program is done with the folder: `cp -Rp` makes a folder,
// fills it, and gives it the rights and the date of the original at the end. The
// uploads that follow need the folder open (0555 refused each of them), and each of
// them moves its date.
//
// The wish outlives a restart and a kill. It belongs to the number of the file or
// folder, so a rename does not touch it. One row has both parts, because the look at
// the server that decides about one of them is the look for the other: each change of
// ours moves the server's change time, by which a later look would judge.
const waitingAttrsSchema = `CREATE TABLE IF NOT EXISTS waiting_attrs (
 inode INTEGER PRIMARY KEY, path TEXT NOT NULL, is_dir INTEGER NOT NULL, on_server INTEGER NOT NULL,
 sets_mode INTEGER NOT NULL, mode INTEGER NOT NULL, open_mode INTEGER NOT NULL, mode_at INTEGER NOT NULL,
 date INTEGER, was INTEGER NOT NULL, date_at INTEGER NOT NULL, ours INTEGER NOT NULL)`

// WaitingAttrs is what waits for one file or folder.
type WaitingAttrs struct {
	Inode uint64 // of the row when it was set
	Path  string // when it was set
	Dir   bool
	// OnServer is the server's number of a file, 0 when it was not known. A row can have
	// a number of this Mac only, and after a restart nothing leads from that to the other.
	OnServer uint64

	SetsMode bool
	Mode     fs.FileMode // the rights that it gets
	Open     fs.FileMode // the ones that the server has until then
	ModeAt   int64       // when they were set without the server (UnixNano); 0: the server was asked

	SetsDate bool
	Date     int64 // the date that it gets (UnixNano)
	Was      int64 // the one that this Mac knew before
	DateAt   int64 // when it was set
	// Ours: the server's date needs no further look. Whatever moved it since is an
	// upload of ours into the folder, as far as anybody can tell.
	Ours bool
}

type waitingAttrs struct {
	n  atomic.Int64 // how many there are: nearly always none
	mu sync.RWMutex
	m  map[uint64]WaitingAttrs
}

func (s *Store) loadWaitingAttrs() error {
	if _, err := s.db.Exec(waitingAttrsSchema); err != nil {
		return err
	}
	rows, err := s.db.Query(`SELECT inode, path, is_dir, on_server, sets_mode, mode, open_mode, mode_at, date IS NOT NULL, COALESCE(date, 0), was, date_at, ours FROM waiting_attrs`)
	if err != nil {
		return err
	}
	defer rows.Close()
	m := make(map[uint64]WaitingAttrs)
	for rows.Next() {
		var ino, server int64
		var mode, open uint32
		var w WaitingAttrs
		if err := rows.Scan(&ino, &w.Path, &w.Dir, &server, &w.SetsMode, &mode, &open, &w.ModeAt, &w.SetsDate, &w.Date, &w.Was, &w.DateAt, &w.Ours); err != nil {
			return err
		}
		w.Inode, w.OnServer, w.Mode, w.Open = uint64(ino), uint64(server), fs.FileMode(mode), fs.FileMode(open)
		m[w.Inode] = w
	}
	s.waitingAttrs.m = m
	s.waitingAttrs.n.Store(int64(len(m)))
	return rows.Err()
}

// WaitingAttrsOf returns what waits for the file or folder with this number.
func (s *Store) WaitingAttrsOf(inode uint64) (WaitingAttrs, bool) {
	if s.waitingAttrs.n.Load() == 0 {
		return WaitingAttrs{}, false
	}
	s.waitingAttrs.mu.RLock()
	defer s.waitingAttrs.mu.RUnlock()
	w, ok := s.waitingAttrs.m[inode]
	return w, ok
}

// rightsWait reports that the row of inode shows rights that the server does not have
// yet: news from there does not replace them.
func (s *Store) rightsWait(inode uint64) bool {
	w, ok := s.WaitingAttrsOf(inode)
	return ok && w.SetsMode
}

// ListWaitingAttrs returns everything that waits.
func (s *Store) ListWaitingAttrs() []WaitingAttrs {
	s.waitingAttrs.mu.RLock()
	defer s.waitingAttrs.mu.RUnlock()
	out := make([]WaitingAttrs, 0, len(s.waitingAttrs.m))
	for _, w := range s.waitingAttrs.m {
		out = append(out, w)
	}
	return out
}

// CountWaitingAttrs says for how many files and folders something waits.
func (s *Store) CountWaitingAttrs() int { return int(s.waitingAttrs.n.Load()) }

// ChangeWaitingAttrs changes what waits for inode in one step. change gets what is
// there (with nothing set when there is none). What sets nothing afterwards is
// dropped, and one with another number moves there.
func (s *Store) ChangeWaitingAttrs(inode uint64, change func(w *WaitingAttrs)) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	was, had := s.WaitingAttrsOf(inode)
	w := was
	w.Inode = inode
	change(&w)
	if w.Mode, w.Open = w.Mode.Perm(), w.Open.Perm(); !w.SetsMode {
		w.Mode, w.Open, w.ModeAt = 0, 0, 0
	}
	if !w.SetsDate {
		w.Date, w.Was, w.DateAt, w.Ours = 0, 0, 0, false
	}
	keep := w.SetsMode || w.SetsDate
	if had && keep && w == was || !had && !keep {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec(`DELETE FROM waiting_attrs WHERE inode=?`, int64(inode)); err == nil && keep {
		var date any
		if w.SetsDate {
			date = w.Date
		}
		_, err = tx.Exec(`INSERT OR REPLACE INTO waiting_attrs (inode, path, is_dir, on_server, sets_mode, mode, open_mode, mode_at, date, was, date_at, ours)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			int64(w.Inode), w.Path, w.Dir, int64(w.OnServer), w.SetsMode, uint32(w.Mode), uint32(w.Open), w.ModeAt, date, w.Was, w.DateAt, w.Ours)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		return fmt.Errorf("the rights and dates that wait: %w", err)
	}
	s.waitingAttrs.mu.Lock()
	defer s.waitingAttrs.mu.Unlock()
	delete(s.waitingAttrs.m, inode)
	if keep {
		s.waitingAttrs.m[w.Inode] = w
	}
	s.waitingAttrs.n.Store(int64(len(s.waitingAttrs.m)))
	return nil
}

// ShownDateWithChange returns the date that a program here gave the file or
// folder of inode while it waits, together with when that date was recorded
// so NFS ctime stays fresh when backdated and a directory's visibility overlay
// only supersedes a waiting date when a membership change happens after
// changedAt. The row keeps the server's date so a save over a file is compared
// with that one.
func (s *Store) ShownDateWithChange(inode uint64) (mtime, changedAt time.Time, ok bool) {
	w, ok := s.WaitingAttrsOf(inode)
	if !ok || !w.SetsDate {
		return time.Time{}, time.Time{}, false
	}
	var ct time.Time
	if w.DateAt > 0 {
		ct = time.Unix(0, w.DateAt)
	}
	return time.Unix(0, w.Date), ct, true
}

// ShownDate is the date that a program here gave the file or folder of inode,
// while it waits. The row keeps the server's: a save over a file is compared
// with that one.
func (s *Store) ShownDate(inode uint64) (time.Time, bool) {
	at, _, ok := s.ShownDateWithChange(inode)
	return at, ok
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
