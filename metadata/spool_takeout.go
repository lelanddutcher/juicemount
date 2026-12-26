package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Taking a save out of the spool.
//
// A person can move a save that cannot be uploaded to a folder of this Mac. The
// file moves by a rename, and the row that owns it is deleted afterwards. A
// crash in between must not leave a row whose file is gone without a word, so
// the move is on the disk as a record before it starts (SpoolStore.TakeOut) and
// the next start ends it (Takeouts, FinishTakeout, ForgetTakeout).

// Takeout is one recorded move out of the spool.
type Takeout struct {
	Source  string // the local copy in the spool folder
	Dest    string // where it goes
	Path    string // its name in the volume
	SpoolID int64  // its row, or 0 for a file in set_aside_files
}

// ErrTakeoutChanged: the save is no longer as it was listed. Nothing moved.
var ErrTakeoutChanged = errors.New("this save changed meanwhile")

// TakeOut moves one local copy with move and deletes the row, or the record,
// that owned it. row is nil for a file in set_aside_files.
//
// The order is what makes a crash safe: the record is flushed before the move,
// and the row goes after it. moved=false means that the file is still at its
// old place and nothing changed. moved=true with an error means that the file
// has moved but its row is still there: the next start deletes it.
//
// move reports whether the file left its old place, also when it then fails.
// Every other change of a row waits meanwhile, so move must only rename.
func (s *SpoolStore) TakeOut(t Takeout, row *SpoolRow, move func() (moved bool, err error)) (moved bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if row != nil {
		if t.SpoolID != row.ID {
			return false, fmt.Errorf("take out row %d: the record names row %d", row.ID, t.SpoolID)
		}
		if err := s.checkReplacementLocked(row.ID); err != nil {
			return false, err
		}
		if err := rejectCompletionHold(s.db, row.ID); err != nil {
			return false, err
		}
	}
	err = s.flushedTx(func(tx *sql.Tx) error {
		if row != nil {
			var same bool
			if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries
 WHERE id=? AND drain_state=? AND qualification_hold=? AND spool_file=? AND nfs_path=?)`,
				row.ID, DrainFailed, row.QualificationHold, row.SpoolFile, row.NFSPath).Scan(&same); err != nil {
				return err
			} else if !same {
				return ErrTakeoutChanged
			}
		}
		_, err := tx.Exec(`INSERT INTO spool_takeouts(source,dest,path,spool_id) VALUES(?,?,?,?)
 ON CONFLICT(source) DO UPDATE SET dest=excluded.dest,path=excluded.path,spool_id=excluded.spool_id`,
			t.Source, t.Dest, t.Path, t.SpoolID)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("take out %q: %w", t.Path, err)
	}
	moved, err = move()
	if !moved {
		return false, errors.Join(err, s.forgetTakeoutLocked(t.Source))
	}
	if err != nil {
		return true, err
	}
	return true, s.finishTakeoutLocked(t)
}

// Takeouts returns the moves that a stop interrupted.
func (s *SpoolStore) Takeouts() ([]Takeout, error) {
	rows, err := s.db.Query(`SELECT source,dest,path,spool_id FROM spool_takeouts ORDER BY source`)
	if err != nil {
		return nil, fmt.Errorf("list takeouts: %w", err)
	}
	defer rows.Close()
	var out []Takeout
	for rows.Next() {
		var t Takeout
		if err := rows.Scan(&t.Source, &t.Dest, &t.Path, &t.SpoolID); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// NoteTakeoutFolder records, before the first copy, a folder that moves fill. A
// stop in the middle of a copy leaves a part of the file there, and only this
// record leads the next start to it.
func (s *SpoolStore) NoteTakeoutFolder(folder string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.flushedTx(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT OR IGNORE INTO spool_takeout_folders(folder) VALUES(?)`, folder)
		return err
	}); err != nil {
		return fmt.Errorf("note takeout folder: %w", err)
	}
	return nil
}

// TakeoutFolders returns the folders whose moves did not end.
func (s *SpoolStore) TakeoutFolders() ([]string, error) {
	rows, err := s.db.Query(`SELECT folder FROM spool_takeout_folders ORDER BY folder`)
	if err != nil {
		return nil, fmt.Errorf("list takeout folders: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var folder string
		if err := rows.Scan(&folder); err != nil {
			return nil, err
		}
		out = append(out, folder)
	}
	return out, rows.Err()
}

// ForgetTakeoutFolder: nothing unfinished is left in folder.
func (s *SpoolStore) ForgetTakeoutFolder(folder string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM spool_takeout_folders WHERE folder=?`, folder); err != nil {
		return fmt.Errorf("forget takeout folder: %w", err)
	}
	return nil
}

// FinishTakeout deletes the owner of a file that did move, and the record.
func (s *SpoolStore) FinishTakeout(t Takeout) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.finishTakeoutLocked(t)
}

func (s *SpoolStore) finishTakeoutLocked(t Takeout) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("finish takeout: %w", err)
	}
	defer tx.Rollback()
	if t.SpoolID != 0 {
		_, err = tx.Exec(`DELETE FROM spool_entries WHERE id=? AND drain_state=?`, t.SpoolID, DrainFailed)
	} else {
		_, err = tx.Exec(`DELETE FROM set_aside_files WHERE file=?`, t.Source)
	}
	if err == nil {
		_, err = tx.Exec(`DELETE FROM spool_takeouts WHERE source=?`, t.Source)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		return fmt.Errorf("finish takeout of %q: %w", t.Path, err)
	}
	return nil
}

// ForgetTakeout drops the record of a move that did not happen.
func (s *SpoolStore) ForgetTakeout(source string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.forgetTakeoutLocked(source)
}

func (s *SpoolStore) forgetTakeoutLocked(source string) error {
	if _, err := s.db.Exec(`DELETE FROM spool_takeouts WHERE source=?`, source); err != nil {
		return fmt.Errorf("forget takeout: %w", err)
	}
	return nil
}

// ForgetSetAsideFile takes a file out of the list that GET /spool shows.
func (s *SpoolStore) ForgetSetAsideFile(file string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM set_aside_files WHERE file=?`, file); err != nil {
		return fmt.Errorf("forget set-aside file: %w", err)
	}
	return nil
}

// flushedTx runs fn in a transaction that is on the disk when it returns. On macOS the
// commit itself stops at the cache of the disk, so the log is flushed after it.
func (s *SpoolStore) flushedTx(fn func(*sql.Tx) error) error {
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `PRAGMA synchronous=FULL`); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if owner := s.owner.Load(); owner != nil {
		return owner.FlushLog()
	}
	return nil
}
