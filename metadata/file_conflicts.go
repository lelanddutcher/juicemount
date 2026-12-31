package metadata

import (
	"database/sql"
	"fmt"
	"time"
)

// TWO VERSIONS OF ONE FILE.
//
// A save that finds another version on the server than the one it was made from
// goes to a conflict copy beside it (nfs/save_beside.go). The program that made it
// can still have its own version open and save again. Nobody at this Mac has seen
// the other version then, so that save must not replace it either. The record says
// so, until somebody here reads the file. It outlives a restart of the app, which
// the open document does too.

// FileConflict is a save of this Mac that went to a conflict copy.
type FileConflict struct {
	ID   int64
	Path string // the name, which has the other version
	Copy string // the name of this Mac's version
	// There is the server's file at Path when the save went aside.
	There uint64
	// Unseen: nobody at this Mac has read the other version since.
	Unseen bool
	// RowID is the save that brings the copy to the server.
	RowID int64
	// The copy as that save left it on the server; Ino is 0 before.
	Ino       uint64
	MtimeNs   int64
	Len       int64
	CreatedAt time.Time
}

// UnreadFile records that the server's file at Path has not been read on this
// Mac yet, without creating a conflict-copy entry in file_conflicts.
type UnreadFile struct {
	Path      string
	There     uint64
	CreatedAt time.Time
}

const fileConflictsSchema = `
CREATE TABLE IF NOT EXISTS file_conflicts (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    path         TEXT NOT NULL,
    copy         TEXT NOT NULL,
    there_ino    INTEGER NOT NULL,
    unseen       INTEGER NOT NULL,
    row_id       INTEGER NOT NULL,
    copy_ino     INTEGER NOT NULL DEFAULT 0,
    copy_mtime_ns INTEGER NOT NULL DEFAULT 0,
    copy_len     INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_file_conflicts_unseen ON file_conflicts(unseen) WHERE unseen<>0;
CREATE INDEX IF NOT EXISTS idx_file_conflicts_row ON file_conflicts(row_id);
CREATE TABLE IF NOT EXISTS unread_files (
    path         TEXT PRIMARY KEY,
    there_ino    INTEGER NOT NULL,
    created_at   INTEGER NOT NULL
);
`

// fileConflictsKept is how many records of conflicts that are over stay for the
// list in the app.
const fileConflictsKept = 200

// noteFileConflictTx records c. An unseen one of the same name ends: c stands for it.
func noteFileConflictTx(tx *sql.Tx, c FileConflict) error {
	if _, err := tx.Exec(`DELETE FROM unread_files WHERE path=?`, c.Path); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM file_conflicts WHERE path=? AND copy=? AND unseen<>0`, c.Path, c.Copy); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE file_conflicts SET unseen=0 WHERE path=? AND unseen<>0`, c.Path); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO file_conflicts(path, copy, there_ino, unseen, row_id, copy_ino, copy_mtime_ns, copy_len, created_at)
	 VALUES(?,?,?,?,?,?,?,?,?)`, c.Path, c.Copy, int64(c.There), c.Unseen, c.RowID, int64(c.Ino), c.MtimeNs, c.Len, time.Now().Unix()); err != nil { //nolint:gosec // two's complement in the table
		return err
	}
	_, err := tx.Exec(`DELETE FROM file_conflicts WHERE unseen=0 AND id<=(SELECT MAX(id) FROM file_conflicts)-?`, fileConflictsKept)
	return err
}

// NoteFileConflict records a conflict of a save that is on the server already, or
// whose row did not move.
func (s *SpoolStore) NoteFileConflict(c FileConflict) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("spool file conflict %q: %w", c.Path, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := noteFileConflictTx(tx, c); err != nil {
		return fmt.Errorf("spool file conflict %q: %w", c.Path, err)
	}
	return tx.Commit()
}

// NoteKeptVersion records, for the list in the app, that a teammate's version of path
// has the name copied now. It says nothing about the version at path.
func (s *SpoolStore) NoteKeptVersion(path, copied string, inode uint64) error {
	return s.execConflict(`INSERT INTO file_conflicts(path, copy, there_ino, unseen, row_id, copy_ino, created_at) VALUES(?,?,0,0,0,?,?)`,
		path, copied, int64(inode), time.Now().Unix()) //nolint:gosec // two's complement in the table
}

// SaveBeside gives the save of row c.RowID, which is waiting or being sent at
// c.Path, the name c.Copy, and records the conflict in the same transaction. base
// is what the save expects at its new name; the claim of a file that it has on the
// server stays with it when base is claimed. The row is ready then.
func (s *SpoolStore) SaveBeside(c FileConflict, base SpoolBase, epoch uint64) (SpoolPathMigration, error) {
	moved, err := s.migrateActive(c.Path, c.Copy, c.RowID, func(string, SpoolBase, uint64) (SpoolBase, uint64) { return base, epoch }, nil,
		func(tx *sql.Tx, m SpoolPathMigration) error {
			c.RowID = m.NewID
			// The tries and the pause were those of the former name.
			if _, err := tx.Exec(`UPDATE spool_entries SET drain_attempts=0, last_error='', pause_since_ns=0, retry_after_ns=0 WHERE id=?`, m.NewID); err != nil {
				return err
			}
			return noteFileConflictTx(tx, c)
		})
	switch {
	case err != nil:
		return SpoolPathMigration{}, err
	case len(moved) != 1:
		return SpoolPathMigration{}, fmt.Errorf("spool save beside %q: row %d is not waiting there: %w", c.Path, c.RowID, sql.ErrNoRows)
	}
	return moved[0], nil
}

// FileConflictSent records how the save of row left its copy on the server.
func (s *SpoolStore) FileConflictSent(rowID int64, ino uint64, mtimeNs, length int64) error {
	return s.execConflict(`UPDATE file_conflicts SET copy_ino=?, copy_mtime_ns=?, copy_len=? WHERE row_id=?`, int64(ino), mtimeNs, length, rowID) //nolint:gosec // two's complement in the table
}

// FileConflictOver ends the unseen conflict at path: somebody read the file there,
// or it is gone.
func (s *SpoolStore) FileConflictOver(path string) error {
	return s.execConflict(`UPDATE file_conflicts SET unseen=0 WHERE path=? AND unseen<>0`, path)
}

// MoveFileConflict follows a rename of the name or of the copy.
func (s *SpoolStore) MoveFileConflict(id int64, path, copied string) error {
	return s.execConflict(`UPDATE file_conflicts SET path=?, copy=? WHERE id=?`, path, copied, id)
}

func (s *SpoolStore) execConflict(query string, args ...any) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(query, args...); err != nil {
		return fmt.Errorf("spool file conflict: %w", err)
	}
	return nil
}

// UnseenFileConflicts returns the conflicts whose other version nobody here read.
func (s *SpoolStore) UnseenFileConflicts() ([]FileConflict, error) {
	return s.fileConflicts(`WHERE unseen<>0 ORDER BY id`)
}

// NoteUnreadFile records that the server's file there at path has not been read
// on this Mac yet. Stored separately from file_conflicts so unread markers never
// appear in the menu, never evict conflict history, and stay invisible to older
// builds.
func (s *SpoolStore) NoteUnreadFile(path string, there uint64) error {
	return s.execConflict(`INSERT INTO unread_files(path, there_ino, created_at) VALUES(?,?,?)
	 ON CONFLICT(path) DO UPDATE SET there_ino=excluded.there_ino, created_at=excluded.created_at`,
		path, int64(there), time.Now().Unix()) //nolint:gosec // two's complement in the table
}

// UnreadFileOver removes the unread marker for path once read or deleted.
func (s *SpoolStore) UnreadFileOver(path string) error {
	return s.execConflict(`DELETE FROM unread_files WHERE path=?`, path)
}

// MoveUnreadFile follows a rename of an unread file or its parent folder.
func (s *SpoolStore) MoveUnreadFile(oldPath, newPath string) error {
	return s.execConflict(`UPDATE OR REPLACE unread_files SET path=? WHERE path=?`, newPath, oldPath)
}

// ListUnreadFiles returns all unread server files that have no conflict copy yet.
func (s *SpoolStore) ListUnreadFiles() ([]UnreadFile, error) {
	rows, err := s.db.Query(`SELECT path, there_ino, created_at FROM unread_files ORDER BY path`)
	if err != nil {
		return nil, fmt.Errorf("spool unread files: %w", err)
	}
	defer rows.Close()
	var out []UnreadFile
	for rows.Next() {
		var u UnreadFile
		var there, created int64
		if err := rows.Scan(&u.Path, &there, &created); err != nil {
			return nil, err
		}
		u.There, u.CreatedAt = uint64(there), time.Unix(created, 0) //nolint:gosec // two's complement in the table
		out = append(out, u)
	}
	return out, rows.Err()
}

// ListFileConflicts returns the newest conflicts first.
func (s *SpoolStore) ListFileConflicts(limit int) ([]FileConflict, error) {
	return s.fileConflicts(`ORDER BY id DESC LIMIT ?`, limit)
}

// FileConflictOfRow returns the conflict whose copy the save rowID brings, or nil.
func (s *SpoolStore) FileConflictOfRow(rowID int64) (*FileConflict, error) {
	list, err := s.fileConflicts(`WHERE row_id=? ORDER BY id DESC LIMIT 1`, rowID)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (s *SpoolStore) fileConflicts(where string, args ...any) (out []FileConflict, _ error) {
	rows, err := s.db.Query(`SELECT id, path, copy, there_ino, unseen, row_id, copy_ino, copy_mtime_ns, copy_len, created_at FROM file_conflicts `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("spool file conflicts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var c FileConflict
		var there, ino, created int64
		if err := rows.Scan(&c.ID, &c.Path, &c.Copy, &there, &c.Unseen, &c.RowID, &ino, &c.MtimeNs, &c.Len, &created); err != nil {
			return nil, err
		}
		c.There, c.Ino, c.CreatedAt = uint64(there), uint64(ino), time.Unix(created, 0) //nolint:gosec // two's complement in the table
		out = append(out, c)
	}
	return out, rows.Err()
}

// SetWaitingBase gives a save that is not being sent another base.
func (s *SpoolStore) SetWaitingBase(id int64, base SpoolBase) error {
	bIno, bMt, bCt, bLen := base.columns()
	return s.execConflict(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?, base_blocks=?
	 WHERE id=? AND drain_state IN ('writing','ready') AND retired_by=0`, bIno, bMt, bCt, bLen, base.CtimeNs, base.blocksColumn(), id)
}

// RetireConflictCopies ends the rows of older versions whose save was published as
// a conflict copy. Such a row kept its name from showing the server's file. marker
// is the text in their error.
func (s *SpoolStore) RetireConflictCopies(marker string) (int64, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.Exec(`UPDATE spool_entries SET retired_by=id WHERE drain_state='failed' AND retired_by=0
	 AND qualification_hold='' AND clone_hold='' AND replacement_publication_required=0 AND instr(last_error, ?)>0`, marker)
	if err != nil {
		return 0, fmt.Errorf("spool retire conflict copies: %w", err)
	}
	return res.RowsAffected()
}
