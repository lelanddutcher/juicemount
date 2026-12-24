package metadata

import (
	"database/sql"
	"errors"
	"fmt"
)

// Files on the server that hold half an upload.
//
// An upload that rewrites the server's own file in place leaves it half old and
// half new when it stops. The row of the save is not a safe place for that fact:
// a newer save under the name deletes the row, and the file can get another name.
// So the fact belongs to the file, by its number on the server (JuiceFS never
// uses a number twice), and not to a name. nfs/half_written.go refuses to serve
// such a file.
//
// A record starts before the first byte changes (claimDrainBase). It ends when
//   - an upload that claimed the file finishes (trigger half_written_whole);
//   - another client writes the file: it no longer has the length and the date
//     that this Mac left (StillHalfWritten);
//   - a person moves or deletes the failed save that has the file's name; the
//     window says that the server's version is damaged (trigger
//     half_written_told);
//   - no unfinished save is left (DropHalfWritten), so a record never outlives
//     the list in the menu.
//
// A file that is replaced or removed takes its number with it: the next file
// under the name has another one, and no record.

const halfWrittenSchema = `
CREATE TABLE server_half_written (
    ino         INTEGER PRIMARY KEY,
    -- the file as this Mac left it; known after the first look (seen=1)
    seen        INTEGER NOT NULL DEFAULT 0,
    size        INTEGER NOT NULL DEFAULT 0,
    mtime_ns    INTEGER NOT NULL DEFAULT 0,
    -- the failed save that a person decides about, 0 = the one that claimed it
    spool_id    INTEGER NOT NULL DEFAULT 0
);
CREATE TRIGGER half_written_whole AFTER UPDATE OF drain_state, claim_done ON spool_entries
WHEN NEW.base_ino>0 AND (NEW.drain_state='done' OR NEW.claim_done=1) BEGIN
 DELETE FROM server_half_written WHERE ino=NEW.base_ino;
END;
CREATE TRIGGER half_written_told AFTER DELETE ON spool_entries
WHEN OLD.drain_state='failed' AND OLD.retired_by=0 BEGIN
 DELETE FROM server_half_written WHERE spool_id=OLD.id OR ino=OLD.base_ino;
END;
`

// initHalfWritten makes the table once, with the uploads that an earlier
// version left unfinished.
func initHalfWritten(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var there bool
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='server_half_written')`).Scan(&there); err != nil || there {
		return err
	}
	if _, err := tx.Exec(halfWrittenSchema); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO server_half_written(ino) SELECT base_ino FROM spool_entries
 WHERE base_ino>0 AND base_ctime_ns=? AND base_mtime_ns<>? AND claim_done=0 AND drain_state<>'done'`,
		spoolBaseCtimeClaim, spoolBaseClaimStaged); err != nil {
		return err
	}
	return tx.Commit()
}

// HalfWritten reports whether the server's file ino holds half an upload.
func (s *SpoolStore) HalfWritten(ino uint64) (bool, error) {
	var half bool
	if err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM server_half_written WHERE ino=?)`, int64(ino)).Scan(&half); err != nil {
		return false, fmt.Errorf("half-written file %d: %w", ino, err)
	}
	return half, nil
}

// HalfWrittenFiles returns the numbers of all such files.
func (s *SpoolStore) HalfWrittenFiles() ([]int64, error) {
	return s.queryIDs(`SELECT ino FROM server_half_written`)
}

// StillHalfWritten is HalfWritten for a file as the server has it now. The first
// look at a file records its length and date: this Mac wrote it last. When they
// differ later, another client has written it, and the record ends.
func (s *SpoolStore) StillHalfWritten(ino uint64, size, mtimeNs int64) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var seen bool
	var wasSize, wasMtime int64
	err := s.db.QueryRow(`SELECT seen,size,mtime_ns FROM server_half_written WHERE ino=?`, int64(ino)).Scan(&seen, &wasSize, &wasMtime)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err == nil && !seen {
		_, err = s.db.Exec(`UPDATE server_half_written SET seen=1,size=?,mtime_ns=? WHERE ino=?`, size, mtimeNs, int64(ino))
	} else if err == nil && (size != wasSize || mtimeNs != wasMtime) {
		if _, err = s.db.Exec(`DELETE FROM server_half_written WHERE ino=?`, int64(ino)); err == nil {
			return false, nil
		}
	}
	if err != nil {
		return true, fmt.Errorf("half-written file %d: %w", ino, err)
	}
	return true, nil
}

// TellHalfWritten notes that the window about the failed save id says that the
// server's file ino is damaged. The record then ends with the row of the save.
func (s *SpoolStore) TellHalfWritten(ino uint64, id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`UPDATE server_half_written SET spool_id=? WHERE ino=?`, id, int64(ino)); err != nil {
		return fmt.Errorf("half-written file %d: %w", ino, err)
	}
	return nil
}

// DropHalfWritten ends every record when no unfinished save is left: then no
// upload can end one, and no window can say why a file does not open.
func (s *SpoolStore) DropHalfWritten() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM server_half_written
 WHERE NOT EXISTS (SELECT 1 FROM spool_entries WHERE drain_state<>'done')`); err != nil {
		return fmt.Errorf("drop half-written records: %w", err)
	}
	return nil
}
