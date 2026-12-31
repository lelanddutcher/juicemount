package metadata

import (
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Setting one file aside.
//
// A start-up check that finds one file it cannot finish must not refuse the
// volume. It sets that file aside: the bytes and the row stay, the row becomes
// failed with a qualification hold (no automatic or manual upload), and the
// reason is shown as the row's error in GET /spool. The rest of the volume
// starts. Only a fault of the database itself still refuses.
//
// A file in the spool folder that has no row is recorded in set_aside_files.

// SetAside holds one row whatever else owns it. The reason is for the user.
func (s *SpoolStore) SetAside(id int64, reason string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.setAsideLocked(id, reason)
}

func (s *SpoolStore) setAsideLocked(id int64, reason string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("set aside row %d: %w", id, err)
	}
	defer tx.Rollback()
	// A done row is on the server; it never becomes a failed save.
	res, err := tx.Exec(`UPDATE spool_entries SET drain_state=?,qualification_hold=?,last_error=?,updated_at=?
 WHERE id=? AND qualification_hold='' AND drain_state<>'done'`, DrainFailed, reason, reason, time.Now().Unix(), id)
	if err != nil {
		return fmt.Errorf("set aside row %d: %w", id, err)
	}
	// The row's own hold replaces a completion hold, which would otherwise
	// refuse every later decision about the row.
	if _, err := tx.Exec(`DELETE FROM spool_completion_holds WHERE spool_id=? AND kind='legacy' AND birth_id=''
 AND EXISTS (SELECT 1 FROM spool_entries r WHERE r.id=spool_id AND r.drain_state<>'done')`, id); err != nil {
		return fmt.Errorf("set aside row %d: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("set aside row %d: %w", id, err)
	}
	if n, _ := res.RowsAffected(); n == 1 {
		jmlog.Warn("spool: one file set aside; its bytes stay on this Mac and the volume starts",
			"spool_id", id, "reason", reason)
	}
	return nil
}

// spoolFaultRules select rows that boot recovery cannot finish. Each names the
// spool rows of one unfinished record; the record itself stays.
var spoolFaultRules = []struct{ reason, rows string }{
	{"Part of this file's copy on this Mac was already freed during its upload, so the copy is not complete.",
		`SELECT id FROM spool_entries WHERE NOT ` + selfContained + ` AND drain_state<>'done'`},
	{"This save was not finished when the app stopped.",
		`SELECT spool_id FROM spool_bindings WHERE birth_id<>'' OR phase='publishing'`},
	{"The upload of this file was not finished when the app stopped.",
		`SELECT spool_id FROM spool_custody WHERE phase<>'published'`},
	{"The upload of this file was not confirmed when the app stopped.",
		`SELECT spool_id FROM spool_completion_holds WHERE kind<>'legacy' OR birth_id<>''
 UNION SELECT spool_id FROM bound_completion_effects WHERE phase<>'retired'`},
}

// CheckSpoolRecovery runs before the volume serves. It sets aside every row
// whose unfinished record this build cannot complete. An error means the
// database could not be read or written, never that one file has a problem.
func (s *Store) CheckSpoolRecovery() error { return NewSpoolStore(s.db).SetAsideFaults() }

// SetAsideFaults is CheckSpoolRecovery for a caller that holds the SpoolStore.
// Run it only while no writer and no drainer is active.
func (s *SpoolStore) SetAsideFaults() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for _, rule := range spoolFaultRules {
		ids, err := s.queryIDs(rule.rows)
		if err != nil {
			return fmt.Errorf("check spool recovery: %w", err)
		}
		for _, id := range ids {
			if err := s.setAsideLocked(id, rule.reason); err != nil {
				return err
			}
		}
	}
	// An upload whose completion did not commit is an ordinary interrupted
	// upload: the source is whole and the drainer checks the server copy
	// again. Holds of done rows stay; the drainer finishes those.
	_, err := s.db.Exec(`DELETE FROM spool_completion_holds WHERE kind='legacy' AND birth_id=''
 AND NOT EXISTS (SELECT 1 FROM spool_entries r WHERE r.id=spool_id AND r.drain_state='done')`)
	if err != nil {
		return fmt.Errorf("check spool recovery: %w", err)
	}
	return nil
}

func (s *SpoolStore) queryIDs(query string) ([]int64, error) {
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// SetAsideFile is a file kept in the spool folder without a row of its own.
type SetAsideFile struct {
	Path   string // the volume path, or "" when only the file is known
	File   string // where the bytes are now
	Size   int64
	Reason string
	At     time.Time
}

// RecordSetAsideFiles adds files to the list shown in GET /spool. The records
// are on the disk when it returns: the caller may move a file next, and a power
// cut must not keep the move and lose the record. A wrong database can meet
// thousands of files, so all of them share one flush.
func (s *SpoolStore) RecordSetAsideFiles(files []SetAsideFile) error {
	if len(files) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.recordSetAsideFilesLocked(files); err != nil {
		return fmt.Errorf("record %d set-aside file(s): %w", len(files), err)
	}
	jmlog.Warn("spool: files set aside; the volume starts", "count", len(files),
		"first_file", files[0].File, "first_path", files[0].Path, "first_reason", files[0].Reason)
	return nil
}

func (s *SpoolStore) recordSetAsideFilesLocked(files []SetAsideFile) error {
	return s.flushedTx(func(tx *sql.Tx) error { return putSetAsideFiles(tx, files) })
}

func putSetAsideFiles(tx *sql.Tx, files []SetAsideFile) error {
	for _, f := range files {
		// A line without a name keeps the name and the reason of the one before: the
		// scan of the folder finds a file again whose save it cannot name any more.
		if _, err := tx.Exec(`INSERT INTO set_aside_files(file,path,size,reason,created_at) VALUES(?,?,?,?,?)
 ON CONFLICT(file) DO UPDATE SET size=excluded.size,
 reason=CASE WHEN excluded.path='' AND path<>'' THEN reason ELSE excluded.reason END,
 path=CASE WHEN excluded.path='' THEN path ELSE excluded.path END`,
			f.File, f.Path, f.Size, f.Reason, time.Now().Unix()); err != nil {
			return err
		}
	}
	return nil
}

// ListSetAsideFiles returns the newest recorded files first, without the kept saves whose
// move still waits for the server (kept_saves.go).
func (s *SpoolStore) ListSetAsideFiles(limit int) ([]SetAsideFile, error) {
	rows, err := s.db.Query(`SELECT path,file,size,reason,created_at FROM set_aside_files
 WHERE file NOT IN (SELECT k.value FROM waiting_moves, json_each(waiting_moves.kept) AS k) ORDER BY created_at DESC,file LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list set-aside files: %w", err)
	}
	defer rows.Close()
	var out []SetAsideFile
	for rows.Next() {
		var f SetAsideFile
		var at int64
		if err := rows.Scan(&f.Path, &f.File, &f.Size, &f.Reason, &at); err != nil {
			return nil, err
		}
		f.At = time.Unix(at, 0)
		out = append(out, f)
	}
	return out, rows.Err()
}

// SetAsideFileByPath returns any existing set_aside_files record for file so
// boot recovery preserves a previously recorded reason instead of overwriting it.
func (s *SpoolStore) SetAsideFileByPath(file string) (SetAsideFile, bool, error) {
	var f SetAsideFile
	var at int64
	err := s.db.QueryRow(`SELECT path,file,size,reason,created_at FROM set_aside_files WHERE file=?`, file).
		Scan(&f.Path, &f.File, &f.Size, &f.Reason, &at)
	if errors.Is(err, sql.ErrNoRows) {
		return SetAsideFile{}, false, nil
	}
	if err != nil {
		return SetAsideFile{}, false, fmt.Errorf("lookup set-aside file %s: %w", file, err)
	}
	f.At = time.Unix(at, 0)
	return f, true, nil
}

// HeldCompletions returns the done rows whose last upload step (attributes,
// removal of the local copy) did not finish.
func (s *SpoolStore) HeldCompletions() ([]int64, error) {
	return s.queryIDs(`SELECT h.spool_id FROM spool_completion_holds h JOIN spool_entries r ON r.id=h.spool_id
 WHERE h.kind='legacy' AND h.birth_id='' AND r.drain_state='done' AND r.retired_by=0
 AND r.replacement_witness IS NULL`)
}

// HeldCompletion returns the committed receipt of a done row that is still
// held, or found=false when no hold is left. current reports that the mirror
// still shows the generation the receipt published.
func (s *SpoolStore) HeldCompletion(row *SpoolRow) (item DrainCommitItem, res DrainCommitResult, current, found bool, err error) {
	item = DrainCommitItem{SpoolID: row.ID, NFSPath: row.NFSPath, SpoolFile: row.SpoolFile, Size: row.Size}
	var inode, mode int64
	err = s.db.QueryRow(`SELECT completion_id,incarnation,published_revision,original_inode,original_mode,backing_identity
 FROM spool_completion_holds WHERE spool_id=? AND kind='legacy' AND birth_id=''`, row.ID).
		Scan(&res.CompletionID, &res.Published.Incarnation, &res.Published.Revision, &inode, &mode, &item.BackingIdentity)
	if errors.Is(err, sql.ErrNoRows) {
		return item, res, false, false, nil
	}
	if err != nil {
		return item, res, false, false, err
	}
	res.SpoolID, res.Done, res.Published.Path = row.ID, true, row.NFSPath
	res.Inode, res.Mode, res.Size, res.BackingIdentity = uint64(inode), fs.FileMode(uint32(mode)), row.Size, item.BackingIdentity
	e, err := scanEntry(s.db.QueryRow(`SELECT `+serveColumns+` FROM entries WHERE path=?`, row.NFSPath))
	if err == nil {
		item.Mtime, res.Mtime = e.Mtime, e.Mtime
		current = e.Version == res.Published && e.Size == row.Size
	} else if !errors.Is(err, sql.ErrNoRows) {
		return item, res, false, false, err
	}
	return item, res, current, true, nil
}

// ReleaseUncommittedCompletion drops the hold of an upload that is still
// draining, so the drainer can requeue it. A done row keeps its hold.
func (s *SpoolStore) ReleaseUncommittedCompletion(id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM spool_completion_holds WHERE spool_id=? AND kind='legacy' AND birth_id=''
 AND EXISTS (SELECT 1 FROM spool_entries r WHERE r.id=spool_id AND r.drain_state='draining')`, id)
	return err
}
