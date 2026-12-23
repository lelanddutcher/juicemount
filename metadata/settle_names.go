package metadata

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// HasUnfinishedChange reports whether name has a durable record of a change
// whose outcome is not known: a create that was reserved but not published, or
// an in-place write that was begun but not completed.
func (s *Store) HasUnfinishedChange(name string) (bool, error) {
	var held bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM online_mutations WHERE path=?)
 OR EXISTS(SELECT 1 FROM prepared_creates WHERE path=?)`, name, name).Scan(&held)
	return held, err
}

// LookupDurable returns the row of name in the database, or nil when there is
// none. Memory can lack a row that the database has: a row is taken from memory
// alone when its inode turns up under another name.
func (s *Store) LookupDurable(name string) (*Entry, error) {
	e, err := scanEntry(s.db.QueryRow(`SELECT `+serveColumns+` FROM entries WHERE path=?`, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return e, err
}

// HeldCopyUnproved is the last_error of an uploaded row whose copy on the
// server must be read before the local copy may go: the last close of the
// uploaded file reported an error.
const HeldCopyUnproved = "the server's copy is not proven: closing it after the upload failed"

// MarkHeldCopyUnproved records that, also for the next start.
func (s *SpoolStore) MarkHeldCopyUnproved(id int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`UPDATE spool_entries SET last_error=? WHERE id=? AND drain_state=? AND retired_by=0`, HeldCopyUnproved, id, DrainDone)
	return err
}

// ReopenDrainCompletion takes back a completed upload whose file the volume
// does not have. The row returns to 'draining', so an ordinary retry sends the
// bytes again, and its completion record goes in the same transaction. Only the
// exact completion that the caller holds is taken back.
func (s *SpoolStore) ReopenDrainCompletion(item DrainCommitItem, result DrainCommitResult) error {
	owner := s.owner.Load()
	if owner == nil {
		return ErrMirrorConflict
	}
	owner.replacementObservationMu.Lock()
	defer owner.replacementObservationMu.Unlock()
	owner.writeMu.Lock()
	defer owner.writeMu.Unlock()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.validateDrainCompletionLocked(item, result); err != nil {
		return err
	}
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), `PRAGMA synchronous=FULL`); err != nil {
		return err
	}
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`DELETE FROM spool_completion_holds WHERE completion_id=? AND spool_id=?`, result.CompletionID, item.SpoolID)
	if err != nil {
		return err
	}
	if err := exactlyOneRow(res); err != nil {
		return err
	}
	if res, err = tx.Exec(`UPDATE spool_entries SET drain_state=?,updated_at=? WHERE id=? AND drain_state=? AND retired_by=0`,
		DrainDraining, time.Now().Unix(), item.SpoolID, DrainDone); err != nil {
		return err
	}
	if err := exactlyOneRow(res); err != nil {
		return err
	}
	return tx.Commit()
}
