package metadata

import (
	"database/sql"
	"encoding/hex"
	"fmt"
)

// lateRenamesSchema persists first-try observations of NFS RENAME requests
// that were answered "try later" (JUKEBOX) so an app restart during a retry
// storm does not treat the next retry as a fresh first try and overwrite a
// teammate's file that arrived meanwhile (nfs/late_rename.go).
//
// The table is additive; an older build ignores it cleanly.
const lateRenamesSchema = `
CREATE TABLE IF NOT EXISTS late_rename_observations (
    principal       TEXT NOT NULL,
    from_parent_ino INTEGER NOT NULL,
    from_fallback   TEXT NOT NULL DEFAULT '',
    from_name       TEXT NOT NULL,
    to_parent_ino   INTEGER NOT NULL,
    to_fallback     TEXT NOT NULL DEFAULT '',
    to_name         TEXT NOT NULL,
    observed_at_ns  INTEGER NOT NULL,
    expires_at_ns   INTEGER NOT NULL,
    payload         BLOB NOT NULL,
    PRIMARY KEY (principal, from_parent_ino, from_fallback, from_name, to_parent_ino, to_fallback, to_name)
);
CREATE INDEX IF NOT EXISTS idx_late_rename_expires ON late_rename_observations(expires_at_ns);
`

// LateRenameKey is the durable primary key of one remembered late rename.
type LateRenameKey struct {
	Principal     string
	FromParentIno uint64
	FromFallback  string
	FromName      string
	ToParentIno   uint64
	ToFallback    string
	ToName        string
}

// LateRenameRow is one persisted first-try observation with its wall-clock
// observation and expiry timestamps.
type LateRenameRow struct {
	Key          LateRenameKey
	ObservedAtNs int64
	ExpiresAtNs  int64
	Payload      []byte
}

func encodeLateRenamePrincipal(p string) string {
	return hex.EncodeToString([]byte(p))
}

func decodeLateRenamePrincipal(raw string) (string, error) {
	b, err := hex.DecodeString(raw)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// LoadLateRenames prunes expired or malformed rows and returns all remaining
// unexpired late-rename observations ordered oldest-first.
func (s *SpoolStore) LoadLateRenames(nowNs int64) ([]LateRenameRow, error) {
	if s == nil || s.db == nil {
		return nil, nil
	}
	s.lateRenamesMu.Lock()
	defer s.lateRenamesMu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return nil, fmt.Errorf("late renames load begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM late_rename_observations WHERE expires_at_ns <= ? OR observed_at_ns <= 0 OR expires_at_ns <= observed_at_ns`, nowNs); err != nil {
		return nil, fmt.Errorf("late renames prune expired: %w", err)
	}

	rows, err := tx.Query(`SELECT principal, from_parent_ino, from_fallback, from_name, to_parent_ino, to_fallback, to_name, observed_at_ns, expires_at_ns, payload
 FROM late_rename_observations ORDER BY observed_at_ns ASC`)
	if err != nil {
		return nil, fmt.Errorf("late renames select: %w", err)
	}

	type badKey struct {
		rawPrincipal  string
		fromParentIno int64
		fromFallback  string
		fromName      string
		toParentIno   int64
		toFallback    string
		toName        string
	}
	var out []LateRenameRow
	var corrupt []badKey
	for rows.Next() {
		var rawPrincipal string
		var fromIno, toIno int64
		var row LateRenameRow
		if err := rows.Scan(&rawPrincipal, &fromIno, &row.Key.FromFallback, &row.Key.FromName,
			&toIno, &row.Key.ToFallback, &row.Key.ToName, &row.ObservedAtNs, &row.ExpiresAtNs, &row.Payload); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("late renames scan: %w", err)
		}
		principal, decErr := decodeLateRenamePrincipal(rawPrincipal)
		if decErr != nil {
			corrupt = append(corrupt, badKey{
				rawPrincipal:  rawPrincipal,
				fromParentIno: fromIno,
				fromFallback:  row.Key.FromFallback,
				fromName:      row.Key.FromName,
				toParentIno:   toIno,
				toFallback:    row.Key.ToFallback,
				toName:        row.Key.ToName,
			})
			continue
		}
		row.Key.Principal = principal
		row.Key.FromParentIno = uint64(fromIno) //nolint:gosec // two's complement, as written
		row.Key.ToParentIno = uint64(toIno)     //nolint:gosec // two's complement, as written
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("late renames rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("late renames close: %w", err)
	}

	for _, b := range corrupt {
		if _, err := tx.Exec(`DELETE FROM late_rename_observations
 WHERE principal=? AND from_parent_ino=? AND from_fallback=? AND from_name=? AND to_parent_ino=? AND to_fallback=? AND to_name=?`,
			b.rawPrincipal, b.fromParentIno, b.fromFallback, b.fromName, b.toParentIno, b.toFallback, b.toName); err != nil {
			return nil, fmt.Errorf("late renames delete corrupt: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("late renames load commit: %w", err)
	}
	return out, nil
}

// SyncLateRenames applies upserts, deletes, and optional expiry pruning in a
// single SQLite transaction.
func (s *SpoolStore) SyncLateRenames(upserts []LateRenameRow, deletes []LateRenameKey, pruneBeforeNs int64) error {
	if s == nil || s.db == nil {
		return nil
	}
	if len(upserts) == 0 && len(deletes) == 0 && pruneBeforeNs <= 0 {
		return nil
	}
	s.lateRenamesMu.Lock()
	defer s.lateRenamesMu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("late renames sync begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if pruneBeforeNs > 0 {
		if _, err := tx.Exec(`DELETE FROM late_rename_observations WHERE expires_at_ns <= ?`, pruneBeforeNs); err != nil {
			return fmt.Errorf("late renames sync prune: %w", err)
		}
	}
	if err := deleteLateRenamesTx(tx, deletes); err != nil {
		return err
	}
	for _, row := range upserts {
		if _, err := tx.Exec(`INSERT INTO late_rename_observations(
 principal, from_parent_ino, from_fallback, from_name, to_parent_ino, to_fallback, to_name,
 observed_at_ns, expires_at_ns, payload)
 VALUES(?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT(principal, from_parent_ino, from_fallback, from_name, to_parent_ino, to_fallback, to_name)
 DO UPDATE SET observed_at_ns=excluded.observed_at_ns, expires_at_ns=excluded.expires_at_ns, payload=excluded.payload`,
			encodeLateRenamePrincipal(row.Key.Principal),
			int64(row.Key.FromParentIno), //nolint:gosec // two's complement
			row.Key.FromFallback,
			row.Key.FromName,
			int64(row.Key.ToParentIno), //nolint:gosec // two's complement
			row.Key.ToFallback,
			row.Key.ToName,
			row.ObservedAtNs,
			row.ExpiresAtNs,
			row.Payload,
		); err != nil {
			return fmt.Errorf("late renames upsert: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("late renames sync commit: %w", err)
	}
	return nil
}

func deleteLateRenamesTx(tx *sql.Tx, deletes []LateRenameKey) error {
	for _, k := range deletes {
		if _, err := tx.Exec(`DELETE FROM late_rename_observations
 WHERE principal=? AND from_parent_ino=? AND from_fallback=? AND from_name=? AND to_parent_ino=? AND to_fallback=? AND to_name=?`,
			encodeLateRenamePrincipal(k.Principal),
			int64(k.FromParentIno), //nolint:gosec // two's complement
			k.FromFallback,
			k.FromName,
			int64(k.ToParentIno), //nolint:gosec // two's complement
			k.ToFallback,
			k.ToName,
		); err != nil {
			return fmt.Errorf("late renames delete: %w", err)
		}
	}
	return nil
}

// DeleteExpiredLateRenames removes all persisted rows whose expiry timestamp
// is at or before nowNs and returns the number of deleted rows.
func (s *SpoolStore) DeleteExpiredLateRenames(nowNs int64) (int64, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	s.lateRenamesMu.Lock()
	defer s.lateRenamesMu.Unlock()

	res, err := s.db.Exec(`DELETE FROM late_rename_observations WHERE expires_at_ns <= ?`, nowNs)
	if err != nil {
		return 0, fmt.Errorf("late renames delete expired: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("late renames rows affected: %w", err)
	}
	return n, nil
}

// CountLateRenames returns the number of persisted late-rename observations.
func (s *SpoolStore) CountLateRenames() (int, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM late_rename_observations`).Scan(&n); err != nil {
		return 0, fmt.Errorf("late renames count: %w", err)
	}
	return n, nil
}
