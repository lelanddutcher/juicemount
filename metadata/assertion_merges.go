package metadata

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// PENDING ASSERTION MERGES (SAVE-77).
//
// POST /assertions edits a <media>.logger.json (or legacy .loupe.json) sidecar
// through EditAssertionFile. When the resulting spooled save meets a teammate's
// unseen version on the server during upload, the drainer can replay these pure
// assertion triples onto the teammate's text (preserving all unknown keys and
// teammate assertions) instead of leaving a "(conflict ...)" copy behind.
//
// SAFETY INVARIANT: a row appears in spool_assertion_merges ONLY when EVERY
// un-uploaded edit to that spool row since its base came from POST /assertions.
// Any non-assertion write, truncate, or rename clears or omits the record so
// human/editor sidecar edits are never discarded on conflict.

const assertionMergesSchema = `
CREATE TABLE IF NOT EXISTS spool_assertion_merges (
    spool_id INTEGER PRIMARY KEY,
    ops      TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    expected_sha256 BLOB
);
`

// AssertionMergeOp is one portable assertion triple to replay on conflict.
type AssertionMergeOp struct {
	AssetKey      string `json:"asset_key,omitempty"`
	MediaFilename string `json:"media_filename,omitempty"`
	Namespace     string `json:"namespace"`
	Key           string `json:"key"`
	ValueJSON     string `json:"value_json"`
	AssertedBy    string `json:"asserted_by"`
	AssertedAt    string `json:"asserted_at"`
}

// AssertionMerge holds the pure assertion edits queued on one active spool row.
type AssertionMerge struct {
	SpoolID        int64
	Ops            []AssertionMergeOp
	Attempts       int
	ExpectedSHA256 []byte
}

// coalesceAssertionOps keeps the LWW-latest op for each (Namespace, Key) while
// preserving first-seen order so repeated offline edits on one slot stay bounded.
// Equal timestamps keep the earlier op, matching farm.EditAssertionSidecar.
func coalesceAssertionOps(ops []AssertionMergeOp) []AssertionMergeOp {
	if len(ops) <= 1 {
		return append([]AssertionMergeOp(nil), ops...)
	}
	out := make([]AssertionMergeOp, 0, len(ops))
	idx := make(map[string]int, len(ops))
	for _, op := range ops {
		k := op.Namespace + "\x00" + op.Key
		if pos, exists := idx[k]; exists {
			if op.AssertedAt > out[pos].AssertedAt {
				out[pos] = op
			}
			continue
		}
		idx[k] = len(out)
		out = append(out, op)
	}
	return out
}

// AssertionMerge returns the pending assertion merge record for spoolID, or nil if none.
func (s *SpoolStore) AssertionMerge(spoolID int64) (*AssertionMerge, error) {
	if spoolID <= 0 {
		return nil, nil
	}
	var raw string
	var attempts int
	var expectedSHA256 []byte
	err := s.db.QueryRow(`SELECT ops, attempts, expected_sha256 FROM spool_assertion_merges WHERE spool_id=?`, spoolID).Scan(&raw, &attempts, &expectedSHA256)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("assertion merge %d: %w", spoolID, err)
	}
	var ops []AssertionMergeOp
	if err := json.Unmarshal([]byte(raw), &ops); err != nil {
		return nil, fmt.Errorf("assertion merge %d decode: %w", spoolID, err)
	}
	if len(ops) == 0 {
		return nil, nil
	}
	return &AssertionMerge{SpoolID: spoolID, Ops: ops, Attempts: attempts, ExpectedSHA256: expectedSHA256}, nil
}

// PutAssertionMerge stores (or replaces) the pending assertion merge record for spoolID.
// expectedSHA256 records the exact SHA-256 of the pure-assertion sidecar bytes so the
// drainer refuses to replay if any out-of-band or non-assertion edit altered the image.
func (s *SpoolStore) PutAssertionMerge(spoolID int64, ops []AssertionMergeOp, attempts int, expectedSHA256 []byte) error {
	if spoolID <= 0 || len(ops) == 0 {
		return s.ClearAssertionMerge(spoolID)
	}
	raw, err := json.Marshal(coalesceAssertionOps(ops))
	if err != nil {
		return fmt.Errorf("assertion merge %d encode: %w", spoolID, err)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.db.Exec(
		`INSERT INTO spool_assertion_merges(spool_id, ops, attempts, expected_sha256) VALUES(?, ?, ?, ?)
		 ON CONFLICT(spool_id) DO UPDATE SET ops=excluded.ops, attempts=excluded.attempts, expected_sha256=excluded.expected_sha256`,
		spoolID, string(raw), attempts, expectedSHA256,
	)
	if err != nil {
		return fmt.Errorf("assertion merge %d put: %w", spoolID, err)
	}
	return nil
}

// ClearAssertionMerge removes any assertion merge record for spoolID.
func (s *SpoolStore) ClearAssertionMerge(spoolID int64) error {
	if spoolID <= 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM spool_assertion_merges WHERE spool_id=?`, spoolID)
	if err != nil {
		return fmt.Errorf("assertion merge %d clear: %w", spoolID, err)
	}
	return nil
}

// BumpAssertionMergeAttempts increments the retry counter on spoolID and returns the new value.
func (s *SpoolStore) BumpAssertionMergeAttempts(spoolID int64) (int, error) {
	if spoolID <= 0 {
		return 0, nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`UPDATE spool_assertion_merges SET attempts=attempts+1 WHERE spool_id=?`, spoolID); err != nil {
		return 0, fmt.Errorf("assertion merge %d bump: %w", spoolID, err)
	}
	var attempts int
	err := s.db.QueryRow(`SELECT attempts FROM spool_assertion_merges WHERE spool_id=?`, spoolID).Scan(&attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return attempts, err
}

// ReplaceForAssertionMerge atomically replaces a currently-draining assertion spool row
// with a fresh ready row holding the merged sidecar image and updated server base,
// incrementing the merge retry counter in the same transaction.
func (s *SpoolStore) ReplaceForAssertionMerge(oldID int64, nfsPath, oldSpoolFile, newSpoolFile string,
	size int64, sha256 []byte, base SpoolBase, epoch uint64) (newID int64, replaced bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, false, fmt.Errorf("assertion merge replace begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var createdAt int64
	var folderIno int64
	var folderPath, folderAncestors, followedFrom, cloneHold string
	err = tx.QueryRow(`SELECT created_at, folder_ino, folder_path, folder_ancestors, followed_from, clone_hold
		FROM spool_entries WHERE id=? AND drain_state=? AND retired_by=0 AND nfs_path=? AND spool_file=?`,
		oldID, DrainDraining, nfsPath, oldSpoolFile).
		Scan(&createdAt, &folderIno, &folderPath, &folderAncestors, &followedFrom, &cloneHold)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("assertion merge replace select %d: %w", oldID, err)
	}

	var opsJSON string
	var attempts int
	err = tx.QueryRow(`SELECT ops, attempts FROM spool_assertion_merges WHERE spool_id=?`, oldID).Scan(&opsJSON, &attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("assertion merge replace read ops %d: %w", oldID, err)
	}

	var phase string
	bindingErr := tx.QueryRow(`SELECT phase FROM spool_bindings WHERE spool_id=?`, oldID).Scan(&phase)
	if bindingErr != nil && !errors.Is(bindingErr, sql.ErrNoRows) {
		return 0, false, bindingErr
	}
	if bindingErr == nil && phase != "bound" {
		return 0, false, ErrMirrorConflict
	}

	if _, err := tx.Exec(`DELETE FROM spool_assertion_merges WHERE spool_id=?`, oldID); err != nil {
		return 0, false, err
	}
	del, err := tx.Exec(`DELETE FROM spool_entries WHERE id=? AND drain_state=? AND retired_by=0`, oldID, DrainDraining)
	if err != nil {
		return 0, false, err
	}
	if n, err := del.RowsAffected(); err != nil || n != 1 {
		return 0, false, err
	}

	bIno, bMt, bCt, bLen := base.columns()
	claimCt := int64(0)
	if base.Kind == SpoolBaseReplace {
		claimCt = base.CtimeNs
	}
	now := time.Now().Unix()
	res, err := tx.Exec(
		`INSERT INTO spool_entries (nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error,
		 created_at, updated_at, base_ino, base_mtime_ns, base_ctime_ns, base_len, accepted_epoch, clone_hold,
		 claim_ctime_ns, folder_ino, folder_path, folder_ancestors, followed_from)
		 VALUES (?, ?, ?, ?, ?, 0, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		nfsPath, newSpoolFile, size, sha256, DrainReady,
		createdAt, now, bIno, bMt, bCt, bLen, int64(epoch), cloneHold,
		claimCt, folderIno, folderPath, folderAncestors, followedFrom,
	)
	if err != nil {
		return 0, false, fmt.Errorf("assertion merge replace insert: %w", err)
	}
	newID, err = res.LastInsertId()
	if err != nil {
		return 0, false, err
	}
	if bindingErr == nil {
		if _, err := tx.Exec(`INSERT INTO spool_bindings(spool_id,incarnation)
			SELECT ?,incarnation FROM spool_bindings WHERE spool_id=? AND phase='bound'`, newID, oldID); err != nil {
			return 0, false, err
		}
		if _, err := tx.Exec(`UPDATE spool_bindings SET phase='retired' WHERE spool_id=? AND phase='bound'`, oldID); err != nil {
			return 0, false, err
		}
	}
	if _, err := tx.Exec(`INSERT INTO spool_assertion_merges(spool_id, ops, attempts, expected_sha256) VALUES(?, ?, ?, ?)`,
		newID, opsJSON, attempts+1, sha256); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("assertion merge replace commit: %w", err)
	}
	return newID, true, nil
}

// DeleteSupersededAssertion removes a currently-draining assertion spool row whose
// queued assertions have already been superseded by newer LWW values on the server.
func (s *SpoolStore) DeleteSupersededAssertion(oldID int64, nfsPath, oldSpoolFile string) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return false, fmt.Errorf("assertion supersede begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.Exec(`DELETE FROM spool_entries WHERE id=? AND drain_state=? AND retired_by=0 AND nfs_path=? AND spool_file=?`,
		oldID, DrainDraining, nfsPath, oldSpoolFile)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return false, err
	}
	if _, err := tx.Exec(`DELETE FROM spool_assertion_merges WHERE spool_id=?`, oldID); err != nil {
		return false, err
	}
	if _, err := tx.Exec(`UPDATE spool_bindings SET phase='retired' WHERE spool_id=? AND phase='bound'`, oldID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("assertion supersede commit: %w", err)
	}
	return true, nil
}
