package metadata

import (
	"fmt"
	"time"
)

// TakeBackDraining makes a save whose upload has begun a save that is written again:
// a WRITE came for it. It is ReopenReady for a row in the state draining.
//
// The save gets a new number. The upload that still runs knows only the old one, so
// nothing that it says at its end can change the save any more, also not when the next
// upload of the save has begun by then.
//
// What the row knows about the server's file stays. A file that the upload has put at
// the name holds the bytes from before this write, so the mark that says "complete"
// goes, as in ReopenReady.
//
// It returns 0 when the row is no such save: it has another state, or something else
// has a hold on it. The caller owns the name, so the upload does not give the file its
// name at this moment (nfs/take_back.go).
func (s *SpoolStore) TakeBackDraining(id int64) (newID int64, _ error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkReplacementLocked(id); err != nil {
		return 0, err
	}
	if err := rejectCompletionHold(s.db, id); err != nil {
		return 0, err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("spool take back %d: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	// As AUTOINCREMENT does it: a number is never given twice.
	if err := tx.QueryRow(`UPDATE sqlite_sequence SET seq=seq+1 WHERE name='spool_entries' RETURNING seq`).Scan(&newID); err != nil {
		return 0, fmt.Errorf("spool take back %d: %w", id, err)
	}
	res, err := tx.Exec(
		`UPDATE spool_entries SET id=?, drain_state=?, updated_at=?, wait_project='', retry_after_ns=0,
		 base_mtime_ns=CASE WHEN base_ctime_ns=? AND base_mtime_ns=? THEN 0 ELSE base_mtime_ns END
		 WHERE id=? AND drain_state=? AND `+selfContained+`
		 AND retired_by=0 AND NOT EXISTS (SELECT 1 FROM spool_bindings WHERE spool_id=?)`,
		newID, DrainWriting, time.Now().Unix(), spoolBaseCtimeClaim, spoolBaseClaimStaged, id, DrainDraining, id,
	)
	if err != nil {
		return 0, fmt.Errorf("spool take back %d: %w", id, err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return 0, err
	}
	if err := s.noteReplacingSave(tx, newID, id); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`UPDATE file_conflicts SET row_id=? WHERE row_id=?`, newID, id); err != nil {
		return 0, fmt.Errorf("spool take back %d: %w", id, err)
	}
	if _, err := tx.Exec(`DELETE FROM spool_assertion_merges WHERE spool_id=?`, id); err != nil {
		return 0, fmt.Errorf("spool take back %d clear assertion merge: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("spool take back %d: %w", id, err)
	}
	s.unsent.add(newID) // the text that the program writes now
	return newID, nil
}

// LeftInPlace records the server's file ino as an upload has left it that wrote into the
// file itself and was stopped, for the save that has the local copy spoolFile now. Its
// next upload may write over exactly that file (nfs/drain_resume.go: claimedOriginal).
func (s *SpoolStore) LeftInPlace(spoolFile string, ino uint64, mtimeNs, ctimeNs, length int64) error {
	return s.execSent(`UPDATE spool_entries SET base_mtime_ns=?, base_len=?, claim_ctime_ns=?, claim_done=0
	 WHERE spool_file=? AND base_ino=? AND base_ctime_ns=? AND retired_by=0
	 AND drain_state IN ('writing','ready','draining')`,
		mtimeNs, length, ctimeNs, spoolFile, int64(ino), spoolBaseCtimeClaim) //nolint:gosec // an inode of JuiceFS is small
}

// ReplaceOwnUpload makes the file that an earlier upload of row id made the one that its
// next upload replaces. now is that file (SpoolBaseReplace).
func (s *SpoolStore) ReplaceOwnUpload(id int64, now SpoolBase) error {
	ino, mtime, ctime, length := now.columns()
	if now.Kind != SpoolBaseReplace || ino <= 0 {
		return fmt.Errorf("spool replace own upload %d: invalid base", id)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.Exec(`UPDATE spool_entries SET base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?,
	 claim_sha256=NULL, claim_size=0, claim_done=0, claim_earlier=NULL
	 WHERE id=? AND drain_state=? AND base_ino=? AND base_ctime_ns=?`,
		mtime, ctime, length, now.CtimeNs, id, DrainDraining, ino, spoolBaseCtimeClaim)
	if err == nil {
		err = exactlyOneRow(res)
	}
	if err != nil {
		return fmt.Errorf("spool replace own upload %d: %w", id, err)
	}
	return nil
}
