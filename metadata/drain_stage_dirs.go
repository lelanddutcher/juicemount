package metadata

import (
	"fmt"
	"math"
	"unicode/utf8"
)

// Folders that can hold a stage.
//
// An upload fills a hidden file beside its destination, the stage. A stop leaves
// it on the server. The row of the upload does not always lead to it: the row
// may be finished and deleted, canceled, or moved to another folder. So each
// folder is noted here before a stage is made in it, and stays until a later
// start has looked into it (nfs/stage_sweep.go).

// NoteStageDir records that a stage is made in dir, a folder relative to the
// volume ("" is the volume itself). noted is the start of this process.
func (s *SpoolStore) NoteStageDir(dir string, noted int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`INSERT INTO drain_stage_dirs(dir,noted_ns) VALUES(?,?)
 ON CONFLICT(dir) DO UPDATE SET noted_ns=MAX(noted_ns,excluded.noted_ns)`, dir, noted); err != nil {
		return fmt.Errorf("note stage folder %q: %w", dir, err)
	}
	return nil
}

// StageDirs returns every noted folder.
func (s *SpoolStore) StageDirs() ([]string, error) { return s.StageDirsBefore(math.MaxInt64) }

// StageDirsBefore returns the folders that were noted before that time.
func (s *SpoolStore) StageDirsBefore(noted int64) ([]string, error) {
	rows, err := s.db.Query(`SELECT dir FROM drain_stage_dirs WHERE noted_ns<? ORDER BY dir`, noted)
	if err != nil {
		return nil, fmt.Errorf("list stage folders: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var dir string
		if err := rows.Scan(&dir); err != nil {
			return nil, err
		}
		out = append(out, dir)
	}
	return out, rows.Err()
}

// ForgetStageDir drops a folder that holds no stage of an earlier process. A
// folder that this process noted, at started or later, stays.
func (s *SpoolStore) ForgetStageDir(dir string, started int64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM drain_stage_dirs WHERE dir=? AND noted_ns<?`, dir, started); err != nil {
		return fmt.Errorf("forget stage folder %q: %w", dir, err)
	}
	return nil
}

// MoveStageDirs follows a folder that was renamed on the server: the folders that can
// hold a stage, and the hidden files that hold a part of a save (spool_fronts.go).
func (s *SpoolStore) MoveStageDirs(oldDir, newDir string) error {
	prefix := oldDir + "/"
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("move stage folders: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if _, err := tx.Exec(`UPDATE OR REPLACE drain_stage_dirs SET dir=?||substr(dir,?) WHERE dir=? OR substr(dir,1,?)=?`,
		newDir, utf8.RuneCountInString(oldDir)+1, oldDir, utf8.RuneCountInString(prefix), prefix); err != nil {
		return fmt.Errorf("move stage folders: %w", err)
	}
	if err := moveFronts(tx, oldDir, newDir); err != nil {
		return err
	}
	return tx.Commit()
}
