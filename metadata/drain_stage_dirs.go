package metadata

import (
	"fmt"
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
func (s *SpoolStore) StageDirs() ([]string, error) {
	rows, err := s.db.Query(`SELECT dir FROM drain_stage_dirs ORDER BY dir`)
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

// MoveStageDirs follows a folder that was renamed on the server.
func (s *SpoolStore) MoveStageDirs(oldDir, newDir string) error {
	prefix := oldDir + "/"
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`UPDATE OR REPLACE drain_stage_dirs SET dir=?||substr(dir,?) WHERE dir=? OR substr(dir,1,?)=?`,
		newDir, utf8.RuneCountInString(oldDir)+1, oldDir, utf8.RuneCountInString(prefix), prefix); err != nil {
		return fmt.Errorf("move stage folders: %w", err)
	}
	return nil
}

// LastRowID is the highest row ID that this database ever gave to a save. IDs
// are never used twice, so a higher one belongs to another database.
func (s *SpoolStore) LastRowID() (int64, error) {
	var id int64
	err := s.db.QueryRow(`SELECT COALESCE(MAX(seq),0) FROM sqlite_sequence WHERE name='spool_entries'`).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("last spool row: %w", err)
	}
	return id, nil
}
