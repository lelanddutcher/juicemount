package metadata

import (
	"database/sql"
	"unicode/utf8"
)

// SAVES THAT A MOVE WITHOUT A LINK REPLACED.
//
// Without a link, this Mac alone gives a file of the server the name of a save that waits
// for its upload. The server can refuse that move later, and the save is the only copy of
// its text. So its local copy stays until the server has made the move.
//
// Such a copy has a line in the list of failed saves from the first moment, and the
// record of the move names it (WaitingMove.Kept). A line that a record names is not
// shown. So each end is one step: with the record alone gone, the save is on the list;
// with both gone, nothing is left of it. An older version of the app does not know the
// second part. It shows the line, and loses nothing.

// KeepReplaced ends the saves that wait at name, as DeleteActiveByPath does, because the
// moved file ino has the name now. keep says for which of them the copy stays behind the
// move. All of it is one step.
func (s *SpoolStore) KeepReplaced(name string, ino uint64, keep func([]*SpoolRow) []SetAsideFile) (rows []*SpoolRow, kept []SetAsideFile, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkReplacementLocked(0, name); err != nil {
		return nil, nil, err
	}
	if err := s.refuseLatestFailedUnder(name, true); err != nil {
		return nil, nil, err
	}
	if err := rejectCompletionPath(s.db, name, false); err != nil {
		return nil, nil, err
	}
	err = s.inWaitingMovesLocked(func(tx *sql.Tx) error {
		if rows, err = activeRows(tx, name); err != nil || len(rows) == 0 {
			return err
		}
		if err := deleteActiveRows(tx, name); err != nil {
			return err
		}
		kept = keep(rows)
		if err := putSetAsideFiles(tx, kept); err != nil {
			return err
		}
		for _, f := range kept {
			res, err := tx.Exec(`UPDATE waiting_moves SET kept=json_insert(kept,'$[#]',?) WHERE inode=?`, f.File, int64(ino))
			if err == nil {
				err = exactlyOneRow(res)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return rows, kept, nil
}

// ForgetKept ends the kept copies of a move: nobody needs them any more.
func (s *SpoolStore) ForgetKept(ino uint64) error {
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		_, err := tx.Exec(`DELETE FROM set_aside_files WHERE file IN
 (SELECT k.value FROM waiting_moves, json_each(waiting_moves.kept) AS k WHERE inode=?)`, int64(ino))
		if err == nil {
			_, err = tx.Exec(`UPDATE waiting_moves SET kept='[]' WHERE inode=?`, int64(ino))
		}
		return err
	})
}

// RenameKept gives the kept copies in the folder from their new names. The folder itself
// waits for the server too, so nobody would know its old name.
func (s *SpoolStore) RenameKept(from, to string) error {
	prefix := from + "/"
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		n := utf8.RuneCountInString(prefix) // substr counts characters
		_, err := tx.Exec(`UPDATE set_aside_files SET path=? || substr(path, ?) WHERE substr(path, 1, ?)=? AND file IN
 (SELECT k.value FROM waiting_moves, json_each(waiting_moves.kept) AS k)`, to+"/", n+1, n, prefix)
		return err
	})
}
