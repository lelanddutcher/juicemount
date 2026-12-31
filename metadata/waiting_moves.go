package metadata

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// CHANGES OF NAMES THAT WAIT FOR THE SERVER.
//
// Without a link, a file of the server gets a new name, or is deleted, in the list of
// this Mac only. The record here says what the server still has to do. It has one row
// for each file, not for each step: three renames of one file are one. nfs/
// waiting_moves.go uses it.

// WaitingMove is a file of the server whose name there is not the one on this Mac.
type WaitingMove struct {
	// File is the file as this Mac knew it: its number, date and length, and in
	// CtimeNs until when (as in the base of a save that replaces it).
	File SpoolBase
	// Shown is the name under which this Mac showed it before.
	Shown string
	// Places are the names that it can have on the server. There is more than one
	// when a rename was sent and no answer came.
	Places []string
	// To is its name on this Mac, "" when it was deleted.
	To string
	// EndedNs is when the last call of this Mac that could rename the file ended. The
	// change time that such a rename gives the file is not after it: the JuiceFS
	// client that writes it runs on this Mac, with the same clock. A later change
	// time is a teammate's. 0: there was no such call.
	EndedNs int64
	// MovedNs is when a program of this Mac renamed the file with a link, a moment
	// before the link went away. 0: it did not.
	MovedNs int64
	// Home is the name on the server that the file left for a name in between, ""
	// before that. It goes back there when it cannot go on.
	Home string
	// Kept are the local copies of the saves that the file replaced on this Mac before
	// their upload (kept_saves.go).
	Kept []string
	// IsDir marks an empty folder that this Mac created and removed offline (To == "").
	// The server removes it only if the same folder inode is still empty there.
	IsDir bool
}

const waitingMovesSchema = `
CREATE TABLE IF NOT EXISTS waiting_moves (
    inode       INTEGER PRIMARY KEY,
    shown       TEXT NOT NULL,
    places      TEXT NOT NULL,
    to_name     TEXT NOT NULL,
    mtime_ns    INTEGER NOT NULL,
    ctime_ns    INTEGER NOT NULL,
    size        INTEGER NOT NULL,
    ended_ns    INTEGER NOT NULL,
    moved_ns    INTEGER NOT NULL,
    home        TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    kept        TEXT NOT NULL DEFAULT '[]',
    is_dir      INTEGER NOT NULL DEFAULT 0
);
`

// WaitingMoves returns every record, the oldest first.
func (s *SpoolStore) WaitingMoves() (out []WaitingMove, _ error) {
	rows, err := s.db.Query(`SELECT inode, shown, places, to_name, mtime_ns, ctime_ns, size, ended_ns, moved_ns, home, kept, is_dir FROM waiting_moves ORDER BY created_at, inode`)
	if err != nil {
		return nil, fmt.Errorf("waiting moves: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		m := WaitingMove{File: SpoolBase{Kind: SpoolBaseReplace}}
		var ino int64
		var isDir int
		var places, kept string
		if err := rows.Scan(&ino, &m.Shown, &places, &m.To, &m.File.MtimeNs, &m.File.CtimeNs, &m.File.Len,
			&m.EndedNs, &m.MovedNs, &m.Home, &kept, &isDir); err != nil {
			return nil, fmt.Errorf("waiting moves: %w", err)
		}
		m.IsDir = isDir != 0
		if err := json.Unmarshal([]byte(places), &m.Places); err != nil {
			return nil, fmt.Errorf("waiting move of %q: %w", m.Shown, err)
		}
		if err := json.Unmarshal([]byte(kept), &m.Kept); err != nil {
			return nil, fmt.Errorf("waiting move of %q: %w", m.Shown, err)
		}
		if len(m.Kept) == 0 {
			m.Kept = nil
		}
		m.File.Ino = uint64(ino)
		out = append(out, m)
	}
	return out, rows.Err()
}

// PutWaitingMoves writes and removes records in one step. A kept save that no record
// names after it is listed as a failed one (ListSetAsideFiles).
func (s *SpoolStore) PutWaitingMoves(put []WaitingMove, drop ...uint64) error {
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		for _, ino := range drop {
			if _, err := tx.Exec(`DELETE FROM waiting_moves WHERE inode=?`, int64(ino)); err != nil {
				return err
			}
		}
		for _, m := range put {
			if m.File.Ino == 0 || m.File.Ino > 1<<62 || len(m.Places) == 0 || (m.IsDir && m.To != "" && (m.Home == "" || m.To != m.Home)) {
				return fmt.Errorf("%q: %w", m.Shown, errors.New("the file on the server is not known"))
			}
			places, err := json.Marshal(m.Places)
			if err != nil {
				return err
			}
			kept, err := json.Marshal(append([]string{}, m.Kept...))
			if err != nil {
				return err
			}
			isDir := 0
			if m.IsDir {
				isDir = 1
			}
			if _, err := tx.Exec(`INSERT INTO waiting_moves(inode, shown, places, to_name, mtime_ns, ctime_ns, size, ended_ns, moved_ns, home, created_at, kept, is_dir)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(inode) DO UPDATE SET shown=excluded.shown, places=excluded.places, to_name=excluded.to_name,
 mtime_ns=excluded.mtime_ns, ctime_ns=excluded.ctime_ns, size=excluded.size, ended_ns=excluded.ended_ns, moved_ns=excluded.moved_ns,
 home=excluded.home, kept=excluded.kept, is_dir=excluded.is_dir`,
				int64(m.File.Ino), m.Shown, string(places), m.To, m.File.MtimeNs, m.File.CtimeNs, m.File.Len,
				m.EndedNs, m.MovedNs, m.Home, time.Now().UnixNano(), string(kept), isDir); err != nil {
				return err
			}
		}
		return nil
	})
}

// WaitingMoveDone ends the record of the file ino, which got its name on the server
// by a rename of this Mac. A save that waits over the file expects it with the change
// time of that rename, ctimeNs; 0 leaves the saves as they are.
func (s *SpoolStore) WaitingMoveDone(ino uint64, ctimeNs int64) error {
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		if ctimeNs != 0 {
			if _, err := tx.Exec(`UPDATE spool_entries SET claim_ctime_ns=? WHERE base_ino=? AND base_ctime_ns IN (?,?)
 AND retired_by=0 AND drain_state IN ('writing','ready')`, ctimeNs, int64(ino), spoolBaseCtimeRepl, spoolBaseCtimeKeep); err != nil {
				return err
			}
		}
		_, err := tx.Exec(`DELETE FROM waiting_moves WHERE inode=?`, int64(ino))
		return err
	})
}

// WaitingMoveReplaced ends the record of a file that a program moved away and deleted
// after it had put a new one in its place: the save that waits at name, whose name was
// free on this Mac, replaces now, the file as the server has it. False: there is no
// such save any more, and nothing has changed.
func (s *SpoolStore) WaitingMoveReplaced(name string, now SpoolBase) (replaced bool, _ error) {
	ino, mtime, ctime, length := now.columns()
	err := s.inWaitingMoves(func(tx *sql.Tx) error {
		res, err := tx.Exec(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?
 WHERE nfs_path=? AND base_ino=? AND base_ctime_ns=0 AND retired_by=0 AND drain_state IN ('writing','ready')`,
			ino, mtime, ctime, length, now.CtimeNs, name, spoolBaseInoAbsent)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		replaced = true
		_, err = tx.Exec(`DELETE FROM waiting_moves WHERE inode=?`, ino)
		return err
	})
	return replaced && err == nil, err
}

func (s *SpoolStore) inWaitingMoves(do func(*sql.Tx) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.inWaitingMovesLocked(do)
}

func (s *SpoolStore) inWaitingMovesLocked(do func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("waiting moves: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if err := do(tx); err != nil {
		return fmt.Errorf("waiting moves: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("waiting moves: %w", err)
	}
	return nil
}
