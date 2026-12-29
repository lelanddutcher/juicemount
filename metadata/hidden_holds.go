package metadata

import (
	"database/sql"
	"fmt"
	"time"
)

// FILES THAT HAVE THEIR NAME AND A HIDDEN NAME ON THE SERVER.
//
// The NFS client gives an open file a hidden name before a save takes its name, or a
// delete. The server's file keeps its name meanwhile (nfs/hidden_names.go). The record
// here says so. It is written before the server gets the second name, so a crash, a
// kill or a stop without a link leaves nothing that nobody knows of.

// HiddenHold is such a file.
type HiddenHold struct {
	// Hidden is the hidden name, and Name the name that the file has on the server.
	Hidden, Name string
	// File is the file as a save that takes the name replaces it: its number, date and
	// length, and in CtimeNs until when its change time is this Mac's own (negative).
	File SpoolBase
	// Folder is the server's number of the folder, 0 when not known.
	Folder uint64
	// Linked: the hidden name is a second name of the server's file. Not so when a save
	// that waits on this Mac got the hidden name.
	Linked bool
	// Taken: a save took the name. The record stays while the server's file has both
	// names, because what is written into the hidden one is in the other one too.
	Taken bool
	// AtMtimeNs and AtLen are the file when it got the hidden name. AtMtimeNs is 0
	// before that.
	AtMtimeNs, AtLen int64
	Epoch            uint64
}

const hiddenHoldsSchema = `
CREATE TABLE IF NOT EXISTS hidden_holds (
    hidden      TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    inode       INTEGER NOT NULL,
    mtime_ns    INTEGER NOT NULL,
    ctime_ns    INTEGER NOT NULL,
    size        INTEGER NOT NULL,
    folder      INTEGER NOT NULL,
    linked      INTEGER NOT NULL,
    taken       INTEGER NOT NULL,
    at_mtime_ns INTEGER NOT NULL,
    at_size     INTEGER NOT NULL,
    epoch       INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    theirs      INTEGER NOT NULL DEFAULT 0
);
`

// HiddenHolds returns every record, the oldest first.
func (s *SpoolStore) HiddenHolds() (out []HiddenHold, _ error) {
	rows, err := s.db.Query(`SELECT hidden, name, inode, mtime_ns, ctime_ns, size, folder, linked, taken, at_mtime_ns, at_size, epoch, theirs
 FROM hidden_holds ORDER BY created_at, hidden`)
	if err != nil {
		return nil, fmt.Errorf("hidden names: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		k := HiddenHold{File: SpoolBase{Kind: SpoolBaseReplace}}
		var ino, folder, epoch int64
		var theirs bool
		if err := rows.Scan(&k.Hidden, &k.Name, &ino, &k.File.MtimeNs, &k.File.CtimeNs, &k.File.Len, &folder,
			&k.Linked, &k.Taken, &k.AtMtimeNs, &k.AtLen, &epoch, &theirs); err != nil {
			return nil, fmt.Errorf("hidden names: %w", err)
		}
		if theirs {
			k.File.Kind = SpoolBaseAtomicConflict
		}
		k.File.Ino, k.Folder, k.Epoch = uint64(ino), uint64(folder), uint64(epoch) //nolint:gosec // two's complement, as written
		out = append(out, k)
	}
	return out, rows.Err()
}

// PutHiddenHold writes the record of k.Hidden.
func (s *SpoolStore) PutHiddenHold(k HiddenHold) error {
	theirs := k.File.Kind == SpoolBaseAtomicConflict
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO hidden_holds(hidden, name, inode, mtime_ns, ctime_ns, size, folder, linked, taken, at_mtime_ns, at_size, epoch, created_at, theirs)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(hidden) DO UPDATE SET name=excluded.name, inode=excluded.inode, mtime_ns=excluded.mtime_ns,
 ctime_ns=excluded.ctime_ns, size=excluded.size, folder=excluded.folder, linked=excluded.linked, taken=excluded.taken,
 at_mtime_ns=excluded.at_mtime_ns, at_size=excluded.at_size, epoch=excluded.epoch, theirs=excluded.theirs`,
			k.Hidden, k.Name, int64(k.File.Ino), k.File.MtimeNs, k.File.CtimeNs, k.File.Len, int64(k.Folder), //nolint:gosec // two's complement
			k.Linked, k.Taken, k.AtMtimeNs, k.AtLen, int64(k.Epoch), time.Now().UnixNano(), theirs) //nolint:gosec // two's complement
		return err
	})
}

// DropHiddenHold ends the record of the hidden name.
func (s *SpoolStore) DropHiddenHold(hidden string) error {
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		_, err := tx.Exec(`DELETE FROM hidden_holds WHERE hidden=?`, hidden)
		return err
	})
}

// OwnNameChange records that this Mac itself changed a name of the server's file ino
// until untilNs, which moved its change time. The saves that wait over the file, and
// the records here, go by that. A base with an exact change time stays as it is.
func (s *SpoolStore) OwnNameChange(ino uint64, untilNs int64) error {
	return s.inWaitingMoves(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`UPDATE spool_entries SET claim_ctime_ns=? WHERE base_ino=? AND base_ctime_ns IN (?,?) AND claim_ctime_ns<0
 AND claim_ctime_ns>? AND retired_by=0 AND drain_state<>'done'`, -untilNs, int64(ino), spoolBaseCtimeRepl, spoolBaseCtimeKeep, -untilNs); err != nil { //nolint:gosec // two's complement
			return err
		}
		_, err := tx.Exec(`UPDATE hidden_holds SET ctime_ns=? WHERE inode=? AND ctime_ns<0 AND ctime_ns>? AND theirs=0`, -untilNs, int64(ino), -untilNs) //nolint:gosec // two's complement
		return err
	})
}
