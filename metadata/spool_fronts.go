package metadata

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

// Saves that are larger than the room for local copies (nfs/front.go).
//
// The bytes of such a save go to a hidden file on the server while the program still
// writes, and their blocks on this Mac are freed. A row here says which hidden file holds
// the rest of which local copy. It is on the disk before the hidden file is made, so no
// hidden file is ever unknown to the Mac that made it.
//
// The same transaction sets punched_end of the save. An older version of the app reads
// only that column: it neither uploads such a local copy nor takes it for whole. Release
// 0.5.2 does not start the volume while there is such a save.

// selfContained is the condition for a row whose bytes can all be found: the local copy
// has them, or a hidden file of this Mac has the rest.
const selfContained = `(punched_end=0 OR spool_file IN (SELECT spool_file FROM spool_fronts))`

// atItsName is the condition for a row that may be marked as done: the local copy was
// sent whole, or its hidden file has taken the name.
const atItsName = `(punched_end=0 OR spool_file IN (SELECT spool_file FROM spool_fronts WHERE placed=1))`

// SpoolFront is the hidden file on the server that holds a part of a save.
type SpoolFront struct {
	SpoolFile string
	Stage     string // its path on the server, relative to the volume
	Ino       uint64 // 0: it was announced, and nobody has seen it yet
	Placed    bool   // it has the name of the save, or was about to get it
}

// AnnounceFront records the hidden file of the save id before it is made. It is on the
// disk when it returns. Only a save that is still written gets one: the upload of one
// that has ended may read its whole local copy already.
func (s *SpoolStore) AnnounceFront(id int64, spoolFile, stage string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkReplacementLocked(id); err != nil {
		return err
	}
	if err := rejectCompletionHold(s.db, id); err != nil {
		return err
	}
	return s.flushedTx(func(tx *sql.Tx) error {
		res, err := tx.Exec(`UPDATE spool_entries SET punched_end=MAX(punched_end,1), updated_at=?
 WHERE id=? AND spool_file=? AND drain_state='writing' AND retired_by=0
 AND clone_hold='' AND qualification_hold='' AND replacement_witness IS NULL
 AND NOT EXISTS (SELECT 1 FROM spool_bindings b WHERE b.spool_id=spool_entries.id)`, time.Now().Unix(), id, spoolFile)
		if err != nil {
			return fmt.Errorf("announce the hidden file of save %d: %w", id, err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("announce the hidden file of save %d: the save has changed (%w)", id, errors.Join(ErrMirrorConflict, err))
		}
		if _, err := tx.Exec(`INSERT INTO spool_fronts(spool_file,stage,noted_ns) VALUES(?,?,?)`, spoolFile, stage, time.Now().UnixNano()); err != nil {
			return fmt.Errorf("announce the hidden file of save %d: %w", id, err)
		}
		return nil
	})
}

// FrontMade records the number of the hidden file.
func (s *SpoolStore) FrontMade(spoolFile string, ino uint64) error {
	return s.updateFront(spoolFile, `ino=?`, int64(ino))
}

// FrontMoved records the new path of the hidden file.
func (s *SpoolStore) FrontMoved(spoolFile, stage string) error {
	return s.updateFront(spoolFile, `stage=?`, stage)
}

// FrontPlaced records that the hidden file gets the name of the save now, or that it did
// not get it. It is on the disk when it returns: after a power cut nobody may write into
// a file that has the name.
func (s *SpoolStore) FrontPlaced(spoolFile string, placed bool) error {
	if err := s.updateFront(spoolFile, `placed=?`, placed); err != nil {
		return err
	}
	if owner := s.owner.Load(); owner != nil {
		return owner.FlushLog()
	}
	return nil
}

func (s *SpoolStore) updateFront(spoolFile, set string, args ...any) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.Exec(`UPDATE spool_fronts SET `+set+` WHERE spool_file=?`, append(args, spoolFile)...)
	if err != nil {
		return fmt.Errorf("hidden file of a save: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("hidden file of a save: no record of it (%w)", errors.Join(ErrMirrorConflict, err))
	}
	return nil
}

const frontColumns = `spool_file,stage,ino,placed`

func scanFront(scan func(...any) error) (f SpoolFront, err error) {
	var ino int64
	err = scan(&f.SpoolFile, &f.Stage, &ino, &f.Placed)
	f.Ino = uint64(ino)
	return f, err
}

// Front returns the hidden file of one local copy.
func (s *SpoolStore) Front(spoolFile string) (f SpoolFront, found bool, err error) {
	f, err = scanFront(s.db.QueryRow(`SELECT `+frontColumns+` FROM spool_fronts WHERE spool_file=?`, spoolFile).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return f, false, nil
	}
	if err != nil {
		return f, false, fmt.Errorf("hidden file of a save: %w", err)
	}
	return f, true, nil
}

// Fronts returns every record.
func (s *SpoolStore) Fronts() ([]SpoolFront, error) { return s.listFronts("") }

// FrontsWithoutSave returns the hidden files that no save needs any more.
func (s *SpoolStore) FrontsWithoutSave() ([]SpoolFront, error) {
	return s.listFronts(` WHERE spool_file NOT IN (SELECT spool_file FROM spool_entries WHERE drain_state<>'done')
 AND spool_file NOT IN (SELECT file FROM set_aside_files)`)
}

func (s *SpoolStore) listFronts(where string) ([]SpoolFront, error) {
	rows, err := s.db.Query(`SELECT ` + frontColumns + ` FROM spool_fronts` + where + ` ORDER BY noted_ns, spool_file`)
	if err != nil {
		return nil, fmt.Errorf("list the hidden files of saves: %w", err)
	}
	defer rows.Close()
	var out []SpoolFront
	for rows.Next() {
		f, err := scanFront(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// ForgetFront drops the record of a hidden file that is gone, or that has its name.
func (s *SpoolStore) ForgetFront(spoolFile string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM spool_fronts WHERE spool_file=?`, spoolFile); err != nil {
		return fmt.Errorf("forget the hidden file of a save: %w", err)
	}
	return nil
}

// FrontNotNeeded drops the record of a hidden file that holds nothing: the local copy has
// every byte. sum is the checksum of the local copy when its upload has begun, and nil when
// the save is still written: the row of a save with a hidden file can have a random number
// there (nfs/spool.go, finalizeLocked), and an ordinary upload compares it with the bytes.
func (s *SpoolStore) FrontNotNeeded(spoolFile string, sum []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	state := DrainWriting
	if sum != nil {
		state = DrainDraining
	}
	return s.flushedTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM spool_fronts WHERE spool_file=?`, spoolFile); err != nil {
			return fmt.Errorf("forget the hidden file of a save: %w", err)
		}
		res, err := tx.Exec(`UPDATE spool_entries SET punched_end=0, sha256=COALESCE(?,sha256) WHERE spool_file=? AND drain_state=? AND retired_by=0`, sum, spoolFile, state)
		if err != nil {
			return fmt.Errorf("forget the hidden file of a save: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("forget the hidden file of a save: the save has changed (%w)", errors.Join(ErrMirrorConflict, err))
		}
		return nil
	})
}

// moveFronts follows a folder that was renamed on the server.
func moveFronts(tx *sql.Tx, oldDir, newDir string) error {
	prefix := oldDir + "/"
	if _, err := tx.Exec(`UPDATE spool_fronts SET stage=?||substr(stage,?) WHERE substr(stage,1,?)=?`,
		newDir, utf8.RuneCountInString(oldDir)+1, utf8.RuneCountInString(prefix), prefix); err != nil {
		return fmt.Errorf("move the hidden files of saves: %w", err)
	}
	return nil
}
