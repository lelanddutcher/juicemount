package metadata

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"sync"
)

// WHAT AN UPLOAD LEFT ON THE SERVER, WHEN ITS ROW SAYS SOMETHING ELSE NOW.
//
// An upload that began and did not end can have a file on the server: whole, or
// the first part of it. The row of the save says so (SpoolBaseClaimed). That is
// lost when the application saves again by rename, because another row takes the
// name, and when the save gets another name while the server cannot be asked. The
// record here keeps it: which file, where, and which bytes it can have. nfs/
// sent_files.go uses it.

// SentFile is a file on the server that this Mac made or wrote into.
type SentFile struct {
	Name string // where it is on the server
	// Moved: the save got another name since. Nothing of it should stay at Name.
	Moved bool
	// Claim is the claim of the upload: Ino, the times and the length, and in Earlier
	// every save that was sent. For a file that a save by rename replaces, these are
	// the saves that were sent for its name: such an upload can have ended without an
	// answer, and the name then has another file.
	Claim SpoolBase
	// Copy is a local file with the bytes that were sent, "" if there is none. The
	// server can have the beginning of them.
	Copy string
	// Save is the local copy of the save that got another name (Moved), "" when it is not
	// known. A save keeps it under each of its names and row numbers.
	Save string
}

const sentFilesSchema = `
CREATE TABLE IF NOT EXISTS spool_sent_files (
    inode     INTEGER PRIMARY KEY,
    name      TEXT NOT NULL,
    moved     INTEGER NOT NULL,
    mtime_ns  INTEGER NOT NULL,
    ctime_ns  INTEGER NOT NULL,
    size      INTEGER NOT NULL,
    earlier   BLOB,
    copy      TEXT NOT NULL
);
`

// neverSent are the rows whose text no upload was about to give a name on the server. The
// server cannot have such a text, so no record of it is needed: a record holds sentRecordsMax
// texts, and a program that saves more often than the uploads run would push out the one text
// that did reach the server. The upload would then take that file for a teammate's.
//
// It is memory only. A row that is not here counts as sent, also after a restart: a record too
// many does no harm.
type neverSent struct {
	mu  sync.Mutex
	ids map[int64]struct{}
}

const neverSentMax = 1 << 16

func (u *neverSent) add(id int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ids == nil || len(u.ids) >= neverSentMax {
		u.ids = make(map[int64]struct{})
	}
	u.ids[id] = struct{}{}
}

// follow: the text of row id has another row now.
func (u *neverSent) follow(id, now int64) {
	if u.has(id) {
		u.add(now)
		u.drop(id)
	}
}

func (u *neverSent) drop(id int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.ids, id)
}

func (u *neverSent) has(id int64) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	_, ok := u.ids[id]
	return ok
}

// Unsent reports that the server cannot have the text of row id.
func (s *SpoolStore) Unsent(id int64) bool { return s.unsent.has(id) }

// NoteSending says that an upload is about to give the text of row id a name on the server, or
// may have done so. The caller owns the name, so the program does not change the text now.
func (s *SpoolStore) NoteSending(id int64) { s.unsent.drop(id) }

// AddSent adds a save with this checksum and length to those that the claimed
// file can have.
func (b *SpoolBase) AddSent(sum []byte, length int64) {
	if len(sum) == sha256.Size {
		b.Earlier = string(addSentRecord([]byte(b.Earlier), sum, length))
	}
}

// NoteSentFile records f. A record of the same file stays and gets what is new: the
// file is still where it was, and any of the saves can be the one that it has. It
// returns the former copy when another one took its place.
func (s *SpoolStore) NoteSentFile(f SentFile) (formerCopy string, _ error) {
	if f.Claim.Ino == 0 || f.Claim.Ino > 1<<62 {
		return "", fmt.Errorf("spool sent file %q: invalid inode %d", f.Name, f.Claim.Ino)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return noteSentFile(s.db, f)
}

// noteReplacingSave records what a save that replaces a file of the server has now, before
// the program changes it. An upload of it can have ended without an answer, and the name
// then has these bytes. It is part of the change that opens the save again. was is the number
// that the row had for its uploads until now.
func (s *SpoolStore) noteReplacingSave(tx *sql.Tx, id, was int64) error {
	if s.unsent.has(was) {
		return nil
	}
	var name string
	var ino, mtime, ctime, length, replaced, size int64
	var sum []byte
	if err := tx.QueryRow(`SELECT nfs_path, base_ino, base_mtime_ns, base_ctime_ns, base_len, claim_ctime_ns, sha256, size
	 FROM spool_entries WHERE id=?`, id).Scan(&name, &ino, &mtime, &ctime, &length, &replaced, &sum, &size); err != nil {
		return fmt.Errorf("spool sent file of row %d: %w", id, err)
	}
	base := spoolBaseFromColumns(ino, mtime, ctime, length)
	if base.Kind != SpoolBaseReplace {
		return nil
	}
	base.CtimeNs = replaced
	base.AddSent(sum, size)
	_, err := noteSentFile(tx, SentFile{Name: name, Claim: base})
	return err
}

// Called with writeMu.
func noteSentFile(db interface {
	QueryRow(string, ...any) *sql.Row
	Exec(string, ...any) (sql.Result, error)
}, f SentFile) (formerCopy string, _ error) {
	f.Claim.AddSent([]byte(f.Claim.SentSHA), f.Claim.SentLen)
	earlier := f.Claim.Earlier
	if was, err := sentFile(db.QueryRow, f.Claim.Ino); err != nil {
		return "", err
	} else if was != nil {
		earlier = was.Claim.Earlier + earlier
		earlier = earlier[max(0, len(earlier)-sentRecordsMax*sentRecord):]
		if was.Moved {
			f.Name, f.Moved = was.Name, true
		}
		if f.Copy == "" {
			f.Copy = was.Copy
		} else {
			formerCopy = was.Copy
		}
		if f.Save == "" {
			f.Save = was.Save
		}
	}
	_, err := db.Exec(`INSERT OR REPLACE INTO spool_sent_files(inode, name, moved, mtime_ns, ctime_ns, size, earlier, copy, save_file)
	 VALUES(?,?,?,?,?,?,?,?,?)`, int64(f.Claim.Ino), f.Name, f.Moved, f.Claim.MtimeNs, f.Claim.CtimeNs, f.Claim.Len, []byte(earlier), f.Copy, f.Save)
	if err != nil {
		return "", fmt.Errorf("spool sent file %q: %w", f.Name, err)
	}
	return formerCopy, nil
}

const sentFileColumns = `SELECT inode, name, moved, mtime_ns, ctime_ns, size, earlier, copy, save_file FROM spool_sent_files`

func scanSentFile(scan func(...any) error) (*SentFile, error) {
	f := &SentFile{Claim: SpoolBase{Kind: SpoolBaseClaimed}}
	var ino int64
	var earlier []byte
	if err := scan(&ino, &f.Name, &f.Moved, &f.Claim.MtimeNs, &f.Claim.CtimeNs, &f.Claim.Len, &earlier, &f.Copy, &f.Save); err != nil {
		return nil, err
	}
	f.Claim.Ino, f.Claim.Earlier = uint64(ino), string(earlier)
	return f, nil
}

// SentFile returns the record of the server's file ino, or nil.
func (s *SpoolStore) SentFile(ino uint64) (*SentFile, error) {
	return sentFile(s.db.QueryRow, ino)
}

func sentFile(query func(string, ...any) *sql.Row, ino uint64) (*SentFile, error) {
	f, err := scanSentFile(query(sentFileColumns+` WHERE inode=?`, int64(ino)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return f, err
}

// SentFiles returns every record.
func (s *SpoolStore) SentFiles() (out []*SentFile, _ error) {
	rows, err := s.db.Query(sentFileColumns + ` ORDER BY rowid`)
	if err != nil {
		return nil, fmt.Errorf("spool sent files: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		f, err := scanSentFile(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// SentFileMoved records that the file has the name of its save on the server too.
func (s *SpoolStore) SentFileMoved(ino uint64, name string, ctimeNs int64) error {
	return s.execSent(`UPDATE spool_sent_files SET name=?, moved=0, ctime_ns=? WHERE inode=?`, name, ctimeNs, int64(ino))
}

func (s *SpoolStore) ForgetSentFile(ino uint64) error {
	return s.execSent(`DELETE FROM spool_sent_files WHERE inode=?`, int64(ino))
}

func (s *SpoolStore) execSent(query string, args ...any) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(query, args...); err != nil {
		return fmt.Errorf("spool sent file: %w", err)
	}
	return nil
}

// SaveOfFile returns the waiting save whose base is the server's file ino, or nil. It is one
// question: a save that a program goes on with gets a new number (TakeBackDraining), and
// between two questions it looked as if there were none.
func (s *SpoolStore) SaveOfFile(ino uint64) (*SpoolRow, error) {
	row, err := scanSpoolRow(s.db.QueryRow(
		`SELECT id, nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at, pause_since_ns, retry_after_ns, qualification_hold, retired_by
		 FROM spool_entries WHERE base_ino=? AND retired_by=0
		 AND drain_state IN ('writing','ready','draining') ORDER BY id DESC LIMIT 1`, int64(ino)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// SaveWithCopy returns the save that has the local copy file and is not on the server, or nil:
// it waits for its upload, or no upload goes on with it (DrainFailed).
func (s *SpoolStore) SaveWithCopy(file string) (*SpoolRow, error) {
	if file == "" {
		return nil, nil
	}
	row, err := scanSpoolRow(s.db.QueryRow(
		`SELECT id, nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at, pause_since_ns, retry_after_ns, qualification_hold, retired_by
		 FROM spool_entries WHERE spool_file=? AND retired_by=0 AND drain_state<>'done' ORDER BY id DESC LIMIT 1`, file).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// FailedSaveOfFile returns the name of a save whose base is the server's file ino and
// that no upload goes on with: it was set aside, or its tries are used up. "" is none.
func (s *SpoolStore) FailedSaveOfFile(ino uint64) (name string, _ error) {
	err := s.db.QueryRow(`SELECT nfs_path FROM spool_entries WHERE base_ino=? AND retired_by=0
	 AND drain_state='failed' ORDER BY id DESC LIMIT 1`, int64(ino)).Scan(&name)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	return name, nil
}

// UploadedInode returns the server's number of the file that the last save at name
// was uploaded as, when that save had size bytes; 0 when it is not known. The
// mirror's row can have this Mac's own number for the file until the server's word
// about it arrives, and only memory knows that the two are one.
func (s *SpoolStore) UploadedInode(name string, size int64) (uint64, error) {
	var ino, ctime, length int64
	var state string
	err := s.db.QueryRow(`SELECT base_ino, base_ctime_ns, size, drain_state FROM spool_entries
	 WHERE nfs_path=? AND retired_by=0 ORDER BY id DESC LIMIT 1`, name).Scan(&ino, &ctime, &length, &state)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (DrainState(state) != DrainDone || ino <= 0 || ctime != spoolBaseCtimeClaim || length != size) {
		return 0, nil
	}
	return uint64(max(ino, 0)), err
}
