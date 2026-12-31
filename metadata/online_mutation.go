package metadata

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const onlineMutationSchema = `
CREATE TABLE IF NOT EXISTS online_mutations (
 op_id TEXT PRIMARY KEY,
 kind TEXT NOT NULL,
 path TEXT NOT NULL,
 store_id TEXT NOT NULL,
 incarnation TEXT NOT NULL,
 revision INTEGER NOT NULL,
 backing_identity TEXT NOT NULL,
 mount_generation TEXT NOT NULL,
 old_eof INTEGER NOT NULL,
 target_eof INTEGER NOT NULL,
 write_offset INTEGER NOT NULL,
 write_length INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_online_mutations_path ON online_mutations(path);
`

// OnlineMutation is an unresolved backing operation. BackingIdentity must be
// evidence from the open backing object, not a pathname. MountGeneration must
// identify the mount in which that evidence was captured. The mutation caller
// owns namespace ordering, backing verification and Sync before Complete.
type OnlineMutation struct {
	OpID            string
	Kind            string // "truncate" or "write"
	Path            string
	StoreID         string
	Incarnation     string
	Revision        int64
	BackingIdentity string
	MountGeneration string
	OldEOF          int64
	TargetEOF       int64
	WriteOffset     int64
	WriteLength     int64
}

// PendingOnlineMutation lists journal rows that no completed write removed.
type PendingOnlineMutation struct{ Mutations []OnlineMutation }

func (e *PendingOnlineMutation) Error() string {
	if len(e.Mutations) == 0 {
		return "online mutation requires reconciliation"
	}
	return fmt.Sprintf("online mutation requires reconciliation for %d operation(s), first %s at %q",
		len(e.Mutations), e.Mutations[0].OpID, e.Mutations[0].Path)
}

func validOnlineMutation(m OnlineMutation, persisted bool) error {
	if m.Path == "" || m.Path == "." || m.Path == ".." || strings.HasPrefix(m.Path, "../") ||
		strings.HasPrefix(m.Path, "/") || strings.ContainsRune(m.Path, 0) || path.Clean(m.Path) != m.Path ||
		m.BackingIdentity == "" || m.MountGeneration == "" || m.OldEOF < 0 || m.TargetEOF < 0 ||
		m.WriteOffset < 0 || m.WriteLength < 0 {
		return ErrMirrorConflict
	}
	if m.Kind == "truncate" {
		if m.WriteOffset != 0 || m.WriteLength != 0 {
			return ErrMirrorConflict
		}
	} else if m.Kind == "write" {
		if m.WriteLength == 0 || m.WriteOffset > int64(^uint64(0)>>1)-m.WriteLength ||
			m.TargetEOF != max(m.OldEOF, m.WriteOffset+m.WriteLength) {
			return ErrMirrorConflict
		}
	} else {
		return ErrMirrorConflict
	}
	if persisted {
		id, err := hex.DecodeString(m.OpID)
		if err != nil || len(id) != 16 || m.StoreID == "" || m.Incarnation == "" || m.Revision < 1 {
			return fmt.Errorf("malformed online mutation %q: %w", m.OpID, ErrMirrorConflict)
		}
	} else if m.OpID != "" || m.StoreID != "" || m.Incarnation != "" || m.Revision != 0 {
		return ErrMirrorConflict
	}
	return nil
}

func onlineMutationColumns() string {
	return `op_id,kind,path,store_id,incarnation,revision,backing_identity,mount_generation,old_eof,target_eof,write_offset,write_length`
}

func inspectOnlineMutations(db *sql.DB) ([]OnlineMutation, error) {
	rows, err := db.Query(`SELECT ` + onlineMutationColumns() + ` FROM online_mutations ORDER BY op_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []OnlineMutation
	for rows.Next() {
		var m OnlineMutation
		if err := rows.Scan(&m.OpID, &m.Kind, &m.Path, &m.StoreID, &m.Incarnation, &m.Revision,
			&m.BackingIdentity, &m.MountGeneration, &m.OldEOF, &m.TargetEOF, &m.WriteOffset, &m.WriteLength); err != nil {
			return nil, err
		}
		if err := validOnlineMutation(m, true); err != nil {
			return nil, err
		}
		pending = append(pending, m)
	}
	return pending, rows.Err()
}

func (s *Store) InspectOnlineMutations() ([]OnlineMutation, error) {
	return inspectOnlineMutations(s.db)
}

// InspectOnlineMutationsAt opens only the journal for offline recovery. It never starts
// mirror migration, cache hydration, workers or a listener.
func InspectOnlineMutationsAt(dbPath string) ([]OnlineMutation, error) {
	if dbPath == "" || dbPath == ":memory:" {
		return nil, ErrMirrorConflict
	}
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: absPath, RawQuery: "mode=ro"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return inspectOnlineMutations(db)
}

// CheckOnlineMutationRecovery reports the rows still in the journal. Nothing
// refuses to start because of them; SettleOnlineMutations ends them.
func (s *Store) CheckOnlineMutationRecovery() error {
	pending, err := s.InspectOnlineMutations()
	if err != nil {
		return fmt.Errorf("check online mutation recovery: %w", err)
	}
	if len(pending) != 0 {
		return &PendingOnlineMutation{Mutations: pending}
	}
	return nil
}

// UnsettledOnlineWrites returns the paths that have a journal row, oldest
// row first. It reads no other column, so a damaged row is still listed.
func (s *Store) UnsettledOnlineWrites() ([]string, error) {
	rows, err := s.db.Query(`SELECT path FROM online_mutations GROUP BY path ORDER BY MIN(rowid)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// SettleOnlineMutations ends the journal rows of writes to name that failed,
// or whose process died. A client was told "done" only for bytes that the server
// has (nfs/write_rounds.go answers some before the row ends), so the server's
// file is the truth: backing is what the server shows now, nil
// when the name is gone. The mirror takes its length and time. Without a row
// nothing changes: a mirror that differs for another reason still refuses a
// write. The caller owns name in the namespace coordinator, so no row can
// belong to a write in progress. It reports whether a row was removed.
func (s *Store) SettleOnlineMutations(name string, backing fs.FileInfo) (bool, error) {
	var pending bool
	if err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM online_mutations WHERE path=?)`, name).Scan(&pending); err != nil || !pending {
		return false, err
	}
	if e := s.LookupByPath(name); e != nil && !e.IsDir && backing != nil && backing.Mode().IsRegular() &&
		(backing.Size() != e.Size || backing.ModTime().Unix() != e.Mtime.Unix()) {
		if err := s.SetSizeExact(name, backing.Size(), backing.ModTime()); err != nil {
			return false, err
		}
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.Exec(`DELETE FROM online_mutations WHERE path=?`, name)
	if err != nil {
		return false, fmt.Errorf("settle online mutation %q: %w", name, err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// beginOnlineMutationTx keeps the same SQLite connection pinned through the
// transaction. synchronous is connection-scoped, including under the NORMAL_ALL
// flag, so setting and verifying it on a pooled *DB is insufficient.
func (s *Store) beginOnlineMutationTx() (*sql.Tx, func(), error) {
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return nil, nil, err
	}
	closeConn := func() { _ = conn.Close() }
	if _, err := conn.ExecContext(context.Background(), `PRAGMA synchronous=FULL`); err != nil {
		closeConn()
		return nil, nil, err
	}
	var mode int
	if err := conn.QueryRowContext(context.Background(), `PRAGMA synchronous`).Scan(&mode); err != nil {
		closeConn()
		return nil, nil, err
	}
	if mode != 2 {
		closeConn()
		return nil, nil, fmt.Errorf("online mutation requires SQLite synchronous=FULL, got %d", mode)
	}
	var journalMode string
	if err := conn.QueryRowContext(context.Background(), `PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		closeConn()
		return nil, nil, err
	}
	if !strings.EqualFold(journalMode, "wal") {
		closeConn()
		return nil, nil, fmt.Errorf("online mutation requires durable SQLite WAL, got %q", journalMode)
	}
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		closeConn()
		return nil, nil, err
	}
	return tx, closeConn, nil
}

// BeginOnlineMutation commits the intent before its caller may mutate backing
// bytes. A captured present-row token and the durable store ID are required.
// Pending ancestor, descendant and same-path intents exclude a new operation.
func (s *Store) BeginOnlineMutation(expected MirrorToken, m OnlineMutation) (OnlineMutation, error) {
	if expected.Path != m.Path || expected.Incarnation == "" || validOnlineMutation(m, false) != nil {
		return OnlineMutation{}, ErrMirrorConflict
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.RLock()
	cached := s.pathCache[m.Path]
	cachedConflict := cached != nil && cached.Version != expected
	s.mu.RUnlock()
	if cachedConflict {
		return OnlineMutation{}, ErrMirrorConflict
	}
	tx, closeConn, err := s.beginOnlineMutationTx()
	if err != nil {
		return OnlineMutation{}, err
	}
	defer closeConn()
	defer tx.Rollback()
	if err := validateExpected(tx, expected); err != nil {
		return OnlineMutation{}, err
	}
	var size int64
	var isDir int
	if err := tx.QueryRow(`SELECT size,is_dir FROM entries WHERE path=?`, m.Path).Scan(&size, &isDir); err != nil {
		return OnlineMutation{}, err
	}
	if isDir != 0 || size != m.OldEOF {
		return OnlineMutation{}, ErrMirrorConflict
	}
	var overlaps int
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM online_mutations WHERE path=?
 OR substr(path,1,length(?)+1)=?||'/'
 OR substr(?,1,length(path)+1)=path||'/')`, m.Path, m.Path, m.Path, m.Path).Scan(&overlaps); err != nil {
		return OnlineMutation{}, err
	}
	if overlaps != 0 {
		return OnlineMutation{}, ErrMirrorConflict
	}
	if err := tx.QueryRow(`SELECT value FROM store_meta WHERE key='mirror_store_id'`).Scan(&m.StoreID); err != nil {
		return OnlineMutation{}, err
	}
	if m.StoreID == "" {
		return OnlineMutation{}, ErrMirrorConflict
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return OnlineMutation{}, err
	}
	m.OpID = hex.EncodeToString(id[:])
	m.Incarnation, m.Revision = expected.Incarnation, expected.Revision
	res, err := tx.Exec(`INSERT INTO online_mutations (`+onlineMutationColumns()+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		m.OpID, m.Kind, m.Path, m.StoreID, m.Incarnation, m.Revision, m.BackingIdentity,
		m.MountGeneration, m.OldEOF, m.TargetEOF, m.WriteOffset, m.WriteLength)
	if err != nil {
		return OnlineMutation{}, err
	}
	if err := exactlyOneRow(res); err != nil {
		return OnlineMutation{}, err
	}
	var stored OnlineMutation
	err = tx.QueryRow(`SELECT `+onlineMutationColumns()+` FROM online_mutations WHERE op_id=?`, m.OpID).
		Scan(&stored.OpID, &stored.Kind, &stored.Path, &stored.StoreID, &stored.Incarnation,
			&stored.Revision, &stored.BackingIdentity, &stored.MountGeneration, &stored.OldEOF,
			&stored.TargetEOF, &stored.WriteOffset, &stored.WriteLength)
	if err != nil {
		return OnlineMutation{}, err
	}
	if stored != m {
		return OnlineMutation{}, ErrMirrorConflict
	}
	if err := tx.Commit(); err != nil {
		return OnlineMutation{}, err
	}
	return m, nil
}

// CompleteOnlineMutation must only be called after backing identity/EOF have
// been verified on the open descriptor and the backing mutation has been
// durably synced. Any uncertainty leaves the intent pending for inspection.
func (s *Store) CompleteOnlineMutation(m OnlineMutation, mtime time.Time) (*Entry, error) {
	return s.CompleteOnlineMutationDated(m, time.Unix(mtime.Unix(), 0), false)
}

// CompleteOnlineMutationDated is CompleteOnlineMutation; exact says that the
// server has mtime to the nanosecond. Otherwise mtime is only shown, until the
// date of the server follows with the feed.
func (s *Store) CompleteOnlineMutationDated(m OnlineMutation, mtime time.Time, exact bool) (*Entry, error) {
	if err := validOnlineMutation(m, true); err != nil {
		return nil, err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.RLock()
	cached := s.pathCache[m.Path]
	cachedConflict := cached != nil && cached.Version != (MirrorToken{Path: m.Path, Incarnation: m.Incarnation, Revision: m.Revision})
	s.mu.RUnlock()
	if cachedConflict {
		return nil, ErrMirrorConflict
	}
	tx, closeConn, err := s.beginOnlineMutationTx()
	if err != nil {
		return nil, err
	}
	defer closeConn()
	defer tx.Rollback()
	var storeID string
	if err := tx.QueryRow(`SELECT value FROM store_meta WHERE key='mirror_store_id'`).Scan(&storeID); err != nil {
		return nil, err
	}
	if storeID != m.StoreID {
		return nil, ErrMirrorConflict
	}
	res, err := tx.Exec(`UPDATE entries SET size=?,mtime=?,mtime_nsec=?,ctime_ns=?,revision=revision+1
 WHERE path=? AND incarnation=? AND revision=? AND size=? AND is_dir=0`,
		m.TargetEOF, mtime.Unix(), nsecSQL(mtime, exact), time.Now().UnixNano(), m.Path, m.Incarnation, m.Revision, m.OldEOF)
	if err != nil {
		return nil, err
	}
	if err := exactlyOneRow(res); err != nil {
		return nil, err
	}
	res, err = tx.Exec(`DELETE FROM online_mutations WHERE op_id=? AND kind=? AND path=? AND store_id=?
 AND incarnation=? AND revision=? AND backing_identity=? AND mount_generation=?
 AND old_eof=? AND target_eof=? AND write_offset=? AND write_length=?`,
		m.OpID, m.Kind, m.Path, m.StoreID, m.Incarnation, m.Revision, m.BackingIdentity,
		m.MountGeneration, m.OldEOF, m.TargetEOF, m.WriteOffset, m.WriteLength)
	if err != nil {
		return nil, err
	}
	if err := exactlyOneRow(res); err != nil {
		return nil, err
	}
	e, err := scanEntry(tx.QueryRow(`SELECT `+serveColumns+` FROM entries WHERE path=?`, m.Path))
	if err != nil {
		return nil, err
	}
	if e.Size != m.TargetEOF || e.Version.Incarnation != m.Incarnation || e.Version.Revision != m.Revision+1 {
		return nil, ErrMirrorConflict
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	e.Mtime = mtime
	s.mu.Lock()
	s.uploaded.forget(e.Inode)
	if mapped, ok := s.fileInodes.onVolume(e.Inode); ok {
		s.uploaded.forget(mapped)
	}
	if old := s.pathCache[m.Path]; old != nil && exact {
		s.attrObs.noteAsIs(old.Inode, old.NFSMtime().UnixNano())
	}
	s.publishEntryLocked(e)
	s.mu.Unlock()
	return e.snapshot(), nil
}
