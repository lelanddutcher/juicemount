// Package pin manages the pinned-paths registry and the prefetcher that
// keeps those paths warm in JuiceFS's local SSD cache.
//
// Mental model:
//   - User calls Pin("/Volumes/zpool/Project_Foo") — recursive.
//   - We persist every individual file path to SQLite as "pinned".
//   - The Prefetcher reads each pinned path through the FUSE mount, which
//     causes JuiceFS to populate its own LRU cache.
//   - A periodic re-warmup worker re-reads pinned paths every ~6 hours so
//     they don't fall off the LRU under cache pressure.
//   - Unpin removes the registry entry and lets natural eviction happen.
//
// We do NOT modify JuiceFS's cache directory directly. We're a layer on top.
package pin

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Status describes where a pinned path is in its lifecycle.
type Status int

const (
	StatusUnknown     Status = iota
	StatusPending            // pinned but not yet prefetched
	StatusPrefetching        // currently being read into cache
	StatusReady              // bytes confirmed cached
	StatusFailed             // last prefetch attempt failed
	StatusUnpinned           // user removed; eligible for eviction
)

func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusPrefetching:
		return "prefetching"
	case StatusReady:
		return "ready"
	case StatusFailed:
		return "failed"
	case StatusUnpinned:
		return "unpinned"
	default:
		return "unknown"
	}
}

// Entry is a single pinned file's record.
type Entry struct {
	Path           string
	Generation     string // durable random incarnation; never inherited by a repin
	Size           int64
	Status         Status
	BytesCached    int64
	LastPrefetched time.Time
	LastError      string
	PinnedAt       time.Time
	PinRoot        string // the directory the user pinned (so Unpin can find siblings)
	Authority      []byte // opaque durable producer witness; never inferred from Status alone
}

const schema = `
CREATE TABLE IF NOT EXISTS pinned_files (
    path             TEXT PRIMARY KEY,
    size             INTEGER NOT NULL,
    status           INTEGER NOT NULL,
    bytes_cached     INTEGER NOT NULL DEFAULT 0,
    last_prefetched  INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT NOT NULL DEFAULT '',
    pinned_at        INTEGER NOT NULL,
    pin_root         TEXT NOT NULL DEFAULT '',
    pin_generation   TEXT NOT NULL DEFAULT '',
    authority        BLOB NOT NULL DEFAULT X'',
    pin_inode        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_pinned_status ON pinned_files(status);
CREATE INDEX IF NOT EXISTS idx_pinned_root ON pinned_files(pin_root);
CREATE TABLE IF NOT EXISTS pinned_roots (
    root_path  TEXT PRIMARY KEY,
    root_inode INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_pinned_roots_inode ON pinned_roots(root_inode) WHERE root_inode != 0;
`

// Store is a thread-safe SQLite-backed pinned-paths registry.
type Store struct {
	db         *sql.DB
	mu         sync.RWMutex
	rootInodes map[string]uint64   // cached root_path -> recorded backend root_inode (guarded by mu)
	reproving  map[string]struct{} // moved generations temporarily held during fast-reprove (guarded by mu)

	// Only producer-finalized or locally restored witnesses enter this RAM
	// index. SQLite StatusReady alone and old Prefetching byte counts cannot
	// authorize an NFS open. IsPinnedReady performs no SQL or remote I/O.
	readyMu        sync.RWMutex
	ready          map[string]Entry     // admitted generation and witness, never a raw SQL Ready row
	readyValidator func(Entry) bool     // immutable once installed; RAM-only and no Redis/SQL
	readyRevoker   func(string, string) // exact-generation provider cleanup, after readyMu unlock

	afterCounters func() // tests: between the two reads of a report's snapshot
}

// Open creates or opens the pin store at the given path. Use ":memory:" for
// tests. The DB file can be the same one as the metadata store or a separate
// file; pinned_files is its own table.
func Open(dbPath string) (*Store, error) {
	if dbPath == ":memory:" {
		dbPath = "file::memory:?mode=memory&cache=shared"
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// busy_timeout matches the metadata store. Without it, a concurrent
	// IsPinnedReady on the hot offline-gate path returns "database is
	// locked" the instant a Pin/UpdateStatus transaction begins. With
	// 30 000 ms the reader waits for the writer to finish (typically
	// <50 ms) instead of erroring up to the NFS handler, which returns
	// EIO to the kernel and looks like "the mount is broken."
	if _, err := db.Exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 30000;`); err != nil {
		db.Close()
		return nil, fmt.Errorf("set pragmas: %w", err)
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}
	if err := migratePinGenerations(db); err != nil {
		db.Close()
		return nil, err
	}
	if err := migrateRootWalk(db); err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db}
	if err := s.initTotals(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func newPinGeneration() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

// Existing pre-incarnation rows cannot authorize a still-running old worker.
// Give each a new durable token and conservatively queue it for recheck.
func migratePinGenerations(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(pinned_files)`)
	if err != nil {
		return err
	}
	hasGeneration := false
	hasAuthority := false
	hasPinInode := false
	for rows.Next() {
		var id, notNull, pk int
		var name, kind string
		var defaultValue any
		if err := rows.Scan(&id, &name, &kind, &notNull, &defaultValue, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "pin_generation" {
			hasGeneration = true
		}
		if name == "authority" {
			hasAuthority = true
		}
		if name == "pin_inode" {
			hasPinInode = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if !hasGeneration {
		if _, err := db.Exec(`ALTER TABLE pinned_files ADD COLUMN pin_generation TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if !hasAuthority {
		if _, err := db.Exec(`ALTER TABLE pinned_files ADD COLUMN authority BLOB NOT NULL DEFAULT X''`); err != nil {
			return err
		}
	}
	if !hasPinInode {
		if _, err := db.Exec(`ALTER TABLE pinned_files ADD COLUMN pin_inode INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err = tx.Query(`SELECT path FROM pinned_files WHERE pin_generation = ''`)
	if err != nil {
		return err
	}
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			rows.Close()
			return err
		}
		paths = append(paths, path)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, path := range paths {
		generation, err := newPinGeneration()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE pinned_files SET pin_generation=?,status=?,bytes_cached=0,last_prefetched=0,last_error='',authority=X'' WHERE path=? AND pin_generation=''`, generation, int(StatusPending), path); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// Earlier builds used StatusReady for bytes-only FUSE hydration. Those
	// rows have no authority witness and must be reacquired, not stranded.
	if _, err := db.Exec(`UPDATE pinned_files SET status=?,bytes_cached=0,last_prefetched=0,last_error='' WHERE status=? AND length(authority)=0`, int(StatusPending), int(StatusReady)); err != nil {
		return err
	}
	if _, err := db.Exec(`UPDATE pinned_files SET status=?,bytes_cached=0,last_error='',authority=X'' WHERE status=?`, int(StatusPending), int(StatusPrefetching)); err != nil {
		return err
	}
	// Backfill pinned_roots from pre-existing pinned_files rows so legacy pin
	// databases track every pinned root for inode-based rename following.
	if _, err := db.Exec(`
		INSERT OR IGNORE INTO pinned_roots (root_path, root_inode, created_at)
		SELECT pin_root, 0, MIN(pinned_at)
		FROM pinned_files
		WHERE pin_root != ''
		GROUP BY pin_root`); err != nil {
		return err
	}
	_, err = db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_pinned_generation ON pinned_files(pin_generation) WHERE pin_generation != ''`)
	return err
}

func (s *Store) Close() error { return s.db.Close() }

func normalizePinRoot(root string) string {
	if root == "" {
		return ""
	}
	trimmed := strings.TrimRight(root, "/")
	if trimmed == "" {
		return "/"
	}
	return trimmed
}

// Pin adds a single file to the registry. Idempotent; existing entries with
// the same path are updated to Pending status (re-queue them for prefetch).
func (s *Store) Pin(path string, size int64, root string) error {
	root = normalizePinRoot(root)
	generation, err := newPinGeneration()
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// One transaction: a row that was replaced while its admission stays
	// would be reported, and counted, as the old one.
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMilli()
	_, err = tx.Exec(`
		INSERT INTO pinned_files (path, size, status, pinned_at, pin_root, pin_generation)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(path) DO UPDATE SET
		    size = excluded.size,
		    status = ?,
		    pinned_at = excluded.pinned_at,
		    pin_root = excluded.pin_root,
		    pin_generation = excluded.pin_generation,
		    bytes_cached = 0, last_prefetched = 0, last_error = '', authority = X''`,
		path, size, int(StatusPending), now, root, generation,
		int(StatusPending),
	)
	if err != nil {
		return fmt.Errorf("pin %q: %w", path, err)
	}
	if root != "" {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO pinned_roots (root_path, root_inode, created_at) VALUES (?, 0, ?)`, root, now); err != nil {
			return fmt.Errorf("pin root %q: %w", root, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.RevokeReady(path)
	return nil
}

// PinMany pins a batch of paths in a single transaction. Much faster than
// looping Pin() when adding hundreds/thousands of files at once.
func (s *Store) PinMany(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	// Both statements are part of the transaction: a failed batch leaves the
	// triggers and the counters as they were.
	recount := len(entries) >= totalsBatch
	if recount {
		if _, err := tx.Exec(totalsTriggersOff); err != nil {
			tx.Rollback()
			return fmt.Errorf("pin totals: %w", err)
		}
	}
	stmt, err := tx.Prepare(`
		INSERT INTO pinned_files (path, size, status, pinned_at, pin_root, pin_generation)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(path) DO UPDATE SET
		    size = excluded.size,
		    status = ?,
		    pinned_at = excluded.pinned_at,
		    pin_root = excluded.pin_root,
		    pin_generation = excluded.pin_generation,
		    bytes_cached = 0, last_prefetched = 0, last_error = '', authority = X''`)
	if err != nil {
		tx.Rollback()
		return err
	}
	defer stmt.Close()
	now := time.Now().UnixMilli()
	roots := make(map[string]struct{})
	for _, e := range entries {
		generation, genErr := newPinGeneration()
		if genErr != nil {
			tx.Rollback()
			return genErr
		}
		pinRoot := normalizePinRoot(e.PinRoot)
		_, err := stmt.Exec(
			e.Path, e.Size, int(StatusPending), now, pinRoot, generation,
			int(StatusPending),
		)
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("pin %q: %w", e.Path, err)
		}
		if pinRoot != "" {
			roots[pinRoot] = struct{}{}
		}
	}
	for root := range roots {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO pinned_roots (root_path, root_inode, created_at) VALUES (?, 0, ?)`, root, now); err != nil {
			tx.Rollback()
			return fmt.Errorf("pin root %q: %w", root, err)
		}
	}
	if recount {
		if _, err := tx.Exec(totalsSchema); err != nil {
			tx.Rollback()
			return fmt.Errorf("pin totals: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, e := range entries {
		s.RevokeReady(e.Path)
	}
	return nil
}

// Unpin removes paths under root (everything pinned with this root or
// matching it as a prefix). Returns count removed.
func (s *Store) Unpin(root string) (int, error) {
	norm := normalizePinRoot(root)
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(`DELETE FROM pinned_files WHERE pin_root = ? OR pin_root = ? OR path = ? OR path = ?`,
		norm, root, norm, root)
	if err != nil {
		return 0, err
	}
	_, _ = s.db.Exec(`DELETE FROM pinned_roots WHERE root_path = ? OR root_path = ?`, norm, root)
	delete(s.rootInodes, norm)
	delete(s.rootInodes, root)
	n, _ := res.RowsAffected()
	s.readyMu.Lock()
	var removed []Entry
	for path, entry := range s.ready {
		if path == norm || path == root || entry.PinRoot == norm || entry.PinRoot == root {
			removed = append(removed, entry)
			delete(s.ready, path)
		}
	}
	revoke := s.readyRevoker
	s.readyMu.Unlock()
	if revoke != nil {
		for _, entry := range removed {
			revoke(entry.Path, entry.Generation)
		}
	}
	return int(n), nil
}

// UnpinPath removes a single path entry.
func (s *Store) UnpinPath(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var pinRoot string
	_ = s.db.QueryRow(`SELECT pin_root FROM pinned_files WHERE path = ?`, path).Scan(&pinRoot)
	_, err := s.db.Exec(`DELETE FROM pinned_files WHERE path = ?`, path)
	if err == nil {
		if pinRoot != "" {
			var left int
			if qerr := s.db.QueryRow(`SELECT COUNT(*) FROM pinned_files WHERE pin_root = ?`, pinRoot).Scan(&left); qerr == nil && left == 0 {
				_, _ = s.db.Exec(`DELETE FROM pinned_roots WHERE root_path = ?`, pinRoot)
				delete(s.rootInodes, pinRoot)
			}
		}
		s.RevokeReady(path)
	}
	return err
}

// UpdateStatus is retained for synchronous legacy callers. Asynchronous
// prefetch work must use UpdateStatusForEntry to fence superseded attempts.
func (s *Store) UpdateStatus(path string, status Status, bytesCached int64, errMsg string) error {
	if status == StatusReady {
		return fmt.Errorf("pin Ready requires durable authority witness")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	_, err := s.db.Exec(`
		UPDATE pinned_files
		SET status = ?, bytes_cached = ?, last_prefetched = ?, last_error = ?, authority = X''
		WHERE path = ?`,
		int(status), bytesCached, now, errMsg, path)
	if err == nil {
		s.RevokeReady(path)
	}
	return err
}

// UpdateStatusForEntry is the only status publication path for an asynchronous
// prefetch job. A deleted/recreated or repinned path has a different generation.
func (s *Store) UpdateStatusForEntry(e Entry, status Status, bytesCached int64, errMsg string) (bool, error) {
	if status == StatusReady {
		return false, fmt.Errorf("pin Ready requires durable authority witness")
	}
	if e.Generation == "" {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET status=?,bytes_cached=?,last_prefetched=?,last_error=?,authority=X'' WHERE path=? AND pin_generation=?`,
		int(status), bytesCached, time.Now().UnixMilli(), errMsg, e.Path, e.Generation)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if changed != 0 {
		s.RevokeReady(e.Path)
	}
	return changed == 1, nil
}

// UpdateProgress records the bytes of an in-flight attempt that are on disk.
// It changes neither the status nor the authority, and only the exact
// Prefetching generation.
func (s *Store) UpdateProgress(e Entry, bytesCached int64) (bool, error) {
	if e.Generation == "" || bytesCached < 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET bytes_cached=? WHERE path=? AND pin_generation=? AND status=?`,
		min(bytesCached, e.Size), e.Path, e.Generation, int(StatusPrefetching))
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// AdoptSize sets the size of the exact Prefetching generation e to the
// file's current size, before its attempt captures the file. A teammate's
// append changes the file after the pin; the row kept the size from pin time,
// so every later attempt refused the file as changed, and the pin stayed
// Failed for good (laptop run 2026-11-14, bug P5). It reports the entry the
// attempt continues with.
func (s *Store) AdoptSize(e Entry, size int64) (Entry, bool, error) {
	if e.Generation == "" || size < 0 || e.Status != StatusPrefetching {
		return e, false, nil
	}
	if size == e.Size {
		return e, true, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET size=? WHERE path=? AND pin_generation=? AND status=?`,
		size, e.Path, e.Generation, int(StatusPrefetching))
	if err != nil {
		return e, false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return e, false, err
	}
	e.Size = size
	return e, true, nil
}

// CompleteReady commits the opaque, already-verified producer witness last.
// Publication remains unavailable until AdmitReady validates local state.
func (s *Store) CompleteReady(e Entry, authority []byte) (bool, error) {
	if e.Generation == "" || len(authority) == 0 || e.Size < 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET status=?,bytes_cached=size,last_prefetched=?,last_error='',authority=? WHERE path=? AND pin_generation=? AND status=?`,
		int(StatusReady), time.Now().UnixMilli(), authority, e.Path, e.Generation, int(StatusPrefetching))
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// ClaimPrefetch atomically gives one queued attempt its own durable generation.
// A duplicate queue item or a later repair cannot inherit this worker's token.
func (s *Store) ClaimPrefetch(e Entry) (Entry, bool, error) {
	if e.Generation == "" || e.Status == StatusUnknown {
		return Entry{}, false, nil
	}
	generation, err := newPinGeneration()
	if err != nil {
		return Entry{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, held := s.reproving[e.Generation]; held {
		return Entry{}, false, nil
	}
	status := StatusPrefetching
	bytesCached := int64(0)
	result, err := s.db.Exec(`UPDATE pinned_files SET pin_generation=?,status=?,bytes_cached=?,last_prefetched=?,authority=X'' WHERE path=? AND pin_generation=? AND status=?`,
		generation, int(status), bytesCached, time.Now().UnixMilli(), e.Path, e.Generation, int(e.Status))
	if err != nil {
		return Entry{}, false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return Entry{}, false, err
	}
	if changed != 1 {
		return Entry{}, false, nil
	}
	s.RevokeReady(e.Path)
	e.Generation, e.Status, e.BytesCached, e.Authority = generation, status, bytesCached, nil
	return e, true, nil
}

// SetPinInode records the inode whose blocks juicefs pins for path. Unlike
// the authority, no status change clears it (RequeueForRepair, a failure, a
// re-pin of the same path): the pin guard keeps that inode's juicefs pins
// for as long as the path is pinned, also when a relaunch has no server to
// look the file up again. Only Unpin removes it, with the row.
func (s *Store) SetPinInode(path string, inode uint64) error {
	if inode == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE pinned_files SET pin_inode=? WHERE path=? AND pin_inode!=?`, int64(inode), path, int64(inode))
	return err
}

// PinInodes returns the recorded juicefs pin inode of every pinned path
// that has one.
func (s *Store) PinInodes() (map[string]uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT path, pin_inode FROM pinned_files WHERE pin_inode != 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]uint64{}
	for rows.Next() {
		var path string
		var ino int64
		if err := rows.Scan(&path, &ino); err != nil {
			return nil, err
		}
		out[path] = uint64(ino)
	}
	return out, rows.Err()
}

// ReadyWithoutInode returns the authority of every ready path that has no
// recorded inode: a pin that was made without juicefs's own pins.
func (s *Store) ReadyWithoutInode() (authorities [][]byte, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT authority FROM pinned_files WHERE pin_inode = 0 AND status = ?`, int(StatusReady))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var authority []byte
		if err := rows.Scan(&authority); err != nil {
			return nil, err
		}
		authorities = append(authorities, authority)
	}
	return authorities, rows.Err()
}

// RequeueForRepair revokes any earlier worker before Pending becomes visible.
// It keeps pin_inode (SetPinInode).
func (s *Store) RequeueForRepair(e Entry) (bool, error) {
	if e.Generation == "" {
		return false, nil
	}
	generation, err := newPinGeneration()
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET pin_generation=?,status=?,bytes_cached=0,last_prefetched=0,last_error='',authority=X'' WHERE path=? AND pin_generation=?`,
		generation, int(StatusPending), e.Path, e.Generation)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if changed != 0 {
		s.RevokeReady(e.Path)
	}
	return changed == 1, nil
}

// SetReadyValidator installs the immutable, RAM-only local authority check.
// Production wires it before any Ready admission or NFS listener publication.
func (s *Store) SetReadyValidator(validate func(Entry) bool) error {
	if validate == nil {
		return fmt.Errorf("pin ready validator is nil")
	}
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if s.readyValidator != nil {
		return fmt.Errorf("pin ready validator is already configured")
	}
	s.readyValidator = validate
	s.ready = make(map[string]Entry)
	return nil
}

// SetReadyRevoker installs a local-only cleanup hook before workers start.
// The hook must not call back into Store; mutations can hold s.mu.
func (s *Store) SetReadyRevoker(revoke func(string, string)) error {
	if revoke == nil {
		return fmt.Errorf("nil pin ready revoker")
	}
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if s.readyRevoker != nil {
		return fmt.Errorf("pin ready revoker already configured")
	}
	s.readyRevoker = revoke
	return nil
}

// ReadyAdmission is a pure RAM check. StatusReady in SQLite alone never
// authorizes a read, including a legacy row or a crash before Finalize.
func (s *Store) ReadyAdmission(path string) (Entry, bool) {
	s.readyMu.RLock()
	entry, ok := s.ready[path]
	validate := s.readyValidator
	s.readyMu.RUnlock()
	if !ok || validate == nil || !validate(entry) {
		return Entry{}, false
	}
	s.readyMu.RLock()
	current, still := s.ready[path]
	s.readyMu.RUnlock()
	return entry, still && current.Generation == entry.Generation
}

func (s *Store) IsPinnedReady(path string) bool {
	_, ok := s.ReadyAdmission(path)
	return ok
}

// AdmitReady is called only after producer Finalize or locally verified boot
// restore. The SQL check and RAM install are serialized with pin mutations.
func (s *Store) AdmitReady(e Entry) (bool, error) {
	if e.Generation == "" || len(e.Authority) == 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var status int
	var authority []byte
	var cached int64
	var root string
	err := s.db.QueryRow(`SELECT status,authority,bytes_cached,pin_root FROM pinned_files WHERE path=? AND pin_generation=?`, e.Path, e.Generation).Scan(&status, &authority, &cached, &root)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if Status(status) != StatusReady || !bytes.Equal(authority, e.Authority) {
		return false, nil
	}
	e.BytesCached, e.PinRoot = cached, root // what a status report counts
	s.readyMu.Lock()
	if s.ready == nil {
		s.ready = make(map[string]Entry)
	}
	s.ready[e.Path] = e
	s.readyMu.Unlock()
	return true, nil
}

// TouchReady records a completed local revalidation without rotating its
// generation or revoking a still-valid witness. A superseding pin/repair
// cannot inherit the refresh timestamp.
func (s *Store) TouchReady(e Entry) (bool, error) {
	if e.Generation == "" || len(e.Authority) == 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`UPDATE pinned_files SET last_prefetched=? WHERE path=? AND pin_generation=? AND status=? AND authority=?`,
		time.Now().UnixMilli(), e.Path, e.Generation, int(StatusReady), e.Authority)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed == 1, err
}

// RevokeReady removes one admission immediately after a local mutation.
func (s *Store) RevokeReady(path string) {
	s.readyMu.Lock()
	old, existed := s.ready[path]
	delete(s.ready, path)
	revoke := s.readyRevoker
	s.readyMu.Unlock()
	if existed && revoke != nil {
		revoke(path, old.Generation)
	}
}

func (s *Store) RevokeReadyIfGeneration(path, generation string) {
	s.readyMu.Lock()
	revoked := false
	if current, ok := s.ready[path]; ok && current.Generation == generation {
		delete(s.ready, path)
		revoked = true
	}
	revoke := s.readyRevoker
	s.readyMu.Unlock()
	if revoked && revoke != nil {
		revoke(path, generation)
	}
}

// PinnedPaths returns the set of all paths in the pin store, regardless of
// status (Pending, Prefetching, Ready, Failed). Used by the metadata layer's
// prune and eviction logic to enforce the invariant that a pinned path is
// NEVER pruned from the metadata caches — pinning is an explicit user
// contract that the file should remain offline-accessible. Bounded by the
// number of pins (typically <1000); cheap to fetch on demand.
//
// Returns an explicit error on DB failure (QA-30 code review HIGH-2): callers
// MUST treat an error as "I don't know what's pinned" and fail-safe — i.e.
// SKIP any prune or eviction pass that depended on this set. Silently
// returning an empty map would re-introduce the very ESTALE-on-pinned-media
// bug QA-30 was created to close (a SQLite hiccup would unprotect every
// pinned file).
func (s *Store) PinnedPaths() (map[string]struct{}, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT path FROM pinned_files`)
	if err != nil {
		return nil, fmt.Errorf("pin: query pinned paths: %w", err)
	}
	defer rows.Close()
	out := make(map[string]struct{}, 256)
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("pin: scan pinned path: %w", err)
		}
		out[p] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pin: iterate pinned paths: %w", err)
	}
	return out, nil
}

// Pending returns up to limit entries waiting for prefetch, skipping
// generations temporarily held for fast-reprove after a folder rename.
func (s *Store) Pending(limit int) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fetchLimit := limit
	if fetchLimit > 0 {
		fetchLimit += len(s.reproving)
	}
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE status = ?
		ORDER BY pinned_at ASC
		LIMIT ?`,
		int(StatusPending), fetchLimit)
	if err != nil {
		return nil, err
	}
	entries, err := scanEntries(rows)
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(s.reproving) == 0 {
		return entries, nil
	}
	out := make([]Entry, 0, len(entries))
	for _, e := range entries {
		if _, skip := s.reproving[e.Generation]; skip {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// FailedOldest returns up to limit failed entries, the oldest attempt first.
func (s *Store) FailedOldest(limit int) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE status = ?
		ORDER BY last_prefetched ASC
		LIMIT ?`,
		int(StatusFailed), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// Stale returns entries whose last_prefetched is older than ttl, suitable
// for re-warmup. Used by the periodic re-warmer to prevent eviction.
func (s *Store) Stale(ttl time.Duration, limit int) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cutoff := time.Now().Add(-ttl).UnixMilli()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE status = ? AND last_prefetched < ?
		ORDER BY last_prefetched ASC
		LIMIT ?`,
		int(StatusReady), cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// AllPinnedForRepair returns every entry the user has pinned that we
// might want to re-prefetch — Ready, Prefetching, AND Failed. Pending is
// excluded (the worker pool is already going to pick it up). The verify
// flow uses this to re-attempt files that errored on a previous run
// (commonly: FUSE was momentarily unmounted right after a restart, every
// open() returned ENOENT, all the entries got marked Failed, and the
// user has no obvious way to retry them short of unpinning and re-pinning).
func (s *Store) AllPinnedForRepair(limit int) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE status IN (?, ?, ?)
		ORDER BY last_prefetched ASC
		LIMIT ?`,
		int(StatusReady), int(StatusPrefetching), int(StatusFailed), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

func (s *Store) queryStatus(status Status, limit int) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE status = ?
		ORDER BY pinned_at ASC
		LIMIT ?`,
		int(status), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// All returns every pinned entry. Use for status reports; not the hot path.
func (s *Store) All() ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		ORDER BY pin_root, path`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEntries(rows)
}

// Get returns the pin row for exactly this path, or (nil, false) when the path
// has no pinned_files row. Unlike IsPinnedReady (a boolean offline-gate check),
// Get exposes the raw durable scheduler row. Its Ready status and byte counter
// are not current residency until ReadyAdmission validates this generation.
// Not a hot path; one indexed lookup on the path primary key.
func (s *Store) Get(path string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		WHERE path = ?
		LIMIT 1`, path)
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	entries, err := scanEntries(rows)
	if err != nil || len(entries) == 0 {
		return nil, false
	}
	e := entries[0]
	return &e, true
}

// PinRoots returns the distinct pin roots and aggregate stats per root.
type RootSummary struct {
	Root             string `json:"root"`
	TotalFiles       int    `json:"total_files"`
	ReadyFiles       int    `json:"ready_files"`
	PendingFiles     int    `json:"pending_files"`
	PrefetchingFiles int    `json:"prefetching_files"`
	FailedFiles      int    `json:"failed_files"`
	TotalBytes       int64  `json:"total_bytes"`
	CachedBytes      int64  `json:"cached_bytes"`
	// The last walk of the folder (rootsync.go): what it could not read, and
	// when it ended (Unix seconds; 0 before the first walk of this build).
	WalkError         string `json:"walk_error,omitempty"`
	UnreadableFolders int    `json:"unreadable_folders,omitempty"`
	LastWalkAt        int64  `json:"last_walk_at,omitempty"`
}

func (s *Store) PinRoots() ([]RootSummary, error) {
	totals, ready, err := s.snapshot()
	if err != nil {
		return nil, err
	}
	admitted := s.admitted(ready)
	var out []RootSummary
	for _, t := range totals {
		if t.root == "" {
			continue
		}
		if len(out) == 0 || out[len(out)-1].Root != t.root {
			out = append(out, RootSummary{Root: t.root})
		}
		r := &out[len(out)-1]
		r.TotalFiles += t.files
		r.TotalBytes += t.bytes
		switch t.status {
		case StatusReady:
			// A Ready row that this process has not admitted shows as pending.
			n := admitted[t.root]
			r.ReadyFiles += n.files
			r.PendingFiles += t.files - n.files
			r.CachedBytes += n.cached
		case StatusPending:
			r.PendingFiles += t.files
			r.CachedBytes += t.cached
		case StatusPrefetching:
			r.PrefetchingFiles += t.files
			r.CachedBytes += t.cached
		case StatusFailed:
			r.FailedFiles += t.files
		}
	}
	if len(out) > 0 {
		walks, err := s.rootWalks()
		if err != nil {
			return nil, err
		}
		for i := range out {
			if w, ok := walks[out[i].Root]; ok {
				out[i].WalkError, out[i].UnreadableFolders, out[i].LastWalkAt = w.Err, w.UnreadableFolders, w.At.Unix()
			}
		}
	}
	return out, nil
}

// AggregateStats returns whole-database counters.
type AggregateStats struct {
	TotalFiles       int   `json:"total_files"`
	ReadyFiles       int   `json:"ready_files"`
	PendingFiles     int   `json:"pending_files"`
	PrefetchingFiles int   `json:"prefetching_files"`
	FailedFiles      int   `json:"failed_files"`
	TotalBytes       int64 `json:"total_bytes"`
	CachedBytes      int64 `json:"cached_bytes"`
}

func (s *Store) AggregateStats() (AggregateStats, error) {
	var a AggregateStats
	totals, ready, err := s.snapshot()
	if err != nil {
		return a, err
	}
	byStatus := make(map[Status]totalRow)
	for _, t := range totals {
		sum := byStatus[t.status]
		sum.files, sum.bytes, sum.cached = sum.files+t.files, sum.bytes+t.bytes, sum.cached+t.cached
		byStatus[t.status] = sum
		a.TotalFiles += t.files
		a.TotalBytes += t.bytes
	}
	var admitted admittedCount
	for _, n := range s.admitted(ready) {
		admitted.files += n.files
		admitted.cached += n.cached
	}
	// A Ready row that this process has not admitted shows as pending, with
	// nothing cached. Failed rows count as nothing cached too.
	a.ReadyFiles = admitted.files
	a.PendingFiles = byStatus[StatusPending].files + byStatus[StatusReady].files - a.ReadyFiles
	a.PrefetchingFiles = byStatus[StatusPrefetching].files
	a.FailedFiles = byStatus[StatusFailed].files
	a.CachedBytes = admitted.cached + byStatus[StatusPending].cached + byStatus[StatusPrefetching].cached
	return a, nil
}

func scanEntries(rows *sql.Rows) ([]Entry, error) {
	var out []Entry
	for rows.Next() {
		var e Entry
		var statusInt int
		var lastPre int64
		var pinnedAt int64
		if err := rows.Scan(&e.Path, &e.Size, &statusInt, &e.BytesCached, &lastPre, &e.LastError, &pinnedAt, &e.PinRoot, &e.Generation, &e.Authority); err != nil {
			return nil, err
		}
		e.Status = Status(statusInt)
		e.LastPrefetched = time.UnixMilli(lastPre)
		e.PinnedAt = time.UnixMilli(pinnedAt)
		out = append(out, e)
	}
	return out, rows.Err()
}
