package pin

// rootsync.go: a pinned folder follows its contents (audit C-H6).
//
// Pinning a folder used to be one walk: files added later were never pinned,
// and a subfolder the walk could not read was skipped without a word, so the
// menu showed "120/120" while clips were not offline. Now:
//   - the walk reports every folder it could not read (WalkError), and the
//     pinned_roots row keeps that report for /cache-status;
//   - each pinned root is walked again on a timer and when kicked; a file the
//     walk finds that is not pinned yet is pinned under that root;
//   - a file pinned under the root that two clean walks, a minute apart, no
//     longer find is unpinned, so its disk space and its mirror row go too
//     (audit C-M6, for files inside a pinned folder).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// WalkError lists the folders a pin walk could not read. The files the walk
// did read are still returned with it.
type WalkError struct {
	Root   string
	Failed []string // up to walkErrorKeep paths, in walk order
	Count  int      // every folder that failed
	First  error
}

const walkErrorKeep = 8

func (e *WalkError) Error() string {
	if e.Count == 1 {
		return fmt.Sprintf("1 folder could not be read: %v", e.First)
	}
	return fmt.Sprintf("%d folders could not be read; first: %v", e.Count, e.First)
}

// skipPinDir names macOS volume bookkeeping folders; they hold no media and
// are often unreadable, which must not count as a walk failure.
func skipPinDir(base string) bool {
	switch base {
	case ".Spotlight-V100", ".Trashes", ".fseventsd", ".TemporaryItems", ".DocumentRevisions-V100":
		return true
	}
	return false
}

func skipPinFile(base string) bool {
	return strings.HasPrefix(base, "._") || base == ".DS_Store" || skipPinDir(base)
}

// WalkPinRoot returns every file (not folder) under rootPath. needSize says whether
// the caller needs a file's size (nil: every file); a file whose size is not
// needed costs no stat, so walking an already-pinned folder again reads only
// its folders. Such entries have Size -1.
//
// A folder that cannot be read is reported in a *WalkError returned with the
// files that were read. A file that vanishes during the walk is not an error.
// When rootPath itself cannot be read, or ctx ends, the entries are nil.
func WalkPinRoot(ctx context.Context, rootPath string, needSize func(path string) bool) ([]Entry, error) {
	var out []Entry
	var werr *WalkError
	fail := func(path string, err error) {
		if werr == nil {
			werr = &WalkError{Root: rootPath, First: err}
		}
		werr.Count++
		if len(werr.Failed) < walkErrorKeep {
			werr.Failed = append(werr.Failed, path)
		}
	}
	err := filepath.WalkDir(rootPath, func(path string, d fs.DirEntry, err error) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr // stop: the app is shutting down
		}
		if err != nil {
			if path == rootPath {
				return err
			}
			if errors.Is(err, fs.ErrNotExist) {
				return nil // removed while we walked
			}
			fail(path, err)
			return nil
		}
		base := d.Name()
		if d.IsDir() {
			if path != rootPath && skipPinDir(base) {
				return filepath.SkipDir
			}
			return nil
		}
		if skipPinFile(base) {
			return nil
		}
		size := int64(-1)
		if needSize == nil || needSize(path) {
			info, err := d.Info()
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					fail(path, err)
				}
				return nil
			}
			size = info.Size()
		}
		out = append(out, Entry{Path: path, Size: size, PinRoot: rootPath})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %q: %w", rootPath, err)
	}
	if werr != nil {
		return out, werr
	}
	return out, nil
}

// RootWalk is what one walk of a pinned root found, as /cache-status shows it.
type RootWalk struct {
	Err               string // "" when every folder was read
	UnreadableFolders int
	At                time.Time
}

// WalkResult turns a walk's error into the state kept for the root.
func WalkResult(err error, at time.Time) RootWalk {
	w := RootWalk{At: at}
	var werr *WalkError
	switch {
	case errors.As(err, &werr):
		w.Err, w.UnreadableFolders = werr.Error(), werr.Count
	case errors.Is(err, fs.ErrNotExist):
		w.Err = "not found: moved or deleted on the server"
	case err != nil:
		w.Err = err.Error()
	}
	return w
}

// migrateRootWalk adds the walk report columns to pinned_roots. 0.5.2 has no
// pinned_roots table, and later builds name their columns, so both ignore them.
func migrateRootWalk(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(pinned_roots)`)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for rows.Next() {
		var id, notNull, pk int
		var name, kind string
		var dflt any
		if err := rows.Scan(&id, &name, &kind, &notNull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		have[name] = true
	}
	rows.Close()
	for _, col := range []string{
		"walk_error TEXT NOT NULL DEFAULT ''",
		"walk_unreadable INTEGER NOT NULL DEFAULT 0",
		"walked_at INTEGER NOT NULL DEFAULT 0",
	} {
		if have[strings.Fields(col)[0]] {
			continue
		}
		if _, err := db.Exec(`ALTER TABLE pinned_roots ADD COLUMN ` + col); err != nil {
			return fmt.Errorf("pin roots walk columns: %w", err)
		}
	}
	return nil
}

// RecordRootWalk keeps a walk's report on an existing root row. It never
// creates a root.
func (s *Store) RecordRootWalk(root string, w RootWalk) error {
	root = normalizePinRoot(root)
	s.mu.Lock()
	defer s.mu.Unlock()
	return recordRootWalk(s.db, root, w)
}

type sqlExec interface {
	Exec(string, ...any) (sql.Result, error)
}

func recordRootWalk(db sqlExec, root string, w RootWalk) error {
	if w.At.IsZero() {
		w.At = time.Now()
	}
	_, err := db.Exec(`UPDATE pinned_roots SET walk_error = ?, walk_unreadable = ?, walked_at = ? WHERE root_path = ?`,
		w.Err, w.UnreadableFolders, w.At.UnixMilli(), root)
	return err
}

// rootWalks reads the walk reports of every root; one row per root.
func (s *Store) rootWalks() (map[string]RootWalk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT root_path, walk_error, walk_unreadable, walked_at FROM pinned_roots WHERE walked_at > 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]RootWalk{}
	for rows.Next() {
		var root string
		var w RootWalk
		var at int64
		if err := rows.Scan(&root, &w.Err, &w.UnreadableFolders, &at); err != nil {
			return nil, err
		}
		w.At = time.UnixMilli(at)
		out[root] = w
	}
	return out, rows.Err()
}

// rootPaths returns the paths pinned under root (an indexed read).
func (s *Store) rootPaths(root string) (map[string]struct{}, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT path FROM pinned_files WHERE pin_root = ?`, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]struct{}{}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		out[p] = struct{}{}
	}
	return out, rows.Err()
}

func (s *Store) hasPath(path string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var one int
	return s.db.QueryRow(`SELECT 1 FROM pinned_files WHERE path = ?`, path).Scan(&one) == nil
}

// ApplyRootSync pins add and unpins remove under root, and keeps the walk's
// report, in one transaction. Nothing happens when root is no longer pinned
// (unpinned or moved since the walk). A path already pinned keeps its row. A
// removal that would leave the root with no file is skipped: the root would
// stop being tracked.
func (s *Store) ApplyRootSync(root string, add []Entry, remove []string, w RootWalk) (added, removed int, err error) {
	root = normalizePinRoot(root)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	var have int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM pinned_files WHERE pin_root = ?`, root).Scan(&have); err != nil {
		return 0, 0, err
	}
	if have == 0 {
		return 0, 0, nil
	}
	recount := len(add)+len(remove) >= totalsBatch
	if recount {
		if _, err := tx.Exec(totalsTriggersOff); err != nil {
			return 0, 0, fmt.Errorf("pin totals: %w", err)
		}
	}
	now := time.Now().UnixMilli()
	var addedPaths []string
	for _, e := range add {
		gen, err := newPinGeneration()
		if err != nil {
			return 0, 0, err
		}
		res, err := tx.Exec(`INSERT INTO pinned_files (path, size, status, pinned_at, pin_root, pin_generation)
			VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(path) DO NOTHING`,
			e.Path, e.Size, int(StatusPending), now, root, gen)
		if err != nil {
			return 0, 0, fmt.Errorf("pin %q: %w", e.Path, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			addedPaths = append(addedPaths, e.Path)
		}
	}
	var removedPaths []string
	if have+len(addedPaths) > len(remove) {
		for _, p := range remove {
			res, err := tx.Exec(`DELETE FROM pinned_files WHERE path = ? AND pin_root = ?`, p, root)
			if err != nil {
				return 0, 0, err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				removedPaths = append(removedPaths, p)
			}
		}
	}
	if recount {
		if _, err := tx.Exec(totalsSchema); err != nil {
			return 0, 0, fmt.Errorf("pin totals: %w", err)
		}
	}
	if err := recordRootWalk(tx, root, w); err != nil {
		return 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	for _, p := range removedPaths {
		s.RevokeReady(p)
	}
	return len(addedPaths), len(removedPaths), nil
}

// RootWalker walks one pinned root, given as its pin store path, and returns
// entries keyed by pin store paths. needSize is passed to WalkPinRoot (after
// translating its path to a pin store path); ctx ends the walk.
type RootWalker func(ctx context.Context, root string, needSize func(path string) bool) ([]Entry, error)

// RootSyncReport sums one pass over every pinned root.
type RootSyncReport struct {
	Roots, Walked, Failed, Added, Removed int
}

// rootPruneAfter is the least time between the two clean walks that must both
// miss a pinned file before it is unpinned.
var rootPruneAfter = time.Minute

// SyncPinRoots walks each pinned root once and applies what it found. It does
// nothing offline or when the FUSE mount is not the real one.
func (p *Prefetcher) SyncPinRoots(ctx context.Context, walk RootWalker) RootSyncReport {
	var rep RootSyncReport
	if walk == nil || IsOffline() {
		return rep
	}
	if ok, _ := FUSEIdentityState(); !ok {
		return rep
	}
	roots, err := p.store.TrackedRoots()
	if err != nil {
		return rep
	}
	scanning := map[string]bool{}
	for _, s := range ScanningRoots() {
		scanning[normalizePinRoot(s.Root)] = true
	}
	live := map[string]bool{}
	for _, r := range roots {
		live[r.RootPath] = true
	}
	for _, r := range roots {
		if ctx.Err() != nil || IsOffline() {
			break
		}
		rep.Roots++
		if scanning[r.RootPath] {
			continue
		}
		added, removed, err := p.syncPinRoot(ctx, r.RootPath, walk)
		rep.Walked++
		rep.Added += added
		rep.Removed += removed
		if err != nil {
			rep.Failed++
		}
	}
	p.rootSyncMu.Lock()
	for root := range p.rootMissing {
		if !live[root] {
			delete(p.rootMissing, root)
		}
	}
	p.rootSyncMu.Unlock()
	if rep.Added > 0 {
		p.Wake()
	}
	return rep
}

// errRootSyncStale: the walk ended while the app stopped, went offline or lost
// its FUSE mount, so what it saw (or missed) proves nothing.
var errRootSyncStale = errors.New("pin root walk no longer current")

func (p *Prefetcher) syncPinRoot(ctx context.Context, root string, walk RootWalker) (added, removed int, err error) {
	known, err := p.store.rootPaths(root)
	if err != nil {
		return 0, 0, err
	}
	found, walkErr := walk(ctx, root, func(path string) bool {
		if _, ok := known[path]; ok {
			return false
		}
		return !p.store.hasPath(path)
	})
	// A mount that dropped mid-walk answers "no such file" for the folders
	// after the drop, which looks like a clean walk that missed them.
	if ctx.Err() != nil || IsOffline() {
		return 0, 0, errRootSyncStale
	}
	if ok, _ := FUSEIdentityFresh(); !ok {
		return 0, 0, errRootSyncStale
	}
	now := time.Now()
	state := WalkResult(walkErr, now)
	var werr *WalkError
	if walkErr != nil && !errors.As(walkErr, &werr) {
		// The root itself could not be read: keep every pin, say so.
		_ = p.store.RecordRootWalk(root, state)
		return 0, 0, walkErr
	}
	var add []Entry
	seen := make(map[string]struct{}, len(found))
	for _, e := range found {
		seen[e.Path] = struct{}{}
		if _, ok := known[e.Path]; !ok && e.Size >= 0 {
			add = append(add, e)
		}
	}
	// Only a walk that read every folder may unpin. An empty walk (a bare
	// mount point as likely as an emptied folder) unpins nothing either:
	// ApplyRootSync never takes a root's last file.
	var remove []string
	p.rootSyncMu.Lock()
	if walkErr == nil {
		missing := p.rootMissing[root]
		next := map[string]time.Time{}
		for path := range known {
			if _, ok := seen[path]; ok {
				continue
			}
			first, ok := missing[path]
			if !ok {
				first = now
			}
			if now.Sub(first) >= rootPruneAfter {
				remove = append(remove, path)
			} else {
				next[path] = first
			}
		}
		if p.rootMissing == nil {
			p.rootMissing = map[string]map[string]time.Time{}
		}
		p.rootMissing[root] = next
	}
	p.rootSyncMu.Unlock()
	sort.Strings(remove)
	added, removed, err = p.store.ApplyRootSync(root, add, remove, state)
	if err == nil && walkErr != nil {
		err = walkErr
	}
	return added, removed, err
}

// KickRootSync asks RootSyncLoop for a pass now. Never blocks.
func (p *Prefetcher) KickRootSync() {
	select {
	case p.rootSyncKick <- struct{}{}:
	default:
	}
}

// RootSyncLoop walks every pinned root 30 s after start (boot work first),
// then interval after the end of each pass, and when kicked. Call via
// Prefetcher.Go.
func (p *Prefetcher) RootSyncLoop(ctx context.Context, interval time.Duration, walk RootWalker) {
	if interval <= 0 || walk == nil {
		return
	}
	timer := time.NewTimer(min(interval, 30*time.Second))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		case <-timer.C:
		case <-p.rootSyncKick:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		p.SyncPinRoots(ctx, walk)
		timer.Reset(interval)
	}
}

// RootSyncInterval is the time between two passes: JM_PIN_ROOT_SYNC (a Go
// duration; "0" turns the walks off), 5 minutes by default.
func RootSyncInterval() time.Duration {
	if v := os.Getenv("JM_PIN_ROOT_SYNC"); v != "" {
		if v == "0" {
			return 0
		}
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 5 * time.Minute
}
