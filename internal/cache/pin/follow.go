package pin

// follow.go: inode-tracked pinned roots and atomic subtree relocation when a
// teammate (or local user) renames a pinned folder or an ancestor above it.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// RootRecord is one tracked pinned root and its backend inode (0 if not yet
// resolved).
type RootRecord struct {
	RootPath  string
	RootInode uint64
}

// SubtreeMove describes one canonical path prefix relocation for pinned entries
// and tracked roots.
type SubtreeMove struct {
	OldPrefix string
	NewPrefix string
	// RootInode, when non-zero, is recorded on the relocated pinned_roots row
	// whose path matches OldPrefix.
	RootInode uint64
}

// MovedEntry reports one pinned_files row moved by MoveSubtrees.
type MovedEntry struct {
	OldPath       string
	NewPath       string
	OldRoot       string
	NewRoot       string
	WasReady      bool
	OldGeneration string
	OldAuthority  []byte
	Entry         Entry // committed row at NewPath (fresh Generation, StatusPending)
}

// pinMoveNotifier is an optional interface implemented by an
// OwnedAuthorityProvider to push real-time folder rename events to PinGuardLoop.
type pinMoveNotifier interface {
	MoveEvents() <-chan struct{}
	DrainMovedPins(context.Context) int
}

// rootReconciler is an optional interface implemented by an
// OwnedAuthorityProvider to reconcile pinned roots and files against backend
// inodes (catching renames that happened offline or missed the event feed).
type rootReconciler interface {
	ReconcileRenamedPins(context.Context) int
}

func pinPathWithin(p, dir string) bool {
	return p == dir || (len(p) > len(dir) && p[len(dir)] == '/' && p[:len(dir)] == dir)
}

func rebasePinPath(p, oldPrefix, newPrefix string) string {
	if p == oldPrefix {
		return newPrefix
	}
	if len(p) > len(oldPrefix) && p[len(oldPrefix)] == '/' && p[:len(oldPrefix)] == oldPrefix {
		return newPrefix + p[len(oldPrefix):]
	}
	return p
}

// SetRootInode durably records the backend inode of a pinned root path.
func (s *Store) SetRootInode(rootPath string, inode uint64) error {
	rootPath = strings.TrimRight(rootPath, "/")
	if rootPath == "" || inode == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	_, err := s.db.Exec(`
		INSERT INTO pinned_roots (root_path, root_inode, created_at)
		VALUES (?, ?, ?)
		ON CONFLICT(root_path) DO UPDATE SET root_inode = excluded.root_inode
		WHERE root_inode != excluded.root_inode`,
		rootPath, int64(inode), now)
	if err != nil {
		return fmt.Errorf("pin set root inode %q: %w", rootPath, err)
	}
	if s.rootInodes == nil {
		s.rootInodes = make(map[string]uint64)
	}
	s.rootInodes[rootPath] = inode
	return nil
}

// EnsureRootInode records rootPath's backend inode once; repeated calls with
// the same inode return without touching SQLite.
func (s *Store) EnsureRootInode(rootPath string, inode uint64) error {
	rootPath = strings.TrimRight(rootPath, "/")
	if rootPath == "" || inode == 0 {
		return nil
	}
	s.mu.RLock()
	cur := s.rootInodes[rootPath]
	s.mu.RUnlock()
	if cur == inode {
		return nil
	}
	return s.SetRootInode(rootPath, inode)
}

// TrackedRoots returns every pinned root with its recorded backend inode (0 if
// unknown yet), including any distinct pin_root present in pinned_files.
func (s *Store) TrackedRoots() ([]RootRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`
		SELECT root_path, root_inode FROM pinned_roots
		UNION
		SELECT DISTINCT pin_root, 0 FROM pinned_files
		WHERE pin_root != '' AND pin_root NOT IN (SELECT root_path FROM pinned_roots)
		ORDER BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RootRecord
	for rows.Next() {
		var r RootRecord
		var ino int64
		if err := rows.Scan(&r.RootPath, &ino); err != nil {
			return nil, err
		}
		if ino > 0 {
			r.RootInode = uint64(ino)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MoveSubtree atomically relocates all pinned files and tracked roots under
// oldPrefix to newPrefix. pin_inode is preserved so cached blocks and mappings
// stay protected during re-proof.
func (s *Store) MoveSubtree(oldPrefix, newPrefix string) ([]MovedEntry, error) {
	return s.MoveSubtrees([]SubtreeMove{{OldPrefix: oldPrefix, NewPrefix: newPrefix}})
}

// MoveSubtrees atomically relocates one or more path prefixes in a single
// SQLite transaction using a two-phase park/place so swaps (A <-> B) and
// destination overlaps never collide. Moved rows receive fresh generations and
// start in StatusPending while preserving pin_inode; callers may immediately
// fast-reprove WasReady rows via CompleteMovedReady + AdmitReady.
func (s *Store) MoveSubtrees(moves []SubtreeMove) ([]MovedEntry, error) {
	clean := make([]SubtreeMove, 0, len(moves))
	byOld := make(map[string]int, len(moves))
	for _, mv := range moves {
		mv.OldPrefix = strings.TrimRight(mv.OldPrefix, "/")
		mv.NewPrefix = strings.TrimRight(mv.NewPrefix, "/")
		if mv.OldPrefix == "" || mv.NewPrefix == "" || mv.OldPrefix == mv.NewPrefix {
			continue
		}
		if pinPathWithin(mv.NewPrefix, mv.OldPrefix) || pinPathWithin(mv.OldPrefix, mv.NewPrefix) {
			continue
		}
		if idx, dup := byOld[mv.OldPrefix]; dup {
			clean[idx] = mv
			continue
		}
		byOld[mv.OldPrefix] = len(clean)
		clean = append(clean, mv)
	}
	if len(clean) == 0 {
		return nil, nil
	}

	bestMatch := func(p string) (SubtreeMove, bool) {
		var best SubtreeMove
		found := false
		for _, mv := range clean {
			if pinPathWithin(p, mv.OldPrefix) && (!found || len(mv.OldPrefix) > len(best.OldPrefix)) {
				best = mv
				found = true
			}
		}
		return best, found
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Load candidate pinned_files rows.
	fileRows, err := tx.Query(`
		SELECT path, size, status, bytes_cached, last_prefetched, last_error, pinned_at, pin_root, pin_generation, authority
		FROM pinned_files
		ORDER BY path`)
	if err != nil {
		return nil, err
	}
	allFiles, err := scanEntries(fileRows)
	fileRows.Close()
	if err != nil {
		return nil, err
	}

	type filePlan struct {
		old     Entry
		newPath string
		newRoot string
		newGen  string
		tmpPath string
	}
	var filePlans []filePlan
	movingFileOld := make(map[string]struct{})
	finalFileNew := make(map[string]int) // newPath -> index in filePlans
	for _, e := range allFiles {
		pathMv, pathHit := bestMatch(e.Path)
		rootMv, rootHit := bestMatch(e.PinRoot)
		if !pathHit && !rootHit {
			continue
		}
		newPath := e.Path
		if pathHit {
			newPath = rebasePinPath(e.Path, pathMv.OldPrefix, pathMv.NewPrefix)
		}
		newRoot := e.PinRoot
		if rootHit {
			newRoot = rebasePinPath(e.PinRoot, rootMv.OldPrefix, rootMv.NewPrefix)
		}
		if newPath == e.Path && newRoot == e.PinRoot {
			continue
		}
		if _, dup := finalFileNew[newPath]; dup {
			continue
		}
		gen, gerr := newPinGeneration()
		if gerr != nil {
			return nil, gerr
		}
		idx := len(filePlans)
		filePlans = append(filePlans, filePlan{
			old:     e,
			newPath: newPath,
			newRoot: newRoot,
			newGen:  gen,
			tmpPath: "\x00jm-pin-move/" + strconv.Itoa(idx) + "/" + gen,
		})
		movingFileOld[e.Path] = struct{}{}
		finalFileNew[newPath] = idx
	}

	// Load candidate pinned_roots rows.
	type rootRow struct {
		path      string
		inode     int64
		createdAt int64
	}
	rRows, err := tx.Query(`SELECT root_path, root_inode, created_at FROM pinned_roots ORDER BY root_path`)
	if err != nil {
		return nil, err
	}
	var allRoots []rootRow
	for rRows.Next() {
		var rr rootRow
		if err := rRows.Scan(&rr.path, &rr.inode, &rr.createdAt); err != nil {
			rRows.Close()
			return nil, err
		}
		allRoots = append(allRoots, rr)
	}
	err = rRows.Err()
	rRows.Close()
	if err != nil {
		return nil, err
	}

	type rootPlan struct {
		oldPath   string
		newPath   string
		tmpPath   string
		inode     int64
		createdAt int64
	}
	var rootPlans []rootPlan
	movingRootOld := make(map[string]struct{})
	finalRootNew := make(map[string]struct{})
	for _, rr := range allRoots {
		mv, ok := bestMatch(rr.path)
		if !ok {
			continue
		}
		newPath := rebasePinPath(rr.path, mv.OldPrefix, mv.NewPrefix)
		if newPath == rr.path {
			continue
		}
		if _, dup := finalRootNew[newPath]; dup {
			continue
		}
		ino := rr.inode
		if mv.RootInode != 0 && rr.path == mv.OldPrefix {
			ino = int64(mv.RootInode)
		}
		idx := len(rootPlans)
		rootPlans = append(rootPlans, rootPlan{
			oldPath:   rr.path,
			newPath:   newPath,
			tmpPath:   "\x00jm-pin-root/" + strconv.Itoa(idx) + "/" + strconv.FormatInt(time.Now().UnixNano(), 10),
			inode:     ino,
			createdAt: rr.createdAt,
		})
		movingRootOld[rr.path] = struct{}{}
		finalRootNew[newPath] = struct{}{}
	}

	if len(filePlans) == 0 && len(rootPlans) == 0 {
		return nil, nil
	}

	// Remove any non-moving destination rows that would collide with moved paths.
	var displacedPaths []string
	for newPath := range finalFileNew {
		if _, isMoving := movingFileOld[newPath]; isMoving {
			continue
		}
		res, err := tx.Exec(`DELETE FROM pinned_files WHERE path = ?`, newPath)
		if err != nil {
			return nil, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			displacedPaths = append(displacedPaths, newPath)
		}
	}
	for newPath := range finalRootNew {
		if _, isMoving := movingRootOld[newPath]; isMoving {
			continue
		}
		if _, err := tx.Exec(`DELETE FROM pinned_roots WHERE root_path = ?`, newPath); err != nil {
			return nil, err
		}
	}

	// Phase 1: park moving pinned_files onto unique temp paths so swaps never collide.
	for _, fp := range filePlans {
		if _, err := tx.Exec(`UPDATE pinned_files SET path = ? WHERE path = ?`, fp.tmpPath, fp.old.Path); err != nil {
			return nil, err
		}
	}
	// Phase 2: place pinned_files at their final paths, preserving pin_inode.
	for _, fp := range filePlans {
		if _, err := tx.Exec(`
			UPDATE pinned_files
			SET path = ?, pin_root = ?, pin_generation = ?, status = ?,
			    bytes_cached = 0, last_error = '', authority = X''
			WHERE path = ?`,
			fp.newPath, fp.newRoot, fp.newGen, int(StatusPending), fp.tmpPath); err != nil {
			return nil, err
		}
	}

	// Same 2-phase park/place for pinned_roots.
	for _, rp := range rootPlans {
		if _, err := tx.Exec(`UPDATE pinned_roots SET root_path = ? WHERE root_path = ?`, rp.tmpPath, rp.oldPath); err != nil {
			return nil, err
		}
	}
	for _, rp := range rootPlans {
		if _, err := tx.Exec(`UPDATE pinned_roots SET root_path = ?, root_inode = ? WHERE root_path = ?`, rp.newPath, rp.inode, rp.tmpPath); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	// Update in-memory root inode cache.
	for _, rp := range rootPlans {
		delete(s.rootInodes, rp.oldPath)
		if rp.inode > 0 {
			if s.rootInodes == nil {
				s.rootInodes = make(map[string]uint64)
			}
			s.rootInodes[rp.newPath] = uint64(rp.inode)
		}
	}

	// Revoke all moved and displaced RAM admissions cleanly.
	s.readyMu.Lock()
	var revoked []Entry
	revokeLocked := func(p string) {
		if old, existed := s.ready[p]; existed {
			revoked = append(revoked, old)
			delete(s.ready, p)
		}
	}
	for _, fp := range filePlans {
		revokeLocked(fp.old.Path)
		revokeLocked(fp.newPath)
	}
	for _, p := range displacedPaths {
		revokeLocked(p)
	}
	revoker := s.readyRevoker
	s.readyMu.Unlock()
	if revoker != nil {
		for _, r := range revoked {
			revoker(r.Path, r.Generation)
		}
	}

	moved := make([]MovedEntry, 0, len(filePlans))
	for _, fp := range filePlans {
		next := fp.old
		next.Path = fp.newPath
		next.PinRoot = fp.newRoot
		next.Generation = fp.newGen
		next.Status = StatusPending
		next.BytesCached = 0
		next.LastError = ""
		next.Authority = nil
		moved = append(moved, MovedEntry{
			OldPath:       fp.old.Path,
			NewPath:       fp.newPath,
			OldRoot:       fp.old.PinRoot,
			NewRoot:       fp.newRoot,
			WasReady:      fp.old.Status == StatusReady && len(fp.old.Authority) > 0,
			OldGeneration: fp.old.Generation,
			OldAuthority:  fp.old.Authority,
			Entry:         next,
		})
	}
	return moved, nil
}

// CompleteMovedReady commits a freshly proved path authority for a relocated
// entry that is still Pending under its moved generation (not yet claimed by a
// worker). Generation and status fencing make concurrent claim or unpin safe.
func (s *Store) CompleteMovedReady(e Entry, authority []byte) (bool, error) {
	if e.Generation == "" || len(authority) == 0 || e.Size < 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.Exec(`
		UPDATE pinned_files
		SET status = ?, bytes_cached = size, last_prefetched = ?, last_error = '', authority = ?
		WHERE path = ? AND pin_generation = ? AND status = ?`,
		int(StatusReady), time.Now().UnixMilli(), authority, e.Path, e.Generation, int(StatusPending))
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// ClearRetries removes retry backoff counters for the given paths (for example
// after a failed pin's folder moved to a new path).
func (p *Prefetcher) ClearRetries(paths ...string) {
	if p == nil || len(paths) == 0 {
		return
	}
	p.pinMu.Lock()
	for _, path := range paths {
		delete(p.retries, path)
	}
	p.pinMu.Unlock()
}

func (p *Prefetcher) drainMovedPins(ctx context.Context) int {
	notifier, ok := p.provider.(pinMoveNotifier)
	if !ok || ctx.Err() != nil {
		return 0
	}
	requeued := notifier.DrainMovedPins(ctx)
	if requeued > 0 {
		p.Wake()
	}
	return requeued
}

func (p *Prefetcher) reconcileRenamedPins(ctx context.Context) int {
	rec, ok := p.provider.(rootReconciler)
	if !ok || ctx.Err() != nil {
		return 0
	}
	requeued := rec.ReconcileRenamedPins(ctx)
	if requeued > 0 {
		p.Wake()
	}
	return requeued
}
