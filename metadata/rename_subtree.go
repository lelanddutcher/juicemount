package metadata

import (
	"database/sql"
	"errors"
	"path"
	"strings"
)

// RenameSubtree is the legacy descendants-only interface. New serving callers
// use RenameSubtreeSync or RenameExpected so durable failures are observable.
func (s *Store) RenameSubtree(oldDir, newDir string) int {
	n, _ := s.RenameSubtreeSync(oldDir, newDir)
	return n
}

// RenameSubtreeSync moves durable descendants and their RAM snapshots in one
// ordered publication. Incarnations survive the move; path-bound tokens do not.
func (s *Store) RenameSubtreeSync(oldDir, newDir string) (int, error) {
	return s.renameMirror(oldDir, newDir, nil, nil, false)
}

// RenameExpected moves the source and its descendants. The caller must capture
// both root tokens before changing backing names and retain namespace ownership
// until this returns. This validates the two root observations; a shared remote
// writer contract remains necessary for the backing subtree itself.
func (s *Store) RenameExpected(source, destination MirrorToken) (int, error) {
	return s.renameMirror(source.Path, destination.Path, &source, &destination, true)
}

// RenameExpectedWithParent is RenameExpected that also holds the destination
// folder to the token captured before the backing rename. The relaxed check
// for an owned absent destination (validateAbsentOwned) looks at the name
// only; a teammate renaming or removing that folder meanwhile must still fail
// the publication (review M3 of #100). A zero parent (the volume root) is not
// checked.
func (s *Store) RenameExpectedWithParent(source, destination, destinationParent MirrorToken) (int, error) {
	return s.renameMirrorParent(source.Path, destination.Path, &source, &destination, &destinationParent, true)
}

// CaptureRename refuses a known incomplete mirror before the caller changes
// backing names. Publication rechecks this condition because legacy background
// writers do not yet share the foreground namespace coordinator.
func (s *Store) CaptureRename(oldDir, newDir string) (MirrorToken, MirrorToken, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.RLock()
	oldCached := s.snapshotCachedSubtreeLocked(oldDir, true)
	newCached := s.snapshotCachedSubtreeLocked(newDir, true)
	s.mu.RUnlock()
	tx, err := s.db.Begin()
	if err != nil {
		return MirrorToken{}, MirrorToken{}, err
	}
	defer tx.Rollback()
	for _, snapshot := range [][]MirrorToken{oldCached, newCached} {
		if err := validateCachedSubtreeSnapshot(tx, snapshot); err != nil {
			return MirrorToken{}, MirrorToken{}, err
		}
	}
	source, err := captureToken(tx, oldDir)
	if err != nil {
		return MirrorToken{}, MirrorToken{}, err
	}
	destination, err := captureToken(tx, newDir)
	return source, destination, err
}

// snapshotCachedSubtreeLocked copies only token values while mu is held. The
// caller holds writeMu and cachePublicationMu, so these namespace observations
// remain current throughout the following transaction without holding mu.
func (s *Store) snapshotCachedSubtreeLocked(root string, includeRoot bool) []MirrorToken {
	var tokens []MirrorToken
	for name, e := range s.pathCache {
		if (includeRoot && name == root) || strings.HasPrefix(name, root+"/") {
			tokens = append(tokens, e.Version)
		}
	}
	return tokens
}

func validateCachedSubtreeSnapshot(tx *sql.Tx, tokens []MirrorToken) error {
	for _, token := range tokens {
		if err := validateExpected(tx, token); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) renameMirror(oldDir, newDir string, source, destination *MirrorToken, includeRoot bool) (int, error) {
	return s.renameMirrorParent(oldDir, newDir, source, destination, nil, includeRoot)
}

func (s *Store) renameMirrorParent(oldDir, newDir string, source, destination, destinationParent *MirrorToken, includeRoot bool) (int, error) {
	if oldDir == newDir || strings.HasPrefix(newDir, oldDir+"/") {
		return 0, ErrMirrorConflict
	}
	committed := false
	invalidateSubtree := !includeRoot
	defer func() {
		if committed && invalidateSubtree {
			s.fireSubtreeRenamed(oldDir, newDir)
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	type rootPreimage struct {
		present bool
		version MirrorToken
	}
	var roots [2]rootPreimage
	s.mu.RLock()
	oldCached := s.snapshotCachedSubtreeLocked(oldDir, includeRoot)
	newCached := s.snapshotCachedSubtreeLocked(newDir, includeRoot)
	if source != nil {
		for i, expected := range []*MirrorToken{source, destination} {
			if expected != nil {
				if e := s.pathCache[expected.Path]; e != nil {
					roots[i] = rootPreimage{present: true, version: e.Version}
				}
			}
		}
	}
	s.mu.RUnlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	for _, snapshot := range [][]MirrorToken{oldCached, newCached} {
		if err := validateCachedSubtreeSnapshot(tx, snapshot); err != nil {
			return 0, err
		}
	}
	if source != nil {
		for i, expected := range []*MirrorToken{source, destination} {
			if expected == nil {
				return 0, ErrMirrorConflict
			}
			if roots[i].present && roots[i].version != *expected {
				return 0, ErrMirrorConflict
			}
			if i == 1 && expected.Incarnation == "" && destinationParent != nil && s.ForegroundOwned(expected.Path) {
				// An absent destination's token is the store-wide epoch, which
				// any unrelated write moves. Abroad the backing rename takes
				// about a second, and some other file's write lands in it
				// nearly every time, so the rename failed after it had moved
				// the file (laptop B1). The caller's namespace operation owns
				// this name, so no foreground writer can create it and the
				// background feeds skip it (foreground_owner.go). What must
				// hold is the name itself: still absent, same store.
				if err := validateAbsentOwned(tx, *expected); err != nil {
					return 0, err
				}
				// ...and its folder is the one observed before the backing
				// rename (a teammate may rename or remove it meanwhile).
				switch {
				case destinationParent.IsZero(): // the volume root
				case destinationParent.Incarnation == "":
					// Not mirrored when observed: it must still not be.
					if err := validateAbsentOwned(tx, *destinationParent); err != nil {
						return 0, err
					}
				default:
					// The same folder row, not the same revision: background
					// feeds rewrite a folder's row all the time (a parent
					// refresh, a SCAN, a mkdir's local-only flag), and failing
					// here after the backing rename blocks both names (review
					// H1 of the second #100 review).
					if err := validateSameIncarnation(tx, *destinationParent); err != nil {
						return 0, err
					}
				}
				continue
			}
			if err := validateExpected(tx, *expected); err != nil {
				return 0, err
			}
		}
	}
	rows, err := tx.Query(`SELECT `+serveColumns+` FROM entries WHERE
 instr(path,?)=1 OR (? AND path=?)`, oldDir+"/", includeRoot, oldDir)
	if err != nil {
		return 0, err
	}
	var moved []*Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			rows.Close()
			return 0, err
		}
		moved = append(moved, e)
		if e.Path != oldDir || e.IsDir {
			invalidateSubtree = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if includeRoot && len(moved) == 0 {
		return 0, ErrMirrorConflict
	}
	for _, e := range moved {
		if err := deleteMirrorRow(tx, e.Path, s.ftsDefer); err != nil {
			return 0, err
		}
	}
	oldNames := make([]string, len(moved))
	for i, e := range moved {
		oldNames[i] = e.Path
		identity := e.Version.Incarnation
		revision := e.Version.Revision
		e.Path = newDir + e.Path[len(oldDir):]
		e.Name = path.Base(e.Path)
		e.ParentPath = path.Dir(e.Path)
		if err := ftsExternalUpsert(tx, e, s.ftsDefer); err != nil {
			return 0, err
		}
		result, err := tx.Exec(`UPDATE entries SET incarnation=?, revision=? WHERE path=?`, identity, revision+1, e.Path)
		if err != nil {
			return 0, err
		}
		if err := exactlyOneRow(result); err != nil {
			return 0, err
		}
		if err := loadEntryVersion(tx, e); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	committed = true
	s.mu.Lock()
	for _, old := range oldNames {
		if e := s.pathCache[old]; e != nil {
			s.removeFromChildrenIdx(e)
			s.subtreeRemoveLocked(e)
			if s.inodeCache[e.Inode] == e {
				delete(s.inodeCache, e.Inode)
			}
			delete(s.pathCache, old)
		}
		delete(s.dirVisibilityMtime, old)
		s.notePathDeletedLocked(old)
	}
	for _, e := range moved {
		s.publishEntryLocked(e)
	}
	s.recomputeSubtreeAggregatesLocked()
	s.mu.Unlock()
	s.wakeFTSCompactor()
	return len(moved), nil
}

// MirrorRotateMove describes one entry or subtree participating in an atomic mirror rotation.
type MirrorRotateMove struct {
	OldPath        string
	NewPath        string
	IncludeSubtree bool
}

type mirrorMovedRow struct {
	e       *Entry
	oldPath string
	newPath string
}

type mirrorRotatePlan struct {
	moves             []MirrorRotateMove
	moved             []mirrorMovedRow
	replacedPaths     []string
	invalidateSubtree bool
}

// RotateSubtrees atomically rotates a set of entries (and optionally their subtrees) in a
// single SQLite transaction and cache publication, never creating temporary visible rows.
func (s *Store) RotateSubtrees(moves []MirrorRotateMove) (int, error) {
	if len(moves) == 0 {
		return 0, nil
	}
	if err := validateMirrorRotateMoves(moves); err != nil {
		return 0, err
	}

	var plan *mirrorRotatePlan
	defer func() {
		if plan != nil {
			s.notifyMirrorRotate(plan)
		}
	}()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	p, err := s.rotateSubtreesTx(tx, moves)
	if err != nil {
		return 0, err
	}
	if p == nil || len(p.moved) == 0 {
		return 0, nil
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	s.publishMirrorRotate(p)
	plan = p
	return len(p.moved), nil
}

func validateMirrorRotateMoves(moves []MirrorRotateMove) error {
	for i, mv := range moves {
		if mv.OldPath == "" || mv.NewPath == "" || mv.OldPath == mv.NewPath {
			return ErrMirrorConflict
		}
		if mv.IncludeSubtree && strings.HasPrefix(mv.NewPath, mv.OldPath+"/") {
			return ErrMirrorConflict
		}
		for j := i + 1; j < len(moves); j++ {
			if mv.OldPath == moves[j].OldPath || mv.NewPath == moves[j].NewPath {
				return ErrMirrorConflict
			}
			if (mv.IncludeSubtree && PathAtOrUnder(moves[j].OldPath, mv.OldPath)) ||
				(moves[j].IncludeSubtree && PathAtOrUnder(mv.OldPath, moves[j].OldPath)) {
				return ErrMirrorConflict
			}
			if (mv.IncludeSubtree && PathAtOrUnder(moves[j].NewPath, mv.NewPath)) ||
				(moves[j].IncludeSubtree && PathAtOrUnder(mv.NewPath, moves[j].NewPath)) {
				return ErrMirrorConflict
			}
		}
	}
	return nil
}

// rotateSubtreesTx validates and applies mirror rotations inside the caller's SQLite tx.
// Caller holds s.writeMu and s.cachePublicationMu.
func (s *Store) rotateSubtreesTx(tx *sql.Tx, moves []MirrorRotateMove) (*mirrorRotatePlan, error) {
	if len(moves) == 0 {
		return nil, nil
	}
	if err := validateMirrorRotateMoves(moves); err != nil {
		return nil, err
	}
	var moved []mirrorMovedRow
	oldSet := make(map[string]bool)
	newIsDir := make(map[string]bool)
	invalidateSubtree := false
	for _, mv := range moves {
		var rows *sql.Rows
		var err error
		if mv.IncludeSubtree {
			rows, err = tx.Query(`SELECT `+serveColumns+` FROM entries WHERE path=? OR instr(path,?)=1`, mv.OldPath, mv.OldPath+"/")
		} else {
			rows, err = tx.Query(`SELECT `+serveColumns+` FROM entries WHERE path=?`, mv.OldPath)
		}
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			e, err := scanEntry(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			if !mv.IncludeSubtree && e.IsDir {
				rows.Close()
				return nil, ErrMirrorConflict
			}
			np := mv.NewPath + e.Path[len(mv.OldPath):]
			if _, dup := newIsDir[np]; oldSet[e.Path] || dup {
				rows.Close()
				return nil, ErrMirrorConflict
			}
			oldSet[e.Path] = true
			newIsDir[np] = e.IsDir
			if e.Path != mv.OldPath || e.IsDir {
				invalidateSubtree = true
			}
			moved = append(moved, mirrorMovedRow{e: e, oldPath: e.Path, newPath: np})
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	if len(moved) == 0 {
		return &mirrorRotatePlan{moves: moves}, nil
	}

	// Verify destination paths and resulting ancestry BEFORE deleting any row so type
	// conflicts (e.g. a leaf targeting a directory, an entry landing under a regular file,
	// or a leaf ending above non-rotating descendants) leave SQLite and RAM untouched.
	var replacedPaths []string
	for _, m := range moved {
		for a := path.Dir(m.newPath); a != "." && a != "/" && a != ""; a = path.Dir(a) {
			if isDir, inNew := newIsDir[a]; inNew {
				if !isDir {
					return nil, ErrMirrorConflict
				}
				continue
			}
			if oldSet[a] {
				continue
			}
			var ancIsDir bool
			err := tx.QueryRow(`SELECT is_dir FROM entries WHERE path=?`, a).Scan(&ancIsDir)
			if err == nil && !ancIsDir {
				return nil, ErrMirrorConflict
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		if !m.e.IsDir {
			descRows, err := tx.Query(`SELECT path FROM entries WHERE instr(path,?)=1`, m.newPath+"/")
			if err != nil {
				return nil, err
			}
			hasStays := false
			for descRows.Next() {
				var dp string
				if err := descRows.Scan(&dp); err != nil {
					descRows.Close()
					return nil, err
				}
				if !oldSet[dp] {
					hasStays = true
					break
				}
			}
			rerr := descRows.Err()
			descRows.Close()
			if rerr != nil {
				return nil, rerr
			}
			if hasStays {
				return nil, ErrMirrorConflict
			}
		}
		if oldSet[m.newPath] {
			continue
		}
		var destIsDir bool
		err := tx.QueryRow(`SELECT is_dir FROM entries WHERE path=?`, m.newPath).Scan(&destIsDir)
		switch {
		case err == nil:
			if destIsDir || m.e.IsDir {
				return nil, ErrMirrorConflict
			}
			replacedPaths = append(replacedPaths, m.newPath)
		case errors.Is(err, sql.ErrNoRows):
		default:
			return nil, err
		}
	}

	for _, m := range moved {
		if err := deleteMirrorRow(tx, m.oldPath, s.ftsDefer); err != nil {
			return nil, err
		}
	}
	for _, p := range replacedPaths {
		if err := deleteMirrorRow(tx, p, s.ftsDefer); err != nil {
			return nil, err
		}
	}
	for _, m := range moved {
		e := m.e
		identity := e.Version.Incarnation
		revision := e.Version.Revision
		e.Path = m.newPath
		e.Name = path.Base(e.Path)
		e.ParentPath = path.Dir(e.Path)
		if err := ftsExternalUpsert(tx, e, s.ftsDefer); err != nil {
			return nil, err
		}
		result, err := tx.Exec(`UPDATE entries SET incarnation=?, revision=? WHERE path=?`, identity, revision+1, e.Path)
		if err != nil {
			return nil, err
		}
		if err := exactlyOneRow(result); err != nil {
			return nil, err
		}
		if err := loadEntryVersion(tx, e); err != nil {
			return nil, err
		}
	}
	return &mirrorRotatePlan{
		moves:             moves,
		moved:             moved,
		replacedPaths:     replacedPaths,
		invalidateSubtree: invalidateSubtree,
	}, nil
}

// publishMirrorRotate publishes an already-committed mirrorRotatePlan to the RAM cache.
// Caller holds s.writeMu and s.cachePublicationMu.
func (s *Store) publishMirrorRotate(plan *mirrorRotatePlan) {
	if plan == nil || len(plan.moved) == 0 {
		return
	}
	s.mu.Lock()
	removeCache := func(p string) {
		if e := s.pathCache[p]; e != nil {
			s.removeFromChildrenIdx(e)
			s.subtreeRemoveLocked(e)
			if s.inodeCache[e.Inode] == e {
				delete(s.inodeCache, e.Inode)
			}
			delete(s.pathCache, p)
		}
		delete(s.dirVisibilityMtime, p)
		s.notePathDeletedLocked(p)
	}
	for _, m := range plan.moved {
		removeCache(m.oldPath)
	}
	for _, p := range plan.replacedPaths {
		removeCache(p)
	}
	for _, m := range plan.moved {
		s.publishEntryLocked(m.e)
	}
	s.recomputeSubtreeAggregatesLocked()
	s.mu.Unlock()
	s.wakeFTSCompactor()
}

// notifyMirrorRotate fires subtree rename listeners after writeMu/cachePublicationMu are released.
func (s *Store) notifyMirrorRotate(plan *mirrorRotatePlan) {
	if plan == nil || !plan.invalidateSubtree {
		return
	}
	for _, mv := range plan.moves {
		s.fireSubtreeRenamed(mv.OldPath, mv.NewPath)
	}
}

func deleteMirrorRow(tx *sql.Tx, name string, deferred bool) error {
	var rowid int64
	var oldName, oldPath string
	if err := tx.QueryRow(`SELECT rowid,name,path FROM entries WHERE path=?`, name).Scan(&rowid, &oldName, &oldPath); err != nil {
		return err
	}
	if err := ftsDeleteOldRowid(tx, rowid, oldName, oldPath, deferred); err != nil {
		return err
	}
	result, err := tx.Exec(`DELETE FROM entries WHERE path=?`, name)
	if err != nil {
		return err
	}
	return exactlyOneRow(result)
}

const renameChunk = 2048

func parentKeyOf(p string) string {
	d := path.Dir(p)
	if d == "" || d == "/" {
		return "."
	}
	return d
}
