package metadata

// PER-DIRECTORY MUTATION AND PER-PATH DELETION FENCES.
//
// A folder read (reconcileDir) captures a DirFence BEFORE reading Redis.
//
//   - DirMutationGen tracks every mutation (insert, update, rename, delete — in
//     SQLite or RAM) of a direct child of a directory. Because it is scoped to
//     one parent directory, busy unrelated folders on the volume never move it
//     and never cause extra folder re-reads, while any mutation in the target
//     directory (including create+delete ABA or a delete of a RAM-evicted row)
//     moves it monotonically.
//   - DeleteGen / recentDeletes records a monotonic sequence for every path
//     removed or moved away from the mirror. Even when a folder read exhausts
//     strict retries on a continuously busy directory (strict=false), any entry
//     whose path was removed after the read began is refused and never written
//     back into the mirror.

// DirMutationGen is a monotonic version of direct child mutations in one directory.
type DirMutationGen struct {
	epoch uint64
	count uint64
}

// DirFence captures the store-wide epoch, the target directory's mutation
// generation, and the deletion sequence at a single atomic instant before an
// external Redis read.
type DirFence struct {
	Epoch     StoreEpoch
	Dir       string
	DirGen    DirMutationGen
	DeleteGen uint64
}

type dirFenceCheck struct {
	dir string
	gen DirMutationGen
}

const (
	dirMutGenCap     = 16384
	recentDeletesCap = 16384
)

// CaptureDirFence captures Epoch, DirGen for dir, and DeleteGen atomically
// under the Store's publication locks before a Redis folder read.
func (s *Store) CaptureDirFence(dir string) (DirFence, error) {
	if dir == "" || dir == "/" {
		dir = "."
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.RLock()
	f := DirFence{
		Dir:       dir,
		DirGen:    s.dirMutationGenLocked(dir),
		DeleteGen: s.deleteSeq,
	}
	generation := s.cacheGeneration
	s.mu.RUnlock()
	epoch, err := captureStoreEpoch(s.db, generation)
	if err != nil {
		return DirFence{}, err
	}
	f.Epoch = epoch
	return f, nil
}

// DirMutationGen returns the current monotonic mutation generation of dir.
func (s *Store) DirMutationGen(dir string) DirMutationGen {
	if dir == "" || dir == "/" {
		dir = "."
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dirMutationGenLocked(dir)
}

func (s *Store) dirMutationGenLocked(dir string) DirMutationGen {
	if dir == "" || dir == "/" {
		dir = "."
	}
	return DirMutationGen{epoch: s.dirMutEpoch, count: s.dirMutGen[dir]}
}

func (s *Store) noteDirMutatedLocked(dir string) {
	if dir == "" || dir == "/" {
		dir = "."
	}
	if s.dirMutGen == nil {
		s.dirMutGen = make(map[string]uint64)
	}
	if _, exists := s.dirMutGen[dir]; !exists && len(s.dirMutGen) >= dirMutGenCap {
		clear(s.dirMutGen)
		s.dirMutEpoch++
	}
	s.dirMutGen[dir]++
}

// DeleteGen returns the current monotonic path-deletion sequence.
func (s *Store) DeleteGen() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.deleteSeq
}

func (s *Store) notePathDeletedLocked(p string) {
	if p == "" {
		return
	}
	s.deleteSeq++
	if s.recentDeletes == nil {
		s.recentDeletes = make(map[string]uint64)
	}
	if _, exists := s.recentDeletes[p]; !exists && len(s.recentDeletes) >= recentDeletesCap {
		clear(s.recentDeletes)
		s.deleteFloor = s.deleteSeq - 1
	}
	s.recentDeletes[p] = s.deleteSeq
	s.noteDirMutatedLocked(parentKeyOf(p))
}

func (s *Store) deletedSinceLocked(p string, since uint64) bool {
	if since < s.deleteFloor {
		return true
	}
	return s.recentDeletes[p] > since
}

// reconcileUpsertBatchOwnedDir is ReconcileUpsertBatchOwned with an atomic
// per-directory generation fence that advances in place after each committed
// chunk under writeMu, so multi-chunk folder reads tolerate unrelated busy
// folders without re-reading while rejecting any mutation in dirFence.dir.
func (s *Store) reconcileUpsertBatchOwnedDir(batch []*Entry, expected StoreEpoch, dirFence *dirFenceCheck, still ...func() bool) (StoreEpoch, []string, error) {
	if len(batch) == 0 || len(batch) > 500 {
		return StoreEpoch{}, nil, ErrMirrorConflict
	}
	var owned []string
	next, err := s.bulkInsertBatchWithFence(batch, true, &expected, nil, true, &owned, dirFence, still...)
	if err != nil {
		return StoreEpoch{}, nil, err
	}
	s.evictWithPinnedSet()
	s.ftsInitialized.Store(true)
	return next, owned, nil
}

// allFilePaths returns all non-directory entry paths currently stored in the
// durable mirror. Used as a fallback by full SCAN when SetUploadList is unwired.
func (s *Store) allFilePaths() ([]string, error) {
	rows, err := s.db.Query(`SELECT path FROM entries WHERE is_dir = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
