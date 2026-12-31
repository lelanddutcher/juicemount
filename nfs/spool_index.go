package nfs

import (
	"slices"
	"strings"
	"sync"
)

// SpoolIndex is a path → *SpoolEntry in-memory lookup table.
//
// Used by the NFS read path (slice D) to answer "is this file currently
// in the spool?" in O(1) without an SQLite round-trip. The QA-35 perf-
// discipline gate explicitly requires the read-path hot lookup to be
// in-memory only — any SQL probe in Stat/Lstat/OpenFile would be a
// regression.
//
// Coherence with the SQLite index (metadata.SpoolStore) is maintained by
// the writer side: SpoolStore.OpenWrite inserts here AFTER inserting the
// SQL row, and SpoolStore.markDoneLocked deletes from here AFTER updating
// the SQL row. Boot-time recovery rebuilds the in-memory index from
// metadata.SpoolStore.ListAll filtered to in-flight states.
type SpoolIndex struct {
	mu     sync.RWMutex
	byPath map[string]*SpoolEntry
	// former has the saves that a rename has moved or ended while the mirror still shows
	// them under their old name (LookupShown). Only during that rename.
	former map[string]*SpoolEntry
}

// NewSpoolIndex returns an empty index.
func NewSpoolIndex() *SpoolIndex {
	return &SpoolIndex{
		byPath: make(map[string]*SpoolEntry),
	}
}

// Insert adds or replaces the entry for path. Replacement semantics are
// chosen intentionally: a second OpenWrite on the same path overrides the
// first (the caller is responsible for closing the previous entry first,
// or accepting that it becomes orphaned in the SQL index).
func (idx *SpoolIndex) Insert(path string, e *SpoolEntry) {
	idx.mu.Lock()
	idx.byPath[path] = e
	idx.mu.Unlock()
}

// Lookup returns the entry for path and ok=true if one exists. O(1).
// This is the hot read-path call; the lock is RLock to allow concurrent
// readers.
func (idx *SpoolIndex) Lookup(path string) (*SpoolEntry, bool) {
	idx.mu.RLock()
	e, ok := idx.byPath[path]
	idx.mu.RUnlock()
	return e, ok
}

// Keys returns a snapshot of all active paths currently in the index, or nil
// when the index is empty.
func (idx *SpoolIndex) Keys() []string {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(idx.byPath) == 0 {
		return nil
	}
	out := make([]string, 0, len(idx.byPath))
	for p := range idx.byPath {
		out = append(out, p)
	}
	return out
}

// Delete removes path from the index unconditionally. Called when the
// caller is certain it owns the entry at this path. Prefer
// DeleteIfMatches when there's any chance another writer has rotated in
// a new entry for the same path.
func (idx *SpoolIndex) Delete(path string) {
	idx.mu.Lock()
	delete(idx.byPath, path)
	idx.mu.Unlock()
}

// DeleteIfMatches removes path only if the current entry at that key is
// `want`. Returns true if the delete happened, false if the slot held a
// different entry (or no entry) — in which case the caller's entry was
// already replaced by a newer writer and is now an orphan from the
// index's perspective.
//
// Why this exists: CloseAndDelete used to call Delete unconditionally,
// which would stomp a freshly-inserted entry for the same path if a
// scrubber raced with a re-open. With this method, callers cleaning up a
// specific entry can never harm a live entry for the same path.
func (idx *SpoolIndex) DeleteIfMatches(path string, want *SpoolEntry) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if cur, ok := idx.byPath[path]; ok && cur == want {
		delete(idx.byPath, path)
		return true
	}
	return false
}

// Move re-keys `want` from oldPath to newPath under a single lock
// acquisition, so concurrent Lookups never observe a window where the entry
// is missing from both keys. Identity-checked like DeleteIfMatches: if
// oldPath's slot no longer holds `want` (a newer writer rotated in), nothing
// moves and false is returned. An existing entry at newPath is replaced —
// rename-over-existing follows POSIX replace semantics, and the caller
// (juiceFS.Rename) cancels any active destination entry first.
func (idx *SpoolIndex) Move(oldPath, newPath string, want *SpoolEntry) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if cur, ok := idx.byPath[oldPath]; !ok || cur != want {
		return false
	}
	delete(idx.byPath, oldPath)
	idx.byPath[newPath] = want
	return true
}

// LookupShown is Lookup for a request that only reads, by the name that the mirror shows. A
// rename moves the save first and the mirror's row last, and may ask the server in between.
// In that time the old name leads to a row that knows nothing of the save's bytes: a new
// file had the size 0 there, and a program that opened it read nothing. The save that ends
// under the new name is the same case.
func (idx *SpoolIndex) LookupShown(path string) (*SpoolEntry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	e, ok := idx.byPath[path]
	if !ok && len(idx.former) != 0 {
		e, ok = idx.former[path]
	}
	return e, ok
}

// keepFormer keeps the save at path for LookupShown, before it moves or ends.
func (idx *SpoolIndex) keepFormer(path string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if e, ok := idx.byPath[path]; ok {
		if idx.former == nil {
			idx.former = make(map[string]*SpoolEntry)
		}
		idx.former[path] = e
	}
}

// dropFormer: the rename of name, a file or a folder, is over, and the mirror follows it.
func (idx *SpoolIndex) dropFormer(name string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for path := range idx.former {
		if path == name || strings.HasPrefix(path, name+"/") {
			delete(idx.former, path)
		}
	}
}

// spoolIndexRotate describes one entry participating in an atomic multi-key index rotation.
type spoolIndexRotate struct {
	oldID     int64
	newID     int64
	oldPath   string
	newPath   string
	entry     *SpoolEntry
	drop      bool
	ownRename bool
}

// Rotate atomically updates entry identities (nfsPath/id) and re-keys the index map
// together under canonical lock order (participating entry mutexes in ascending oldID
// order -> idx.mu) so concurrent Lookups, Len, and entry path reads never observe a
// partial gap, a key/path mismatch, or two entries claiming the same path.
func (idx *SpoolIndex) Rotate(moves []spoolIndexRotate) {
	if len(moves) == 0 {
		return
	}
	ordered := make([]spoolIndexRotate, 0, len(moves))
	seen := make(map[*SpoolEntry]bool, len(moves))
	for _, mv := range moves {
		if mv.entry == nil || seen[mv.entry] {
			continue
		}
		seen[mv.entry] = true
		ordered = append(ordered, mv)
	}
	if len(ordered) == 0 {
		return
	}
	slices.SortFunc(ordered, func(a, b spoolIndexRotate) int {
		if a.oldID < b.oldID {
			return -1
		}
		if a.oldID > b.oldID {
			return 1
		}
		if a.oldPath < b.oldPath {
			return -1
		}
		if a.oldPath > b.oldPath {
			return 1
		}
		return 0
	})
	for _, mv := range ordered {
		mv.entry.mu.Lock()
	}
	defer func() {
		for i := len(ordered) - 1; i >= 0; i-- {
			ordered[i].entry.mu.Unlock()
		}
	}()

	idx.mu.Lock()
	defer idx.mu.Unlock()
	kept := make([]bool, len(ordered))
	for i, mv := range ordered {
		if cur, ok := idx.byPath[mv.oldPath]; ok && cur == mv.entry {
			delete(idx.byPath, mv.oldPath)
			kept[i] = true
		}
	}
	for i, mv := range ordered {
		if mv.newID != 0 {
			mv.entry.id = mv.newID
			mv.entry.cohortID.Store(mv.newID)
		}
		// A sign of its end (endSignLocked): its own new name (different basename,
		// or the file itself moved out of a temp folder like Cocoa's atomic save),
		// not a folder renamed above it and never a sillyrename to a hidden .nfs name.
		mv.entry.markRenamedLocked(mv.ownRename, mv.newPath)
		mv.entry.nfsPath = mv.newPath
		if !kept[i] || mv.drop {
			continue
		}
		idx.byPath[mv.newPath] = mv.entry
	}
}

// Len returns the current number of entries. O(1).
func (idx *SpoolIndex) Len() int {
	idx.mu.RLock()
	n := len(idx.byPath)
	idx.mu.RUnlock()
	return n
}

// Snapshot returns a slice of the currently-indexed entries. Used by the
// idle sweeper so it can finalize entries without holding the index lock
// across the (fsync + SQL) finalize work.
func (idx *SpoolIndex) Snapshot() []*SpoolEntry {
	idx.mu.RLock()
	out := make([]*SpoolEntry, 0, len(idx.byPath))
	for _, e := range idx.byPath {
		out = append(out, e)
	}
	idx.mu.RUnlock()
	return out
}
