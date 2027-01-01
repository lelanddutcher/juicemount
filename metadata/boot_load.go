package metadata

// boot_load.go: what Open reads into the RAM shadow. A library above the RAM
// bound used to be loaded whole and then trimmed, so memory at start grew with
// the library and every dropped row parked a shadow record. Only the rows that
// stay are read; the others are served from SQLite, like any evicted row.

import (
	"cmp"
	"database/sql"
	"log"
	"slices"
	"strings"
)

// residentEntries hands to add the rows that the RAM shadow holds after an
// Open: all of them when they fit. Otherwise every directory and the files with
// the newest modification time up to the bound; partial is then true. Pins are
// not known yet; recallPinned adds them.
func (s *Store) residentEntries(add func(*Entry)) (partial bool, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var total, dirs int
	if err := tx.QueryRow(`SELECT COUNT(*), COALESCE(SUM(is_dir != 0), 0) FROM entries`).Scan(&total, &dirs); err != nil {
		return false, err
	}
	each := func(query string, keep func(*Entry) bool, args ...any) error {
		rows, err := tx.Query(`SELECT `+serveColumns+` FROM entries `+query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			e, err := scanEntry(rows)
			if err != nil {
				return err
			}
			if keep == nil || keep(e) {
				add(e)
			}
		}
		return rows.Err()
	}
	// Without the SQLite fallback an unread row could not be served at all.
	if s.maxCacheSize <= 0 || total <= s.maxCacheSize || !durableServeFallbackEnabled() {
		return false, each(``, nil)
	}
	cut, ties, err := newestCut(tx, max(s.maxCacheSize-dirs, 0))
	if err != nil {
		return false, err
	}
	// One pass for the directories and the files at or after the cut. Several
	// files can share the time at the cut; ties of them still have room.
	return true, each(`WHERE is_dir != 0 OR (mtime, COALESCE(mtime_nsec, 0)) >= (?, ?)`, func(e *Entry) bool {
		if e.IsDir {
			return true
		}
		switch (fileTime{e.Mtime.Unix(), int64(e.Mtime.Nanosecond())}).compare(cut) {
		case 1:
			return true
		case 0:
			ties--
			return ties >= 0
		}
		return false
	}, cut.sec, cut.nsec)
}

// MirrorPins makes a pin registry whose paths are below mountPoint answer with
// mirror paths, which are relative to the volume. Without it no pin matches a
// row, and eviction treats pinned files like any other.
func MirrorPins(pc PinChecker, mountPoint string) PinChecker {
	return mirrorPins{pc, strings.TrimRight(mountPoint, "/") + "/"}
}

type mirrorPins struct {
	pins   PinChecker
	prefix string
}

func (m mirrorPins) PinnedPaths() (map[string]struct{}, error) {
	paths, err := m.pins.PinnedPaths()
	if err != nil {
		return nil, err
	}
	out := make(map[string]struct{}, len(paths))
	for p := range paths {
		out[strings.TrimPrefix(p, m.prefix)] = struct{}{}
	}
	return out, nil
}

// recallPinned brings the pinned files that are only in SQLite into RAM, and
// then trims the other files back to the bound. It holds evictionMu throughout:
// a pass that began without the pins would otherwise drop, after the look for
// missing files, one that the look found in RAM. Such a pass may not have
// dropped anything yet, so cacheEvicted is read under the lock too.
func (s *Store) recallPinned() {
	s.evictionMu.Lock()
	defer s.evictionMu.Unlock()
	if !s.cacheEvicted.Load() {
		return
	}
	pinned, err := s.pinnedSetPublic()
	if err != nil {
		log.Printf("metadata: cannot read the pins; pinned files stay in SQLite: %v", err)
		return
	}
	var missing []string
	s.mu.RLock()
	for p := range pinned {
		if s.pathCache[p] == nil {
			missing = append(missing, p)
		}
	}
	s.mu.RUnlock()
	// In chunks, so that a large pin set does not hold the writers up.
	for chunk := range slices.Chunk(missing, scanMutationChunk) {
		if err := s.recallRows(chunk); err != nil {
			log.Printf("metadata: recall of pinned files: %v", err)
			return
		}
	}
	s.evictCacheChunks()
}

func (s *Store) recallRows(paths []string) error {
	s.writeMu.Lock() // a delete cannot pass between the read and the insert
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	args := make([]any, len(paths))
	for i, p := range paths {
		args[i] = p
	}
	// A pinned path that the mirror does not have gives no row.
	rows, err := s.db.Query(`SELECT `+serveColumns+` FROM entries WHERE path IN (?`+
		strings.Repeat(`,?`, len(paths)-1)+`)`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var found []*Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return err
		}
		found = append(found, e)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range found {
		// A row that RAM has, by name or by number, is newer than this one.
		if s.pathCache[e.Path] == nil && s.inodeCache[e.Inode] == nil && !s.recentlyEvicted[e.Inode].Deleted {
			s.inodeCache[e.Inode] = e
			s.pathCache[e.Path] = e
			s.addToChildrenIdx(e)
			s.markCachePublicationLocked(e)
			s.subtreeUpsertLocked(nil, e)
			delete(s.recentlyEvicted, e.Inode)
		}
	}
	return nil
}

type fileTime struct{ sec, nsec int64 }

func (a fileTime) compare(b fileTime) int {
	return cmp.Or(cmp.Compare(a.sec, b.sec), cmp.Compare(a.nsec, b.nsec))
}

// newestCut finds the modification time of the oldest of the budget newest
// files, and how many files with exactly that time are among them. The times
// alone are sorted here: SQLite would sort them in its own trees, which took
// most of the start of a large library.
func newestCut(tx *sql.Tx, budget int) (cut fileTime, ties int, err error) {
	rows, err := tx.Query(`SELECT mtime, COALESCE(mtime_nsec, 0) FROM entries WHERE is_dir = 0`)
	if err != nil {
		return cut, 0, err
	}
	defer rows.Close()
	var times []fileTime
	for rows.Next() {
		var t fileTime
		if err := rows.Scan(&t.sec, &t.nsec); err != nil {
			return cut, 0, err
		}
		times = append(times, t)
	}
	if err := rows.Err(); err != nil || len(times) == 0 {
		return cut, 0, err
	}
	slices.SortFunc(times, func(a, b fileTime) int { return b.compare(a) })
	if budget <= 0 {
		return fileTime{times[0].sec + 1, 0}, 0, nil // no file fits
	}
	cut = times[min(budget, len(times))-1]
	for _, t := range times[:min(budget, len(times))] {
		if t == cut {
			ties++
		}
	}
	return cut, ties, nil
}
