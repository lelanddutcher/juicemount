package metadata

// boot_load.go: what Open reads into the RAM shadow. A library above the RAM
// bound used to be loaded whole and then trimmed, so memory at start grew with
// the library and every dropped row parked a shadow record. Only the rows that
// stay are read; the others are served from SQLite, like any evicted row.

import (
	"cmp"
	"database/sql"
	"slices"
)

// residentEntries hands to add the rows that the RAM shadow holds after an
// Open: all of them when they fit. Otherwise, as evictOldest chooses them, every
// directory, every pinned file, and the files with the newest modification
// time up to the bound; partial is then true. all asks for every row.
func (s *Store) residentEntries(pinned map[string]struct{}, all bool, add func(*Entry)) (partial bool, err error) {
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
	if all || s.maxCacheSize <= 0 || total <= s.maxCacheSize || !durableServeFallbackEnabled() {
		return false, each(``, nil)
	}
	budget := s.maxCacheSize - dirs
	for p := range pinned {
		if err := each(`WHERE path = ? AND is_dir = 0`, func(*Entry) bool { budget--; return true }, p); err != nil {
			return false, err
		}
	}
	cut, ties, err := newestCut(tx, max(budget, 0))
	if err != nil {
		return false, err
	}
	// One pass for the directories and the files at or after the cut. Several
	// files can share the time at the cut; ties of them still have room.
	return true, each(`WHERE is_dir != 0 OR (mtime, COALESCE(mtime_nsec, 0)) >= (?, ?)`, func(e *Entry) bool {
		if e.IsDir {
			return true
		}
		if isPinned(pinned, e.Path) { // added above
			return false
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
