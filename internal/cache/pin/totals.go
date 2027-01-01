package pin

// totals.go: counters over pinned_files that SQLite keeps current, so that a
// status poll or a worker's capacity check does not load the whole table. With
// one row per pinned file, loading it once per file made a large pin quadratic.

import "fmt"

// The triggers fire for every writer of pinned_files. Open rebuilds the
// counters, so a database that was edited without them starts right again.
const totalsSchema = `
CREATE TABLE IF NOT EXISTS pin_totals (
    pin_root TEXT NOT NULL,
    status   INTEGER NOT NULL,
    files    INTEGER NOT NULL,
    bytes    INTEGER NOT NULL,
    cached   INTEGER NOT NULL,
    PRIMARY KEY (pin_root, status)
);
DELETE FROM pin_totals;
INSERT INTO pin_totals
    SELECT pin_root, status, COUNT(*), SUM(size), SUM(bytes_cached) FROM pinned_files GROUP BY pin_root, status;
CREATE TRIGGER IF NOT EXISTS pin_totals_insert AFTER INSERT ON pinned_files BEGIN
    INSERT INTO pin_totals VALUES (NEW.pin_root, NEW.status, 1, NEW.size, NEW.bytes_cached)
    ON CONFLICT (pin_root, status) DO UPDATE SET
        files = files + 1, bytes = bytes + excluded.bytes, cached = cached + excluded.cached;
END;
CREATE TRIGGER IF NOT EXISTS pin_totals_delete AFTER DELETE ON pinned_files BEGIN
    UPDATE pin_totals SET files = files - 1, bytes = bytes - OLD.size, cached = cached - OLD.bytes_cached
        WHERE pin_root = OLD.pin_root AND status = OLD.status;
    DELETE FROM pin_totals WHERE pin_root = OLD.pin_root AND status = OLD.status AND files = 0;
END;
CREATE TRIGGER IF NOT EXISTS pin_totals_update AFTER UPDATE OF pin_root, status, size, bytes_cached ON pinned_files BEGIN
    UPDATE pin_totals SET files = files - 1, bytes = bytes - OLD.size, cached = cached - OLD.bytes_cached
        WHERE pin_root = OLD.pin_root AND status = OLD.status;
    DELETE FROM pin_totals WHERE pin_root = OLD.pin_root AND status = OLD.status AND files = 0;
    INSERT INTO pin_totals VALUES (NEW.pin_root, NEW.status, 1, NEW.size, NEW.bytes_cached)
    ON CONFLICT (pin_root, status) DO UPDATE SET
        files = files + 1, bytes = bytes + excluded.bytes, cached = cached + excluded.cached;
END;`

// A large batch is counted once at its end: a trigger for each row made the
// insert of a large folder three times as long.
const totalsBatch = 1000

const totalsTriggersOff = `DROP TRIGGER pin_totals_insert; DROP TRIGGER pin_totals_delete; DROP TRIGGER pin_totals_update;`

func (s *Store) initTotals() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(totalsSchema); err != nil {
		return fmt.Errorf("pin totals: %w", err)
	}
	return tx.Commit()
}

// PinnedBytes is the size of the whole pinned set, whatever its state.
func (s *Store) PinnedBytes() (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var bytes int64
	err := s.db.QueryRow(`SELECT COALESCE(SUM(bytes), 0) FROM pin_totals`).Scan(&bytes)
	return bytes, err
}

type totalRow struct {
	root          string
	status        Status
	files         int
	bytes, cached int64
}

func (s *Store) totals() ([]totalRow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT pin_root, status, files, bytes, cached FROM pin_totals ORDER BY pin_root`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []totalRow
	for rows.Next() {
		var t totalRow
		if err := rows.Scan(&t.root, &t.status, &t.files, &t.bytes, &t.cached); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

type admittedCount struct {
	files  int
	cached int64
}

// admitted counts, per pin root, the Ready files that this process can serve
// now. Every mutation of a row revokes its admission, so the RAM index is a
// subset of the Ready rows. The validator runs without any lock held.
func (s *Store) admitted() map[string]admittedCount {
	s.readyMu.RLock()
	paths := make([]string, 0, len(s.ready))
	for p := range s.ready {
		paths = append(paths, p)
	}
	s.readyMu.RUnlock()
	out := make(map[string]admittedCount)
	for _, p := range paths {
		if e, ok := s.ReadyAdmission(p); ok {
			n := out[e.PinRoot]
			n.files++
			n.cached += e.BytesCached
			out[e.PinRoot] = n
		}
	}
	return out
}
