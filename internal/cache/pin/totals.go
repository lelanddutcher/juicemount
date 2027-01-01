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

// snapshot reads the counters and the admission index as of one moment. Every
// writer of the table holds mu until it has revoked the admissions that its
// change ends, so each entry here belongs to one of the Ready rows counted.
func (s *Store) snapshot() ([]totalRow, []Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.Query(`SELECT pin_root, status, files, bytes, cached FROM pin_totals ORDER BY pin_root`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []totalRow
	for rows.Next() {
		var t totalRow
		if err := rows.Scan(&t.root, &t.status, &t.files, &t.bytes, &t.cached); err != nil {
			return nil, nil, err
		}
		out = append(out, t)
	}
	if s.afterCounters != nil {
		s.afterCounters()
	}
	s.readyMu.RLock()
	defer s.readyMu.RUnlock()
	ready := make([]Entry, 0, len(s.ready))
	for _, e := range s.ready {
		ready = append(ready, e)
	}
	return out, ready, rows.Err()
}

type admittedCount struct {
	files  int
	cached int64
}

// admitted counts, per pin root, the entries of a snapshot that this process
// can serve now. The validator runs without any lock held. An entry that was
// revoked or pinned again since the snapshot does not count.
func (s *Store) admitted(ready []Entry) map[string]admittedCount {
	out := make(map[string]admittedCount)
	for _, e := range ready {
		if now, ok := s.ReadyAdmission(e.Path); ok && now.Generation == e.Generation {
			n := out[e.PinRoot]
			n.files++
			n.cached += e.BytesCached
			out[e.PinRoot] = n
		}
	}
	return out
}
