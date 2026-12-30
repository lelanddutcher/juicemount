package metadata

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Durable file identity mappings (file_identity.go).
//
// Additive (CREATE TABLE IF NOT EXISTS) so existing mirror DBs upgrade cleanly
// at open and older builds safely ignore the table on downgrade.
const fileIdentitiesSchema = `
CREATE TABLE IF NOT EXISTS file_identities (
    kind       TEXT NOT NULL,
    src_inode  INTEGER NOT NULL,
    dst_inode  INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (kind, src_inode)
);
CREATE INDEX IF NOT EXISTS idx_file_identities_updated ON file_identities(updated_ns);
`

// maxPersistedFileIdentities bounds rows in file_identities so the table never
// grows unboundedly across long-lived volumes. A variable for tests.
var maxPersistedFileIdentities = 65536

func fileIdentitiesPruneThreshold() int {
	limit := maxPersistedFileIdentities
	if limit <= 0 {
		return 0
	}
	slack := limit / 8
	if slack < 1 {
		slack = 1
	}
	return limit + slack
}

// loadFileIdentities creates the table if absent, prunes excess rows, and loads
// persisted identity mappings into s.fileInodes during Store.Open.
func (s *Store) loadFileIdentities() error {
	if _, err := s.db.Exec(fileIdentitiesSchema); err != nil {
		return err
	}
	var count int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&count); err != nil {
		return err
	}
	if limit := maxPersistedFileIdentities; limit > 0 && count > limit {
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		pruned, err := pruneFileIdentitiesTx(tx, limit)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		count = pruned
	}
	rows, err := s.db.Query(`SELECT kind, src_inode, dst_inode FROM file_identities`)
	if err != nil {
		return err
	}
	defer rows.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for rows.Next() {
		var kind string
		var srcRaw, dstRaw int64
		if err := rows.Scan(&kind, &srcRaw, &dstRaw); err != nil {
			return err
		}
		if len(kind) != 1 {
			continue
		}
		s.fileInodes.apply(kind[0], uint64(srcRaw), uint64(dstRaw))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.fileIdentitiesCount = count
	return nil
}

// persistFileIdentitiesTx writes changes into file_identities inside an open
// SQLite write transaction. Returns the number of inserted/updated rows.
func persistFileIdentitiesTx(tx *sql.Tx, changes []identityChange, nowNS int64) (int, error) {
	added := 0
	for _, c := range changes {
		switch c.kind {
		case logLocalSet, logVolumeSet, logNewestSet, logApartSet, logShownSet:
			if _, err := tx.Exec(
				`INSERT OR REPLACE INTO file_identities(kind, src_inode, dst_inode, updated_ns) VALUES(?, ?, ?, ?)`,
				string(c.kind), int64(c.a), int64(c.v), nowNS,
			); err != nil {
				return added, fmt.Errorf("persist file identity %c: %w", c.kind, err)
			}
			added++
		case logLocalDrop:
			if _, err := tx.Exec(
				`DELETE FROM file_identities WHERE (kind = 'L' AND src_inode = ?) OR (kind = 'S' AND dst_inode = ?)`,
				int64(c.a), int64(c.a),
			); err != nil {
				return added, fmt.Errorf("drop local file identity: %w", err)
			}
		case logApartDrop:
			if _, err := tx.Exec(
				`DELETE FROM file_identities WHERE kind = 'A' AND src_inode = ?`,
				int64(c.a),
			); err != nil {
				return added, fmt.Errorf("drop apart file identity: %w", err)
			}
		}
	}
	return added, nil
}

// persistAndMaybePruneFileIdentitiesTx persists changes inside an existing
// write transaction and prunes if the table crossed its threshold. Returns the
// post-tx count estimate (to be stored into s.fileIdentitiesCount after commit).
// Caller holds s.writeMu.
func (s *Store) persistAndMaybePruneFileIdentitiesTx(tx *sql.Tx, changes []identityChange) (int, error) {
	if len(changes) == 0 {
		return s.fileIdentitiesCount, nil
	}
	added, err := persistFileIdentitiesTx(tx, changes, time.Now().UnixNano())
	if err != nil {
		return s.fileIdentitiesCount, err
	}
	next := s.fileIdentitiesCount + added
	if threshold := fileIdentitiesPruneThreshold(); threshold > 0 && next > threshold {
		pruned, err := pruneFileIdentitiesTx(tx, maxPersistedFileIdentities)
		if err != nil {
			return next, err
		}
		return pruned, nil
	}
	return next, nil
}

// persistFileIdentitiesWriteLocked persists changes outside an existing
// transaction. Caller holds s.writeMu and MUST NOT hold s.mu.
func (s *Store) persistFileIdentitiesWriteLocked(changes []identityChange) {
	if s.db == nil || len(changes) == 0 {
		return
	}
	nowNS := time.Now().UnixNano()
	threshold := fileIdentitiesPruneThreshold()
	if len(changes) == 1 && (threshold == 0 || s.fileIdentitiesCount+1 <= threshold) {
		c := changes[0]
		var err error
		added := 0
		switch c.kind {
		case logLocalSet, logVolumeSet, logNewestSet, logApartSet, logShownSet:
			_, err = s.db.Exec(
				`INSERT OR REPLACE INTO file_identities(kind, src_inode, dst_inode, updated_ns) VALUES(?, ?, ?, ?)`,
				string(c.kind), int64(c.a), int64(c.v), nowNS,
			)
			added = 1
		case logLocalDrop:
			_, err = s.db.Exec(
				`DELETE FROM file_identities WHERE (kind = 'L' AND src_inode = ?) OR (kind = 'S' AND dst_inode = ?)`,
				int64(c.a), int64(c.a),
			)
		case logApartDrop:
			_, err = s.db.Exec(
				`DELETE FROM file_identities WHERE kind = 'A' AND src_inode = ?`,
				int64(c.a),
			)
		}
		if err != nil {
			jmlog.Warn("file identity persist failed", "error", err.Error())
			return
		}
		s.fileIdentitiesCount += added
		return
	}

	tx, err := s.db.Begin()
	if err != nil {
		jmlog.Warn("file identity persist begin failed", "error", err.Error())
		return
	}
	next, err := s.persistAndMaybePruneFileIdentitiesTx(tx, changes)
	if err != nil {
		_ = tx.Rollback()
		jmlog.Warn("file identity persist failed", "error", err.Error())
		return
	}
	if err := tx.Commit(); err != nil {
		jmlog.Warn("file identity persist commit failed", "error", err.Error())
		return
	}
	s.fileIdentitiesCount = next
}

// pruneFileIdentitiesTx trims file_identities to at most limit rows, dropping
// unreferenced (orphan) rows oldest-first before touching live rows, and cleans
// up dependent S/V rows to preserve graph consistency.
func pruneFileIdentitiesTx(tx *sql.Tx, limit int) (int, error) {
	var total int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&total); err != nil {
		return 0, err
	}
	if total <= limit {
		return total, nil
	}
	cleanupConsistency := func() error {
		for {
			changed := int64(0)
			res, err := tx.Exec(`
				DELETE FROM file_identities
				WHERE kind = 'S'
				  AND NOT EXISTS (
					SELECT 1 FROM file_identities l
					WHERE l.kind = 'L'
					  AND l.src_inode = file_identities.dst_inode
					  AND l.dst_inode = file_identities.src_inode
				  )`)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				changed += n
			}
			res, err = tx.Exec(`
				DELETE FROM file_identities
				WHERE kind = 'V'
				  AND NOT EXISTS (
					SELECT 1 FROM file_identities n
					WHERE n.kind = 'N'
					  AND n.src_inode = file_identities.dst_inode
				  )`)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				changed += n
			}
			// Symmetrically drop any N row whose newest volume inode (dst_inode)
			// no longer has a V mapping or whose file id (src_inode) has no V
			// pointing to it, so SameFile stays symmetric after pruning.
			res, err = tx.Exec(`
				DELETE FROM file_identities
				WHERE kind = 'N'
				  AND (NOT EXISTS (
					SELECT 1 FROM file_identities v
					WHERE v.kind = 'V'
					  AND v.src_inode = file_identities.dst_inode
				  ) OR NOT EXISTS (
					SELECT 1 FROM file_identities v
					WHERE v.kind = 'V'
					  AND v.dst_inode = file_identities.src_inode
				  ))`)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				changed += n
			}
			if changed == 0 {
				return nil
			}
		}
	}

	// Tier 1: drop orphan rows not reachable from any current entry or live
	// apart row (including multi-hop supersession chains), oldest first.
	excess := total - limit
	if _, err := tx.Exec(`
		WITH RECURSIVE
		live_apart(vol) AS (
			SELECT dst_inode FROM file_identities
			WHERE kind = 'A' AND src_inode IN (SELECT inode FROM entries)
		),
		live_anchor(ino) AS (
			SELECT inode FROM entries
			UNION
			SELECT vol FROM live_apart
		),
		live_file(id) AS (
			SELECT src_inode FROM file_identities
			WHERE kind = 'N' AND (src_inode IN (SELECT ino FROM live_anchor) OR dst_inode IN (SELECT ino FROM live_anchor))
			UNION
			SELECT dst_inode FROM file_identities
			WHERE kind = 'V' AND src_inode IN (SELECT ino FROM live_anchor)
			UNION
			SELECT v.dst_inode FROM file_identities v JOIN live_file lf ON v.kind = 'V' AND v.src_inode = lf.id
			UNION
			SELECT v.src_inode FROM file_identities v JOIN live_file lf ON v.kind = 'V' AND v.dst_inode = lf.id
			UNION
			SELECT n.dst_inode FROM file_identities n JOIN live_file lf ON n.kind = 'N' AND n.src_inode = lf.id
		)
		DELETE FROM file_identities WHERE rowid IN (
			SELECT fi.rowid FROM file_identities fi
			WHERE (fi.kind = 'A'
				AND fi.src_inode NOT IN (SELECT inode FROM entries))
			   OR (fi.kind = 'L'
				AND fi.src_inode NOT IN (SELECT inode FROM entries)
				AND fi.dst_inode NOT IN (SELECT ino FROM live_anchor)
				AND fi.dst_inode NOT IN (SELECT id FROM live_file))
			   OR (fi.kind = 'S'
				AND fi.dst_inode NOT IN (SELECT inode FROM entries)
				AND fi.src_inode NOT IN (SELECT ino FROM live_anchor)
				AND fi.src_inode NOT IN (SELECT id FROM live_file))
			   OR (fi.kind = 'N'
				AND fi.src_inode NOT IN (SELECT id FROM live_file)
				AND fi.dst_inode NOT IN (SELECT id FROM live_file))
			   OR (fi.kind = 'V'
				AND fi.src_inode NOT IN (SELECT ino FROM live_anchor)
				AND fi.src_inode NOT IN (SELECT id FROM live_file)
				AND fi.dst_inode NOT IN (SELECT id FROM live_file))
			ORDER BY fi.updated_ns ASC
			LIMIT ?
		)`, excess); err != nil {
		return total, err
	}
	if err := cleanupConsistency(); err != nil {
		return total, err
	}
	if err := tx.QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&total); err != nil {
		return total, err
	}
	if total <= limit {
		return total, nil
	}

	// Tier 2: hard cap — drop oldest rows regardless of live status.
	if _, err := tx.Exec(`
		DELETE FROM file_identities WHERE rowid IN (
			SELECT rowid FROM file_identities ORDER BY updated_ns ASC LIMIT ?
		)`, total-limit); err != nil {
		return total, err
	}
	if err := cleanupConsistency(); err != nil {
		return total, err
	}
	if err := tx.QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&total); err != nil {
		return total, err
	}
	return total, nil
}
