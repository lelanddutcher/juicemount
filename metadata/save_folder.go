package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// THE FOLDER OF A SAVE THAT WAITS.
//
// A save waits here under a path. A teammate can rename its folder before the
// upload, and the path then leads nowhere, or to another folder with the old name.
// The volume's number of a folder stays the same when the folder is renamed. So each
// save and each folder that waits also remembers the number of the folder it is in, and
// the upload goes where that folder is now (nfs/folder_follow.go).
//
// The number is written with the path of the folder it is of. An older version of the
// app does not know these columns, and changes only the path of a save when a program
// renames it. The two paths then differ, and the number counts for nothing.

// FolderNumber is the volume's number of the folder dir in this mirror, 0 when it is
// not known: the folder is not on the volume yet. A stand-in has the number of the folder
// that it stands for (saved_names.go). It is 0 for the volume itself, which cannot move.
func (s *Store) FolderNumber(dir string) uint64 {
	return s.folderNumber(dir, true)
}

// FolderNumberQuiet is FolderNumber without refreshing a stand-in's recent-use time.
func (s *Store) FolderNumberQuiet(dir string) uint64 {
	return s.folderNumber(dir, false)
}

func (s *Store) folderNumber(dir string, touch bool) uint64 {
	if s == nil || dir == "" || dir == "." || dir == "/" {
		return 0
	}
	e := s.LookupByPath(dir)
	if e == nil || !e.IsDir {
		return 0
	}
	if syntheticInode(e.Inode) {
		return s.folderOfStandIn(e.Inode, touch)
	}
	return e.Inode
}

// FolderBehindStandIn is the number of the renamed folder that the stand-in dir stands for,
// or 0 when dir is no stand-in. It does not refresh the stand-in's expiry timer.
func (s *Store) FolderBehindStandIn(dir string) uint64 {
	return s.folderBehindStandIn(dir, false)
}

// TouchStandIn records recent activity on the stand-in dir so it stays alive while a
// program continues working through the old name.
func (s *Store) TouchStandIn(dir string) {
	s.folderBehindStandIn(dir, true)
}

func (s *Store) folderBehindStandIn(dir string, touch bool) uint64 {
	none := true
	s.standsFor.Range(func(_, _ any) bool { none = false; return false })
	if none { // nearly always
		return 0
	}
	e := s.LookupByPath(strings.TrimPrefix(dir, "/"))
	if e == nil || !e.IsDir {
		return 0
	}
	return s.folderOfStandIn(e.Inode, touch)
}

// FolderNumberOf is the number of the folder that name is in, or 0.
func (s *SpoolStore) FolderNumberOf(name string) uint64 {
	return s.owner.Load().FolderNumber(path.Dir(name))
}

// FolderAncestors returns the known server folder inodes for each path segment from
// root down to dir (0 for segments whose inode is unknown or synthetic).
func (s *Store) FolderAncestors(dir string) []uint64 {
	if s == nil || dir == "" || dir == "." || dir == "/" {
		return nil
	}
	parts := strings.Split(strings.Trim(dir, "/"), "/")
	out := make([]uint64, len(parts))
	cur := ""
	for i, seg := range parts {
		if i == 0 {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		out[i] = s.folderNumber(cur, false)
	}
	return out
}

// FolderAncestorsOf returns the known server folder inodes from root down to path.Dir(name).
func (s *SpoolStore) FolderAncestorsOf(name string) []uint64 {
	return s.owner.Load().FolderAncestors(path.Dir(name))
}

// EncodeFolderAncestors serializes an ancestor inode chain as "/"-separated decimal integers.
func EncodeFolderAncestors(ancestors []uint64) string {
	if len(ancestors) == 0 {
		return ""
	}
	var b strings.Builder
	for i, ino := range ancestors {
		if i > 0 {
			b.WriteByte('/')
		}
		b.WriteString(strconv.FormatUint(ino, 10))
	}
	return b.String()
}

// DecodeFolderAncestors parses a serialized ancestor inode chain.
func DecodeFolderAncestors(raw string) []uint64 {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, "/")
	out := make([]uint64, len(parts))
	for i, part := range parts {
		v, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return nil
		}
		out[i] = v
	}
	return out
}

func pathDepth(dir string) int {
	dir = strings.Trim(dir, "/")
	if dir == "" || dir == "." {
		return 0
	}
	return strings.Count(dir, "/") + 1
}

// replaceAncestorPrefix updates a row's ancestor chain when oldPath is moved to newPath.
// newParentAncestors is the ancestor chain of path.Dir(newPath).
func replaceAncestorPrefix(oldPath, newPath string, oldAncestors, newParentAncestors []uint64) []uint64 {
	if len(oldAncestors) == 0 {
		return nil
	}
	oldParentDepth := pathDepth(path.Dir(oldPath))
	if oldParentDepth > len(oldAncestors) {
		return nil
	}
	tail := oldAncestors[oldParentDepth:]
	out := make([]uint64, 0, len(newParentAncestors)+len(tail))
	out = append(out, newParentAncestors...)
	out = append(out, tail...)
	return out
}

// SaveFolder returns the number of the folder that the save id is in, 0 when it is not
// known.
func (s *SpoolStore) SaveFolder(id int64) (uint64, error) {
	ino, _, err := folderRefOfRow(s.db, id)
	return ino, err
}

// SaveFolderRef returns the immediate folder inode and the full saved ancestor inode chain
// (from top-level folder down to path.Dir(nfs_path)) for save id.
func (s *SpoolStore) SaveFolderRef(id int64) (uint64, []uint64, error) {
	return folderRefOfRow(s.db, id)
}

func folderRefOfRow(q interface {
	QueryRow(string, ...any) *sql.Row
}, id int64) (uint64, []uint64, error) {
	var ino int64
	var dir, name, rawAnc string
	err := q.QueryRow(`SELECT folder_ino, folder_path, folder_ancestors, nfs_path FROM spool_entries WHERE id=?`, id).Scan(&ino, &dir, &rawAnc, &name)
	if errors.Is(err, sql.ErrNoRows) || err == nil && dir != path.Dir(name) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, fmt.Errorf("folder of save %d: %w", id, err)
	}
	anc := DecodeFolderAncestors(rawAnc)
	if expected := pathDepth(dir); len(anc) != expected {
		anc = nil
	}
	return uint64(ino), anc, nil //nolint:gosec // two's complement in the table
}

// setFolderTx records the number of the folder that the save id is in, along with its ancestor chain.
func setFolderTx(tx *sql.Tx, id int64, name string, folder uint64, ancestors []uint64) error {
	dir := path.Dir(name)
	if expected := pathDepth(dir); len(ancestors) != expected {
		ancestors = nil
	}
	if _, err := tx.Exec(`UPDATE spool_entries SET folder_ino=?, folder_path=?, folder_ancestors=? WHERE id=?`,
		int64(folder), dir, EncodeFolderAncestors(ancestors), id); err != nil { //nolint:gosec // two's complement in the table
		return fmt.Errorf("folder of save %d: %w", id, err)
	}
	return nil
}

// FolderMade tells the saves, folders, and links directly in dir that dir is on the volume
// now, with the number inode. They can have been made before the folder had one.
func (s *SpoolStore) FolderMade(dir string, inode uint64) error {
	anc := s.owner.Load().FolderAncestors(dir)
	if expected := pathDepth(dir); expected > 0 {
		if len(anc) != expected {
			anc = make([]uint64, expected)
		}
		anc[expected-1] = inode
	} else {
		anc = nil
	}
	encAnc := EncodeFolderAncestors(anc)
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for _, q := range []string{
		`UPDATE spool_entries SET folder_ino=?, folder_path=?, folder_ancestors=? WHERE nfs_path>? AND nfs_path<? AND instr(substr(nfs_path,length(?)+2),'/')=0
 AND drain_state IN ('writing','ready','draining','failed')`,
		`UPDATE pending_dirs SET folder_ino=?, folder_path=?, folder_ancestors=? WHERE dir_path>? AND dir_path<? AND instr(substr(dir_path,length(?)+2),'/')=0`,
		`UPDATE pending_symlinks SET folder_ino=?, folder_path=?, folder_ancestors=? WHERE link_path>? AND link_path<? AND instr(substr(link_path,length(?)+2),'/')=0`,
	} {
		if _, err := s.db.Exec(q, int64(inode), dir, encAnc, dir+"/", dir+"0", dir); err != nil { //nolint:gosec // two's complement in the table
			return fmt.Errorf("the saves in a new folder: %w", err)
		}
	}
	return nil
}

// HasUnresolvedInDir reports whether any active (writing, ready, or draining), non-retired
// spool row lives directly inside dir ("" for the volume root). Terminal failed rows are
// excluded because they cannot trigger a future folder-follow stage sweep on their own.
func (s *SpoolStore) HasUnresolvedInDir(dir string) (bool, error) {
	var exists bool
	var err error
	if dir == "" || dir == "." {
		err = s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries WHERE instr(nfs_path,'/')=0
 AND drain_state IN ('writing','ready','draining') AND retired_by=0)`).Scan(&exists)
	} else {
		err = s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries WHERE nfs_path>? AND nfs_path<?
 AND instr(substr(nfs_path,length(?)+2),'/')=0 AND drain_state IN ('writing','ready','draining') AND retired_by=0)`,
			dir+"/", dir+"0", dir).Scan(&exists)
	}
	if err != nil {
		return false, fmt.Errorf("unresolved rows in %q: %w", dir, err)
	}
	return exists, nil
}

// FollowedSaveMove describes one save participating in an atomic cyclic folder follow
// (for example when two folders were swapped while both held queued files of the same name).
type FollowedSaveMove struct {
	ID        int64
	From      string
	To        string
	Folder    uint64
	Ancestors []uint64
	Epoch     uint64
}

func uniqueTempSpoolPathTx(tx *sql.Tx, now int64, i int, id int64, used map[string]bool) (string, error) {
	for nonce := 0; ; nonce++ {
		cand := fmt.Sprintf(".jm-rotate-%d-%d-%d-%d", now, i, id, nonce)
		if used[cand] {
			continue
		}
		var taken bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries WHERE nfs_path=?)`, cand).Scan(&taken); err != nil {
			return "", err
		}
		if !taken {
			used[cand] = true
			return cand, nil
		}
	}
}

func uniqueTempTablePathTx(tx *sql.Tx, table, col string, now int64, i int, id int64, used map[string]bool) (string, error) {
	q := `SELECT EXISTS(SELECT 1 FROM ` + table + ` WHERE ` + col + `=?)`
	for nonce := 0; ; nonce++ {
		cand := fmt.Sprintf(".jm-rotate-%d-%d-%d-%d", now, i, id, nonce)
		if used[cand] {
			continue
		}
		var taken bool
		if err := tx.QueryRow(q, cand).Scan(&taken); err != nil {
			return "", err
		}
		if !taken {
			used[cand] = true
			return cand, nil
		}
	}
}

// RotateFollowedSaves atomically rotates a cycle of active saves to their followed paths in
// a single transaction while preserving each save's original folder number and base metadata.
func (s *SpoolStore) RotateFollowedSaves(moves []FollowedSaveMove) ([]SpoolPathMigration, error) {
	if len(moves) < 2 {
		return nil, ErrMirrorConflict
	}
	fromSet := make(map[string]int64, len(moves))
	toSet := make(map[string]bool, len(moves))
	cycleIDs := make(map[int64]bool, len(moves))
	paths := make([]string, 0, len(moves))
	for _, mv := range moves {
		if mv.ID <= 0 || mv.From == "" || mv.To == "" || mv.From == mv.To {
			return nil, ErrMirrorConflict
		}
		if _, dup := fromSet[mv.From]; dup || toSet[mv.To] || cycleIDs[mv.ID] {
			return nil, ErrMirrorConflict
		}
		fromSet[mv.From] = mv.ID
		toSet[mv.To] = true
		cycleIDs[mv.ID] = true
		paths = append(paths, mv.From)
	}
	for p := range toSet {
		if _, ok := fromSet[p]; !ok {
			return nil, ErrMirrorConflict
		}
	}

	now := time.Now().Unix()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkReplacementLocked(0, paths...); err != nil {
		return nil, err
	}
	for _, p := range paths {
		if err := s.refuseLatestFailedUnder(p, true); err != nil {
			return nil, err
		}
		if err := rejectCompletionPath(s.db, p, true); err != nil {
			return nil, err
		}
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, fmt.Errorf("spool rotate-followed begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	type rowSnap struct {
		mv                                    FollowedSaveMove
		row                                   *SpoolRow
		bound                                 bool
		bIno, bMt, bCt, bLen                  int64
		claimCt, claimSize, claimDone         int64
		hold                                  string
		claimSHA, claimEarlier, blocks        []byte
	}
	snaps := make([]rowSnap, 0, len(moves))
	for _, mv := range moves {
		r, err := scanSpoolRow(tx.QueryRow(
			`SELECT id, nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at, pause_since_ns, retry_after_ns, qualification_hold, retired_by
			 FROM spool_entries
			 WHERE id=? AND nfs_path=? AND drain_state IN ('writing','ready','draining') AND retired_by=0`,
			mv.ID, mv.From,
		).Scan)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("save %d is not waiting at %q: %w", mv.ID, mv.From, sql.ErrNoRows)
		}
		if err != nil {
			return nil, err
		}
		var birthMarked int
		if err := tx.QueryRow(`SELECT count(*) FROM spool_bindings WHERE spool_id=?
		 AND (birth_id<>'' OR birth_path<>'' OR birth_file<>'' OR birth_identity<>'')`, r.ID).Scan(&birthMarked); err != nil {
			return nil, err
		}
		if birthMarked != 0 {
			return nil, ErrMirrorConflict
		}
		var phase string
		bindingErr := tx.QueryRow(`SELECT phase FROM spool_bindings WHERE spool_id=?`, r.ID).Scan(&phase)
		if bindingErr != nil && !errors.Is(bindingErr, sql.ErrNoRows) {
			return nil, bindingErr
		}
		if bindingErr == nil && phase != "bound" {
			return nil, ErrMirrorConflict
		}
		// Any other active row at mv.To must be the cycle member already verified in fromSet.
		var extraActive bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM spool_entries WHERE nfs_path=?
		 AND retired_by=0 AND drain_state IN ('writing','ready','draining') AND id<>?)`,
			mv.To, fromSet[mv.To]).Scan(&extraActive); err != nil {
			return nil, err
		}
		if extraActive {
			return nil, ErrMirrorConflict
		}
		snap := rowSnap{mv: mv, row: r, bound: bindingErr == nil}
		if err := tx.QueryRow(`SELECT base_ino, base_mtime_ns, base_ctime_ns, base_len, clone_hold,
		 claim_ctime_ns, claim_sha256, claim_size, claim_done, claim_earlier, base_blocks FROM spool_entries WHERE id=?`, r.ID).
			Scan(&snap.bIno, &snap.bMt, &snap.bCt, &snap.bLen, &snap.hold,
				&snap.claimCt, &snap.claimSHA, &snap.claimSize, &snap.claimDone, &snap.claimEarlier, &snap.blocks); err != nil {
			return nil, fmt.Errorf("spool rotate-followed base %d: %w", r.ID, err)
		}
		snaps = append(snaps, snap)
	}

	// Retire non-cycle retained histories at each cycle path before moving.
	for _, snap := range snaps {
		if _, err := tx.Exec(`UPDATE spool_entries SET retired_by=? WHERE retired_by=0
		 AND nfs_path=? AND id<>? AND id<>?`,
			snap.row.ID, snap.mv.To, snap.row.ID, fromSet[snap.mv.To]); err != nil {
			return nil, err
		}
	}

	// Phase 1: move every cycle row off its original nfs_path onto a verified-unused
	// temporary path before any DELETE or INSERT so spool_entries retirement triggers
	// (which match rows by nfs_path) cannot retire either another cycle member or any
	// unrelated queued save.
	usedTmp := make(map[string]bool, len(snaps))
	for i, snap := range snaps {
		tmpPath, err := uniqueTempSpoolPathTx(tx, now, i, snap.row.ID, usedTmp)
		if err != nil {
			return nil, fmt.Errorf("spool rotate-followed temp %d: %w", snap.row.ID, err)
		}
		res, err := tx.Exec(`UPDATE spool_entries SET nfs_path=? WHERE id=?`, tmpPath, snap.row.ID)
		if err != nil {
			return nil, fmt.Errorf("spool rotate-followed park %d: %w", snap.row.ID, err)
		}
		if err := exactlyOneRow(res); err != nil {
			return nil, err
		}
		if snap.row.DrainState == DrainDraining {
			deleted, err := tx.Exec(`DELETE FROM spool_entries WHERE id=?`, snap.row.ID)
			if err != nil {
				return nil, fmt.Errorf("spool rotate-followed cancel draining %d: %w", snap.row.ID, err)
			}
			if err := exactlyOneRow(deleted); err != nil {
				return nil, err
			}
		}
	}

	// Phase 2: place every cycle row at its final destination path.
	out := make([]SpoolPathMigration, 0, len(snaps))
	for _, snap := range snaps {
		r, mv := snap.row, snap.mv
		m := SpoolPathMigration{OldID: r.ID, NewID: r.ID, OldPath: mv.From, NewPath: mv.To}
		encAnc := ""
		if len(mv.Ancestors) == pathDepth(path.Dir(mv.To)) {
			encAnc = EncodeFolderAncestors(mv.Ancestors)
		}
		switch r.DrainState {
		case DrainDraining:
			var pauseNS int64
			if !r.PauseSince.IsZero() {
				pauseNS = r.PauseSince.UnixNano()
			}
			res, err := tx.Exec(
				`INSERT INTO spool_entries (nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at,
				 base_ino, base_mtime_ns, base_ctime_ns, base_len, accepted_epoch, clone_hold, pause_since_ns, retry_after_ns, qualification_hold, retired_by,
				 claim_ctime_ns, claim_sha256, claim_size, claim_done, claim_earlier, base_blocks, followed_from, folder_ino, folder_path, folder_ancestors, waiting_folder)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
				mv.To, r.SpoolFile, r.Size, r.SHA256, DrainReady, r.DrainAttempts, r.LastError, r.SuspectZeroTail, r.PunchedEnd, r.CreatedAt.Unix(), now,
				snap.bIno, snap.bMt, snap.bCt, snap.bLen, int64(mv.Epoch), snap.hold, pauseNS, r.QualificationHold, r.RetiredBy, //nolint:gosec // epoch non-negative
				snap.claimCt, snap.claimSHA, snap.claimSize, snap.claimDone, snap.claimEarlier, snap.blocks, mv.From, int64(mv.Folder), path.Dir(mv.To), encAnc, //nolint:gosec // two's complement in the table
			)
			if err != nil {
				return nil, fmt.Errorf("spool rotate-followed requeue %d: %w", r.ID, err)
			}
			if err := exactlyOneRow(res); err != nil {
				return nil, err
			}
			newID, err := res.LastInsertId()
			if err != nil {
				return nil, fmt.Errorf("spool rotate-followed lastid %d: %w", r.ID, err)
			}
			m.NewID = newID
			m.Requeued = true
			if snap.bound {
				res, err := tx.Exec(`INSERT INTO spool_bindings(spool_id,incarnation)
 SELECT ?,incarnation FROM spool_bindings WHERE spool_id=? AND phase='bound'`, newID, r.ID)
				if err != nil {
					return nil, err
				}
				if err := exactlyOneRow(res); err != nil {
					return nil, err
				}
				res, err = tx.Exec(`UPDATE spool_bindings SET phase='retired' WHERE spool_id=? AND phase='bound'`, r.ID)
				if err != nil {
					return nil, err
				}
				if err := exactlyOneRow(res); err != nil {
					return nil, err
				}
			}
		default:
			res, err := tx.Exec(
				`UPDATE spool_entries SET nfs_path=?, updated_at=?, accepted_epoch=?, retry_after_ns=0, wait_project='',
				 followed_from=?, folder_ino=?, folder_path=?, folder_ancestors=?, waiting_folder=0 WHERE id=?`,
				mv.To, now, int64(mv.Epoch), mv.From, int64(mv.Folder), path.Dir(mv.To), encAnc, r.ID, //nolint:gosec // two's complement in the table
			)
			if err != nil {
				return nil, fmt.Errorf("spool rotate-followed update %d: %w", r.ID, err)
			}
			if err := exactlyOneRow(res); err != nil {
				return nil, err
			}
		}
		if _, err := tx.Exec(`INSERT INTO drain_stage_dirs(dir,noted_ns) SELECT ?,noted_ns FROM drain_stage_dirs WHERE dir=?
 ON CONFLICT(dir) DO UPDATE SET noted_ns=MAX(noted_ns,excluded.noted_ns)`, path.Dir(mv.To), path.Dir(mv.From)); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("spool rotate-followed commit: %w", err)
	}
	return out, nil
}

// FollowedSymlinkMove describes one pending symlink participating in an atomic cyclic folder follow.
type FollowedSymlinkMove struct {
	ID        int64
	From      string
	To        string
	Target    string
	Folder    uint64
	Ancestors []uint64
}

// RotatePendingSymlinks atomically rotates a cycle of pending_symlinks rows in SQLite
// using verified-unused temporary paths so UNIQUE(link_path) never conflicts.
func (s *SpoolStore) RotatePendingSymlinks(moves []FollowedSymlinkMove) error {
	if len(moves) < 2 {
		return ErrMirrorConflict
	}
	fromSet := make(map[string]int64, len(moves))
	toSet := make(map[string]bool, len(moves))
	ids := make(map[int64]bool, len(moves))
	for _, mv := range moves {
		if mv.ID <= 0 || mv.From == "" || mv.To == "" || mv.From == mv.To {
			return ErrMirrorConflict
		}
		if _, dup := fromSet[mv.From]; dup || toSet[mv.To] || ids[mv.ID] {
			return ErrMirrorConflict
		}
		fromSet[mv.From] = mv.ID
		toSet[mv.To] = true
		ids[mv.ID] = true
	}
	for p := range toSet {
		if _, ok := fromSet[p]; !ok {
			return ErrMirrorConflict
		}
	}
	now := time.Now().Unix()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("rotate pending symlinks begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, mv := range moves {
		var curPath, curTarget string
		err := tx.QueryRow(`SELECT link_path, target FROM pending_symlinks WHERE id=?`, mv.ID).Scan(&curPath, &curTarget)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (curPath != mv.From || (mv.Target != "" && curTarget != mv.Target))) {
			return ErrMirrorConflict
		}
		if err != nil {
			return err
		}
	}
	usedTmp := make(map[string]bool, len(moves))
	for i, mv := range moves {
		tmpPath, err := uniqueTempTablePathTx(tx, "pending_symlinks", "link_path", now, i, mv.ID, usedTmp)
		if err != nil {
			return err
		}
		res, err := tx.Exec(`UPDATE pending_symlinks SET link_path=? WHERE id=?`, tmpPath, mv.ID)
		if err != nil {
			return fmt.Errorf("rotate pending symlinks park %d: %w", mv.ID, err)
		}
		if err := exactlyOneRow(res); err != nil {
			return err
		}
	}
	for _, mv := range moves {
		encAnc := ""
		if len(mv.Ancestors) == pathDepth(path.Dir(mv.To)) {
			encAnc = EncodeFolderAncestors(mv.Ancestors)
		}
		res, err := tx.Exec(`UPDATE pending_symlinks SET link_path=?, folder_ino=?, folder_path=?, folder_ancestors=? WHERE id=?`,
			mv.To, int64(mv.Folder), path.Dir(mv.To), encAnc, mv.ID) //nolint:gosec // two's complement in the table
		if err != nil {
			return fmt.Errorf("rotate pending symlinks place %d: %w", mv.ID, err)
		}
		if err := exactlyOneRow(res); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("rotate pending symlinks commit: %w", err)
	}
	return nil
}

// FollowedDirMove describes one pending directory subtree participating in an atomic cyclic folder follow.
type FollowedDirMove struct {
	ID        int64
	From      string
	To        string
	Folder    uint64
	Ancestors []uint64
}

// RotatePendingSubtrees atomically rotates a cycle of pending directories together with all
// pending descendant directories, pending symlinks, and active spool entries beneath them.
func (s *SpoolStore) RotatePendingSubtrees(moves []FollowedDirMove) ([]SpoolPathMigration, []PendingDir, error) {
	if len(moves) < 2 {
		return nil, nil, ErrMirrorConflict
	}
	fromSet := make(map[string]int, len(moves))
	toSet := make(map[string]bool, len(moves))
	ids := make(map[int64]bool, len(moves))
	paths := make([]string, 0, len(moves))
	for i, mv := range moves {
		if mv.ID <= 0 || mv.From == "" || mv.To == "" || mv.From == mv.To {
			return nil, nil, ErrMirrorConflict
		}
		if _, dup := fromSet[mv.From]; dup || toSet[mv.To] || ids[mv.ID] {
			return nil, nil, ErrMirrorConflict
		}
		fromSet[mv.From] = i
		toSet[mv.To] = true
		ids[mv.ID] = true
		paths = append(paths, mv.From)
	}
	for p := range toSet {
		if _, ok := fromSet[p]; !ok {
			return nil, nil, ErrMirrorConflict
		}
	}
	for i := range moves {
		for j := range moves {
			if i != j && PathAtOrUnder(moves[i].From, moves[j].From) {
				return nil, nil, ErrMirrorConflict
			}
		}
	}

	now := time.Now().Unix()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.checkReplacementLocked(0, paths...); err != nil {
		return nil, nil, err
	}
	for _, p := range paths {
		if err := s.refuseLatestFailedUnder(p, true); err != nil {
			return nil, nil, err
		}
		if err := rejectCompletionPath(s.db, p, true); err != nil {
			return nil, nil, err
		}
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, nil, fmt.Errorf("rotate pending subtrees begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Collect and verify pending_dirs at or under each root.
	dirRows, err := tx.Query(`SELECT id, dir_path, inode, created_at, tried, folder_ino, folder_path, folder_ancestors FROM pending_dirs ORDER BY id ASC`)
	if err != nil {
		return nil, nil, err
	}
	type dirItem struct {
		p     PendingDir
		mvIdx int
		to    string
	}
	var dirItems []dirItem
	rootFound := make(map[int64]bool, len(moves))
	for dirRows.Next() {
		var p PendingDir
		var ino, created, folder int64
		var fpath, rawAnc string
		if err := dirRows.Scan(&p.ID, &p.Path, &ino, &created, &p.Tried, &folder, &fpath, &rawAnc); err != nil {
			dirRows.Close()
			return nil, nil, err
		}
		p.Inode, p.CreatedAt, p.Noted = uint64(ino), time.Unix(created, 0), p.Tried
		if fpath == path.Dir(p.Path) {
			p.Folder = uint64(folder) //nolint:gosec // two's complement in the table
			if anc := DecodeFolderAncestors(rawAnc); len(anc) == pathDepth(fpath) {
				p.Ancestors = anc
			}
		}
		for i, mv := range moves {
			if PathAtOrUnder(p.Path, mv.From) {
				if p.Path == mv.From {
					if p.ID != mv.ID {
						dirRows.Close()
						return nil, nil, ErrMirrorConflict
					}
					rootFound[mv.ID] = true
				}
				to := mv.To + p.Path[len(mv.From):]
				dirItems = append(dirItems, dirItem{p: p, mvIdx: i, to: to})
				break
			}
		}
	}
	if err := dirRows.Err(); err != nil {
		dirRows.Close()
		return nil, nil, err
	}
	dirRows.Close()
	if len(rootFound) != len(moves) {
		return nil, nil, ErrMirrorConflict
	}

	// 2. Collect pending_symlinks under each root.
	linkRows, err := tx.Query(`SELECT id, link_path, folder_ino, folder_path, folder_ancestors FROM pending_symlinks`)
	if err != nil {
		return nil, nil, err
	}
	type linkItem struct {
		id     int64
		from   string
		to     string
		folder uint64
		anc    []uint64
		mvIdx  int
	}
	var linkItems []linkItem
	for linkRows.Next() {
		var id, folder int64
		var lp, fpath, rawAnc string
		if err := linkRows.Scan(&id, &lp, &folder, &fpath, &rawAnc); err != nil {
			linkRows.Close()
			return nil, nil, err
		}
		for i, mv := range moves {
			if PathAtOrUnder(lp, mv.From) {
				var f uint64
				var anc []uint64
				if fpath == path.Dir(lp) {
					f = uint64(folder) //nolint:gosec // two's complement in the table
					if a := DecodeFolderAncestors(rawAnc); len(a) == pathDepth(fpath) {
						anc = a
					}
				}
				to := mv.To + lp[len(mv.From):]
				linkItems = append(linkItems, linkItem{id: id, from: lp, to: to, folder: f, anc: anc, mvIdx: i})
				break
			}
		}
	}
	if err := linkRows.Err(); err != nil {
		linkRows.Close()
		return nil, nil, err
	}
	linkRows.Close()

	// 3. Collect active spool_entries under each root.
	spoolRows, err := tx.Query(
		`SELECT id, nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at, pause_since_ns, retry_after_ns, qualification_hold, retired_by
		 FROM spool_entries WHERE drain_state IN ('writing','ready','draining') AND retired_by=0`)
	if err != nil {
		return nil, nil, err
	}
	type spoolItem struct {
		row                            *SpoolRow
		from, to                       string
		mvIdx                          int
		bound                          bool
		folder                         uint64
		anc                            []uint64
		bIno, bMt, bCt, bLen, epoch    int64
		claimCt, claimSize, claimDone  int64
		hold                           string
		claimSHA, claimEarlier, blocks []byte
	}
	var spoolItems []spoolItem
	for spoolRows.Next() {
		r, err := scanSpoolRow(spoolRows.Scan)
		if err != nil {
			spoolRows.Close()
			return nil, nil, err
		}
		for i, mv := range moves {
			if PathAtOrUnder(r.NFSPath, mv.From) {
				to := mv.To + r.NFSPath[len(mv.From):]
				spoolItems = append(spoolItems, spoolItem{row: r, from: r.NFSPath, to: to, mvIdx: i})
				break
			}
		}
	}
	if err := spoolRows.Err(); err != nil {
		spoolRows.Close()
		return nil, nil, err
	}
	spoolRows.Close()

	for i := range spoolItems {
		it := &spoolItems[i]
		r := it.row
		var birthMarked int
		if err := tx.QueryRow(`SELECT count(*) FROM spool_bindings WHERE spool_id=?
		 AND (birth_id<>'' OR birth_path<>'' OR birth_file<>'' OR birth_identity<>'')`, r.ID).Scan(&birthMarked); err != nil {
			return nil, nil, err
		}
		if birthMarked != 0 {
			return nil, nil, ErrMirrorConflict
		}
		var phase string
		bindingErr := tx.QueryRow(`SELECT phase FROM spool_bindings WHERE spool_id=?`, r.ID).Scan(&phase)
		if bindingErr != nil && !errors.Is(bindingErr, sql.ErrNoRows) {
			return nil, nil, bindingErr
		}
		if bindingErr == nil && phase != "bound" {
			return nil, nil, ErrMirrorConflict
		}
		it.bound = bindingErr == nil
		it.folder, it.anc, err = folderRefOfRow(tx, r.ID)
		if err != nil {
			return nil, nil, err
		}
		if err := tx.QueryRow(`SELECT base_ino, base_mtime_ns, base_ctime_ns, base_len, accepted_epoch, clone_hold,
		 claim_ctime_ns, claim_sha256, claim_size, claim_done, claim_earlier, base_blocks FROM spool_entries WHERE id=?`, r.ID).
			Scan(&it.bIno, &it.bMt, &it.bCt, &it.bLen, &it.epoch, &it.hold,
				&it.claimCt, &it.claimSHA, &it.claimSize, &it.claimDone, &it.claimEarlier, &it.blocks); err != nil {
			return nil, nil, err
		}
		if it.epoch < 0 {
			it.epoch = 0
		}
	}

	// Phase 1: park all pending_dirs, pending_symlinks, and spool_entries onto verified-unused temp paths.
	usedDirTmp := make(map[string]bool, len(dirItems))
	for i, it := range dirItems {
		tmpPath, err := uniqueTempTablePathTx(tx, "pending_dirs", "dir_path", now, i, it.p.ID, usedDirTmp)
		if err != nil {
			return nil, nil, err
		}
		if _, err := tx.Exec(`UPDATE pending_dirs SET dir_path=? WHERE id=?`, tmpPath, it.p.ID); err != nil {
			return nil, nil, err
		}
	}
	usedLinkTmp := make(map[string]bool, len(linkItems))
	for i, it := range linkItems {
		tmpPath, err := uniqueTempTablePathTx(tx, "pending_symlinks", "link_path", now, i, it.id, usedLinkTmp)
		if err != nil {
			return nil, nil, err
		}
		if _, err := tx.Exec(`UPDATE pending_symlinks SET link_path=? WHERE id=?`, tmpPath, it.id); err != nil {
			return nil, nil, err
		}
	}
	usedSpoolTmp := make(map[string]bool, len(spoolItems))
	for i, it := range spoolItems {
		tmpPath, err := uniqueTempSpoolPathTx(tx, now, i, it.row.ID, usedSpoolTmp)
		if err != nil {
			return nil, nil, err
		}
		if _, err := tx.Exec(`UPDATE spool_entries SET nfs_path=? WHERE id=?`, tmpPath, it.row.ID); err != nil {
			return nil, nil, err
		}
		if it.row.DrainState == DrainDraining {
			if _, err := tx.Exec(`DELETE FROM spool_entries WHERE id=?`, it.row.ID); err != nil {
				return nil, nil, err
			}
		}
	}

	// Phase 2: place all pending_dirs, pending_symlinks, and spool_entries at their final rotated paths.
	updatedDirs := make([]PendingDir, 0, len(dirItems))
	for _, it := range dirItems {
		mv := moves[it.mvIdx]
		p := it.p
		if p.Path == mv.From {
			p.Folder = mv.Folder
			if len(mv.Ancestors) == pathDepth(path.Dir(it.to)) {
				p.Ancestors = slices.Clone(mv.Ancestors)
			} else {
				p.Ancestors = nil
			}
		} else {
			p.Ancestors = replaceAncestorPrefix(mv.From, mv.To, p.Ancestors, mv.Ancestors)
			if len(p.Ancestors) != pathDepth(path.Dir(it.to)) {
				p.Ancestors = nil
			}
		}
		p.Path = it.to
		res, err := tx.Exec(`UPDATE pending_dirs SET dir_path=?, folder_ino=?, folder_path=?, folder_ancestors=? WHERE id=?`,
			p.Path, int64(p.Folder), path.Dir(p.Path), EncodeFolderAncestors(p.Ancestors), p.ID) //nolint:gosec // two's complement in the table
		if err != nil {
			return nil, nil, err
		}
		if err := exactlyOneRow(res); err != nil {
			return nil, nil, err
		}
		updatedDirs = append(updatedDirs, p)
	}
	for _, it := range linkItems {
		mv := moves[it.mvIdx]
		newAnc := replaceAncestorPrefix(mv.From, mv.To, it.anc, mv.Ancestors)
		if len(newAnc) != pathDepth(path.Dir(it.to)) {
			newAnc = nil
		}
		res, err := tx.Exec(`UPDATE pending_symlinks SET link_path=?, folder_ino=?, folder_path=?, folder_ancestors=? WHERE id=?`,
			it.to, int64(it.folder), path.Dir(it.to), EncodeFolderAncestors(newAnc), it.id) //nolint:gosec // two's complement in the table
		if err != nil {
			return nil, nil, err
		}
		if err := exactlyOneRow(res); err != nil {
			return nil, nil, err
		}
	}
	migs := make([]SpoolPathMigration, 0, len(spoolItems))
	for _, it := range spoolItems {
		mv := moves[it.mvIdx]
		r := it.row
		m := SpoolPathMigration{OldID: r.ID, NewID: r.ID, OldPath: it.from, NewPath: it.to}
		newAnc := replaceAncestorPrefix(mv.From, mv.To, it.anc, mv.Ancestors)
		if len(newAnc) != pathDepth(path.Dir(it.to)) {
			newAnc = nil
		}
		encAnc := EncodeFolderAncestors(newAnc)
		// Retire any non-cycle history at the destination path.
		if _, err := tx.Exec(`UPDATE spool_entries SET retired_by=? WHERE retired_by=0 AND nfs_path=? AND id<>?`,
			r.ID, it.to, r.ID); err != nil {
			return nil, nil, err
		}
		switch r.DrainState {
		case DrainDraining:
			var pauseNS int64
			if !r.PauseSince.IsZero() {
				pauseNS = r.PauseSince.UnixNano()
			}
			res, err := tx.Exec(
				`INSERT INTO spool_entries (nfs_path, spool_file, size, sha256, drain_state, drain_attempts, last_error, suspect_zero_tail, punched_end, created_at, updated_at,
				 base_ino, base_mtime_ns, base_ctime_ns, base_len, accepted_epoch, clone_hold, pause_since_ns, retry_after_ns, qualification_hold, retired_by,
				 claim_ctime_ns, claim_sha256, claim_size, claim_done, claim_earlier, base_blocks, followed_from, folder_ino, folder_path, folder_ancestors, waiting_folder)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
				it.to, r.SpoolFile, r.Size, r.SHA256, DrainReady, r.DrainAttempts, r.LastError, r.SuspectZeroTail, r.PunchedEnd, r.CreatedAt.Unix(), now,
				it.bIno, it.bMt, it.bCt, it.bLen, it.epoch, it.hold, pauseNS, r.QualificationHold, r.RetiredBy,
				it.claimCt, it.claimSHA, it.claimSize, it.claimDone, it.claimEarlier, it.blocks, it.from, int64(it.folder), path.Dir(it.to), encAnc, //nolint:gosec // two's complement in the table
			)
			if err != nil {
				return nil, nil, err
			}
			if err := exactlyOneRow(res); err != nil {
				return nil, nil, err
			}
			newID, err := res.LastInsertId()
			if err != nil {
				return nil, nil, err
			}
			m.NewID = newID
			m.Requeued = true
			if it.bound {
				if _, err := tx.Exec(`INSERT INTO spool_bindings(spool_id,incarnation) SELECT ?,incarnation FROM spool_bindings WHERE spool_id=? AND phase='bound'`, newID, r.ID); err != nil {
					return nil, nil, err
				}
				if _, err := tx.Exec(`UPDATE spool_bindings SET phase='retired' WHERE spool_id=? AND phase='bound'`, r.ID); err != nil {
					return nil, nil, err
				}
			}
		default:
			res, err := tx.Exec(
				`UPDATE spool_entries SET nfs_path=?, updated_at=?, retry_after_ns=0, wait_project='',
				 followed_from=?, folder_ino=?, folder_path=?, folder_ancestors=?, waiting_folder=0 WHERE id=?`,
				it.to, now, it.from, int64(it.folder), path.Dir(it.to), encAnc, r.ID, //nolint:gosec // two's complement in the table
			)
			if err != nil {
				return nil, nil, err
			}
			if err := exactlyOneRow(res); err != nil {
				return nil, nil, err
			}
		}
		if _, err := tx.Exec(`INSERT INTO drain_stage_dirs(dir,noted_ns) SELECT ?,noted_ns FROM drain_stage_dirs WHERE dir=?
 ON CONFLICT(dir) DO UPDATE SET noted_ns=MAX(noted_ns,excluded.noted_ns)`, path.Dir(it.to), path.Dir(it.from)); err != nil {
			return nil, nil, err
		}
		migs = append(migs, m)
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("rotate pending subtrees commit: %w", err)
	}
	return migs, updatedDirs, nil
}

// SaveFollows gives the save id, which waits or is being sent at from, the name to in the
// folder with the number folder: a teammate has renamed the folder of the save, or one
// above it. staged is the number of its complete stage, when that gets the name next, or
// 0. Else the save expects there what it expected before: a folder takes its files along,
// and their dates stay. It is one transaction, so a crash leaves the save under one of the
// names. Under the former one it follows again. Under the new one the file list may not have
// it yet: the next start knows it by its former path (FollowedFrom).
func (s *SpoolStore) SaveFollows(id int64, from, to string, folder, staged uint64, epoch uint64, ancestors ...uint64) (SpoolPathMigration, error) {
	var ino, mtime, ctime, length, claimed int64
	var blocks []byte
	if staged != 0 {
		ino, mtime, ctime, length = SpoolBase{Kind: SpoolBaseClaimed, Ino: staged, Staged: true}.columns()
	} else if err := s.db.QueryRow(`SELECT base_ino, base_mtime_ns, base_ctime_ns, base_len, claim_ctime_ns, base_blocks FROM spool_entries WHERE id=?`, id).
		Scan(&ino, &mtime, &ctime, &length, &claimed, &blocks); err != nil {
		return SpoolPathMigration{}, fmt.Errorf("save %d follows its folder: %w", id, err)
	}
	moved, err := s.migrateActive(from, to, id, func(_ string, old SpoolBase, _ uint64) (SpoolBase, uint64) { return old, epoch }, nil,
		func(tx *sql.Tx, m SpoolPathMigration) error {
			if _, err := tx.Exec(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=?, base_blocks=?, followed_from=? WHERE id=?`,
				ino, mtime, ctime, length, claimed, blocks, from, m.NewID); err != nil {
				return err
			}
			// A stage of this save went along with the folder: a later start looks for it there.
			if _, err := tx.Exec(`INSERT INTO drain_stage_dirs(dir,noted_ns) SELECT ?,noted_ns FROM drain_stage_dirs WHERE dir=?
 ON CONFLICT(dir) DO UPDATE SET noted_ns=MAX(noted_ns,excluded.noted_ns)`, path.Dir(to), path.Dir(from)); err != nil {
				return err
			}
			return setFolderTx(tx, m.NewID, m.NewPath, folder, ancestors)
		})
	switch {
	case err != nil:
		return SpoolPathMigration{}, err
	case len(moved) != 1:
		return SpoolPathMigration{}, fmt.Errorf("save %d is not waiting at %q: %w", id, from, sql.ErrNoRows)
	}
	return moved[0], nil
}

// FollowedFrom is the path that the save id had before it went after its folder, or "".
func (s *SpoolStore) FollowedFrom(id int64) (string, error) {
	var from string
	err := s.db.QueryRow(`SELECT followed_from FROM spool_entries WHERE id=?`, id).Scan(&from)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("former path of save %d: %w", id, err)
	}
	return from, nil
}

// ---- where a folder is now -----------------------------------------------------------

// FolderPlace is a folder as the server has it at this moment.
type FolderPlace struct {
	Path  string
	steps []folderStep // from the volume down to the folder
}

// AncestorInodes returns the server folder inodes from the top-level directory down to p.Path.
func (p FolderPlace) AncestorInodes() []uint64 {
	if len(p.steps) == 0 {
		return nil
	}
	out := make([]uint64, len(p.steps))
	for i, s := range p.steps {
		out[i] = s.inode
	}
	return out
}

type folderStep struct {
	path  string
	inode uint64
}

// folderDepthMax bounds the way up from a folder to the volume.
const folderDepthMax = 512

// WhereIsFolder asks the server for the present path of the folder inode, or of a file with
// one name.
// fs.ErrNotExist: the folder was deleted. The server answers each question by itself, so
// the path can mix two moments; who goes there looks whether the folder has that number.
func (rc *RedisClient) WhereIsFolder(ctx context.Context, inode uint64) (FolderPlace, error) {
	if inode <= 1 || syntheticInode(inode) {
		return FolderPlace{}, ErrMirrorConflict
	}
	var names []string
	var inodes []uint64
	for at := inode; at != 1; {
		if len(names) == folderDepthMax {
			return FolderPlace{}, ErrMirrorConflict
		}
		exists, parent, err := rc.OnVolume(ctx, at)
		if err != nil {
			return FolderPlace{}, err
		}
		if !exists {
			return FolderPlace{}, fmt.Errorf("folder %d: %w", inode, fs.ErrNotExist)
		}
		name, err := rc.nameInFolder(ctx, parent, at)
		if err != nil {
			return FolderPlace{}, err
		}
		names, inodes = append(names, name), append(inodes, at)
		at = parent
	}
	slices.Reverse(names)
	slices.Reverse(inodes)
	p := FolderPlace{Path: strings.Join(names, "/")}
	for i := range names {
		p.steps = append(p.steps, folderStep{strings.Join(names[:i+1], "/"), inodes[i]})
	}
	return p, nil
}

// nameInFolder asks which name the folder parent has for inode.
func (rc *RedisClient) nameInFolder(ctx context.Context, parent, inode uint64) (string, error) {
	key := "d" + strconv.FormatUint(parent, 10)
	is := func(raw string) bool {
		return len(raw) == 9 && be64([]byte(raw), 1) == inode
	}
	if rc.testReadDirRaw != nil {
		kids, err := rc.testReadDirRaw(parent)
		for name, raw := range kids {
			if at, _, ok := decodeDirChild([]byte(raw)); ok && at == inode {
				return name, nil
			}
		}
		return "", errors.Join(err, ErrMirrorConflict)
	}
	db := rc.redisDB()
	if db == nil {
		return "", errors.New("no connection to the metadata server")
	}
	if e := rc.store.LookupByInode(inode); e != nil { // most folders above still have their names
		raw, err := db.HGet(ctx, key, e.Name).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return "", err
		}
		if is(raw) {
			return e.Name, nil
		}
	}
	for cursor := uint64(0); ; {
		kids, next, err := db.HScan(ctx, key, cursor, "", 1000).Result()
		if err != nil {
			return "", err
		}
		for i := 0; i+1 < len(kids); i += 2 {
			if is(kids[i+1]) {
				return kids[i], nil
			}
		}
		if cursor = next; cursor == 0 {
			// It was renamed between the two questions.
			return "", fmt.Errorf("folder %d has no name in %d: %w", inode, parent, ErrMirrorConflict)
		}
	}
}

// ShowFolderAt brings the mirror to p, when the feed has not said it yet: the folder that
// was renamed gets its present name, with everything in it, in the way of a feed event. It
// reports whether the mirror has the folder there now.
func (rc *RedisClient) ShowFolderAt(p FolderPlace) bool {
	for i, step := range p.steps {
		at := rc.store.ownerOf(step.inode)
		if at != nil && at.Path == step.path {
			continue
		}
		if at == nil || !at.IsDir {
			// This Mac has not seen it: the folder above is read.
			if i == 0 {
				rc.readDirNow(1)
			} else {
				rc.readDirNow(p.steps[i-1].inode)
			}
			return false
		}
		rc.applyEvent(MetadataEvent{Op: "rename", OldPath: at.Path, Path: step.path, Inode: step.inode, IsDir: true,
			Mtime: at.Mtime.Unix(), MtimeNsec: uint32(at.Mtime.Nanosecond())}) //nolint:gosec // below 1e9
		if at = rc.store.ownerOf(step.inode); at == nil || at.Path != step.path {
			return false
		}
	}
	last := p.steps[len(p.steps)-1]
	_, settled := rc.store.AwaitSubtreeMove(last.path, 0, WaitName, 2*time.Second)
	return settled
}

// ShowFoldersAt brings the mirror to every place in places, moving any colliding
// participating folder out to a temporary name first so swapped folders do not overwrite
// each other in the mirror.
func (rc *RedisClient) ShowFoldersAt(places []FolderPlace) bool {
	inodes := make(map[uint64]bool, len(places))
	for _, p := range places {
		for _, step := range p.steps {
			inodes[step.inode] = true
		}
	}
	now := time.Now().UnixNano()
	movedTmp := make(map[uint64]bool)
	for _, p := range places {
		for _, step := range p.steps {
			if at := rc.store.ownerOf(step.inode); at != nil && at.Path == step.path {
				continue
			}
			existing := rc.store.LookupByPath(step.path)
			if existing == nil || !existing.IsDir || syntheticInode(existing.Inode) || existing.Inode == step.inode || !inodes[existing.Inode] || movedTmp[existing.Inode] {
				continue
			}
			tmp := path.Join(path.Dir(existing.Path), fmt.Sprintf(".jm-swap-%d-%d", existing.Inode, now))
			if dir := path.Dir(existing.Path); dir == "." || dir == "" {
				tmp = fmt.Sprintf(".jm-swap-%d-%d", existing.Inode, now)
			}
			rc.applyEvent(MetadataEvent{Op: "rename", OldPath: existing.Path, Path: tmp, Inode: existing.Inode, IsDir: true,
				Mtime: existing.Mtime.Unix(), MtimeNsec: uint32(existing.Mtime.Nanosecond())}) //nolint:gosec // below 1e9
			_, _ = rc.store.AwaitSubtreeMove(tmp, 0, WaitName, 2*time.Second)
			movedTmp[existing.Inode] = true
		}
	}
	all := true
	for _, p := range places {
		if !rc.ShowFolderAt(p) {
			all = false
		}
	}
	return all
}
