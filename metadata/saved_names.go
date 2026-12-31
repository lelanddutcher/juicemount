package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// A SAVE THAT WAITS HERE KEEPS ITS NAME AND ITS HANDLE.
//
// This client saved over a file, and the save is not on the volume yet. A
// teammate renames the file or its folder. The volume then has the former
// version under the new name with the inode that the save's row still carries,
// and an application holds the save open by that inode. The RAM mirror keeps one
// row per inode, so the volume's row would push the save out.
//
// The volume's row gets a temporary inode instead: both names are listed, each
// with its own bytes. The inode stays with the save for as long as the save has
// a row, also after the upload, because the application still has it open.

// saveHolds reports that inode belongs to a save of this client at another
// path than name.
func (s *Store) saveHolds(inode uint64, name string) bool {
	return s.saveHoldsQ(s.db, inode, name)
}

func (s *Store) saveHoldsQ(q versionQuerier, inode uint64, name string) bool {
	if inode <= 1 || syntheticInode(inode) {
		return false
	}
	s.mu.RLock()
	s.savedMu.Lock()
	// Our save over the file is uploaded, as the file now. The volume has the
	// former one all the same: a teammate had renamed it before the upload.
	now, _ := s.fileInodes.onVolume(inode)
	if now != inode {
		if row := s.inodeCache[now]; row != nil && row.Inode == now && s.pathCache[row.Path] == row {
			if row.Path != name {
				s.savedOver[inode] = row.Path
				s.savedMu.Unlock()
				s.mu.RUnlock()
				return true
			}
			s.savedMu.Unlock()
			s.mu.RUnlock()
			return false
		}
		// Our save superseded inode with now, and now is absent (deleted or evicted).
		// Any non-local row still carrying inode is a former version (including a
		// stale downgrade row) and must yield to a temporary apart inode.
		if at := s.inodeCache[inode]; at != nil && at.Inode == inode && s.pathCache[at.Path] == at && !at.IsDir {
			if at.Path == name && (at.LocalOnly || s.saveKept(at.Path)) {
				s.savedMu.Unlock()
				s.mu.RUnlock()
				return false
			}
			if at.Path != name {
				s.savedOver[inode] = at.Path
			}
		}
		s.savedMu.Unlock()
		s.mu.RUnlock()
		return true
	}
	e := s.inodeCache[inode]
	if e != nil {
		if e.Path == name {
			s.savedMu.Unlock()
			s.mu.RUnlock()
			if !s.cacheEvicted.Load() && !serveFromSQLite() {
				return false
			}
			goto sqliteFallback
		}
		at := s.pathCache[e.Path] // e itself, or the file that took its name
		if at == nil || at.IsDir {
			delete(s.savedOver, inode)
			s.savedMu.Unlock()
			s.mu.RUnlock()
			if !s.cacheEvicted.Load() && !serveFromSQLite() {
				return false
			}
			goto sqliteFallback
		}
		if s.savedOver[inode] == at.Path {
			s.savedMu.Unlock()
			s.mu.RUnlock()
			return true
		}
		if at.Inode != inode {
			s.savedMu.Unlock()
			s.mu.RUnlock()
			if !s.cacheEvicted.Load() && !serveFromSQLite() {
				return false
			}
			goto sqliteFallback // the name has another file now, and it is not our save
		}
		if moved := s.movedHere.Load(); moved != nil && (*moved)(at.Path, inode) {
			s.savedMu.Unlock()
			s.mu.RUnlock()
			return true // the file itself, not a save over it
		}
		if now != inode || at.LocalOnly || s.saveKept(at.Path) {
			s.savedOver[inode] = at.Path
			s.savedMu.Unlock()
			s.mu.RUnlock()
			return true
		}
		owned := s.ForegroundOwned(at.Path) // only until the operation ends
		s.savedMu.Unlock()
		s.mu.RUnlock()
		if owned || (!s.cacheEvicted.Load() && !serveFromSQLite()) {
			return owned
		}
		goto sqliteFallback
	}
	s.savedMu.Unlock()
	s.mu.RUnlock()
sqliteFallback:
	// Fallback when a save's row was evicted from RAM or serving from SQLite.
	// Multiple rows can share an inode (hardlinks or former/renamed names), so
	// inspect every matching non-directory row other than name.
	if q == nil || (!s.cacheEvicted.Load() && !serveFromSQLite()) {
		return false
	}
	rq, ok := q.(interface {
		Query(string, ...any) (*sql.Rows, error)
	})
	if !ok {
		return false
	}
	var (
		rows *sql.Rows
		err  error
	)
	if now != inode {
		rows, err = rq.Query(`SELECT path, inode, local_only FROM entries WHERE (inode=? OR inode=?) AND path != ? AND is_dir = 0`, int64(inode), int64(now), name)
	} else {
		rows, err = rq.Query(`SELECT path, inode, local_only FROM entries WHERE inode=? AND path != ? AND is_dir = 0`, int64(inode), name)
	}
	if err != nil {
		return false
	}
	type cand struct {
		path      string
		inode     uint64
		localOnly bool
	}
	var cands []cand
	for rows.Next() {
		var rowPath string
		var rowInode int64
		var localInt int
		if err := rows.Scan(&rowPath, &rowInode, &localInt); err != nil {
			continue
		}
		if rowPath != "" && rowPath != name {
			cands = append(cands, cand{path: rowPath, inode: uint64(rowInode), localOnly: localInt != 0})
		}
	}
	rows.Close()
	if now != inode {
		for _, c := range cands {
			if c.inode == now {
				s.savedMu.Lock()
				s.savedOver[inode] = c.path
				s.savedMu.Unlock()
				return true
			}
		}
	}
	moved := s.movedHere.Load()
	for _, c := range cands {
		if c.inode != inode {
			continue
		}
		if moved != nil && (*moved)(c.path, inode) {
			return true
		}
		if now != inode || c.localOnly || s.saveKept(c.path) {
			s.savedMu.Lock()
			s.savedOver[inode] = c.path
			s.savedMu.Unlock()
			return true
		}
		if s.ForegroundOwned(c.path) {
			return true
		}
	}
	return false
}

// yieldInode gives e a temporary inode when a save of this client holds the
// one the volume reports. A name that has one already keeps it. The row of a
// save that waits stays marked as such: a folder read that began before the save
// brings the former version.
func (s *Store) yieldInode(e *Entry) {
	s.yieldInodeTx(s.db, e)
}

func (s *Store) yieldInodeTx(q versionQuerier, e *Entry) {
	if at := s.lookupByPathRAM(e.Path); at != nil && at.LocalOnly && !e.IsDir && s.saveKept(e.Path) {
		e.LocalOnly = true
	}
	if !e.IsDir && (s.saveHoldsQ(q, e.Inode, e.Path) || (s.hasTemporaryInode(e.Path) && s.linkHolds(e.Inode, e.Path))) {
		e.Inode = s.temporaryInodeOf(e)
	}
}

// yieldInodeCollect performs yieldInode in memory and returns any identity
// changes so a caller holding s.writeMu / a SQLite transaction can persist them
// atomically in that transaction.
func (s *Store) yieldInodeCollect(e *Entry) []identityChange {
	if at := s.lookupByPathRAM(e.Path); at != nil && at.LocalOnly && !e.IsDir && s.saveKept(e.Path) {
		e.LocalOnly = true
	}
	if !e.IsDir && (s.saveHolds(e.Inode, e.Path) || (s.hasTemporaryInode(e.Path) && s.linkHolds(e.Inode, e.Path))) {
		var changes []identityChange
		e.Inode, changes = s.temporaryInodeOfCollect(e)
		return changes
	}
	return nil
}

// plannedApart is a deferred apart mapping chosen during batch admission without
// mutating RAM or SQLite until the row actually commits.
type plannedApart struct {
	path        string
	localInode  uint64
	volumeInode uint64
}

// planYieldInodeTx chooses a temporary inode for e without mutating s.fileInodes
// or syntheticHandles; callers commit the mapping only for admitted rows.
func (s *Store) planYieldInodeTx(q versionQuerier, e *Entry) (plannedApart, bool) {
	if at := s.lookupByPathRAM(e.Path); at != nil && at.LocalOnly && !e.IsDir && s.saveKept(e.Path) {
		e.LocalOnly = true
	}
	if !e.IsDir && (s.saveHoldsQ(q, e.Inode, e.Path) || (s.hasTemporaryInode(e.Path) && s.linkHolds(e.Inode, e.Path))) {
		vol := e.Inode
		local := s.pickTemporaryInode(e)
		e.Inode = local
		return plannedApart{path: e.Path, localInode: local, volumeInode: vol}, true
	}
	return plannedApart{}, false
}

// linkHolder returns the row at another name that holds inode in the RAM mirror.
// A file with several links has one name with the volume's inode and the others
// with a temporary one, or the mirror would list only one of them.
func (s *Store) linkHolder(inode uint64, name string) *Entry {
	e := s.lookupByInodeRAM(inode) // asked inside a transaction too
	if e == nil || e.Inode != inode || inode <= 1 || syntheticInode(inode) || e.IsDir || e.Path == name {
		return nil
	}
	return e
}

func (s *Store) linkHolds(inode uint64, name string) bool { return s.linkHolder(inode, name) != nil }

// hasTemporaryInode reports a file of the volume listed with a temporary inode.
func (s *Store) hasTemporaryInode(name string) bool {
	at := s.lookupByPathRAM(name)
	return at != nil && !at.IsDir && !at.LocalOnly && syntheticInode(at.Inode)
}

// SavedOver reports that the row at name carries the inode of the version that a
// save of this client replaced, and the volume has that version elsewhere. The
// inode is the application's handle then, not the identity of the bytes: until
// the folder is read again, only the name leads to them.
func (s *Store) SavedOver(inode uint64, name string) bool {
	s.savedMu.Lock()
	defer s.savedMu.Unlock()
	return s.savedOver[inode] == name && name != ""
}

// SetMovedHere sets the question whether the server's file inode has name on this
// client only, because the server did not hear of its rename yet. Such a name keeps
// its place in the list as a save does, but it leads to the file that the server
// knows by this inode.
func (s *Store) SetMovedHere(moved func(name string, inode uint64) bool) { s.movedHere.Store(&moved) }

// NamesWithPrefix returns the paths of the files in the list whose last part starts
// with prefix. It uses the index of the names.
func (s *Store) NamesWithPrefix(prefix string) (paths []string, _ error) {
	rows, err := s.db.Query(`SELECT path FROM entries WHERE name >= ? COLLATE NOCASE AND name < ? COLLATE NOCASE AND is_dir = 0`,
		prefix, prefix[:len(prefix)-1]+string(prefix[len(prefix)-1]+1))
	if err != nil {
		return nil, fmt.Errorf("names with %q: %w", prefix, err)
	}
	defer rows.Close()
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("names with %q: %w", prefix, err)
		}
		paths = append(paths, p)
	}
	return paths, rows.Err()
}

// NameArrived ends the mark of a save over the file inode: the server has that file
// at the save's name now.
func (s *Store) NameArrived(inode uint64, name string) {
	s.savedMu.Lock()
	defer s.savedMu.Unlock()
	if s.savedOver[inode] == name {
		delete(s.savedOver, inode)
	}
}

func (s *Store) noteSavedOver(e *Entry) {
	if !e.IsDir && e.Inode > 1 && !syntheticInode(e.Inode) {
		s.savedMu.Lock()
		s.savedOver[e.Inode] = e.Path
		s.savedMu.Unlock()
	}
}

// YieldInode is yieldInode for a row the mount brought, with its link count.
func (s *Store) YieldInode(e *Entry, links uint64) {
	if s.yieldInode(e); links > 1 && !e.IsDir && s.linkHolds(e.Inode, e.Path) {
		e.Inode = s.temporaryInodeOf(e)
	}
}

// temporaryInodeOf returns the temporary inode for e, a file of the volume, and
// records which file it is (file_identity.go). The name keeps the one it has
// unless that is of a former file at the name.
func (s *Store) temporaryInodeOf(e *Entry) uint64 {
	if s.db == nil {
		inode, _ := s.temporaryInodeOfCollect(e)
		return inode
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	inode, changes := s.temporaryInodeOfCollect(e)
	s.persistFileIdentitiesWriteLocked(changes)
	return inode
}

func (s *Store) pickTemporaryInode(e *Entry) uint64 {
	inode := NewSyntheticInode()
	if at := s.lookupByPathRAM(e.Path); at != nil && syntheticInode(at.Inode) {
		if file, known := s.FileOnVolume(at.Inode); !known || syntheticInode(e.Inode) || s.SameFile(file, e.Inode) {
			inode = at.Inode
		}
	}
	return inode
}

func (s *Store) temporaryInodeOfCollect(e *Entry) (uint64, []identityChange) {
	inode := s.pickTemporaryInode(e)
	s.mu.Lock()
	changes := s.noteApartLocked(e.Path, inode, e.Inode)
	s.mu.Unlock()
	return inode, changes
}

func (s *Store) savePending(name string) bool {
	p := s.spoolPending.Load()
	return p != nil && (*p)(name)
}

func (s *Store) uploadActive(name string) bool {
	p := s.uploadPending.Load()
	return p != nil && (*p)(name)
}

// saveKept reports that name is held by a local save under either the spool
// guard (KeepsName) or upload probe (HasPending).
func (s *Store) saveKept(name string) bool {
	return s.savePending(name) || s.uploadActive(name)
}

// saveAtOrBelow reports a save that waits at p, or below it if it is a folder.
func (rc *RedisClient) saveAtOrBelow(p string, isDir bool) bool {
	if rc.store.saveKept(p) {
		return true
	}
	if !isDir || (rc.store.spoolPending.Load() == nil && rc.store.uploadPending.Load() == nil) {
		return false
	}
	left, err := rc.collectSubtreeEntries(p)
	return err == nil && slices.ContainsFunc(left, func(e *Entry) bool { return rc.store.saveKept(e.Path) })
}

// pendingSavesAtOrBelow returns every path at p, or below it if it is a folder,
// that still has a save kept by the spool guard or active upload probe.
func (rc *RedisClient) pendingSavesAtOrBelow(p string, isDir bool) []string {
	if rc.store.saveKept(p) {
		return []string{p}
	}
	if !isDir || (rc.store.spoolPending.Load() == nil && rc.store.uploadPending.Load() == nil) {
		return nil
	}
	left, err := rc.collectSubtreeEntries(p)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range left {
		if rc.store.saveKept(e.Path) {
			out = append(out, e.Path)
		}
	}
	return out
}

// leftoverMove is a folder rename that left rows at the old path: uploads that
// wait, or files a local operation had in hand. keepFoldersOf gave them
// stand-in folders, which nothing on the volume answers to. Once the local work
// is done, what is left goes. It is stored, because the rows are too.
type leftoverMove struct {
	Old      string   `json:"old"`
	Inode    uint64   `json:"inode"` // the renamed folder
	StandIns []string `json:"stand_ins"`
	// Folders are the numbers of the folders that the stand-ins stand for.
	Folders map[string]uint64 `json:"folders,omitempty"`
	// StandInInodes records each stand-in's own synthetic inode at creation time
	// so a recreated local directory at the same path cannot inherit an old stand-in.
	StandInInodes map[string]uint64 `json:"stand_in_inodes,omitempty"`
	saves         []string          // that waited when the stand-ins were made
}

// standIn is what a stand-in stands for. A program can still know only the old name and
// make its next file there; that file goes into the folder under its new name
// (save_folder.go). So the stand-in stays for a moment after the last of them.
type standIn struct {
	folder uint64
	used   atomic.Int64 // UnixNano
}

// StandInQuiet is how long a stand-in stays after the last program made something in it
// (tests make it short). A
// copy of many files has short breaks between two of them.
var StandInQuiet = 5 * time.Second

func (s *Store) isPendingDir(dir string) bool {
	if s == nil || s.spoolStore == nil || s.db == nil {
		return false
	}
	var exists bool
	if err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pending_dirs WHERE dir_path=?)`, dir).Scan(&exists); err != nil {
		return false
	}
	return exists
}

// standsForFolder notes that the row at dir is a stand-in for the folder inode.
func (s *Store) standsForFolder(dir string, inode uint64) {
	s.standsForFolderWithInode(dir, 0, inode)
}

func (s *Store) standsForFolderWithInode(dir string, standInIno, inode uint64) {
	e := s.LookupByPath(dir)
	if e == nil || !e.IsDir || !e.LocalOnly || !syntheticInode(e.Inode) || inode <= 1 || syntheticInode(inode) {
		return
	}
	if standInIno != 0 && e.Inode != standInIno {
		return
	}
	if s.isPendingDir(dir) {
		return
	}
	if _, there := s.standsFor.Load(e.Inode); !there {
		at := &standIn{folder: inode}
		at.used.Store(time.Now().UnixNano())
		s.standsFor.Store(e.Inode, at)
	}
}

func (rc *RedisClient) isStandInEntry(m leftoverMove, d string, e *Entry) bool {
	if e == nil || !e.IsDir || !e.LocalOnly || !syntheticInode(e.Inode) {
		return false
	}
	if !slices.Contains(m.StandIns, d) {
		return false
	}
	if wantIno, ok := m.StandInInodes[d]; ok && wantIno != 0 && e.Inode != wantIno {
		return false
	}
	return !rc.store.isPendingDir(d)
}

// folderOfStandIn is the folder that the stand-in with the temporary number inode stands
// for, or 0. used: a program makes something in it.
func (s *Store) folderOfStandIn(inode uint64, used bool) uint64 {
	v, _ := s.standsFor.Load(inode)
	at, _ := v.(*standIn)
	if at == nil {
		return 0
	}
	if used {
		at.used.Store(time.Now().UnixNano())
	}
	return at.folder
}

// standInUsed reports that a program made something in the stand-in a moment ago.
func (s *Store) standInUsed(inode uint64) bool {
	v, _ := s.standsFor.Load(inode)
	at, _ := v.(*standIn)
	return at != nil && time.Since(time.Unix(0, at.used.Load())) < StandInQuiet
}

// SetStandInKnown sets the question whether a program that knows the folder dir by this
// name still writes a file from there, which has its new name already.
func (s *Store) SetStandInKnown(known func(dir string) bool) { s.standInAsk.Store(&known) }

func (s *Store) standInKnown(dir string) bool {
	known := s.standInAsk.Load()
	return known != nil && (*known)(dir)
}

// waitingFolder reports a folder that a program made here and that is not on the volume
// yet. Online it has its later number already.
func waitingFolder(e *Entry) bool { return e.IsDir && e.LocalOnly }

// waitingLink reports a symlink that a program made here and that is not on the volume
// yet. It stays with its folder until the link or its pending parent follows the rename.
func waitingLink(e *Entry) bool { return e.LocalOnly && e.Mode&fs.ModeSymlink != 0 }

// standIn runs before the folder old gets its new name here. It keeps a folder
// at old, and below it, for every save and running operation of this client, so
// that these are listed at every moment. The real folders go to the new name;
// it returns their former rows, old among them if it needs a stand-in.
// The caller holds lifecycleMu and replacementObservationMu.
func (rc *RedisClient) standIn(old, new string, inode uint64) (former []*Entry) {
	return rc.standInWithSubdirs(old, new, inode, true)
}

func (rc *RedisClient) standInWithSubdirs(old, new string, inode uint64, insertSubdirs bool) (former []*Entry) {
	rows, err := scanEntries(rc.store.db.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<? AND local_only=1`, old+"/", old+"0"))
	if err != nil {
		return nil // keepFoldersOf does it once the rows have moved
	}
	seen := make(map[string]struct{}, len(rows))
	for _, e := range rows {
		seen[e.Path] = struct{}{}
	}
	addPath := func(p string) {
		if p == "" || p == old || !pathWithin(p, old) {
			return
		}
		if _, dup := seen[p]; dup {
			return
		}
		if e := rc.store.LookupByPath(p); e != nil {
			seen[e.Path] = struct{}{}
			rows = append(rows, e)
		}
	}
	// Also find local_only=0 unsent saves (edits over existing files) under old:
	// without a stand-in, old would be dropped while the rename is in progress
	// and SavedOver would not be recorded until the renamed folder is read.
	if rc.store.spoolStore != nil {
		if qrows, qerr := rc.store.db.Query(`SELECT nfs_path FROM spool_entries
 WHERE nfs_path>? AND nfs_path<? AND drain_state IN ('writing','ready','draining','failed')`, old+"/", old+"0"); qerr == nil {
			for qrows.Next() {
				var p string
				if qrows.Scan(&p) == nil {
					addPath(p)
				}
			}
			qrows.Close()
		}
	}
	if listFn := rc.loadUploadList(); listFn != nil {
		for _, p := range listFn() {
			addPath(p)
		}
	}
	if rc.store.spoolStore == nil && rc.loadUploadList() == nil &&
		(rc.store.spoolPending.Load() != nil || rc.store.uploadPending.Load() != nil) {
		if extra, qerr := scanEntries(rc.store.db.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<? AND local_only=0 AND is_dir=0 LIMIT ?`, old+"/", old+"0", moveSyncRows+1)); qerr == nil {
			for _, e := range extra {
				if _, dup := seen[e.Path]; !dup && rc.store.saveKept(e.Path) {
					seen[e.Path] = struct{}{}
					rows = append(rows, e)
				}
			}
		}
	}
	want := make(map[string]struct{})
	var saves []string
	for _, e := range rows {
		save := rc.store.saveKept(e.Path)
		if save {
			saves = append(saves, e.Path)
			// The version it replaces goes with the folder. The upload can end
			// before the folder is read again under its new name.
			rc.store.noteSavedOver(e)
		}
		if save || waitingFolder(e) || waitingLink(e) || rc.store.ForegroundOwned(e.Path) {
			if e.IsDir && syntheticInode(e.Inode) && rc.store.folderOfStandIn(e.Inode, false) != 0 {
				want[e.Path] = struct{}{}
			}
			for d := path.Dir(e.Path); pathWithin(d, old); d = path.Dir(d) {
				want[d] = struct{}{}
			}
		}
	}
	var made []string
	folders := make(map[string]uint64)
	standInInodes := make(map[string]uint64)
	for _, d := range slices.Sorted(maps.Keys(want)) {
		at := rc.store.LookupByPath(d)
		if at == nil || !at.IsDir {
			continue
		}
		if at.LocalOnly || syntheticInode(at.Inode) {
			// A nested folder may already be a stand-in from an inner rename that
			// arrived before this outer rename. Include it in this move's StandIns
			// so settling the outer stand-in does not deadlock waiting for the inner
			// stand-in (whose parent is now synthetic).
			if folder := rc.store.folderOfStandIn(at.Inode, false); folder != 0 {
				made = append(made, d)
				folders[d] = folder
				standInInodes[d] = at.Inode
			}
			continue
		}
		e := MakeEntry(d, true, 0, time.Now(), NewSyntheticInode())
		e.LocalOnly = true
		if err := rc.store.Insert(e); err != nil {
			break
		}
		made, former = append(made, d), append(former, at.snapshot())
		folders[d] = at.Inode
		standInInodes[d] = e.Inode
		rc.store.standsForFolderWithInode(d, e.Inode, at.Inode)
		if insertSubdirs && d != old { // second: a name that loses its inode is dropped
			n := MakeEntry(new+d[len(old):], true, at.Size, at.Mtime, at.Inode)
			n.Mode = at.Mode
			if err := rc.store.Insert(n); err != nil {
				break
			}
		}
	}
	if len(made) > 0 {
		rc.publicationGeneration++
		rc.keepLeftover(leftoverMove{Old: old, Inode: inode, StandIns: made, Folders: folders, StandInInodes: standInInodes, saves: saves})
	}
	return former
}

// undoStandIn puts the folders back that standIn moved to the new name, whose
// own row did not get there: the next folder read finds them at old again. The
// caller holds lifecycleMu and replacementObservationMu.
func (rc *RedisClient) undoStandIn(old, new string, former []*Entry) {
	rc.undoStandInWithSubdirs(old, new, former, true)
}

func (rc *RedisClient) undoStandInWithSubdirs(old, new string, former []*Entry, removeSubdirs bool) {
	if len(former) == 0 {
		return
	}
	for _, was := range former {
		at := rc.store.LookupByPath(was.Path)
		if at == nil || !at.LocalOnly || !syntheticInode(at.Inode) {
			continue
		}
		retiredIno := at.Inode
		if removeSubdirs && was.Path != old {
			p := new + was.Path[len(old):]
			rc.store.DeleteFromCache(p)
			_ = rc.store.Delete(p)
		}
		e := MakeEntry(was.Path, true, was.Size, was.Mtime, was.Inode)
		e.Mode = was.Mode
		if err := rc.store.Insert(e); err != nil {
			jmlog.Warn("folder rename: the folder's row is not back", "old", was.Path, "error", err.Error())
			return // its leftover stays recorded
		}
		rc.store.standsFor.Delete(retiredIno)
	}
	rc.publicationGeneration++
	l := &rc.leftovers
	l.mu.Lock()
	defer l.mu.Unlock()
	l.list = slices.DeleteFunc(l.list, func(m leftoverMove) bool { return m.Old == old })
	rc.saveLeftoversLocked()
}

const metaKeyLeftoverMoves = "peer_move_leftovers"

type leftoverMoves struct {
	mu     sync.Mutex
	list   []leftoverMove
	loaded bool
	armed  bool
	asked  sync.Map // stand-in -> what it held when the volume was last asked
}

func (rc *RedisClient) keepLeftover(m leftoverMove) {
	l := &rc.leftovers
	l.mu.Lock()
	defer l.mu.Unlock()
	rc.loadLeftoversLocked()
	for i := range l.list {
		if l.list[i].Old == m.Old {
			m.StandIns = append(m.StandIns, l.list[i].StandIns...)
			m.saves = append(m.saves, l.list[i].saves...)
			for d, inode := range l.list[i].Folders {
				if _, newer := m.Folders[d]; !newer {
					if m.Folders == nil {
						m.Folders = make(map[string]uint64)
					}
					m.Folders[d] = inode
				}
			}
			for d, oldIno := range l.list[i].StandInInodes {
				if curIno, newer := m.StandInInodes[d]; newer {
					if oldIno != 0 && oldIno != curIno {
						rc.store.standsFor.Delete(oldIno)
					}
				} else {
					if m.StandInInodes == nil {
						m.StandInInodes = make(map[string]uint64)
					}
					m.StandInInodes[d] = oldIno
				}
			}
			l.list = append(l.list[:i], l.list[i+1:]...)
			break
		}
	}
	slices.Sort(m.StandIns)
	m.StandIns = slices.Compact(m.StandIns)
	l.list = append(l.list, m)
	rc.saveLeftoversLocked()
	rc.armLeftoversLocked()
}

// savesLeftAt returns the saves below old that waited when its stand-ins were
// made. The move leaves them there, also if an upload has ended since.
func (rc *RedisClient) savesLeftAt(old string) map[string]struct{} {
	saves := make(map[string]struct{})
	rc.leftovers.mu.Lock()
	defer rc.leftovers.mu.Unlock()
	for _, m := range rc.leftovers.list {
		if m.Old == old {
			for _, p := range m.saves {
				saves[p] = struct{}{}
			}
		}
	}
	return saves
}

func (rc *RedisClient) loadLeftoversLocked() {
	l := &rc.leftovers
	if l.loaded {
		return
	}
	l.loaded = true
	raw, ok, err := rc.store.GetMeta(metaKeyLeftoverMoves)
	if err == nil && ok && raw != "" {
		err = json.Unmarshal([]byte(raw), &l.list)
	}
	if err != nil {
		jmlog.Warn("folder rename: leftovers not read", "error", err.Error())
	}
	for _, m := range l.list {
		for d, inode := range m.Folders {
			rc.store.standsForFolderWithInode(d, m.StandInInodes[d], inode)
		}
	}
}

func (rc *RedisClient) saveLeftoversLocked() {
	raw, err := json.Marshal(rc.leftovers.list)
	if err == nil {
		err = rc.store.SetMeta(metaKeyLeftoverMoves, string(raw))
	}
	if err != nil {
		jmlog.Warn("folder rename: leftovers not recorded", "error", err.Error())
	}
}

func (rc *RedisClient) armLeftoversLocked() {
	l := &rc.leftovers
	if l.armed || len(l.list) == 0 {
		return
	}
	l.armed = true
	rc.background.Add(1)
	go func() {
		defer rc.background.Done()
		t := time.NewTimer(attrRetryBase)
		defer t.Stop()
		select {
		case <-rc.stopCh:
			return
		case <-t.C:
		}
		rc.settleLeftovers()
	}()
}

// resumeLeftovers picks up what a former process left.
func (rc *RedisClient) resumeLeftovers() {
	rc.leftovers.mu.Lock()
	defer rc.leftovers.mu.Unlock()
	rc.loadLeftoversLocked()
	rc.armLeftoversLocked()
}

func (rc *RedisClient) settleLeftovers() {
	l := &rc.leftovers
	l.mu.Lock()
	l.armed = false
	list := append([]leftoverMove(nil), l.list...)
	l.mu.Unlock()
	settled := make(map[string]bool)
	for _, m := range list {
		settled[m.Old] = rc.settleLeftover(m)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	kept := l.list[:0]
	for _, m := range l.list {
		if !settled[m.Old] {
			kept = append(kept, m)
		}
	}
	if len(kept) != len(l.list) {
		l.list = kept
		rc.saveLeftoversLocked()
	}
	rc.armLeftoversLocked()
}

// settleLeftover reports that nothing of m is left to do.
func (rc *RedisClient) settleLeftover(m leftoverMove) bool {
	if rc.folderMoves.busy(m.Old) || rc.store.Moving(m.Old) {
		return false
	}
	done, above := true, ""
	for _, d := range m.StandIns { // sorted: a folder comes before its contents
		at := rc.store.LookupByPath(d)
		if !rc.isStandInEntry(m, d, at) {
			if oldIno := m.StandInInodes[d]; oldIno != 0 {
				rc.store.standsFor.Delete(oldIno)
			}
			continue // gone, superseded by a real/new folder, or pending_dir
		}
		if above != "" && pathWithin(d, above) {
			continue // part of the stand-in above
		}
		above = d
		done = rc.settleStandIn(m, d) && done
	}
	return done
}

// belowName is what a stand-in folder holds, and this client's work on it, at
// one moment. The work can end at any time, so it is asked once per row.
type belowName struct {
	rows []*Entry
	work map[string]bool
	mark string // equal marks: nothing has changed in between
	at   *Entry
}

func (rc *RedisClient) lookBelow(dir string) (b belowName, err error) {
	if b.rows, err = scanEntries(rc.store.db.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<? ORDER BY path`, dir+"/", dir+"0")); err != nil {
		return b, err
	}
	b.at, b.work = rc.store.LookupByPath(dir), map[string]bool{dir: rc.localWork(dir)}
	marks := []string{fmt.Sprint(b.work[dir])}
	for _, e := range b.rows {
		b.work[e.Path] = rc.localWork(e.Path)
		marks = append(marks, fmt.Sprint(e.Path, e.Version, e.LocalOnly, b.work[e.Path]))
	}
	b.mark = strings.Join(marks, "\n")
	return b, nil
}

func (rc *RedisClient) settleStandIn(m leftoverMove, dir string) bool {
	asked, err := rc.lookBelow(dir)
	if err != nil {
		return false
	}
	// A save whose upload failed can stay for days. While nothing changes here
	// there is no news to ask the volume for.
	if last, ok := rc.leftovers.asked.Load(dir); ok && last == asked.mark && slices.Contains(slices.Collect(maps.Values(asked.work)), true) {
		return false
	}
	// The upload made the folder on the volume again: then it stays.
	inode, err := rc.childInode(context.Background(), path.Dir(dir), path.Base(dir))
	if err != nil {
		return false
	}
	if inode != 0 {
		rc.requeueFolderOf(dir) // brings its row, and then its contents
		return false
	}
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	rc.store.replacementObservationMu.Lock()
	defer rc.store.replacementObservationMu.Unlock()
	// An upload that ended since the question made the answer an old one, and a
	// rename that is announced can still be taken back.
	now, err := rc.lookBelow(dir)
	if err != nil || rc.store.Moving(dir) || now.mark != asked.mark {
		return false
	}
	if !rc.isStandInEntry(m, dir, now.at) {
		if oldIno := m.StandInInodes[dir]; oldIno != 0 {
			rc.store.standsFor.Delete(oldIno)
		}
		return false
	}
	folder := rc.store.ownerOf(m.Inode)
	if folder != nil && (!folder.IsDir || folder.Path == m.Old) {
		return false
	}
	at := MakeEntry(dir, true, 0, time.Now(), 0)
	if at.Version, err = rc.store.CaptureMirror(dir); err != nil {
		return false
	}
	gone, stay := []*Entry{at}, now.work[dir]
	for _, d := range m.StandIns {
		if e := rc.store.LookupByPath(d); rc.isStandInEntry(m, d, e) && pathWithin(d, dir) && (rc.store.standInUsed(e.Inode) || rc.store.standInKnown(d)) {
			return false // the next file of a copy can come in a moment
		}
	}
	for _, e := range now.rows {
		switch {
		case rc.staysBelow(m, e, now.work[e.Path]):
			stay = true
		case !e.LocalOnly && !syntheticInode(e.Inode) && folder != nil:
			// What the volume has goes where the folder went, and the handle with
			// it. Not InsertFromFeed: a temporary inode this name has must yield.
			n := MakeEntry(folder.Path+e.Path[len(m.Old):], e.IsDir, e.Size, e.Mtime, e.Inode)
			n.Mode = e.Mode
			if rc.store.ForegroundOwned(n.Path) || rc.store.Insert(n) != nil {
				return false
			}
			gone = append(gone, e)
		default:
			gone = append(gone, e)
		}
	}
	if stay {
		// The files that went have their row at the new name; a folder waits for
		// what stays in it.
		for _, e := range gone[1:] {
			if !e.IsDir && !e.LocalOnly {
				_ = rc.store.DeletePathsConditional([]*Entry{e}) // else the next try
			}
		}
		rc.leftovers.asked.Store(dir, now.mark)
		return false
	}
	// Refused if this client has begun something here since the look above.
	if err := rc.store.DeletePathsConditional(gone); err != nil {
		if !errors.Is(err, ErrMirrorConflict) && !IsForegroundOwned(err) {
			jmlog.Warn("folder rename: rows below the old name not removed", "old", dir, "error", err.Error())
		}
		return false
	}
	rc.leftovers.asked.Delete(dir)
	for _, e := range append(now.rows, asked.at) {
		if e != nil {
			rc.store.standsFor.Delete(e.Inode)
		}
	}
	for _, d := range m.StandIns {
		if pathWithin(d, dir) {
			if oldIno := m.StandInInodes[d]; oldIno != 0 {
				rc.store.standsFor.Delete(oldIno)
			}
		}
	}
	rc.publicationGeneration++
	rc.store.NotifyPathInvalidated(dir, true)
	rc.store.NoteDirectoryChanged(path.Dir(dir))
	rc.requeueDir(m.Inode)
	jmlog.Info("folder rename by another client: the old name is gone here too", "old", dir, "rows", len(gone))
	return true
}

func (rc *RedisClient) localWork(p string) bool {
	return rc.store.ForegroundOwned(p) || rc.store.saveKept(p)
}

// staysBelow reports that e is a save, an operation or a new folder of this
// client.
func (rc *RedisClient) staysBelow(m leftoverMove, e *Entry, work bool) bool {
	if rc.store.spoolPending.Load() == nil && e.LocalOnly && !e.IsDir {
		return true // the start has not reached the saves yet
	}
	return work || (waitingFolder(e) && !rc.isStandInEntry(m, e.Path, e)) || waitingLink(e)
}

// childInode asks Redis which inode folder dir has at name; 0 for none.
func (rc *RedisClient) childInode(ctx context.Context, dir, name string) (uint64, error) {
	parent := uint64(1)
	if dir != "." && dir != "" {
		e := rc.store.LookupByPath(dir)
		if e == nil || !e.IsDir || syntheticInode(e.Inode) {
			return 0, ErrMirrorConflict
		}
		parent = e.Inode
	}
	var raw string
	var err error
	if rc.testReadDirRaw != nil {
		var kids map[string]string
		kids, err = rc.testReadDirRaw(parent)
		raw = kids[name]
	} else {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		raw, err = rc.redisDB().HGet(ctx, "d"+strconv.FormatUint(parent, 10), name).Result()
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
	}
	if err != nil || raw == "" {
		return 0, err
	}
	inode, _, ok := decodeDirChild([]byte(raw))
	if !ok {
		return 0, ErrMirrorConflict
	}
	return inode, nil
}

// shortOf returns the names below the moved folder that miss their file: the row
// stays at the old path, because a save of this client is over it, and only the
// volume knows the former version, or a WRITE of this client is changing it now.
func (rc *RedisClient) shortOf(m *subtreeMove) (names []string) {
	for p := range m.saves {
		if e := rc.store.LookupByPath(p); e != nil && rc.store.SavedOver(e.Inode, p) {
			names = append(names, m.new+p[len(m.old):])
		}
	}
	for p := range m.owned {
		names = append(names, m.new+p[len(m.old):])
	}
	return names
}

// ownedMoveWait bounds how long the end of a move waits for a local operation:
// a WRITE over a slow link takes up to 6 s.
const ownedMoveWait = 8 * time.Second

// endMoveAfterReading ends the move once the folders list all their files.
// Requests for them wait until then.
func (rc *RedisClient) endMoveAfterReading(m *subtreeMove, short []string) {
	defer rc.background.Done()
	end := time.Now().Add(ownedMoveWait)
	busy := func() bool {
		return slices.ContainsFunc(slices.Collect(maps.Keys(m.owned)), rc.store.ForegroundOwned)
	}
	for busy() && time.Now().Before(end) {
		select {
		case <-rc.stopCh:
			end = time.Now()
		case <-time.After(10 * time.Millisecond):
		}
	}
	for _, p := range short {
		rc.readUntilListed(p, end)
	}
	rc.lifecycleMu.Lock()
	rc.store.endMove(m)
	rc.lifecycleMu.Unlock()
}

// readUntilListed reads the folder of p until the mirror has the file, or the
// volume does not. A read that meets another publication brings nothing.
func (rc *RedisClient) readUntilListed(p string, end time.Time) {
	for try := 0; time.Now().Before(end) && rc.store.LookupByPath(p) == nil; try++ {
		at := rc.store.LookupByPath(path.Dir(p))
		if at == nil || syntheticInode(at.Inode) {
			return
		}
		if try > 0 {
			ctx, cancel := context.WithDeadline(context.Background(), end)
			inode, err := rc.childInode(ctx, at.Path, path.Base(p))
			cancel()
			if err == nil && inode == 0 {
				return
			}
			select {
			case <-rc.stopCh:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		err := rc.reconcileDir(at.Inode)
		if err != nil && !errors.Is(err, errScanPublicationInvalidated) && !errors.Is(err, ErrMirrorConflict) && !errors.Is(err, ErrBackendUnqualified) {
			jmlog.Info("folder rename by another client: a file is not listed yet", "file", p, "error", err.Error())
			rc.requeueDir(at.Inode)
			return
		}
	}
}
