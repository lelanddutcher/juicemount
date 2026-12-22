package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path"
	"slices"
	"strconv"
	"sync"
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
	if inode <= 1 || syntheticInode(inode) {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.savedMu.Lock()
	defer s.savedMu.Unlock()
	e := s.inodeCache[inode]
	if e == nil || e.Path == name {
		return false
	}
	at := s.pathCache[e.Path] // e itself, or the file that took its name
	if at == nil || at.IsDir {
		delete(s.savedOver, inode)
		return false
	}
	if s.savedOver[inode] == at.Path {
		return true
	}
	if at.Inode != inode {
		return false // the name has another file now, and it is not our save
	}
	if at.LocalOnly || s.savePending(at.Path) {
		s.savedOver[inode] = at.Path
		return true
	}
	return s.ForegroundOwned(at.Path) // only until the operation ends
}

// yieldInode gives e a temporary inode when a save of this client holds the
// one the volume reports. A name that has one already keeps it. The row of a
// save that waits stays marked as such: a folder read that began before the save
// brings the former version.
func (s *Store) yieldInode(e *Entry) {
	if at := s.lookupByPathRAM(e.Path); at != nil && at.LocalOnly && !e.IsDir && s.savePending(e.Path) {
		e.LocalOnly = true
	}
	if !e.IsDir && (s.saveHolds(e.Inode, e.Path) || (s.hasTemporaryInode(e.Path) && s.linkHolds(e.Inode, e.Path))) {
		e.Inode = s.temporaryInodeOf(e.Path)
	}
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

// YieldInode is yieldInode for a row the mount brought, with its link count.
func (s *Store) YieldInode(e *Entry, links uint64) {
	if s.yieldInode(e); links > 1 && !e.IsDir && s.linkHolds(e.Inode, e.Path) {
		e.Inode = s.temporaryInodeOf(e.Path)
	}
}

func (s *Store) temporaryInodeOf(name string) uint64 {
	if at := s.lookupByPathRAM(name); at != nil && syntheticInode(at.Inode) {
		return at.Inode
	}
	return NewSyntheticInode()
}

func (s *Store) savePending(name string) bool {
	p := s.spoolPending.Load()
	return p != nil && (*p)(name)
}

// saveAtOrBelow reports a save that waits at p, or below it if it is a folder.
func (rc *RedisClient) saveAtOrBelow(p string, isDir bool) bool {
	if rc.store.savePending(p) {
		return true
	}
	if !isDir || rc.store.spoolPending.Load() == nil {
		return false
	}
	left, err := rc.collectSubtreeEntries(p)
	return err == nil && slices.ContainsFunc(left, func(e *Entry) bool { return rc.store.savePending(e.Path) })
}

// leftoverMove is a folder rename that left rows at the old path: uploads that
// wait, or files a local operation had in hand. keepFoldersOf gave them
// stand-in folders, which nothing on the volume answers to. Once the local work
// is done, what is left goes. It is stored, because the rows are too.
type leftoverMove struct {
	Old      string   `json:"old"`
	Inode    uint64   `json:"inode"` // the renamed folder
	StandIns []string `json:"stand_ins"`
}

// standIn runs before the folder old gets its new name here. It keeps a folder
// at old, and below it, for every save and running operation of this client, so
// that these are listed at every moment. The real folders go to the new name.
// The caller holds lifecycleMu and replacementObservationMu.
func (rc *RedisClient) standIn(old, new string, inode uint64) bool {
	rows, err := scanEntries(rc.store.db.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<? AND local_only=1`, old+"/", old+"0"))
	if err != nil {
		return false // keepFoldersOf does it once the rows have moved
	}
	want := make(map[string]struct{})
	for _, e := range rows {
		if (e.IsDir && syntheticInode(e.Inode)) || rc.store.savePending(e.Path) || rc.store.ForegroundOwned(e.Path) {
			for d := path.Dir(e.Path); pathWithin(d, old); d = path.Dir(d) {
				want[d] = struct{}{}
			}
		}
	}
	var made []string
	for _, d := range slices.Sorted(maps.Keys(want)) {
		at := rc.store.LookupByPath(d)
		if at == nil || !at.IsDir || syntheticInode(at.Inode) {
			continue
		}
		e := MakeEntry(d, true, 0, time.Now(), NewSyntheticInode())
		e.LocalOnly = true
		if err := rc.store.Insert(e); err != nil {
			break
		}
		made = append(made, d)
		if d != old { // second: a name that loses its inode is dropped
			n := MakeEntry(new+d[len(old):], true, at.Size, at.Mtime, at.Inode)
			n.Mode = at.Mode
			if err := rc.store.Insert(n); err != nil {
				break
			}
		}
	}
	if len(made) > 0 {
		rc.publicationGeneration++
		rc.keepLeftover(leftoverMove{Old: old, Inode: inode, StandIns: made})
	}
	return slices.Contains(made, old)
}

const metaKeyLeftoverMoves = "peer_move_leftovers"

type leftoverMoves struct {
	mu     sync.Mutex
	list   []leftoverMove
	loaded bool
	armed  bool
}

func (rc *RedisClient) keepLeftover(m leftoverMove) {
	l := &rc.leftovers
	l.mu.Lock()
	defer l.mu.Unlock()
	rc.loadLeftoversLocked()
	for i := range l.list {
		if l.list[i].Old == m.Old {
			m.StandIns = append(m.StandIns, l.list[i].StandIns...)
			l.list = append(l.list[:i], l.list[i+1:]...)
			break
		}
	}
	slices.Sort(m.StandIns)
	l.list = append(l.list, m)
	rc.saveLeftoversLocked()
	rc.armLeftoversLocked()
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
	if rc.folderMoves.busy(m.Old) {
		return false
	}
	done, above := true, ""
	for _, d := range m.StandIns { // sorted: a folder comes before its contents
		at := rc.store.LookupByPath(d)
		if at == nil || !at.LocalOnly || !syntheticInode(at.Inode) || (above != "" && pathWithin(d, above)) {
			continue // gone, or a folder of the volume, or part of the one above
		}
		above = d
		done = rc.settleStandIn(m, d) && done
	}
	return done
}

func (rc *RedisClient) settleStandIn(m leftoverMove, dir string) bool {
	// The upload made the folder on the volume again: then it stays.
	inode, err := rc.childInode(path.Dir(dir), path.Base(dir))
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
	left, err := rc.collectSubtreeEntries(dir)
	if err != nil {
		return false
	}
	// What the volume has goes where the folder went, and the handles with it.
	folder := rc.store.ownerOf(m.Inode)
	gone := []string{dir}
	for _, e := range left {
		if !e.LocalOnly && !syntheticInode(e.Inode) && !rc.localWork(e.Path) && folder != nil && folder.IsDir && folder.Path != m.Old {
			n := MakeEntry(folder.Path+e.Path[len(m.Old):], e.IsDir, e.Size, e.Mtime, e.Inode)
			n.Mode = e.Mode
			// Not InsertFromFeed: a temporary inode this name has must yield.
			if rc.store.ForegroundOwned(n.Path) || rc.store.Insert(n) != nil {
				return false
			}
			if rc.store.Delete(e.Path) != nil {
				return false
			}
			continue
		}
		gone = append(gone, e.Path)
	}
	if rc.localWorkBelow(m, dir) {
		return false
	}
	if err := rc.store.DeletePaths(gone); err != nil {
		jmlog.Warn("folder rename: rows below the old name not removed", "old", dir, "error", err.Error())
		return false
	}
	rc.publicationGeneration++
	rc.store.NotifyPathInvalidated(dir, true)
	rc.store.NoteDirectoryChanged(path.Dir(dir))
	rc.requeueDir(m.Inode)
	jmlog.Info("folder rename by another client: the old name is gone here too", "old", dir, "rows", len(gone))
	return true
}

func (rc *RedisClient) localWork(p string) bool {
	return rc.store.ForegroundOwned(p) || rc.store.savePending(p)
}

// localWorkBelow reports that this client still has a save, an operation or a
// new folder of its own at or below dir.
func (rc *RedisClient) localWorkBelow(m leftoverMove, dir string) bool {
	left, err := rc.collectSubtreeEntries(dir)
	if err != nil {
		return true
	}
	if rc.localWork(dir) {
		return true
	}
	for _, e := range left {
		if rc.store.spoolPending.Load() == nil && e.LocalOnly && !e.IsDir {
			return true // the start has not reached the saves yet
		}
		if rc.localWork(e.Path) || (e.IsDir && e.LocalOnly && syntheticInode(e.Inode) && !slices.Contains(m.StandIns, e.Path)) {
			return true
		}
	}
	return false
}

// childInode asks Redis which inode folder dir has at name; 0 for none.
func (rc *RedisClient) childInode(dir, name string) (uint64, error) {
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
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
