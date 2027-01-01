package metadata

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// FORMER NAMES. A client that sends no events (a Linux mount, the farm) renames
// a file or folder, or the mount shows a name for a moment after it is gone.
// The inode tells: the mirror holds it at another name. Redis settles which
// name is the present one, and what stayed at the former one goes.

// InodeLeft reports that inode held name in this mirror and lost it: to
// another file that took the name, or by a delete.
func (s *Store) InodeLeft(inode uint64, name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e := s.inodeCache[inode]; e != nil && e.Inode != inode && e.Path == name {
		return true
	}
	rec, ok := s.recentlyEvicted[inode]
	return ok && rec.Path == name && time.Now().Before(rec.ExpiresAt)
}

// HeldElsewhere reports that this mirror has seen inode leave name: it is at
// another path now, or gone. A mount that still shows it there can be behind.
func (s *Store) HeldElsewhere(inode uint64, name string) bool {
	owner := s.ownerOf(inode)
	return (owner != nil && owner.Path != name) || s.InodeLeft(inode, name)
}

// ErrNoFolder: the mirror has no row for the folder. After a folder rename that
// is the former name, and only a mount that is behind still shows files there.
var ErrNoFolder = errors.New("the mirror does not hold the folder")

// juicefsTrash is the first inode of the volume's trash: a file whose parent is
// past it was deleted.
const juicefsTrash = 0x7FFFFFFF10000000

// OnVolume asks Redis whether the file or folder with this inode still exists,
// whatever its name is now, and in which folder: 0 for a file with several
// links, which has more than one.
func (rc *RedisClient) OnVolume(ctx context.Context, inode uint64) (exists bool, parent uint64, err error) {
	key := "i" + strconv.FormatUint(inode, 10)
	var raw []byte
	if fn := rc.testReadAttrs; fn != nil {
		vals, ferr := fn([]string{key})
		if err = ferr; err == nil {
			attr, there := vals[0].(string)
			if raw = []byte(attr); !there {
				err = redis.Nil // the key is gone, as from GET
			}
		}
	} else {
		raw, err = rc.redisDB().Get(ctx, key).Bytes()
	}
	if errors.Is(err, redis.Nil) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	if len(raw) < 71 {
		return false, 0, ErrMirrorConflict
	}
	parent = be64(raw, 63) // meta.Attr.Marshal
	exists = decodeInodeNlink(raw) > 0 && parent < juicefsTrash
	if exists && parent == 0 { // hard links: every one of them can be in the trash
		st, serr := rc.InodeState(ctx, inode)
		if serr != nil {
			return false, 0, serr
		}
		exists = st.Exists && st.Nlink > 0 && st.TrashDir == 0
	}
	return exists, parent, nil
}

// InodeState describes an inode as Redis stores it at this moment. TrashDir is
// non-zero (> juicefsTrash) only when the file is in an hourly trash directory
// and has no live link outside the trash. TrashDirs lists every hourly trash
// directory holding the inode (descending) when a hard-linked file spans
// multiple trash hours with no live link.
type InodeState struct {
	Exists    bool
	Regular   bool
	Parent    uint64
	TrashDir  uint64
	TrashDirs []uint64
	Nlink     uint64
	Size      int64
	MtimeNs   int64
	CtimeNs   int64
}

// InodeState reads the raw Redis attributes of inode directly, without caches.
// For a hard-linked inode (Parent == 0), it also inspects p<inode> so a file
// that still has a live link outside the trash reports TrashDir == 0.
func (rc *RedisClient) InodeState(ctx context.Context, inode uint64) (InodeState, error) {
	if rc == nil {
		return InodeState{}, errors.New("no connection to the metadata server")
	}
	key := "i" + strconv.FormatUint(inode, 10)
	var raw []byte
	var err error
	if fn := rc.testReadAttrs; fn != nil {
		vals, ferr := fn([]string{key})
		if err = ferr; err == nil {
			attr, there := vals[0].(string)
			if raw = []byte(attr); !there {
				err = redis.Nil
			}
		}
	} else {
		db := rc.redisDB()
		if db == nil {
			return InodeState{}, errors.New("no connection to the metadata server")
		}
		raw, err = db.Get(ctx, key).Bytes()
	}
	if errors.Is(err, redis.Nil) {
		return InodeState{Exists: false}, nil
	}
	if err != nil {
		return InodeState{}, err
	}
	if len(raw) < 71 {
		return InodeState{}, ErrMirrorConflict
	}
	mtime, size, ok := decodeInodeAttrTime(raw)
	ctime, okC := decodeInodeAttrCtime(raw)
	if !ok || !okC {
		return InodeState{}, ErrMirrorConflict
	}
	const typeFile = 1 // meta.TypeFile
	parent := be64(raw, 63)
	st := InodeState{
		Exists:  true,
		Regular: raw[1]>>4 == typeFile,
		Parent:  parent,
		Nlink:   decodeInodeNlink(raw),
		Size:    size,
		MtimeNs: mtime.UnixNano(),
		CtimeNs: ctime.UnixNano(),
	}
	if parent > juicefsTrash {
		st.TrashDir = parent
	} else if parent == 0 && st.Regular {
		if db := rc.redisDB(); db != nil {
			parents, perr := db.HGetAll(ctx, "p"+strconv.FormatUint(inode, 10)).Result()
			if perr != nil {
				return InodeState{}, perr
			}
			var trashDirs []uint64
			hasLive := false
			for k, v := range parents {
				cnt, cerr := strconv.ParseInt(v, 10, 64)
				if cerr != nil || cnt <= 0 {
					continue
				}
				p, perr := strconv.ParseUint(k, 10, 64)
				if perr != nil {
					continue
				}
				if p > juicefsTrash {
					trashDirs = append(trashDirs, p)
				} else if p > 0 {
					hasLive = true
				}
			}
			if !hasLive && len(trashDirs) > 0 {
				slices.SortFunc(trashDirs, func(a, b uint64) int {
					if a > b {
						return -1
					}
					if a < b {
						return 1
					}
					return 0
				})
				st.TrashDir = trashDirs[0]
				if len(trashDirs) > 1 {
					st.TrashDirs = trashDirs
				}
			}
		}
	}
	return st, nil
}

// FileNow is a file as Redis has it at this moment. No cache is in between.
type FileNow struct {
	Inode            uint64
	Mode             uint32 // the permission bits
	Nlink            uint64
	Regular          bool
	Size             int64
	MtimeNs, CtimeNs int64
	// Owner is the number of the owner in the volume. The macFUSE mount shows
	// every file as this Mac's user's (juicefs patch 0049).
	Owner uint32
}

// FileAt asks Redis which file folder has at name, and for its attributes.
// expect is the inode that the caller takes it for: when that is right, the
// answer takes one round trip, and two when not. os.ErrNotExist: no such name.
// ErrMirrorConflict: an answer that says nothing about a file.
func (rc *RedisClient) FileAt(ctx context.Context, folder uint64, name string, expect uint64) (FileNow, error) {
	db := rc.redisDB()
	if db == nil {
		return FileNow{}, errors.New("no connection to the metadata server")
	}
	pipe := db.Pipeline()
	child := pipe.HGet(ctx, "d"+strconv.FormatUint(folder, 10), name)
	attr := pipe.Get(ctx, "i"+strconv.FormatUint(expect, 10))
	var reply redis.Error
	if _, err := pipe.Exec(ctx); err != nil && (!errors.As(err, &reply) || (child.Err() == nil && attr.Err() == nil)) {
		return FileNow{}, err // no answer, or a refused login: the commands' own errors do not say it
	}
	val, err := child.Bytes()
	if errors.Is(err, redis.Nil) {
		return FileNow{}, os.ErrNotExist
	} else if err != nil {
		return FileNow{}, err
	}
	if len(val) != 9 {
		return FileNow{}, ErrMirrorConflict
	}
	inode := be64(val, 1) // decodeDirChild has the low 32 bits only
	raw, err := attr.Bytes()
	if inode != expect {
		raw, err = db.Get(ctx, "i"+strconv.FormatUint(inode, 10)).Bytes()
	}
	if errors.Is(err, redis.Nil) {
		return FileNow{}, ErrMirrorConflict // a name without a file, or deleted since
	} else if err != nil {
		return FileNow{}, err
	}
	mtime, size, ok := decodeInodeAttrTime(raw)
	ctime, okC := decodeInodeAttrCtime(raw)
	if !ok || !okC {
		return FileNow{}, ErrMirrorConflict
	}
	const typeFile = 1 // meta.TypeFile, the upper 4 bits of the mode
	return FileNow{Inode: inode, Regular: raw[1]>>4 == typeFile, Size: size, MtimeNs: mtime.UnixNano(), CtimeNs: ctime.UnixNano(),
		Mode: uint32(raw[1]&0xf)<<8 | uint32(raw[2]), Owner: binary.BigEndian.Uint32(raw[3:7]), Nlink: decodeInodeNlink(raw)}, nil // meta.Attr.Marshal
}

// FileAttrs returns the extended attributes of the file inode.
func (rc *RedisClient) FileAttrs(ctx context.Context, inode uint64) (map[string][]byte, error) {
	db := rc.redisDB()
	if db == nil {
		return nil, errors.New("no connection to the metadata server")
	}
	have, err := db.HGetAll(ctx, "x"+strconv.FormatUint(inode, 10)).Result()
	if err != nil {
		return nil, err
	}
	attrs := make(map[string][]byte, len(have))
	for name, value := range have {
		attrs[name] = []byte(value)
	}
	return attrs, nil
}

// IsRefusal reports whether err is Redis's own error reply, and one that waiting
// does not end: no permission, for example. While Redis starts or the proxy does
// not reach it, their error replies mean "not now".
func IsRefusal(err error) bool {
	var reply redis.Error
	return errors.As(err, &reply) && !redis.IsLoadingError(err) && !redis.IsMasterDownError(err) &&
		!redis.IsClusterDownError(err) && !redis.IsTryAgainError(err) && !redis.IsMaxClientsError(err) &&
		!redis.HasErrorPrefix(err, "BUSY") && !redis.HasErrorPrefix(err, "proxy: metadata server unavailable")
}

// FolderInode is the inode that this mirror has for folder dir.
func (rc *RedisClient) FolderInode(dir string) (uint64, error) {
	if dir == "." || dir == "" {
		return 1, nil
	}
	e := rc.store.LookupByPath(dir)
	if e == nil {
		return 0, ErrNoFolder
	}
	if !e.IsDir || syntheticInode(e.Inode) {
		return 0, ErrMirrorConflict
	}
	return e.Inode, nil
}

// RereadFile has the live push session read the folders that can hold the file:
// the ones the volume names, and the one this mirror had it in. When these are
// one folder, it is a folder above that has another name.
func (rc *RedisClient) RereadFile(ctx context.Context, inode, parent uint64, name string) {
	if d := rc.store.LookupByPath(path.Dir(name)); parent != 0 && d != nil && d.Inode == parent {
		rc.rereadAbove(ctx, d)
		return
	}
	if parent != 0 {
		rc.readDirNow(parent)
	} else if links, err := rc.redisDB().HKeys(ctx, "p"+strconv.FormatUint(inode, 10)).Result(); err == nil {
		for _, l := range links {
			if p, err := strconv.ParseUint(l, 10, 64); err == nil {
				rc.readDirNow(p)
			}
		}
	}
	if name != "" {
		rc.RereadFolder(path.Dir(name))
	}
}

// rereadAbove finds the folder at or above d that is not under its name any more,
// and has the folder read that lists it there. None: d itself is read.
func (rc *RedisClient) rereadAbove(ctx context.Context, d *Entry) {
	for e := d; e != nil && e.Path != "."; e = rc.store.LookupByPath(path.Dir(e.Path)) {
		now, err := rc.childInode(ctx, path.Dir(e.Path), path.Base(e.Path))
		if err != nil {
			break
		}
		if now == e.Inode {
			continue
		}
		rc.RereadFolder(path.Dir(e.Path))
		if rc.redisDB() != nil {
			if there, parent, err := rc.OnVolume(ctx, e.Inode); err == nil && there {
				rc.readDirNow(parent)
			}
		}
		return
	}
	rc.readDirNow(d.Inode)
}

// readDirNow is requeueDir for a folder that a request waits for.
func (rc *RedisClient) readDirNow(inode uint64) bool {
	if fn := rc.keyspaceUrgent.Load(); fn != nil && inode != 0 && !syntheticInode(inode) {
		(*fn)(inode)
		return true
	}
	return rc.requeueDir(inode)
}

// ChildInodes asks Redis which inodes the names in folder dir have now; 0 for
// a name that does not exist.
func (rc *RedisClient) ChildInodes(ctx context.Context, dir string, names ...string) ([]uint64, error) {
	parent, err := rc.FolderInode(dir)
	if err != nil {
		return nil, err
	}
	vals, err := rc.redisDB().HMGet(ctx, "d"+strconv.FormatUint(parent, 10), names...).Result()
	if err != nil {
		return nil, err
	}
	out := make([]uint64, len(names))
	for i, v := range vals {
		if s, ok := v.(string); ok {
			if out[i], _, ok = decodeDirChild([]byte(s)); !ok {
				return nil, ErrMirrorConflict
			}
		}
	}
	return out, nil
}

// movedAway is a mirror row at another path than the one Redis lists for its
// inode.
type movedAway struct {
	inode    uint64
	old, new string
	isDir    bool
	move     *subtreeMove // announced
	former   []*Entry     // of standIn
	own      bool         // this client is renaming it
}

// findMoved returns the other rows of the entries' inodes, from SQLite: the
// RAM mirror keeps one path per inode and may have evicted the row.
func (s *Store) findMoved(entries []*Entry) ([]movedAway, error) {
	var out []movedAway
	for start := 0; start < len(entries); start += 500 {
		at := make(map[uint64]string, 500)
		inodes := make([]int64, 0, 500)
		for _, e := range entries[start:min(start+500, len(entries))] {
			at[e.Inode] = e.Path
			inodes = append(inodes, int64(e.Inode))
		}
		list, err := json.Marshal(inodes)
		if err != nil {
			return nil, err
		}
		rows, err := scanEntries(s.db.Query(`SELECT `+serveColumns+` FROM entries
 WHERE inode IN (SELECT value FROM json_each(?))`, string(list)))
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			if to := at[r.Inode]; to != r.Path {
				out = append(out, movedAway{inode: r.Inode, old: r.Path, new: to, isDir: r.IsDir})
			}
		}
	}
	return out, nil
}

// dropMovedRows deletes the rows e's inode left at its former names, inside
// the transaction that publishes e. A row that changed since, or that a local
// operation or a protected publication holds, stays. Returns the paths deleted.
func (s *Store) dropMovedRows(tx *sql.Tx, e *Entry, held replacementObservation) ([]string, error) {
	if e.span == nil {
		return nil, nil
	}
	var dropped []string
	for _, p := range e.span.former {
		if held.protectsPath(p) || s.ForegroundOwned(p) {
			continue
		}
		var one int
		switch err := tx.QueryRow(`SELECT 1 FROM entries WHERE path=? AND inode=?`, p, int64(e.Inode)).Scan(&one); err {
		case nil:
			if err := deleteMirrorRow(tx, p, s.ftsDefer); err != nil {
				return dropped, err
			}
			dropped = append(dropped, p)
		case sql.ErrNoRows:
		default:
			return dropped, err
		}
	}
	return dropped, nil
}

// traceFormerNames marks what the entries' inodes leave behind at their former
// names and returns the folders among them. Only the volume's word counts: a
// file with a second link keeps both names, and so does one whose upload is
// still pending at the old name.
func (rc *RedisClient) traceFormerNames(entries []*Entry, attrs map[uint64][]byte, links map[string]uint64) []movedAway {
	fresh := make([]*Entry, 0, len(entries))
	byInode := make(map[uint64]*Entry, len(entries))
	for _, e := range entries {
		// A row the mount or an event brought has no nanoseconds yet: what its
		// inode left behind was not looked for.
		if at := rc.store.LookupByPath(e.Path); at == nil || at.Inode != e.Inode || !at.MtimeNsecKnown {
			fresh = append(fresh, e)
			byInode[e.Inode] = e
		}
	}
	moved, err := rc.store.findMoved(fresh)
	if err != nil {
		jmlog.Warn("metadata keyspace push: former names not read", "error", err.Error())
		return nil
	}
	guard := rc.loadSpoolGuard()
	var folders []movedAway
	for _, m := range moved {
		e := byInode[m.inode]
		if e == nil || e.span == nil || m.isDir != e.IsDir {
			continue
		}
		if m.isDir {
			folders = append(folders, m)
		} else if guard != nil && guard(m.old) {
			continue
		} else if decodeInodeNlink(attrs[m.inode]) > 1 && (path.Dir(m.old) != path.Dir(e.Path) || links[m.old] == m.inode) {
			continue // another link of the file, or one in a folder this read did not see
		}
		e.span.former = append(e.span.former, m.old)
	}
	return folders
}

// decodeInodeNlink is the link count of a juicefs attr (meta.Attr.Marshal: 32
// bits at byte 47).
func decodeInodeNlink(attr []byte) uint64 {
	if len(attr) < 59 {
		return 0
	}
	return be32(attr, 47)
}

// announceMovedFolders makes requests wait for the folders a folder read found
// at a new path, before the read publishes that path. followMovedFolders ends
// the wait. A save below a folder stays listed. A folder that this client itself
// is renaming is not touched: that rename has the version of its row in hand and
// moves its rows. It looks for an announced move first (nfs observeRename), and
// this looks for a rename after it announced one. token is the read's; it does not
// expire by what is done here. Returns how many stand-in inserts touched storeParent.
func (rc *RedisClient) announceMovedFolders(folders []movedAway, token *scanBaselineToken, storeParent string) int {
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	rc.store.replacementObservationMu.Lock()
	defer rc.store.replacementObservationMu.Unlock()
	if !rc.scanTokenValidLocked(*token) {
		return 0 // the read fails, and is made again
	}
	inParent := 0
	for i, m := range folders {
		folders[i].move = rc.announceFolderMoveLocked(m.old, m.new, 0)
		if folders[i].own = rc.store.ForegroundOwned(m.old) || rc.store.ForegroundOwned(m.new); folders[i].own {
			if folders[i].move != nil {
				rc.store.endMove(folders[i].move)
			}
			continue
		}
		folders[i].former = rc.standIn(m.old, m.new, m.inode)
		for _, was := range folders[i].former {
			if parentKeyOf(was.Path) == storeParent {
				inParent++
			}
		}
	}
	token.publication = rc.publicationGeneration
	return inParent
}

// followMovedFolders moves the rows below the folders. Only a folder whose own
// row the read has published moves.
func (rc *RedisClient) followMovedFolders(folders []movedAway) {
	for _, m := range folders {
		if m.own {
			continue
		}
		rc.lifecycleMu.Lock()
		rc.store.replacementObservationMu.Lock()
		if at := rc.store.LookupByPath(m.new); at != nil && at.Inode == m.inode {
			if m.move == nil {
				m.move = rc.announceFolderMoveLocked(m.old, m.new, 0)
			}
			rc.startFolderMoveLocked(m.move, false)
		} else if m.move != nil {
			rc.undoStandIn(m.old, m.new, m.former)
			rc.store.endMove(m.move)
		}
		rc.store.replacementObservationMu.Unlock()
		rc.lifecycleMu.Unlock()
	}
}

// RereadFolder has the live push session read the folder name from Redis, now. It
// does not wait, and reports false when there is no session or no such folder.
func (rc *RedisClient) RereadFolder(name string) bool {
	if name == "." || name == "" {
		return rc.readDirNow(1)
	}
	e := rc.store.LookupByPath(name)
	return e != nil && e.IsDir && rc.readDirNow(e.Inode)
}

// movedElsewhere takes the folders out of candidates that left the folder dir
// for another one of the mirror, and has that one read. It finds the rows below
// them in their place and moves them; deleted here, they would be missing from
// the folder's new name until all of them were read again.
func (rc *RedisClient) movedElsewhere(dir string, candidates []string, entries map[string]*Entry, below map[string][]*Entry) (gone []string, moved bool) {
	if rc.redisDB() == nil && rc.testReadAttrs == nil {
		return candidates, false
	}
	from := uint64(1)
	if e := rc.store.LookupByPath(dir); e != nil {
		from = e.Inode
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, p := range candidates {
		if e := entries[p]; e.IsDir && !syntheticInode(e.Inode) && len(below[p]) > 0 {
			there, parent, err := rc.OnVolume(ctx, e.Inode)
			if err == nil && there && parent != from && (parent == 1 || rc.store.LookupByInode(parent) != nil) {
				rc.readDirNow(parent)
				moved = true
				continue
			}
		}
		gone = append(gone, p)
	}
	return gone, moved
}
