package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"time"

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

// ChildInodes asks Redis which inodes the names in folder dir have now; 0 for
// a name that does not exist.
func (rc *RedisClient) ChildInodes(ctx context.Context, dir string, names ...string) ([]uint64, error) {
	parent := uint64(1)
	if dir != "." && dir != "" {
		e := rc.store.LookupByPath(dir)
		if e == nil || !e.IsDir || syntheticInode(e.Inode) {
			return nil, ErrMirrorConflict
		}
		parent = e.Inode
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
				out = append(out, movedAway{r.Inode, r.Path, to, r.IsDir})
			}
		}
	}
	return out, nil
}

// dropMovedRows deletes the rows e's inode left at its former names, inside
// the transaction that publishes e. A row that changed since, or that a local
// operation or a protected publication holds, stays.
func (s *Store) dropMovedRows(tx *sql.Tx, e *Entry, held replacementObservation) error {
	if e.span == nil {
		return nil
	}
	for _, p := range e.span.former {
		if held.protectsPath(p) || s.ForegroundOwned(p) {
			continue
		}
		var one int
		switch err := tx.QueryRow(`SELECT 1 FROM entries WHERE path=? AND inode=?`, p, int64(e.Inode)).Scan(&one); err {
		case nil:
			if err := deleteMirrorRow(tx, p, s.ftsDefer); err != nil {
				return err
			}
		case sql.ErrNoRows:
		default:
			return err
		}
	}
	return nil
}

// traceFormerNames marks what the entries' inodes leave behind at their former
// names and returns the folders among them. Only the volume's word counts: a
// file with a second link keeps both names, and so does one whose upload is
// still pending at the old name.
func (rc *RedisClient) traceFormerNames(entries []*Entry, attrs map[uint64][]byte) []movedAway {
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
		} else if decodeInodeNlink(attrs[m.inode]) > 1 || (guard != nil && guard(m.old)) {
			continue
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

// followMovedFolders moves the rows below the folders a folder read found at a
// new path. Only a folder whose own row the read has published moves.
func (rc *RedisClient) followMovedFolders(folders []movedAway) {
	for _, m := range folders {
		rc.lifecycleMu.Lock()
		rc.store.replacementObservationMu.Lock()
		if at := rc.store.LookupByPath(m.new); at != nil && at.Inode == m.inode {
			rc.startFolderMoveLocked(m.old, m.new, 0, false)
		}
		rc.store.replacementObservationMu.Unlock()
		rc.lifecycleMu.Unlock()
	}
}

// RereadFolder has the live push session read the folder name from Redis.
func (rc *RedisClient) RereadFolder(name string) {
	if name == "." || name == "" {
		rc.requeueDir(1)
	} else if e := rc.store.LookupByPath(name); e != nil && e.IsDir {
		rc.requeueDir(e.Inode)
	}
}
