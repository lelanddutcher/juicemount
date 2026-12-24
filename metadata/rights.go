package metadata

import (
	"context"
	"io/fs"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// rights.go: the rights (the mode) that a file and a folder have on the volume.
//
// WHY. The mirror gave every file 0644 and every folder 0755, whatever the volume
// had. A file that a teammate made read-only looked writable here, an app wrote to
// it, and only the user number of the owner, which differs by chance, kept the
// write from the volume. The user number decides nothing any more (juicefs patch
// 0049), so the rights must be the real ones.
//
// WHERE THEY COME FROM. The attributes that the mirror reads anyway: a folder read
// (keyspace.go) and the attr push (keyspace_attr.go). The full SCAN and the events
// of other Macs do not carry them: these keep what a row has. (The script of the
// SCAN is on the server's list of allowed scripts, so it must stay as it is.) For
// a row that got no rights in this session, the first client that asks what it may
// do with the file starts a question to Redis: about 100 bytes, in the background.
//
// WHAT WINS. A row that changed since the question, one that a local operation has
// in hand and one that shows a save which waits here keep their mode. So does a
// folder whose new rights wait for the uploads into it (folder_rights.go).

// withRights is mode with the rights of attr (meta.Attr.Marshal: flags, then type
// and mode in two bytes). A symbolic link has none of its own. No rights at all
// are taken for "not known": a file is never locked for everybody by mistake.
func withRights(mode fs.FileMode, attr []byte) fs.FileMode {
	if len(attr) < 59 || mode&fs.ModeSymlink != 0 {
		return mode
	}
	perm := fs.FileMode(uint16(attr[1])<<8|uint16(attr[2])) & fs.ModePerm
	if perm == 0 {
		return mode
	}
	return mode&^fs.ModePerm | perm
}

// keepRights is mode with the rights of a row that is known already.
func keepRights(mode fs.FileMode, row *Entry) fs.FileMode {
	if row == nil || row.Mode.Type() != mode.Type() || row.Mode.Perm() == 0 {
		return mode
	}
	return mode&^fs.ModePerm | row.Mode.Perm()
}

// seenRights is what the volume has for a row, and the row when it was asked.
type seenRights struct {
	from  MirrorToken
	path  string
	inode uint64
	mode  fs.FileMode
}

// sawRights appends to seen if attr has other rights than row e.
func sawRights(seen []seenRights, e *Entry, attr []byte) []seenRights {
	if mode := withRights(e.Mode, attr); mode != e.Mode && !strings.HasPrefix(e.Name, "._") {
		seen = append(seen, seenRights{e.Version, e.Path, e.Inode, mode})
	}
	return seen
}

// takeRights gives the rows the rights that the volume has.
func (rc *RedisClient) takeRights(seen []seenRights) {
	kept := seen[:0]
	for _, r := range seen {
		if !rc.unsentRow(r.path) {
			kept = append(kept, r)
		}
	}
	for start := 0; start < len(kept); start += 500 {
		if err := rc.store.takeRights(kept[start:min(start+500, len(kept))]); err != nil {
			jmlog.Warn("the rights of files were not taken over", "files", len(kept)-start, "error", err.Error())
			return
		}
	}
}

func (s *Store) takeRights(seen []seenRights) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.RLock()
	kept := make([]seenRights, 0, len(seen))
	for _, r := range seen {
		e := s.pathCache[r.path]
		if e != nil && e.Version == r.from && e.Inode == r.inode && !e.LocalOnly && e.Mode != r.mode && !s.ForegroundOwned(r.path) && !s.folderRightsWait(r.inode) {
			kept = append(kept, r)
		}
	}
	s.mu.RUnlock()
	if len(kept) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	for _, r := range kept {
		if _, err = tx.Exec(`UPDATE entries SET mode = ? WHERE path = ?`, uint32(r.mode), r.path); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range kept {
		if e := s.pathCache[r.path]; e != nil {
			e.Mode = r.mode
			e.ResetGetAttrCache()
			if !e.Version.IsZero() {
				e.Version.Revision++
			}
		}
	}
	return nil
}

func (s *Store) folderRightsWait(inode uint64) bool {
	_, waits := s.WaitingFolderRights(inode)
	return waits
}

// rightsQuestions are the files whose rights a client wants to know.
type rightsQuestions struct {
	mu    sync.Mutex
	asked map[uint64]struct{} // since the feed began: it brings later changes
	next  []uint64
	busy  bool
}

const (
	rightsGather   = 20 * time.Millisecond // a client asks for many files at once
	rightsBatch    = 500
	maxRightsAsked = 500000
)

// AskRights has the rights of inode read from the volume, once per session of the
// feed. It returns at once.
func (rc *RedisClient) AskRights(inode uint64) {
	if inode == 0 || syntheticInode(inode) {
		return
	}
	q := &rc.rights
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, done := q.asked[inode]; done {
		return
	}
	if q.asked == nil || len(q.asked) >= maxRightsAsked {
		q.asked = make(map[uint64]struct{})
	}
	q.asked[inode] = struct{}{}
	q.next = append(q.next, inode)
	if q.busy {
		return
	}
	rc.attrRetryMu.Lock()
	defer rc.attrRetryMu.Unlock()
	if rc.attrRetryStopped {
		return
	}
	q.busy = true
	rc.attrRetryWG.Add(1)
	go rc.answerRights()
}

// forgetRights: changes may have been missed, so everything is asked again when a
// client wants to know.
func (rc *RedisClient) forgetRights() {
	rc.rights.mu.Lock()
	rc.rights.asked = nil
	rc.rights.mu.Unlock()
}

func (rc *RedisClient) answerRights() {
	defer rc.attrRetryWG.Done()
	q := &rc.rights
	for {
		stopped := false
		select {
		case <-rc.stopCh:
			stopped = true
		case <-time.After(rightsGather):
		}
		q.mu.Lock()
		batch := q.next[:min(len(q.next), rightsBatch)]
		q.next = q.next[len(batch):]
		if len(batch) == 0 || stopped {
			q.busy, q.next = false, nil
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := rc.readRights(ctx, batch)
		cancel()
		if err != nil { // offline, for example: the next question asks again
			q.mu.Lock()
			for _, inode := range batch {
				delete(q.asked, inode)
			}
			q.mu.Unlock()
		}
	}
}

// readRights asks Redis for the rights of these files and folders.
func (rc *RedisClient) readRights(ctx context.Context, inodes []uint64) error {
	backend := rc.scanToken().backend
	var rows []*Entry
	var keys []string
	for _, inode := range inodes {
		if e := rc.store.LookupByInode(inode); e != nil && e.Inode == inode && !e.LocalOnly {
			rows, keys = append(rows, e), append(keys, "i"+strconv.FormatUint(inode, 10))
		}
	}
	if len(rows) == 0 {
		return nil
	}
	vals, err := rc.redisDB().MGet(ctx, keys...).Result()
	if err != nil {
		return err
	}
	if len(vals) != len(rows) || rc.scanToken().backend != backend {
		return ErrMirrorConflict
	}
	var seen []seenRights
	for i, v := range vals {
		if attr, ok := v.(string); ok {
			seen = sawRights(seen, rows[i], []byte(attr))
		}
	}
	rc.takeRights(seen)
	return nil
}
