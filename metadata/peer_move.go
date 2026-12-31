package metadata

import (
	"database/sql"
	"encoding/json"
	"math/rand/v2"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// FOLDER RENAMES MADE BY ANOTHER CLIENT.
//
// A folder rename changes one directory entry on the volume but the path of
// every mirror row below it. The rows move here in bounded chunks: the event
// loop and foreground operations run between two chunks, so a folder of any
// size never holds them for longer than one chunk.
//
//   - The move is announced first, before the folder has its new name here, so
//     that no request finds the folder without its files.
//   - The folder's own row moves next. A folder read (reconcileDir) must not
//     find the old name still listed and prune the rows that have not moved.
//   - While a move runs, a feed event that names a path in either tree waits
//     behind it, in arrival order (folderMoves). Applied early, a delete would
//     miss its row and the move would bring the row back.
//   - A request below either name waits for the move (AwaitSubtreeMove), and
//     is told to come back when it takes long. It never sees half a folder. A
//     request for one file waits only until that file's own row has moved.
//   - Rows of local uploads stay at the old path until each upload begins: it
//     finds the folder by its number and takes the save along
//     (save_folder.go). Their folders stay too, until the local work is done
//     (saved_names.go).

const (
	// moveChunk is how many rows move in one transaction, with the event lock
	// held. It does not follow the time a chunk takes: on a slow disk that is
	// the commit, and smaller chunks would only mean more commits.
	moveChunk = 500
	// moveSyncRows is how many rows may move on the caller's goroutine. An
	// ordinary folder moves whole within it.
	moveSyncRows = 1000
	// recentMoveTTL bounds how late an event that still names the old path is
	// recognized (redirectLateEvent).
	recentMoveTTL = time.Minute
	recentMoveMax = 256
	// deferredEventMax bounds the events held behind a move. Past it the
	// remaining ones are dropped and a full SCAN is owed instead.
	deferredEventMax = 50000
)

// WaitKind says which of the server's slots a request holds while it waits.
type WaitKind int

const (
	WaitName   WaitKind = iota // looks at names and attributes
	WaitRead                   // READ
	WaitWrite                  // WRITE
	WaitChange                 // any other change
	waitKinds
)

// moveWaiterMax bounds the requests of a kind that wait for moves at one time:
// a quarter of the slots the server has for the kind (internal/nfs/server.go).
// The next one is told to come back, so that the others get through.
var moveWaiterMax = [waitKinds]int32{32, 32, 24, 8}

// movedFilePoll is how often a request for one file looks for its row.
const movedFilePoll = 50 * time.Millisecond

// subtreeMove is one folder rename being applied to the mirror.
type subtreeMove struct {
	old, new  string
	reread    uint64 // folder inode to read again at the end, 0 for none
	after     string // the last source path handled in this pass
	total     int    // rows moved
	passMoved int
	seen      int // rows handled
	passes    int
	onCaller  int                 // rows handled on the goroutine of the event
	largest   int                 // the largest chunk
	kept      map[string]struct{} // source paths that stay
	saves     map[string]struct{} // those with a save that waited in any pass
	owned     map[string]struct{} // those that a running local operation owns
	standIns      []string          // folders made for the kept rows
	folders       map[string]uint64 // the folders that those stand for
	standInInodes map[string]uint64 // synthetic inodes of those stand-ins
	dirs          []string          // moved folders, new paths
	started   time.Time
	rowsDone  atomic.Bool // each file has its final path; done waits for more
	done      chan struct{}
}

func (m *subtreeMove) covers(p string) bool {
	return pathWithin(p, m.old) || pathWithin(p, m.new)
}

func pathWithin(p, dir string) bool {
	return p == dir || (len(p) > len(dir) && p[len(dir)] == '/' && p[:len(dir)] == dir)
}

func pathsOverlap(a, b string) bool { return pathWithin(a, b) || pathWithin(b, a) }

// AwaitSubtreeMove waits while folder renames that cover p are being applied or
// wait their turn. file is the inode of the one file the request is for, which
// can go on once its row is under the new name, or 0. waited: p may name another
// file now, and the caller resolves it again. settled is false when a rename is
// still not whole after bound, or too many requests of the kind wait already.
func (s *Store) AwaitSubtreeMove(p string, file uint64, kind WaitKind, bound time.Duration) (waited, settled bool) {
	var t *time.Timer
	var poll <-chan time.Time
	for {
		if waited && file != 0 {
			if e := s.LookupByInode(file); e != nil {
				p = e.Path
			}
		}
		var m *subtreeMove
		if moves := s.subtreeMoves.Load(); moves != nil {
			if i := slices.IndexFunc(*moves, func(m *subtreeMove) bool {
				return m.covers(p) && (file == 0 || !(pathWithin(p, m.new) || m.rowsDone.Load()))
			}); i >= 0 {
				m = (*moves)[i]
			}
		}
		if m == nil {
			return waited, true
		}
		if !waited {
			waited = true
			defer s.moveWaiters[kind].Add(-1)
			if s.moveWaiters[kind].Add(1) > moveWaiterMax[kind] {
				return waited, false
			}
			t = time.NewTimer(bound)
			defer t.Stop()
			if file != 0 {
				tick := time.NewTicker(movedFilePoll)
				defer tick.Stop()
				poll = tick.C
			}
		}
		select {
		case <-m.done:
		case <-poll:
		case <-t.C:
			return waited, false
		}
	}
}

// announceMove adds m to the moves requests wait for; endMove takes it out.
func (s *Store) announceMove(m *subtreeMove) {
	s.changeMoves(func(l []*subtreeMove) []*subtreeMove { return append(l, m) })
}

func (s *Store) endMove(m *subtreeMove) {
	s.changeMoves(func(l []*subtreeMove) []*subtreeMove {
		return slices.DeleteFunc(l, func(o *subtreeMove) bool { return o == m })
	})
	s.movesMu.Lock()
	if s.moveCount++; len(s.movesEnded) >= 64 {
		s.movesEnded = s.movesEnded[1:]
	}
	s.movesEnded = append(s.movesEnded, endedMove{m, s.moveCount, time.Now()})
	s.movesMu.Unlock()
	close(m.done)
}

type endedMove struct {
	*subtreeMove
	count uint64
	at    time.Time
}

// MovesEnded is a mark for MovedSince.
func (s *Store) MovesEnded() uint64 {
	s.movesMu.Lock()
	defer s.movesMu.Unlock()
	return s.moveCount
}

// MovedSince reports that what was read below dir since mark can be a part of
// it: a folder rename that covers dir is being applied or has ended since, or
// dir is the former name of one that ended a moment before mark.
func (s *Store) MovedSince(mark uint64, dir string) bool {
	if s.Moving(dir) {
		return true
	}
	s.movesMu.Lock()
	former, since := false, false
	for _, m := range s.movesEnded {
		since = since || (m.count > mark && m.covers(dir))
		former = former || (time.Since(m.at) < 10*time.Second && pathWithin(dir, m.old))
	}
	s.movesMu.Unlock()
	return since || (former && s.LookupByPath(dir) == nil)
}

// Moving reports that a rename which covers p is announced and has not ended.
func (s *Store) Moving(p string) bool {
	moves := s.subtreeMoves.Load()
	return moves != nil && slices.ContainsFunc(*moves, func(m *subtreeMove) bool { return m.covers(p) })
}

// changeMoves runs under lifecycleMu: one writer at a time.
func (s *Store) changeMoves(change func([]*subtreeMove) []*subtreeMove) {
	var l []*subtreeMove
	if old := s.subtreeMoves.Load(); old != nil {
		l = slices.Clone(*old)
	}
	if l = change(l); len(l) == 0 {
		s.subtreeMoves.Store(nil)
	} else {
		s.subtreeMoves.Store(&l)
	}
}

// SetOnPeerSubtreeMoved registers the hook fired once a folder rename made by
// another client has been applied. It runs between two events, outside the
// Store's own locks, and must not wait for the volume.
func (s *Store) SetOnPeerSubtreeMoved(fn func(oldDir, newDir string)) {
	s.onPeerSubtreeMoved.Store(&fn)
}

// moveSubtreeChunk moves up to moveChunk rows below m.old. pending names the
// files with an unfinished local upload. It reports the end of the pass.
func (s *Store) moveSubtreeChunk(m *subtreeMove, pending func(string) bool) (end bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	held, err := s.scanProtectedObservation(tx)
	if err != nil {
		return false, err
	}
	// '0' is the byte after '/': the range is exactly the rows below m.old.
	from := m.old + "/"
	if m.after != "" {
		from = m.after
	}
	rows, err := scanEntries(tx.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<? ORDER BY path LIMIT ?`, from, m.old+"0", moveChunk))
	if err != nil {
		return false, err
	}
	if len(rows) == 0 {
		return true, nil
	}
	m.seen += len(rows)
	m.largest = max(m.largest, len(rows))
	to := rows[len(rows)-1].Path
	dest := func(p string) string { return m.new + p[len(m.old):] }
	local := func(e *Entry) bool {
		_, path := held.paths[e.Path]
		_, inode := held.inodes[e.Inode]
		owned := s.ForegroundOwned(e.Path)
		if owned {
			m.owned[e.Path] = struct{}{}
		}
		if pending != nil && pending(e.Path) {
			m.saves[e.Path] = struct{}{}
			s.noteSavedOver(e)
		}
		// A save stays even if its upload has ended since the last pass: the
		// volume has it under the old name.
		_, save := m.saves[e.Path]
		return path || inode || owned || save || waitingFolder(e) || waitingLink(e)
	}
	// Rows already below the new path: a create that overtook the rename, or a
	// local upload. The moved row replaces the former and yields to the latter.
	present, err := scanEntries(tx.Query(`SELECT `+serveColumns+` FROM entries
 WHERE path>? AND path<=?`, dest(from), dest(to)))
	if err != nil {
		return false, err
	}
	occupied := make(map[string]*Entry, len(present))
	for _, e := range present {
		occupied[e.Path] = e
	}
	var moved []*Entry
	gone := map[*Entry]*Entry{} // a dropped row -> the row that stays at its new path
	stay := []string{}
	for _, e := range rows {
		if local(e) {
			m.kept[e.Path] = struct{}{}
			stay = append(stay, e.Path)
			continue
		}
		if at := occupied[dest(e.Path)]; at != nil {
			drop := at
			if at.Inode == e.Inode || syntheticInode(e.Inode) || local(at) {
				drop = e
				gone[e] = at
			} else {
				delete(occupied, at.Path)
			}
			if err := deleteMirrorRow(tx, drop.Path, s.ftsDefer); err != nil {
				return false, err
			}
			if drop == e {
				continue
			}
		}
		moved = append(moved, e)
	}
	indexed := make([]string, 0, len(occupied))
	for p := range occupied {
		indexed = append(indexed, p)
	}
	stayJSON, err := json.Marshal(stay)
	if err != nil {
		return false, err
	}
	indexedJSON, err := json.Marshal(indexed)
	if err != nil {
		return false, err
	}
	// Set-based, because a row at a time costs about 1 ms per file. The rowids
	// survive an UPDATE, so the search index drops and adds the same ids.
	const source = ` path>? AND path<=? AND path NOT IN (SELECT value FROM json_each(?))`
	index := `INSERT INTO entries_fts(rowid,name,path) SELECT rowid,name,path FROM entries WHERE` + source
	if s.ftsDefer {
		index = `INSERT OR IGNORE INTO fts_pending(rowid) SELECT rowid FROM entries WHERE` + source
	}
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO entries_fts(entries_fts,rowid,name,path) SELECT 'delete',rowid,name,path FROM entries
 WHERE` + source + ` AND rowid NOT IN (SELECT rowid FROM fts_pending)`, []any{from, to, string(stayJSON)}},
		{`UPDATE entries SET path=?||substr(path,length(?)+1), parent_path=?||substr(parent_path,length(?)+1),
 revision=revision+1 WHERE` + source, []any{m.new, m.old, m.new, m.old, from, to, string(stayJSON)}},
		{index, []any{dest(from), dest(to), string(indexedJSON)}},
	} {
		if _, err := tx.Exec(q.sql, q.args...); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}

	s.mu.Lock()
	for e, at := range gone {
		// A folder read commits its rows before it shows them in RAM. Without
		// this the file would be under neither name until then.
		if s.dropCachedLocked(e.Path) != nil && s.pathCache[at.Path] == nil {
			s.publishEntryLocked(at)
		}
		s.notePathDeletedLocked(e.Path)
	}
	for _, e := range moved {
		to := dest(e.Path)
		if seen, ok := s.dirVisibilityMtime[e.Path]; ok {
			s.dirVisibilityMtime[to] = seen
		}
		ram := s.dropCachedLocked(e.Path)
		s.notePathDeletedLocked(e.Path)
		if e.IsDir {
			m.dirs = append(m.dirs, to)
		}
		if ram == nil {
			s.noteDirMutatedLocked(parentKeyOf(to))
			continue // evicted: the row stays in SQLite only
		}
		n := e
		if ram.Version == e.Version {
			n = ram.snapshot() // same facts, and its publication history
		}
		n.Path, n.Name, n.ParentPath = to, path.Base(to), path.Dir(to)
		n.Version = MirrorToken{Path: to, Incarnation: e.Version.Incarnation, Revision: e.Version.Revision + 1}
		n.ResetGetAttrCache()
		s.publishEntryLocked(n)
	}
	s.mu.Unlock()
	m.after = to
	m.total += len(moved)
	m.passMoved += len(moved) + len(gone)
	return false, nil
}

// dropCachedLocked takes name out of the RAM mirror and returns its entry.
func (s *Store) dropCachedLocked(name string) *Entry {
	delete(s.dirVisibilityMtime, name)
	e := s.pathCache[name]
	if e == nil {
		return nil
	}
	s.removeFromChildrenIdx(e)
	s.subtreeRemoveLocked(e)
	if s.inodeCache[e.Inode] == e {
		delete(s.inodeCache, e.Inode)
	}
	delete(s.pathCache, name)
	return e
}

func scanEntries(rows *sql.Rows, err error) ([]*Entry, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// keepFoldersOf gives every row that stayed below m.old its folders again. The
// drain of a local upload creates them on the volume; until then they are this
// client's own, like a folder MKDIR has not sent yet.
func (s *Store) keepFoldersOf(m *subtreeMove, pending func(string) bool) error {
	// A row that is only in RAM is either a local create whose SQLite write is
	// on its way, or a leftover of the old name.
	for dirs := []string{m.old}; len(dirs) > 0; dirs = dirs[1:] {
		left, err := s.listChildrenRAM(dirs[0])
		if err != nil {
			return err
		}
		for _, e := range left {
			if e.IsDir {
				dirs = append(dirs, e.Path)
			}
			if _, ok := m.kept[e.Path]; ok {
				continue
			}
			if e.LocalOnly || s.ForegroundOwned(e.Path) || (pending != nil && pending(e.Path)) {
				m.kept[e.Path] = struct{}{}
			} else {
				s.DeleteFromCache(e.Path)
			}
		}
	}
	want := make(map[string]struct{})
	for p := range m.kept {
		for d := path.Dir(p); pathWithin(d, m.old); d = path.Dir(d) {
			want[d] = struct{}{}
		}
	}
	for d := range want {
		if s.LookupByPath(d) != nil {
			continue
		}
		e := MakeEntry(d, true, 0, time.Now(), NewSyntheticInode())
		e.LocalOnly = true
		if err := s.Insert(e); err != nil {
			return err
		}
		m.standIns = append(m.standIns, d)
		if m.standInInodes == nil {
			m.standInInodes = make(map[string]uint64)
		}
		m.standInInodes[d] = e.Inode
		if at := s.LookupByPath(m.new + d[len(m.old):]); at != nil && at.IsDir && !syntheticInode(at.Inode) {
			m.folders[d] = at.Inode
			s.standsForFolderWithInode(d, e.Inode, at.Inode)
		}
	}
	return nil
}

// followSyntheticHandles repoints the handles this client gave out by a
// temporary inode for names below m.old: a file it created keeps that handle
// for as long as an application has it open.
func (s *Store) followSyntheticHandles(m *subtreeMove) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for inode, p := range s.syntheticHandles {
		if _, kept := m.kept[p]; kept || !pathWithin(p, m.old) {
			continue
		}
		p = m.new + p[len(m.old):]
		s.syntheticHandles[inode] = p
		s.logHandleLocked(logHandleSet, inode, 0, p)
		if e := s.inodeCache[inode]; e != nil && e.Inode != inode {
			if delete(s.inodeCache, inode); s.pathCache[p] != nil {
				s.inodeCache[inode] = s.pathCache[p]
			}
		}
	}
}

// folderMoves orders folder renames and the events that depend on them.
type folderMoves struct {
	mu      sync.Mutex
	queue   []queuedMove
	blocked []string // trees the queue touches
	active  bool     // a worker runs
	recent  []recentMove

	// turn lets an event wait for one chunk at most: the worker passes the
	// write side between two chunks, and that waits for every event that has
	// arrived by then. steps and mostBehind count it.
	turn       sync.RWMutex
	steps      atomic.Int64
	mostBehind atomic.Int64
	last       *subtreeMove // the move that ended last; guarded by lifecycleMu
}

// enter announces an event before it asks for the locks of the moves. admitted
// is called once it has them, leave when it is applied.
func (f *folderMoves) enter() (admitted, leave func()) {
	f.turn.RLock()
	sent := f.steps.Load()
	return func() {
		if behind := f.steps.Load() - sent; behind > f.mostBehind.Load() {
			f.mostBehind.Store(behind) // under lifecycleMu
		}
	}, f.turn.RUnlock
}

type queuedMove struct {
	move       *subtreeMove
	evt        MetadataEvent
	generation uint64
}

type recentMove struct {
	old, new string
	at       time.Time
}

func eventPaths(evt MetadataEvent) []string {
	if evt.OldPath == "" {
		return []string{evt.Path}
	}
	return []string{evt.Path, evt.OldPath}
}

func (f *folderMoves) blockLocked(paths ...string) {
next:
	for _, p := range paths {
		for _, b := range f.blocked {
			if pathWithin(p, b) {
				continue next
			}
		}
		f.blocked = append(f.blocked, p)
	}
}

func (f *folderMoves) busy(p string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.blocked {
		if pathWithin(p, b) {
			return true
		}
	}
	return false
}

// hold queues evt when it depends on a rename that is still being applied. An
// event that waits blocks its own paths too, so later events keep their order.
func (f *folderMoves) hold(rc *RedisClient, evt MetadataEvent, generation uint64) bool {
	if evt.Op == "reconcile" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.active {
		return false
	}
	for _, p := range eventPaths(evt) {
		for _, b := range f.blocked {
			if !pathsOverlap(p, b) {
				continue
			}
			if len(f.queue) >= deferredEventMax {
				rc.oweFullScan()
				return true
			}
			f.queue = append(f.queue, queuedMove{evt: evt, generation: generation})
			f.blockLocked(eventPaths(evt)...)
			return true
		}
	}
	return false
}

// oweFullScan makes the next start run a full SCAN and asks for one now.
func (rc *RedisClient) oweFullScan() {
	if err := rc.store.SetMeta(metaKeyIncompleteBaseline, "1"); err != nil {
		jmlog.Warn("folder rename: full SCAN not recorded", "error", err.Error())
	}
	rc.TriggerSync()
}

// announceFolderMoveLocked makes requests wait for the rename old -> new. It
// comes before the folder's own row is put at new. The caller holds lifecycleMu
// and replacementObservationMu, and starts or ends the move. nil: no such move.
func (rc *RedisClient) announceFolderMoveLocked(old, new string, reread uint64) *subtreeMove {
	if old == new || pathsOverlap(old, new) {
		return nil
	}
	m := &subtreeMove{old: old, new: new, reread: reread, passes: 1,
		folders: make(map[string]uint64), standInInodes: make(map[string]uint64),
		kept: make(map[string]struct{}), owned: make(map[string]struct{}), started: time.Now(), done: make(chan struct{})}
	rc.store.announceMove(m)
	return m
}

// startFolderMoveLocked applies an announced move to the rows below the folder,
// whose own row is at the new path already. The caller holds lifecycleMu and
// replacementObservationMu. What the sync budget does not finish continues on
// a worker; front puts it before the events already waiting.
func (rc *RedisClient) startFolderMoveLocked(m *subtreeMove, front bool) {
	if m == nil {
		return
	}
	f := &rc.folderMoves
	old, new, now := m.old, m.new, time.Now()
	m.saves = rc.savesLeftAt(old)
	f.mu.Lock()
	if len(f.recent) >= recentMoveMax {
		f.recent = f.recent[1:]
	}
	f.recent = append(f.recent, recentMove{old, new, now})
	queued := f.active && !front
	if queued {
		f.queue = append(f.queue, queuedMove{move: m})
		f.blockLocked(old, new)
	}
	f.mu.Unlock()
	if queued {
		return
	}
	for m.seen+moveChunk <= moveSyncRows {
		end := rc.stepFolderMoveLocked(m)
		m.onCaller = m.seen
		if end {
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queue = append([]queuedMove{{move: m}}, f.queue...)
	f.blockLocked(old, new)
	if !f.active {
		f.active = true
		rc.background.Add(1)
		go rc.runFolderMoves()
	}
}

// stepFolderMoveLocked runs one chunk and reports the end of the move.
func (rc *RedisClient) stepFolderMoveLocked(m *subtreeMove) bool {
	defer rc.folderMoves.steps.Add(1)
	pending := rc.keptOrUploadingFunc()
	end, err := rc.store.moveSubtreeChunk(m, pending)
	// Folder reads in flight resolved a path this chunk may have moved.
	rc.publicationGeneration++
	if err == nil && !end {
		return false
	}
	if err == nil && m.passMoved > 0 {
		// A row can land behind the cursor (a local create, a folder read
		// that finished late): pass again until nothing moves.
		m.after, m.passMoved = "", 0
		m.passes++
		return false
	}
	if err == nil {
		err = rc.store.keepFoldersOf(m, pending)
	}
	if err != nil {
		jmlog.Warn("folder rename by another client: not fully applied; a full SCAN repairs it",
			"old", m.old, "new", m.new, "moved", m.total, "error", err.Error())
		rc.oweFullScan()
	}
	rc.store.followSyntheticHandles(m)
	if short := rc.shortOf(m); len(short) > 0 {
		m.rowsDone.Store(true)
		rc.background.Add(1)
		go rc.endMoveAfterReading(m, short)
	} else {
		rc.store.endMove(m)
	}
	rc.folderMoves.last = m
	if len(m.standIns) > 0 {
		folder := m.reread
		if e := rc.store.LookupByPath(m.new); e != nil {
			folder = e.Inode
		}
		rc.keepLeftover(leftoverMove{Old: m.old, Inode: folder, StandIns: m.standIns, Folders: m.folders, StandInInodes: m.standInInodes})
	}
	if fn := rc.store.onPeerSubtreeMoved.Load(); fn != nil && *fn != nil {
		(*fn)(m.old, m.new)
	}
	// A client may have listed the new names while rows were still moving.
	for _, d := range append(m.dirs, m.new, path.Dir(m.old), path.Dir(m.new)) {
		rc.store.NoteDirectoryChanged(d)
	}
	if len(m.owned) > 0 && m.reread == 0 {
		if e := rc.store.LookupByPath(m.new); e != nil {
			m.reread = e.Inode
		}
	}
	if len(m.owned) > 0 && !syntheticInode(m.reread) {
		rc.deferOwnedDir(m.reread) // once the local operation has published
	} else {
		rc.requeueDir(m.reread)
	}
	jmlog.Info("folder rename by another client applied", "old", m.old, "new", m.new,
		"rows", m.total, "kept_local", len(m.kept), "ms", time.Since(m.started).Milliseconds(),
		"passes", m.passes, "largest_chunk", m.largest)
	return true
}

// runFolderMoves works off the queue. It gives up both locks after every step.
func (rc *RedisClient) runFolderMoves() {
	defer rc.background.Done()
	f := &rc.folderMoves
	for {
		stopped := false
		select {
		case <-rc.stopCh:
			stopped = true
		default:
		}
		rc.lifecycleMu.Lock()
		rc.store.replacementObservationMu.Lock()
		f.mu.Lock()
		if stopped || len(f.queue) == 0 {
			if stopped && len(f.queue) > 0 {
				_ = rc.store.SetMeta(metaKeyIncompleteBaseline, "1")
			}
			for _, q := range f.queue {
				if q.move != nil {
					rc.store.endMove(q.move)
				}
			}
			f.queue, f.blocked, f.active = nil, nil, false
			f.mu.Unlock()
			rc.store.replacementObservationMu.Unlock()
			rc.lifecycleMu.Unlock()
			return
		}
		head := f.queue[0]
		if head.move == nil {
			f.queue = f.queue[1:]
		}
		f.mu.Unlock()
		if head.move == nil {
			rc.applyFeedEventLocked(head.evt, head.generation, true)
		} else if rc.stepFolderMoveLocked(head.move) {
			f.mu.Lock()
			f.queue = f.queue[1:]
			f.mu.Unlock()
		}
		rc.store.replacementObservationMu.Unlock()
		rc.lifecycleMu.Unlock()
		if head.move != nil {
			f.turn.Lock() // every event that arrived meanwhile goes first
			f.turn.Unlock()
		}
	}
}

// redirectLateEvent handles an event that names a path below a folder another
// client has since renamed: its mutation came first, its message second. The
// file is below the new name now, so that folder is read again. If the old
// folder exists again, the event speaks of the new one and is applied.
func (rc *RedisClient) redirectLateEvent(evt MetadataEvent) bool {
	f := &rc.folderMoves
	mapped := func(p string) string {
		f.mu.Lock()
		defer f.mu.Unlock()
		for len(f.recent) > 0 && time.Since(f.recent[0].at) > recentMoveTTL {
			f.recent = f.recent[1:]
		}
		at := p
		for _, r := range f.recent { // oldest first: follows a chain of renames
			if at != r.old && pathWithin(at, r.old) {
				at = r.new + at[len(r.old):]
			}
		}
		return at
	}
	late := false
	for _, p := range eventPaths(evt) {
		at := mapped(p)
		if at == p {
			continue
		}
		if d := rc.store.LookupByPath(path.Dir(p)); d != nil && d.IsDir && !d.LocalOnly {
			continue
		}
		late = rc.requeueFolderOf(at) || late
	}
	if late {
		for _, p := range eventPaths(evt) {
			rc.requeueFolderOf(p)
		}
	}
	return late
}

// requeueDir hands a folder to the live push session for a fresh read.
func (rc *RedisClient) requeueDir(inode uint64) bool {
	fn := rc.keyspaceRequeue.Load()
	if fn == nil || inode == 0 || syntheticInode(inode) {
		return false
	}
	(*fn)(inode)
	return true
}

// requeueFolderOf re-reads the folder that holds p.
func (rc *RedisClient) requeueFolderOf(p string) bool {
	dir := path.Dir(p)
	if dir == "." || dir == "/" {
		return rc.requeueDir(1)
	}
	e := rc.store.LookupByPath(dir)
	return e != nil && e.IsDir && rc.requeueDir(e.Inode)
}

// OwnerOf returns the live row that holds inode, or nil. Displaced inodes in
// the inode index point to their successor's row and do not match here.
func (s *Store) OwnerOf(inode uint64) *Entry { return s.ownerOf(inode) }

// ownerOf returns the live row that holds inode, or nil. The inode index also
// maps displaced inodes to their successor's row; those do not hold it.
func (s *Store) ownerOf(inode uint64) *Entry {
	if inode <= 1 || syntheticInode(inode) {
		return nil
	}
	if e := s.LookupByInode(inode); e != nil && e.Inode == inode {
		return e
	}
	return nil
}

// notByNumber handles an event that carries a temporary inode, one that only the
// sender knows. true: the event is done with, the folders are read instead.
//
// For a file it mostly means that the sender's save is not uploaded yet: its
// program renamed it. The server still has the former version, or nothing. A row
// with the size of the save would promise bytes that nobody can read, and a READ
// would find the former version by the name: an I/O error at its end, or, with
// the same length, old bytes under the new date. The folder tells what is there,
// and it is read again when the upload arrives.
//
// For a folder or a symlink it keeps the event from taking over a number that this
// client uses for another name: a handle of that file would lead to the sender's,
// and a write through it into the wrong file. Versions that count these numbers
// from 1 still send them.
func (rc *RedisClient) notByNumber(evt *MetadataEvent) bool {
	if !syntheticInode(evt.Inode) {
		return false
	}
	if !evt.IsDir && !evt.IsSymlink && rc.requeueFolderOf(evt.Path) {
		if evt.OldPath != "" {
			rc.requeueFolderOf(evt.OldPath)
		}
		return true
	}
	at, _ := rc.store.SyntheticHandlePath(evt.Inode)
	if e := rc.store.LookupByInode(evt.Inode); e != nil {
		at = e.Path
	}
	if at == "" || at == evt.Path || at == evt.OldPath {
		return false
	}
	if rc.requeueFolderOf(evt.Path) {
		if evt.OldPath != "" {
			rc.requeueFolderOf(evt.OldPath)
		}
		return true
	}
	evt.Inode = NewSyntheticInode()
	return false
}

// folderRename decides what a rename event of a folder does to the mirror.
type folderRename int

const (
	renameApply  folderRename = iota // take the row; the rows below move along
	renameRow                        // only the folder's own row is new here
	renameReread                     // the event contradicts the mirror: ask Redis
)

// judgeFolderRename compares the event with where the mirror has that inode.
// The feed carries no order, and it echoes this client's own renames, so the
// path alone is not enough: the old name may be a new folder by now.
func (rc *RedisClient) judgeFolderRename(evt MetadataEvent) folderRename {
	if owner := rc.store.ownerOf(evt.Inode); owner != nil {
		switch owner.Path {
		case evt.OldPath:
			return renameApply
		case evt.Path:
			// Already there: an echo, or a folder read that came first and left
			// the rows below the old name to this event.
			if old := rc.store.LookupByPath(evt.OldPath); (old == nil || old.Inode == evt.Inode) && rc.store.rowsBelow(evt.OldPath) {
				return renameApply
			}
			return renameRow
		}
		return renameReread
	}
	old := rc.store.LookupByPath(evt.OldPath)
	if old == nil || !old.IsDir {
		return renameRow
	}
	// The mirror holds the old name under another inode. A temporary one can be
	// the same folder; Redis knows.
	if rc.keyspaceRequeue.Load() == nil && (syntheticInode(evt.Inode) || syntheticInode(old.Inode)) {
		return renameApply
	}
	return renameReread
}

func (s *Store) rowsBelow(dir string) bool {
	var one int
	return s.db.QueryRow(`SELECT 1 FROM entries WHERE path>? AND path<? LIMIT 1`, dir+"/", dir+"0").Scan(&one) == nil
}

// IsSyntheticInode reports whether inode is a local temporary inode that has
// not been assigned by the backend volume.
func IsSyntheticInode(inode uint64) bool { return syntheticInode(inode) }

// syntheticInode reports a temporary inode: one this or another client gave a
// name whose JuiceFS inode it did not know yet.
func syntheticInode(inode uint64) bool { return inode&(1<<63) != 0 }

// NewSyntheticInode returns a temporary inode for a new local name. It is
// random, not counted: rows keep theirs across a restart until the upload is
// done, other clients' temporary inodes arrive on the feed, and a number used
// twice makes the mirror drop the first name as renamed away.
func NewSyntheticInode() uint64 { return rand.Uint64() | 1<<63 }
