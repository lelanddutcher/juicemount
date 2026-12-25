package metadata

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// peerRig is a mirror with the feed of another client: events go through
// applyEvent, folder reads through reconcileDir over a fake Redis tree.
type peerRig struct {
	s  *Store
	rc *RedisClient

	mu       sync.Mutex
	requeued []uint64
	dirs     map[uint64]map[string]string // Redis: folder inode -> listing
	sizes    map[string]int64             // "i<inode>" -> size
	nlink    map[string]uint32
}

var peerMtime = time.Unix(1700000000, 0)

func newPeerRig(t *testing.T, s *Store) *peerRig {
	t.Helper()
	r := &peerRig{s: s, dirs: map[uint64]map[string]string{}, sizes: map[string]int64{}, nlink: map[string]uint32{}}
	r.rc = &RedisClient{store: s, stopCh: make(chan struct{})}
	r.rc.SetBackendQualified(true)
	markPruneHealthy(r.rc)
	r.rc.fuseRoot = t.TempDir() // an empty volume: a prune candidate is absent there
	fn := requeueFunc(func(inode uint64) {
		r.mu.Lock()
		r.requeued = append(r.requeued, inode)
		r.mu.Unlock()
	})
	r.rc.keyspaceRequeue.Store(&fn)
	r.rc.testReadDirRaw = func(inode uint64) (map[string]string, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		out := map[string]string{}
		for k, v := range r.dirs[inode] {
			out[k] = v
		}
		return out, nil
	}
	r.rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		out := make([]interface{}, len(keys))
		for i, k := range keys {
			attr := append(encodeTestAttr(peerMtime.Unix(), r.sizes[k]), make([]byte, 12)...)
			attr[50] = byte(max(r.nlink[k], 1))
			for dir, names := range r.dirs {
				for _, child := range names {
					if inode, _, _ := decodeDirChild([]byte(child)); k == fmt.Sprintf("i%d", inode) {
						binary.BigEndian.PutUint64(attr[63:], dir)
					}
				}
			}
			out[i] = string(attr)
		}
		return out, nil
	}
	t.Cleanup(func() {
		close(r.rc.stopCh)
		r.rc.background.Wait()
		r.rc.attrRetryWG.Wait()
	})
	return r
}

// put adds a row to the mirror and, with redis true, the entry to Redis.
func (r *peerRig) put(t *testing.T, e *Entry) {
	t.Helper()
	if err := r.s.Insert(e); err != nil {
		t.Fatal(err)
	}
}

func (r *peerRig) list(dir uint64, name string, inode uint64, isDir bool, size int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ft := jfsTypeFile
	if isDir {
		ft = jfsTypeDir
	}
	if r.dirs[dir] == nil {
		r.dirs[dir] = map[string]string{}
	}
	r.dirs[dir][name] = string(encodeDirChild(inode, ft))
	r.sizes[fmt.Sprintf("i%d", inode)] = size
}

func (r *peerRig) names(t *testing.T, dir string) []string {
	t.Helper()
	kids, err := r.s.ListChildrenForReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, k := range kids {
		out = append(out, k.Name)
	}
	slices.Sort(out)
	return out
}

func (r *peerRig) want(t *testing.T, dir string, names ...string) {
	t.Helper()
	r.drainMoves(t)
	if got := r.names(t, dir); !slices.Equal(got, names) {
		t.Errorf("%s lists %v, want %v", dir, got, names)
	}
	var durable []string
	rows, err := r.s.db.Query(`SELECT name FROM entries WHERE parent_path=? ORDER BY name`, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		durable = append(durable, n)
	}
	if !slices.Equal(durable, names) && len(durable)+len(names) > 0 {
		t.Errorf("%s holds %v in SQLite, want %v", dir, durable, names)
	}
}

// drainMoves waits for the folder-rename worker.
func (r *peerRig) drainMoves(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(time.Millisecond) {
		r.rc.folderMoves.mu.Lock()
		active := r.rc.folderMoves.active
		r.rc.folderMoves.mu.Unlock()
		if !active {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the folder rename did not finish")
		}
	}
}

func (r *peerRig) wasRequeued(inode uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Contains(r.requeued, inode)
}

func (r *peerRig) rename(old, new string, inode uint64, isDir bool) {
	r.rc.applyEvent(MetadataEvent{Op: "rename", OldPath: old, Path: new, Inode: inode, IsDir: isDir, Mtime: peerMtime.Unix()})
}

// day1 is a folder of two clips and a subfolder with one.
func day1(t *testing.T, r *peerRig) {
	t.Helper()
	for _, e := range []*Entry{
		MakeEntry("Day1", true, 0, peerMtime, 10),
		MakeEntry("Day1/clip1.mov", false, 1000, peerMtime, 11),
		MakeEntry("Day1/clip2.mov", false, 2000, peerMtime, 12),
		MakeEntry("Day1/sub", true, 0, peerMtime, 13),
		MakeEntry("Day1/sub/clip3.mov", false, 3000, peerMtime, 14),
		MakeEntry("Day10.mov", false, 1, peerMtime, 15), // not below Day1
	} {
		r.put(t, e)
	}
}

func TestPeerFolderRenameMovesItsContents(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.rename("Day1", "Day1_selects", 10, true)
	r.want(t, ".", "Day10.mov", "Day1_selects")
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "Day1_selects/sub", "clip3.mov")
	r.want(t, "Day1")
	if e := r.s.LookupByInode(14); e == nil || e.Path != "Day1_selects/sub/clip3.mov" || e.Size != 3000 {
		t.Errorf("handle of clip3.mov resolves to %+v", e)
	}
	// Search finds the files by the new name only, and the index is whole.
	if hits, err := r.s.Search("selects", 10, ""); err != nil || len(hits) != 5 {
		t.Errorf("search by the new name: %d hits, %v", len(hits), err)
	}
	if _, err := r.s.db.Exec(`INSERT INTO entries_fts(entries_fts, rank) VALUES('integrity-check', 1)`); err != nil {
		t.Errorf("search index: %v", err)
	}
	// A durable token captured from the moved row is valid.
	if _, err := r.s.CaptureMirror("Day1_selects/clip1.mov"); err != nil {
		t.Errorf("token of a moved row: %v", err)
	}
	if bytes, files, ok := r.s.SubtreeSize("Day1_selects"); ok && (bytes != 6000 || files != 3) {
		t.Errorf("folder total = %d bytes, %d files", bytes, files)
	}
}

// Pub/sub keeps no order between senders, and a sender publishes from
// goroutines: messages about files in the folder can arrive after its rename.
func TestLateEventsBelowARenamedFolder(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.rename("Day1", "Day1_selects", 10, true)
	r.requeued = nil
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "Day1/clip4.mov", Inode: 16, Size: 4, Mtime: peerMtime.Unix()})
	r.rc.applyEvent(MetadataEvent{Op: "update", Path: "Day1/clip1.mov", Inode: 11, Size: 1000, Mtime: peerMtime.Unix()})
	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "Day1/clip2.mov"})
	r.want(t, "Day1")
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	if !r.wasRequeued(10) {
		t.Error("the renamed folder is not read again")
	}
	// A teammate makes a new Day1: its files are its own.
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "Day1", Inode: 20, IsDir: true, Mtime: peerMtime.Unix()})
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "Day1/clip1.mov", Inode: 21, Size: 9, Mtime: peerMtime.Unix()})
	r.want(t, "Day1", "clip1.mov")
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
}

// The feed echoes this client's own rename. By then the old name can be a new
// folder of this client; the echo must not move that one.
func TestRenameEchoLeavesANewFolderAlone(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	r.put(t, MakeEntry("shoot_old", true, 0, peerMtime, 10))
	r.put(t, MakeEntry("shoot_old/a.mov", false, 1, peerMtime, 11))
	fresh := MakeEntry("shoot", true, 0, peerMtime, NewSyntheticInode())
	fresh.LocalOnly = true
	r.put(t, fresh)
	clip := MakeEntry("shoot/b.mov", false, 2, peerMtime, NewSyntheticInode())
	clip.LocalOnly = true
	r.put(t, clip)
	r.rename("shoot", "shoot_old", 10, true)
	r.want(t, ".", "shoot", "shoot_old")
	r.want(t, "shoot", "b.mov")
	r.want(t, "shoot_old", "a.mov")

	// The same for a file: save aside, then write a new one.
	r.put(t, MakeEntry("cut.bak", false, 1, peerMtime, 12))
	saved := MakeEntry("cut", false, 2, peerMtime, NewSyntheticInode())
	saved.LocalOnly = true
	r.put(t, saved)
	r.rename("cut", "cut.bak", 12, false)
	r.want(t, ".", "cut", "cut.bak", "shoot", "shoot_old")
}

func TestPeerFolderRenameOntoAnExistingName(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.put(t, MakeEntry("Final", true, 0, peerMtime, 30))
	r.put(t, MakeEntry("Final/clip1.mov", false, 5, peerMtime, 31)) // deleted before the rename; its event is late
	upload := MakeEntry("Final/clip2.mov", false, 6, peerMtime, NewSyntheticInode())
	upload.LocalOnly = true
	r.put(t, upload)
	r.rc.SetSpoolGuard(func(p string) bool { return p == "Final/clip2.mov" })
	r.rename("Day1", "Final", 10, true)
	r.want(t, ".", "Day10.mov", "Final")
	r.want(t, "Final", "clip1.mov", "clip2.mov", "sub")
	if e := r.s.LookupByPath("Final/clip1.mov"); e.Inode != 11 || e.Size != 1000 {
		t.Errorf("clip1.mov is %+v, want the moved file", e)
	}
	if e := r.s.LookupByPath("Final/clip2.mov"); e.Inode != upload.Inode || e.Size != 6 {
		t.Errorf("clip2.mov is %+v, want this client's upload", e)
	}
	if !r.wasRequeued(10) {
		t.Error("the folder is not read again")
	}
}

// A file this client still uploads into the folder is written at the old path,
// which recreates the folder. It stays reachable there.
func TestPeerFolderRenameKeepsPendingUploads(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	upload := MakeEntry("Day1/sub/mine.mov", false, 77, peerMtime, NewSyntheticInode())
	upload.LocalOnly = true
	r.put(t, upload)
	r.rc.SetSpoolGuard(func(p string) bool { return p == "Day1/sub/mine.mov" })
	r.rename("Day1", "Day1_selects", 10, true)
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	r.want(t, "Day1_selects/sub", "clip3.mov")
	r.want(t, ".", "Day1", "Day10.mov", "Day1_selects")
	r.want(t, "Day1", "sub")
	r.want(t, "Day1/sub", "mine.mov")
	if e := r.s.LookupByInode(10); e == nil || e.Path != "Day1_selects" {
		t.Errorf("the folder's handle resolves to %+v", e)
	}
}

func TestPeerFolderRenameWithEvictedRows(t *testing.T) {
	s, err := OpenWithMaxCacheSize(filepath.Join(t.TempDir(), "mirror.db"), 20)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := newPeerRig(t, s)
	entries := []*Entry{MakeEntry("big", true, 0, peerMtime, 5)}
	want := []string{}
	for i := range 60 {
		name := fmt.Sprintf("f%02d.mov", i)
		want = append(want, name)
		entries = append(entries, MakeEntry("big/"+name, false, 1000, peerMtime.Add(time.Duration(i)*time.Hour), uint64(100+i)))
	}
	if err := s.BulkInsert(entries, 500); err != nil {
		t.Fatal(err)
	}
	before, _ := s.CacheStats()
	r.rename("big", "big2", 5, true)
	r.drainMoves(t)
	r.want(t, "big2", want...)
	r.want(t, "big")
	if after, _ := s.CacheStats(); after > before {
		t.Errorf("the rename brought evicted rows back: %d rows in RAM, %d before", after, before)
	}
}

// A folder of 10,000 files moves in bounded steps: an event waits for one of
// them at most, and events about the folder itself keep their order. The test
// counts steps, because a time here is the time of the disk's next commit.
func TestPeerRenameOfALargeFolderDoesNotBlockEvents(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	const files = 10000
	entries := []*Entry{MakeEntry("seq", true, 0, peerMtime, 5), MakeEntry("other", true, 0, peerMtime, 6)}
	for i := range files {
		entries = append(entries, MakeEntry(fmt.Sprintf("seq/frame_%05d.exr", i), false, 1000, peerMtime, uint64(100+i)))
	}
	if err := r.s.BulkInsert(entries, 500); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	r.rename("seq", "seq_v2", 5, true)
	// Late in the folder, so the worker has not reached it.
	r.rc.applyEvent(MetadataEvent{Op: "delete", Path: "seq_v2/frame_09999.exr"})
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "seq_v2/frame_10000.exr", Inode: 50000, Size: 1, Mtime: peerMtime.Unix()})
	if waited, settled := r.s.AwaitSubtreeMove("seq_v2", 0, WaitName, time.Millisecond); !waited || settled {
		t.Errorf("a request during the rename: waited %v, settled %v, want it told to come back", waited, settled)
	}
	if !r.s.MovedSince(r.s.MovesEnded(), "seq_v2") || !r.s.MovedSince(r.s.MovesEnded(), "seq") || r.s.MovedSince(0, "other") {
		t.Error("a listing during the rename does not know that it can be a part")
	}
	listed := make(chan int, 1)
	go func() { // a request that waits sees all of it
		if _, settled := r.s.AwaitSubtreeMove("seq_v2", 0, WaitName, time.Minute); !settled {
			listed <- -1
			return
		}
		kids, _ := r.s.ListChildren("seq_v2")
		listed <- len(kids)
	}()
	busy, slowest := 0, time.Duration(0)
	for i, active := 0, true; active; i++ {
		at := time.Now()
		r.rc.applyEvent(MetadataEvent{Op: "create", Path: fmt.Sprintf("other/f%d", i), Inode: uint64(60000 + i), Size: 1, Mtime: peerMtime.Unix()})
		slowest = max(slowest, time.Since(at))
		r.rc.folderMoves.mu.Lock()
		active = r.rc.folderMoves.active
		r.rc.folderMoves.mu.Unlock()
		busy++
	}
	r.rc.lifecycleMu.Lock()
	m, behind := r.rc.folderMoves.last, r.rc.folderMoves.mostBehind.Load()
	r.rc.lifecycleMu.Unlock()
	t.Logf("%d files moved in %v; %d events applied meanwhile, slowest %v; largest chunk %d rows, %d rows on the event's goroutine, %d passes, at most %d chunks before an event",
		m.total, time.Since(start), busy, slowest, m.largest, m.onCaller, m.passes, behind)
	if m.total != files {
		t.Errorf("%d rows moved, want %d", m.total, files)
	}
	if m.largest > moveChunk {
		t.Errorf("a chunk had %d rows, want at most %d", m.largest, moveChunk)
	}
	if chunks := r.rc.folderMoves.steps.Load(); chunks > files/moveChunk+3 { // each is a commit, and two end the passes
		t.Errorf("%d chunks for %d files, want at most %d", chunks, files, files/moveChunk+3)
	}
	if behind > 1 {
		t.Errorf("%d chunks ran between the arrival of an event and its turn, want at most 1", behind)
	}
	if m.onCaller > moveSyncRows {
		t.Errorf("the rename event moved %d rows itself, want at most %d", m.onCaller, moveSyncRows)
	}
	if m.passes > 2 {
		t.Errorf("%d passes over a folder nothing else wrote to, want 2", m.passes)
	}
	if n := <-listed; n < files-1 {
		t.Errorf("a listing after the wait showed %d of %d files", n, files)
	}
	r.drainMoves(t)
	got := r.names(t, "seq_v2")
	if len(got) != files || got[0] != "frame_00000.exr" || got[files-1] != "frame_10000.exr" || slices.Contains(got, "frame_09999.exr") {
		t.Errorf("seq_v2 lists %d files, last %v", len(got), got[len(got)-2:])
	}
	r.want(t, "seq")
}

// Folders renamed one after the other: the second waits its turn, and requests
// below it wait too.
func TestARequestWaitsForAQueuedFolderRename(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	entries := []*Entry{MakeEntry("A", true, 0, peerMtime, 5), MakeEntry("B", true, 0, peerMtime, 6), MakeEntry("B/b.mov", false, 1, peerMtime, 7)}
	for i := range 5000 {
		entries = append(entries, MakeEntry(fmt.Sprintf("A/%05d", i), false, 1, peerMtime, uint64(100+i)))
	}
	if err := r.s.BulkInsert(entries, 500); err != nil {
		t.Fatal(err)
	}
	r.rename("A", "A2", 5, true)
	r.rename("B", "B2", 6, true)
	if waited, settled := r.s.AwaitSubtreeMove("B2", 0, WaitName, time.Minute); !waited || !settled {
		t.Errorf("waited %v, settled %v, want both", waited, settled)
	}
	r.want(t, "B2", "b.mov")
	r.want(t, "B")
	if waited, settled := r.s.AwaitSubtreeMove("B2", 0, WaitName, 0); waited || !settled {
		t.Error("a request waits for a rename that has ended")
	}
}

// "Save a version aside, then save anew": both names are listed, whatever the
// order in which the two reach this client.
func TestRenameAsideThenANewFileUnderTheOldName(t *testing.T) {
	for range 20 { // a folder read has no order of its own
		r := newPeerRig(t, openTestStore(t))
		r.put(t, MakeEntry("proj", true, 0, peerMtime, 10))
		r.put(t, MakeEntry("proj/cut.prproj", false, 1000, peerMtime, 100))
		r.list(1, "proj", 10, true, 0)
		r.list(10, "cut_v1.prproj", 100, false, 1000)
		r.list(10, "cut.prproj", 200, false, 5000)
		if err := r.rc.reconcileDir(10); err != nil {
			t.Fatal(err)
		}
		r.want(t, "proj", "cut.prproj", "cut_v1.prproj")
		for inode, name := range map[uint64]string{100: "proj/cut_v1.prproj", 200: "proj/cut.prproj"} {
			if e := r.s.LookupByInode(inode); e == nil || e.Path != name {
				t.Errorf("handle %d resolves to %+v, want %s", inode, e, name)
			}
		}
	}
	r := newPeerRig(t, openTestStore(t))
	r.put(t, MakeEntry("cut.prproj", false, 1000, peerMtime, 100))
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "cut.prproj", Inode: 200, Size: 5000, Mtime: peerMtime.Unix()})
	r.rename("cut.prproj", "cut_v1.prproj", 100, false)
	r.want(t, ".", "cut.prproj", "cut_v1.prproj")
}

func TestSyntheticInodesAreUniqueAcrossProcesses(t *testing.T) {
	seen := map[uint64]bool{}
	for range 100000 {
		inode := NewSyntheticInode()
		if !syntheticInode(inode) || seen[inode] {
			t.Fatalf("temporary inode %#x: synthetic=%v, seen before=%v", inode, syntheticInode(inode), seen[inode])
		}
		seen[inode] = true
	}
	// The property that failed: a process starts its numbers where the last did.
	low := 0
	for inode := range seen {
		if inode&^(1<<63) < 1<<32 {
			low++
		}
	}
	if low > 1 {
		t.Errorf("%d of 100000 temporary inodes are small numbers: they are counted, not random", low)
	}
}

// Between two steps of the rename event the folder has its new name here and
// its files do not. A listing then must know that it can be a part.
func TestARenamedFolderIsNeverListedEmpty(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	looks := 0
	r.s.SetOnPathInvalidated(func(string, bool) {
		for _, dir := range []string{"Day1", "Day1_selects"} {
			mark, there := r.s.MovesEnded(), r.s.LookupByPath(dir) != nil
			looks++
			if len(r.names(t, dir)) == 0 && there && !r.s.MovedSince(mark, dir) {
				t.Errorf("%s is listed empty, and nothing says that its files are on their way", dir)
			}
		}
	})
	r.rename("Day1", "Day1_selects", 10, true)
	if looks == 0 {
		t.Fatal("nobody looked during the rename")
	}
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
}

// The rename overtakes a folder read that has written a file's new row but does
// not show it yet.
func TestAFolderReadHalfWayDuringARename(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	clip := *r.s.LookupByPath("Day1/clip1.mov")
	clip.Path, clip.ParentPath, clip.Version = "Day1_selects/clip1.mov", "Day1_selects", MirrorToken{}
	if err := r.s.bulkInsertAbsentBatch([]*Entry{&clip}, true); err != nil {
		t.Fatal(err)
	}
	r.rename("Day1", "Day1_selects", 10, true)
	r.want(t, "Day1_selects", "clip1.mov", "clip2.mov", "sub")
	if e := r.s.LookupByInode(clip.Inode); e == nil || e.Path != clip.Path {
		t.Errorf("the file's handle leads to %v, want %s", e, clip.Path)
	}
}

// Requests that wait for a large folder leave slots for the others of their
// kind, and an open file waits only for its own row.
func TestWhoWaitsForAMovingFolder(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	day1(t, r)
	r.rc.lifecycleMu.Lock()
	m := r.rc.announceFolderMoveLocked("Day1", "Day1_selects", 0)
	r.rc.lifecycleMu.Unlock()
	for kind, slots := range map[WaitKind]int32{WaitName: 128, WaitRead: 128, WaitWrite: 96, WaitChange: 32} {
		var wg sync.WaitGroup
		for range moveWaiterMax[kind] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r.s.AwaitSubtreeMove("Day1", 0, kind, time.Minute)
			}()
		}
		for r.s.moveWaiters[kind].Load() < moveWaiterMax[kind] {
			time.Sleep(time.Millisecond)
		}
		if moveWaiterMax[kind] > slots/4 {
			t.Errorf("kind %d: %d of %d slots can wait", kind, moveWaiterMax[kind], slots)
		}
		if _, settled := r.s.AwaitSubtreeMove("Day1", 0, kind, time.Minute); settled {
			t.Errorf("kind %d: one more request than allowed did not come back", kind)
		}
		defer wg.Wait()
	}
	for kind := range waitKinds { // the others have their own share
		r.s.moveWaiters[kind].Add(-1)
		defer r.s.moveWaiters[kind].Add(1)
	}
	moved := make(chan bool, 1)
	go func() {
		_, settled := r.s.AwaitSubtreeMove("Day1/clip1.mov", 11, WaitRead, time.Minute)
		moved <- settled
	}()
	select {
	case <-moved:
		t.Error("a READ went on before the file had its new name")
	case <-time.After(3 * movedFilePoll):
	}
	if _, err := r.s.moveSubtreeChunk(m, nil); err != nil {
		t.Fatal(err)
	}
	select { // the move has not ended
	case settled := <-moved:
		if !settled {
			t.Error("a READ of a file that has moved was told to come back")
		}
	case <-time.After(10 * time.Second):
		t.Error("a READ of a file that has moved still waits")
	}
	if waited, _ := r.s.AwaitSubtreeMove("Day1_selects", 0, WaitName, 0); !waited {
		t.Error("a listing did not wait for the rest of the folder")
	}
	r.s.endMove(m)
}

// A client of an older version counts its temporary inodes from 1, and sends one
// that this client uses now, for a row or for a handle whose row has its real
// inode since the upload.
func TestAnEventDoesNotTakeATemporaryInodeInUse(t *testing.T) {
	const taken = 1<<63 | 1
	for _, session := range []bool{true, false} {
		for _, uploaded := range []bool{true, false} {
			for _, op := range []string{"create", "rename"} {
				r := newPeerRig(t, openTestStore(t))
				r.put(t, MakeEntry("a", true, 0, peerMtime, 20))
				r.put(t, MakeEntry("b", true, 0, peerMtime, 21))
				mine := MakeEntry("a/take.mov", false, 0, peerMtime, taken)
				mine.LocalOnly = true
				r.put(t, mine)
				if uploaded {
					r.put(t, MakeEntry("a/take.mov", false, 0, peerMtime, 22))
				}
				if !session {
					r.rc.keyspaceRequeue.Store(nil)
				}
				evt := MetadataEvent{Op: op, Path: "b/cut.prproj", Inode: taken, Size: 7, Mtime: peerMtime.Unix()}
				if op == "rename" {
					evt.OldPath = "b/cut.tmp"
				}
				r.rc.applyEvent(evt)
				if e := r.s.LookupByInode(taken); e == nil || e.Path != "a/take.mov" {
					t.Errorf("session %v, uploaded %v, %s: the handle of a/take.mov leads to %+v", session, uploaded, op, e)
				}
				if e := r.s.LookupByPath("a/take.mov"); e == nil {
					t.Errorf("session %v, uploaded %v, %s: a/take.mov is gone", session, uploaded, op)
				}
				if session && !r.wasRequeued(21) {
					t.Errorf("uploaded %v, %s: the sender's folder is not read", uploaded, op)
				} else if e := r.s.LookupByPath("b/cut.prproj"); !session && (e == nil || e.Inode == taken) {
					t.Errorf("uploaded %v, %s: the sender's file is %+v, want it with a number of its own", uploaded, op, e)
				}
			}
		}
	}
}
