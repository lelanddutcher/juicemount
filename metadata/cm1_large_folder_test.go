package metadata

import (
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func encodeTestAttrNlink(mtime, size int64, nlink uint32) []byte {
	b := make([]byte, 71)
	copy(b, encodeTestAttr(mtime, size))
	binary.BigEndian.PutUint32(b[47:], nlink)
	return b
}

func setCM1Threshold(t *testing.T, v int) {
	t.Helper()
	prev := dirSelectiveAttrThreshold
	dirSelectiveAttrThreshold = v
	t.Cleanup(func() { dirSelectiveAttrThreshold = prev })
}

func newCM1Harness(t *testing.T, dirInode uint64, count int) (*Store, *RedisClient, map[string]string, map[string][]byte, *[]string, *int) {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Insert(MakeEntry("Renders", true, 0, time.Unix(1700000000, 0), dirInode)); err != nil {
		t.Fatal(err)
	}
	rc := &RedisClient{store: s, stopCh: make(chan struct{})}
	t.Cleanup(func() { close(rc.stopCh); rc.unsentRows.stop() })
	markPruneHealthy(rc)

	raw, attrs := make(map[string]string, count), make(map[string][]byte, count)
	for i := 0; i < count; i++ {
		ino := uint64(1000 + i)
		raw[fmt.Sprintf("frame_%04d.exr", i)] = string(encodeDirChild(ino, jfsTypeFile))
		attrs["i"+strconv.FormatUint(ino, 10)] = encodeTestAttrNlink(1700000000, 4096+int64(i), 1)
	}
	rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		if d != dirInode {
			return nil, nil
		}
		cp := make(map[string]string, len(raw))
		for k, v := range raw {
			cp[k] = v
		}
		return cp, nil
	}
	var mu sync.Mutex
	var fetched []string
	var calls int
	rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		mu.Lock()
		calls++
		fetched = append(fetched, keys...)
		mu.Unlock()
		out := make([]interface{}, len(keys))
		for i, k := range keys {
			if b, ok := attrs[k]; ok {
				out[i] = string(b)
			}
		}
		return out, nil
	}
	return s, rc, raw, attrs, &fetched, &calls
}

func TestCM1SelectiveMGetAndSubdirMtime(t *testing.T) {
	setCM1Threshold(t, 10)
	const dirInode = 500
	s, rc, raw, attrs, fetched, calls := newCM1Harness(t, dirInode, 30)
	raw["sub"] = string(encodeDirChild(1900, jfsTypeDir))
	attrs["i1900"] = encodeTestAttrNlink(1700000000, 0, 2)
	if err := rc.reconcileDir(dirInode); err != nil || len(*fetched) != 31 {
		t.Fatalf("cold reconcileDir err=%v fetched=%d, want 31", err, len(*fetched))
	}

	// Delete one file + bump subfolder mtime: only subfolder i1900 is fetched.
	delete(raw, "frame_0010.exr")
	attrs["i1900"] = encodeTestAttrNlink(1700000500, 0, 2)
	*fetched, *calls = nil, 0
	if err := rc.reconcileDir(dirInode); err != nil || !slices.Equal(*fetched, []string{"i1900"}) || *calls != 1 {
		t.Fatalf("delete+subdir err=%v fetched=%v calls=%d, want [i1900] (1)", err, *fetched, *calls)
	}
	if s.LookupByPath("Renders/frame_0010.exr") != nil {
		t.Fatal("deleted frame_0010.exr survived scoped prune")
	}
	if e := s.LookupByPath("Renders/sub"); e == nil || e.Mtime.Unix() != 1700000500 {
		t.Fatalf("subfolder mtime not refreshed: %+v", e)
	}

	// Mutate 5 edge-case files; server also edits pending frame_0003.exr to 55555.
	raw["frame_new.exr"] = string(encodeDirChild(9001, jfsTypeFile))
	attrs["i9001"] = encodeTestAttrNlink(1700000100, 12345, 1)
	raw["frame_0000.exr"] = string(encodeDirChild(9002, jfsTypeFile))
	attrs["i9002"] = encodeTestAttrNlink(1700000101, 22222, 1)
	lo := MakeEntry("Renders/frame_0001.exr", false, 50, time.Unix(1700000000, 0), 1001)
	lo.LocalOnly, lo.MtimeNsecKnown = true, true
	noNs := MakeEntry("Renders/frame_0002.exr", false, 60, time.Unix(1700000000, 0), 1002)
	noNs.MtimeNsecKnown = false
	for _, e := range []*Entry{lo, noNs} {
		if err := s.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	attrs["i1001"] = encodeTestAttrNlink(1700000102, 33333, 1)
	attrs["i1002"] = encodeTestAttrNlink(1700000103, 44444, 1)
	attrs["i1003"] = encodeTestAttrNlink(1700000104, 55555, 1)
	rc.SetUploadProbe(func(p string) bool { return p == "Renders/frame_0003.exr" })

	*fetched, *calls = nil, 0
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("incremental reconcileDir: %v", err)
	}
	slices.Sort(*fetched)
	if want := []string{"i1001", "i1002", "i1003", "i1900", "i9001", "i9002"}; !slices.Equal(*fetched, want) || *calls != 1 {
		t.Fatalf("selective MGET fetched=%v (calls=%d), want %v (1)", *fetched, *calls, want)
	}
	for _, chk := range []struct {
		p     string
		inode uint64
		size  int64
	}{
		{"Renders/frame_new.exr", 9001, 12345},
		{"Renders/frame_0000.exr", 9002, 22222},
		{"Renders/frame_0001.exr", 1001, 33333},
		{"Renders/frame_0002.exr", 1002, 44444},
		{"Renders/frame_0003.exr", 1003, 4099},
	} {
		if e := s.LookupByPath(chk.p); e == nil || e.Inode != chk.inode || e.Size != chk.size || e.LocalOnly || !e.MtimeNsecKnown {
			t.Fatalf("%s mismatch: %+v", chk.p, e)
		}
	}

	// Upload ends before lookAtUnsentRows fires: tracked unsent path is still fetched.
	rc.SetUploadProbe(nil)
	*fetched, *calls = nil, 0
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("post-abandon reconcileDir: %v", err)
	}
	slices.Sort(*fetched)
	if !slices.Equal(*fetched, []string{"i1003", "i1900"}) {
		t.Fatalf("post-abandon fetched=%v, want [i1003 i1900]", *fetched)
	}
	if e := s.LookupByPath("Renders/frame_0003.exr"); e == nil || e.Size != 55555 {
		t.Fatalf("abandoned upload did not converge to 55555: %+v", e)
	}
}

// TestCM1UnsentRowsRefreshAfterAbandon verifies lookAtUnsentRows refreshes
// abandoned/diverted saves via deferOwnedFile when attr push is live, or marks
// parent / alsoDirs / alsoParents for full attrs when attr push is absent.
func TestCM1UnsentRowsRefreshAfterAbandon(t *testing.T) {
	const dirInode = 500
	s, rc, _, _, _, _ := newCM1Harness(t, dirInode, 15)
	if err := s.Insert(MakeEntry("Other", true, 0, time.Unix(1700000000, 0), 600)); err != nil {
		t.Fatal(err)
	}
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotFiles []uint64
	dirFn := requeueFunc(func(uint64) {})
	attrFn := requeueFunc(func(ino uint64) { mu.Lock(); gotFiles = append(gotFiles, ino); mu.Unlock() })
	rc.keyspaceRequeue.Store(&dirFn)

	// Attr push live: queues single-file attr refresh (1003), leaves 500 selective,
	// and marks alsoDirs (600) fullAttrs.
	rc.attrRequeue.Store(&attrFn)
	rc.readAfterSaveAlso("Renders/frame_0003.exr", "Other/x.exr", 600)
	rc.lookAtUnsentRows()
	rc.ownedDeferrals.fire(rc)
	if !slices.Equal(gotFiles, []uint64{1003}) || rc.consumeDirNeedsFullAttrs(500) || !rc.consumeDirNeedsFullAttrs(600) {
		t.Fatalf("attr-live lookAtUnsentRows unexpected: files=%v", gotFiles)
	}

	// Attr push absent: marks parent 500 and alsoParents Other fullAttrs.
	rc.attrRequeue.Store(nil)
	rc.unsentRows.mu.Lock()
	rc.unsentRows.paths["Renders/frame_0004.exr"] = struct{}{}
	rc.unsentRows.alsoParents = map[string]map[string]struct{}{"Renders/frame_0004.exr": {"Other": {}}}
	rc.unsentRows.count.Store(1)
	rc.unsentRows.mu.Unlock()
	rc.lookAtUnsentRows()
	if !rc.consumeDirNeedsFullAttrs(500) || !rc.consumeDirNeedsFullAttrs(600) {
		t.Fatal("no-attr lookAtUnsentRows failed to mark parent/alsoParents fullAttrs")
	}
}

func TestCM1SelectiveMGetHardLinks(t *testing.T) {
	setCM1Threshold(t, 10)
	const dirInode = 500
	s, rc, raw, attrs, fetched, _ := newCM1Harness(t, dirInode, 20)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatal(err)
	}
	raw["frame_0005_link.exr"] = string(encodeDirChild(1005, jfsTypeFile))
	attrs["i1005"] = encodeTestAttrNlink(1700000200, 4101, 2)
	*fetched = nil
	if err := rc.reconcileDir(dirInode); err != nil || !slices.Equal(*fetched, []string{"i1005"}) {
		t.Fatalf("hard-link err=%v fetched=%v, want [i1005]", err, *fetched)
	}
	orig, link := s.LookupByPath("Renders/frame_0005.exr"), s.LookupByPath("Renders/frame_0005_link.exr")
	if orig == nil || link == nil || orig.Inode != 1005 || !syntheticInode(link.Inode) {
		t.Fatalf("hard-link entries wrong: orig=%+v link=%+v", orig, link)
	}
	if vol, ok := s.FileOnVolume(link.Inode); !ok || vol != 1005 {
		t.Fatalf("apart mapping wrong: vol=%d ok=%v", vol, ok)
	}
}

func TestCM1AttrPushOffAndFullAttrsPreserved(t *testing.T) {
	setCM1Threshold(t, 10)
	const dirInode, count = 500, 20
	s, rc, _, attrs, fetched, _ := newCM1Harness(t, dirInode, count)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"noAttrFeed", func() { rc.noAttrFeed.Store(true); attrs["i1005"] = encodeTestAttrNlink(1700000300, 99999, 1) }},
		{"attr-push=0", func() {
			rc.noAttrFeed.Store(false)
			t.Setenv("JM_METADATA_ATTR_PUSH", "0")
			attrs["i1006"] = encodeTestAttrNlink(1700000301, 88888, 1)
		}},
	} {
		tc.fn()
		*fetched = nil
		if err := rc.reconcileDir(dirInode); err != nil || len(*fetched) != count {
			t.Fatalf("%s err=%v fetched=%d, want %d", tc.name, err, len(*fetched), count)
		}
	}
	if e := s.LookupByPath("Renders/frame_0005.exr"); e == nil || e.Size != 99999 {
		t.Fatalf("noAttrFeed missed edit: %+v", e)
	}
	if e := s.LookupByPath("Renders/frame_0006.exr"); e == nil || e.Size != 88888 {
		t.Fatalf("attr-push=0 missed edit: %+v", e)
	}
	t.Setenv("JM_METADATA_ATTR_PUSH", "1")

	// fullAttrs must survive folderMoves.busy, attrFetchErr, and publication-race nil exits.
	rc.markDirNeedsFullAttrs(dirInode)
	attrs["i1007"] = encodeTestAttrNlink(1700000302, 77777, 1)

	rc.folderMoves.mu.Lock()
	rc.folderMoves.blocked = []string{"Renders"}
	rc.folderMoves.mu.Unlock()
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("folderMoves.busy: %v", err)
	}
	rc.folderMoves.mu.Lock()
	rc.folderMoves.blocked = nil
	rc.folderMoves.mu.Unlock()

	origReadAttrs := rc.testReadAttrs
	rc.testReadAttrs = func([]string) ([]interface{}, error) { return nil, errors.New("transient") }
	_ = rc.reconcileDir(dirInode) // attrFetchErr defers retry and must preserve fullAttrs
	rc.testReadAttrs = origReadAttrs

	noop := requeueFunc(func(uint64) {})
	rc.keyspaceRequeue.Store(&noop)
	origReadDir := rc.testReadDirRaw
	rc.testReadDirRaw = func(d uint64) (map[string]string, error) {
		out, err := origReadDir(d)
		// Bump on every try so try 4 (strict=false) hits requeueAfterPublicationRace returning nil.
		rc.lifecycleMu.Lock()
		rc.publicationGeneration++
		rc.lifecycleMu.Unlock()
		return out, err
	}
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("pub-race nil return: %v", err)
	}
	rc.testReadDirRaw = origReadDir
	rc.keyspaceRequeue.Store(nil)
	if e := s.LookupByPath("Renders/frame_0007.exr"); e == nil || e.Size == 77777 {
		t.Fatalf("pub-race should not have published yet: %+v", e)
	}

	*fetched = nil
	if err := rc.reconcileDir(dirInode); err != nil || len(*fetched) != count {
		t.Fatalf("preserved fullAttrs err=%v fetched=%d, want %d", err, len(*fetched), count)
	}
	if e := s.LookupByPath("Renders/frame_0007.exr"); e == nil || e.Size != 77777 {
		t.Fatalf("preserved fullAttrs missed edit: %+v", e)
	}
	*fetched = nil
	if err := rc.reconcileDir(dirInode); err != nil || len(*fetched) != 0 {
		t.Fatalf("post-clean selective err=%v fetched=%d, want 0", err, len(*fetched))
	}
}

// TestCM1LargeDirCoalescerPacingAndSelfReads verifies smooth linear scaling,
// external-event pacing without delaying small dirs, HurryFolder immediacy,
// and that internal co.add self-reads bypass large-folder pacing.
func TestCM1LargeDirCoalescerPacingAndSelfReads(t *testing.T) {
	prev := largeDirPacingThreshold
	largeDirPacingThreshold = 10
	t.Cleanup(func() { largeDirPacingThreshold = prev })

	d10, m10 := largeDirTuningForClass(classLAN, 10)
	d15, m15 := largeDirTuningForClass(classLAN, 15)
	d100, m100 := largeDirTuningForClass(classLAN, 100)
	td100, tm100 := largeDirTuningForClass(classTunnel, 100)
	if !(d10 < d15 && d15 < d100 && m10 < m15 && m15 < m100 && d100 < td100 && m100 < tm100) {
		t.Fatalf("unexpected tuning: 10=(%v,%v) 15=(%v,%v) 100=(%v,%v) tun=(%v,%v)",
			d10, m10, d15, m15, d100, m100, td100, tm100)
	}

	s, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, e := range []*Entry{
		MakeEntry("Big", true, 0, time.Unix(1700000000, 0), 500),
		MakeEntry("Small", true, 0, time.Unix(1700000000, 0), 600),
		MakeEntry("Small/a.txt", false, 10, time.Unix(1700000000, 0), 2001),
	} {
		if err := s.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 15; i++ {
		if err := s.Insert(MakeEntry(fmt.Sprintf("Big/f%02d.exr", i), false, 10, time.Unix(1700000000, 0), uint64(1000+i))); err != nil {
			t.Fatal(err)
		}
	}
	rc := &RedisClient{store: s, stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	smallCh, bigCh := make(chan struct{}, 2), make(chan struct{}, 2)
	rc.testReconcileDir = func(ino uint64) error {
		if ino == 600 {
			smallCh <- struct{}{}
		} else if ino == 500 {
			bigCh <- struct{}{}
		}
		return nil
	}
	co := newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning { return coalescerTuning{debounce: 40 * time.Millisecond, maxWait: 100 * time.Millisecond, burstCeiling: 200} }
	rc.dirFeed.Store(co)
	defer func() { rc.dirFeed.Store(nil); co.stop() }()

	co.event(500)
	co.event(600)
	select {
	case <-smallCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("small folder 600 delayed by large folder 500")
	}
	select {
	case <-bigCh:
		t.Fatal("large folder 500 flushed prematurely without HurryFolder")
	default:
	}
	if !rc.HurryFolder(500, time.Second) {
		t.Fatal("HurryFolder(500) did not flush large folder")
	}
	<-bigCh

	// Internal self-read (co.add) must NOT be delayed by large-folder pacing.
	co.add(500)
	select {
	case <-bigCh:
	case <-time.After(400 * time.Millisecond):
		t.Fatal("internal co.add(500) self-read was slowed by large-folder pacing")
	}
}
