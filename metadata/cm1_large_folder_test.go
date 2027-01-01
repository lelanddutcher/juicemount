package metadata

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func encodeTestAttrNlink(mtime, size int64, nlink uint32) []byte {
	b := make([]byte, 71)
	copy(b, encodeTestAttr(mtime, size))
	binary.BigEndian.PutUint32(b[47:], nlink)
	return b
}

func newCM1TestHarness(t *testing.T, dirInode uint64, count int) (*Store, *RedisClient, map[string]string, map[string][]byte) {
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

	raw := make(map[string]string, count)
	attrs := make(map[string][]byte, count)
	for i := 0; i < count; i++ {
		ino := uint64(1000 + i)
		name := fmt.Sprintf("frame_%04d.exr", i)
		raw[name] = string(encodeDirChild(ino, jfsTypeFile))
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
	return s, rc, raw, attrs
}

// TestCM1SelectiveMGetSkipsUnchangedChildren verifies that on large folders
// (> dirSelectiveAttrThreshold), reconcileDir skips MGET for unchanged mirrored
// children while still fetching new, replaced, LocalOnly, !MtimeNsecKnown, and
// upload-pending children, and still pruning deleted entries with 0 MGETs.
func TestCM1SelectiveMGetSkipsUnchangedChildren(t *testing.T) {
	prevThresh := dirSelectiveAttrThreshold
	dirSelectiveAttrThreshold = 10
	t.Cleanup(func() { dirSelectiveAttrThreshold = prevThresh })

	const dirInode = 500
	const count = 40
	s, rc, raw, attrs := newCM1TestHarness(t, dirInode, count)

	var mu sync.Mutex
	var fetched []string
	var mgetCalls int
	rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		mu.Lock()
		mgetCalls++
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

	// Cold populate fetches all 40 children.
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("cold reconcileDir: %v", err)
	}
	if len(fetched) != count {
		t.Fatalf("cold populate fetched %d keys, want %d", len(fetched), count)
	}

	// Mutate 5 distinct edge cases, leaving 35 children untouched:
	// 1) New file
	raw["frame_new.exr"] = string(encodeDirChild(9001, jfsTypeFile))
	attrs["i9001"] = encodeTestAttrNlink(1700000100, 12345, 1)
	// 2) Replaced inode at existing name (frame_0000.exr: 1000 -> 9002)
	raw["frame_0000.exr"] = string(encodeDirChild(9002, jfsTypeFile))
	attrs["i9002"] = encodeTestAttrNlink(1700000101, 22222, 1)
	// 3) LocalOnly child (frame_0001.exr, inode 1001)
	lo := MakeEntry("Renders/frame_0001.exr", false, 50, time.Unix(1700000000, 0), 1001)
	lo.LocalOnly = true
	lo.MtimeNsecKnown = true
	if err := s.Insert(lo); err != nil {
		t.Fatal(err)
	}
	attrs["i1001"] = encodeTestAttrNlink(1700000102, 33333, 1)
	// 4) !MtimeNsecKnown child (frame_0002.exr, inode 1002 — e.g. from pub/sub)
	noNs := MakeEntry("Renders/frame_0002.exr", false, 60, time.Unix(1700000000, 0), 1002)
	noNs.MtimeNsecKnown = false
	if err := s.Insert(noNs); err != nil {
		t.Fatal(err)
	}
	attrs["i1002"] = encodeTestAttrNlink(1700000103, 44444, 1)
	// 5) Pending upload child (frame_0003.exr, inode 1003)
	rc.SetUploadProbe(func(p string) bool { return p == "Renders/frame_0003.exr" })

	fetched, mgetCalls = nil, 0
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("incremental reconcileDir: %v", err)
	}
	slices.Sort(fetched)
	wantKeys := []string{"i1001", "i1002", "i1003", "i9001", "i9002"}
	if !slices.Equal(fetched, wantKeys) || mgetCalls != 1 {
		t.Fatalf("selective MGET fetched=%v (calls=%d), want %v (1 call)", fetched, mgetCalls, wantKeys)
	}
	if e := s.LookupByPath("Renders/frame_new.exr"); e == nil || e.Inode != 9001 || e.Size != 12345 {
		t.Fatalf("new file mismatch: %+v", e)
	}
	if e := s.LookupByPath("Renders/frame_0000.exr"); e == nil || e.Inode != 9002 || e.Size != 22222 {
		t.Fatalf("replaced file mismatch: %+v", e)
	}
	if e := s.LookupByPath("Renders/frame_0001.exr"); e == nil || e.LocalOnly || e.Size != 33333 {
		t.Fatalf("LocalOnly file not confirmed: %+v", e)
	}
	if e := s.LookupByPath("Renders/frame_0002.exr"); e == nil || !e.MtimeNsecKnown || e.Size != 44444 {
		t.Fatalf("!MtimeNsecKnown file not refreshed: %+v", e)
	}
	// Pending upload must remain untouched (protected by leaveUnsentSavesObserved).
	if e := s.LookupByPath("Renders/frame_0003.exr"); e == nil || e.Size != 4099 {
		t.Fatalf("pending upload unexpectedly altered: %+v", e)
	}
	rc.SetUploadProbe(nil)

	// Delete one file with no additions -> 0 MGET calls, entry cleanly pruned.
	delete(raw, "frame_0010.exr")
	fetched, mgetCalls = nil, 0
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("delete-only reconcileDir: %v", err)
	}
	if mgetCalls != 0 || len(fetched) != 0 {
		t.Fatalf("delete-only reconcile issued %d MGET calls (%v), want 0", mgetCalls, fetched)
	}
	if e := s.LookupByPath("Renders/frame_0010.exr"); e != nil {
		t.Fatalf("deleted frame_0010.exr survived scoped prune: %+v", e)
	}
}

// TestCM1SelectiveMGetHardLinks verifies that adding a hard link in the same
// large folder deduplicates MGET to 1 key for the shared inode and assigns a
// temporary apart inode to the second name without clobbering the first.
func TestCM1SelectiveMGetHardLinks(t *testing.T) {
	prevThresh := dirSelectiveAttrThreshold
	dirSelectiveAttrThreshold = 10
	t.Cleanup(func() { dirSelectiveAttrThreshold = prevThresh })

	const dirInode = 500
	s, rc, raw, attrs := newCM1TestHarness(t, dirInode, 25)
	var fetched []string
	rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		fetched = append(fetched, keys...)
		out := make([]interface{}, len(keys))
		for i, k := range keys {
			if b, ok := attrs[k]; ok {
				out[i] = string(b)
			}
		}
		return out, nil
	}
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("populate: %v", err)
	}

	// Add same-folder hard link to existing frame_0005.exr (inode 1005).
	raw["frame_0005_link.exr"] = string(encodeDirChild(1005, jfsTypeFile))
	attrs["i1005"] = encodeTestAttrNlink(1700000200, 4101, 2)

	fetched = nil
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("hard-link reconcileDir: %v", err)
	}
	if !slices.Equal(fetched, []string{"i1005"}) {
		t.Fatalf("hard-link reconcile fetched %v, want [i1005]", fetched)
	}
	orig := s.LookupByPath("Renders/frame_0005.exr")
	link := s.LookupByPath("Renders/frame_0005_link.exr")
	if orig == nil || link == nil {
		t.Fatalf("hard-link pair missing: orig=%+v link=%+v", orig, link)
	}
	if orig.Inode != 1005 || !syntheticInode(link.Inode) {
		t.Fatalf("hard-link inodes wrong: orig=%d link=%d (want 1005 + synthetic)", orig.Inode, link.Inode)
	}
	if vol, ok := s.FileOnVolume(link.Inode); !ok || vol != 1005 {
		t.Fatalf("apart inode mapping wrong: vol=%d ok=%v, want 1005", vol, ok)
	}
}

// TestCM1AttrPushOffAndFullAttrsFallback verifies that when i* attr push is
// disabled (noAttrFeed or JM_METADATA_ATTR_PUSH=0) or when fullAttrs is
// requested (markDirNeedsFullAttrs), reconcileDir fetches all children so
// in-place edits are never missed.
func TestCM1AttrPushOffAndFullAttrsFallback(t *testing.T) {
	prevThresh := dirSelectiveAttrThreshold
	dirSelectiveAttrThreshold = 10
	t.Cleanup(func() { dirSelectiveAttrThreshold = prevThresh })

	const dirInode = 500
	const count = 20
	s, rc, _, attrs := newCM1TestHarness(t, dirInode, count)
	var fetchedCount atomic.Int32
	rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		fetchedCount.Add(int32(len(keys)))
		out := make([]interface{}, len(keys))
		for i, k := range keys {
			if b, ok := attrs[k]; ok {
				out[i] = string(b)
			}
		}
		return out, nil
	}
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("populate: %v", err)
	}

	// 1) noAttrFeed=true falls back to full MGET.
	rc.noAttrFeed.Store(true)
	attrs["i1005"] = encodeTestAttrNlink(1700000300, 99999, 1)
	fetchedCount.Store(0)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("noAttrFeed reconcileDir: %v", err)
	}
	if got := fetchedCount.Load(); got != count {
		t.Fatalf("noAttrFeed fetched %d keys, want %d", got, count)
	}
	if e := s.LookupByPath("Renders/frame_0005.exr"); e == nil || e.Size != 99999 {
		t.Fatalf("noAttrFeed did not update edited file: %+v", e)
	}
	rc.noAttrFeed.Store(false)

	// 2) JM_METADATA_ATTR_PUSH=0 falls back to full MGET.
	t.Setenv("JM_METADATA_ATTR_PUSH", "0")
	attrs["i1006"] = encodeTestAttrNlink(1700000301, 88888, 1)
	fetchedCount.Store(0)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("attr-push=0 reconcileDir: %v", err)
	}
	if got := fetchedCount.Load(); got != count {
		t.Fatalf("JM_METADATA_ATTR_PUSH=0 fetched %d keys, want %d", got, count)
	}
	if e := s.LookupByPath("Renders/frame_0006.exr"); e == nil || e.Size != 88888 {
		t.Fatalf("JM_METADATA_ATTR_PUSH=0 did not update edited file: %+v", e)
	}
	t.Setenv("JM_METADATA_ATTR_PUSH", "1")

	// 3) markDirNeedsFullAttrs forces one full-attr pass, then returns to selective.
	rc.markDirNeedsFullAttrs(dirInode)
	attrs["i1007"] = encodeTestAttrNlink(1700000302, 77777, 1)
	fetchedCount.Store(0)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("fullAttrs reconcileDir: %v", err)
	}
	if got := fetchedCount.Load(); got != count {
		t.Fatalf("markDirNeedsFullAttrs fetched %d keys, want %d", got, count)
	}
	if e := s.LookupByPath("Renders/frame_0007.exr"); e == nil || e.Size != 77777 {
		t.Fatalf("markDirNeedsFullAttrs did not update edited file: %+v", e)
	}
	// Next unchanged reconcile returns to selective (0 keys fetched).
	fetchedCount.Store(0)
	if err := rc.reconcileDir(dirInode); err != nil {
		t.Fatalf("post-fullAttrs reconcileDir: %v", err)
	}
	if got := fetchedCount.Load(); got != 0 {
		t.Fatalf("post-fullAttrs unchanged reconcile fetched %d keys, want 0", got)
	}
}

// TestCM1LargeDirCoalescerPacingAndHurry verifies that large directories get a
// wider background debounce without delaying small directories, and that
// HurryFolder still reconciles a large directory immediately on demand.
func TestCM1LargeDirCoalescerPacingAndHurry(t *testing.T) {
	prevPacing := largeDirPacingThreshold
	largeDirPacingThreshold = 10
	t.Cleanup(func() { largeDirPacingThreshold = prevPacing })

	// Tuning monotonicity across classes and folder sizes.
	lan5kD, lan5kM := largeDirTuningForClass(classLAN, 10)
	lan50kD, lan50kM := largeDirTuningForClass(classLAN, 100)
	tun50kD, tun50kM := largeDirTuningForClass(classTunnel, 100)
	if !(lan5kD < lan50kD && lan5kM < lan50kM && lan50kD < tun50kD && lan50kM < tun50kM) {
		t.Fatalf("unexpected largeDirTuning scaling: lan5k=(%v,%v) lan50k=(%v,%v) tun50k=(%v,%v)",
			lan5kD, lan5kM, lan50kD, lan50kM, tun50kD, tun50kM)
	}

	s, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Insert(MakeEntry("Big", true, 0, time.Unix(1700000000, 0), 500)); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(MakeEntry("Small", true, 0, time.Unix(1700000000, 0), 600)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 15; i++ {
		if err := s.Insert(MakeEntry(fmt.Sprintf("Big/f%02d.exr", i), false, 10, time.Unix(1700000000, 0), uint64(1000+i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Insert(MakeEntry("Small/a.txt", false, 10, time.Unix(1700000000, 0), 2001)); err != nil {
		t.Fatal(err)
	}

	rc := &RedisClient{store: s, stopCh: make(chan struct{})}
	defer close(rc.stopCh)
	var mu sync.Mutex
	var reconciled []uint64
	smallDone := make(chan struct{}, 1)
	bigDone := make(chan struct{}, 1)
	rc.testReconcileDir = func(ino uint64) error {
		mu.Lock()
		reconciled = append(reconciled, ino)
		mu.Unlock()
		if ino == 600 {
			select {
			case smallDone <- struct{}{}:
			default:
			}
		} else if ino == 500 {
			select {
			case bigDone <- struct{}{}:
			default:
			}
		}
		return nil
	}

	co := newInodeCoalescer(rc)
	co.tuningFn = func() coalescerTuning {
		return coalescerTuning{debounce: 40 * time.Millisecond, maxWait: 100 * time.Millisecond, burstCeiling: 200}
	}
	rc.dirFeed.Store(co)
	defer func() {
		rc.dirFeed.Store(nil)
		co.stop()
	}()

	// Event on both large (500) and small (600): small must flush promptly while
	// large stays queued under slowQuiet (>= 1s).
	co.event(500)
	co.event(600)
	select {
	case <-smallDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("small folder 600 was delayed by large folder 500")
	}
	mu.Lock()
	gotBeforeHurry := slices.Clone(reconciled)
	mu.Unlock()
	if !slices.Equal(gotBeforeHurry, []uint64{600}) {
		t.Fatalf("before hurry reconciled=%v, want [600] (500 should wait for large-dir pacing)", gotBeforeHurry)
	}

	// HurryFolder must flush large folder 500 immediately on demand.
	if !rc.HurryFolder(500, time.Second) {
		t.Fatal("HurryFolder(500) did not flush large folder on demand")
	}
	select {
	case <-bigDone:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("large folder 500 reconcile did not complete after HurryFolder")
	}
}
