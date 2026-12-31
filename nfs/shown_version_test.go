package nfs

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// readThenOffline is an app that read media/clip.mov, so it knows the blocks of it, and
// then lost its link. unheard changes the file before that, and the news of it is lost.
func readThenOffline(t *testing.T, unheard func(x *boundCacheFixture, dest string)) (x *boundCacheFixture, spool *SpoolStore, d *Drainer, dest string) {
	t.Helper()
	fixConflictClock(t)
	useSpoolFixtureMutationBound(t)
	x = newBoundCacheFixture(t)
	x.jfs.handler.SetRedisClient(x.rc)
	truthfulRedis(t, x.jfs, x.fuseRoot, true)
	dest = filepath.Join(x.fuseRoot, "media/clip.mov")
	stamp := time.Unix(1700000000, 123)
	if err := os.Chtimes(dest, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Lstat(dest, &st); err != nil {
		t.Fatal(err)
	}
	attr := meta.Attr{Typ: meta.TypeFile, Parent: 2, Length: uint64(len(x.want)), Mtime: 1700000000, Mtimensec: 123,
		Ctime: st.Ctim.Sec, Ctimensec: uint32(st.Ctim.Nsec)}
	if err := x.rdb.Set(t.Context(), boundInodeKey(), attr.Marshal(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	cf := openBoundCacheFile(t, x)
	if n, err := cf.ReadAt(make([]byte, len(x.want)), 0); err != nil || n != len(x.want) || cf.lease != nil {
		t.Fatalf("the read of the old file: %d %v", n, err)
	}
	if err := cf.Close(); err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(x.store.DB()); err != nil {
		t.Fatal(err)
	}
	var err error
	if spool, err = NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(x.store.DB())); err != nil {
		t.Fatal(err)
	}
	if d, err = NewDrainer(spool, DrainerConfig{FuseRoot: x.fuseRoot, MaxAttempts: 5, BackoffBase: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	x.jfs.handler.SetSpool(spool, nil) // no upload before the link is back
	d.ns = x.jfs.handler
	x.store.NoteHeard(time.Now())
	if unheard != nil {
		unheard(x, dest)
	}
	x.session.SetOnline(false)
	pin.SetOffline(true)
	return x, spool, d, dest
}

func (x *boundCacheFixture) linkIsBack(t *testing.T, spool *SpoolStore, d *Drainer) {
	reattachSpoolForTest(t, x.jfs.handler, spool, d)
	pin.SetOffline(false)
	x.session.SetOnline(true)
}

// finishSave ends the writing of a save at once, which the app does after a pause.
func finishSave(t *testing.T, spool *SpoolStore, name string) {
	t.Helper()
	e, _ := spool.LookupActive(name)
	if e == nil {
		t.Fatalf("no save of %s", name)
	}
	if err := e.Finalize(); err != nil {
		t.Fatal(err)
	}
}

// otherBlocks gives the file one more list entry, as a write or a compaction does.
func (x *boundCacheFixture) otherBlocks(t *testing.T) {
	t.Helper()
	var record [24]byte
	binary.BigEndian.PutUint64(record[4:12], 99)
	binary.BigEndian.PutUint32(record[12:16], uint32(len(x.want)))
	binary.BigEndian.PutUint32(record[20:24], uint32(len(x.want)))
	if err := x.rdb.RPush(t.Context(), boundChunkKey(0), string(record[:])).Err(); err != nil {
		t.Fatal(err)
	}
}

// otherRights changes the rights of the file after this Mac read it. The feed answered after
// that, so the change time does not say "a teammate's": only the blocks can tell.
func otherRights(t *testing.T) func(x *boundCacheFixture, dest string) {
	return func(x *boundCacheFixture, dest string) {
		if err := os.Chmod(dest, 0o640); err != nil {
			t.Fatal(err)
		}
		// Ensure NoteHeard's timestamp lies strictly past APFS nanosecond st.Ctim
		// on macOS, where time.Now() wall clock is quantized to whole microseconds.
		time.Sleep(time.Millisecond)
		x.store.NoteHeard(time.Now())
	}
}

// An offline save over a file that this Mac had read waits like every other save, and
// goes up. A teammate's version stays, also one with the length and the date of the
// old file; what is not a change does not make a second file.
func TestOfflineSaveOverAFileThatWasRead(t *testing.T) {
	theirs := bytes.Repeat([]byte{'T'}, 65536)
	stamp := time.Unix(1700000000, 123)
	write := func(x *boundCacheFixture, dest string) {
		if err := os.WriteFile(dest, theirs, 0); err != nil {
			t.Fatal(err)
		}
		x.otherBlocks(t)
	}
	writeOldDate := func(x *boundCacheFixture, dest string) {
		write(x, dest)
		if err := os.Chtimes(dest, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		unheard, after func(x *boundCacheFixture, dest string) // before and after the link goes
		conflict       bool
	}{
		"nothing changed":                                 {},
		"the server packed the blocks":                    {after: func(x *boundCacheFixture, _ string) { x.otherBlocks(t) }},
		"the rights changed after the read":               {unheard: otherRights(t)},
		"a teammate wrote":                                {after: write, conflict: true},
		"a teammate wrote, and set the date back":         {after: writeOldDate, conflict: true},
		"a teammate wrote and set the date back, unheard": {unheard: writeOldDate, conflict: true},
	} {
		t.Run(name, func(t *testing.T) {
			x, spool, d, dest := readThenOffline(t, tc.unheard)
			const file, temp = "media/clip.mov", "media/clip.mov.tmp"
			var ours []byte
			for _, text := range []string{"the first save", "the last save, a longer one"} {
				ours = []byte(text)
				simulateNFSCreateThenWrite(t, x.jfs, temp, ours, len(ours))
				if err := x.jfs.Rename(temp, file); err != nil {
					t.Fatal(err)
				}
			}
			row, err := spool.Meta().LookupByPath(file)
			if err != nil {
				t.Fatal(err)
			}
			base, _, err := spool.Meta().DrainBase(row.ID)
			if err != nil || base.Kind != metadata.SpoolBaseReplace || base.Ino != x.ino || base.Blocks == "" || base.BlocksCtimeNs == 0 {
				t.Fatalf("the save does not know the file that it replaces: %+v %v", base, err)
			}
			var special int
			if err := x.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE replacement_witness IS NOT NULL OR replacement_publication_required<>0) +
 (SELECT count(*) FROM spool_replacement_publications)`).Scan(&special); err != nil || special != 0 {
				t.Fatalf("%d saves wait in a way of their own: %v", special, err)
			}
			if tc.after != nil {
				tc.after(x, dest)
			}
			there, err := os.ReadFile(dest)
			if err != nil {
				t.Fatal(err)
			}
			x.linkIsBack(t, spool, d)
			finishSave(t, spool, file)
			probeDrainLoop(d)

			if tc.conflict {
				if got, _ := os.ReadFile(dest); !bytes.Equal(got, there) {
					t.Fatalf("the teammate's version is gone: %.40q", got)
				}
				beside := wentBeside(t, spool, file).Copy
				if got, _ := os.ReadFile(filepath.Join(x.fuseRoot, beside)); !bytes.Equal(got, ours) {
					t.Fatalf("the save is not beside it: %.40q", got)
				}
				return
			}
			if got, _ := os.ReadFile(dest); !bytes.Equal(got, ours) {
				t.Fatalf("the server has %.40q", got)
			}
			if list, _ := filepath.Glob(filepath.Join(x.fuseRoot, "media/*conflict*")); len(list) != 0 {
				t.Fatalf("a second file of an own save: %v", list)
			}
			if row = mustRow(t, spool, row.ID); row.DrainState != metadata.DrainDone {
				t.Fatalf("the save is %s (%q)", row.DrainState, row.LastError)
			}
		})
	}
}

// Without an answer about the blocks the save waits. It replaces nothing.
func TestOfflineSaveWaitsForTheAnswerAboutTheBlocks(t *testing.T) {
	x, spool, d, dest := readThenOffline(t, otherRights(t))
	const file, temp = "media/clip.mov", "media/clip.mov.tmp"
	simulateNFSCreateThenWrite(t, x.jfs, temp, []byte("ours"), 4)
	if err := x.jfs.Rename(temp, file); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	x.linkIsBack(t, spool, d)
	dead, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", x.store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dead.Stop)
	x.jfs.handler.SetRedisClient(dead)
	finishSave(t, spool, file)
	drainOnce(t, d)
	if now, _ := os.ReadFile(dest); !bytes.Equal(now, before) {
		t.Fatalf("the save replaced a file that nobody compared: %.40q", now)
	}
	if list, _ := filepath.Glob(filepath.Join(x.fuseRoot, "media/*conflict*")); len(list) != 0 {
		t.Fatalf("a conflict copy without an answer: %v", list)
	}
	x.jfs.handler.SetRedisClient(x.rc)
	if _, err := x.store.DB().Exec(`UPDATE spool_entries SET retry_after_ns=0`); err != nil { // the pause is over
		t.Fatal(err)
	}
	probeDrainLoop(d)
	if now, _ := os.ReadFile(dest); string(now) != "ours" {
		row, _ := spool.Meta().LookupByPath(file)
		t.Fatalf("the save does not go up after the answer: %+v", row)
	}
}

// The mount can hold the old bytes of a file from a run of the app before this one.
// When a teammate's version stays at the name, the mount drops them, also when this run
// never opened the file.
func TestTeammatesVersionIsReadAgainAfterAStart(t *testing.T) {
	const name = "edit.prproj"
	jfs, _, d, root, k := startStaleVolume(t)
	refreshed := make(chan uint64, 10)
	jfs.handler.contentRefresh = newContentRefresher(func(ino uint64, _ string) error { refreshed <- ino; return nil })
	dest := filepath.Join(root, name)
	putListed(t, jfs, dest, name, patternedPayload(900, 1))
	ours, theirs := patternedPayload(900, 2), patternedPayload(900, 7)
	simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
	if err := jfs.Rename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	k.change(dest, func(dest string) { overwrite(t, dest, theirs, true) })
	ino := inodeOfPath(t, dest)
	finishSave(t, jfs.handler.spool.Load(), name)
	drainAllForTest(t, d)
	wantFiles(t, dest, theirs, ours)
	select {
	case got := <-refreshed:
		if got != ino {
			t.Fatalf("file %d was refreshed, not %d", got, ino)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the mount still has the old bytes")
	}
}

// The kernel can describe a file as it was before a teammate's change. Which version it
// is, is asked for the file that the server has.
func TestTheServerSaysWhichFileIsCompared(t *testing.T) {
	const name = "edit.prproj"
	jfs, spool, d, root, k := startStaleVolume(t)
	dest := filepath.Join(root, name)
	putListed(t, jfs, dest, name, patternedPayload(900, 1))
	changedAt := func() int64 {
		var st unix.Stat_t
		if err := unix.Lstat(dest, &st); err != nil {
			t.Fatal(err)
		}
		return st.Ctim.Nano()
	}
	known := changedAt()
	k.change(dest, func(dest string) { overwrite(t, dest, patternedPayload(900, 7), true) })
	// The feed answered after that, so the change time alone does not say "a teammate's".
	jfs.handler.store.NoteHeard(time.Now())
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	simulateNFSCreateThenWrite(t, jfs, name+".tmp", patternedPayload(900, 2), 1<<20)
	if err := jfs.Rename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	pin.SetOffline(false)
	finishSave(t, spool, name)
	row, err := spool.Meta().LookupByPath(name)
	if err != nil {
		t.Fatal(err)
	}
	base, _, err := spool.Meta().DrainBase(row.ID)
	if err != nil {
		t.Fatal(err)
	}
	noteBlocks(t, jfs.handler.store, row.ID, base, known, make([]byte, 32))
	if ok, err := spool.Meta().MarkDrainingWithoutProjectLease(row.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	_, compared, _, _ := d.openDrainTargetOnce(d.nsRoute(), mustRow(t, spool, row.ID), dest, leaseDecision{held: true}, time.Now(), &ownBytes{}, nil, "")
	if compared == nil || compared.Ctim.Nano() != changedAt() {
		t.Fatalf("the file that is compared is %+v, and the server's changed at %d", compared, changedAt())
	}
}

// noteBlocks gives the save the lists and the change time that this Mac knew of the file
// that it replaces (addShownBlocks).
func noteBlocks(t *testing.T, store *metadata.Store, row int64, base metadata.SpoolBase, ctime int64, digest []byte) {
	t.Helper()
	var raw []byte
	for _, v := range []int64{int64(base.Ino), base.MtimeNs, base.Len, ctime} { //nolint:gosec // read back the same way
		raw = binary.BigEndian.AppendUint64(raw, uint64(v)) //nolint:gosec // the same
	}
	if _, err := store.DB().Exec(`UPDATE spool_entries SET base_blocks=? WHERE id=?`, append(raw, digest...), row); err != nil {
		t.Fatal(err)
	}
}
