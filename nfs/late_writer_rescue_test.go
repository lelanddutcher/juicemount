package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	jfsmeta "github.com/juicedata/juicefs/pkg/meta"
	jfsvfs "github.com/juicedata/juicefs/pkg/vfs"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// SAVE-27 PART (a): When stage.replace.ctimeNs == 0 (e.g. a base built from
// shownBase/baseNow), a teammate editing the destination in place with the
// SAME size and SAME mtime (changing only ctime) between the look and the
// rename must NEVER be clobbered on the EBUSY retry.
func TestReplaceAtNameCtimeZeroRetryNeverClobbersTeammate(t *testing.T) {
	t.Run("fuse", func(t *testing.T) {
		const size = 4096
		ours := patternedPayload(size, 2)
		theirs := patternedPayload(size, 7)
		e := startTwoEditors(t, size)
		e.save(ours)
		row, err := e.spool.Meta().LookupByPath(e.name)
		if err != nil {
			t.Fatal(err)
		}
		var st unix.Stat_t
		if err := unix.Lstat(e.dest, &st); err != nil {
			t.Fatal(err)
		}
		if err := e.spool.Meta().SetWaitingBase(row.ID, metadata.SpoolBase{
			Kind:    metadata.SpoolBaseReplace,
			Ino:     uint64(st.Ino),
			MtimeNs: st.Mtim.Nano(),
			CtimeNs: 0,
			Len:     st.Size,
		}); err != nil {
			t.Fatal(err)
		}
		// Teammate writes same length & restores mtime right between look and rename.
		e.c.change = func(metadata.FileNow) {
			e.k.change(e.dest, func(dest string) {
				overwrite(t, dest, theirs, true)
			})
		}
		e.drain()
		got, err := os.ReadFile(e.dest)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, theirs) {
			t.Fatalf("teammate version was clobbered on FUSE (dest has ours=%v, theirs=%v)",
				bytes.Equal(got, ours), bytes.Equal(got, theirs))
		}
		c := wentBeside(t, e.spool, e.name)
		copyBytes, err := os.ReadFile(filepath.Join(filepath.Dir(e.dest), path.Base(c.Copy)))
		if err != nil || !bytes.Equal(copyBytes, ours) {
			t.Fatalf("our conflict copy %q: err=%v matchesOurs=%v", c.Copy, err, bytes.Equal(copyBytes, ours))
		}
	})

	t.Run("direct", func(t *testing.T) {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
		fixConflictClock(t)
		f := newPubDirectFixture(t, "")
		orig := []byte("original-1234567")
		ours := []byte("ours-new-1234567")
		theirs := []byte("theirs!!-1234567")
		f.cl.mu.Lock()
		a := f.cl.add(60, "doc.txt", wire.Attr{
			Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
			Nlink: 1, Size: uint64(len(orig)), Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
		})
		f.cl.data[a.Inode] = append([]byte(nil), orig...)
		f.cl.mu.Unlock()
		if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, int64(len(orig)), time.Unix(3000, 0), a.Inode)); err != nil {
			t.Fatal(err)
		}
		f.createSpooledFile(t, "w/doc.tmp", ours, 0o644)
		if err := (&juiceFS{handler: f.h}).Rename("w/doc.tmp", "w/doc.txt"); err != nil {
			t.Fatal(err)
		}
		row, err := f.spool.Meta().LookupByPath("w/doc.txt")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.spool.Meta().SetWaitingBase(row.ID, metadata.SpoolBase{
			Kind: metadata.SpoolBaseReplace, Ino: a.Inode, MtimeNs: 3000 * 1e9, CtimeNs: 0, Len: int64(len(orig)),
		}); err != nil {
			t.Fatal(err)
		}
		changed := false
		betweenLookAndRename = func(over metadata.FileNow) {
			if changed {
				return
			}
			changed = true
			f.cl.mu.Lock()
			defer f.cl.mu.Unlock()
			cur := f.cl.attrs[a.Inode]
			cur.Ctime = 4000 * 1e9
			f.cl.attrs[a.Inode] = cur
			f.cl.data[a.Inode] = append([]byte(nil), theirs...)
		}
		defer func() { betweenLookAndRename = nil }()
		drainAllForTest(t, f.drainer)
		got, _ := f.cl.fileBytes("w/doc.txt")
		if !bytes.Equal(got, theirs) {
			t.Fatalf("teammate version was clobbered on Direct (dest=%q, want=%q)", got, theirs)
		}
		c := wentBeside(t, f.spool, "w/doc.txt")
		copyBytes, ok := f.cl.fileBytes(c.Copy)
		if !ok || !bytes.Equal(copyBytes, ours) {
			t.Fatalf("our conflict copy %q: ok=%v bytes=%q want=%q", c.Copy, ok, copyBytes, ours)
		}
	})
}

// A spurious EBUSY (e.g. JuiceFS restarted and lost its in-memory rename
// expectation) when the destination file has NOT changed must still retry and
// replace cleanly without creating a false conflict copy.
func TestReplaceAtNameRetrySucceedsWhenDestinationUnchanged(t *testing.T) {
	t.Run("fuse", func(t *testing.T) {
		const size = 2048
		ours := patternedPayload(size, 5)
		e := startTwoEditors(t, size)
		e.save(ours)
		// Drop the in-memory expectation once between look and rename without
		// touching the file on disk (simulating a JuiceFS restart -> EBUSY).
		origRename := drainRenameReplace
		var dropped atomic.Bool
		drainRenameReplace = func(from, to string) error {
			if !dropped.Swap(true) {
				return syscall.EBUSY
			}
			return origRename(from, to)
		}
		t.Cleanup(func() { drainRenameReplace = origRename })

		e.drain()
		got, err := os.ReadFile(e.dest)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, ours) {
			t.Fatalf("unchanged destination should have been replaced on retry")
		}
		list, err := e.spool.Meta().ListFileConflicts(10)
		if err != nil || len(list) != 0 {
			t.Fatalf("unexpected conflict copies after clean retry: %+v, err=%v", list, err)
		}
	})

	t.Run("direct", func(t *testing.T) {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
		fixConflictClock(t)
		f := newPubDirectFixture(t, "")
		orig := []byte("original-payload")
		ours := []byte("updated-payload!")
		f.cl.mu.Lock()
		a := f.cl.add(60, "doc.txt", wire.Attr{
			Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
			Nlink: 1, Size: uint64(len(orig)), Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
		})
		f.cl.data[a.Inode] = append([]byte(nil), orig...)
		f.cl.mu.Unlock()
		if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, int64(len(orig)), time.Unix(3000, 0), a.Inode)); err != nil {
			t.Fatal(err)
		}
		f.createSpooledFile(t, "w/doc.tmp", ours, 0o644)
		if err := (&juiceFS{handler: f.h}).Rename("w/doc.tmp", "w/doc.txt"); err != nil {
			t.Fatal(err)
		}
		// Wipe the in-memory expectation once between look and rename without
		// modifying doc.txt, so the first rename gets EBUSY and retries.
		var wiped atomic.Bool
		betweenLookAndRename = func(metadata.FileNow) {
			if !wiped.Swap(true) {
				f.cl.mu.Lock()
				clear(f.cl.expects)
				f.cl.mu.Unlock()
			}
		}
		defer func() { betweenLookAndRename = nil }()

		drainAllForTest(t, f.drainer)
		got, _ := f.cl.fileBytes("w/doc.txt")
		if !bytes.Equal(got, ours) {
			t.Fatalf("unchanged destination on Direct was not replaced on retry: got=%q want=%q", got, ours)
		}
		list, err := f.spool.Meta().ListFileConflicts(10)
		if err != nil || len(list) != 0 {
			t.Fatalf("unexpected conflict copies on Direct: %+v, err=%v", list, err)
		}
	})
}

// SAVE-27 PART (b): Post-rename late-writer detection and rescue on both FUSE
// and Direct engines. Covers size growth, same-size mtime change, and delayed
// second-tick ctime change while the displaced inode sits in .trash.
func TestPostRenameLateWriterRescuedOnDrain(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 42)
	type modeCase struct {
		name      string
		lateWrite func(old metadata.FileNow, tick int) (metadata.InodeState, bool)
	}
	cases := []modeCase{
		{
			name: "size_growth_tick1",
			lateWrite: func(old metadata.FileNow, _ int) (metadata.InodeState, bool) {
				return metadata.InodeState{
					Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
					Nlink: 1, Size: old.Size + 512, MtimeNs: old.MtimeNs + int64(time.Second), CtimeNs: old.CtimeNs + int64(time.Second),
				}, true
			},
		},
		{
			name: "same_size_mtime_change_tick1",
			lateWrite: func(old metadata.FileNow, _ int) (metadata.InodeState, bool) {
				return metadata.InodeState{
					Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
					Nlink: 1, Size: old.Size, MtimeNs: old.MtimeNs + 500, CtimeNs: old.CtimeNs + 500,
				}, true
			},
		},
		{
			name: "delayed_ctime_change_tick2",
			lateWrite: func(old metadata.FileNow, tick int) (metadata.InodeState, bool) {
				if tick == 1 {
					return metadata.InodeState{
						Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
						Nlink: 1, Size: old.Size, MtimeNs: old.MtimeNs, CtimeNs: old.CtimeNs + 10,
					}, false
				}
				return metadata.InodeState{
					Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
					Nlink: 1, Size: old.Size, MtimeNs: old.MtimeNs, CtimeNs: old.CtimeNs + 200,
				}, true
			},
		},
	}

	type rescueCall struct {
		trashDir, expectedIno, destParent uint64
		trashName, destName               string
	}

	for _, tc := range cases {
		t.Run("fuse/"+tc.name, func(t *testing.T) {
			const size = 2048
			ours := patternedPayload(size, 3)
			theirsLate := patternedPayload(size+128, 9)
			e := startTwoEditors(t, size)

			var oldSt unix.Stat_t
			if err := unix.Lstat(e.dest, &oldSt); err != nil {
				t.Fatal(err)
			}
			oldNow := fileNow(&oldSt)

			var ticks atomic.Int32
			var mu sync.Mutex
			var calls []rescueCall
			e.d.lateWriters.mu.Lock()
			e.d.lateWriters.delays = []time.Duration{time.Hour, time.Hour}
			e.d.lateWriters.inspect = func(_ context.Context, inode uint64) (metadata.InodeState, error) {
				if inode != oldNow.Inode {
					t.Errorf("inspected unexpected inode %d, want %d", inode, oldNow.Inode)
				}
				tk := int(ticks.Add(1))
				st, _ := tc.lateWrite(oldNow, tk)
				return st, nil
			}
			e.d.lateWriters.rescue = func(_ context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error {
				mu.Lock()
				calls = append(calls, rescueCall{trashDir, expectedIno, destParent, trashName, destName})
				mu.Unlock()
				// Materialize the rescued file on disk so mirror refresh sees it.
				return os.WriteFile(filepath.Join(filepath.Dir(e.dest), destName), theirsLate, 0o644)
			}
			e.d.lateWriters.mu.Unlock()

			e.save(ours)
			e.drain()

			if got := e.d.lateWriters.pendingCount(); got != 1 {
				t.Fatalf("pending late-writer watches = %d, want 1", got)
			}
			e.d.checkLateWritersNow()
			if tc.name == "delayed_ctime_change_tick2" {
				mu.Lock()
				n1 := len(calls)
				mu.Unlock()
				if n1 != 0 {
					t.Fatalf("rescued prematurely on tick 1: %+v", calls)
				}
				e.d.checkLateWritersNow()
			}

			mu.Lock()
			gotCalls := append([]rescueCall(nil), calls...)
			mu.Unlock()
			if len(gotCalls) != 1 {
				t.Fatalf("rescue calls = %d, want 1 (%+v)", len(gotCalls), gotCalls)
			}
			c := gotCalls[0]
			wantTrash := trashEntryName(directRootInode, oldNow.Inode, e.name)
			if c.trashDir != trashHour || c.expectedIno != oldNow.Inode || c.destParent != directRootInode ||
				c.trashName != wantTrash || !strings.Contains(c.destName, "(conflict teammate ") {
				t.Fatalf("unexpected rescue call: %+v (want trashDir=%d ino=%d parent=%d trash=%q)",
					c, trashHour, oldNow.Inode, directRootInode, wantTrash)
			}
			if got := e.d.metrics.LateWritersRescued.Load(); got != 1 {
				t.Fatalf("LateWritersRescued = %d, want 1", got)
			}
			// Original file has our upload; conflict copy has teammate's late write;
			// mirror and file_conflicts both know about the rescued copy.
			if body, err := os.ReadFile(e.dest); err != nil || !bytes.Equal(body, ours) {
				t.Fatalf("dest bytes corrupted: err=%v", err)
			}
			if body, err := os.ReadFile(filepath.Join(filepath.Dir(e.dest), c.destName)); err != nil || !bytes.Equal(body, theirsLate) {
				t.Fatalf("rescued conflict copy missing: err=%v", err)
			}
			if row := e.jfs.handler.store.LookupByPath(c.destName); row == nil {
				t.Fatalf("mirror missing rescued conflict copy %q", c.destName)
			}
			fc := wentBeside(t, e.spool, e.name)
			if fc.Copy != c.destName || fc.Ino != oldNow.Inode {
				t.Fatalf("file_conflicts entry = %+v, want copy=%q ino=%d", fc, c.destName, oldNow.Inode)
			}
		})

		t.Run("direct/"+tc.name, func(t *testing.T) {
			t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
			fixConflictClock(t)
			f := newPubDirectFixture(t, "")
			orig := []byte("original-version-bytes")
			ours := []byte("this-mac-new-version!!")
			theirsLate := []byte("teammate-late-flushed-bytes-after-rename")

			f.cl.mu.Lock()
			a := f.cl.add(60, "doc.txt", wire.Attr{
				Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
				Nlink: 1, Size: uint64(len(orig)), Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
			})
			f.cl.data[a.Inode] = append([]byte(nil), orig...)
			f.cl.mu.Unlock()
			if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, int64(len(orig)), time.Unix(3000, 0), a.Inode)); err != nil {
				t.Fatal(err)
			}
			oldNow := metadata.FileNow{Inode: a.Inode, Regular: true, Size: int64(len(orig)), MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9}

			var ticks atomic.Int32
			var mu sync.Mutex
			var calls []rescueCall
			f.drainer.lateWriters.mu.Lock()
			f.drainer.lateWriters.delays = []time.Duration{time.Hour, time.Hour}
			f.drainer.lateWriters.inspect = func(_ context.Context, inode uint64) (metadata.InodeState, error) {
				if inode != a.Inode {
					t.Errorf("inspected unexpected inode %d, want %d", inode, a.Inode)
				}
				tk := int(ticks.Add(1))
				st, _ := tc.lateWrite(oldNow, tk)
				return st, nil
			}
			f.drainer.lateWriters.rescue = func(_ context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error {
				mu.Lock()
				calls = append(calls, rescueCall{trashDir, expectedIno, destParent, trashName, destName})
				mu.Unlock()
				f.cl.mu.Lock()
				f.cl.attrs[expectedIno] = wire.Attr{
					Inode: expectedIno, Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
					Nlink: 1, Size: uint64(len(theirsLate)), Mtime: 4000 * 1e9, Ctime: 4000 * 1e9,
				}
				f.cl.children[destParent][destName] = expectedIno
				f.cl.data[expectedIno] = append([]byte(nil), theirsLate...)
				f.cl.mu.Unlock()
				return nil
			}
			f.drainer.lateWriters.mu.Unlock()

			f.createSpooledFile(t, "w/doc.tmp", ours, 0o644)
			if err := (&juiceFS{handler: f.h}).Rename("w/doc.tmp", "w/doc.txt"); err != nil {
				t.Fatal(err)
			}
			drainAllForTest(t, f.drainer)

			if got := f.drainer.lateWriters.pendingCount(); got != 1 {
				t.Fatalf("pending late-writer watches = %d, want 1", got)
			}
			f.drainer.checkLateWritersNow()
			if tc.name == "delayed_ctime_change_tick2" {
				mu.Lock()
				n1 := len(calls)
				mu.Unlock()
				if n1 != 0 {
					t.Fatalf("rescued prematurely on tick 1: %+v", calls)
				}
				f.drainer.checkLateWritersNow()
			}

			mu.Lock()
			gotCalls := append([]rescueCall(nil), calls...)
			mu.Unlock()
			if len(gotCalls) != 1 {
				t.Fatalf("rescue calls = %d, want 1 (%+v)", len(gotCalls), gotCalls)
			}
			c := gotCalls[0]
			wantTrash := trashEntryName(60, a.Inode, "doc.txt")
			if c.trashDir != trashHour || c.expectedIno != a.Inode || c.destParent != 60 ||
				c.trashName != wantTrash || !strings.Contains(c.destName, "(conflict teammate ") {
				t.Fatalf("unexpected direct rescue call: %+v", c)
			}
			if got := f.drainer.metrics.LateWritersRescued.Load(); got != 1 {
				t.Fatalf("LateWritersRescued = %d, want 1", got)
			}
			if body, ok := f.cl.fileBytes("w/doc.txt"); !ok || !bytes.Equal(body, ours) {
				t.Fatalf("w/doc.txt = %q, want %q", body, ours)
			}
			rescuedPath := "w/" + c.destName
			if body, ok := f.cl.fileBytes(rescuedPath); !ok || !bytes.Equal(body, theirsLate) {
				t.Fatalf("rescued %q = %q, want %q", rescuedPath, body, theirsLate)
			}
			if row := f.h.store.LookupByPath(rescuedPath); row == nil || row.Inode != a.Inode {
				t.Fatalf("mirror row for %q = %+v, want inode %d", rescuedPath, row, a.Inode)
			}
			fc := wentBeside(t, f.spool, "w/doc.txt")
			if fc.Copy != rescuedPath || fc.Ino != a.Inode {
				t.Fatalf("file_conflicts entry = %+v, want copy=%q ino=%d", fc, rescuedPath, a.Inode)
			}
		})
	}
}

// An unchanged trashed file must NEVER produce a conflict copy, and the
// background watcher goroutine must exit automatically once its schedule ends.
func TestPostRenameUnchangedTrashedFileNotRescued(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 7)
	for _, engine := range []string{"fuse", "direct"} {
		t.Run(engine, func(t *testing.T) {
			var d *Drainer
			var spool *SpoolStore
			var oldNow metadata.FileNow
			var inspectCalls, rescueCalls atomic.Int32

			if engine == "fuse" {
				e := startTwoEditors(t, 1024)
				var st unix.Stat_t
				if err := unix.Lstat(e.dest, &st); err != nil {
					t.Fatal(err)
				}
				oldNow = fileNow(&st)
				d, spool = e.d, e.spool
				d.lateWriters.mu.Lock()
				d.lateWriters.delays = []time.Duration{5 * time.Millisecond, 5 * time.Millisecond}
				d.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
					inspectCalls.Add(1)
					return metadata.InodeState{
						Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
						Nlink: 1, Size: oldNow.Size, MtimeNs: oldNow.MtimeNs, CtimeNs: oldNow.CtimeNs + 5,
					}, nil
				}
				d.lateWriters.rescue = func(_ context.Context, _, _, _ uint64, _, _ string) error {
					rescueCalls.Add(1)
					return nil
				}
				d.lateWriters.mu.Unlock()
				e.save(patternedPayload(1024, 4))
				e.drain()
			} else {
				t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
				fixConflictClock(t)
				f := newPubDirectFixture(t, "")
				orig := []byte("unchanged-orig")
				f.cl.mu.Lock()
				a := f.cl.add(60, "doc.txt", wire.Attr{
					Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
					Nlink: 1, Size: uint64(len(orig)), Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
				})
				f.cl.data[a.Inode] = append([]byte(nil), orig...)
				f.cl.mu.Unlock()
				if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, int64(len(orig)), time.Unix(3000, 0), a.Inode)); err != nil {
					t.Fatal(err)
				}
				oldNow = metadata.FileNow{Inode: a.Inode, Regular: true, Size: int64(len(orig)), MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9}
				d, spool = f.drainer, f.spool
				d.lateWriters.mu.Lock()
				d.lateWriters.delays = []time.Duration{5 * time.Millisecond, 5 * time.Millisecond}
				d.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
					inspectCalls.Add(1)
					return metadata.InodeState{
						Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
						Nlink: 1, Size: oldNow.Size, MtimeNs: oldNow.MtimeNs, CtimeNs: oldNow.CtimeNs + 5,
					}, nil
				}
				d.lateWriters.rescue = func(_ context.Context, _, _, _ uint64, _, _ string) error {
					rescueCalls.Add(1)
					return nil
				}
				d.lateWriters.mu.Unlock()
				f.createSpooledFile(t, "w/doc.tmp", []byte("new-version"), 0o644)
				if err := (&juiceFS{handler: f.h}).Rename("w/doc.tmp", "w/doc.txt"); err != nil {
					t.Fatal(err)
				}
				drainAllForTest(t, f.drainer)
			}

			deadline := time.Now().Add(5 * time.Second)
			for !d.lateWriters.isEmpty() {
				if time.Now().After(deadline) {
					t.Fatalf("late-writer watcher goroutine did not exit after schedule finished (pending=%d)", d.lateWriters.pendingCount())
				}
				time.Sleep(5 * time.Millisecond)
			}
			if got := inspectCalls.Load(); got != 2 {
				t.Fatalf("inspect calls = %d, want 2", got)
			}
			if got := rescueCalls.Load(); got != 0 {
				t.Fatalf("false rescue on unchanged trashed file: %d", got)
			}
			if got := d.metrics.LateWritersRescued.Load(); got != 0 {
				t.Fatalf("LateWritersRescued = %d, want 0", got)
			}
			list, err := spool.Meta().ListFileConflicts(10)
			if err != nil || len(list) != 0 {
				t.Fatalf("unexpected conflict copies: %+v, err=%v", list, err)
			}
		})
	}
}

func TestPostRenameLateWriterEdgeCases(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 99)

	t.Run("collision_rolls_to_number_2", func(t *testing.T) {
		fixConflictClock(t)
		f := newPubDirectFixture(t, "")
		var attempted []string
		f.drainer.lateWriters.mu.Lock()
		f.drainer.lateWriters.delays = []time.Duration{time.Hour}
		f.drainer.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
			return metadata.InodeState{
				Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
				Nlink: 1, Size: 200, MtimeNs: 5000 * 1e9, CtimeNs: 5000 * 1e9,
			}, nil
		}
		f.drainer.lateWriters.rescue = func(_ context.Context, _, _, _ uint64, _, destName string) error {
			attempted = append(attempted, destName)
			if len(attempted) == 1 {
				return os.ErrExist
			}
			return nil
		}
		f.drainer.lateWriters.mu.Unlock()

		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 777, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
		f.drainer.checkLateWritersNow()
		if len(attempted) != 2 || !strings.HasSuffix(attempted[1], " 2).txt") {
			t.Fatalf("attempted conflict names = %v, want collision roll to ' 2).txt'", attempted)
		}
		if f.drainer.metrics.LateWritersRescued.Load() != 1 {
			t.Fatalf("LateWritersRescued = %d, want 1", f.drainer.metrics.LateWritersRescued.Load())
		}
	})

	t.Run("live_hardlink_or_restored_stops_without_rescue", func(t *testing.T) {
		f := newPubDirectFixture(t, "")
		var rescueCalls atomic.Int32
		f.drainer.lateWriters.mu.Lock()
		f.drainer.lateWriters.delays = []time.Duration{time.Hour, time.Hour}
		f.drainer.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
			// TrashDir == 0: inode is live or has another live hard link.
			return metadata.InodeState{
				Exists: true, Regular: true, Parent: 0, TrashDir: 0,
				Nlink: 2, Size: 999, MtimeNs: 9000 * 1e9, CtimeNs: 9000 * 1e9,
			}, nil
		}
		f.drainer.lateWriters.rescue = func(_ context.Context, _, _, _ uint64, _, _ string) error {
			rescueCalls.Add(1)
			return nil
		}
		f.drainer.lateWriters.mu.Unlock()

		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 778, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
		f.drainer.checkLateWritersNow()
		if rescueCalls.Load() != 0 {
			t.Fatalf("rescued a live/hard-linked inode")
		}
		if f.drainer.lateWriters.pendingCount() != 0 {
			t.Fatalf("pending = %d, want 0 after observing live inode", f.drainer.lateWriters.pendingCount())
		}
	})

	t.Run("older_juicefs_unsupported_stops_cleanly", func(t *testing.T) {
		f := newPubDirectFixture(t, "")
		var rescueCalls atomic.Int32
		f.drainer.lateWriters.mu.Lock()
		f.drainer.lateWriters.delays = []time.Duration{time.Hour, time.Hour}
		f.drainer.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
			return metadata.InodeState{
				Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
				Nlink: 1, Size: 200, MtimeNs: 5000 * 1e9, CtimeNs: 5000 * 1e9,
			}, nil
		}
		f.drainer.lateWriters.rescue = func(_ context.Context, _, _, _ uint64, _, _ string) error {
			rescueCalls.Add(1)
			return errControlUnsupported
		}
		f.drainer.lateWriters.mu.Unlock()

		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 779, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
		f.drainer.checkLateWritersNow()
		if rescueCalls.Load() != 1 || f.drainer.lateWriters.pendingCount() != 0 {
			t.Fatalf("calls=%d pending=%d; want 1 call and 0 pending on unsupported", rescueCalls.Load(), f.drainer.lateWriters.pendingCount())
		}
	})

	t.Run("drainer_stop_with_pending_watchers_exits_cleanly", func(t *testing.T) {
		f := newPubDirectFixture(t, "")
		f.drainer.lateWriters.mu.Lock()
		f.drainer.lateWriters.delays = []time.Duration{time.Hour}
		f.drainer.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
			return metadata.InodeState{Exists: false}, nil
		}
		f.drainer.lateWriters.mu.Unlock()

		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 780, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
		if !f.drainer.Stop(2 * time.Second) {
			t.Fatal("Drainer.Stop with pending late-writer watch timed out")
		}
		if !f.drainer.lateWriters.isEmpty() {
			t.Fatal("late-writer watcher still running after Drainer.Stop")
		}
	})
}

// Foreground renameKnown (an already-uploaded file renamed over an existing
// server file) must also enroll the displaced inode for late-writer rescue on
// both FUSE and Direct engines.
func TestPostRenameLateWriterOnForegroundRenameKnown(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 55)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/src.txt", teamMine)
		a.onServer("/dst.txt", teamOld)
		a.known("src.txt")
		a.known("dst.txt")

		_, oldIno := a.serverFile("dst.txt")
		if oldIno == 0 {
			t.Fatal("precondition: dst.txt missing on server")
		}

		// Attach a non-nil RedisClient handle? renameKnown skips the guard when
		// h.redisClient == nil && !dest.save.waits; give dst.txt a waiting-style
		// shownFile OR call renameKnown directly after wiring a test RedisClient.
		// Here we test renameKnown directly with a live-looking shownFile so both
		// FUSE and Direct paths execute the exact production renameKnown code.
		h := a.srv.Handler()
		d := h.drainer.Load()
		var rescuedIno uint64
		var rescuedName string
		var mu sync.Mutex
		d.lateWriters.mu.Lock()
		d.lateWriters.delays = []time.Duration{time.Hour}
		d.lateWriters.inspect = func(_ context.Context, inode uint64) (metadata.InodeState, error) {
			return metadata.InodeState{
				Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
				Nlink: 1, Size: int64(len(teamOld)) + 256, MtimeNs: time.Now().UnixNano(), CtimeNs: time.Now().UnixNano(),
			}, nil
		}
		d.lateWriters.rescue = func(_ context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error {
			mu.Lock()
			rescuedIno = expectedIno
			rescuedName = destName
			mu.Unlock()
			return nil
		}
		d.lateWriters.mu.Unlock()

		// Populate a waiting-save base matching dst.txt so renameKnown runs the
		// renameOver path even in the plain-folder offlineApp fixture (where no
		// RedisClient is connected).
		dstEntry := a.store.LookupByPath("dst.txt")
		if dstEntry == nil {
			t.Fatal("dst.txt missing in mirror")
		}
		st, err := d.lookNow(d.nsRoute(), d.backendPath("dst.txt"))
		if err != nil {
			t.Fatal(err)
		}
		dest := shownFile{
			entry: dstEntry,
			save: localSave{
				waits: true,
				base: metadata.SpoolBase{
					Kind:    metadata.SpoolBaseReplace,
					Ino:     uint64(st.Ino),
					MtimeNs: st.Mtim.Nano(),
					CtimeNs: st.Ctim.Nano(),
					Len:     st.Size,
				},
			},
		}
		if err := h.renameKnown("src.txt", "dst.txt", dest, renameGuess{}); err != nil {
			t.Fatalf("renameKnown: %v", err)
		}
		if got := d.lateWriters.pendingCount(); got != 1 {
			t.Fatalf("pending late-writer watches after renameKnown = %d, want 1", got)
		}
		d.checkLateWritersNow()
		mu.Lock()
		gotIno, gotName := rescuedIno, rescuedName
		mu.Unlock()
		if gotIno != oldIno || !strings.Contains(gotName, "(conflict teammate ") {
			t.Fatalf("renameKnown rescue got ino=%d name=%q, want ino=%d conflict name", gotIno, gotName, oldIno)
		}
	})
}

type fakeRescueControlClient struct {
	*pubDoorClient
	reply []byte
	err   error
	got   []byte
}

func (c *fakeRescueControlClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgRescueTrash {
		c.got = append([]byte(nil), p...)
		return c.reply, c.err
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

func TestTellRescueTrashWireContract(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reply   []byte
		err     error
		wantErr error
	}{
		{"ok", []byte{rescueTrashReplyMarker, 0}, nil, nil},
		{"eexist", []byte{rescueTrashReplyMarker, byte(syscall.EEXIST)}, nil, os.ErrExist},
		{"enoent", []byte{rescueTrashReplyMarker, byte(syscall.ENOENT)}, nil, os.ErrNotExist},
		{"eacces", []byte{rescueTrashReplyMarker, byte(syscall.EACCES)}, nil, syscall.EACCES},
		{"erofs", []byte{rescueTrashReplyMarker, byte(syscall.EROFS)}, nil, syscall.EROFS},
		{"enotsup_marked", []byte{rescueTrashReplyMarker, byte(syscall.ENOTSUP)}, nil, errControlUnsupported},
		{"older_juicefs_1byte_einval", []byte{byte(syscall.EINVAL)}, nil, errControlUnsupported},
		{"older_juicefs_1byte_enotsup", []byte{byte(syscall.ENOTSUP)}, nil, errControlUnsupported},
		{"empty_reply", nil, nil, errControlLost},
		{"wrong_marker", []byte{0x55, 0}, nil, errControlLost},
		{"enosys_transport", nil, syscall.ENOSYS, errControlUnsupported},
		{"direct_einval_not_unsupported", nil, syscall.EINVAL, syscall.EINVAL},
		{"transient_eio", nil, syscall.EIO, syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := &fakeRescueControlClient{pubDoorClient: newPubDoorClient(), reply: tc.reply, err: tc.err}
			eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = eng.Close() })
			h := &JuiceMountHandler{engine: eng}

			trashDir := uint64(0x7FFFFFFF10000001)
			err := h.tellRescueTrash(context.Background(), trashDir, 99, 42, "42-99-clip.mov", "clip (conflict teammate 2026-10-06 140309).mov")
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("got err %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
			if tc.name == "direct_einval_not_unsupported" && errors.Is(err, errControlUnsupported) {
				t.Fatalf("direct EINVAL was misclassified as errControlUnsupported")
			}
			if len(cl.got) < 27 || cl.got[0] != rescueTrashVersion ||
				binary.BigEndian.Uint64(cl.got[1:9]) != trashDir ||
				binary.BigEndian.Uint64(cl.got[9:17]) != 99 ||
				binary.BigEndian.Uint64(cl.got[17:25]) != 42 {
				t.Fatalf("unexpected wire payload: %x", cl.got)
			}
		})
	}
}

type vfsRescueControlDoor struct {
	*pubDoorClient
	v *jfsvfs.VFS
}

func (c *vfsRescueControlDoor) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgRescueTrash {
		reply, st := c.v.HandleJMControl(ctx, cmd, p)
		if st != 0 {
			return nil, st
		}
		return reply, nil
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

type fakeJFSRescueMeta struct {
	jfsmeta.Meta
	fn func(trashDir jfsmeta.Ino, trashName string, expectedIno, destParent jfsmeta.Ino, destName string) syscall.Errno
}

func (m *fakeJFSRescueMeta) JMRescueTrash(_ jfsmeta.Context, trashDir jfsmeta.Ino, trashName string, expectedIno, destParent jfsmeta.Ino, destName string, _ *jfsmeta.Attr) syscall.Errno {
	return m.fn(trashDir, trashName, expectedIno, destParent, destName)
}

// End-to-end wire compatibility between nfs/late_writer_rescue.go and
// third_party/juicefs VFS.HandleJMControl (patch 0060), plus live JuiceFS+Redis
// late-writer rescue E2E when JM_TEST_REDIS_URL is set.
func TestTellRescueTrashMatchesJuiceFSVFS(t *testing.T) {
	if jfsMsgRescueTrash != jfsmeta.JMRescueTrash {
		t.Fatalf("app message %d != juicefs %d", jfsMsgRescueTrash, jfsmeta.JMRescueTrash)
	}

	t.Run("vfs_control_contract", func(t *testing.T) {
		var gotTrashDir, gotExpected, gotParent jfsmeta.Ino
		var gotTrashName, gotDestName string
		var ret syscall.Errno
		var invParent jfsmeta.Ino
		var invName string
		v := &jfsvfs.VFS{
			Meta: &fakeJFSRescueMeta{fn: func(trashDir jfsmeta.Ino, trashName string, expectedIno, destParent jfsmeta.Ino, destName string) syscall.Errno {
				gotTrashDir, gotExpected, gotParent = trashDir, expectedIno, destParent
				gotTrashName, gotDestName = trashName, destName
				return ret
			}},
			InvalidateEntry: func(parent jfsmeta.Ino, name string) syscall.Errno {
				invParent, invName = parent, name
				return 0
			},
		}
		eng := newDirectEngine(newDSource(&vfsRescueControlDoor{pubDoorClient: newPubDoorClient(), v: v}, enginehost.Status{State: enginehost.StateReady}))
		t.Cleanup(func() { _ = eng.Close() })
		h := &JuiceMountHandler{engine: eng}

		trashDir := uint64(jfsmeta.TrashInode + 12)
		ret = 0
		if err := h.tellRescueTrash(context.Background(), trashDir, 77, 20, "20-77-clip.mov", "clip (conflict teammate 2026-10-06 140309).mov"); err != nil {
			t.Fatalf("rescue ok: %v", err)
		}
		if uint64(gotTrashDir) != trashDir || gotExpected != 77 || gotParent != 20 ||
			gotTrashName != "20-77-clip.mov" || gotDestName != "clip (conflict teammate 2026-10-06 140309).mov" {
			t.Fatalf("decoded mismatch: trashDir=%d ino=%d parent=%d trash=%q dest=%q",
				gotTrashDir, gotExpected, gotParent, gotTrashName, gotDestName)
		}
		if invParent != 20 || invName != "clip (conflict teammate 2026-10-06 140309).mov" {
			t.Fatalf("InvalidateEntry got (%d, %q)", invParent, invName)
		}
		ret = syscall.EEXIST
		if err := h.tellRescueTrash(context.Background(), trashDir, 77, 20, "20-77-clip.mov", "taken.mov"); !errors.Is(err, os.ErrExist) {
			t.Fatalf("EEXIST = %v, want os.ErrExist", err)
		}
		ret = syscall.ENOENT
		if err := h.tellRescueTrash(context.Background(), trashDir, 77, 20, "20-77-clip.mov", "gone.mov"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ENOENT = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("redis_end_to_end", func(t *testing.T) {
		redisURL := os.Getenv("JM_TEST_REDIS_URL")
		if redisURL == "" {
			t.Skip("set JM_TEST_REDIS_URL to run live JuiceFS+Redis SAVE-27 E2E")
		}
		fixConflictClock(t)
		m := jfsmeta.NewClient(redisURL, &jfsmeta.Config{Retries: 3, Strict: true})
		if err := m.Reset(); err != nil {
			t.Fatalf("redis reset: %v", err)
		}
		if err := m.Init(&jfsmeta.Format{Name: "jm-save27-e2e", BlockSize: 4096, Capacity: 1 << 30, TrashDays: 1}, true); err != nil {
			t.Fatalf("redis init: %v", err)
		}
		t.Cleanup(func() { _ = m.Shutdown() })

		rootCtx := jfsmeta.Background()
		var oldIno, stageIno jfsmeta.Ino
		var oldAttr, stageAttr jfsmeta.Attr
		if st := m.Create(rootCtx, jfsmeta.RootInode, "clip.mov", 0o644, 0, 0, &oldIno, &oldAttr); st != 0 {
			t.Fatalf("create clip.mov: %v", st)
		}
		var s0 uint64
		if st := m.NewSlice(rootCtx, &s0); st != 0 {
			t.Fatalf("new slice: %v", st)
		}
		if st := m.Write(rootCtx, oldIno, 0, 0, jfsmeta.Slice{Id: s0, Size: 16, Len: 16}, time.Unix(1700000000, 0)); st != 0 {
			t.Fatalf("initial write: %v", st)
		}
		if st := m.GetAttr(rootCtx, oldIno, &oldAttr); st != 0 {
			t.Fatalf("getattr old: %v", st)
		}
		if st := m.Create(rootCtx, jfsmeta.RootInode, "._.juicemount-streaming-drain-stage", 0o644, 0, 0, &stageIno, &stageAttr); st != 0 {
			t.Fatalf("create stage: %v", st)
		}
		var sStage uint64
		if st := m.NewSlice(rootCtx, &sStage); st != 0 {
			t.Fatalf("new slice stage: %v", st)
		}
		if st := m.Write(rootCtx, stageIno, 0, 0, jfsmeta.Slice{Id: sStage, Size: 24, Len: 24}, time.Unix(1700000001, 0)); st != 0 {
			t.Fatalf("write stage: %v", st)
		}
		// Patch 0048 atomic check-and-rename replaces clip.mov, moving oldIno into .trash.
		type renameExpecter interface {
			JMRenameExpect(src jfsmeta.Ino, want jfsmeta.JMRenameExpectation)
		}
		m.(renameExpecter).JMRenameExpect(stageIno, jfsmeta.JMRenameExpectation{
			Inode:   oldIno,
			MtimeNs: oldAttr.Mtime*1e9 + int64(oldAttr.Mtimensec),
			CtimeNs: oldAttr.Ctime*1e9 + int64(oldAttr.Ctimensec),
			Length:  oldAttr.Length,
		})
		if st := m.Rename(rootCtx, jfsmeta.RootInode, "._.juicemount-streaming-drain-stage", jfsmeta.RootInode, "clip.mov", 0, nil, nil); st != 0 {
			t.Fatalf("replacing rename: %v", st)
		}

		// Connect a real JuiceMount RedisClient + real VFS.HandleJMControl door + Drainer.
		v := &jfsvfs.VFS{Meta: m}
		eng := newDirectEngine(newDSource(&vfsRescueControlDoor{pubDoorClient: newPubDoorClient(), v: v}, enginehost.Status{State: enginehost.StateReady}))
		t.Cleanup(func() { _ = eng.Close() })

		store := newMetaPathStore(t)
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		h := NewHandler(store, "", WithEngine(eng))
		t.Cleanup(func() { h.StopHandler() })
		rc, err := metadata.NewRedisClient(redisURL, store)
		if err != nil {
			t.Fatalf("NewRedisClient: %v", err)
		}
		t.Cleanup(func() { rc.Stop() })
		h.redisClient.Store(rc)

		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		d, err := NewDrainer(spool, DrainerConfig{Engine: eng})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		t.Cleanup(func() { _ = d.Stop(5 * time.Second) })

		d.lateWriters.mu.Lock()
		d.lateWriters.delays = []time.Duration{time.Hour, time.Hour, time.Hour}
		d.lateWriters.mu.Unlock()

		d.watchReplacedInode(replacedTarget{
			nfsPath:   "clip.mov",
			dest:      "clip.mov",
			parentIno: uint64(jfsmeta.RootInode),
			destName:  "clip.mov",
			old: metadata.FileNow{
				Inode:   uint64(oldIno),
				Regular: true,
				Size:    int64(oldAttr.Length),
				MtimeNs: oldAttr.Mtime*1e9 + int64(oldAttr.Mtimensec),
				CtimeNs: oldAttr.Ctime*1e9 + int64(oldAttr.Ctimensec),
			},
		})

		// Tick 1: before teammate writes, oldIno is untouched in .trash -> MUST NOT rescue.
		d.checkLateWritersNow()
		if d.metrics.LateWritersRescued.Load() != 0 {
			t.Fatal("rescued an unchanged trashed file")
		}

		// Teammate's open fd flushes buffered writes into oldIno AFTER the rename!
		var sLate1 uint64
		if st := m.NewSlice(rootCtx, &sLate1); st != 0 {
			t.Fatal(st)
		}
		if st := m.Write(rootCtx, oldIno, 0, 16, jfsmeta.Slice{Id: sLate1, Size: 32, Len: 32}, time.Unix(1700000010, 500)); st != 0 {
			t.Fatalf("teammate late write 1: %v", st)
		}

		// Tick 2: Drainer reads Redis InodeState, sees size/mtime changed in trash,
		// calls tellRescueTrash -> VFS.HandleJMControl -> JMRescueTrash.
		d.checkLateWritersNow()
		if got := d.metrics.LateWritersRescued.Load(); got != 1 {
			t.Fatalf("LateWritersRescued = %d, want 1", got)
		}

		// Teammate writes even more bytes on the same open fd: lands directly in rescued file!
		var sLate2 uint64
		if st := m.NewSlice(rootCtx, &sLate2); st != 0 {
			t.Fatal(st)
		}
		if st := m.Write(rootCtx, oldIno, 0, 48, jfsmeta.Slice{Id: sLate2, Size: 64, Len: 64}, time.Unix(1700000020, 0)); st != 0 {
			t.Fatalf("teammate late write 2: %v", st)
		}

		// Verify root folder has BOTH our clip.mov (24B) and teammate's rescued conflict copy (112B)!
		var curIno, rescuedIno jfsmeta.Ino
		var curAttr, rescuedAttr jfsmeta.Attr
		if st := m.Lookup(rootCtx, jfsmeta.RootInode, "clip.mov", &curIno, &curAttr, false); st != 0 {
			t.Fatalf("lookup clip.mov: %v", st)
		}
		if curIno != stageIno || curAttr.Length != 24 {
			t.Fatalf("clip.mov = (ino %d len %d), want (%d, 24)", curIno, curAttr.Length, stageIno)
		}
		fc := wentBeside(t, spool, "clip.mov")
		if st := m.Lookup(rootCtx, jfsmeta.RootInode, path.Base(fc.Copy), &rescuedIno, &rescuedAttr, false); st != 0 {
			t.Fatalf("lookup rescued %q: %v", fc.Copy, st)
		}
		if rescuedIno != oldIno || rescuedAttr.Parent != jfsmeta.RootInode || rescuedAttr.Length != 112 {
			t.Fatalf("rescued %q = (ino %d parent %d len %d), want (ino %d parent %d len 112)",
				fc.Copy, rescuedIno, rescuedAttr.Parent, rescuedAttr.Length, oldIno, jfsmeta.RootInode)
		}
		// Ensure oldIno is no longer in any trash dir.
		stNow, err := rc.InodeState(context.Background(), uint64(oldIno))
		if err != nil || !stNow.Exists || stNow.TrashDir != 0 || stNow.Size != 112 {
			t.Fatalf("InodeState after rescue = %+v, err=%v", stNow, err)
		}
		_ = fmt.Sprint(fc)
	})
}

// F4: When a teammate renames destParent (or replaces its old path with a
// regular file) after our replacing rename, rescueLateWriter must still rescue
// by parentIno, never get blocked by ENOTDIR, resolve the new parent path when
// Redis is available, and refresh the mirror cleanly.
func TestPostRenameLateWriterWhenDestParentRenamed(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 88)

	t.Run("parent_replaced_by_file_still_rescues", func(t *testing.T) {
		fixConflictClock(t)
		f := newPubDirectFixture(t, "")
		// Rename folder "w" (ino 60) -> "w_renamed" and create a regular file at "w".
		f.cl.mu.Lock()
		delete(f.cl.children[1], "w")
		f.cl.children[1]["w_renamed"] = 60
		fileAtW := f.cl.add(1, "w", wire.Attr{
			Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
			Nlink: 1, Size: 12, Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
		})
		f.cl.data[fileAtW.Inode] = []byte("regular-file")
		f.cl.mu.Unlock()

		var rescuedParent, rescuedIno uint64
		var rescuedName string
		f.drainer.lateWriters.mu.Lock()
		f.drainer.lateWriters.delays = []time.Duration{time.Hour}
		f.drainer.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
			return metadata.InodeState{
				Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
				Nlink: 1, Size: 500, MtimeNs: 5000 * 1e9, CtimeNs: 5000 * 1e9,
			}, nil
		}
		f.drainer.lateWriters.rescue = func(_ context.Context, _, expectedIno, destParent uint64, _, destName string) error {
			rescuedIno = expectedIno
			rescuedParent = destParent
			rescuedName = destName
			return nil
		}
		f.drainer.lateWriters.mu.Unlock()

		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 701, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
		f.drainer.checkLateWritersNow()

		if got := f.drainer.metrics.LateWritersRescued.Load(); got != 1 {
			t.Fatalf("LateWritersRescued = %d, want 1 (ENOTDIR blocked rescue!)", got)
		}
		if rescuedParent != 60 || rescuedIno != 701 || !strings.Contains(rescuedName, "(conflict teammate ") {
			t.Fatalf("rescue args = (parent=%d ino=%d name=%q)", rescuedParent, rescuedIno, rescuedName)
		}
	})

	t.Run("parent_renamed_live_redis_resolves_where_is_folder", func(t *testing.T) {
		redisURL := os.Getenv("JM_TEST_REDIS_URL")
		if redisURL == "" {
			t.Skip("set JM_TEST_REDIS_URL to run live JuiceFS+Redis renamed-parent E2E")
		}
		fixConflictClock(t)
		m := jfsmeta.NewClient(redisURL, &jfsmeta.Config{Retries: 3, Strict: true})
		if err := m.Reset(); err != nil {
			t.Fatal(err)
		}
		if err := m.Init(&jfsmeta.Format{Name: "jm-save27-f4", BlockSize: 4096, Capacity: 1 << 30, TrashDays: 1}, true); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Shutdown() })

		bg := jfsmeta.Background()
		var dirW, oldIno, stageIno, fileW jfsmeta.Ino
		var oldAttr jfsmeta.Attr
		if st := m.Mkdir(bg, jfsmeta.RootInode, "w", 0o777, 0, 0, &dirW, &jfsmeta.Attr{}); st != 0 {
			t.Fatal(st)
		}
		if st := m.Create(bg, dirW, "clip.mov", 0o666, 0, 0, &oldIno, &oldAttr); st != 0 {
			t.Fatal(st)
		}
		var s0 uint64
		if st := m.NewSlice(bg, &s0); st != 0 {
			t.Fatal(st)
		}
		if st := m.Write(bg, oldIno, 0, 0, jfsmeta.Slice{Id: s0, Size: 16, Len: 16}, time.Unix(1700000000, 0)); st != 0 {
			t.Fatal(st)
		}
		_ = m.GetAttr(bg, oldIno, &oldAttr)
		if st := m.Create(bg, dirW, "stage.tmp", 0o666, 0, 0, &stageIno, &jfsmeta.Attr{}); st != 0 {
			t.Fatal(st)
		}
		if st := m.Rename(bg, dirW, "stage.tmp", dirW, "clip.mov", 0, nil, nil); st != 0 {
			t.Fatal(st)
		}
		// Teammate renames w -> w_renamed, puts a regular file at "w", AND flushes a late write to oldIno!
		if st := m.Rename(bg, jfsmeta.RootInode, "w", jfsmeta.RootInode, "w_renamed", 0, nil, nil); st != 0 {
			t.Fatal(st)
		}
		if st := m.Create(bg, jfsmeta.RootInode, "w", 0o644, 0, 0, &fileW, &jfsmeta.Attr{}); st != 0 {
			t.Fatal(st)
		}
		var sLate uint64
		if st := m.NewSlice(bg, &sLate); st != 0 {
			t.Fatal(st)
		}
		if st := m.Write(bg, oldIno, 0, 16, jfsmeta.Slice{Id: sLate, Size: 40, Len: 40}, time.Unix(1700000010, 0)); st != 0 {
			t.Fatal(st)
		}

		v := &jfsvfs.VFS{Meta: m}
		door := &vfsRescueControlDoor{pubDoorClient: newPubDoorClient(), v: v}
		// Mirror the renamed state on the door so nsLstatUnix("w") sees a regular file (ENOTDIR on w/...).
		door.mu.Lock()
		delete(door.children[1], "w")
		door.children[1]["w_renamed"] = uint64(dirW)
		door.attrs[uint64(dirW)] = wire.Attr{Inode: uint64(dirW), Type: 2, Mode: 0o777, Nlink: 2}
		door.children[uint64(dirW)] = map[string]uint64{}
		door.add(1, "w", wire.Attr{Type: 1, Mode: 0o644, Nlink: 1, Size: 4})
		door.mu.Unlock()

		eng := newDirectEngine(newDSource(door, enginehost.Status{State: enginehost.StateReady}))
		t.Cleanup(func() { _ = eng.Close() })

		store := newMetaPathStore(t)
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		// Stale mirror still thinks dirW is at "w".
		if err := store.Insert(metadata.MakeEntry("w", true, 0, time.Now(), uint64(dirW))); err != nil {
			t.Fatal(err)
		}
		h := NewHandler(store, "", WithEngine(eng))
		t.Cleanup(func() { h.StopHandler() })
		rc, err := metadata.NewRedisClient(redisURL, store)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { rc.Stop() })
		h.redisClient.Store(rc)

		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		d, err := NewDrainer(spool, DrainerConfig{Engine: eng})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		t.Cleanup(func() { _ = d.Stop(5 * time.Second) })

		d.lateWriters.mu.Lock()
		d.lateWriters.delays = []time.Duration{time.Hour}
		d.lateWriters.mu.Unlock()
		d.watchReplacedInode(replacedTarget{
			nfsPath: "w/clip.mov", dest: "w/clip.mov", parentIno: uint64(dirW), destName: "clip.mov",
			old: metadata.FileNow{
				Inode: uint64(oldIno), Regular: true, Size: int64(oldAttr.Length),
				MtimeNs: oldAttr.Mtime*1e9 + int64(oldAttr.Mtimensec), CtimeNs: oldAttr.Ctime*1e9 + int64(oldAttr.Ctimensec),
			},
		})
		d.checkLateWritersNow()

		if got := d.metrics.LateWritersRescued.Load(); got != 1 {
			t.Fatalf("LateWritersRescued = %d, want 1", got)
		}
		// file_conflicts must record the live renamed path w_renamed/...
		fc := wentBeside(t, spool, "w_renamed/clip.mov")
		if !strings.HasPrefix(fc.Copy, "w_renamed/clip (conflict teammate ") {
			t.Fatalf("conflict copy path = %q, want w_renamed/...", fc.Copy)
		}
		var gotIno jfsmeta.Ino
		var gotAttr jfsmeta.Attr
		if st := m.Lookup(bg, dirW, path.Base(fc.Copy), &gotIno, &gotAttr, false); st != 0 || gotIno != oldIno || gotAttr.Length != 56 {
			t.Fatalf("lookup rescued in w_renamed: ino=%d len=%d st=%v", gotIno, gotAttr.Length, st)
		}
	})
}

type blockingRescueControlClient struct {
	*pubDoorClient
	entered chan struct{}
	once    sync.Once
}

func (c *blockingRescueControlClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgRescueTrash {
		c.once.Do(func() { close(c.entered) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

// F5: Drainer.Stop must cancel an in-flight tellRescueTrash immediately (never
// hanging for retainedWriteTimeout), and 4,096 watched items must requeue in
// O(N) without O(N^2) quadratic stalls.
func TestPostRenameLateWriterStopCancelsBlockedRescue(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 33)
	cl := &blockingRescueControlClient{pubDoorClient: newPubDoorClient(), entered: make(chan struct{})}
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })

	store := newMetaPathStore(t)
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(store, "", WithEngine(eng))
	t.Cleanup(func() { h.StopHandler() })
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDrainer(spool, DrainerConfig{Engine: eng})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, d)

	d.lateWriters.mu.Lock()
	d.lateWriters.delays = []time.Duration{time.Millisecond}
	d.lateWriters.inspect = func(_ context.Context, _ uint64) (metadata.InodeState, error) {
		return metadata.InodeState{
			Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
			Nlink: 1, Size: 500, MtimeNs: 5000 * 1e9, CtimeNs: 5000 * 1e9,
		}, nil
	}
	d.lateWriters.mu.Unlock()

	d.watchReplacedInode(replacedTarget{
		nfsPath: "doc.txt", dest: "doc.txt", parentIno: directRootInode, destName: "doc.txt",
		old: metadata.FileNow{Inode: 801, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
	})

	select {
	case <-cl.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for blocked tellRescueTrash to start")
	}

	start := time.Now()
	if !d.Stop(500 * time.Millisecond) {
		t.Fatalf("Drainer.Stop hung while tellRescueTrash was blocked (elapsed=%s)", time.Since(start))
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("Drainer.Stop took too long to cancel blocked rescue: %s", elapsed)
	}
}

func TestPostRenameLateWriter4kBurstRequeuePerformance(t *testing.T) {
	const trashHour = uint64(0x7FFFFFFF10000000 + 66)
	f := newPubDirectFixture(t, "")
	f.drainer.lateWriters.mu.Lock()
	f.drainer.lateWriters.delays = []time.Duration{time.Hour, time.Hour}
	f.drainer.lateWriters.inspect = func(_ context.Context, inode uint64) (metadata.InodeState, error) {
		return metadata.InodeState{
			Exists: true, Regular: true, Parent: trashHour, TrashDir: trashHour,
			Nlink: 1, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9,
		}, nil
	}
	f.drainer.lateWriters.mu.Unlock()

	// Enroll more than lateWriterWatchMax to exercise O(1) FIFO cap eviction.
	for i := uint64(1); i <= lateWriterWatchMax+200; i++ {
		f.drainer.watchReplacedInode(replacedTarget{
			nfsPath: "w/doc.txt", dest: "w/doc.txt", parentIno: 60, destName: "doc.txt",
			old: metadata.FileNow{Inode: 10000 + i, Regular: true, Size: 100, MtimeNs: 3000 * 1e9, CtimeNs: 3000 * 1e9},
		})
	}
	if got := f.drainer.lateWriters.pendingCount(); got != lateWriterWatchMax {
		t.Fatalf("pendingCount = %d, want cap %d", got, lateWriterWatchMax)
	}

	start := time.Now()
	f.drainer.checkLateWritersNow()
	dur := time.Since(start)
	if got := f.drainer.lateWriters.pendingCount(); got != lateWriterWatchMax {
		t.Fatalf("pendingCount after requeue = %d, want %d", got, lateWriterWatchMax)
	}
	if dur > 2*time.Second {
		t.Fatalf("4k requeue cycle took %s (expected linear O(N), well under 2s)", dur)
	}
	t.Logf("4k burst full requeue cycle completed in %s", dur)
}
