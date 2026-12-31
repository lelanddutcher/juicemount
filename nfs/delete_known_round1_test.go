package nfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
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

// replaceWithEmptyDir removes the regular file at name on the server and creates an
// empty directory with the same name. This Mac hears nothing.
func (a *offlineApp) replaceWithEmptyDir(name string) {
	a.t.Helper()
	if a.cl == nil {
		full := filepath.Join(a.nas, name)
		if err := os.Remove(full); err != nil {
			a.t.Fatal(err)
		}
		if err := os.Mkdir(full, 0o755); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	dir, base := filepath.Split(name)
	parent, ok := a.cl.resolveInoLocked(dir)
	if !ok {
		a.t.Fatalf("no folder %q", dir)
	}
	if old, ok := a.cl.children[parent][base]; ok {
		delete(a.cl.children[parent], base)
		delete(a.cl.attrs, old)
		delete(a.cl.data, old)
	}
	now := time.Now().UnixNano()
	a.cl.add(parent, base, wire.Attr{
		Type: 2, Mode: 0o755, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), //nolint:gosec // a test's user
		Nlink: 2, Mtime: now, Ctime: now, Atime: now,
	})
}

func (a *offlineApp) serverIsDir(name string) bool {
	a.t.Helper()
	if a.cl == nil {
		fi, err := os.Lstat(filepath.Join(a.nas, name))
		return err == nil && fi.IsDir()
	}
	attr, ok := a.cl.fileAttr(name)
	return ok && attr.Type == 2
}

// writeIntoAt rewrites the server's file name in place with the exact mtime when.
func (a *offlineApp) writeIntoAt(name string, body []byte, when time.Time) {
	a.t.Helper()
	if a.cl == nil {
		full := filepath.Join(a.nas, name)
		if err := os.WriteFile(full, body, 0o644); err != nil {
			a.t.Fatal(err)
		}
		if err := os.Chtimes(full, when, when); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, ok := a.cl.resolveInoLocked(name)
	if !ok {
		a.t.Fatalf("no file %q", name)
	}
	at := a.cl.attrs[ino]
	ns := when.UnixNano()
	at.Size, at.Mtime, at.Ctime = uint64(len(body)), ns, ns
	a.cl.attrs[ino] = at
	a.cl.data[ino] = bytes.Clone(body)
}

// P0-1: A waiting save with SpoolBaseAtomicConflict must never delete the server's file
// unchecked when REMOVE arrives.
func TestADeleteOverAtomicConflictLeavesTeammatesFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		// Server holds a teammate's file; mirror has a synthetic row without a server inode.
		a.teammate("x.json", teamTheirs)
		syn := metadata.MakeEntry("x.json", false, int64(len(teamOld)), time.Now(), a.srv.Handler().nextSyntheticInode())
		syn.Mode = 0o644
		if err := a.store.Insert(syn); err != nil {
			t.Fatal(err)
		}
		// Offline atomic save over the synthetic row produces SpoolBaseAtomicConflict.
		a.offline()
		if !a.c.save("/x.json.tmp", teamMine) || !a.c.rename("/x.json.tmp", "/x.json") {
			t.Fatalf("offline save: %v", a.c.log)
		}
		row, err := a.spool.Meta().LookupByPath("x.json")
		if err != nil || row == nil {
			t.Fatalf("spool row missing: %v %v", row, err)
		}
		base, _, err := a.spool.Meta().DrainBase(row.ID)
		if err != nil || base.Kind != metadata.SpoolBaseAtomicConflict {
			t.Fatalf("precondition: drain base = %+v, err=%v; want SpoolBaseAtomicConflict", base, err)
		}
		// Back online with uploads paused so the save still waits when REMOVE arrives.
		a.uploads(false)
		a.online()
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x.json": teamTheirs})
	})
}

// P0-2: A waiting save with SpoolBaseAbsent that has already tried to drain (neverSent == false)
// must never fall through to an unchecked delete of a teammate's file.
func TestADeleteOverRetriedAbsentSaveLeavesTeammatesFile(t *testing.T) {
	t.Run("teammates file stays", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.uploads(false)
			if !a.c.save("/x.json", teamMine) {
				t.Fatal(a.c.log)
			}
			a.spool.sweepOnce(0)
			row, err := a.spool.Meta().LookupByPath("x.json")
			if err != nil || row == nil {
				t.Fatalf("spool row: %v %v", row, err)
			}
			if ok, err := a.spool.Meta().MarkDraining(row.ID); err != nil || !ok {
				t.Fatalf("mark draining: ok=%v err=%v", ok, err)
			}
			a.spool.Meta().NoteSending(row.ID)
			if err := a.spool.Meta().RequeueAfter(row.ID, "transient", time.Now(), time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			a.teammate("x.json", teamTheirs)
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.uploads(true)
			a.ends(map[string][]byte{"x.json": teamTheirs})
		})
	})
	t.Run("own landed upload is removed", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.uploads(false)
			if !a.c.save("/x.json", teamMine) {
				t.Fatal(a.c.log)
			}
			a.spool.sweepOnce(0)
			row, err := a.spool.Meta().LookupByPath("x.json")
			if err != nil || row == nil {
				t.Fatalf("spool row: %v %v", row, err)
			}
			if ok, err := a.spool.Meta().MarkDraining(row.ID); err != nil || !ok {
				t.Fatalf("mark draining: ok=%v err=%v", ok, err)
			}
			a.spool.Meta().NoteSending(row.ID)
			if err := a.spool.Meta().RequeueAfter(row.ID, "transient", time.Now(), time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			// Simulate our own upload having landed on the server before the transient error.
			a.teammate("x.json", teamMine)
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.uploads(true)
			a.ends(map[string][]byte{})
		})
	})
}

// P0-3: After a delete keeps a teammate's file, the mirror is synchronously populated
// with that version, and an immediate back-to-back REMOVE before the client looks it up
// does not delete it. Once the client looks it up (sees it), a deliberate REMOVE removes it.
func TestSecondRemoveAfterKeptLeavesTeammatesFile(t *testing.T) {
	t.Run("back-to-back remove after kept", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.teammate("x.json", teamTheirs)
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("first remove: status %d", st)
			}
			// Mirror must immediately hold the teammate's file (no nil hole).
			if got := a.store.LookupByPath("x.json"); got == nil || got.Size != int64(len(teamTheirs)) {
				t.Fatalf("mirror after kept delete = %+v, want teammate file (%d bytes)", got, len(teamTheirs))
			}
			// Immediate second REMOVE before the client sees the refreshed file must keep it too.
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("second remove: status %d", st)
			}
			if body, ino := a.serverFile("x.json"); ino == 0 || !bytes.Equal(body, teamTheirs) {
				t.Fatalf("second remove lost teammate file: ino=%d len=%d", ino, len(body))
			}
			// Once the client looks up the refreshed file, a deliberate REMOVE deletes it.
			if st, _ := a.c.lookup("/x.json"); st != stOK {
				t.Fatalf("lookup after kept: status %d", st)
			}
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("third remove after lookup: status %d", st)
			}
			a.ends(map[string][]byte{})
		})
	})
	t.Run("blind remove of unmirrored teammate file", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.teammate("unseen.json", teamTheirs)
			if a.store.LookupByPath("unseen.json") != nil {
				t.Fatal("precondition: mirror should not know unseen.json")
			}
			if st := a.c.remove("/unseen.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.ends(map[string][]byte{"unseen.json": teamTheirs})
		})
	})
}

// P0-4: When a teammate replaces a regular file with an empty directory, a stale REMOVE
// must never rmdir the teammate's directory.
func TestADeleteWhenFileReplacedByEmptyDirLeavesDir(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		a.replaceWithEmptyDir("x.json")
		if st := a.c.remove("/x.json"); st != stOK && st != uint32(syscall.EISDIR) {
			t.Fatalf("remove: status %d", st)
		}
		if !a.serverIsDir("x.json") {
			t.Fatal("teammate's empty directory was deleted by stale REMOVE")
		}
	})
}

// P0-5 (FUSE stale folder inode): When a teammate replaces folder d (P1 -> P2) with a
// new d/x.json while this Mac's mirror still holds P1, REMOVE /d/x.json must not fail open
// and delete P2/x.json.
func TestADeleteWithStaleFolderInodeOnFuseLeavesTeammatesFile(t *testing.T) {
	a := startOfflineApp(t)
	a.volumeCompares()
	if st := a.c.mkdir("/d"); st != stOK {
		t.Fatalf("mkdir: %d", st)
	}
	a.onServer("/d/x.json", teamOld)
	a.known("d/x.json")
	// Replace directory d on the server with a brand-new directory inode P2 containing teammate's x.json.
	dPath := filepath.Join(a.nas, "d")
	var oldSt unix.Stat_t
	if err := unix.Lstat(dPath, &oldSt); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dPath, "x.json"), teamTheirs, 0o644); err != nil {
		t.Fatal(err)
	}
	var newSt unix.Stat_t
	if err := unix.Lstat(dPath, &newSt); err != nil {
		t.Fatal(err)
	}
	if newSt.Ino == oldSt.Ino {
		// Force a distinct directory inode if tmpfs reused the freed slot.
		alt := filepath.Join(a.nas, "d-new")
		if err := os.Mkdir(alt, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(alt, "x.json"), teamTheirs, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(dPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(alt, dPath); err != nil {
			t.Fatal(err)
		}
	}
	if st := a.c.remove("/d/x.json"); st != stOK {
		t.Fatalf("remove: status %d", st)
	}
	if body, ino := a.serverFile("d/x.json"); ino == 0 || !bytes.Equal(body, teamTheirs) {
		t.Fatalf("teammate's d/x.json lost after stale folder inode: ino=%d len=%d", ino, len(body))
	}
}

// P0-5 (Direct helper restart): With atomic what=3 (JMUnlinkIf), there is no process-local
// expectation state that a helper restart can wipe between look and unlink.
func TestADeleteAcrossHelperRestartLeavesTeammatesFile(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.volumeCompares()
	a.onServer("/x.json", teamOld)
	a.known("x.json")
	betweenLookAndUnlink = func(name string, _ metadata.FileNow) {
		betweenLookAndUnlink = nil
		// Simulate helper restart wiping any process-local what=1 expectation map.
		a.cl.mu.Lock()
		a.cl.unlinks = nil
		a.cl.mu.Unlock()
		a.teammate(name, teamTheirs)
	}
	t.Cleanup(func() { betweenLookAndUnlink = nil })
	if st := a.c.remove("/x.json"); st != stOK {
		t.Fatalf("remove: status %d", st)
	}
	a.ends(map[string][]byte{"x.json": teamTheirs})
}

// P1-1: Transient ErrNoPlace or control failure must never downgrade to an unchecked delete.
func TestADeleteWithTransientControlErrorDoesNotDeleteUnchecked(t *testing.T) {
	t.Run("ErrNoPlace retries without unchecked delete", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.teammate("x.json", teamTheirs)
			var once atomic.Bool
			was := tellUnlink
			tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
				if once.CompareAndSwap(false, true) {
					return enginehost.ErrNoPlace
				}
				return was(h, what, parent, name, fields...)
			}
			t.Cleanup(func() { tellUnlink = was })
			st := a.c.remove("/x.json")
			if st != stOK && st != stJukebox {
				t.Fatalf("remove: status %d", st)
			}
			if body, ino := a.serverFile("x.json"); ino == 0 || !bytes.Equal(body, teamTheirs) {
				t.Fatalf("teammate's file deleted after ErrNoPlace: ino=%d len=%d", ino, len(body))
			}
		})
	})
	t.Run("errControlLost fails closed", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.teammate("x.json", teamTheirs)
			was := tellUnlink
			tellUnlink = func(*JuiceMountHandler, byte, uint64, string, ...uint64) error { return errControlLost }
			t.Cleanup(func() { tellUnlink = was })
			a.c.end = time.Now().Add(150 * time.Millisecond)
			st := a.c.remove("/x.json")
			a.c.end = time.Time{}
			if st == stOK {
				// On Direct, me.Lookup may already catch the mismatch before Control; only fail if file was deleted.
				if body, ino := a.serverFile("x.json"); ino == 0 || !bytes.Equal(body, teamTheirs) {
					t.Fatalf("teammate's file deleted on errControlLost: ino=%d len=%d", ino, len(body))
				}
			}
			if body, ino := a.serverFile("x.json"); ino == 0 || !bytes.Equal(body, teamTheirs) {
				t.Fatalf("teammate's file deleted on errControlLost: ino=%d len=%d", ino, len(body))
			}
		})
	})
}

// P1-2: A LocalOnly regular-file row without a waiting save must never execute an
// unchecked server delete of a teammate's file.
func TestADeleteOfLocalOnlyRowLeavesTeammatesFile(t *testing.T) {
	t.Run("synthetic LocalOnly row", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.teammate("x.json", teamTheirs)
			local := metadata.MakeEntry("x.json", false, int64(len(teamOld)), time.Now(), a.srv.Handler().nextSyntheticInode())
			local.Mode = 0o644
			local.LocalOnly = true
			if err := a.store.Insert(local); err != nil {
				t.Fatal(err)
			}
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.ends(map[string][]byte{"x.json": teamTheirs})
		})
	})
	t.Run("uploaded LocalOnly row replaced by teammate", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			if row := a.store.LookupByPath("x.json"); row == nil || !row.LocalOnly {
				t.Fatalf("precondition: want LocalOnly row, got %+v", row)
			}
			a.teammate("x.json", teamTheirs)
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.ends(map[string][]byte{"x.json": teamTheirs})
		})
	})
}

// P1-3: A coarse-mtime mirror row (MtimeNsecKnown == false) must not silently delete a
// teammate's same-size in-place edit within the old +-2s window.
func TestADeleteWithCoarseMtimeInPlaceEditLeavesTeammatesFile(t *testing.T) {
	theirs := patternedPayload(len(teamOld), 19)
	t.Run("row retains nanoseconds, +500ms edit", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			baseTime := time.Now().Truncate(time.Second).Add(100 * time.Millisecond)
			a.writeIntoAt("x.json", teamOld, baseTime)
			row := *a.store.LookupByPath("x.json")
			row.Mtime = baseTime
			row.MtimeNsecKnown = false
			if err := a.store.Insert(&row); err != nil {
				t.Fatal(err)
			}
			// Teammate edits in place with the same size and mtime +500ms.
			a.writeIntoAt("x.json", theirs, baseTime.Add(500*time.Millisecond))
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.ends(map[string][]byte{"x.json": theirs})
		})
	})
	t.Run("whole-second row, +1500ms edit", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			baseTime := time.Now().Truncate(time.Second)
			a.writeIntoAt("x.json", teamOld, baseTime.Add(100*time.Millisecond))
			row := *a.store.LookupByPath("x.json")
			row.Mtime = baseTime
			row.MtimeNsecKnown = false
			if err := a.store.Insert(&row); err != nil {
				t.Fatal(err)
			}
			// Teammate edits in place with the same size and mtime +1500ms (inside old +-2s window).
			a.writeIntoAt("x.json", theirs, baseTime.Add(1500*time.Millisecond))
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("remove: status %d", st)
			}
			a.ends(map[string][]byte{"x.json": theirs})
		})
	})
}

// P2-3: In moved_away.go, when lookNow already returned os.ErrNotExist, removeKnown must
// return ENOENT directly instead of running unchecked fsRemove(name).
func TestADeleteAfterMoveAwayENOENTDoesNotUnlinkRacedFile(t *testing.T) {
	const size = 5000
	mine := patternedPayload(size, 2)
	e := startTwoEditors(t, size)
	simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", mine, 1<<20)
	if err := errors.Join(e.jfs.Rename(e.name, e.name+".old"), e.jfs.Rename(e.name+".tmp", e.name)); err != nil {
		t.Fatal(err)
	}
	// Remove .old on the server before the app deletes it so lookNow gets ENOENT.
	if err := os.Remove(e.dest + ".old"); err != nil {
		t.Fatal(err)
	}
	var called atomic.Bool
	was := mountRemove
	mountRemove = func(full string) error {
		if filepath.Base(full) == filepath.Base(e.dest+".old") {
			called.Store(true)
		}
		return was(full)
	}
	t.Cleanup(func() { mountRemove = was })
	err := e.jfs.Remove(e.name + ".old")
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove: %v", err)
	}
	if called.Load() {
		t.Fatal("mountRemove was called after lookNow already returned os.ErrNotExist")
	}
}

// O4: When try 1 returns EBUSY because this Mac's own lagging change is already on the
// server, removeShown must look once, recognize this Mac's own version, and retry the
// conditional unlink for that new version.
func TestADeleteRetriesAfterEBUSYOnOwnLaggingChange(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		compared := a.volumeCompares()
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		// Server already has this Mac's own in-place write (same inode, new size & mtime),
		// while the mirror row still shows teamOld.
		beforeWrite := time.Now().Add(-time.Second)
		a.writeInto("x.json", teamMine)
		afterWrite := time.Now().Add(time.Second)
		a.store.NoteOwnBytes("x.json", int64(len(teamMine)), beforeWrite, afterWrite)
		beforeKept := deletesKept.Load()
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		a.ends(map[string][]byte{})
		if n := deletesKept.Load() - beforeKept; n != 0 {
			t.Errorf("%d deletes kept this Mac's own lagging change", n)
		}
		if a.cl == nil && compared() < 2 {
			t.Errorf("compared=%d, want >= 2 (EBUSY then retry after lookedAt)", compared())
		}
	})
}

// O7: When a delete keeps a teammate's file, handler.go must neither call noteEnded(e)
// nor clear spool.conflicts.over(filename, true).
func TestKeptDeleteNeitherNotesEndedNorClearsConflicts(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		oldIno := a.store.LookupByPath("x.json").Inode
		if err := a.spool.Meta().NoteFileConflict(metadata.FileConflict{
			Path:   "x.json",
			Copy:   "x (conflict 2026-12-28).json",
			There:  oldIno,
			Unseen: true,
		}); err != nil {
			t.Fatal(err)
		}
		a.spool.conflicts.reload(a.spool.Meta())
		if a.spool.conflicts.unseen("x.json", nil) == nil {
			t.Fatal("precondition: conflict not loaded")
		}
		a.teammate("x.json", teamTheirs)
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		if a.srv.Handler().endedInodes.has(oldIno) {
			t.Errorf("kept delete called noteEnded(%d)", oldIno)
		}
		if a.spool.conflicts.unseen("x.json", nil) == nil {
			t.Error("kept delete cleared spool.conflicts for x.json")
		}
		a.ends(map[string][]byte{"x.json": teamTheirs})
	})
}

// P2-1: On FUSE with Redis, when try 1 returns EBUSY because a teammate replaced the
// file, lookedAt already proves showsOther == true on the first Redis lookup and must
// return errTheirs immediately without a second Redis lookup or second unlink.
func TestADeleteOnFuseEBUSYDoesNotDoubleUnlink(t *testing.T) {
	jfs, _, _, root, k := startStaleVolume(t)
	compared := startComparingUnlinks(t, root)
	const name = "x.json"
	dest := filepath.Join(root, name)
	putListed(t, jfs, dest, name, teamOld)
	listAsFeed(t, jfs, dest, name)
	// Teammate replaces x.json on server while mirror (and kernel cache) still show teamOld.
	k.change(dest, func(dest string) { swapFile(t, dest, teamTheirs) })

	var redisLooks atomic.Int64
	wasRedis := redisFileAt
	redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, fname string, inode uint64) (metadata.FileNow, error) {
		redisLooks.Add(1)
		return wasRedis(rc, ctx, folder, fname, inode)
	}
	t.Cleanup(func() { redisFileAt = wasRedis })

	if err := jfs.Remove(name); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, teamTheirs) {
		t.Fatalf("teammate file lost: err=%v len=%d", err, len(got))
	}
	if got := compared(); got != 1 {
		t.Errorf("conditional unlink calls = %d, want 1 (no redundant 2nd unlink after showsOther)", got)
	}
	// 1 look in lookedAt (+ 1 look in showServersFile to refresh mirror synchronously).
	if got := redisLooks.Load(); got > 2 {
		t.Errorf("redis looks = %d, want <= 2 (no redundant baseNow Redis RTT)", got)
	}
}

type fakeUnlinkControlClient struct {
	*pubDoorClient
	reply []byte
	err   error
	got   []byte
}

func (c *fakeUnlinkControlClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgUnlinkExpect {
		c.got = bytes.Clone(p)
		return c.reply, c.err
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

// P0-5 / P1-1 wire framing: tellUnlinkNow parses the 2-byte [0xA6, errno] reply from
// JMUnlinkIf (what=3), maps only 1-byte EINVAL/ENOTSUP (or [0xA6, ENOTSUP]) to
// errControlUnsupported, and propagates transient errors without falling back.
func TestTellUnlinkNowWireFraming(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reply   []byte
		err     error
		wantErr error
	}{
		{"ok", []byte{unlinkNowReplyMarker, 0}, nil, nil},
		{"ebusy", []byte{unlinkNowReplyMarker, byte(syscall.EBUSY)}, nil, syscall.EBUSY},
		{"enoent", []byte{unlinkNowReplyMarker, byte(syscall.ENOENT)}, nil, syscall.ENOENT},
		{"enotsup_marked", []byte{unlinkNowReplyMarker, byte(syscall.ENOTSUP)}, nil, errControlUnsupported},
		{"older_juicefs_1byte_einval", []byte{byte(syscall.EINVAL)}, nil, errControlUnsupported},
		{"older_juicefs_1byte_enotsup", []byte{byte(syscall.ENOTSUP)}, nil, errControlUnsupported},
		{"empty_reply", nil, nil, errControlLost},
		{"unexpected_1byte_zero", []byte{0}, nil, errControlLost},
		{"wrong_marker", []byte{0x55, 0}, nil, errControlLost},
		{"enosys_transport", nil, syscall.ENOSYS, errControlUnsupported},
		{"transient_err_no_place", nil, enginehost.ErrNoPlace, enginehost.ErrNoPlace},
		{"transient_eio", nil, syscall.EIO, syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := &fakeUnlinkControlClient{pubDoorClient: newPubDoorClient(), reply: tc.reply, err: tc.err}
			eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
			t.Cleanup(func() { _ = eng.Close() })
			h := &JuiceMountHandler{engine: eng}
			err := h.tellUnlink(unlinkExpectNow, 42, "clip.mov", 99, 1000, 0, 512)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("got err %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
			if len(cl.got) < 42 || cl.got[0] != unlinkExpectNow || string(cl.got[41:]) != "clip.mov" {
				t.Fatalf("wire payload = %x, want what=3 + 40B fields + clip.mov", cl.got)
			}
		})
	}
}

type vfsControlDoor struct {
	*pubDoorClient
	v *jfsvfs.VFS
}

func (c *vfsControlDoor) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgUnlinkExpect {
		reply, st := c.v.HandleJMControl(ctx, cmd, p)
		if st != 0 {
			return nil, st
		}
		return reply, nil
	}
	return c.pubDoorClient.Control(ctx, cmd, p)
}

type fakeJFSUnlinkMeta struct {
	jfsmeta.Meta
	fn func(parent jfsmeta.Ino, name string, want jfsmeta.JMRenameExpectation) syscall.Errno
}

func (m *fakeJFSUnlinkMeta) JMUnlinkIf(_ jfsmeta.Context, parent jfsmeta.Ino, name string, want jfsmeta.JMRenameExpectation) syscall.Errno {
	return m.fn(parent, name, want)
}

// End-to-end wire compatibility between nfs/delete_known.go and third_party/juicefs
// VFS.HandleJMControl (patch 0058 what=3), plus live Redis meta when JM_TEST_REDIS_URL is set.
func TestTellUnlinkNowMatchesJuiceFSVFS(t *testing.T) {
	if jfsMsgUnlinkExpect != jfsmeta.JMUnlinkExpect {
		t.Fatalf("app message %d != juicefs %d", jfsMsgUnlinkExpect, jfsmeta.JMUnlinkExpect)
	}
	t.Run("vfs_control_contract", func(t *testing.T) {
		var gotParent jfsmeta.Ino
		var gotName string
		var gotWant jfsmeta.JMRenameExpectation
		var ret syscall.Errno
		var invalidated string
		v := &jfsvfs.VFS{
			Meta: &fakeJFSUnlinkMeta{fn: func(parent jfsmeta.Ino, name string, want jfsmeta.JMRenameExpectation) syscall.Errno {
				gotParent, gotName, gotWant = parent, name, want
				return ret
			}},
			InvalidateEntry: func(parent jfsmeta.Ino, name string) syscall.Errno {
				invalidated = name
				return 0
			},
		}
		eng := newDirectEngine(newDSource(&vfsControlDoor{pubDoorClient: newPubDoorClient(), v: v}, enginehost.Status{State: enginehost.StateReady}))
		t.Cleanup(func() { _ = eng.Close() })
		h := &JuiceMountHandler{engine: eng}

		ret = 0
		if err := h.tellUnlink(unlinkExpectNow, 20, "clip.mov", 30, 123456789, 0, 4096); err != nil {
			t.Fatalf("what=3 ok: %v", err)
		}
		if gotParent != 20 || gotName != "clip.mov" || gotWant.Inode != 30 || gotWant.MtimeNs != 123456789 || gotWant.CtimeNs != 0 || gotWant.Length != 4096 {
			t.Fatalf("decoded mismatch: parent=%d name=%q want=%+v", gotParent, gotName, gotWant)
		}
		if invalidated != "clip.mov" {
			t.Fatalf("InvalidateEntry got %q, want clip.mov", invalidated)
		}
		ret = syscall.EBUSY
		if err := h.tellUnlink(unlinkExpectNow, 20, "clip.mov", 30, 123456789, 0, 4096); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("what=3 mismatch = %v, want EBUSY", err)
		}
		ret = syscall.ENOENT
		if err := h.tellUnlink(unlinkExpectNow, 20, "clip.mov", 30, 123456789, 0, 4096); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("what=3 missing = %v, want ENOENT", err)
		}
	})
	t.Run("redis_end_to_end", func(t *testing.T) {
		redisURL := os.Getenv("JM_TEST_REDIS_URL")
		if redisURL == "" {
			t.Skip("set JM_TEST_REDIS_URL to run live JuiceFS+Redis JMUnlinkIf E2E")
		}
		m := jfsmeta.NewClient(redisURL, &jfsmeta.Config{Retries: 3, Strict: true})
		if err := m.Reset(); err != nil {
			t.Fatalf("redis reset: %v", err)
		}
		if err := m.Init(&jfsmeta.Format{Name: "jm-unlink-e2e", BlockSize: 4096, Capacity: 1 << 30}, true); err != nil {
			t.Fatalf("redis init: %v", err)
		}
		t.Cleanup(func() { _ = m.Shutdown() })
		ctx := jfsmeta.Background()
		var ino jfsmeta.Ino
		var attr jfsmeta.Attr
		if st := m.Create(ctx, jfsmeta.RootInode, "doc.json", 0o644, 0, 0, &ino, &attr); st != 0 {
			t.Fatalf("create: %v", st)
		}
		var dirIno jfsmeta.Ino
		var dirAttr jfsmeta.Attr
		if st := m.Mkdir(ctx, jfsmeta.RootInode, "sub", 0o755, 0, 0, &dirIno, &dirAttr); st != 0 {
			t.Fatalf("mkdir: %v", st)
		}
		v := &jfsvfs.VFS{Meta: m}
		eng := newDirectEngine(newDSource(&vfsControlDoor{pubDoorClient: newPubDoorClient(), v: v}, enginehost.Status{State: enginehost.StateReady}))
		t.Cleanup(func() { _ = eng.Close() })
		h := &JuiceMountHandler{engine: eng}

		mtimeNs := attr.Mtime*1e9 + int64(attr.Mtimensec)
		// Mismatched length returns EBUSY and leaves file intact.
		if err := h.tellUnlink(unlinkExpectNow, uint64(jfsmeta.RootInode), "doc.json", uint64(ino), uint64(mtimeNs), 0, attr.Length+1); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("wrong length: %v, want EBUSY", err)
		}
		// Directory returns EBUSY (never EPERM/rmdir).
		if err := h.tellUnlink(unlinkExpectNow, uint64(jfsmeta.RootInode), "sub", uint64(dirIno), 0, 0, 0); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("directory: %v, want EBUSY", err)
		}
		// Exact match unlinks atomically.
		if err := h.tellUnlink(unlinkExpectNow, uint64(jfsmeta.RootInode), "doc.json", uint64(ino), uint64(mtimeNs), 0, attr.Length); err != nil {
			t.Fatalf("exact match: %v", err)
		}
		// Second attempt sees ENOENT.
		if err := h.tellUnlink(unlinkExpectNow, uint64(jfsmeta.RootInode), "doc.json", uint64(ino), uint64(mtimeNs), 0, attr.Length); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("after unlink: %v, want ENOENT", err)
		}
	})
}

// F1 regression: after uploading a file whose row is still LocalOnly, restarting, and
// renaming it on this Mac, deleting or saving over the renamed file must succeed
// (never silently keep the own delete or create a false conflict copy).
func TestDeleteOwnUploadedFileAfterRestartAndRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/a.json", teamOld)
		a.restart()
		a.move("a.json", "b.json")
		was := deletesKept.Load()
		if st := a.c.remove("/b.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		if n := deletesKept.Load() - was; n != 0 {
			t.Errorf("%d deletes kept this Mac's own file", n)
		}
		a.ends(map[string][]byte{})
	})
}

func TestSaveOverOwnFileAfterRestartAndRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/a.json", teamOld)
		a.restart()
		a.move("a.json", "b.json")
		a.saveByRename("b.json", teamMine)
		a.ends(map[string][]byte{"b.json": teamMine})
	})
}

func TestSaveInPlaceOwnFileAfterRestartAndRename(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/a.json", teamOld)
		a.restart()
		a.move("a.json", "b.json")
		a.onServer("/b.json", teamMine)
		a.ends(map[string][]byte{"b.json": teamMine})
	})
}

// F2 guard: on older JuiceFS without what=3 (fallback by name on FUSE), when a teammate
// replaces the file with an empty folder, REMOVE must leave the teammate's folder intact.
func TestFallbackLeavesTeammatesFolder(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		if a.cl != nil {
			t.Skip("fuse only")
		}
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		was := tellUnlink
		tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
			return errControlUnsupported
		}
		t.Cleanup(func() { tellUnlink = was })
		a.replaceWithEmptyDir("x.json")
		_ = a.c.remove("/x.json")
		if !a.serverIsDir("x.json") {
			t.Errorf("the teammate's folder x.json was removed")
		}
	})
}
