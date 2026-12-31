package nfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

func save6GetAttr(c *macClient, what string, fh []byte) (st uint32, size int64) {
	st, r := c.call("GETATTR "+what, &struct {
		rpc.Header
		FH []byte
	}{hdr(1), fh})
	if st != stOK {
		return st, 0
	}
	var a [84]byte
	if _, err := io.ReadFull(r, a[:]); err != nil {
		c.t.Fatal(err)
	}
	return st, int64(binary.BigEndian.Uint64(a[20:28]))
}

func save6WriteFH(c *macClient, what string, fh []byte, off uint64, data []byte) uint32 {
	st, _ := c.call("WRITE "+what, &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(7), fh, off, uint32(len(data)), 2, data})
	return st
}

// SAVE-6 (REVIEW-197 F3): A LOOKUP in the middle of a CREATE (when the spool
// entry is in the index) must receive the same inode-bound handle that CREATE
// returns, never a path handle that later redirects to a different file of the
// same name.
func TestSave6F3HandleDuringCreateFollowsFileNotPath(t *testing.T) {
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	a := startTimeoutApp(t, t.TempDir())
	defer a.stop()
	c := a.dial()

	old := patternedPayload(500, 2)
	if !c.save("/x", old) || a.uploaded(20*time.Second) != 0 {
		t.Fatal(c.log)
	}
	entry, err := a.spool.OpenWrite("x.tmp") // first half of CREATE
	if err != nil {
		t.Fatal(err)
	}
	if entry.Inode() == 0 {
		entry.ReleaseHandle()
		t.Fatal("OpenWrite inserted spool entry into index with inode 0")
	}
	st, looked := c.lookup("/x.tmp") // another process looks mid-CREATE
	if st != stOK {
		entry.ReleaseHandle()
		t.Fatalf("LOOKUP mid-CREATE = %d", st)
	}
	bodyA := patternedPayload(20<<10, 3)
	ok := c.save("/x.tmp", bodyA)
	entry.ReleaseHandle()
	if !ok {
		t.Fatal(c.log)
	}
	_, created := c.lookup("/x.tmp")
	if !bytes.Equal(looked, created) {
		t.Fatalf("mid-CREATE handle %x != CREATE handle %x", looked, created)
	}
	if !c.rename("/x.tmp", "/x") {
		t.Fatal(c.log)
	}
	if st, sz := save6GetAttr(c, "looked after rename", looked); st != stOK || sz != int64(len(bodyA)) {
		t.Fatalf("looked handle after rename: GETATTR=(%d, %d), want (0, %d)", st, sz, len(bodyA))
	}

	// Second save creates a brand-new x.tmp; writing through the first handle
	// must never land in the second x.tmp.
	bodyB := patternedPayload(30<<10, 4)
	if !c.save("/x.tmp", bodyB) {
		t.Fatal(c.log)
	}
	_ = save6WriteFH(c, "first handle after second x.tmp", looked, 0, []byte("ZZZZ"))
	_, gotTmp, err := c.read("/x.tmp")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotTmp, bodyB) {
		t.Fatalf("WRITE through first handle corrupted second x.tmp")
	}
}

// SAVE-6 (REVIEW-197 F3): OpenWriteSeeded must also assign an inode before
// inserting the entry into the spool index.
func TestSave6F3OpenWriteSeededAssignsInodeBeforeIndex(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	_ = jfs
	entry, err := spool.OpenWriteSeeded("._seeded.tmp", []byte("seed-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	defer entry.ReleaseHandle()
	if entry.Inode() == 0 {
		t.Fatal("OpenWriteSeeded returned entry with inode 0")
	}
}

// SAVE-6 (REVIEW-197 F4): When a resent RENAME finds the source absent on the
// volume and nothing waits at the old name, any stale mirror row for the old
// name must be cleared instead of lingering as a ghost entry.
func TestSave6F4ResentRenameClearsStaleSourceRow(t *testing.T) {
	for _, uploaded := range []bool{false, true} {
		name := "dest_still_waiting"
		if uploaded {
			name = "dest_already_uploaded"
		}
		t.Run(name, func(t *testing.T) {
			a, c, body := replaced(t)
			if uploaded {
				if n := a.uploaded(20 * time.Second); n != 0 {
					t.Fatalf("%d uploads left", n)
				}
			} else if !a.spool.waitsForUpload("x") {
				t.Fatal("precondition: x must still wait for upload")
			}
			// Inject a stale mirror row for the old name (as a late event can).
			if err := a.store.Insert(metadata.MakeEntry("x.tmp", false, 0, time.Now(), 1<<63|77)); err != nil {
				t.Fatal(err)
			}
			// Resend RENAME x.tmp -> x (outside completed-mutations replay: use
			// a fresh rename call with a different RPC/no replay hit, or clear
			// completedMutations so the rename handler executes).
			h := a.srv.Handler()
			h.completedMutations.mu.Lock()
			h.completedMutations.entries = nil
			h.completedMutations.mu.Unlock()

			st := c.renameStatus("/x.tmp", "/x")
			if st != stNoEnt && st != stOK {
				t.Fatalf("resent RENAME status = %d, want ENOENT or OK", st)
			}
			if row := a.store.LookupByPath("x.tmp"); row != nil {
				t.Fatalf("stale mirror row for x.tmp remained after resent RENAME: %+v", row)
			}
			if ls, _ := c.lookup("/x.tmp"); ls == stOK {
				t.Fatalf("LOOKUP /x.tmp still succeeded after resent RENAME")
			}
			a.afterUploadAndRestart(c, body)
		})
	}
}

// SAVE-6 (REVIEW-197 F4, dead mount guard): A missing source on a dead mount
// must NOT delete the mirror row.
func TestSave6F4ResentRenameDeadMountKeepsRow(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(4096, 5)
	simulateNFSCreateThenWrite(t, jfs, "x", body, 4096)
	if !spool.waitsForUpload("x") {
		t.Fatal("precondition: x must wait for upload")
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry("x.tmp", false, 10, time.Now(), 1<<63|88)); err != nil {
		t.Fatal(err)
	}
	unmount := deadMount(t)
	unmount()
	// Ensure volume has no x.tmp either.
	_ = os.Remove(filepath.Join(root, "x.tmp"))

	err := jfs.Rename("x.tmp", "x")
	if err == nil {
		t.Fatal("Rename succeeded with missing source")
	}
	if jfs.handler.store.LookupByPath("x.tmp") == nil {
		t.Fatal("dead mount caused stale row deletion")
	}
}

// SAVE-6 (REVIEW-197 F2): A Stat (regular file) or Lstat (symlink) mirror-miss
// probe must never insert a stale row after a concurrent RENAME moved that
// volume file to its new name (which would steal the inode and hide the new
// name in the mirror).
func TestSave6F2LateStatOrLstatNeverHidesRenamedFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		symlink bool
	}{
		{"stat_regular_file", false},
		{"lstat_symlink", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jfs, store, root := newIntegrityHarness(t)
			const (
				oldName = "x.tmp"
				newName = "x"
			)
			if tc.symlink {
				if err := os.Symlink("target-v2", filepath.Join(root, oldName)); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("target-v1", filepath.Join(root, newName)); err != nil {
					t.Fatal(err)
				}
				fi, err := os.Lstat(filepath.Join(root, newName))
				if err != nil {
					t.Fatal(err)
				}
				e := metadata.MakeEntry(newName, false, fi.Size(), fi.ModTime(), statInode(fi))
				e.Mode = fi.Mode()
				if err := store.Insert(e); err != nil {
					t.Fatal(err)
				}
			} else {
				seedFile(t, jfs, store, root, newName, patternedPayload(500, 2))
				if err := os.WriteFile(filepath.Join(root, oldName), patternedPayload(20<<10, 3), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			// Precondition: oldName exists on the volume with no mirror row.
			if store.LookupByPath(oldName) != nil {
				t.Fatalf("precondition: %s already mirrored", oldName)
			}

			// Pause Stat/Lstat right after probing the volume and before
			// publishing to the mirror, then complete RENAME oldName -> newName.
			paused, resume := make(chan struct{}), make(chan struct{})
			jfs.handler.testBeforeStatPublish = func(p string) {
				if p == oldName {
					close(paused)
					<-resume
				}
			}

			done := make(chan error, 1)
			go func() {
				var err error
				if tc.symlink {
					_, err = jfs.Lstat(oldName)
				} else {
					_, err = jfs.Stat(oldName)
				}
				done <- err
			}()

			select {
			case <-paused:
			case <-time.After(3 * time.Second):
				close(resume)
				t.Fatal("Stat/Lstat never reached publish hook")
			}

			if err := jfs.Rename(oldName, newName); err != nil {
				close(resume)
				t.Fatalf("Rename(%s, %s) = %v", oldName, newName, err)
			}
			close(resume)

			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Stat/Lstat returned error: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Stat/Lstat did not finish after resume")
			}

			if row := store.LookupByPath(newName); row == nil {
				t.Fatalf("renamed target %q was hidden by late Stat/Lstat insert", newName)
			}
			if row := store.LookupByPath(oldName); row != nil {
				t.Fatalf("stale row for %q landed after rename: %+v", oldName, row)
			}
		})
	}
}

// SAVE-6 (REVIEW-197 F2): Stat and Lstat skip publishing when a foreground
// namespace operation owns the path, and publish durably in the foreground
// when nothing changed.
func TestSave6F2ForegroundOwnershipAndNormalPublish(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)

	// 1. Owned path: PublishObserved must skip inserting.
	if err := os.WriteFile(filepath.Join(root, "owned.bin"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("dest", filepath.Join(root, "owned.ln")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		symlink bool
	}{
		{"owned.bin", false},
		{"owned.ln", true},
	} {
		before, err := store.CaptureMirror(tc.name)
		if err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(filepath.Join(root, tc.name))
		if err != nil {
			t.Fatal(err)
		}
		entry := jfs.handler.volumeEntry(tc.name, fi)
		op := jfs.handler.namespace.begin([]string{tc.name})
		if op == nil {
			t.Fatalf("begin(%s) returned nil", tc.name)
		}
		applied, err := store.PublishObserved(before, entry)
		op.finish(nil)
		if err != nil || applied {
			t.Fatalf("PublishObserved on owned %s = (%v, %v), want (false, nil)", tc.name, applied, err)
		}
		if store.LookupByPath(tc.name) != nil {
			t.Fatalf("owned %s was unexpectedly published to mirror", tc.name)
		}
	}

	// 2. Unchanged cold Stat & Lstat: row must be durable immediately upon
	// return (no background goroutine race).
	if err := os.WriteFile(filepath.Join(root, "cold.bin"), []byte("cold-body"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("cold-target", filepath.Join(root, "cold.ln")); err != nil {
		t.Fatal(err)
	}
	if _, err := jfs.Stat("cold.bin"); err != nil {
		t.Fatalf("Stat(cold.bin) = %v", err)
	}
	if _, err := jfs.Lstat("cold.ln"); err != nil {
		t.Fatalf("Lstat(cold.ln) = %v", err)
	}
	for _, name := range []string{"cold.bin", "cold.ln"} {
		if row := store.LookupByPath(name); row == nil || row.Version.IsZero() {
			t.Fatalf("%s not durably published in foreground: %+v", name, row)
		}
	}
}
