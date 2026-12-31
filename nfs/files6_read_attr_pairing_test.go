package nfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

type wireReadReply struct {
	hasAttrs  bool
	size      uint64
	mtimeSec  uint32
	mtimeNSec uint32
	fileID    uint64
	count     uint32
	eof       uint32
	data      []byte
}

func (c *wireClient) readWithAttrs(fh []byte, offset uint64, count uint32) (nfslib.NFSStatus, wireReadReply) {
	c.t.Helper()
	st, body := c.call(nfslib.NFSProcedureRead, fh, offset, count)
	if st != nfslib.NFSStatusOk {
		return st, wireReadReply{}
	}
	r := bytes.NewReader(body)
	var out wireReadReply
	has, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatal(err)
	}
	if has == 1 {
		out.hasAttrs = true
		var fattr [84]byte
		if _, err := io.ReadFull(r, fattr[:]); err != nil {
			c.t.Fatal(err)
		}
		out.size = binary.BigEndian.Uint64(fattr[20:28])
		out.fileID = binary.BigEndian.Uint64(fattr[52:60])
		out.mtimeSec = binary.BigEndian.Uint32(fattr[68:72])
		out.mtimeNSec = binary.BigEndian.Uint32(fattr[72:76])
	}
	if out.count, err = xdr.ReadUint32(r); err != nil {
		c.t.Fatal(err)
	}
	if out.eof, err = xdr.ReadUint32(r); err != nil {
		c.t.Fatal(err)
	}
	if out.data, err = xdr.ReadOpaque(r); err != nil {
		c.t.Fatal(err)
	}
	return st, out
}

// nonFUSEEngine wraps a FUSEEngine while advertising UsesFUSE=false so
// openFileExpected takes the direct-engine openUnmirroredRead branch.
type nonFUSEEngine struct {
	*FUSEEngine
}

func (e *nonFUSEEngine) Caps() EngineCaps {
	c := e.FUSEEngine.Caps()
	c.UsesFUSE = false
	return c
}

// FILES-6: When the mirror has no row for a name at the moment of a READ and
// the mount is behind, a READ must never pair the opened file's bytes with a
// newer file's length and date from a separate path lookup.
func TestUnmirroredReadPairsBytesWithOpenedFileAttrs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		direct bool
		count  uint32
	}{
		{"fuse_small_read", false, 4096},
		{"fuse_wide_read", false, 65536},
		{"direct_small_read", true, 4096},
		{"direct_wide_read", true, 65536},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			root := t.TempDir()

			var h *JuiceMountHandler
			if tc.direct {
				eng := &nonFUSEEngine{FUSEEngine: NewFUSEEngine(root)}
				h = NewHandler(store, root, WithEngine(eng))
			} else {
				h = NewHandler(store, root)
			}
			t.Cleanup(func() { h.StopHandler() })
			jfs := &juiceFS{handler: h}

			const name = "note.txt"
			fullPath := filepath.Join(root, name)
			oldBytes := []byte("old-file-A-bytes")
			oldTime := time.Unix(1700000100, 0).UTC()
			if err := os.WriteFile(fullPath, oldBytes, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(fullPath, oldTime, oldTime); err != nil {
				t.Fatal(err)
			}
			oldInfo, err := os.Lstat(fullPath)
			if err != nil {
				t.Fatal(err)
			}
			oldIno := statInode(oldInfo)

			// Obtain a valid synthetic handle for note.txt while the mirror has
			// no row for it, so FromHandle resolves the name without recreating
			// a mirror row and READ enters openFileExpected with e == nil.
			synthIno := h.nextSyntheticInode()
			store.RecordSyntheticHandle(synthIno, name)
			fh := h.export.handle(synthIno)
			if store.LookupByPath(name) != nil {
				t.Fatal("precondition: mirror still has a row for note.txt")
			}

			// Keep old inode alive so the replacement gets a distinct inode.
			keep, err := os.Open(fullPath)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = keep.Close() })

			newBytes := []byte("new-file-B-much-longer-content-from-teammate")
			newTime := time.Unix(1700000900, 0).UTC()

			// Deterministically replace the file and publish File B's mirror
			// row right after fs.Open has opened File A and before ReadAt and
			// post_op_attr assembly run.
			var once sync.Once
			h.testReadAfterAdmission = func(p string) {
				if p != name {
					return
				}
				once.Do(func() {
					tmp := filepath.Join(root, "note.txt.new")
					if err := os.WriteFile(tmp, newBytes, 0o644); err != nil {
						t.Error(err)
						return
					}
					if err := os.Chtimes(tmp, newTime, newTime); err != nil {
						t.Error(err)
						return
					}
					if err := os.Rename(tmp, fullPath); err != nil {
						t.Error(err)
						return
					}
					newInfo, err := os.Lstat(fullPath)
					if err != nil {
						t.Error(err)
						return
					}
					newEntry := metadata.MakeEntry(name, false, newInfo.Size(), newTime, statInode(newInfo))
					if err := store.Insert(newEntry); err != nil {
						t.Error(err)
					}
				})
			}

			c := newWireClient(t, jfs)
			st, rep := c.readWithAttrs(fh, 0, tc.count)
			if st != nfslib.NFSStatusOk {
				t.Fatalf("READ status = %v, want NFSStatusOk", st)
			}
			if !bytes.Equal(rep.data, oldBytes) {
				t.Fatalf("READ data = %q, want File A bytes %q", rep.data, oldBytes)
			}
			if !rep.hasAttrs {
				t.Fatal("READ omitted post_op_attr, want File A attributes")
			}
			if rep.size != uint64(len(oldBytes)) {
				t.Fatalf("READ paired File A bytes (%d bytes) with wrong post_op_attr size=%d (File B size=%d)",
					len(oldBytes), rep.size, len(newBytes))
			}
			if rep.mtimeSec != uint32(oldTime.Unix()) {
				t.Fatalf("READ paired File A bytes (mtime=%d) with wrong post_op_attr mtime=%d (File B mtime=%d)",
					oldTime.Unix(), rep.mtimeSec, newTime.Unix())
			}
			if rep.fileID != oldIno {
				t.Fatalf("READ post_op_attr fileid=%d, want File A inode %d", rep.fileID, oldIno)
			}
		})
	}
}

// FILES-6 (review finding 1): When an unmirrored file grows in-place on the
// SAME inode between Open and ReadAt, the READ reply must refresh its
// descriptor-bound attributes so post_op_attr.size is never smaller than
// offset+len(data).
func TestUnmirroredGrowingFileRefreshesDescriptorAttrs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		direct bool
		count  uint32
	}{
		{"fuse_small_grow", false, 4096},
		{"fuse_wide_grow", false, 65536},
		{"direct_small_grow", true, 4096},
		{"direct_wide_grow", true, 65536},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			root := t.TempDir()

			var h *JuiceMountHandler
			if tc.direct {
				eng := &nonFUSEEngine{FUSEEngine: NewFUSEEngine(root)}
				h = NewHandler(store, root, WithEngine(eng))
			} else {
				h = NewHandler(store, root)
			}
			t.Cleanup(func() { h.StopHandler() })
			jfs := &juiceFS{handler: h}

			const name = "grow.log"
			fullPath := filepath.Join(root, name)
			initial := bytes.Repeat([]byte{'A'}, 16)
			extra := bytes.Repeat([]byte{'B'}, 48)
			if err := os.WriteFile(fullPath, initial, 0o644); err != nil {
				t.Fatal(err)
			}

			synthIno := h.nextSyntheticInode()
			store.RecordSyntheticHandle(synthIno, name)
			fh := h.export.handle(synthIno)

			var once sync.Once
			h.testReadAfterAdmission = func(p string) {
				if p != name {
					return
				}
				once.Do(func() {
					f, err := os.OpenFile(fullPath, os.O_WRONLY|os.O_APPEND, 0)
					if err != nil {
						t.Error(err)
						return
					}
					defer f.Close()
					if _, err := f.Write(extra); err != nil {
						t.Error(err)
					}
				})
			}

			c := newWireClient(t, jfs)
			st, rep := c.readWithAttrs(fh, 0, tc.count)
			if st != nfslib.NFSStatusOk {
				t.Fatalf("READ status = %v, want NFSStatusOk", st)
			}
			want := append(append([]byte{}, initial...), extra...)
			if !bytes.Equal(rep.data, want) {
				t.Fatalf("READ data len=%d, want %d", len(rep.data), len(want))
			}
			if !rep.hasAttrs {
				t.Fatal("READ omitted post_op_attr")
			}
			if rep.size < uint64(len(rep.data)) {
				t.Fatalf("protocol-inconsistent READ: len(data)=%d > post_op_attr.size=%d", len(rep.data), rep.size)
			}
			if rep.size != uint64(len(want)) {
				t.Fatalf("post_op_attr.size=%d, want %d", rep.size, len(want))
			}
		})
	}
}

// FILES-6 (review finding 2): billyFile must preserve jfs.number(ino) handle
// inode affinity, matching openUnmirroredRead and newCachedFile.
func TestBillyFilePreservesHandleInodeAffinity(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	const name = "affinity.bin"
	fullPath := filepath.Join(root, name)
	if err := os.WriteFile(fullPath, []byte("affinity-body"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(fullPath)
	if err != nil {
		t.Fatal(err)
	}
	realIno := statInode(fi)
	handleIno := jfs.handler.nextSyntheticInode()
	otherIno := jfs.handler.nextSyntheticInode()
	// Bind handleIno -> realIno, then bind a newer shown inode otherIno -> realIno
	// so SameFile(handleIno, realIno) is true while ShownInode(realIno) != handleIno.
	store.NoteFileInode(name, handleIno, realIno)
	store.NoteFileInode(name, otherIno, realIno)
	if !store.SameFile(handleIno, realIno) {
		t.Fatalf("precondition: SameFile(%d, %d) is false", handleIno, realIno)
	}
	if store.ShownInode(realIno) == handleIno {
		t.Fatalf("precondition: ShownInode(%d) already equals handleIno %d", realIno, handleIno)
	}

	handleFS := &juiceFS{handler: jfs.handler, file: handleIno}
	f, err := handleFS.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	bf, ok := f.(*billyFile)
	if !ok {
		t.Fatalf("OpenFile returned %T, want *billyFile", f)
	}
	info := bf.CachedInfo()
	if info == nil {
		t.Fatal("CachedInfo returned nil")
	}
	if got := statInode(info); got != handleIno {
		t.Fatalf("billyFile CachedInfo inode=%d, want preserved handleIno=%d (ShownInode=%d)", got, handleIno, store.ShownInode(realIno))
	}
}

// FILES-6 (review finding 3): Truncate, Write, and WriteAt on billyFile must
// invalidate cachedInfo so subsequent CachedInfo() reflects the mutated size.
func TestBillyFileMutationsInvalidateCachedInfo(t *testing.T) {
	jfs, _, root := newIntegrityHarness(t)
	fullPath := filepath.Join(root, "mutate.bin")
	if err := os.WriteFile(fullPath, bytes.Repeat([]byte{'x'}, 100), 0o644); err != nil {
		t.Fatal(err)
	}
	fd, err := os.OpenFile(fullPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	fi, err := fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	bf := &billyFile{File: fd, name: "mutate.bin", handler: jfs.handler}
	bf.setCachedInfo(fi)
	if got := bf.CachedInfo().Size(); got != 100 {
		t.Fatalf("initial size=%d, want 100", got)
	}

	if err := bf.Truncate(10); err != nil {
		t.Fatal(err)
	}
	if got := bf.CachedInfo().Size(); got != 10 {
		t.Fatalf("after Truncate(10): CachedInfo().Size()=%d, want 10", got)
	}

	if _, err := bf.WriteAt(bytes.Repeat([]byte{'y'}, 40), 10); err != nil {
		t.Fatal(err)
	}
	if got := bf.CachedInfo().Size(); got != 50 {
		t.Fatalf("after WriteAt(40@10): CachedInfo().Size()=%d, want 50", got)
	}
}
