package nfs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// readAtStatus sends one raw NFS3PROC_READ through fh, retrying NFS3ERR_JUKEBOX,
// and returns the final NFSv3 status plus any data payload returned on NFS3_OK.
func (c *saveClient) readAtStatus(fh []byte, off uint64, count uint32) (status uint32, data []byte, err error) {
	type args struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}
	type reply struct {
		Attr   nfsc.PostOpAttr
		Count  uint32
		EOF    uint32
		Length uint32
	}
	err = again(func() error {
		r, err := c.v.Call(&args{
			Header: rpc.Header{
				Rpcvers: 2,
				Prog:    nfsc.Nfs3Prog,
				Vers:    nfsc.Nfs3Vers,
				Proc:    nfsc.NFSProc3Read,
				Cred:    rpc.NewAuthUnix("t", 0, 0).Auth(),
				Verf:    rpc.AuthNull,
			},
			FH:     fh,
			Offset: off,
			Count:  count,
		})
		if err != nil {
			return err
		}
		status, err = xdr.ReadUint32(r)
		if err != nil {
			return err
		}
		if status == 10008 { // NFS3ERR_JUKEBOX
			return os.ErrInvalid
		}
		if status != 0 {
			data = nil
			return nil
		}
		var res reply
		if err := xdr.Read(r, &res); err != nil {
			return err
		}
		data = make([]byte, res.Length)
		_, err = io.ReadFull(r, data)
		return err
	})
	return status, data, err
}

// Regression tests for the macOS "open file replaced, then read" bug:
// NFS3PROC_READ on an old handle after another client atomically replaces the
// file (rename(tmp, path) with newIno != oldIno) must return NFS3ERR_STALE and
// never NFS3_OK with the replacement file's bytes, while preserving peer moves,
// folder moves, own SavedOver transitions, synthetic-to-real handles, and
// Finder AppleDouble ("._") sidecars.
func TestOpenReplacedRead(t *testing.T) {
	const (
		readOff   = 32768
		readCount = 4096
	)
	runOldHandleCases(t, map[string]func(x *oldHandleCase){
		"mirror_updated": func(x *oldHandleCase) {
			base := x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			if st, got, err := x.c.readAtStatus(fh, 0, readCount); err != nil || st != 0 || !bytes.Equal(got, base[:readCount]) {
				x.Fatalf("initial READ: status=%d err=%v match=%v", st, err, bytes.Equal(got, base[:readCount]))
			}
			sid := x.replaced(len(base))
			x.fed(x.name)

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil {
				x.Fatalf("READ(oldFH): rpc err=%v", err)
			}
			if st != nfs3Stale {
				x.Fatalf("READ(oldFH) after peer replace (mirror updated): status=%d len=%d matches_sid=%v, want NFS3ERR_STALE (%d)",
					st, len(got), bytes.Equal(got, sid[readOff:readOff+readCount]), nfs3Stale)
			}

			// A fresh LOOKUP resolves to the replacement and reads its bytes.
			newFH := x.c.handleOf(x.T, x.name)
			if st, got, err := x.c.readAtStatus(newFH, readOff, readCount); err != nil || st != 0 || !bytes.Equal(got, sid[readOff:readOff+readCount]) {
				x.Fatalf("READ(newFH): status=%d err=%v match=%v", st, err, bytes.Equal(got, sid[readOff:readOff+readCount]))
			}
		},
		"mirror_stale_unpooled": func(x *oldHandleCase) {
			base := x.uploadedFile()
			oldInfo, err := os.Stat(x.p.volume(x.name))
			if err != nil {
				x.Fatal(err)
			}
			oldIno := inodeOf(oldInfo)
			fh := x.c.handleOf(x.T, x.name)
			if st, got, err := x.c.readAtStatus(fh, 0, readCount); err != nil || st != 0 || !bytes.Equal(got, base[:readCount]) {
				x.Fatalf("initial READ: status=%d err=%v match=%v", st, err, bytes.Equal(got, base[:readCount]))
			}
			// Drop the pooled read FD so the next READ must re-open from the
			// volume while the mirror still holds oldIno.
			h := x.p.srv.Handler()
			h.reads.invalidatePath(x.name[1:], false)
			h.reads.invalidateInode(oldIno)

			sid := x.replaced(len(base))
			newInfo, err := os.Stat(x.p.volume(x.name))
			if err != nil {
				x.Fatal(err)
			}
			newIno := inodeOf(newInfo)
			if newIno == oldIno {
				x.Skip("filesystem reused inode")
			}
			if row := x.p.store.LookupByPath(x.name[1:]); row == nil || row.Inode != oldIno {
				x.Fatalf("precondition: mirror row = %+v, want stale oldIno %d", row, oldIno)
			}

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil {
				x.Fatalf("READ(oldFH): rpc err=%v", err)
			}
			if st != nfs3Stale {
				x.Fatalf("READ(oldFH) after peer replace (mirror stale, unpooled): status=%d len=%d matches_sid=%v, want NFS3ERR_STALE (%d)",
					st, len(got), bytes.Equal(got, sid[readOff:readOff+readCount]), nfs3Stale)
			}

			// adoptReplacement refreshed the mirror row so LOOKUP sees newIno.
			if row := x.p.store.LookupByPath(x.name[1:]); row == nil || row.Inode != newIno {
				x.Errorf("mirror row after stale READ = %+v, want refreshed newIno %d", row, newIno)
			}
			newFH := x.c.handleOf(x.T, x.name)
			if st, got, err := x.c.readAtStatus(newFH, readOff, readCount); err != nil || st != 0 || !bytes.Equal(got, sid[readOff:readOff+readCount]) {
				x.Fatalf("READ(newFH): status=%d err=%v match=%v", st, err, bytes.Equal(got, sid[readOff:readOff+readCount]))
			}
		},
		"open_file_moved": func(x *oldHandleCase) {
			base := x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			if st, got, err := x.c.readAtStatus(fh, 0, readCount); err != nil || st != 0 || !bytes.Equal(got, base[:readCount]) {
				x.Fatalf("initial READ: status=%d err=%v", st, err)
			}
			moved := x.name + ".moved"
			if err := os.Rename(x.p.volume(x.name), x.p.volume(moved)); err != nil {
				x.Fatal(err)
			}
			// A different file takes the old name while oldIno still exists at moved.
			sid := patternedPayload(len(base), 9)
			if err := os.WriteFile(x.p.volume(x.name), sid, 0o644); err != nil {
				x.Fatal(err)
			}
			x.p.srv.Handler().reads.invalidatePath(x.name[1:], false)
			x.fed(x.name)
			x.fed(moved)

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil || st != 0 || !bytes.Equal(got, base[readOff:readOff+readCount]) {
				x.Fatalf("READ(movedFH): status=%d err=%v match_base=%v match_sid=%v",
					st, err, bytes.Equal(got, base[readOff:readOff+readCount]), bytes.Equal(got, sid[readOff:readOff+readCount]))
			}
		},
		"folder_moved": func(x *oldHandleCase) {
			dir := path.Dir(x.name) + "/sub"
			file := dir + "/clip.mov"
			if err := os.Mkdir(x.p.volume(dir), 0o755); err != nil {
				x.Fatal(err)
			}
			base := patternedPayload(150000, 5)
			if err := os.WriteFile(x.p.volume(file), base, 0o644); err != nil {
				x.Fatal(err)
			}
			x.fed(dir)
			x.fed(file)
			fh := x.c.handleOf(x.T, file)
			if st, got, err := x.c.readAtStatus(fh, 0, readCount); err != nil || st != 0 || !bytes.Equal(got, base[:readCount]) {
				x.Fatalf("initial READ: status=%d err=%v", st, err)
			}
			newDir := dir + "_renamed"
			newFile := newDir + "/clip.mov"
			if err := os.Rename(x.p.volume(dir), x.p.volume(newDir)); err != nil {
				x.Fatal(err)
			}
			x.p.srv.Handler().reads.invalidatePath(dir[1:], true)
			x.fed(newDir)
			x.fed(newFile)

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil || st != 0 || !bytes.Equal(got, base[readOff:readOff+readCount]) {
				x.Fatalf("READ(folder-moved FH): status=%d err=%v match=%v", st, err, bytes.Equal(got, base[readOff:readOff+readCount]))
			}
		},
		"own_atomic_saved_over": func(x *oldHandleCase) {
			base := x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			ours := patternedPayload(len(base), 7)
			x.saveOver(fh, ours)
			if err := os.Remove(x.p.volume(x.name)); err != nil {
				x.Fatal(err)
			}
			x.p.uploaded(x.name)
			x.fed(x.name)

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil || st != 0 || !bytes.Equal(got, ours[readOff:readOff+readCount]) {
				x.Fatalf("READ(own SavedOver FH): status=%d err=%v match=%v", st, err, bytes.Equal(got, ours[readOff:readOff+readCount]))
			}
		},
		"synthetic_to_real_handle": func(x *oldHandleCase) {
			body := patternedPayload(150000, 6)
			fh := x.c.create(x.T, x.name, body)
			x.p.uploaded(x.name)
			x.fed(x.name)

			st, got, err := x.c.readAtStatus(fh, readOff, readCount)
			if err != nil || st != 0 || !bytes.Equal(got, body[readOff:readOff+readCount]) {
				x.Fatalf("READ(synthetic-to-real FH): status=%d err=%v match=%v", st, err, bytes.Equal(got, body[readOff:readOff+readCount]))
			}
		},
		"finder_appledouble_sidecar": func(x *oldHandleCase) {
			side := path.Dir(x.name) + "/._" + path.Base(x.name)
			base := patternedPayload(4096, 3)
			if err := os.WriteFile(x.p.volume(side), base, 0o644); err != nil {
				x.Fatal(err)
			}
			if err := os.Link(x.p.volume(side), filepath.Join(x.p.dir, "kept-side-"+path.Base(x.name))); err != nil {
				x.Fatal(err)
			}
			x.fed(side)
			fh := x.c.handleOf(x.T, side)
			sid := patternedPayload(4096, 8)
			tmp := x.p.volume(side) + ".theirs"
			if err := os.WriteFile(tmp, sid, 0o644); err != nil {
				x.Fatal(err)
			}
			if err := os.Rename(tmp, x.p.volume(side)); err != nil {
				x.Fatal(err)
			}
			x.fed(side)

			st, got, err := x.c.readAtStatus(fh, 0, uint32(len(sid)))
			if err != nil || st != 0 || !bytes.Equal(got, sid) {
				x.Fatalf("READ(sidecar FH): status=%d err=%v match=%v", st, err, bytes.Equal(got, sid))
			}
		},
	})
}

// Unit-level coverage for followFile (offline, rc == nil, goneInodes, e.IsDir,
// sidecar), cachedFile.successorFile with handleIno, and openUnmirroredRead.
func TestOpenReplacedReadUnitPaths(t *testing.T) {
	isStaleErr := func(err error) bool {
		var status *nfslib.NFSStatusError
		return errors.As(err, &status) && status.NFSStatus == nfslib.NFSStatusStale
	}

	t.Run("followFile no redis returns stale for replaced regular file", func(t *testing.T) {
		v := newPeerVolume(t)
		oldIno := v.write("clip.mov", []byte("old"))
		v.mirror("clip.mov")
		if err := os.Link(filepath.Join(v.root, "clip.mov"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		fh := v.h.ToHandle(v.fs, []string{"clip.mov"})
		newIno := v.replace("clip.mov", []byte("new"))
		if newIno == oldIno {
			t.Skip("filesystem reused inode")
		}
		v.mirror("clip.mov")

		if _, at, err := v.h.fromHandle(fh, metadata.WaitRead); !isStaleErr(err) {
			t.Fatalf("fromHandle(no redis) = %v, %v, want STALE", at, err)
		}
	})

	t.Run("followFile offline returns stale for replaced regular file", func(t *testing.T) {
		v := newPeerVolume(t)
		v.redis()
		oldIno := v.write("clip.mov", []byte("old"))
		v.mirror("clip.mov")
		if err := os.Link(filepath.Join(v.root, "clip.mov"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		fh := v.h.ToHandle(v.fs, []string{"clip.mov"})
		newIno := v.replace("clip.mov", []byte("new"))
		if newIno == oldIno {
			t.Skip("filesystem reused inode")
		}
		v.mirror("clip.mov")

		pin.SetOffline(true)
		defer pin.SetOffline(false)
		if _, at, err := v.h.fromHandle(fh, metadata.WaitRead); !isStaleErr(err) {
			t.Fatalf("fromHandle(offline) = %v, %v, want STALE", at, err)
		}
	})

	t.Run("followFile preserves directories and sidecars", func(t *testing.T) {
		v := newPeerVolume(t)
		if err := os.Mkdir(filepath.Join(v.root, "dir"), 0o755); err != nil {
			t.Fatal(err)
		}
		v.mirror("dir")
		dirRow := v.h.store.LookupByPath("dir")
		if got, err := v.h.followFile(dirRow.Inode+1000, dirRow, metadata.WaitName); err != nil || got != dirRow {
			t.Fatalf("followFile(dir) = %+v, %v, want preserved dir row", got, err)
		}

		v.write("._clip.mov", []byte("old"))
		v.mirror("._clip.mov")
		if err := os.Link(filepath.Join(v.root, "._clip.mov"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		sideFH := v.h.ToHandle(v.fs, []string{"._clip.mov"})
		v.replace("._clip.mov", []byte("new"))
		v.mirror("._clip.mov")
		if _, at, err := v.h.fromHandle(sideFH, metadata.WaitRead); err != nil || len(at) != 1 || at[0] != "._clip.mov" {
			t.Fatalf("fromHandle(sidecar) = %v, %v, want ._clip.mov", at, err)
		}
	})

	t.Run("cachedFile successorFile enforces handleIno and refreshes mirror", func(t *testing.T) {
		v := newPeerVolume(t)
		oldIno := v.write("cut.prproj", []byte("version one"))
		v.mirror("cut.prproj")
		if err := os.Link(filepath.Join(v.root, "cut.prproj"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		row := v.h.store.LookupByPath("cut.prproj")
		f := &cachedFile{
			name:       "cut.prproj",
			handler:    v.h,
			reads:      v.h.reads,
			inode:      row.Inode,
			handleIno:  oldIno,
			fileSize:   row.Size,
			fusePath:   filepath.Join(v.root, "cut.prproj"),
			cachedInfo: &snapshotFileInfo{name: "cut.prproj", size: row.Size, inode: row.Inode},
		}
		newIno := v.replace("cut.prproj", []byte("version two, longer"))
		if newIno == oldIno {
			t.Skip("filesystem reused inode")
		}
		if _, err := readFile(f, 64); !isStaleErr(err) {
			t.Fatalf("ReadAt after peer replace = %v, want STALE", err)
		}
		_ = f.Close()
		if now := v.h.store.LookupByPath("cut.prproj"); now == nil || now.Inode != newIno {
			t.Errorf("mirror row = %+v, want refreshed newIno %d", now, newIno)
		}
	})

	t.Run("openUnmirroredRead enforces handleIno", func(t *testing.T) {
		v := newPeerVolume(t)
		oldIno := v.write("clip.mov", []byte("old"))
		if err := os.Link(filepath.Join(v.root, "clip.mov"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		newIno := v.replace("clip.mov", []byte("new"))
		if newIno == oldIno {
			t.Skip("filesystem reused inode")
		}
		jfs := &juiceFS{handler: v.h, file: oldIno}
		if f, err := jfs.openUnmirroredRead("clip.mov", filepath.Join(v.root, "clip.mov"), false); !isStaleErr(err) {
			if f != nil {
				_ = f.Close()
			}
			t.Fatalf("openUnmirroredRead(oldIno) = %v, want STALE", err)
		}
		// Matching handle succeeds.
		jfsSame := &juiceFS{handler: v.h, file: newIno}
		f, err := jfsSame.openUnmirroredRead("clip.mov", filepath.Join(v.root, "clip.mov"), false)
		if err != nil {
			t.Fatalf("openUnmirroredRead(newIno) = %v, want nil", err)
		}
		got, rerr := readFile(f, 16)
		_ = f.Close()
		if rerr != nil || string(got) != "new" {
			t.Fatalf("read(newIno) = %q, %v, want \"new\"", got, rerr)
		}
		// Path-based read (file == 0) succeeds.
		if f, err := (&juiceFS{handler: v.h, file: 0}).openUnmirroredRead("clip.mov", filepath.Join(v.root, "clip.mov"), false); err != nil {
			t.Fatalf("openUnmirroredRead(path-based) = %v, want nil", err)
		} else {
			_ = f.Close()
		}
		// Sidecar read succeeds even with a different handle inode.
		v.write("._clip.mov", []byte("side"))
		if f, err := (&juiceFS{handler: v.h, file: oldIno}).openUnmirroredRead("._clip.mov", filepath.Join(v.root, "._clip.mov"), false); err != nil {
			t.Fatalf("openUnmirroredRead(sidecar) = %v, want nil", err)
		} else {
			_ = f.Close()
		}
	})

	t.Run("transient redis error on peer-renamed file returns retryable JUKEBOX", func(t *testing.T) {
		v := newPeerVolume(t)
		shortWait(t, 150*time.Millisecond)
		oldIno := v.write("cut.prproj", []byte("first version"))
		v.mirror("cut.prproj")
		r := v.redis()
		oldFH := v.h.ToHandle(v.fs, []string{"cut.prproj"})

		// Peer renames cut.prproj -> cut_v1.prproj and writes a new file at cut.prproj.
		if err := os.Rename(filepath.Join(v.root, "cut.prproj"), filepath.Join(v.root, "cut_v1.prproj")); err != nil {
			t.Fatal(err)
		}
		newIno := v.write("cut.prproj", []byte("second version"))
		v.mirror("cut.prproj")

		// Redis blips: neither followFile nor staleReadError may permanently STALE
		// or leak the replacement entry's attributes.
		r.mu.Lock()
		r.silent = true
		r.mu.Unlock()
		for _, kind := range []metadata.WaitKind{metadata.WaitRead, metadata.WaitName} {
			if _, at, err := v.h.fromHandle(oldFH, kind); !errors.Is(err, errBackendBlip) {
				t.Errorf("fromHandle(kind=%v) during Redis blip = %v, %v, want retryable JUKEBOX", kind, at, err)
			}
		}
		if err := v.h.staleReadError(oldIno, newIno, "cut.prproj"); !errors.Is(err, errBackendBlip) {
			t.Errorf("staleReadError during Redis blip = %v, want retryable JUKEBOX", err)
		}

		// Once Redis recovers and reports oldIno still on volume, the handle follows the rename.
		r.mu.Lock()
		r.silent = false
		r.mu.Unlock()
		r.file(oldIno, 1)
		v.mirror("cut_v1.prproj")
		if _, at, err := v.h.fromHandle(oldFH, metadata.WaitRead); err != nil || len(at) != 1 || at[0] != "cut_v1.prproj" {
			t.Fatalf("fromHandle after Redis recovery = %v, %v, want cut_v1.prproj", at, err)
		}

		// If this client itself ended oldIno (and it is not mirrored elsewhere),
		// a silent Redis fast-fails to STALE on both paths.
		v2 := newPeerVolume(t)
		shortWait(t, 150*time.Millisecond)
		endedIno := v2.write("cut.prproj", []byte("first version"))
		v2.mirror("cut.prproj")
		if err := os.Link(filepath.Join(v2.root, "cut.prproj"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		r2 := v2.redis()
		endedFH := v2.h.ToHandle(v2.fs, []string{"cut.prproj"})
		endedNew := v2.replace("cut.prproj", []byte("second version"))
		if endedNew == endedIno {
			t.Skip("filesystem reused inode")
		}
		v2.mirror("cut.prproj")
		v2.h.endedInodes.add(endedIno)
		r2.mu.Lock()
		r2.silent = true
		r2.mu.Unlock()
		if _, at, err := v2.h.fromHandle(endedFH, metadata.WaitName); !isStaleErr(err) {
			t.Errorf("fromHandle(ended, silent Redis) = %v, %v, want STALE", at, err)
		}
		if err := v2.h.staleReadError(endedIno, endedNew, "cut.prproj"); !isStaleErr(err) {
			t.Errorf("staleReadError(ended, silent Redis) = %v, want STALE", err)
		}
	})

	t.Run("apart hard-link replacement returns stale", func(t *testing.T) {
		v := newPeerVolume(t)
		oldIno := v.write("a.mov", []byte("original"))
		otherIno := v.write("other.mov", []byte("other file"))
		v.mirror("a.mov")
		v.mirror("other.mov")
		if err := os.Link(filepath.Join(v.root, "a.mov"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		oldFH := v.h.ToHandle(v.fs, []string{"a.mov"})

		// Replace a.mov with a hard link to other.mov so a.mov receives a
		// temporary apart synthetic inode whose fileOf resolves to otherIno.
		if err := os.Remove(filepath.Join(v.root, "a.mov")); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(v.root, "other.mov"), filepath.Join(v.root, "a.mov")); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(filepath.Join(v.root, "a.mov"))
		if err != nil {
			t.Fatal(err)
		}
		e := entryOf("a.mov", fi)
		v.h.store.YieldInode(e, linksOf(fi))
		if err := v.h.store.Insert(e); err != nil {
			t.Fatal(err)
		}
		row := v.h.store.LookupByPath("a.mov")
		if row == nil || !syntheticInode(row.Inode) || v.h.fileOf(row.Inode) != otherIno {
			t.Fatalf("precondition: a.mov row=%+v fileOf=%d, want apart synthetic inode for otherIno=%d",
				row, v.h.fileOf(row.Inode), otherIno)
		}

		if err := v.h.staleReadError(oldIno, row.Inode, "a.mov"); !isStaleErr(err) {
			t.Errorf("staleReadError(apart hard link) = %v, want STALE", err)
		}
		if _, at, err := v.h.fromHandle(oldFH, metadata.WaitRead); !isStaleErr(err) {
			t.Errorf("fromHandle(no redis, apart hard link) = %v, %v, want STALE", at, err)
		}
		v.redis()
		pin.SetOffline(true)
		defer pin.SetOffline(false)
		if _, at, err := v.h.fromHandle(oldFH, metadata.WaitRead); !isStaleErr(err) {
			t.Errorf("fromHandle(offline, apart hard link) = %v, %v, want STALE", at, err)
		}
	})

	t.Run("uploaded synthetic handle SavedOver succeeds", func(t *testing.T) {
		v := newPeerVolume(t)
		shortWait(t, 150*time.Millisecond)
		synIno := metadata.NewSyntheticInode()
		if err := v.h.store.Insert(metadata.MakeEntry("clip.mov", false, 6, time.Now(), synIno)); err != nil {
			t.Fatal(err)
		}
		realIno := v.write("clip.mov", []byte("former"))
		v.h.store.NoteFileInode("clip.mov", synIno, realIno)
		v.mirror("clip.mov")

		// Teammate renames realIno while this Mac saves over clip.mov (keyed by realIno).
		if err := os.Rename(filepath.Join(v.root, "clip.mov"), filepath.Join(v.root, "clip_v1.mov")); err != nil {
			t.Fatal(err)
		}
		mine := metadata.MakeEntry("clip.mov", false, 10, time.Now(), realIno)
		mine.LocalOnly = true
		if err := v.h.store.Insert(mine); err != nil {
			t.Fatal(err)
		}
		if v.h.ToHandle(v.fs, []string{"clip_v1.mov"}) == nil {
			t.Fatal("precondition: clip_v1.mov has no handle")
		}
		newIno := v.write("clip.mov", []byte("saved here"))
		if newIno == realIno {
			t.Skip("filesystem reused inode")
		}
		v.mirror("clip.mov")
		v.redis().file(realIno, 1)

		if !v.h.store.SavedOver(realIno, "clip.mov") {
			t.Fatalf("precondition: SavedOver(realIno=%d, clip.mov) = false, want true", realIno)
		}
		row := v.h.store.LookupByPath("clip.mov")
		if got, err := v.h.followFile(synIno, row, metadata.WaitRead); err != nil || got != row {
			t.Errorf("followFile(uploaded synthetic handle, SavedOver) = %+v, %v, want row", got, err)
		}
		if err := v.h.staleReadError(synIno, newIno, "clip.mov"); err != nil {
			t.Errorf("staleReadError(uploaded synthetic handle, SavedOver) = %v, want nil", err)
		}
	})

	t.Run("DS_Store replaced snapshot returns stale", func(t *testing.T) {
		v := newPeerVolume(t)
		const logicalURL = "redis://127.0.0.1:6379/0"
		digest, err := cache.BackendIdentity(logicalURL)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.SaveVolumeBinding(v.h.store, cache.VolumeBinding{
			Version: 1, Backend: digest, UUID: "open-replaced-dsstore-test", BlockSize: cache.DefaultBlockSize,
		}); err != nil {
			t.Fatal(err)
		}
		session, err := cache.NewSession(cache.SessionConfig{
			Store:        v.h.store,
			LogicalURL:   logicalURL,
			Options:      &redis.Options{Addr: "127.0.0.1:6379"},
			StateDir:     t.TempDir(),
			VerifyReader: func(*cache.Reader) error { return cache.ErrReaderUnavailable },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(session.Stop)
		v.h.SetBoundCacheSession(session, nil, nil)

		oldIno := v.write(".DS_Store", []byte("old dsstore payload"))
		if err := os.Link(filepath.Join(v.root, ".DS_Store"), filepath.Join(t.TempDir(), "keep")); err != nil {
			t.Fatal(err)
		}
		newIno := v.replace(".DS_Store", []byte("new dsstore payload"))
		if newIno == oldIno {
			t.Skip("filesystem reused inode")
		}
		fi, err := os.Lstat(filepath.Join(v.root, ".DS_Store"))
		if err != nil {
			t.Fatal(err)
		}
		entry := entryOf(".DS_Store", fi)
		entry.MtimeNsecKnown = true
		if err := v.h.store.Insert(entry); err != nil {
			t.Fatal(err)
		}
		if !v.h.warmSidecar(".DS_Store", filepath.Join(v.root, ".DS_Store")) {
			t.Fatal("precondition: warmSidecar(.DS_Store) failed")
		}
		if v.h.beginSidecarSnapshotRead(".DS_Store") == nil {
			t.Fatal("precondition: beginSidecarSnapshotRead(.DS_Store) returned nil")
		}

		// Old handle must not receive the replacement .DS_Store snapshot.
		if f, err := (&juiceFS{handler: v.h, file: oldIno}).OpenFile(".DS_Store", os.O_RDONLY, 0); !isStaleErr(err) {
			if f != nil {
				_ = f.Close()
			}
			t.Fatalf("OpenFile(.DS_Store, oldIno) = %v, want STALE", err)
		}
		// Matching handle still uses the resident snapshot fast-path.
		f, err := (&juiceFS{handler: v.h, file: newIno}).OpenFile(".DS_Store", os.O_RDONLY, 0)
		if err != nil {
			t.Fatalf("OpenFile(.DS_Store, newIno) = %v, want nil", err)
		}
		cf, ok := f.(*cachedFile)
		if !ok || cf.snapshotProof == nil {
			_ = f.Close()
			t.Fatalf("OpenFile(.DS_Store, newIno) = %T (snapshotProof=%v), want snapshot *cachedFile", f, cf != nil && cf.snapshotProof != nil)
		}
		got, rerr := readFile(f, 64)
		_ = f.Close()
		if rerr != nil || string(got) != "new dsstore payload" {
			t.Fatalf("read(.DS_Store, newIno) = %q, %v, want \"new dsstore payload\"", got, rerr)
		}

		// Finder ._ AppleDouble sidecar snapshot stays exempt.
		v.write("._clip.mov", []byte("sidecar snapshot body"))
		sfi, err := os.Lstat(filepath.Join(v.root, "._clip.mov"))
		if err != nil {
			t.Fatal(err)
		}
		se := entryOf("._clip.mov", sfi)
		se.MtimeNsecKnown = true
		if err := v.h.store.Insert(se); err != nil {
			t.Fatal(err)
		}
		if !v.h.warmSidecar("._clip.mov", filepath.Join(v.root, "._clip.mov")) || v.h.beginSidecarSnapshotRead("._clip.mov") == nil {
			t.Fatal("precondition: ._clip.mov snapshot not ready")
		}
		sf, err := (&juiceFS{handler: v.h, file: oldIno}).OpenFile("._clip.mov", os.O_RDONLY, 0)
		if err != nil {
			t.Fatalf("OpenFile(._clip.mov, oldIno) = %v, want nil", err)
		}
		_ = sf.Close()
	})
}
