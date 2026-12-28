package nfs

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/metadata"
)

// listDir returns the entry names returned by NFSv3 READDIR for dirPath in wire order.
func (c *macClient) listDir(dirPath string) []string {
	c.t.Helper()
	st, fh := c.lookup(dirPath)
	if st != stOK {
		c.t.Fatalf("LOOKUP %s: status %d", dirPath, st)
	}
	var names []string
	var cookie, verif uint64
	for {
		st, r := c.call("READDIR "+dirPath, &struct {
			rpc.Header
			Dir            []byte
			Cookie, Verify uint64
			Count          uint32
		}{hdr(16), fh, cookie, verif, 64 << 10})
		if st != stOK {
			c.t.Fatalf("READDIR %s: status %d", dirPath, st)
		}
		word := func() (n uint32) {
			if err := binary.Read(r, binary.BigEndian, &n); err != nil {
				c.t.Fatal(err)
			}
			return n
		}
		if word() != 0 {
			_, _ = io.CopyN(io.Discard, r, 84)
		}
		if err := binary.Read(r, binary.BigEndian, &verif); err != nil {
			c.t.Fatal(err)
		}
		for word() != 0 {
			var fileID uint64
			if err := binary.Read(r, binary.BigEndian, &fileID); err != nil {
				c.t.Fatal(err)
			}
			raw, err := xdr.ReadOpaque(r)
			if err != nil {
				c.t.Fatal(err)
			}
			_, _ = io.CopyN(io.Discard, r, int64(-len(raw)&3))
			if err := binary.Read(r, binary.BigEndian, &cookie); err != nil {
				c.t.Fatal(err)
			}
			name := string(raw)
			if name != "." && name != ".." {
				names = append(names, name)
			}
		}
		if word() != 0 {
			break
		}
	}
	return names
}

func (c *macClient) rmdir(name string) uint32 {
	st, _ := c.call("RMDIR "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(13), c.dir(name), path.Base(name)})
	return st
}

func (c *macClient) setMtime(name string, at time.Time) uint32 {
	st, fh := c.lookup(name)
	if st != stOK {
		c.t.Fatalf("LOOKUP %s: status %d", name, st)
	}
	st, _ = c.call("SETATTR "+name, &struct {
		rpc.Header
		Handle []byte
		// sattr3: mode(0), uid(0), gid(0), size(0), atime(SET_TO_CLIENT_TIME=2), mtime(SET_TO_CLIENT_TIME=2), guard(0)
		SetMode, SetUID, SetGID, SetSize uint32
		SetAtime, AtimeSec, AtimeNsec    uint32
		SetMtime, MtimeSec, MtimeNsec    uint32
		Guard                            uint32
	}{
		Header:   hdr(2),
		Handle:   fh,
		SetAtime: 2, AtimeSec: uint32(at.Unix()), AtimeNsec: uint32(at.Nanosecond()),
		SetMtime: 2, MtimeSec: uint32(at.Unix()), MtimeNsec: uint32(at.Nanosecond()),
	})
	return st
}

// Deleting a folder whose files have AppleDouble "._" sidecars.
// On macOS, unlinking a principal file "x" over an NFSv3 mount without native
// xattrs also triggers XNU's xattrfile_remove to unlink "._x". When READDIR
// returns "x" before "._x", shutil.rmtree unlinks "x" (implicitly removing
// "._x") and then gets ENOENT when it attempts to unlink "._x".
func TestDeleteFolderWithAppleDoubleSidecars(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.hasFolder("d-gone")
		if !a.c.save("/d-gone/x", []byte("body")) || !a.c.save("/d-gone/._x", []byte("appledouble")) {
			t.Fatalf("setup saves failed: %s", strings.Join(a.c.log, "\n"))
		}
		a.arrives()

		names := a.c.listDir("/d-gone")
		if len(names) != 2 {
			t.Fatalf("READDIR /d-gone = %q, want 2 entries", names)
		}
		// Walk in READDIR order as Python's shutil.rmtree does on macOS:
		// kernel namei / lstat resolves each entry (NFS LOOKUP) before REMOVE,
		// and unlinking a principal also removes its "._" companion via XNU.
		for _, n := range names {
			full := "/d-gone/" + n
			if st, _ := a.c.lookup(full); st != stOK {
				t.Fatalf("LOOKUP %s before REMOVE failed with NFS status %d (order=%q)", full, st, names)
			}
			if st := a.c.remove(full); st != stOK {
				t.Fatalf("REMOVE %s failed with NFS status %d (order=%q)", full, st, names)
			}
			if !strings.HasPrefix(n, "._") {
				_ = a.c.remove("/d-gone/._" + n) // macOS XNU xattrfile_remove
			}
		}
		if st := a.c.rmdir("/d-gone"); st != stOK {
			t.Fatalf("RMDIR /d-gone failed with NFS status %d", st)
		}
		if _, _, there := a.has("d-gone"); there {
			t.Fatalf("d-gone still exists on the server after rmtree")
		}
	})
}

// Setting the date of a teammate's folder over NFSv3 SETATTR reaches the server
// on both mount and direct engines, for both usual (0755) and private (0700) rights.
func TestDateOfTeammatesFolder(t *testing.T) {
	target := time.Unix(1600000000, 0)
	for _, mode := range []os.FileMode{0o755, 0o700} {
		t.Run(mode.String(), func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				// Create the folder externally on the server (as a teammate does)
				// and mirror it into this Mac's metadata store.
				var ino uint64
				var created time.Time
				if a.cl != nil {
					at, err := a.cl.Mkdir(t.Context(), 1, "d-dated", uint16(mode), 0)
					if err != nil {
						t.Fatal(err)
					}
					ino = at.Inode
					created = time.Unix(0, at.Mtime)
				} else {
					dir := filepath.Join(a.nas, "d-dated")
					if err := os.Mkdir(dir, mode); err != nil {
						t.Fatal(err)
					}
					fi, err := os.Lstat(dir)
					if err != nil {
						t.Fatal(err)
					}
					ino = statInode(fi)
					created = fi.ModTime()
				}
				row := metadata.MakeEntry("d-dated", true, 0, created, ino)
				row.Mode = os.ModeDir | mode
				if err := a.store.Insert(row); err != nil {
					t.Fatal(err)
				}
				if st := a.c.setMtime("/d-dated", target); st != stOK {
					t.Fatalf("SETATTR /d-dated: status %d", st)
				}
				a.arrives()
				_, got, there := a.has("d-dated")
				if !there {
					t.Fatal("d-dated missing on server")
				}
				if !got.Equal(target) {
					t.Fatalf("server mtime of d-dated = %v, want %v", got, target)
				}
			})
		})
	}
}

// On Darwin macFUSE, fsetattrlist on a directory fd can either return an error
// or return nil without updating mtime. If the primary directory-fd update does
// not take effect, dateFolder must not silently drop the wish and leave the
// folder with its original mtime.
func TestDateOfAFolderVerifiesMtimeAppliedOnMount(t *testing.T) {
	a := startOfflineApp(t)
	dir := filepath.Join(a.nas, "d-dated")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	was := fi.ModTime()
	row := metadata.MakeEntry("d-dated", true, 0, was, statInode(fi))
	row.Mode = os.ModeDir | 0o755
	if err := a.store.Insert(row); err != nil {
		t.Fatal(err)
	}

	// Simulate the primary FD mtime call silently leaving the folder's mtime
	// unchanged on the first readback (before fallback runs).
	prevRead := testDateRead
	staleOnce := true
	testDateRead = func(f *os.File) (os.FileInfo, error) {
		got, err := prevRead(f)
		if err != nil {
			return nil, err
		}
		if staleOnce {
			staleOnce = false
			// Restore the old mtime on disk too, as if the first syscall did not move it.
			_ = os.Chtimes(dir, was, was)
			return fi, nil
		}
		return got, nil
	}
	t.Cleanup(func() { testDateRead = prevRead })

	target := time.Unix(1600000000, 0)
	if st := a.c.setMtime("/d-dated", target); st != stOK {
		t.Fatalf("SETATTR /d-dated: status %d", st)
	}
	a.arrives()
	_, got, there := a.has("d-dated")
	if !there {
		t.Fatal("d-dated missing on server")
	}
	if !got.Equal(target) {
		t.Fatalf("server mtime of d-dated = %v (was %v), want %v — unchanged readback was accepted without fallback", got, was, target)
	}
}

// Directory mtime fallback chain and TOCTOU safety:
//   - If dirFDSetMtime returns ENOTSUP, dateDir falls back to Futimes on the same fd.
//   - If both fd calls fail with ENOTSUP, dateDir falls back to lstat-verified
//     UtimesNanoAt(AT_FDCWD, name, AT_SYMLINK_NOFOLLOW).
//   - If a teammate replaces the folder with another folder or a symlink before
//     the path fallback runs, dateDir refuses with ESTALE and leaves the
//     teammate's folder / symlink target untouched.
func TestDateOfAFolderFallsBackAndStaysPinned(t *testing.T) {
	target := time.Unix(1600000000, 0)

	t.Run("utimensat_ENOTSUP_uses_futimes", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prev := dirFDSetMtime
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		t.Cleanup(func() { dirFDSetMtime = prev })

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
	})

	t.Run("both_fd_calls_ENOTSUP_uses_pinned_path", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
		})

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
	})

	for _, swapKind := range []string{"another_folder", "symlink"} {
		t.Run("path_fallback_refuses_"+swapKind, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "d-dated")
			outside := filepath.Join(root, "outside")
			if err := errors.Join(os.Mkdir(dir, 0o755), os.Mkdir(outside, 0o755)); err != nil {
				t.Fatal(err)
			}
			outsideWas := dateOnDisk(t, outside)

			prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
			dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
			dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }
			t.Cleanup(func() {
				dirFDSetMtime = prevFD
				dirFDSetMtimeFutimes = prevFutimes
			})

			var swappedWas time.Time
			beforeDate(t, func() {
				if err := os.Remove(dir); err != nil {
					t.Errorf("remove dir: %v", err)
					return
				}
				if swapKind == "symlink" {
					if err := os.Symlink(outside, dir); err != nil {
						t.Errorf("symlink: %v", err)
					}
					return
				}
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Errorf("mkdir replacement: %v", err)
					return
				}
				swappedWas = dateOnDisk(t, dir)
			})

			_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
			if !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("dateOpenedFile after %s swap: err = %v, want ESTALE", swapKind, err)
			}
			if swapKind == "symlink" {
				if now := dateOnDisk(t, outside); !now.Equal(outsideWas) {
					t.Fatalf("symlink target mtime changed to %v (was %v)", now, outsideWas)
				}
			} else if now := dateOnDisk(t, dir); !now.Equal(swappedWas) {
				t.Fatalf("replacement folder mtime changed to %v (was %v)", now, swappedWas)
			}
		})
	}
}
