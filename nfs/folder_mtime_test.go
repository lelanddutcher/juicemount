package nfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

func (c *macClient) setMtime(name string, at time.Time) uint32 {
	c.t.Helper()
	st, _ := c.setMtimePostAttr(name, at)
	return st
}

func (c *macClient) setMtimePostAttr(name string, at time.Time) (uint32, nfsc.Fattr) {
	c.t.Helper()
	st, fh := c.lookup(name)
	if st != stOK {
		c.t.Fatalf("LOOKUP %s: status %d", name, st)
	}
	return c.setMtimeFHPostAttr(fh, name, at)
}

func (c *macClient) setMtimeFHPostAttr(fh []byte, name string, at time.Time) (uint32, nfsc.Fattr) {
	c.t.Helper()
	st, r := c.call("SETATTR "+name, &struct {
		rpc.Header
		Handle                           []byte
		SetMode, SetUID, SetGID, SetSize uint32
		SetAtime, AtimeSec, AtimeNsec    uint32
		SetMtime, MtimeSec, MtimeNsec    uint32
		Guard                            uint32
	}{
		Header:   hdr(nfsc.NFSProc3SetAttr),
		Handle:   fh,
		SetAtime: 2, AtimeSec: uint32(at.Unix()), AtimeNsec: uint32(at.Nanosecond()),
		SetMtime: 2, MtimeSec: uint32(at.Unix()), MtimeNsec: uint32(at.Nanosecond()),
	})
	if st != stOK {
		return st, nfsc.Fattr{}
	}
	hasPre, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatalf("SETATTR %s read pre_op_attr flag: %v", name, err)
	}
	if hasPre == 1 {
		var pre struct {
			Size       uint64
			Msec, Mnsc uint32
			Csec, Cnsc uint32
		}
		if err := xdr.Read(r, &pre); err != nil {
			c.t.Fatalf("SETATTR %s read pre_op_attr: %v", name, err)
		}
	}
	hasPost, err := xdr.ReadUint32(r)
	if err != nil || hasPost != 1 {
		c.t.Fatalf("SETATTR %s post_op_attr flag=%d err=%v", name, hasPost, err)
	}
	var attr nfsc.Fattr
	if err := xdr.Read(r, &attr); err != nil {
		c.t.Fatalf("SETATTR %s read post_op_attr: %v", name, err)
	}
	return st, attr
}

func (c *macClient) getattrFattr(fh []byte) nfsc.Fattr {
	c.t.Helper()
	st, r := c.call("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{hdr(nfsc.NFSProc3GetAttr), fh})
	if st != stOK {
		c.t.Fatalf("GETATTR: status %d", st)
	}
	var attr nfsc.Fattr
	if err := xdr.Read(r, &attr); err != nil {
		c.t.Fatalf("GETATTR read fattr3: %v", err)
	}
	return attr
}

func fattrMtime(attr nfsc.Fattr) time.Time {
	return time.Unix(int64(attr.Mtime.Seconds), int64(attr.Mtime.Nseconds))
}

// fakeStatFileInfo wraps an os.FileInfo while overriding Sys() so unit tests
// can verify device and file-type checks in dateDirByParentFD deterministically.
type fakeStatFileInfo struct {
	os.FileInfo
	sys any
}

func (f fakeStatFileInfo) Sys() any { return f.sys }

// Setting the date of an externally created folder over NFSv3 SETATTR reaches
// the server on both mount and direct engines for usual (0755) and private
// (0700) rights, and settles waiting_attrs cleanly.
func TestDateOfFolderBothEngines(t *testing.T) {
	target := time.Unix(1600000000, 0)
	for _, mode := range []os.FileMode{0o755, 0o700} {
		t.Run(mode.String(), func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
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
				if n := a.store.CountWaitingAttrs(); n != 0 {
					t.Fatalf("waiting_attrs still has %d entries after settle", n)
				}
			})
		})
	}
}

// Verifies readback no-op detection and fallback behavior in dateDir:
//   - Silent no-op on step 1 falls back to futimes (step 2) without invoking parent-FD.
//   - Silent no-op on steps 1 and 2 falls back to parent-FD utimensat (step 3).
//   - Unchanged timestamp within 1 second (e.g. .9 vs .1) is detected as a silent no-op.
//   - Silent no-op across all 3 steps surfaces errDirMtimeUnchanged (wrapping ENOTSUP).
//   - Microsecond-truncated mount readback is accepted on step 1 without falling back.
//   - Concurrent directory modification (mtime advancing past pre) settles in 1 call.
//   - fstat readback errors propagate immediately without masking or falling through.
func TestDateDirReadbackSilentNoOpFallback(t *testing.T) {
	t.Run("step1_silent_noop_uses_futimes", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		target := time.Unix(1600000000, 0)

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var fdCalls, futimesCalls, parentCalls int
		dirFDSetMtime = func(int, int64) error {
			fdCalls++
			return nil // silent no-op
		}
		dirFDSetMtimeFutimes = func(fd int, ns int64) error {
			futimesCalls++
			return prevFutimes(fd, ns)
		}
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			parentCalls++
			return prevParent(parentFD, base, ns)
		}

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
		if fdCalls != 1 || futimesCalls != 1 || parentCalls != 0 {
			t.Fatalf("calls = (fd=%d, futimes=%d, parent=%d), want (1, 1, 0)", fdCalls, futimesCalls, parentCalls)
		}
	})

	t.Run("step1_and_step2_silent_noop_uses_parent_fd", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		target := time.Unix(1600000000, 0)

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var fdCalls, futimesCalls, parentCalls int
		dirFDSetMtime = func(int, int64) error { fdCalls++; return nil }
		dirFDSetMtimeFutimes = func(int, int64) error { futimesCalls++; return nil }
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			parentCalls++
			return prevParent(parentFD, base, ns)
		}

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
		if fdCalls != 1 || futimesCalls != 1 || parentCalls != 1 {
			t.Fatalf("calls = (fd=%d, futimes=%d, parent=%d), want (1, 1, 1)", fdCalls, futimesCalls, parentCalls)
		}
	})

	t.Run("silent_noop_within_one_second_triggers_fallback", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-subsec")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		initial := time.Unix(1600000040, 900_000_000)
		target := time.Unix(1600000040, 100_000_000)
		if err := os.Chtimes(dir, initial, initial); err != nil {
			t.Fatal(err)
		}

		prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
		})
		var futimesCalls int
		dirFDSetMtime = func(int, int64) error { return nil } // silent no-op leaving .9
		dirFDSetMtimeFutimes = func(fd int, ns int64) error {
			futimesCalls++
			return prevFutimes(fd, ns)
		}

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if futimesCalls != 1 {
			t.Fatalf("futimesCalls = %d, want 1 (unchanged .9 vs .1 must trigger fallback)", futimesCalls)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
	})

	t.Run("all_steps_silent_noop_returns_error", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-noop")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		was := time.Unix(1700000000, 0)
		if err := os.Chtimes(dir, was, was); err != nil {
			t.Fatal(err)
		}
		target := time.Unix(1600000000, 0)

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		dirFDSetMtime = func(int, int64) error { return nil }
		dirFDSetMtimeFutimes = func(int, int64) error { return nil }
		dirParentFDSetMtime = func(int, string, int64) error { return nil }

		_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if !errors.Is(err, errDirMtimeUnchanged) || !errors.Is(err, syscall.ENOTSUP) {
			t.Fatalf("err = %v, want errDirMtimeUnchanged wrapping ENOTSUP", err)
		}
		if now := dateOnDisk(t, dir); !now.Equal(was) {
			t.Fatalf("dir mtime = %v, want unchanged %v", now, was)
		}
	})

	t.Run("microsecond_truncated_mount_accepted_on_step1", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-micro")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		target := time.Unix(1600000000, 123_456_789)
		wantTrunc := time.Unix(1600000000, 123_456_000)

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var futimesCalls, parentCalls int
		dirFDSetMtime = func(fd int, ns int64) error {
			// Simulate a mount that truncates nanoseconds to microseconds.
			return prevFD(fd, truncMicro(time.Unix(0, ns)).UnixNano())
		}
		dirFDSetMtimeFutimes = func(fd int, ns int64) error {
			futimesCalls++
			return prevFutimes(fd, ns)
		}
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			parentCalls++
			return prevParent(parentFD, base, ns)
		}

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(wantTrunc) {
			t.Fatalf("got %v, want %v", got, wantTrunc)
		}
		if futimesCalls != 0 || parentCalls != 0 {
			t.Fatalf("fallback called unnecessarily: futimes=%d parent=%d", futimesCalls, parentCalls)
		}
	})

	t.Run("concurrent_folder_change_does_not_retry_three_times", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-concurrent")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		pre := time.Unix(1700000000, 100_000_000)
		newer := time.Unix(1700000000, 500_000_000)
		target := time.Unix(1600000000, 0)
		if err := os.Chtimes(dir, pre, pre); err != nil {
			t.Fatal(err)
		}

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var fdCalls, futimesCalls, parentCalls int
		dirFDSetMtime = func(fd int, ns int64) error {
			fdCalls++
			if err := prevFD(fd, ns); err != nil {
				return err
			}
			// Simulate a teammate creating a file right after our set, advancing mtime past pre.
			return os.Chtimes(dir, newer, newer)
		}
		dirFDSetMtimeFutimes = func(int, int64) error { futimesCalls++; return nil }
		dirParentFDSetMtime = func(int, string, int64) error { parentCalls++; return nil }

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(newer) {
			t.Fatalf("got %v, want %v", got, newer)
		}
		if fdCalls != 1 || futimesCalls != 0 || parentCalls != 0 {
			t.Fatalf("calls = (fd=%d, futimes=%d, parent=%d), want (1, 0, 0)", fdCalls, futimesCalls, parentCalls)
		}
	})

	t.Run("readback_stat_error_propagates", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-readerr")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prevRead, prevFutimes, prevParent := testDateRead, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			testDateRead = prevRead
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var futimesCalls, parentCalls int
		testDateRead = func(*os.File) (os.FileInfo, error) { return nil, syscall.EIO }
		dirFDSetMtimeFutimes = func(int, int64) error { futimesCalls++; return nil }
		dirParentFDSetMtime = func(int, string, int64) error { parentCalls++; return nil }

		_, err := dateOpenedFile(dir, time.Unix(1600000000, 0), true, func(uint64) error { return nil })
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("err = %v, want EIO", err)
		}
		if futimesCalls != 0 || parentCalls != 0 {
			t.Fatalf("fallback ran after readback error: futimes=%d parent=%d", futimesCalls, parentCalls)
		}
	})
}

// Verifies error fallback ordering across all 3 steps in dateDir.
func TestDateDirErrorFallbackChain(t *testing.T) {
	target := time.Unix(1600000000, 0)

	t.Run("utimensat_error_uses_futimes", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var futimesCalls, parentCalls int
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(fd int, ns int64) error {
			futimesCalls++
			return prevFutimes(fd, ns)
		}
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			parentCalls++
			return prevParent(parentFD, base, ns)
		}

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
		if futimesCalls != 1 || parentCalls != 0 {
			t.Fatalf("calls = (futimes=%d, parent=%d), want (1, 0)", futimesCalls, parentCalls)
		}
	})

	t.Run("both_fd_calls_error_uses_parent_fd", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
		})
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }

		got, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOpenedFile: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, dir).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), target)
		}
	})

	t.Run("all_three_fail_returns_last_error", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "d-fail")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.EINVAL }
		dirParentFDSetMtime = func(int, string, int64) error { return syscall.EPERM }

		_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if !errors.Is(err, syscall.EPERM) {
			t.Fatalf("err = %v, want EPERM", err)
		}
	})
}

// Verifies O_NOFOLLOW, directory-type, inode/device pinning, parent-FD symlink
// refusal, AT_SYMLINK_NOFOLLOW, and FUSE identity gate enforcement.
func TestDateDirSymlinkAndPinningSafety(t *testing.T) {
	target := time.Unix(1600000000, 0)

	t.Run("direct_symlink_refused", func(t *testing.T) {
		root := t.TempDir()
		outside := filepath.Join(root, "outside")
		link := filepath.Join(root, "link")
		if err := errors.Join(os.Mkdir(outside, 0o755), os.Symlink(outside, link)); err != nil {
			t.Fatal(err)
		}
		outsideWas := dateOnDisk(t, outside)

		_, err := dateOpenedFile(link, target, true, func(uint64) error { return nil })
		if !errors.Is(err, syscall.ELOOP) {
			t.Fatalf("err = %v, want ELOOP", err)
		}
		if now := dateOnDisk(t, outside); !now.Equal(outsideWas) {
			t.Fatalf("symlink target mtime changed to %v (was %v)", now, outsideWas)
		}
	})

	t.Run("regular_file_refused_for_dir", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "plain")
		if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		was := dateOnDisk(t, file)

		_, err := dateOpenedFile(file, target, true, func(uint64) error { return nil })
		if !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("err = %v, want ESTALE", err)
		}
		if now := dateOnDisk(t, file); !now.Equal(was) {
			t.Fatalf("regular file mtime changed to %v (was %v)", now, was)
		}
	})

	for _, swapKind := range []string{"another_folder", "symlink", "regular_file"} {
		t.Run("parent_fd_refuses_swap_to_"+swapKind, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "d-dated")
			outside := filepath.Join(root, "outside")
			if err := errors.Join(os.Mkdir(dir, 0o755), os.Mkdir(outside, 0o755)); err != nil {
				t.Fatal(err)
			}
			outsideWas := dateOnDisk(t, outside)

			prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
			t.Cleanup(func() {
				dirFDSetMtime = prevFD
				dirFDSetMtimeFutimes = prevFutimes
			})
			dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
			dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }

			var swappedWas time.Time
			beforeDate(t, func() {
				if err := os.Remove(dir); err != nil {
					t.Errorf("remove dir: %v", err)
					return
				}
				switch swapKind {
				case "symlink":
					if err := os.Symlink(outside, dir); err != nil {
						t.Errorf("symlink: %v", err)
					}
				case "another_folder":
					if err := os.Mkdir(dir, 0o755); err != nil {
						t.Errorf("mkdir replacement: %v", err)
						return
					}
					swappedWas = dateOnDisk(t, dir)
				case "regular_file":
					if err := os.WriteFile(dir, []byte("x"), 0o644); err != nil {
						t.Errorf("writefile replacement: %v", err)
						return
					}
					swappedWas = dateOnDisk(t, dir)
				}
			})

			_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
			if !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("after %s swap: err = %v, want ESTALE", swapKind, err)
			}
			if swapKind == "symlink" {
				if now := dateOnDisk(t, outside); !now.Equal(outsideWas) {
					t.Fatalf("symlink target mtime changed to %v (was %v)", now, outsideWas)
				}
			} else if now := dateOnDisk(t, dir); !now.Equal(swappedWas) {
				t.Fatalf("replacement %s mtime changed to %v (was %v)", swapKind, now, swappedWas)
			}
		})
	}

	t.Run("parent_fd_utimensat_uses_AT_SYMLINK_NOFOLLOW", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "d-dated")
		outside := filepath.Join(root, "outside")
		if err := errors.Join(os.Mkdir(dir, 0o755), os.Mkdir(outside, 0o755)); err != nil {
			t.Fatal(err)
		}
		outsideWas := dateOnDisk(t, outside)

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			// Swap dir -> symlink(outside) AFTER Fstatat passed and right before UtimesNanoAt.
			if err := os.Remove(dir); err != nil {
				return err
			}
			if err := os.Symlink(outside, dir); err != nil {
				return err
			}
			return prevParent(parentFD, base, ns)
		}

		_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if err == nil {
			t.Fatal("expected error when dir was swapped to symlink before UtimesNanoAt")
		}
		if now := dateOnDisk(t, outside); !now.Equal(outsideWas) {
			t.Fatalf("AT_SYMLINK_NOFOLLOW violated: symlink target mtime changed to %v (was %v)", now, outsideWas)
		}
	})

	t.Run("parent_fd_refuses_symlink_parent", func(t *testing.T) {
		root := t.TempDir()
		realParent := filepath.Join(root, "real")
		altParent := filepath.Join(root, "alt")
		dir := filepath.Join(realParent, "d-dated")
		altDir := filepath.Join(altParent, "d-dated")
		if err := errors.Join(os.Mkdir(realParent, 0o755), os.Mkdir(altParent, 0o755), os.Mkdir(dir, 0o755), os.Mkdir(altDir, 0o755)); err != nil {
			t.Fatal(err)
		}
		altWas := dateOnDisk(t, altDir)
		prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
		})
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }

		beforeDate(t, func() {
			moved := filepath.Join(root, "moved")
			if err := os.Rename(realParent, moved); err != nil {
				t.Errorf("rename parent: %v", err)
				return
			}
			if err := os.Symlink(altParent, realParent); err != nil {
				t.Errorf("symlink parent: %v", err)
			}
		})

		_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		// POSIX allows O_DIRECTORY|O_NOFOLLOW on a symlink to return either ENOTDIR (Linux) or ELOOP (Darwin).
		if !errors.Is(err, syscall.ELOOP) && !errors.Is(err, syscall.ENOTDIR) {
			t.Fatalf("err = %v, want ELOOP or ENOTDIR when parent dir became a symlink", err)
		}
		if now := dateOnDisk(t, altDir); !now.Equal(altWas) {
			t.Fatalf("symlink-parent decoy dir mtime changed to %v (was %v)", now, altWas)
		}
	})

	t.Run("parent_fd_checks_dev_and_isdir_explicitly", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "d-dated")
		file := filepath.Join(root, "plain")
		if err := errors.Join(os.Mkdir(dir, 0o755), os.WriteFile(file, []byte("x"), 0o644)); err != nil {
			t.Fatal(err)
		}
		dirFI, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		dirSt := *dirFI.Sys().(*syscall.Stat_t)
		dirWas := dirFI.ModTime()
		badDev := dirSt
		badDev.Dev++
		if err := dateDirByParentFD(dir, fakeStatFileInfo{FileInfo: dirFI, sys: &badDev}, target.UnixNano()); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("dev mismatch: err = %v, want ESTALE", err)
		}
		if now := dateOnDisk(t, dir); !now.Equal(dirWas) {
			t.Fatalf("dir mtime changed on dev mismatch: %v (was %v)", now, dirWas)
		}

		// Same Ino and Dev as a regular file, testing the IsDir() guard specifically.
		fileFI, err := os.Lstat(file)
		if err != nil {
			t.Fatal(err)
		}
		fileSt := *fileFI.Sys().(*syscall.Stat_t)
		fileWas := fileFI.ModTime()
		if err := dateDirByParentFD(file, fakeStatFileInfo{FileInfo: fileFI, sys: &fileSt}, target.UnixNano()); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("non-dir with matching ino/dev: err = %v, want ESTALE", err)
		}
		if now := dateOnDisk(t, file); !now.Equal(fileWas) {
			t.Fatalf("file mtime changed when IsDir check should have rejected it: %v (was %v)", now, fileWas)
		}
	})

	t.Run("parent_fd_refuses_unmounted_fuse_identity_gate", func(t *testing.T) {
		root := t.TempDir()
		mp := filepath.Join(root, "mnt")
		dir := filepath.Join(mp, "d-dated")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		was := dateOnDisk(t, dir)
		pin.SetFUSEIdentityPath(mp) // plain directory on same fs as parent => unmounted
		t.Cleanup(func() { pin.SetFUSEIdentityPath("") })

		prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
		})
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = func(int, int64) error { return syscall.ENOTSUP }

		_, err := dateOpenedFile(dir, target, true, func(uint64) error { return nil })
		if !errors.Is(err, pin.ErrFUSEIdentityGate) {
			t.Fatalf("err = %v, want ErrFUSEIdentityGate", err)
		}
		if now := dateOnDisk(t, dir); !now.Equal(was) {
			t.Fatalf("dir mtime changed despite FUSE identity gate: %v (was %v)", now, was)
		}
	})
}

// End-to-end mount handler + drainer test: when the primary directory mtime
// syscall silently no-ops, readback detects it and falls back cleanly so the
// folder receives its mtime on the server and waiting_attrs settles to 0.
func TestDateFolderHandlerSilentNoOpFallsBackEndToEnd(t *testing.T) {
	prevFD, prevFutimes := dirFDSetMtime, dirFDSetMtimeFutimes
	t.Cleanup(func() {
		dirFDSetMtime = prevFD
		dirFDSetMtimeFutimes = prevFutimes
	})
	var fdCalls, futimesCalls atomic.Int32
	dirFDSetMtime = func(int, int64) error {
		fdCalls.Add(1)
		return nil // simulate macFUSE silent no-op
	}
	dirFDSetMtimeFutimes = func(fd int, ns int64) error {
		futimesCalls.Add(1)
		return prevFutimes(fd, ns)
	}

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
	row.Mode = fs.ModeDir | 0o755
	if err := a.store.Insert(row); err != nil {
		t.Fatal(err)
	}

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
		t.Fatalf("server mtime of d-dated = %v (was %v), want %v", got, was, target)
	}
	if fdCalls.Load() < 1 || futimesCalls.Load() < 1 {
		t.Fatalf("expected silent no-op on step 1 then futimes fallback, got fdCalls=%d futimesCalls=%d", fdCalls.Load(), futimesCalls.Load())
	}
	if n := a.store.CountWaitingAttrs(); n != 0 {
		t.Fatalf("waiting_attrs still has %d entries after settle", n)
	}
}

// End-to-end waiting_attrs persistence & retry test: if every directory mtime
// syscall silently no-ops, settleAttr MUST NOT falsely mark waiting_attrs as
// done — it keeps the entry persisted for retry, and once a fallback succeeds
// on a subsequent retry, the folder gets its mtime and waiting_attrs clears.
func TestDateFolderWaitingAttrsPersistsAndRetriesOnSilentNoOp(t *testing.T) {
	prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
	t.Cleanup(func() {
		dirFDSetMtime = prevFD
		dirFDSetMtimeFutimes = prevFutimes
		dirParentFDSetMtime = prevParent
	})
	// All 3 methods silently no-op on the first attempt.
	dirFDSetMtime = func(int, int64) error { return nil }
	dirFDSetMtimeFutimes = func(int, int64) error { return nil }
	dirParentFDSetMtime = func(int, string, int64) error { return nil }

	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	_ = spool
	d.ns = jfs.handler
	jfs.handler.drainer.Store(d)

	dir := filepath.Join(root, "d-dated")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	was := time.Unix(1700000000, 0)
	if err := os.Chtimes(dir, was, was); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	ino := statInode(fi)
	row := metadata.MakeEntry("d-dated", true, 0, was, ino)
	row.Mode = fs.ModeDir | 0o755
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}

	target := time.Unix(1600000000, 0)
	if err := jfs.handler.Change(jfs).Chtimes("d-dated", target, target); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}
	if n := jfs.handler.store.CountWaitingAttrs(); n != 1 {
		t.Fatalf("waiting_attrs count after Chtimes = %d, want 1", n)
	}

	// Attempt 1: every syscall silently no-ops. waiting_attrs MUST stay persisted.
	closeNow(t, d)
	if n := jfs.handler.store.CountWaitingAttrs(); n != 1 {
		t.Fatalf("waiting_attrs falsely cleared after silent no-op (count=%d, want 1)", n)
	}
	w, ok := jfs.handler.store.WaitingAttrsOf(ino)
	if !ok || !w.SetsDate || w.Date != target.UnixNano() {
		t.Fatalf("waiting_attrs row = %+v (ok=%v), want SetsDate=true Date=%d", w, ok, target.UnixNano())
	}
	if now := dateOnDisk(t, dir); !now.Equal(was) {
		t.Fatalf("dir mtime unexpectedly changed to %v during silent no-op", now)
	}

	// Attempt 2: fallback now works (clear retry backoff to trigger immediately).
	dirFDSetMtimeFutimes = prevFutimes
	d.attrsRetry.clear(int64(ino))
	closeNow(t, d)

	if n := jfs.handler.store.CountWaitingAttrs(); n != 0 {
		t.Fatalf("waiting_attrs count after successful retry = %d, want 0", n)
	}
	if now := dateOnDisk(t, dir); !now.Equal(target) {
		t.Fatalf("dir mtime after retry = %v, want %v", now, target)
	}
}

// Verifies that Step 2 (dirFDSetMtimeFutimes) truncates nanoseconds DOWN to
// microseconds so readback agrees with dirDateApplied for sub-microsecond
// timestamps, .999999001/.999999999 boundaries, and pre-1970 timestamps,
// without rolling over or falling through to Step 3.
func TestDateDirFutimesSubMicrosecondAndPre1970(t *testing.T) {
	cases := []struct {
		name   string
		target time.Time
		want   time.Time
	}{
		{"sub_microsecond", time.Unix(1600000000, 123_456_789), time.Unix(1600000000, 123_456_000)},
		{"one_nanosecond", time.Unix(1600000000, 1), time.Unix(1600000000, 0)},
		{"near_rollover_low", time.Unix(1600000000, 999_999_001), time.Unix(1600000000, 999_999_000)},
		{"near_rollover_max", time.Unix(1600000000, 999_999_999), time.Unix(1600000000, 999_999_000)},
		{"pre_1970_exact", time.Unix(-1, 0), time.Unix(-1, 0)},
		{"pre_1970_sub_micro", time.Unix(-2, 999_999_999), time.Unix(-2, 999_999_000)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "d-futimes")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			initial := time.Unix(1700000000, 0)
			if err := os.Chtimes(dir, initial, initial); err != nil {
				t.Fatal(err)
			}

			prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
			t.Cleanup(func() {
				dirFDSetMtime = prevFD
				dirFDSetMtimeFutimes = prevFutimes
				dirParentFDSetMtime = prevParent
			})
			var fdCalls, futimesCalls, parentCalls int
			dirFDSetMtime = func(int, int64) error {
				fdCalls++
				return nil // Step 1 silent no-op
			}
			dirFDSetMtimeFutimes = func(fd int, ns int64) error {
				futimesCalls++
				return prevFutimes(fd, ns)
			}
			// Even if Step 3 also silently no-ops, Step 2 must settle cleanly on its own.
			dirParentFDSetMtime = func(int, string, int64) error {
				parentCalls++
				return nil
			}

			got, err := dateOpenedFile(dir, tc.target, true, func(uint64) error { return nil })
			if err != nil {
				t.Fatalf("dateOpenedFile(%v): %v (on disk: %v)", tc.target, err, dateOnDisk(t, dir))
			}
			if !got.Equal(tc.want) || !dateOnDisk(t, dir).Equal(tc.want) {
				t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, dir), tc.want)
			}
			if fdCalls != 1 || futimesCalls != 1 || parentCalls != 0 {
				t.Fatalf("calls = (fd=%d, futimes=%d, parent=%d), want (1, 1, 0)", fdCalls, futimesCalls, parentCalls)
			}
		})
	}
}

// Verifies that dating the volume root (rel == "" or "/") never invokes
// dateDirByParentFD (which would open filepath.Dir(fusePath) on the host volume
// and falsely fail with pin.ErrFUSEIdentityGate), while non-root directories
// still use the parent-FD fallback when FD-pinned steps fail or no-op.
func TestDateDirVolumeRootSkipsParentFDFallback(t *testing.T) {
	target := time.Unix(1600000000, 0)

	for _, rel := range []string{"", "/", "."} {
		t.Run("root_rel_"+rel+"_skips_parent_fd_and_identity_gate", func(t *testing.T) {
			root := t.TempDir()
			was := time.Unix(1700000000, 0)
			if err := os.Chtimes(root, was, was); err != nil {
				t.Fatal(err)
			}
			// Arm FUSEIdentityPath on root so any attempt to open filepath.Dir(root)
			// in dateDirByParentFD would immediately trigger pin.ErrFUSEIdentityGate.
			pin.SetFUSEIdentityPath(root)
			t.Cleanup(func() { pin.SetFUSEIdentityPath("") })

			prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
			t.Cleanup(func() {
				dirFDSetMtime = prevFD
				dirFDSetMtimeFutimes = prevFutimes
				dirParentFDSetMtime = prevParent
			})
			var fdCalls, futimesCalls, parentCalls int
			dirFDSetMtime = func(int, int64) error { fdCalls++; return nil }
			dirFDSetMtimeFutimes = func(int, int64) error { futimesCalls++; return nil }
			dirParentFDSetMtime = func(int, string, int64) error { parentCalls++; return nil }

			h := &JuiceMountHandler{fusePath: root}
			_, err := h.dateOnServer(nil, nil, rel, target, true, func(uint64) error { return nil })
			if errors.Is(err, pin.ErrFUSEIdentityGate) {
				t.Fatalf("volume root falsely triggered ErrFUSEIdentityGate: %v", err)
			}
			if !errors.Is(err, errDirMtimeUnchanged) || !errors.Is(err, syscall.ENOTSUP) {
				t.Fatalf("err = %v, want errDirMtimeUnchanged wrapping ENOTSUP", err)
			}
			if fdCalls != 1 || futimesCalls != 1 || parentCalls != 0 {
				t.Fatalf("calls = (fd=%d, futimes=%d, parent=%d), want (1, 1, 0)", fdCalls, futimesCalls, parentCalls)
			}
		})
	}

	t.Run("root_succeeds_via_futimes_without_parent_fd", func(t *testing.T) {
		root := t.TempDir()
		was := time.Unix(1700000000, 0)
		if err := os.Chtimes(root, was, was); err != nil {
			t.Fatal(err)
		}
		pin.SetFUSEIdentityPath(root)
		t.Cleanup(func() { pin.SetFUSEIdentityPath("") })

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var parentCalls int
		dirFDSetMtime = func(int, int64) error { return syscall.ENOTSUP }
		dirFDSetMtimeFutimes = prevFutimes
		dirParentFDSetMtime = func(int, string, int64) error { parentCalls++; return nil }

		h := &JuiceMountHandler{fusePath: root}
		got, err := h.dateOnServer(nil, nil, "", target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOnServer root: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, root).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, root), target)
		}
		if parentCalls != 0 {
			t.Fatalf("parentCalls = %d, want 0", parentCalls)
		}
	})

	t.Run("child_dir_still_uses_parent_fd_fallback", func(t *testing.T) {
		root := t.TempDir()
		sub := filepath.Join(root, "sub")
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}

		prevFD, prevFutimes, prevParent := dirFDSetMtime, dirFDSetMtimeFutimes, dirParentFDSetMtime
		t.Cleanup(func() {
			dirFDSetMtime = prevFD
			dirFDSetMtimeFutimes = prevFutimes
			dirParentFDSetMtime = prevParent
		})
		var parentCalls int
		dirFDSetMtime = func(int, int64) error { return nil }
		dirFDSetMtimeFutimes = func(int, int64) error { return nil }
		dirParentFDSetMtime = func(parentFD int, base string, ns int64) error {
			parentCalls++
			return prevParent(parentFD, base, ns)
		}

		h := &JuiceMountHandler{fusePath: root}
		got, err := h.dateOnServer(nil, nil, "sub", target, true, func(uint64) error { return nil })
		if err != nil {
			t.Fatalf("dateOnServer sub: %v", err)
		}
		if !got.Equal(target) || !dateOnDisk(t, sub).Equal(target) {
			t.Fatalf("got %v, on disk %v, want %v", got, dateOnDisk(t, sub), target)
		}
		if parentCalls != 1 {
			t.Fatalf("parentCalls = %d, want 1", parentCalls)
		}
	})
}

// Reproduces the macOS XNU default_setxattr clobber sequence on peer/server
// folders while waiting_attrs is still queued:
//  1. Peer folder exists with creation mtime, pre-serialized GETATTR cache is
//     warmed, and a prior NoteDirectoryChanged overlay is present.
//  2. Client sends NFS3PROC_SETATTR(mtime = 1600000000); SETATTR post_op_attr
//     MUST immediately report 1600000000 (not creation time or visibility now).
//  3. Client sends NFS3PROC_GETATTR while waiting_attrs is still pending;
//     GETATTR MUST report 1600000000 (not stale pre-serialized XDR bytes).
//  4. Simulated XNU default_setxattr sends NFS3PROC_SETATTR #2 with the mtime
//     observed from GETATTR.
//  5. Drainer settles waiting_attrs -> BOTH the server directory AND post-settle
//     NFS3PROC_GETATTR MUST keep mtime == 1600000000 (never reverting to
//     creation time once waiting_attrs clears).
func TestDirMtimeXNUDefaultSetXattrSequencePreservesDate(t *testing.T) {
	target := time.Unix(1600000000, 0)

	t.Run("while_waiting_attrs_gated_on_mount_engine", func(t *testing.T) {
		prevFD := dirFDSetMtime
		releaseDrain := make(chan struct{})
		var releaseOnce atomic.Bool
		release := func() {
			if releaseOnce.CompareAndSwap(false, true) {
				close(releaseDrain)
			}
		}
		t.Cleanup(func() {
			release()
			dirFDSetMtime = prevFD
		})
		dirFDSetMtime = func(fd int, ns int64) error {
			<-releaseDrain
			return prevFD(fd, ns)
		}

		a := startOfflineApp(t)
		dir := filepath.Join(a.nas, "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		created := time.Unix(1700000000, 0)
		if err := os.Chtimes(dir, created, created); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		row := metadata.MakeEntry("d-dated", true, 0, fi.ModTime(), statInode(fi))
		row.Mode = fs.ModeDir | 0o755
		if err := a.store.Insert(row); err != nil {
			t.Fatal(err)
		}

		st, fh := a.c.lookup("/d-dated")
		if st != stOK {
			t.Fatalf("LOOKUP /d-dated: status %d", st)
		}
		// Warm the pre-serialized GETATTR XDR cache with creation time, and
		// also install a stale NoteDirectoryChanged visibility overlay.
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(created) {
			t.Fatalf("initial GETATTR mtime = %v, want %v", got, created)
		}
		a.store.NoteDirectoryChanged("d-dated")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(created) {
			t.Fatalf("post-NoteDirectoryChanged GETATTR mtime = %v, want > %v", got, created)
		}

		// SETATTR #1: client dates the peer folder to 1600000000.
		st, post1 := a.c.setMtimeFHPostAttr(fh, "/d-dated", target)
		if st != stOK {
			t.Fatalf("SETATTR #1: status %d", st)
		}
		if got := fattrMtime(post1); !got.Equal(target) {
			t.Fatalf("SETATTR #1 post_op_attr mtime = %v, want %v", got, target)
		}

		// GETATTR while waiting_attrs is still pending must return 1600000000
		// (never stale cached XDR bytes or stale visibility mtime).
		observed := fattrMtime(a.c.getattrFattr(fh))
		if !observed.Equal(target) {
			t.Fatalf("GETATTR while waiting = %v, want %v", observed, target)
		}
		if n := a.store.CountWaitingAttrs(); n != 1 {
			t.Fatalf("waiting_attrs count while gated = %d, want 1", n)
		}

		// Simulated XNU default_setxattr: SETATTR #2 re-writes observed mtime.
		st, post2 := a.c.setMtimeFHPostAttr(fh, "/d-dated", observed)
		if st != stOK {
			t.Fatalf("SETATTR #2: status %d", st)
		}
		if got := fattrMtime(post2); !got.Equal(target) {
			t.Fatalf("SETATTR #2 post_op_attr mtime = %v, want %v", got, target)
		}

		// Let the drainer settle waiting_attrs to 0.
		release()
		a.arrives()
		if n := a.store.CountWaitingAttrs(); n != 0 {
			t.Fatalf("waiting_attrs count after settle = %d, want 0", n)
		}

		// Backend directory AND post-settle wire GETATTR must both keep 1600000000.
		_, srvMtime, there := a.has("d-dated")
		if !there || !srvMtime.Equal(target) {
			t.Fatalf("server d-dated there=%v mtime=%v, want %v", there, srvMtime, target)
		}
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(target) {
			t.Fatalf("post-settle GETATTR mtime = %v, want %v", got, target)
		}
	})

	t.Run("both_engines", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			var ino uint64
			var created time.Time
			if a.cl != nil {
				at, err := a.cl.Mkdir(t.Context(), 1, "d-dated", 0o755, 0)
				if err != nil {
					t.Fatal(err)
				}
				ino, created = at.Inode, time.Unix(0, at.Mtime)
			} else {
				dir := filepath.Join(a.nas, "d-dated")
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				fi, err := os.Lstat(dir)
				if err != nil {
					t.Fatal(err)
				}
				ino, created = statInode(fi), fi.ModTime()
			}
			row := metadata.MakeEntry("d-dated", true, 0, created, ino)
			row.Mode = fs.ModeDir | 0o755
			if err := a.store.Insert(row); err != nil {
				t.Fatal(err)
			}

			st, fh := a.c.lookup("/d-dated")
			if st != stOK {
				t.Fatalf("LOOKUP /d-dated: status %d", st)
			}
			_ = a.c.getattrFattr(fh) // warm GETATTR cache

			st, post1 := a.c.setMtimeFHPostAttr(fh, "/d-dated", target)
			if st != stOK {
				t.Fatalf("SETATTR #1: status %d", st)
			}
			if got := fattrMtime(post1); !got.Equal(target) {
				t.Fatalf("SETATTR #1 post_op_attr mtime = %v, want %v", got, target)
			}
			observed := fattrMtime(a.c.getattrFattr(fh))
			if !observed.Equal(target) {
				t.Fatalf("GETATTR after SETATTR #1 = %v, want %v", observed, target)
			}
			// Simulated XNU default_setxattr re-write.
			if st, _ := a.c.setMtimeFHPostAttr(fh, "/d-dated", observed); st != stOK {
				t.Fatalf("SETATTR #2: status %d", st)
			}

			a.arrives()
			if n := a.store.CountWaitingAttrs(); n != 0 {
				t.Fatalf("waiting_attrs count after settle = %d, want 0", n)
			}
			_, srvMtime, there := a.has("d-dated")
			if !there || !srvMtime.Equal(target) {
				t.Fatalf("server d-dated there=%v mtime=%v, want %v", there, srvMtime, target)
			}
			if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(target) {
				t.Fatalf("post-settle GETATTR mtime = %v, want %v", got, target)
			}
		})
	})
}

// Verifies that after an explicit historical directory Chtimes (both while
// waiting and after settle), a subsequent child mutation inside the folder
// still advances the NFS GETATTR directory visibility mtime so macOS/Finder
// invalidates its directory cache.
func TestDirMtimeSubsequentChildMutationAdvancesVisibility(t *testing.T) {
	target := time.Unix(1600000000, 0)

	t.Run("while_waiting", func(t *testing.T) {
		prevFD := dirFDSetMtime
		releaseDrain := make(chan struct{})
		var releaseOnce atomic.Bool
		release := func() {
			if releaseOnce.CompareAndSwap(false, true) {
				close(releaseDrain)
			}
		}
		t.Cleanup(func() {
			release()
			dirFDSetMtime = prevFD
		})
		dirFDSetMtime = func(fd int, ns int64) error {
			<-releaseDrain
			return prevFD(fd, ns)
		}

		a := startOfflineApp(t)
		dir := filepath.Join(a.nas, "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		row := metadata.MakeEntry("d-dated", true, 0, fi.ModTime(), statInode(fi))
		row.Mode = fs.ModeDir | 0o755
		if err := a.store.Insert(row); err != nil {
			t.Fatal(err)
		}

		st, fh := a.c.lookup("/d-dated")
		if st != stOK {
			t.Fatalf("LOOKUP /d-dated: status %d", st)
		}
		if st, _ := a.c.setMtimeFHPostAttr(fh, "/d-dated", target); st != stOK {
			t.Fatalf("SETATTR: status %d", st)
		}
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(target) {
			t.Fatalf("GETATTR while waiting = %v, want %v", got, target)
		}

		// Subsequent child mutation immediately after Chtimes (no sleep) must
		// strictly advance visibility mtime even within the same wall-clock tick.
		a.store.NoteDirectoryChanged("d-dated")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(target) {
			t.Fatalf("GETATTR after child mutation while waiting = %v, want > %v", got, target)
		}
		release()
		a.arrives()
	})

	t.Run("while_waiting_backward_clock", func(t *testing.T) {
		prevFD := dirFDSetMtime
		releaseDrain := make(chan struct{})
		var releaseOnce atomic.Bool
		release := func() {
			if releaseOnce.CompareAndSwap(false, true) {
				close(releaseDrain)
			}
		}
		t.Cleanup(func() {
			release()
			dirFDSetMtime = prevFD
		})
		dirFDSetMtime = func(fd int, ns int64) error {
			<-releaseDrain
			return prevFD(fd, ns)
		}

		a := startOfflineApp(t)
		dir := filepath.Join(a.nas, "d-skew")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		ino := statInode(fi)
		row := metadata.MakeEntry("d-skew", true, 0, fi.ModTime(), ino)
		row.Mode = fs.ModeDir | 0o755
		if err := a.store.Insert(row); err != nil {
			t.Fatal(err)
		}

		st, fh := a.c.lookup("/d-skew")
		if st != stOK {
			t.Fatalf("LOOKUP /d-skew: status %d", st)
		}
		if st, _ := a.c.setMtimeFHPostAttr(fh, "/d-skew", target); st != stOK {
			t.Fatalf("SETATTR: status %d", st)
		}
		// Simulate a backward wall-clock step so time.Now() < w.DateAt.
		skewedDateAt := time.Now().Add(10 * time.Second)
		if err := a.store.ChangeWaitingAttrs(ino, func(w *metadata.WaitingAttrs) {
			w.DateAt = skewedDateAt.UnixNano()
		}); err != nil {
			t.Fatal(err)
		}
		a.store.ClearDirectoryVisibilityMtime("d-skew")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(target) {
			t.Fatalf("GETATTR before child mutation = %v, want %v", got, target)
		}

		a.store.NoteDirectoryChanged("d-skew")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(skewedDateAt) {
			t.Fatalf("GETATTR after child mutation under backward clock = %v, want > %v", got, skewedDateAt)
		}
		release()
		a.arrives()
	})

	t.Run("future_explicit_mtime_while_waiting_and_after_settle", func(t *testing.T) {
		future := time.Now().Add(time.Hour).Truncate(time.Second)
		prevFD := dirFDSetMtime
		releaseDrain := make(chan struct{})
		var releaseOnce atomic.Bool
		release := func() {
			if releaseOnce.CompareAndSwap(false, true) {
				close(releaseDrain)
			}
		}
		t.Cleanup(func() {
			release()
			dirFDSetMtime = prevFD
		})
		dirFDSetMtime = func(fd int, ns int64) error {
			<-releaseDrain
			return prevFD(fd, ns)
		}

		a := startOfflineApp(t)
		dir := filepath.Join(a.nas, "d-future")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		row := metadata.MakeEntry("d-future", true, 0, fi.ModTime(), statInode(fi))
		row.Mode = fs.ModeDir | 0o755
		if err := a.store.Insert(row); err != nil {
			t.Fatal(err)
		}

		st, fh := a.c.lookup("/d-future")
		if st != stOK {
			t.Fatalf("LOOKUP /d-future: status %d", st)
		}
		if st, post := a.c.setMtimeFHPostAttr(fh, "/d-future", future); st != stOK || !fattrMtime(post).Equal(future) {
			t.Fatalf("SETATTR future: status=%d post=%v want=%v", st, fattrMtime(post), future)
		}
		// Immediate first child mutation while future date is waiting must
		// strictly advance GETATTR past future (never stay equal or jump back).
		a.store.NoteDirectoryChanged("d-future")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(future) {
			t.Fatalf("GETATTR after first child mutation while future waiting = %v, want > %v", got, future)
		}

		// Settle the future mtime, verify GETATTR equals future, then verify
		// an immediate first child mutation strictly advances GETATTR past future.
		release()
		a.arrives()
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(future) {
			t.Fatalf("GETATTR after settle future = %v, want %v", got, future)
		}
		a.store.NoteDirectoryChanged("d-future")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(future) {
			t.Fatalf("GETATTR after first child mutation post-settle future = %v, want > %v", got, future)
		}
	})

	t.Run("after_settle", func(t *testing.T) {
		a := startOfflineApp(t)
		dir := filepath.Join(a.nas, "d-dated")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		row := metadata.MakeEntry("d-dated", true, 0, fi.ModTime(), statInode(fi))
		row.Mode = fs.ModeDir | 0o755
		if err := a.store.Insert(row); err != nil {
			t.Fatal(err)
		}

		st, fh := a.c.lookup("/d-dated")
		if st != stOK {
			t.Fatalf("LOOKUP /d-dated: status %d", st)
		}
		if st, _ := a.c.setMtimeFHPostAttr(fh, "/d-dated", target); st != stOK {
			t.Fatalf("SETATTR: status %d", st)
		}
		a.arrives()
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.Equal(target) {
			t.Fatalf("GETATTR after settle = %v, want %v", got, target)
		}

		// Subsequent child mutation advances visibility mtime past 1600000000.
		a.store.NoteDirectoryChanged("d-dated")
		if got := fattrMtime(a.c.getattrFattr(fh)); !got.After(target) {
			t.Fatalf("GETATTR after child mutation post-settle = %v, want > %v", got, target)
		}
	})
}

// Verifies that dateFolder still persists the settled mtime into the mirror
// row and clears stale dirVisibilityMtime when a concurrent peer rename moves
// the mirror entry from d-old to d-new before dateFolder completes (so
// LookupByPath("d-old") is nil).
func TestDateFolderPersistsMtimeAfterConcurrentPeerRename(t *testing.T) {
	jfs, _, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	jfs.handler.drainer.Store(d)

	oldDir := filepath.Join(root, "d-old")
	if err := os.Mkdir(oldDir, 0o755); err != nil {
		t.Fatal(err)
	}
	created := time.Unix(1700000000, 0)
	if err := os.Chtimes(oldDir, created, created); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(oldDir)
	if err != nil {
		t.Fatal(err)
	}
	ino := statInode(fi)
	row := metadata.MakeEntry("d-old", true, 0, created, ino)
	row.Mode = fs.ModeDir | 0o755
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	// Mirror already processed a peer rename d-old -> d-new (and bumped
	// visibility at d-new) while the backend still answered at d-old.
	src, dst, err := jfs.handler.store.CaptureRename("d-old", "d-new")
	if err != nil {
		t.Fatalf("CaptureRename: %v", err)
	}
	if _, err := jfs.handler.store.RenameExpected(src, dst); err != nil {
		t.Fatalf("RenameExpected: %v", err)
	}
	jfs.handler.store.NoteDirectoryChanged("d-new")
	if jfs.handler.store.LookupByPath("d-old") != nil {
		t.Fatal("d-old unexpectedly still present in mirror")
	}

	target := time.Unix(1600000000, 0)
	if err := jfs.handler.dateFolder("d-old", ino, target); err != nil {
		t.Fatalf("dateFolder after mirror rename: %v", err)
	}
	moved := jfs.handler.store.LookupByPath("d-new")
	if moved == nil || !moved.Mtime.Equal(target) {
		t.Fatalf("d-new mirror row = %+v, want mtime=%v", moved, target)
	}
	if vis := jfs.handler.store.DirectoryVisibilityMtime("d-new", moved.Mtime); !vis.Equal(target) {
		t.Fatalf("d-new DirectoryVisibilityMtime = %v, want %v", vis, target)
	}
}
