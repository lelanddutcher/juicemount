package nfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// A mirror miss falls back to a FUSE stat. Only ENOENT/ENOTDIR mean the file is
// absent; any other backend error must answer JUKEBOX (retry), not NOENT, or
// Finder drops a live file from the window.
func TestFallbackStatErrorMapping(t *testing.T) {
	pathErr := func(e syscall.Errno) error { return &fs.PathError{Op: "stat", Path: "/m/x", Err: e} }
	cases := []struct {
		name     string
		err      error
		ok       bool
		notExist bool
		jukebox  bool
		passErr  syscall.Errno // permanent: returned as is
	}{
		{"ENOENT", pathErr(syscall.ENOENT), true, true, false, 0},
		{"ENOTDIR", pathErr(syscall.ENOTDIR), true, true, false, 0},
		{"EIO", pathErr(syscall.EIO), true, false, true, 0},
		{"EACCES", pathErr(syscall.EACCES), true, false, true, 0},
		{"backend", errors.New("redis: connection refused"), true, false, true, 0},
		{"timeout", nil, false, false, true, 0},
		{"ELOOP", pathErr(syscall.ELOOP), true, false, false, syscall.ELOOP},
		{"ENAMETOOLONG", pathErr(syscall.ENAMETOOLONG), true, false, false, syscall.ENAMETOOLONG},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fallbackStatError("d/x.mov", tc.err, tc.ok)
			if got == nil {
				t.Fatal("got nil error")
			}
			if os.IsNotExist(got) != tc.notExist || errors.Is(got, fs.ErrNotExist) != tc.notExist {
				t.Errorf("not-exist = %v/%v, want %v (err %v)", os.IsNotExist(got), errors.Is(got, fs.ErrNotExist), tc.notExist, got)
			}
			if tc.passErr != 0 && !errors.Is(got, tc.passErr) {
				t.Errorf("permanent error = %v, want %v passed through", got, tc.passErr)
			}
			jukebox := errors.Is(got, nfslib.ErrFUSETimeout) || errors.Is(got, nfslib.ErrBackendBlip)
			if jukebox != tc.jukebox {
				t.Errorf("JUKEBOX-class = %v, want %v (err %v)", jukebox, tc.jukebox, got)
			}
			// What conn.handle sees after onGetAttr wraps it as NFS3ERR_IO.
			wrapped := &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusIO, WrappedErr: got}
			if errors.Is(wrapped, nfslib.ErrBackendBlip) || errors.Is(wrapped, nfslib.ErrFUSETimeout) {
				if !tc.jukebox {
					t.Errorf("not-found error would be answered JUKEBOX")
				}
			} else if tc.jukebox {
				t.Errorf("backend error would not be answered JUKEBOX")
			}
		})
	}
	if err := fallbackStatError("x", nil, true); err != nil {
		t.Fatalf("success mapped to %v", err)
	}
}

// End to end through juiceFS.Stat on a real directory standing in for the
// hidden mount: a missing path and a path through a file are NOENT; a path the
// mount refuses (EACCES) is retryable, not NOENT.
func TestFallbackStatThroughJuiceFS(t *testing.T) {
	jfs, _, fuseRoot := newDirRefreshHarness(t)
	if err := os.WriteFile(filepath.Join(fuseRoot, "file"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := jfs.Stat("file"); err != nil {
		t.Fatalf("existing file: %v", err)
	}
	for _, name := range []string{"missing.mov", "file/child"} {
		if _, err := jfs.Stat(name); !os.IsNotExist(err) {
			t.Errorf("Stat(%q) = %v, want not-exist", name, err)
		}
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions; EACCES case needs a normal user")
	}
	locked := filepath.Join(fuseRoot, "locked")
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locked, "clip.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	_, err := jfs.Stat("locked/clip.mov")
	if err == nil || os.IsNotExist(err) || errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("EACCES stat = %v, want a retryable error, not NOENT", err)
	}
	if !errors.Is(err, nfslib.ErrBackendBlip) {
		t.Fatalf("EACCES stat = %v, want ErrBackendBlip (JUKEBOX)", err)
	}
}
