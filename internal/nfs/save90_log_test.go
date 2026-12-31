package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

type busyTestErr struct{ msg string }

func (e busyTestErr) Error() string { return e.msg }
func (e busyTestErr) Is(target error) bool {
	return target == ErrFUSETimeout || target == ErrNameBusy
}

type failingCreateRemoveFS struct {
	*mockFS
	createErr error
	removeErr error
}

func (f *failingCreateRemoveFS) StatCacheOnly(string) (os.FileInfo, bool) { return nil, false }
func (f *failingCreateRemoveFS) CreateMode(path string, how CreateHow) (billy.File, error) {
	return nil, f.createErr
}
func (f *failingCreateRemoveFS) Remove(path string) error {
	return f.removeErr
}

type captureLogger struct {
	DefaultLogger
	mu     sync.Mutex
	errors []string
	infos  []string
}

func (c *captureLogger) Error(args ...interface{}) {
	c.mu.Lock()
	c.errors = append(c.errors, fmt.Sprint(args...))
	c.mu.Unlock()
}

func (c *captureLogger) Errorf(format string, args ...interface{}) {
	c.mu.Lock()
	c.errors = append(c.errors, fmt.Sprintf(format, args...))
	c.mu.Unlock()
}

func (c *captureLogger) Info(args ...interface{}) {
	c.mu.Lock()
	c.infos = append(c.infos, fmt.Sprint(args...))
	c.mu.Unlock()
}

func (c *captureLogger) Infof(format string, args ...interface{}) {
	c.mu.Lock()
	c.infos = append(c.infos, fmt.Sprintf(format, args...))
	c.mu.Unlock()
}

// SAVE-90: onCreate/onRemove must log ErrNameBusy at INFO ("deferred (busy)")
// without "mount wedged" while still logging genuine ErrFUSETimeout at ERROR,
// and both must map to NFSStatusJukebox.
func TestOnCreateAndOnRemoveDistinguishBusyNameFromMountWedged(t *testing.T) {
	t.Run("create_busy_vs_wedged", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			err       error
			wantError bool
			wantInfo  bool
		}{
			{"busy_name", busyTestErr{msg: "nfs: another request changes foo.txt"}, false, true},
			{"wedged_mount", ErrFUSETimeout, true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cap := &captureLogger{}
				cap.SetLevel(InfoLevel)
				prev := globalLog.current()
				SetLogger(cap)
				t.Cleanup(func() { SetLogger(prev) })

				fs := &failingCreateRemoveFS{
					mockFS:    &mockFS{lstatInfo: &mockFileInfo{name: "dir", mode: os.ModeDir | 0o755, dir: true}},
					createErr: tc.err,
				}
				h := &mockHandler{fs: fs}

				body := bytes.NewBuffer(nil)
				_ = xdr.Write(body, &DirOpArg{Handle: []byte{1}, Filename: []byte("foo.txt")})
				_ = xdr.Write(body, uint32(CreateGuarded))
				_ = xdr.Write(body, make([]byte, 24)) // empty sattr3
				w := newTestResponse(body.Bytes())

				err := onCreate(context.Background(), w, h)
				var st *NFSStatusError
				if !errors.As(err, &st) || st.NFSStatus != NFSStatusJukebox {
					t.Fatalf("onCreate err = %v, want NFSStatusJukebox", err)
				}
				if gotErr := len(cap.errors) > 0; gotErr != tc.wantError {
					t.Errorf("logged ERROR = %v (%q), want %v", gotErr, cap.errors, tc.wantError)
				}
				if gotInfo := len(cap.infos) > 0; gotInfo != tc.wantInfo {
					t.Errorf("logged INFO = %v (%q), want %v", gotInfo, cap.infos, tc.wantInfo)
				}
				for _, line := range cap.infos {
					if strings.Contains(strings.ToLower(line), "mount wedged") {
						t.Errorf("INFO log mentions mount wedged: %q", line)
					}
				}
			})
		}
	})

	t.Run("remove_busy_and_wedged_status", func(t *testing.T) {
		cap := &captureLogger{}
		cap.SetLevel(InfoLevel)
		prev := globalLog.current()
		SetLogger(cap)
		t.Cleanup(func() { SetLogger(prev) })

		fs := &failingCreateRemoveFS{
			mockFS:    &mockFS{lstatInfo: &mockFileInfo{name: "dir", mode: os.ModeDir | 0o755, dir: true}},
			removeErr: busyTestErr{msg: "nfs: another request changes victim.txt"},
		}
		h := &mockHandler{fs: fs}

		body := bytes.NewBuffer(nil)
		_ = xdr.Write(body, &DirOpArg{Handle: []byte{1}, Filename: []byte("victim.txt")})
		w := newTestResponse(body.Bytes())

		rerr := onRemove(context.Background(), w, h)
		var st *NFSStatusError
		if !errors.As(rerr, &st) || st.NFSStatus != NFSStatusJukebox {
			t.Fatalf("onRemove err = %v, want NFSStatusJukebox", rerr)
		}
		if len(cap.errors) != 0 {
			t.Errorf("unexpected ERROR logs on busy REMOVE: %q", cap.errors)
		}
		if len(cap.infos) != 1 || !strings.Contains(cap.infos[0], "deferred (busy)") || strings.Contains(strings.ToLower(cap.infos[0]), "mount wedged") {
			t.Errorf("unexpected INFO logs on busy REMOVE: %q", cap.infos)
		}

		// Also verify removeErrStatus maps raw ErrFUSETimeout to NFSStatusJukebox.
		got, ok := removeErrStatus(ErrFUSETimeout)
		if !ok || got.NFSStatus != NFSStatusJukebox {
			t.Errorf("removeErrStatus(ErrFUSETimeout) = (%v, %v), want (NFSStatusJukebox, true)", got, ok)
		}
		if got, ok := removeErrStatus(os.ErrNotExist); !ok || got.NFSStatus != NFSStatusNoEnt {
			t.Errorf("removeErrStatus(os.ErrNotExist) = (%v, %v), want (NFSStatusNoEnt, true)", got, ok)
		}
	})
}
