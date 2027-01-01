package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"syscall"
)

// defaultLogPath is where the root helper keeps its own log, so a problem
// report can say who asked for an unmount and why. launchd gives a
// LaunchDaemon no stderr file, and the plist deliberately names none: a
// StandardErrorPath in a folder that does not exist yet would be a launch
// dependency, and it would grow without bound.
const defaultLogPath = "/Library/Logs/JuiceMount/unmountd.log"

// defaultLogLimit bounds the log: at most one current file and one ".1"
// predecessor, each under this size.
const defaultLogLimit = 1 << 20

// boundedLog is an append-only file that rotates to path+".1" before it
// would grow past limit. Crash output follows the current file.
type boundedLog struct {
	mu    sync.Mutex
	path  string
	uid   int
	limit int64
	f     *os.File
	size  int64
}

// openBoundedLog opens path for appending, as root, only inside a folder the
// owner alone can write and only as a plain single-link file the owner owns:
// never through a symlink or a planted hard link.
func openBoundedLog(path string, uid int, limit int64) (*boundedLog, error) {
	dir := filepath.Dir(path)
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if err := ownedPrivate(dir, uid, true); err != nil {
		return nil, err
	}
	l := &boundedLog{path: path, uid: uid, limit: limit}
	if err := l.open(); err != nil {
		return nil, err
	}
	if l.size >= limit {
		if err := l.rotate(); err != nil {
			l.f.Close()
			return nil, err
		}
	}
	return l, nil
}

func ownedPrivate(path string, uid int, wantDir bool) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !ok:
		return fmt.Errorf("%s: no owner information", path)
	case wantDir && !fi.IsDir(), !wantDir && !fi.Mode().IsRegular():
		return fmt.Errorf("%s: unexpected file type %v", path, fi.Mode().Type())
	case int(st.Uid) != uid:
		return fmt.Errorf("%s: owned by uid %d, not %d", path, st.Uid, uid)
	case fi.Mode().Perm()&0o022 != 0:
		return fmt.Errorf("%s: writable by others (%v)", path, fi.Mode().Perm())
	case !wantDir && st.Nlink != 1:
		return fmt.Errorf("%s: %d hard links", path, st.Nlink)
	}
	return nil
}

func (l *boundedLog) open() error {
	f, err := os.OpenFile(l.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|syscall.O_NOFOLLOW, 0o644)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err == nil {
		err = ownedPrivate(l.path, l.uid, false)
	}
	if err != nil {
		f.Close()
		return err
	}
	old := l.f
	l.f, l.size = f, fi.Size()
	_ = debug.SetCrashOutput(f, debug.CrashOptions{})
	if old != nil {
		old.Close()
	}
	return nil
}

// rotate keeps writing to the old file when a new one cannot be made, so a
// full disk or a planted file never silences the helper.
func (l *boundedLog) rotate() error {
	if err := os.Rename(l.path, l.path+".1"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return l.open()
}

func (l *boundedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.size > 0 && l.size+int64(len(p)) > l.limit {
		_ = l.rotate()
	}
	n, err := l.f.Write(p)
	l.size += int64(n)
	return n, err
}

func (l *boundedLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Close()
}
