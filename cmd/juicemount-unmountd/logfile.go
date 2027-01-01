package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"

	"golang.org/x/sys/unix"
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

// boundedLog is an append-only file that rotates to leaf+".1" before it
// would grow past limit. Crash output follows the current file.
//
// /Library/Logs is group-writable by admin with no sticky bit, so the log
// folder can be swapped after any check by path. The folder is therefore
// pinned once by descriptor, and every later open and rename is relative to
// that descriptor: a swapped path is never followed.
type boundedLog struct {
	mu    sync.Mutex
	dir   int // pinned folder descriptor
	leaf  string
	uid   int
	limit int64
	f     *os.File // nil once detached after a failed rotation
	size  int64
}

// openBoundedLog opens path for appending only inside a folder the owner
// alone can write, and only as a plain single-link file the owner owns.
func openBoundedLog(path string, uid int, limit int64) (*boundedLog, error) {
	// No trailing slash on dir: "dir/" would make O_NOFOLLOW follow a link.
	dir, leaf := filepath.Dir(path), filepath.Base(path)
	if !filepath.IsAbs(path) || leaf == "." || leaf == ".." || leaf == "/" {
		return nil, fmt.Errorf("log path %q names no file", path)
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("log folder %s: %w", dir, err)
	}
	if err := ownedPrivate(fd, uid, unix.S_IFDIR); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("log folder %s: %w", dir, err)
	}
	l := &boundedLog{dir: fd, leaf: leaf, uid: uid, limit: limit}
	if err := l.open(); err != nil {
		unix.Close(fd)
		return nil, err
	}
	if l.size >= limit {
		if l.rotate(); l.f == nil {
			l.Close()
			return nil, errors.New("log rotation at launch failed")
		}
	}
	return l, nil
}

// ownedPrivate checks an open descriptor, never a path.
func ownedPrivate(fd, uid int, kind uint32) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	switch {
	case uint32(st.Mode)&unix.S_IFMT != kind:
		return fmt.Errorf("unexpected file type %#o", st.Mode&unix.S_IFMT)
	case int(st.Uid) != uid:
		return fmt.Errorf("owned by uid %d, not %d", st.Uid, uid)
	case st.Mode&0o022 != 0:
		return fmt.Errorf("writable by others (%#o)", st.Mode&0o777)
	case kind == unix.S_IFREG && st.Nlink != 1:
		return fmt.Errorf("%d hard links", st.Nlink)
	}
	return nil
}

func (l *boundedLog) open() error {
	fd, err := unix.Openat(l.dir, l.leaf, unix.O_WRONLY|unix.O_APPEND|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o644)
	if err != nil {
		return fmt.Errorf("log file %s: %w", l.leaf, err)
	}
	if err := ownedPrivate(fd, l.uid, unix.S_IFREG); err != nil {
		unix.Close(fd)
		return fmt.Errorf("log file %s: %w", l.leaf, err)
	}
	f := os.NewFile(uintptr(fd), l.leaf)
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	l.f, l.size = f, fi.Size()
	_ = debug.SetCrashOutput(f, debug.CrashOptions{})
	return nil
}

// rotate moves the current file to ".1" and opens a new one. If either step
// fails (for example ".1" is a folder), the file is detached: the helper
// keeps logging to stderr and the file never grows past its bound.
func (l *boundedLog) rotate() {
	err := unix.Renameat(l.dir, l.leaf, l.dir, l.leaf+".1")
	_ = debug.SetCrashOutput(nil, debug.CrashOptions{})
	l.f.Close()
	l.f = nil
	if err == nil || errors.Is(err, unix.ENOENT) {
		_ = l.open()
	}
}

func (l *boundedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f != nil && l.size > 0 && l.size+int64(len(p)) > l.limit {
		l.rotate()
	}
	if l.f == nil {
		return 0, errors.New("log file detached")
	}
	n, err := l.f.Write(p)
	l.size += int64(n)
	return n, err
}

func (l *boundedLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f != nil {
		_ = debug.SetCrashOutput(nil, debug.CrashOptions{})
		l.f.Close()
		l.f = nil
	}
	return unix.Close(l.dir)
}

// teeWriter writes every line to each writer on its own: a closed stderr
// (EPIPE, EBADF) never stops the file, and a detached file never stops stderr.
type teeWriter []io.Writer

func (t teeWriter) Write(p []byte) (int, error) {
	for _, w := range t {
		_, _ = w.Write(p)
	}
	return len(p), nil
}
