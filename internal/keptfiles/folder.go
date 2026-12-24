// Package keptfiles puts files that are only on this Mac into a folder where a
// person finds them: "JuiceMount files kept from <volume>/<date time>" in the
// home folder. It never replaces a file, and it deletes nothing but the source
// of a finished copy and its own unfinished copies.
package keptfiles

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// FolderPrefix starts the name of the folder in the user's home.
const FolderPrefix = "JuiceMount files kept from "

const (
	maxTries = 1000 // names tried for one file or folder
	maxName  = 255  // bytes in one name
)

// Folder is one dated folder. Use it from one goroutine.
type Folder struct {
	Path            string // absolute
	home, base, fd  int
	baseName, dated string
	made            []string // subfolders this Folder made, parents first
}

// Open makes a new dated folder for volume in home.
func Open(home, volume string, now time.Time) (*Folder, error) {
	if !filepath.IsAbs(home) {
		return nil, errors.New("the home folder is not known")
	}
	volume = strings.Map(func(r rune) rune {
		if r == '/' || r == 0 {
			return '-'
		}
		return r
	}, volume)
	if volume == "" || volume == "." {
		volume = "JuiceMount"
	}
	homeFD, err := unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open the home folder: %w", err)
	}
	f := &Folder{home: homeFD, base: -1, fd: -1, baseName: FolderPrefix + volume}
	fail := func(err error) (*Folder, error) {
		f.Close()
		return nil, err
	}
	if err := unix.Mkdirat(homeFD, f.baseName, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return fail(fmt.Errorf("make %q in the home folder: %w", f.baseName, err))
	}
	if f.base, err = openOwn(homeFD, f.baseName); err != nil {
		return fail(err)
	}
	stamp := now.Format("2006-01-02 15.04.05") // Finder shows ":" as "/"
	for n := 1; ; n++ {
		f.dated = numbered(stamp, "", n)
		if err = unix.Mkdirat(f.base, f.dated, 0o700); err == nil {
			break
		}
		if !errors.Is(err, unix.EEXIST) || n == maxTries {
			f.dated = ""
			return fail(fmt.Errorf("make a folder in %q: %w", f.baseName, err))
		}
	}
	if f.fd, err = openOwn(f.base, f.dated); err != nil {
		return fail(err)
	}
	// The way to the files must be there after a power cut.
	if err := errors.Join(syncFD(f.base), syncFD(f.home)); err != nil {
		return fail(err)
	}
	f.Path = filepath.Join(home, f.baseName, f.dated)
	return f, nil
}

// Close ends the use of the folder. Folders that stayed empty are removed.
func (f *Folder) Close() {
	for i := len(f.made) - 1; i >= 0; i-- {
		_ = unix.Unlinkat(f.fd, f.made[i], unix.AT_REMOVEDIR)
	}
	if f.fd >= 0 {
		_ = unix.Close(f.fd)
	}
	if f.base >= 0 {
		if f.dated != "" {
			_ = unix.Unlinkat(f.base, f.dated, unix.AT_REMOVEDIR)
		}
		_ = unix.Close(f.base)
	}
	_ = unix.Unlinkat(f.home, f.baseName, unix.AT_REMOVEDIR)
	_ = unix.Close(f.home)
	f.home, f.base, f.fd = -1, -1, -1
}

// Place is a free name in the folder.
type Place struct {
	Path   string // absolute
	folder *Folder
	dir    int
	name   string
	temp   string // a flushed copy of the source, when a rename cannot reach it
}

// Place returns a free name for the volume path name, in the same subfolders.
// A name that is taken gets a number: "clip (2).mov".
func (f *Folder) Place(name string) (*Place, error) {
	var parts []string
	for _, part := range strings.Split(name, "/") {
		switch part {
		case "", ".":
		case "..":
			return nil, fmt.Errorf("%q is not a name in the volume", name)
		default:
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("%q is not a name in the volume", name)
	}
	dir, at := f.fd, ""
	closeDir := func() {
		if dir != f.fd {
			_ = unix.Close(dir)
		}
	}
	for _, part := range parts[:len(parts)-1] {
		sub, got, err := f.enter(dir, at, part)
		if err != nil {
			closeDir()
			return nil, err
		}
		closeDir()
		dir, at = sub, path.Join(at, got)
	}
	leaf := parts[len(parts)-1]
	for n := 1; n <= maxTries; n++ {
		try := numbered(leaf, extension(leaf), n)
		var st unix.Stat_t
		err := unix.Fstatat(dir, try, &st, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			return &Place{Path: filepath.Join(f.Path, at, try), folder: f, dir: dir, name: try}, nil
		}
		if err != nil {
			closeDir()
			return nil, fmt.Errorf("look for %q: %w", try, err)
		}
	}
	closeDir()
	return nil, fmt.Errorf("%q: too many files with this name", name)
}

// enter opens the subfolder part of dir, and makes it when it is not there. When
// a file has that name, the folder gets a number.
func (f *Folder) enter(dir int, at, part string) (fd int, got string, err error) {
	for n := 1; n <= maxTries; n++ {
		got = numbered(part, "", n)
		mkErr := unix.Mkdirat(dir, got, 0o700)
		if mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
			return -1, "", fmt.Errorf("make the folder %q: %w", got, mkErr)
		}
		if mkErr == nil {
			f.made = append(f.made, path.Join(at, got))
		}
		fd, err = openOwn(dir, got)
		if errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
			continue // a file has this name
		}
		if err == nil && mkErr == nil {
			if err = syncFD(dir); err != nil {
				_ = unix.Close(fd)
				return -1, "", err
			}
		}
		return fd, got, err
	}
	return -1, "", fmt.Errorf("%q: too many files with this name", part)
}

// Close gives the place back. A copy that did not get its name is removed.
func (p *Place) Close() {
	if p.temp != "" {
		_ = unix.Unlinkat(p.dir, p.temp, 0)
	}
	if p.dir != p.folder.fd {
		_ = unix.Close(p.dir)
	}
}

// Prepare makes the bytes of source safe to move. On another disk that means a
// complete, flushed copy, which can take long; Move is quick in both cases.
func (p *Place) Prepare(source string) error {
	in, err := os.OpenFile(source, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a file", source)
	}
	if err := in.Sync(); err != nil {
		return fmt.Errorf("flush %s: %w", source, err)
	}
	var from, to unix.Stat_t
	if err := unix.Fstat(int(in.Fd()), &from); err != nil {
		return err
	}
	if err := unix.Fstat(p.dir, &to); err != nil {
		return err
	}
	if from.Dev == to.Dev && !alwaysCopy {
		return nil
	}
	temp := fmt.Sprintf(".juicemount-copy-%d-%d", os.Getpid(), time.Now().UnixNano())
	fd, err := unix.Openat(p.dir, temp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	p.temp = temp
	out := os.NewFile(uintptr(fd), temp)
	defer out.Close()
	n, err := io.Copy(out, in)
	if err != nil {
		return err
	}
	if n != fi.Size() {
		return fmt.Errorf("%s changed while it was copied", source)
	}
	date := unix.NsecToTimespec(fi.ModTime().UnixNano())
	if err := unix.UtimesNanoAt(p.dir, temp, []unix.Timespec{date, date}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	return out.Sync()
}

// alwaysCopy makes a test take the way for another disk.
var alwaysCopy bool

// Move gives the file its place, after Prepare. moved says that it is there,
// also when a later step failed; without it source is untouched.
func (p *Place) Move(source string) (moved bool, err error) {
	if p.temp == "" {
		err = renameNoReplace(unix.AT_FDCWD, source, p.dir, p.name)
	} else {
		err = renameNoReplace(p.dir, p.temp, p.dir, p.name)
	}
	if err != nil {
		return false, err
	}
	copied := p.temp != ""
	p.temp = ""
	if err := syncFD(p.dir); err != nil {
		return true, fmt.Errorf("flush %s: %w", filepath.Dir(p.Path), err)
	}
	if copied { // only now is there a second complete copy on a disk
		if err := os.Remove(source); err != nil {
			return true, err
		}
	}
	return true, syncDir(filepath.Dir(source))
}

func syncFD(fd int) error {
	// A second descriptor: closing the os.File must not close fd.
	dup, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(dup), "folder")
	defer f.Close()
	return f.Sync()
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

var errOtherUser = errors.New("this folder belongs to another user")

func openOwn(dir int, name string) (int, error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open the folder %q: %w", name, err)
	}
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err == nil && st.Uid != uint32(os.Getuid()) {
		err = fmt.Errorf("%q: %w", name, errOtherUser)
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// extension is what Finder shows as the kind of a file, with its dot.
func extension(name string) string {
	ext := path.Ext(name)
	if ext == name || len(ext) > 32 {
		return "" // ".profile" has none
	}
	return ext
}

// numbered is name for n=1, and "stem (n).ext" for the next ones, never longer
// than a name may be.
func numbered(name, ext string, n int) string {
	if n <= 1 {
		return name
	}
	stem := strings.TrimSuffix(name, ext)
	tail := fmt.Sprintf(" (%d)%s", n, ext)
	for len(stem)+len(tail) > maxName && stem != "" {
		_, size := utf8.DecodeLastRuneInString(stem)
		stem = stem[:len(stem)-size]
	}
	return stem + tail
}
