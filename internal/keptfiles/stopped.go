package keptfiles

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"
)

// copyName is the name of an unfinished copy (Place.Prepare).
var copyName = regexp.MustCompile(`^\.juicemount-copy-[0-9]+-[0-9]+$`)

// RemoveStopped cleans up dated, a Folder.Path whose app stopped before Close:
// the copies that did not get their name, and the folders that stayed empty.
// Open made that folder for one run only, so when the run is over nobody copies
// into it. Every other file stays. An error means: try again later.
func RemoveStopped(dated string) error {
	base := filepath.Dir(dated)
	if !filepath.IsAbs(dated) || !strings.HasPrefix(filepath.Base(base), FolderPrefix) {
		return nil // not a folder of this package
	}
	home, err := unix.Open(filepath.Dir(base), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the home folder: %w", err) // its disk can come back
	}
	defer unix.Close(home)
	baseFD, err := openOwn(home, filepath.Base(base))
	if err != nil {
		return unlessGone(err)
	}
	defer unix.Close(baseFD)
	if err := removeCopies(baseFD, filepath.Base(dated)); err != nil {
		return err
	}
	_ = unix.Unlinkat(home, filepath.Base(base), unix.AT_REMOVEDIR)
	return nil
}

// removeCopies cleans the folder name in dir, and removes it when it is empty.
func removeCopies(dir int, name string) error {
	fd, err := openOwn(dir, name)
	if err != nil {
		return unlessGone(err)
	}
	defer unix.Close(fd)
	list, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(list), name)
	names, err := f.Readdirnames(-1)
	_ = f.Close()
	for _, n := range names {
		var st unix.Stat_t
		if statErr := unix.Fstatat(fd, n, &st, unix.AT_SYMLINK_NOFOLLOW); statErr != nil {
			err = errors.Join(err, unlessGone(statErr))
			continue
		}
		switch {
		case st.Mode&unix.S_IFMT == unix.S_IFDIR:
			err = errors.Join(err, removeCopies(fd, n))
		case st.Mode&unix.S_IFMT == unix.S_IFREG && copyName.MatchString(n) && st.Uid == uint32(os.Getuid()):
			err = errors.Join(err, unlessGone(unix.Unlinkat(fd, n, 0)))
		}
	}
	if err != nil {
		return fmt.Errorf("clean %q: %w", name, err)
	}
	_ = unix.Unlinkat(dir, name, unix.AT_REMOVEDIR) // refused while a file is in it
	return nil
}

// unlessGone: something that is not there, or is not our folder any more, needs
// no cleaning.
func unlessGone(err error) error {
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) || errors.Is(err, errOtherUser) {
		return nil
	}
	return err
}
