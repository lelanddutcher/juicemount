package nfscustody

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// The mount folder in /Volumes can only be made by an administrator, and macOS
// removes it at every unmount when it is empty. So JuiceMount, as the user,
// keeps one empty file in it. While the volume is away the folder is also
// closed to writing: a program that goes on writing gets an error and does not
// fill the Mac's own disk unnoticed.
//
// Every step below leaves something that the next start accepts: an open or a
// closed folder, with or without the marker, with or without other files.
const (
	MountMarker      = ".juicemount-mount-point"
	closedFolder     = 0o500
	openFolder       = 0o700
	maxNamesInError  = 10
	maxKeptFolderTry = 100
)

// OccupiedError: the mount folder holds files that are only on this Mac and
// could not be moved to a safe place. JuiceMount does not mount over them.
type OccupiedError struct {
	Path  string
	Names []string
	Cause error
}

func (e *OccupiedError) Unwrap() error { return e.Cause }
func (e *OccupiedError) Error() string {
	names := e.Names
	more := ""
	if len(names) > maxNamesInError {
		names, more = names[:maxNamesInError], fmt.Sprintf(" and %d more", len(names)-maxNamesInError)
	}
	return fmt.Sprintf("The folder %s holds files that are only on this Mac: %s%s. JuiceMount could not move them (%v), so it did not mount over them. Move them to another folder in Finder, then choose Mount Now.",
		e.Path, strings.Join(names, ", "), more, e.Cause)
}

// SystemLitter: files that macOS writes into any folder by itself.
func SystemLitter(name string) bool {
	return name == ".DS_Store" || strings.HasPrefix(name, "._")
}

// keptPlace is where files from the mount folder go: a dated folder in the
// user's home. announce hears of it before the first file moves, so that a
// crash cannot leave moved files without a word.
type keptPlace struct {
	home     string
	now      time.Time
	announce func(folder string)
}

// identity checks the folder itself, not what is in it.
func (g *targetGuard) identity() error {
	var leaf, parent unix.Stat_t
	var namedParent unix.Stat_t
	if err := unix.Lstat(g.parentPath, &namedParent); err != nil {
		return err
	}
	if namedParent.Dev != g.parentStat.Dev || namedParent.Ino != g.parentStat.Ino {
		return errors.New("NFS target parent replaced before mount birth")
	}
	if err := unix.Fstatat(g.parent, g.name, &leaf, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if err := unix.Fstat(g.leaf, &parent); err != nil {
		return err
	}
	if leaf.Dev != g.stat.Dev || leaf.Ino != g.stat.Ino || parent.Dev != g.stat.Dev || parent.Ino != g.stat.Ino {
		return errors.New("NFS target directory replaced before mount birth")
	}
	if parent.Uid != uint32(os.Getuid()) || parent.Mode&unix.S_IFMT != unix.S_IFDIR || !usableFolderMode(uint32(parent.Mode)) {
		return errors.New("NFS target ownership or permissions changed before mount birth")
	}
	var currentParent unix.Stat_t
	if err := unix.Fstat(g.parent, &currentParent); err != nil {
		return err
	}
	if currentParent.Dev != g.parentStat.Dev || currentParent.Ino != g.parentStat.Ino || (currentParent.Uid != 0 && currentParent.Uid != uint32(os.Getuid())) || currentParent.Mode&0022 != 0 {
		return errors.New("NFS target parent permissions changed before mount birth")
	}
	if err := targetACL(g.parent, false); err != nil {
		return err
	}
	return targetACL(g.leaf, true)
}

// targetACL is provisionACL; tests of the folder rules replace it where the
// platform has no such lists.
var targetACL = provisionACL

// usableFolderMode: open or closed for its owner, and never writable by others.
func usableFolderMode(mode uint32) bool {
	return mode&0022 == 0 && (mode&0700 == openFolder || mode&0700 == closedFolder)
}

// Revalidate also refuses anything beside the marker.
func (g *targetGuard) Revalidate() error {
	if err := g.identity(); err != nil {
		return err
	}
	found, _, err := g.contents()
	if err != nil {
		return err
	}
	if len(found) != 0 {
		return errors.New("NFS target became nonempty before mount birth")
	}
	return nil
}

// contents lists the folder through its descriptor. Only an empty, ordinary
// file of this user is the marker; anything else of that name is a found file.
func (g *targetGuard) contents() (found []string, marked bool, err error) {
	names, err := folderNames(g.leaf)
	if err != nil {
		return nil, false, err
	}
	for _, name := range names {
		if name == MountMarker {
			var st unix.Stat_t
			if err := unix.Fstatat(g.leaf, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return nil, false, err
			}
			if st.Mode&unix.S_IFMT == unix.S_IFREG && st.Size == 0 && st.Nlink == 1 && st.Uid == uint32(os.Getuid()) {
				marked = true
				continue
			}
		}
		found = append(found, name)
	}
	slices.Sort(found)
	return found, marked, nil
}

func folderNames(fd int) ([]string, error) {
	dup, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(dup), "NFS target listing")
	names, readErr := f.Readdirnames(-1)
	closeErr := f.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, readErr
	}
	return names, closeErr
}

// prepare makes the folder ready for a mount: other files moved to a safe
// place, the marker in it, closed to writing. The folder is open only while
// something in it changes, and is closed again also after an error.
func (g *targetGuard) prepare(keep keptPlace) error {
	var st unix.Stat_t
	if err := unix.Fstat(g.leaf, &st); err != nil {
		return err
	}
	found, marked, err := g.contents()
	if err != nil {
		return err
	}
	if len(found) == 0 && marked && st.Mode&0777 == closedFolder {
		return g.Revalidate()
	}
	err = g.change(found, marked, keep)
	if closeErr := unix.Fchmod(g.leaf, closedFolder); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// A file that arrived while the folder was open stops this mount; the next
	// try moves it.
	return g.Revalidate()
}

func (g *targetGuard) change(found []string, marked bool, keep keptPlace) error {
	if err := unix.Fchmod(g.leaf, openFolder); err != nil {
		return err
	}
	if len(found) > 0 {
		if err := g.moveAway(found, keep); err != nil {
			return err
		}
	}
	if marked {
		return nil
	}
	fd, err := unix.Openat(g.leaf, MountMarker, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0400)
	if err != nil {
		return err
	}
	if err := unix.Close(fd); err != nil {
		return err
	}
	return unix.Fsync(g.leaf) // the marker must be there after a power loss
}

// moveAway renames each found file through the two folders' descriptors, never
// over an existing name. It deletes nothing. A rename is one step, so a file is
// always in exactly one of the two places.
func (g *targetGuard) moveAway(found []string, keep keptPlace) error {
	occupied := func(names []string, cause error) error {
		return &OccupiedError{Path: filepath.Join(g.parentPath, g.name), Names: names, Cause: cause}
	}
	place, err := openKeptFolder(keep.home, g.name, keep.now)
	if err != nil {
		return occupied(found, err)
	}
	defer place.close()
	if keep.announce != nil && slices.ContainsFunc(found, func(n string) bool { return !SystemLitter(n) }) {
		keep.announce(place.path)
	}
	var left []string
	var cause error
	for _, name := range found {
		if err := renameNoReplace(g.leaf, name, place.fd, name); err != nil {
			left, cause = append(left, name), err
		}
	}
	if len(left) != 0 {
		return occupied(left, cause)
	}
	return nil
}

// KeptFolderPrefix starts the name of the folder in the user's home.
const KeptFolderPrefix = "JuiceMount files kept from "

type keptFolder struct {
	home, base, fd  int
	baseName, dated string
	path            string
}

// close removes the folders again when nothing was moved into them.
func (k *keptFolder) close() {
	_ = unix.Close(k.fd)
	_ = unix.Unlinkat(k.base, k.dated, unix.AT_REMOVEDIR)
	_ = unix.Close(k.base)
	_ = unix.Unlinkat(k.home, k.baseName, unix.AT_REMOVEDIR)
	_ = unix.Close(k.home)
}

func openKeptFolder(home, volume string, now time.Time) (*keptFolder, error) {
	if !filepath.IsAbs(home) {
		return nil, errors.New("the home folder is not known")
	}
	homeFD, err := unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	k := &keptFolder{home: homeFD, baseName: KeptFolderPrefix + volume}
	if err := unix.Mkdirat(homeFD, k.baseName, 0700); err != nil && !errors.Is(err, unix.EEXIST) {
		_ = unix.Close(homeFD)
		return nil, err
	}
	if k.base, err = openOwnFolderAt(homeFD, k.baseName); err != nil {
		_ = unix.Close(homeFD)
		return nil, err
	}
	stamp := now.Format("2006-01-02 15.04.05") // Finder shows ":" as "/"
	for i := 1; ; i++ {
		k.dated = stamp
		if i > 1 {
			k.dated = fmt.Sprintf("%s (%d)", stamp, i)
		}
		err = unix.Mkdirat(k.base, k.dated, 0700)
		if err == nil || !errors.Is(err, unix.EEXIST) || i == maxKeptFolderTry {
			break
		}
	}
	if err == nil {
		k.fd, err = openOwnFolderAt(k.base, k.dated)
	}
	if err != nil {
		_ = unix.Close(k.base)
		_ = unix.Close(homeFD)
		return nil, err
	}
	k.path = filepath.Join(home, k.baseName, k.dated)
	return k, nil
}

func openOwnFolderAt(dir int, name string) (int, error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err == nil && st.Uid != uint32(os.Getuid()) {
		err = fmt.Errorf("%q belongs to another user", name)
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// ReleaseFolder gives the folder back as JuiceMount up to 0.5.2 expects it:
// empty and open. Call it only while nothing is mounted there. A folder that
// holds anything else stays as it is.
func ReleaseFolder(path string) error {
	g, err := openOwnedTarget(path)
	if err != nil {
		return err
	}
	defer g.Close()
	return g.release()
}

func (g *targetGuard) release() error {
	found, marked, err := g.contents()
	if err != nil {
		return err
	}
	if len(found) != 0 {
		return &OccupiedError{Path: filepath.Join(g.parentPath, g.name), Names: found, Cause: errors.New("not tried")}
	}
	if err := unix.Fchmod(g.leaf, openFolder); err != nil || !marked {
		return err
	}
	return unix.Unlinkat(g.leaf, MountMarker, 0)
}

// freeToHandOver is the rule of the administrator step for what is in the
// folder: nothing, or only the marker. An empty ordinary file with one name
// holds nothing of anybody.
func freeToHandOver(fd int) (marked bool, err error) {
	names, err := folderNames(fd)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		var st unix.Stat_t
		if name != MountMarker {
			return false, errors.New("NFS directory is not empty")
		}
		if err := unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return false, err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != 0 || st.Nlink != 1 {
			return false, errors.New("NFS directory holds a file with the marker's name")
		}
		marked = true
	}
	return marked, nil
}

// occupiedFolder: an administrator can only hand over a free folder, so do not
// ask for the password first when it can be seen that it is not.
func occupiedFolder(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil // the privileged helper decides
	}
	defer unix.Close(fd)
	if _, err := freeToHandOver(fd); err == nil {
		return nil
	}
	names, err := folderNames(fd)
	if err != nil || len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	cause := errors.New("the folder belongs to the system")
	if foreign := foreignFolder(path, uint32(os.Getuid())); foreign != nil {
		cause = fmt.Errorf("the folder belongs to the account %s of this Mac", foreign.Owner)
	}
	return &OccupiedError{Path: path, Names: names, Cause: cause}
}
