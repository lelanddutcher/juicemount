package nfs

import (
	"errors"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"golang.org/x/sys/unix"
)

// SAVE-42: Root-pinned FUSE namespace mutations.
//
// Path-based mutations (os.Rename, os.Remove, os.Mkdir, os.MkdirAll, os.Symlink)
// follow symlinks in any parent or intermediate directory component. On the FUSE
// engine, if a teammate replaces a parent folder with a symlink pointing outside
// the volume (e.g. to the host's local disk) or to another directory on the same
// volume during the kernel cache window, a path-based mutation escapes the
// intended directory and modifies/deletes/creates files outside the volume.
//
// Every FUSE namespace mutation therefore walks ancestor directories from the
// volume root with O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC, checks that the
// root passes pin.FUSEIdentityCheckDev and that every descended directory FD
// stays on root's st_dev, and executes the leaf mutation through the pinned
// parent directory FD (*at syscalls). Leaf symlinks are never followed by
// renameat, unlinkat, mkdirat, or symlinkat.

// testBeforePinnedOp is an optional white-box test hook invoked right after the
// parent directory FD(s) are pinned and verified, immediately before the leaf
// *at syscall runs.
var testBeforePinnedOp atomic.Pointer[func(op, root, rel string)]

func setTestBeforePinnedOp(fn func(op, root, rel string)) func(op, root, rel string) {
	var prev *func(op, root, rel string)
	if fn == nil {
		prev = testBeforePinnedOp.Swap(nil)
	} else {
		prev = testBeforePinnedOp.Swap(&fn)
	}
	if prev == nil {
		return nil
	}
	return *prev
}

func callTestBeforePinnedOp(op, root, rel string) {
	if p := testBeforePinnedOp.Load(); p != nil && *p != nil {
		(*p)(op, root, rel)
	}
}

// Function pointers identifying whether test seams have been replaced.
var (
	defaultFuseUnlinkPtr  = reflect.ValueOf(unix.Unlink).Pointer()
	defaultKernelLstatPtr = reflect.ValueOf(unix.Lstat).Pointer()
)

func isDefaultHook(fn any, want uintptr) bool {
	return fn != nil && reflect.ValueOf(fn).Pointer() == want
}

// Active FUSE mount roots registered by JuiceMountHandler / Drainer.
// The default mount mutation hooks (defaultMountRename, defaultMountRemove,
// defaultMountMkdirAll, defaultMountSymlink, defaultMountLink,
// defaultDrainRenameNoReplace) consult this registry so that even when test
// wrappers intercept and delegate to the underlying mount hooks, operations
// under a volume root still execute through the root-pinned *at path.
var (
	pinnedRootsMu sync.RWMutex
	pinnedRoots   = map[string]int{}
)

func normalizePinnedRoot(root string) string {
	if root == "" {
		return ""
	}
	return filepath.Clean(root)
}

func registerPinnedRoot(root string) {
	r := normalizePinnedRoot(root)
	if r == "" {
		return
	}
	pinnedRootsMu.Lock()
	pinnedRoots[r]++
	pinnedRootsMu.Unlock()
}

func unregisterPinnedRoot(root string) {
	r := normalizePinnedRoot(root)
	if r == "" {
		return
	}
	pinnedRootsMu.Lock()
	if n := pinnedRoots[r]; n <= 1 {
		delete(pinnedRoots, r)
	} else {
		pinnedRoots[r] = n - 1
	}
	pinnedRootsMu.Unlock()
}

func ensurePinnedRoot(root string) {
	r := normalizePinnedRoot(root)
	if r == "" {
		return
	}
	pinnedRootsMu.RLock()
	_, ok := pinnedRoots[r]
	pinnedRootsMu.RUnlock()
	if ok {
		return
	}
	pinnedRootsMu.Lock()
	if pinnedRoots[r] == 0 {
		pinnedRoots[r] = 1
	}
	pinnedRootsMu.Unlock()
}

func matchPinnedRoot(fullPath string) (root, rel string, ok bool) {
	if fullPath == "" {
		return "", "", false
	}
	clean := filepath.Clean(fullPath)
	pinnedRootsMu.RLock()
	defer pinnedRootsMu.RUnlock()
	for r := range pinnedRoots {
		if clean == r {
			if len(r) > len(root) {
				root, rel, ok = r, "", true
			}
			continue
		}
		if r == "/" {
			if len(r) > len(root) && strings.HasPrefix(clean, "/") {
				root, rel, ok = r, clean[1:], true
			}
			continue
		}
		if len(clean) > len(r) && clean[len(r)] == '/' && strings.HasPrefix(clean, r) {
			if len(r) > len(root) {
				root, rel, ok = r, clean[len(r)+1:], true
			}
		}
	}
	return root, rel, ok
}

func defaultMountRename(oldPath, newPath string) error {
	r1, rel1, ok1 := matchPinnedRoot(oldPath)
	r2, rel2, ok2 := matchPinnedRoot(newPath)
	if ok1 && ok2 {
		if r1 != r2 {
			return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
		}
		return pinnedRename(r1, rel1, rel2, false)
	}
	if ok1 || ok2 {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
	}
	return os.Rename(oldPath, newPath)
}

func defaultDrainRenameNoReplace(oldPath, newPath string) error {
	r1, rel1, ok1 := matchPinnedRoot(oldPath)
	r2, rel2, ok2 := matchPinnedRoot(newPath)
	if ok1 && ok2 {
		if r1 != r2 {
			return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
		}
		return pinnedRename(r1, rel1, rel2, true)
	}
	if ok1 || ok2 {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
	}
	return renameStreamNoReplace(oldPath, newPath)
}

func defaultMountRemove(fullPath string) error {
	if root, rel, ok := matchPinnedRoot(fullPath); ok {
		return pinnedRemove(root, rel)
	}
	return os.Remove(fullPath)
}

func defaultMountRmdir(fullPath string) error {
	if root, rel, ok := matchPinnedRoot(fullPath); ok {
		return pinnedRmdir(root, rel)
	}
	if err := unix.Rmdir(fullPath); err != nil {
		return &os.PathError{Op: "rmdir", Path: fullPath, Err: err}
	}
	return nil
}

func defaultMountMkdir(fullPath string, perm os.FileMode) error {
	if root, rel, ok := matchPinnedRoot(fullPath); ok {
		return pinnedMkdir(root, rel, perm)
	}
	return os.Mkdir(fullPath, perm)
}

func defaultMountMkdirAll(fullPath string, perm os.FileMode) error {
	if root, rel, ok := matchPinnedRoot(fullPath); ok {
		return pinnedMkdirAll(root, rel, perm)
	}
	return os.MkdirAll(fullPath, perm)
}

func defaultMountSymlink(target, fullPath string) error {
	if root, rel, ok := matchPinnedRoot(fullPath); ok {
		return pinnedSymlink(root, target, rel)
	}
	return os.Symlink(target, fullPath)
}

func defaultMountLink(oldPath, newPath string) error {
	r1, rel1, ok1 := matchPinnedRoot(oldPath)
	r2, rel2, ok2 := matchPinnedRoot(newPath)
	if ok1 && ok2 {
		if r1 != r2 {
			return &os.LinkError{Op: "link", Old: oldPath, New: newPath, Err: syscall.EXDEV}
		}
		return pinnedLink(r1, rel1, rel2)
	}
	if ok1 || ok2 {
		return &os.LinkError{Op: "link", Old: oldPath, New: newPath, Err: syscall.EXDEV}
	}
	return os.Link(oldPath, newPath)
}

const pinnedDirOpenFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC

func ignoringEINTR(fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func openDirNoFollow(p string) (int, error) {
	for {
		fd, err := unix.Open(p, pinnedDirOpenFlags, 0)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.ELOOP) {
			return -1, syscall.ENOTDIR
		}
		return fd, err
	}
}

func openatDirNoFollow(dirFD int, seg string) (int, error) {
	for {
		fd, err := unix.Openat(dirFD, seg, pinnedDirOpenFlags, 0)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.ELOOP) {
			return -1, syscall.ENOTDIR
		}
		return fd, err
	}
}

func fstatIgnoringEINTR(fd int, st *unix.Stat_t) error {
	return ignoringEINTR(func() error { return unix.Fstat(fd, st) })
}

// openPinnedRoot opens the volume root without following a symlink at the mount
// point itself, reads its st_dev, and checks the FUSE identity gate. Trailing
// slashes are stripped first because POSIX resolves "symlink/" as "symlink/."
// even under O_NOFOLLOW.
func openPinnedRoot(root string) (int, unix.Stat_t, error) {
	root = normalizePinnedRoot(root)
	if root == "" {
		return -1, unix.Stat_t{}, syscall.EIO
	}
	fd, err := openDirNoFollow(root)
	if err != nil {
		return -1, unix.Stat_t{}, err
	}
	var st unix.Stat_t
	if err := fstatIgnoringEINTR(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, err
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR { //nolint:unconvert // mode_t is uint16 on Darwin
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, syscall.ENOTDIR
	}
	if err := pin.FUSEIdentityCheckDev(uint64(st.Dev)); err != nil { //nolint:unconvert // int32 on Darwin
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, err
	}
	return fd, st, nil
}

// splitDirSegments validates dirRel and splits it into clean path components.
// Empty, ".", and "/" represent the volume root (0 components). Any "." or ".."
// component or NUL byte is refused with EINVAL.
func splitDirSegments(dirRel string) ([]string, error) {
	if strings.ContainsRune(dirRel, 0) {
		return nil, syscall.EINVAL
	}
	if dirRel == "" || dirRel == "." || dirRel == "/" {
		return nil, nil
	}
	trimmed := strings.Trim(dirRel, "/")
	if trimmed == "" {
		return nil, nil
	}
	raw := strings.Split(trimmed, "/")
	segs := make([]string, 0, len(raw))
	for _, seg := range raw {
		if seg == "" {
			continue
		}
		if seg == "." || seg == ".." {
			return nil, syscall.EINVAL
		}
		segs = append(segs, seg)
	}
	return segs, nil
}

// openPinnedDir opens dirRel beneath root by walking each component with
// O_NOFOLLOW|O_DIRECTORY and verifying that every descended FD remains on
// root's st_dev. A symlink at any component returns ENOTDIR; a device change
// returns EXDEV; a plain-dir mountpoint returns pin.ErrFUSEIdentityGate.
func openPinnedDir(root, dirRel string) (int, unix.Stat_t, uint64, error) {
	segs, err := splitDirSegments(dirRel)
	if err != nil {
		return -1, unix.Stat_t{}, 0, err
	}
	curFD, curSt, err := openPinnedRoot(root)
	if err != nil {
		return -1, unix.Stat_t{}, 0, err
	}
	rootDev := uint64(curSt.Dev) //nolint:unconvert // int32 on Darwin
	for _, seg := range segs {
		nextFD, err := openatDirNoFollow(curFD, seg)
		_ = unix.Close(curFD)
		if err != nil {
			return -1, unix.Stat_t{}, 0, err
		}
		curFD = nextFD
		if err := fstatIgnoringEINTR(curFD, &curSt); err != nil {
			_ = unix.Close(curFD)
			return -1, unix.Stat_t{}, 0, err
		}
		if uint32(curSt.Mode)&unix.S_IFMT != unix.S_IFDIR { //nolint:unconvert // mode_t is uint16 on Darwin
			_ = unix.Close(curFD)
			return -1, unix.Stat_t{}, 0, syscall.ENOTDIR
		}
		if uint64(curSt.Dev) != rootDev { //nolint:unconvert // int32 on Darwin
			_ = unix.Close(curFD)
			return -1, unix.Stat_t{}, 0, syscall.EXDEV
		}
	}
	return curFD, curSt, rootDev, nil
}

// pinnedDirHasInode reports whether dirRel beneath root currently resolves
// without symlinks on the volume's own device to wantInode.
func pinnedDirHasInode(root, dirRel string, wantInode uint64) bool {
	fd, st, _, err := openPinnedDir(root, dirRel)
	if err != nil {
		return false
	}
	_ = unix.Close(fd)
	return uint64(st.Ino) == wantInode //nolint:unconvert // int types differ across platforms
}

// splitPinnedRel splits a volume-relative mutation path into its parent
// directory relative path and single leaf name. When allowTrailingSlash is
// true, trailing slashes are stripped (matching mkdir semantics).
func splitPinnedRel(rel string, allowTrailingSlash bool) (dirRel, base string, err error) {
	clean, err := writeRel(rel, allowTrailingSlash)
	if err != nil {
		return "", "", err
	}
	if clean == "" {
		return "", "", syscall.EINVAL
	}
	idx := strings.LastIndexByte(clean, '/')
	if idx < 0 {
		dirRel, base = "", clean
	} else {
		dirRel, base = clean[:idx], clean[idx+1:]
	}
	if !validWriteName(base) {
		return "", "", syscall.EINVAL
	}
	return dirRel, base, nil
}

func sameDirRel(a, b string) bool {
	sa, errA := splitDirSegments(a)
	sb, errB := splitDirSegments(b)
	if errA != nil || errB != nil || len(sa) != len(sb) {
		return false
	}
	for i := range sa {
		if sa[i] != sb[i] {
			return false
		}
	}
	return true
}

// pinnedRename renames oldRel to newRel under root through pinned parent
// directory FDs. When noReplace is true, refuses to overwrite an existing
// destination atomically (RENAME_NOREPLACE / RENAME_EXCL). Leaf symlinks are
// renamed themselves without being followed.
func pinnedRename(root, oldRel, newRel string, noReplace bool) error {
	oldFull, newFull := path.Join(root, oldRel), path.Join(root, newRel)
	oldDir, oldBase, err := splitPinnedRel(oldRel, false)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: err}
	}
	newDir, newBase, err := splitPinnedRel(newRel, false)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: err}
	}
	oldFD, _, oldDev, err := openPinnedDir(root, oldDir)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: err}
	}
	defer unix.Close(oldFD)

	newFD := oldFD
	if !sameDirRel(oldDir, newDir) {
		var newDev uint64
		newFD, _, newDev, err = openPinnedDir(root, newDir)
		if err != nil {
			return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: err}
		}
		defer unix.Close(newFD)
		if newDev != oldDev {
			return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: syscall.EXDEV}
		}
	}

	callTestBeforePinnedOp("rename", root, oldRel+"->"+newRel)
	err = ignoringEINTR(func() error {
		if noReplace {
			return renameat2NoReplace(oldFD, oldBase, newFD, newBase)
		}
		return unix.Renameat(oldFD, oldBase, newFD, newBase)
	})
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldFull, New: newFull, Err: err}
	}
	return nil
}

// pinnedRemove removes rel under root (file, symlink, or empty directory)
// through its pinned parent directory FD, matching os.Remove error semantics.
// A leaf symlink is unlinked itself without following its target.
func pinnedRemove(root, rel string) error {
	full := path.Join(root, rel)
	dir, base, err := splitPinnedRel(rel, false)
	if err != nil {
		return &os.PathError{Op: "remove", Path: full, Err: err}
	}
	dirFD, _, _, err := openPinnedDir(root, dir)
	if err != nil {
		return &os.PathError{Op: "remove", Path: full, Err: err}
	}
	defer unix.Close(dirFD)

	callTestBeforePinnedOp("remove", root, rel)
	e := ignoringEINTR(func() error { return unix.Unlinkat(dirFD, base, 0) })
	if e == nil {
		return nil
	}
	if errors.Is(e, syscall.ENOENT) {
		return &os.PathError{Op: "remove", Path: full, Err: e}
	}
	e1 := ignoringEINTR(func() error { return unix.Unlinkat(dirFD, base, unix.AT_REMOVEDIR) })
	if e1 == nil {
		return nil
	}
	if e1 != syscall.ENOTDIR {
		e = e1
	}
	return &os.PathError{Op: "remove", Path: full, Err: e}
}

func pinnedRmdir(root, rel string) error {
	full := path.Join(root, rel)
	dir, base, err := splitPinnedRel(rel, false)
	if err != nil {
		return &os.PathError{Op: "rmdir", Path: full, Err: err}
	}
	dirFD, _, _, err := openPinnedDir(root, dir)
	if err != nil {
		return &os.PathError{Op: "rmdir", Path: full, Err: err}
	}
	defer unix.Close(dirFD)

	callTestBeforePinnedOp("rmdir", root, rel)
	if err := ignoringEINTR(func() error { return unix.Unlinkat(dirFD, base, unix.AT_REMOVEDIR) }); err != nil {
		return &os.PathError{Op: "rmdir", Path: full, Err: err}
	}
	return nil
}

// pinnedMkdir creates a single directory rel under root through its pinned
// parent directory FD.
func pinnedMkdir(root, rel string, perm os.FileMode) error {
	full := path.Join(root, rel)
	dir, base, err := splitPinnedRel(rel, true)
	if err != nil {
		return &os.PathError{Op: "mkdir", Path: full, Err: err}
	}
	dirFD, _, _, err := openPinnedDir(root, dir)
	if err != nil {
		return &os.PathError{Op: "mkdir", Path: full, Err: err}
	}
	defer unix.Close(dirFD)

	callTestBeforePinnedOp("mkdir", root, rel)
	if err := ignoringEINTR(func() error { return unix.Mkdirat(dirFD, base, uint32(perm.Perm())) }); err != nil {
		return &os.PathError{Op: "mkdir", Path: full, Err: err}
	}
	return nil
}

// pinnedMkdirAll creates rel and any missing ancestor directories under root,
// walking each existing component with O_NOFOLLOW|O_DIRECTORY and creating
// missing components via mkdirat on the pinned parent FD. Any symlink along
// the path (or device change) is refused.
func pinnedMkdirAll(root, rel string, perm os.FileMode) error {
	full := path.Join(root, rel)
	var segs []string
	if rel != "" && rel != "." && rel != "/" {
		clean, err := writeRel(rel, true)
		if err != nil {
			return &os.PathError{Op: "mkdir", Path: full, Err: err}
		}
		segs, err = splitDirSegments(clean)
		if err != nil {
			return &os.PathError{Op: "mkdir", Path: full, Err: err}
		}
	}
	curFD, rootSt, err := openPinnedRoot(root)
	if err != nil {
		return &os.PathError{Op: "mkdir", Path: full, Err: err}
	}
	defer func() {
		if curFD >= 0 {
			_ = unix.Close(curFD)
		}
	}()
	if len(segs) == 0 {
		return nil
	}
	rootDev := uint64(rootSt.Dev) //nolint:unconvert // int32 on Darwin
	mode := uint32(perm.Perm())
	curPath := root
	descend := func(seg string) error {
		nextFD, oerr := openatDirNoFollow(curFD, seg)
		if oerr != nil {
			return oerr
		}
		var st unix.Stat_t
		if ferr := fstatIgnoringEINTR(nextFD, &st); ferr != nil {
			_ = unix.Close(nextFD)
			return ferr
		}
		if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR { //nolint:unconvert // mode_t is uint16 on Darwin
			_ = unix.Close(nextFD)
			return syscall.ENOTDIR
		}
		if uint64(st.Dev) != rootDev { //nolint:unconvert // int32 on Darwin
			_ = unix.Close(nextFD)
			return syscall.EXDEV
		}
		_ = unix.Close(curFD)
		curFD = nextFD
		return nil
	}
	for i, seg := range segs {
		curPath = path.Join(curPath, seg)
		callTestBeforePinnedOp("mkdirall", root, strings.Join(segs[:i+1], "/"))
		err := descend(seg)
		if err == nil {
			continue
		}
		if !errors.Is(err, syscall.ENOENT) {
			return &os.PathError{Op: "mkdir", Path: curPath, Err: err}
		}
		mkErr := ignoringEINTR(func() error { return unix.Mkdirat(curFD, seg, mode) })
		if mkErr == nil {
			if i == len(segs)-1 {
				return nil
			}
			if derr := descend(seg); derr != nil {
				return &os.PathError{Op: "mkdir", Path: curPath, Err: derr}
			}
			continue
		}
		if errors.Is(mkErr, syscall.EEXIST) {
			if derr := descend(seg); derr != nil {
				return &os.PathError{Op: "mkdir", Path: curPath, Err: derr}
			}
			continue
		}
		return &os.PathError{Op: "mkdir", Path: curPath, Err: mkErr}
	}
	return nil
}

// pinnedSymlink creates a symlink at rel pointing verbatim to target under
// root through its pinned parent directory FD.
func pinnedSymlink(root, target, rel string) error {
	full := path.Join(root, rel)
	dir, base, err := splitPinnedRel(rel, false)
	if err != nil {
		return &os.LinkError{Op: "symlink", Old: target, New: full, Err: err}
	}
	dirFD, _, _, err := openPinnedDir(root, dir)
	if err != nil {
		return &os.LinkError{Op: "symlink", Old: target, New: full, Err: err}
	}
	defer unix.Close(dirFD)

	callTestBeforePinnedOp("symlink", root, rel)
	if err := ignoringEINTR(func() error { return unix.Symlinkat(target, dirFD, base) }); err != nil {
		return &os.LinkError{Op: "symlink", Old: target, New: full, Err: err}
	}
	return nil
}

// pinnedLink creates a hard link dstRel -> srcRel under root through pinned
// parent directory FDs. linkat with flags == 0 never follows a leaf symlink.
func pinnedLink(root, srcRel, dstRel string) error {
	srcFull, dstFull := path.Join(root, srcRel), path.Join(root, dstRel)
	srcDir, srcBase, err := splitPinnedRel(srcRel, false)
	if err != nil {
		return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: err}
	}
	dstDir, dstBase, err := splitPinnedRel(dstRel, false)
	if err != nil {
		return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: err}
	}
	srcFD, _, srcDev, err := openPinnedDir(root, srcDir)
	if err != nil {
		return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: err}
	}
	defer unix.Close(srcFD)

	dstFD := srcFD
	if !sameDirRel(srcDir, dstDir) {
		var dstDev uint64
		dstFD, _, dstDev, err = openPinnedDir(root, dstDir)
		if err != nil {
			return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: err}
		}
		defer unix.Close(dstFD)
		if dstDev != srcDev {
			return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: syscall.EXDEV}
		}
	}

	callTestBeforePinnedOp("link", root, srcRel+"->"+dstRel)
	if err := ignoringEINTR(func() error { return unix.Linkat(srcFD, srcBase, dstFD, dstBase, 0) }); err != nil {
		return &os.LinkError{Op: "link", Old: srcFull, New: dstFull, Err: err}
	}
	return nil
}
