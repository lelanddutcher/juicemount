package derivatives

import (
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"golang.org/x/sys/unix"
)

// Descriptor-relative writes into the derivative tree.
//
// WHY THIS EXISTS. Deleting the unanchored OPEN helper (openguard.go) closed the
// read side and left the write side with the identical shape, because
// DerivBlobDir(mount, inode) still handed out a joined absolute path that every
// generator re-resolved BY NAME. A guard that validates a path and then lets the
// write re-resolve it is check-then-use: the attacker swaps the <inode>
// component during the ffprobe+encode window, which is seconds to minutes.
//
// So the joined-path primitive is gone too, and writers hold a DESCRIPTOR for
// the validated directory. openat/renameat against that descriptor cannot be
// redirected by anything that happens to the path afterwards.

// Names of files that are not finished: ".tmp-<random>-<name>" and
// ".stage-<random>-<name>". The random part cannot be guessed. Releases before
// it used "<process>-<count>".
func unfinished(kind, name string) string { return "." + kind + "-" + rand.Text() + "-" + name }

var unfinishedName = regexp.MustCompile(`^\.(tmp|stage)-([0-9]+-[0-9]+|[A-Z2-7]{26})-.`)

// unfinishedAge: an unfinished file is written in one go, in minutes. One that
// nobody touched for this long belongs to a process that was killed.
const unfinishedAge = 24 * time.Hour

// SweepUnfinished removes what a killed process left in dir. It takes only
// files with a name of this package that are older than unfinishedAge.
func SweepUnfinished(dir *os.File) { sweepUnfinished(int(dir.Fd()), time.Now()) }

func sweepUnfinished(dfd int, now time.Time) {
	fd, err := unix.Openat(dfd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	d := os.NewFile(uintptr(fd), ".")
	defer d.Close()
	names, _ := d.Readdirnames(-1)
	for _, n := range names {
		var st unix.Stat_t
		if !unfinishedName.MatchString(n) || unix.Fstatat(dfd, n, &st, unix.AT_SYMLINK_NOFOLLOW) != nil || st.Mode&unix.S_IFMT == unix.S_IFDIR {
			continue
		}
		if touched := max(int64(st.Mtim.Sec), int64(st.Ctim.Sec)); now.Unix()-touched > int64(unfinishedAge/time.Second) {
			removeName(dfd, n)
		}
	}
}

// OpenDirUnder walks root/rel with O_NOFOLLOW at every component and returns the
// directory's descriptor. The caller owns it and must Close it.
func OpenDirUnder(root, rel string) (*os.File, error) {
	clean := trimRel(rel)
	if clean == "" {
		return nil, fmt.Errorf("derivatives: empty relative dir under %q", root)
	}
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("derivatives: open root %q: %w", root, err)
	}
	for _, part := range splitRel(clean) {
		next, oerr := unix.Openat(fd, part,
			unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		unix.Close(fd)
		if oerr != nil {
			return nil, fmt.Errorf("derivatives: walk %q under %q: %w", clean, root, oerr)
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), filepath.Join(root, clean)), nil
}

// OpenRegularAt opens a single flat regular file INSIDE dir for reading,
// addressing it strictly through dir's descriptor with O_NOFOLLOW|O_NONBLOCK
// and verifying the opened descriptor is a regular file. Missing files return
// an error wrapping os.ErrNotExist; symlinks return ELOOP; non-regular files
// (directories, FIFOs, devices) return ErrNotRegular.
func OpenRegularAt(dir *os.File, name string) (*os.File, error) {
	if dir == nil {
		return nil, fmt.Errorf("derivatives: nil directory descriptor")
	}
	if err := validLeaf(name); err != nil {
		return nil, err
	}
	fd, err := unix.Openat(int(dir.Fd()), name,
		unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("derivatives: open %q under %q: %w", name, dir.Name(), err)
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
	fi, serr := f.Stat()
	if serr != nil {
		_ = f.Close()
		return nil, serr
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("refusing non-regular derivative %q (mode %s): %w", name, fi.Mode(), ErrNotRegular)
	}
	return f, nil
}

// WriteFileAt atomically writes one file INSIDE dir, addressing every step
// through dir's descriptor: a temp file is created with O_EXCL|O_NOFOLLOW,
// written, fsync'd, then renameat'd onto the final name. No step resolves a
// path, so no step can be redirected.
func WriteFileAt(dir *os.File, name string, data []byte, perm os.FileMode) error {
	if err := validLeaf(name); err != nil {
		return err
	}
	dfd := int(dir.Fd())
	// UNIQUE per writer. A fixed ".tmp-<name>" let two concurrent writers for the
	// same asset collide: the second unlinks the first's temp, the first keeps
	// writing to a now-unlinked inode, and its renameat then fails with ENOENT —
	// so one writer's update vanishes with only a returned error to show for it.
	// The farm's three passes are sequential today, but WriteManifestSidecar is
	// called from all three and correctness here should not rest on that.
	tmp := unfinished("tmp", name)
	fd, err := unix.Openat(dfd, tmp,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(perm))
	if err != nil {
		return fmt.Errorf("derivatives: create temp %q: %w", tmp, err)
	}
	f := os.NewFile(uintptr(fd), tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		removeName(dfd, tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		removeName(dfd, tmp)
		return err
	}
	if err := f.Close(); err != nil {
		removeName(dfd, tmp)
		return err
	}
	if err := commitName(dfd, tmp, name); err != nil {
		removeName(dfd, tmp)
		return fmt.Errorf("derivatives: commit %q: %w", name, err)
	}
	return nil
}

// StageNameAt creates an EMPTY file exclusively under dir and returns the name
// plus the absolute path an external process (ffmpeg) must be given, because a
// subprocess takes a path and not a descriptor.
//
// HONEST LIMITATION, stated rather than papered over: the subprocess resolves
// that path by NAME, so this is not as strong as WriteFileAt. What it does buy
// is that the name is created by us with O_EXCL|O_NOFOLLOW inside the walked
// directory, so it cannot already BE a symlink and cannot be replaced by one
// without first unlinking a file the attacker does not own. Closing the residual
// window needs the subprocess to accept a descriptor (/proc/self/fd on Linux,
// /dev/fd on Darwin) — a change to the encode path that must be validated on a
// real farm host before it ships, so it is deliberately not done blind here.
func StageNameAt(dir *os.File, name string) (stagedName, absPath string, err error) {
	if err := validLeaf(name); err != nil {
		return "", "", err
	}
	dfd := int(dir.Fd())
	// The staged name keeps the ORIGINAL EXTENSION last, because ffmpeg selects
	// its muxer from it — ".stage-<random>-proxy.mp4" still ends in ".mp4".
	staged := unfinished("stage", name)
	if err := unix.Unlinkat(dfd, staged, 0); err != nil && err != unix.ENOENT {
		return "", "", fmt.Errorf("derivatives: clear stage %q: %w", staged, err)
	}
	fd, err := unix.Openat(dfd, staged,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o644)
	if err != nil {
		return "", "", fmt.Errorf("derivatives: stage %q: %w", staged, err)
	}
	unix.Close(fd)
	return staged, filepath.Join(dir.Name(), staged), nil
}

// StageReaderAt copies an already-complete local artifact into a new staged
// file under dir in one sequential pass. Large generators should finish their
// seek/rewrite-heavy work on node-local storage, then call this helper exactly
// once: streaming ffmpeg output directly into an object-backed FUSE mount can
// create many superseded slices even though only one small final blob remains.
//
// The destination is created and addressed exclusively through dir's held
// descriptor. Unlike StageNameAt, no subprocess ever resolves the shared
// derivative tree by path.
func StageReaderAt(dir *os.File, name string, src io.Reader, perm os.FileMode) (stagedName string, err error) {
	if dir == nil {
		return "", fmt.Errorf("derivatives: nil staging directory")
	}
	if src == nil {
		return "", fmt.Errorf("derivatives: nil staging source")
	}
	if err := validLeaf(name); err != nil {
		return "", err
	}
	dfd := int(dir.Fd())
	staged := unfinished("stage", name)
	fd, err := unix.Openat(dfd, staged,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(perm))
	if err != nil {
		return "", fmt.Errorf("derivatives: stage reader %q: %w", staged, err)
	}
	f := os.NewFile(uintptr(fd), staged)
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
			removeName(dfd, staged)
		}
	}()
	// A multi-megabyte buffer keeps the FUSE boundary coarse and predictable;
	// the source is a completed local file, so there is no reason to expose the
	// object store to ffmpeg's small appends or faststart rewrite pass.
	buf := make([]byte, 4<<20)
	// Hide optional ReaderFrom/WriterTo methods from io.CopyBuffer. Those fast
	// paths may ignore buf and choose platform-dependent syscall or chunk sizes;
	// these wrappers make the 4 MiB sequential write shape part of the contract.
	dst := struct{ io.Writer }{Writer: f}
	input := struct{ io.Reader }{Reader: src}
	if _, err := io.CopyBuffer(dst, input, buf); err != nil {
		return "", fmt.Errorf("derivatives: copy staged %q: %w", staged, err)
	}
	if err := f.Sync(); err != nil {
		return "", fmt.Errorf("derivatives: sync staged %q: %w", staged, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("derivatives: close staged %q: %w", staged, err)
	}
	ok = true
	return staged, nil
}

// CommitStagedAt renames a staged name onto its final name through dir's
// descriptor, so the COMMIT itself cannot be redirected even though the
// subprocess wrote by path.
//
// IT REFUSES AN EMPTY STAGED FILE, and that check is the point rather than a
// nicety. StageNameAt creates the output file BEFORE the generator runs, so a
// generator that returns nil WITHOUT writing anything — Waveform does exactly
// that when the source turns out to have no audio — would otherwise publish the
// 0-byte placeholder as a `ready` derivative. That inverts the project's
// fail-closed rule: a missing blob 404s and the reader regenerates locally,
// whereas a 0-byte blob is served with 200 and looks like a real answer. A
// staging design must never be able to commit bytes the generator did not write.
func CommitStagedAt(dir *os.File, stagedName, finalName string) error {
	if err := validLeaf(finalName); err != nil {
		return err
	}
	dfd := int(dir.Fd())
	var st unix.Stat_t
	if err := unix.Fstatat(dfd, stagedName, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("derivatives: staged %q vanished before commit: %w", stagedName, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: staged %q is not a regular file", stagedName)
	}
	if st.Size == 0 {
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: refusing to publish an empty %q — the generator wrote nothing", finalName)
	}
	// fsync the bytes before they become visible under the real name. The
	// generators used to do this themselves via a path-addressed open; that
	// open was one of the unanchored steps removed with their inner staging, so
	// the durability it provided moves here, where it can be done on a
	// descriptor-relative open instead of by name.
	// FAIL-CLOSED. The helper this replaced returned before renaming if the
	// fsync failed, and the first version here discarded both errors and
	// published regardless — moving the fsync but not its error handling.
	// fsync is exactly where deferred writeback errors surface (EIO, or
	// ENOSPC/EDQUOT under delayed allocation), i.e. the case where the bytes are
	// NOT on disk. Publishing then is publishing a blob we know may be short.
	sfd, oerr := unix.Openat(dfd, stagedName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if oerr != nil {
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: reopen %q to fsync: %w", stagedName, oerr)
	}
	sf := os.NewFile(uintptr(sfd), stagedName)
	if serr := sf.Sync(); serr != nil {
		_ = sf.Close()
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: fsync %q before publish: %w", stagedName, serr)
	}
	if cerr := sf.Close(); cerr != nil {
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: close %q before publish: %w", stagedName, cerr)
	}
	if err := commitName(dfd, stagedName, finalName); err != nil {
		removeName(dfd, stagedName)
		return fmt.Errorf("derivatives: commit %q: %w", finalName, err)
	}
	return nil
}

// DiscardStagedAt removes a staged file after a failed generation.
func DiscardStagedAt(dir *os.File, stagedName string) {
	removeName(int(dir.Fd()), stagedName)
}

// validLeaf refuses anything that is not a single flat filename — the derivative
// tree holds only reserved flat names, and a separator here would re-introduce
// exactly the multi-component resolution these helpers exist to avoid.
func validLeaf(name string) error {
	if name == "" || name == "." || name == ".." ||
		filepath.Base(name) != name || filepath.IsAbs(name) {
		return fmt.Errorf("derivatives: %q is not a flat filename", name)
	}
	return nil
}
