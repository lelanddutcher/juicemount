package unmountd

// Mountpoint preparation (E-11). macOS lets only root create a directory in
// /Volumes, and diskarbitrationd removes an empty mount folder at every
// eject (LIFE-1), so a standard user's service cannot make its own mount
// point. This op is the one thing besides fsid-targeted unmounts this root
// daemon does: mkdir one direct child of /Volumes and hand it to the
// caller's uid, with the same invariant as the administrator one-shot in
// internal/nfscustody (provision_darwin.go nativeProvision, mode "create"):
// an empty directory, mode 0700, owned by the caller and its primary group,
// no extended ACL, on the local parent filesystem, with nothing mounted on
// or under it. It never takes an existing name (no "migrate": an existing
// root-owned directory belongs to somebody else), never follows a symlink,
// and never opens, reads or writes a file inside the directory.
//
// Authority: the caller's uid is the XPC connection's euid and the op is
// served on the service listener only. No payload field names a uid.

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
	"golang.org/x/sys/unix"
)

// MountpointConfig enables OpPrepareMountpoint. A nil config refuses it.
type MountpointConfig struct {
	// Parent is the volumes directory: "/Volumes" in production.
	Parent string
	// ParentOwner is the uid that must own Parent (0 in production).
	ParentOwner uint32
	// ACL validates an open directory's extended ACL (dirsafety.ACL).
	ACL func(fd int, leaf bool) error
	// PrimaryGID resolves a uid's primary group (the directory's group).
	PrimaryGID func(uid uint32) (uint32, error)
	// LocalFS returns the fsid of an open directory if it lives on a local
	// filesystem (apfs/hfs on macOS), else an error.
	LocalFS func(fd int) ([2]int32, error)
}

// MaxMountpointsPerUID bounds how many directories one uid may own directly
// in the volumes directory before the helper refuses to make another, so a
// standard user cannot fill /Volumes with persistent folders. Matches
// DefaultReceiptLimit.
const MaxMountpointsPerUID = 16

// localTypes are the filesystem types a mountpoint and its ancestry may be on.
var localTypes = map[string]bool{"apfs": true, "hfs": true}

type mpRefusal string

func (r mpRefusal) Error() string { return string(r) }

// PrepareMountpoint runs one preparation and logs one audit line for it.
func (s *Service) PrepareMountpoint(c Caller, args client.MountpointArgs) (client.MountpointResult, error) {
	if c.Role != RoleService {
		s.logf("mountpoint prepare refused: %s name=%q: %v", c, args.Name, ErrNotAuthorized)
		return client.MountpointResult{}, ErrNotAuthorized
	}
	res := client.MountpointResult{Request: args, UID: c.UID}
	effect, err := s.prepareMountpoint(c, args, &res)
	switch {
	case err == nil:
		res.State = client.MountpointCreated
	case effect:
		res.State, res.Reason = client.MountpointUncertain, err.Error()
	default:
		res.State, res.NoEffects, res.Reason = client.MountpointRefused, true, err.Error()
	}
	s.logf("mountpoint prepare %s op=%s name=%q path=%q result=%s reason=%q",
		c, args.Operation, args.Name, res.Path, res.State, res.Reason)
	return res, nil
}

func (s *Service) prepareMountpoint(c Caller, args client.MountpointArgs, res *client.MountpointResult) (effect bool, err error) {
	cfg := s.mountpoints
	if cfg == nil || cfg.ACL == nil || cfg.PrimaryGID == nil || cfg.LocalFS == nil || !filepath.IsAbs(cfg.Parent) || filepath.Clean(cfg.Parent) != cfg.Parent {
		return false, mpRefusal("mountpoint preparation not available in this build")
	}
	// The wire validated the shape; re-check everything that grants power.
	if err := (client.Request{Op: client.OpPrepareMountpoint, Mountpoint: &args}).Validate(); err != nil {
		return false, mpRefusal("request invalid")
	}
	if c.UID == 0 || c.UID == ^uint32(0) || args.GID == ^uint32(0) {
		return false, mpRefusal("caller uid may not own a mountpoint")
	}
	if gid, err := cfg.PrimaryGID(c.UID); err != nil || gid != args.GID {
		return false, mpRefusal("group is not the caller's primary group")
	}
	name := args.Name
	path := filepath.Join(cfg.Parent, name)
	if filepath.Dir(path) != cfg.Parent || filepath.Base(path) != name {
		return false, mpRefusal("name is not one direct child")
	}
	res.Path = path
	snap, err := s.mountpointSnapshotOK(cfg, args.Boot, path)
	if err != nil {
		return false, err
	}
	parent, err := unix.Open(cfg.Parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, mpRefusal("volumes directory unavailable")
	}
	defer unix.Close(parent)
	// Same lock as the administrator one-shot: one preparation at a time.
	if err := unix.Flock(parent, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return false, mpRefusal("volumes directory lock busy")
	}
	defer unix.Flock(parent, unix.LOCK_UN)
	var ps unix.Stat_t
	if err := unix.Fstat(parent, &ps); err != nil {
		return false, err
	}
	if err := sameNamedDir(cfg.Parent, ps); err != nil {
		return false, err
	}
	if ps.Uid != cfg.ParentOwner || ps.Mode&unix.S_IFMT != unix.S_IFDIR || ps.Mode&0o022 != 0 {
		return false, mpRefusal("volumes directory owner or permissions unsafe")
	}
	if uint64(ps.Dev) != args.ExpectedParentDev || uint64(ps.Ino) != args.ExpectedParentIno {
		return false, mpRefusal("volumes directory changed since the caller looked")
	}
	parentFS, err := cfg.LocalFS(parent)
	if err != nil {
		return false, mpRefusal("volumes directory is not on a local filesystem")
	}
	if err := cfg.ACL(parent, false); err != nil {
		return false, mpRefusal("volumes directory ACL unsafe")
	}
	res.ParentDev, res.ParentIno = uint64(ps.Dev), uint64(ps.Ino)
	var before unix.Stat_t
	if err := unix.Fstatat(parent, name, &before, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
		return false, mpRefusal("name already exists or cannot be checked")
	}
	if n, err := ownedChildren(parent, cfg.Parent, c.UID, snap); err != nil || n >= MaxMountpointsPerUID {
		return false, mpRefusal("caller already owns the maximum number of volumes directories")
	}

	if err := unix.Mkdirat(parent, name, 0o700); err != nil {
		return false, mpRefusal("mkdir refused")
	}
	// From here the directory exists. Until the chown it is root's, empty and
	// unreachable by the caller, so a refusal removes it again and reports no
	// effect, but only while the name provably still names it (rollbackMkdir).
	// If it cannot even be opened and identified, the outcome is uncertain:
	// nothing is removed that might be somebody else's.
	leaf, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return true, mpRefusal("new directory could not be opened")
	}
	defer unix.Close(leaf)
	var st unix.Stat_t
	if err := unix.Fstat(leaf, &st); err != nil {
		return true, err
	}
	ours := st
	res.LeafDev, res.LeafIno = uint64(st.Dev), uint64(st.Ino)
	res.BeforeUID, res.BeforeGID, res.BeforeMode = st.Uid, st.Gid, uint32(st.Mode&0o7777)
	check := func(wantUID uint32) error {
		var named unix.Stat_t
		if err := unix.Fstat(leaf, &st); err != nil {
			return err
		}
		if err := unix.Fstatat(parent, name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if named.Dev != st.Dev || named.Ino != st.Ino || uint64(st.Dev) != res.LeafDev || uint64(st.Ino) != res.LeafIno || st.Uid != wantUID || st.Mode&unix.S_IFMT != unix.S_IFDIR {
			return mpRefusal("new directory identity or owner changed")
		}
		if fsid, err := cfg.LocalFS(leaf); err != nil || fsid != parentFS {
			return mpRefusal("new directory is not on the volumes filesystem")
		}
		if err := dirEmpty(leaf); err != nil {
			return err
		}
		if err := cfg.ACL(leaf, true); err != nil {
			return mpRefusal("new directory carries an ACL")
		}
		if err := sameNamedDir(cfg.Parent, ps); err != nil {
			return err
		}
		_, err := s.mountpointSnapshotOK(cfg, args.Boot, path)
		return err
	}
	if err := check(uint32(os.Geteuid())); err != nil {
		return rollbackMkdir(parent, name, cfg.Parent, ps, ours, err)
	}
	// Every refusal check has passed. A failed fchown may still have had an
	// effect, so from here every error is uncertain.
	if err := unix.Fchown(leaf, int(c.UID), int(args.GID)); err != nil {
		return true, err
	}
	if err := unix.Fchmod(leaf, 0o700); err != nil {
		return true, err
	}
	if err := check(c.UID); err != nil {
		return true, err
	}
	if st.Gid != args.GID || st.Mode&0o7777 != 0o700 {
		return true, mpRefusal("postcondition mismatch")
	}
	if err := unix.Fsync(leaf); err != nil {
		return true, err
	}
	if err := unix.Fsync(parent); err != nil {
		return true, err
	}
	res.AfterUID, res.AfterGID, res.AfterMode = st.Uid, st.Gid, uint32(st.Mode&0o7777)
	return true, nil
}

// rollbackMkdir removes the directory this call made before it was handed
// over, but only while the volumes directory is still the one we locked and
// the name still names our directory (same dev/ino, owned by this process,
// a directory). Anything else reports uncertain and removes nothing: the
// lock is advisory and other root processes (diskarbitrationd) may change
// /Volumes. Between this re-check and the removal only root can swap the
// name; an rmdir of a swapped, non-empty directory fails.
func rollbackMkdir(parent int, name, parentPath string, ps, ours unix.Stat_t, cause error) (bool, error) {
	var cur unix.Stat_t
	if unix.Fstatat(parent, name, &cur, unix.AT_SYMLINK_NOFOLLOW) != nil || sameNamedDir(parentPath, ps) != nil ||
		cur.Dev != ours.Dev || cur.Ino != ours.Ino || cur.Uid != uint32(os.Geteuid()) || cur.Mode&unix.S_IFMT != unix.S_IFDIR {
		return true, cause
	}
	if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != nil {
		return true, cause
	}
	return false, cause
}

// ownedChildren counts the directories directly in parent owned by uid. A
// child that the snapshot shows mounted is counted by its mount owner and
// never stat'ed: a stat there reaches the mounted filesystem's root, and a
// dead SMB or NFS server would hang it while the lock is held.
func ownedChildren(parent int, parentPath string, uid uint32, snap Snapshot) (int, error) {
	mounted := map[string]uint32{}
	for _, e := range snap.Entries {
		if on := strings.ToLower(e.MntOnName); filepath.Dir(on) == strings.ToLower(parentPath) {
			mounted[filepath.Base(on)] = e.Owner
		}
	}
	dup, err := unix.Openat(parent, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, err
	}
	f := os.NewFile(uintptr(dup), "volumes directory")
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, name := range names {
		if owner, ok := mounted[strings.ToLower(name)]; ok {
			if owner == uid {
				n++
			}
			continue
		}
		var st unix.Stat_t
		if unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && st.Uid == uid && st.Mode&unix.S_IFMT == unix.S_IFDIR {
			n++
		}
	}
	return n, nil
}

func sameNamedDir(path string, want unix.Stat_t) error {
	var named unix.Stat_t
	if err := unix.Lstat(path, &named); err != nil {
		return err
	}
	if named.Dev != want.Dev || named.Ino != want.Ino {
		return mpRefusal("volumes directory replaced")
	}
	return nil
}

func dirEmpty(fd int) error {
	dup, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(dup), "new mountpoint")
	defer f.Close()
	names, err := f.Readdirnames(1)
	if len(names) != 0 {
		return mpRefusal("new directory is not empty")
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// mountpointSnapshotOK proves on a mount table STARTED by this call (never a
// shared in-flight one, which could predate the mkdir or chown) that the
// boot is the caller's, the table has a local root, nothing is mounted on or
// under path, and every mount containing path is local. Paths compare
// case-insensitively (APFS default), which only ever refuses more.
func (s *Service) mountpointSnapshotOK(cfg *MountpointConfig, boot, path string) (Snapshot, error) {
	var snap Snapshot
	var err error
	for try := 0; try < 3; try++ {
		if snap, err = s.snapshot(); err == nil {
			break
		}
		<-s.clock.After(50 * time.Millisecond) // an unmount job's snapshot may be in flight
	}
	if err != nil {
		return snap, mpRefusal("mount table unavailable")
	}
	if snap.Boot != boot {
		return snap, mpRefusal("boot changed")
	}
	lower := strings.ToLower(path)
	root := false
	for _, e := range snap.Entries {
		on := strings.ToLower(e.MntOnName)
		if on == lower || strings.HasPrefix(on, lower+"/") {
			return snap, mpRefusal("something is mounted on or under the mountpoint")
		}
		if on == "/" || strings.HasPrefix(lower, on+"/") {
			if !localTypes[e.Type] {
				return snap, mpRefusal("mountpoint ancestry is not local")
			}
			root = root || on == "/"
		}
	}
	if !root {
		return snap, mpRefusal("mount table has no local root")
	}
	return snap, nil
}
