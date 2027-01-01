//go:build darwin || linux

package metadata

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"golang.org/x/sys/unix"
)

const (
	// ArchiveIntentLeaf is the durable journal written in the metadata.db
	// directory before archiving metadata.db (+ -wal/-shm). Every store opener
	// reconciles it under the shared store flock before opening SQLite.
	ArchiveIntentLeaf  = "metadata.db.archive-in-progress"
	archiveIntentLimit = 4096
)

// ArchiveIntentRecord records the exact files participating in an in-flight
// metadata archive so crash recovery can strictly verify both directories.
type ArchiveIntentRecord struct {
	Version   int      `json:"version"`
	BackupDir string   `json:"backup_dir"`
	Files     []string `json:"files"`
}

// recoverInterruptedArchiveUnderLock runs inside metadata.OpenWithMaxCacheSize
// while the caller already holds the exclusive .juicemount-store.lock flock.
// Fast no-op when no archive-in-progress journal exists.
func recoverInterruptedArchiveUnderLock(canonicalDB string) error {
	if canonicalDB == "" || canonicalDB == ":memory:" || filepath.Base(canonicalDB) != "metadata.db" {
		return nil
	}
	dir := filepath.Dir(canonicalDB)
	dirFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	defer unix.Close(dirFD)
	_, _, err = RecoverArchiveIntentLocked(dirFD, dir, os.Geteuid(), unix.Renameat, unix.Fsync)
	return err
}

// RecoverArchiveIntentLocked reconciles ArchiveIntentLeaf while the caller
// holds the exclusive store flock for dirFD. It verifies every file listed in
// intent.Files across both active and backup directories, refusing missing,
// duplicate, or unexpected files without overwriting anything or clearing the
// journal. Returns (intent, true, nil) when an interrupted archive was rolled
// forward into BackupDir.
func RecoverArchiveIntentLocked(
	dirFD int,
	canonicalDir string,
	euid int,
	renameat func(int, string, int, string) error,
	fsyncFn func(int) error,
) (ArchiveIntentRecord, bool, error) {
	if renameat == nil {
		renameat = unix.Renameat
	}
	if fsyncFn == nil {
		fsyncFn = unix.Fsync
	}
	_, exists, err := statArchiveLeaf(dirFD, ArchiveIntentLeaf, euid)
	if err != nil {
		return ArchiveIntentRecord{}, false, err
	}
	if !exists {
		return ArchiveIntentRecord{}, false, nil
	}
	intent, err := readArchiveIntentLocked(dirFD, euid)
	if err != nil {
		return ArchiveIntentRecord{}, false, err
	}
	expected := make(map[string]bool, len(intent.Files))
	for _, f := range intent.Files {
		expected[f] = true
	}

	allLeaves := []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"}
	inActive := make(map[string]bool, len(allLeaves))
	for _, leaf := range allLeaves {
		_, ok, err := statArchiveLeaf(dirFD, leaf, euid)
		if err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		inActive[leaf] = ok
	}

	backupFD, err := unix.Openat(dirFD, intent.BackupDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			// Backup dir does not exist: safe to clear uncommitted intent ONLY
			// if active files match intent.Files exactly (no missing expected
			// files and no unexpected active sidecars).
			for _, leaf := range allLeaves {
				if expected[leaf] && !inActive[leaf] {
					return ArchiveIntentRecord{}, false, fmt.Errorf("incomplete archive recovery: backup dir %q is absent and expected %s is missing", intent.BackupDir, leaf)
				}
				if !expected[leaf] && inActive[leaf] {
					return ArchiveIntentRecord{}, false, fmt.Errorf("ambiguous archive recovery: unexpected %s present in active directory", leaf)
				}
			}
			if err := unix.Unlinkat(dirFD, ArchiveIntentLeaf, 0); err != nil {
				return ArchiveIntentRecord{}, false, err
			}
			return intent, false, fsyncFn(dirFD)
		}
		return ArchiveIntentRecord{}, false, fmt.Errorf("open archive backup dir %q: %w", intent.BackupDir, err)
	}
	defer unix.Close(backupFD)

	inBackup := make(map[string]bool, len(allLeaves))
	for _, leaf := range allLeaves {
		_, ok, err := statArchiveLeaf(backupFD, leaf, euid)
		if err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		inBackup[leaf] = ok
	}

	// Strict reconciliation across both directories before touching any file:
	// 1. Refuse duplicates (never overwrite via Renameat).
	// 2. Refuse missing expected files (never silently lose a WAL or DB).
	// 3. Refuse unexpected sidecars in EITHER active or backup directory.
	for _, leaf := range allLeaves {
		if inActive[leaf] && inBackup[leaf] {
			return ArchiveIntentRecord{}, false, fmt.Errorf("ambiguous archive recovery: %s exists in both active and backup directories", leaf)
		}
		if expected[leaf] && !inActive[leaf] && !inBackup[leaf] {
			return ArchiveIntentRecord{}, false, fmt.Errorf("incomplete archive recovery: expected %s is missing from both active and backup directories", leaf)
		}
		if !expected[leaf] && (inActive[leaf] || inBackup[leaf]) {
			return ArchiveIntentRecord{}, false, fmt.Errorf("ambiguous archive recovery: unexpected %s present outside archive intent", leaf)
		}
	}

	switch {
	case inBackup["metadata.db"] && !inActive["metadata.db"]:
		// Roll forward: metadata.db is durably in backupDir; move remaining
		// expected sidecars (guaranteed absent from backupDir by check #1).
		for _, leaf := range intent.Files {
			if leaf == "metadata.db" || !inActive[leaf] {
				continue
			}
			if err := renameat(dirFD, leaf, backupFD, leaf); err != nil {
				return ArchiveIntentRecord{}, false, fmt.Errorf("roll forward %s: %w", leaf, err)
			}
		}
		if err := fsyncFn(backupFD); err != nil {
			return ArchiveIntentRecord{}, false, fmt.Errorf("sync recovered backup dir: %w", err)
		}
		if err := fsyncFn(dirFD); err != nil {
			return ArchiveIntentRecord{}, false, fmt.Errorf("sync metadata dir during roll-forward: %w", err)
		}
		if err := unix.Unlinkat(dirFD, ArchiveIntentLeaf, 0); err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		if err := fsyncFn(dirFD); err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		jmlog.Info("completed recovery of interrupted metadata archive", "backup_dir", filepath.Join(canonicalDir, intent.BackupDir))
		return intent, true, nil

	case inActive["metadata.db"] && !inBackup["metadata.db"]:
		// Uncommitted pre-move intent or completed rollback: every expected
		// file must be in active dir and NONE in backupDir. If any sidecar is
		// in backupDir while metadata.db is active, refuse rather than clearing.
		for _, leaf := range intent.Files {
			if inBackup[leaf] || !inActive[leaf] {
				return ArchiveIntentRecord{}, false, fmt.Errorf("inconsistent archive recovery: metadata.db is active while %s is in backup", leaf)
			}
		}
		if err := unix.Unlinkat(dirFD, ArchiveIntentLeaf, 0); err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		_ = unix.Unlinkat(dirFD, intent.BackupDir, unix.AT_REMOVEDIR)
		if err := fsyncFn(dirFD); err != nil {
			return ArchiveIntentRecord{}, false, err
		}
		return intent, false, nil

	default:
		return ArchiveIntentRecord{}, false, fmt.Errorf("inconsistent archive recovery state (active_db=%t backup_db=%t)", inActive["metadata.db"], inBackup["metadata.db"])
	}
}

func readArchiveIntentLocked(dirFD, euid int) (ArchiveIntentRecord, error) {
	fd, err := unix.Openat(dirFD, ArchiveIntentLeaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return ArchiveIntentRecord{}, err
	}
	f := os.NewFile(uintptr(fd), ArchiveIntentLeaf)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return ArchiveIntentRecord{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || int(st.Uid) != euid || st.Nlink != 1 || st.Size <= 0 || st.Size > archiveIntentLimit {
		return ArchiveIntentRecord{}, errors.New("archive intent record has unsafe metadata or size")
	}
	data, err := io.ReadAll(io.LimitReader(f, archiveIntentLimit+1))
	if err != nil || len(data) > archiveIntentLimit {
		return ArchiveIntentRecord{}, errors.New("archive intent record unreadable")
	}
	var intent ArchiveIntentRecord
	if err := json.Unmarshal(data, &intent); err != nil {
		return ArchiveIntentRecord{}, fmt.Errorf("parse archive intent: %w", err)
	}
	if intent.Version != 1 || intent.BackupDir == "" || !strings.HasPrefix(intent.BackupDir, "metadata-backup-") ||
		filepath.Base(intent.BackupDir) != intent.BackupDir || strings.ContainsAny(intent.BackupDir, "/\\") {
		return ArchiveIntentRecord{}, errors.New("archive intent record has invalid backup directory")
	}
	seen := make(map[string]bool, len(intent.Files))
	for _, leaf := range intent.Files {
		switch leaf {
		case "metadata.db", "metadata.db-wal", "metadata.db-shm":
		default:
			return ArchiveIntentRecord{}, fmt.Errorf("archive intent lists unsupported file %q", leaf)
		}
		if seen[leaf] {
			return ArchiveIntentRecord{}, fmt.Errorf("archive intent lists duplicate file %q", leaf)
		}
		seen[leaf] = true
	}
	if !seen["metadata.db"] {
		return ArchiveIntentRecord{}, errors.New("archive intent omits metadata.db")
	}
	return intent, nil
}

func statArchiveLeaf(dirFD int, leaf string, euid int) (unix.Stat_t, bool, error) {
	var st unix.Stat_t
	err := unix.Fstatat(dirFD, leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return unix.Stat_t{}, false, nil
	}
	if err != nil {
		return unix.Stat_t{}, false, fmt.Errorf("stat %s: %w", leaf, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return unix.Stat_t{}, false, fmt.Errorf("%s is not a regular file", leaf)
	}
	if int(st.Uid) != euid {
		return unix.Stat_t{}, false, fmt.Errorf("%s is not owned by the current user", leaf)
	}
	if st.Nlink != 1 {
		return unix.Stat_t{}, false, fmt.Errorf("%s has %d hard links", leaf, st.Nlink)
	}
	return st, true, nil
}
