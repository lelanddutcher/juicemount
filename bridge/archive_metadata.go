package main

import "C"

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"golang.org/x/sys/unix"
)

// ArchiveMetadataResult is the JSON reply from NFSServerArchiveMetadata
// ("archive-metadata"). It is produced by the serving process; desktop clients
// forward over the service control socket and never touch metadata.db directly.
type ArchiveMetadataResult struct {
	OK            bool     `json:"ok"`
	ArchivedFiles []string `json:"archived_files,omitempty"`
	BackupDir     string   `json:"backup_dir,omitempty"`
	Code          string   `json:"code,omitempty"`
	Error         string   `json:"error,omitempty"`
	PendingSpool  int      `json:"pending_spool,omitempty"`
	FailedSpool   int      `json:"failed_spool,omitempty"`
	PendingOther  int      `json:"pending_other,omitempty"`
}

const (
	archiveIntentLeaf  = "metadata.db.archive-in-progress"
	archiveIntentLimit = 4096
)

type archiveIntentRecord struct {
	Version   int      `json:"version"`
	BackupDir string   `json:"backup_dir"`
	Files     []string `json:"files"`
}

// Test seams for clock and crash/fault injection around rename & fsync boundaries.
var (
	archiveMetadataNow = time.Now
	archiveRenameat    = unix.Renameat
	archiveFsync       = unix.Fsync
)

// NFSServerArchiveMetadata safely archives metadata.db (and -wal/-shm if
// present) to a timestamped backup folder so the next Start resyncs cleanly
// against a re-created/reformatted NAS (Bug 8). It refuses while the volume or
// its backend is active, while serving desired state is not stopped, if another
// process holds the store lock, or if any spool/offline write or unresolved
// recovery records remain. Never deletes data.
//
//export NFSServerArchiveMetadata
func NFSServerArchiveMetadata(dbPath *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("archive-metadata", []string{C.GoString(dbPath)}, nil)
	}
	return jsonStr(archiveMetadataDB(C.GoString(dbPath)))
}

func archiveMetadataDB(rawPath string) ArchiveMetadataResult {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()

	// 1. Refuse while any live engine, store, FUSE daemon, direct helper, or
	// retained volume owner is still active: an old FUSE/owner could still be
	// bound to the previous volume UUID, and live writers could race new spool
	// rows after inspection.
	globalMu.Lock()
	active := globalStopPending ||
		globalServer != nil || globalStore != nil || globalRC != nil ||
		globalSpool != nil || globalDrainer != nil || globalCacheOwner != nil ||
		globalFUSE != nil || globalDirectEngine != nil || globalOwner != nil ||
		globalNFSController != nil || globalMountFlights != nil
	globalMu.Unlock()
	if active || globalNFSWriteProbeProcesses.activeCount() != 0 {
		return ArchiveMetadataResult{
			Code:  "active",
			Error: "cannot archive local metadata while the volume or its backend is still active; choose Stop everything first",
		}
	}

	// 2. In serving-process mode, confirm durable desired state is absent or
	// stopped so we never pull metadata.db out from under pending crash recovery.
	if servingProcessMode.Load() {
		servingDesiredMu.Lock()
		desired, err := readServingDesired()
		servingDesiredMu.Unlock()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return ArchiveMetadataResult{
				Code:  "active",
				Error: "cannot verify that the serving service is stopped: " + err.Error(),
			}
		}
		if err == nil && desired.Desired != "stopped" {
			return ArchiveMetadataResult{
				Code:  "active",
				Error: fmt.Sprintf("cannot archive local metadata while serving state is %q; choose Stop everything first", desired.Desired),
			}
		}
	}

	// 3. Validate target path strictly: only an explicit, clean, absolute
	// metadata.db path (never pin.db, derivatives.db, relative paths, or URI
	// strings). Enforce isolation boundaries when active.
	if rawPath == "" || !filepath.IsAbs(rawPath) || filepath.Clean(rawPath) != rawPath ||
		strings.HasPrefix(rawPath, "file:") || strings.ContainsAny(rawPath, "?#") ||
		filepath.Base(rawPath) != "metadata.db" {
		return ArchiveMetadataResult{
			Code:  "invalid_path",
			Error: "metadata archive path must be a clean absolute path ending in metadata.db",
		}
	}
	scope, isolated, err := appisolation.Current()
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: err.Error()}
	}
	if isolated {
		for _, p := range []string{rawPath, rawPath + "-wal", rawPath + "-shm"} {
			if err := scope.RequireChild(p); err != nil {
				return ArchiveMetadataResult{Code: "invalid_path", Error: err.Error()}
			}
			if err := scope.RequirePrivateChild(p, false); err != nil {
				return ArchiveMetadataResult{Code: "invalid_path", Error: err.Error()}
			}
		}
	}

	// Never follow symlinks on metadata.db or its SQLite sidecars.
	for _, p := range []string{rawPath, rawPath + "-wal", rawPath + "-shm"} {
		if info, lerr := os.Lstat(p); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return ArchiveMetadataResult{Code: "invalid_path", Error: "refusing to archive symlinked metadata file"}
			}
		} else if !errors.Is(lerr, os.ErrNotExist) {
			return ArchiveMetadataResult{Code: "error", Error: "inspect metadata path: " + lerr.Error()}
		}
	}

	canonicalDir, err := filepath.EvalSymlinks(filepath.Dir(rawPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ArchiveMetadataResult{OK: true}
		}
		return ArchiveMetadataResult{Code: "error", Error: "resolve metadata directory: " + err.Error()}
	}
	canonicalDir = filepath.Clean(canonicalDir)
	canonicalDB := filepath.Join(canonicalDir, "metadata.db")

	dirFD, err := unix.Open(canonicalDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "open metadata directory: " + err.Error()}
	}
	defer unix.Close(dirFD)

	// 4. Acquire the same exclusive flock as metadata.Open so no concurrent
	// process (CLI or stray service) can own metadata.db while we inspect and
	// archive it.
	lockFD, code, err := acquireArchiveStoreLock(dirFD)
	if err != nil {
		return ArchiveMetadataResult{Code: code, Error: err.Error()}
	}
	defer releaseArchiveStoreLock(lockFD)

	euid := os.Geteuid()

	// 4b. Complete or clean up any prior crash-interrupted archive transaction
	// before inspecting active files.
	if rec, rolledForward, err := recoverArchiveIntentLocked(dirFD, canonicalDir, euid); err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "recover interrupted metadata archive: " + err.Error()}
	} else if rolledForward {
		return ArchiveMetadataResult{
			OK:            true,
			ArchivedFiles: rec.Files,
			BackupDir:     filepath.Join(canonicalDir, rec.BackupDir),
		}
	}

	// 5. Verify presence and file-type/ownership safety of metadata.db and
	// SQLite sidecars via descriptor-relative fstatat.
	present := map[string]unix.Stat_t{}
	for _, leaf := range []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"} {
		st, exists, code, err := statPrivateArchiveFile(dirFD, leaf, euid)
		if err != nil {
			return ArchiveMetadataResult{Code: code, Error: err.Error()}
		}
		if exists {
			present[leaf] = st
		}
	}

	dbStat, hasDB := present["metadata.db"]
	_, hasWAL := present["metadata.db-wal"]
	_, hasSHM := present["metadata.db-shm"]
	if !hasDB {
		if hasWAL || hasSHM {
			return ArchiveMetadataResult{
				Code:  "error",
				Error: "metadata.db is missing while WAL/SHM sidecars exist; refusing to archive incomplete database state",
			}
		}
		return ArchiveMetadataResult{OK: true}
	}

	// 6. Inspect SQLite read-only using an RFC 3986 percent-encoded file URI
	// and verify the opened main DB matches dbStat (dev, ino) before trusting
	// any row counts. Refuse if any spool, offline-write, or unresolved
	// recovery record exists.
	pending, failed, other, err := inspectUnfinishedSpoolReadOnly(canonicalDB, dbStat)
	if err != nil {
		return ArchiveMetadataResult{
			Code:  "error",
			Error: "cannot verify local write spool is empty: " + err.Error(),
		}
	}
	if pending > 0 || failed > 0 || other > 0 {
		return ArchiveMetadataResult{
			Code:         "spool_not_empty",
			PendingSpool: pending,
			FailedSpool:  failed,
			PendingOther: other,
			Error:        formatSpoolRefusal(pending, failed, other),
		}
	}

	// Re-verify metadata.db identity after closing SQLite and before moving.
	afterStat, stillThere, code, err := statPrivateArchiveFile(dirFD, "metadata.db", euid)
	if err != nil {
		return ArchiveMetadataResult{Code: code, Error: err.Error()}
	}
	if !stillThere || afterStat.Dev != dbStat.Dev || afterStat.Ino != dbStat.Ino {
		return ArchiveMetadataResult{
			Code:  "error",
			Error: "metadata.db identity changed between inspection and archive",
		}
	}

	// 7. Journaled, crash-recoverable archive transaction.
	// Move metadata.db FIRST, then -wal, then -shm, while holding an fsynced
	// intent journal. On rollback, move in reverse so metadata.db is restored
	// LAST. Consequently, the active directory can NEVER hold metadata.db
	// without its committed -wal at any interruption point; a crash after
	// metadata.db moves is deterministically rolled forward by
	// recoverInterruptedMetadataArchive before the next Start or archive.
	moveOrder := []string{"metadata.db"}
	if hasWAL {
		moveOrder = append(moveOrder, "metadata.db-wal")
	}
	if hasSHM {
		moveOrder = append(moveOrder, "metadata.db-shm")
	}

	backupName, backupFD, err := createTimestampedBackupDir(dirFD, archiveMetadataNow().UTC())
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "create metadata backup directory: " + err.Error()}
	}
	defer unix.Close(backupFD)

	intent := archiveIntentRecord{Version: 1, BackupDir: backupName, Files: moveOrder}
	if err := writeArchiveIntentLocked(dirFD, intent); err != nil {
		_ = unix.Unlinkat(dirFD, backupName, unix.AT_REMOVEDIR)
		return ArchiveMetadataResult{Code: "error", Error: "persist archive intent: " + err.Error()}
	}

	rollbackMoved := func(moved []string, cause error) ArchiveMetadataResult {
		var rbErrs []error
		// Reverse order: restore -shm, then -wal, then metadata.db LAST so the
		// active directory never exposes metadata.db without its WAL.
		for i := len(moved) - 1; i >= 0; i-- {
			if err := archiveRenameat(backupFD, moved[i], dirFD, moved[i]); err != nil {
				rbErrs = append(rbErrs, fmt.Errorf("rollback %s: %w", moved[i], err))
			}
		}
		if len(rbErrs) == 0 {
			if err := archiveFsync(dirFD); err != nil {
				rbErrs = append(rbErrs, fmt.Errorf("rollback sync dir: %w", err))
			}
		}
		if len(rbErrs) == 0 {
			if err := unix.Unlinkat(dirFD, archiveIntentLeaf, 0); err != nil && !errors.Is(err, unix.ENOENT) {
				rbErrs = append(rbErrs, fmt.Errorf("rollback remove intent: %w", err))
			}
			_ = unix.Unlinkat(dirFD, backupName, unix.AT_REMOVEDIR)
			if err := archiveFsync(dirFD); err != nil {
				rbErrs = append(rbErrs, fmt.Errorf("rollback final sync: %w", err))
			}
		}
		if len(rbErrs) > 0 {
			// Keep archiveIntentLeaf on disk so the next Start/archive
			// deterministically recovers rather than reopening split state.
			return ArchiveMetadataResult{
				Code:  "error",
				Error: fmt.Sprintf("%v (rollback incomplete; intent retained for recovery: %v)", cause, errors.Join(rbErrs...)),
			}
		}
		return ArchiveMetadataResult{Code: "error", Error: cause.Error()}
	}

	var moved []string
	for _, leaf := range moveOrder {
		if err := archiveRenameat(dirFD, leaf, backupFD, leaf); err != nil {
			return rollbackMoved(moved, fmt.Errorf("archive %s: %w", leaf, err))
		}
		moved = append(moved, leaf)
		if err := archiveFsync(backupFD); err != nil {
			return rollbackMoved(moved, fmt.Errorf("sync backup after %s: %w", leaf, err))
		}
		if err := archiveFsync(dirFD); err != nil {
			return rollbackMoved(moved, fmt.Errorf("sync metadata dir after %s: %w", leaf, err))
		}
	}

	if err := unix.Unlinkat(dirFD, archiveIntentLeaf, 0); err != nil {
		return ArchiveMetadataResult{
			Code:  "error",
			Error: fmt.Sprintf("commit archive intent removal: %v", err),
		}
	}
	if err := archiveFsync(dirFD); err != nil {
		return ArchiveMetadataResult{
			Code:  "error",
			Error: fmt.Sprintf("sync metadata directory after archive commit: %v", err),
		}
	}

	backupDir := filepath.Join(canonicalDir, backupName)
	jmlog.Info("archived local metadata database for clean resync",
		"backup_dir", backupDir, "files", strings.Join(moved, ","))
	return ArchiveMetadataResult{
		OK:            true,
		ArchivedFiles: moved,
		BackupDir:     backupDir,
	}
}

// recoverInterruptedMetadataArchive reconciles any leftover
// metadata.db.archive-in-progress journal before metadata.Open runs at Start.
// Fast no-op when no intent journal exists.
func recoverInterruptedMetadataArchive(dbPath string) error {
	if dbPath == "" || dbPath == ":memory:" || filepath.Base(dbPath) != "metadata.db" {
		return nil
	}
	canonicalDir, err := filepath.EvalSymlinks(filepath.Dir(dbPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	dirFD, err := unix.Open(filepath.Clean(canonicalDir), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	defer unix.Close(dirFD)

	// Fast path before taking the flock: if no intent file exists, return nil.
	var st unix.Stat_t
	if err := unix.Fstatat(dirFD, archiveIntentLeaf, &st, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, unix.ENOENT) {
		return nil
	} else if err != nil {
		return err
	}

	lockFD, _, err := acquireArchiveStoreLock(dirFD)
	if err != nil {
		return err
	}
	defer releaseArchiveStoreLock(lockFD)
	_, _, err = recoverArchiveIntentLocked(dirFD, filepath.Clean(canonicalDir), os.Geteuid())
	return err
}

func recoverArchiveIntentLocked(dirFD int, canonicalDir string, euid int) (archiveIntentRecord, bool, error) {
	_, exists, _, err := statPrivateArchiveFile(dirFD, archiveIntentLeaf, euid)
	if err != nil {
		return archiveIntentRecord{}, false, err
	}
	if !exists {
		return archiveIntentRecord{}, false, nil
	}
	intent, err := readArchiveIntentLocked(dirFD, euid)
	if err != nil {
		return archiveIntentRecord{}, false, err
	}

	backupFD, err := unix.Openat(dirFD, intent.BackupDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			// Crash before backup dir survived; only safe to clear intent if
			// metadata.db is still present in dirFD.
			if _, activeDB, _, serr := statPrivateArchiveFile(dirFD, "metadata.db", euid); serr != nil {
				return archiveIntentRecord{}, false, serr
			} else if !activeDB {
				return archiveIntentRecord{}, false, errors.New("archive intent references missing backup directory and metadata.db is absent")
			}
			if err := unix.Unlinkat(dirFD, archiveIntentLeaf, 0); err != nil {
				return archiveIntentRecord{}, false, err
			}
			return intent, false, archiveFsync(dirFD)
		}
		return archiveIntentRecord{}, false, fmt.Errorf("open archive backup dir %q: %w", intent.BackupDir, err)
	}
	defer unix.Close(backupFD)

	_, activeDB, _, err := statPrivateArchiveFile(dirFD, "metadata.db", euid)
	if err != nil {
		return archiveIntentRecord{}, false, err
	}
	_, backupDB, _, err := statPrivateArchiveFile(backupFD, "metadata.db", euid)
	if err != nil {
		return archiveIntentRecord{}, false, err
	}

	switch {
	case backupDB && !activeDB:
		// Roll forward: metadata.db is already durably in backupDir; finish
		// moving any remaining sidecars so the active dir never exposes stray
		// WAL/SHM to a fresh DB.
		for _, leaf := range []string{"metadata.db-wal", "metadata.db-shm"} {
			_, inActive, _, err := statPrivateArchiveFile(dirFD, leaf, euid)
			if err != nil {
				return archiveIntentRecord{}, false, err
			}
			if !inActive {
				continue
			}
			if err := archiveRenameat(dirFD, leaf, backupFD, leaf); err != nil {
				return archiveIntentRecord{}, false, fmt.Errorf("roll forward %s: %w", leaf, err)
			}
		}
		if err := archiveFsync(backupFD); err != nil {
			return archiveIntentRecord{}, false, fmt.Errorf("sync recovered backup dir: %w", err)
		}
		if err := archiveFsync(dirFD); err != nil {
			return archiveIntentRecord{}, false, fmt.Errorf("sync metadata dir during roll-forward: %w", err)
		}
		if err := unix.Unlinkat(dirFD, archiveIntentLeaf, 0); err != nil {
			return archiveIntentRecord{}, false, err
		}
		if err := archiveFsync(dirFD); err != nil {
			return archiveIntentRecord{}, false, err
		}
		jmlog.Info("completed recovery of interrupted metadata archive", "backup_dir", filepath.Join(canonicalDir, intent.BackupDir))
		return intent, true, nil

	case activeDB && !backupDB:
		// Roll back uncommitted intent: metadata.db never left active dir (or
		// rollback already restored it). Restore any stray sidecars first.
		for _, leaf := range []string{"metadata.db-shm", "metadata.db-wal"} {
			_, inBackup, _, err := statPrivateArchiveFile(backupFD, leaf, euid)
			if err != nil {
				return archiveIntentRecord{}, false, err
			}
			if !inBackup {
				continue
			}
			if err := archiveRenameat(backupFD, leaf, dirFD, leaf); err != nil {
				return archiveIntentRecord{}, false, fmt.Errorf("restore %s: %w", leaf, err)
			}
		}
		if err := archiveFsync(dirFD); err != nil {
			return archiveIntentRecord{}, false, err
		}
		if err := unix.Unlinkat(dirFD, archiveIntentLeaf, 0); err != nil {
			return archiveIntentRecord{}, false, err
		}
		_ = unix.Unlinkat(dirFD, intent.BackupDir, unix.AT_REMOVEDIR)
		if err := archiveFsync(dirFD); err != nil {
			return archiveIntentRecord{}, false, err
		}
		return intent, false, nil

	default:
		return archiveIntentRecord{}, false, fmt.Errorf("inconsistent archive recovery state (active_db=%t backup_db=%t)", activeDB, backupDB)
	}
}

func writeArchiveIntentLocked(dirFD int, intent archiveIntentRecord) error {
	raw, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	tmpLeaf := fmt.Sprintf(".archive-intent-%d", os.Getpid())
	fd, err := unix.Openat(dirFD, tmpLeaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), tmpLeaf)
	writeErr := func() error {
		n, err := f.Write(raw)
		if err == nil && n != len(raw) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		return err
	}()
	if writeErr != nil {
		_ = unix.Unlinkat(dirFD, tmpLeaf, 0)
		return writeErr
	}
	if err := unix.Renameat(dirFD, tmpLeaf, dirFD, archiveIntentLeaf); err != nil {
		_ = unix.Unlinkat(dirFD, tmpLeaf, 0)
		return err
	}
	return archiveFsync(dirFD)
}

func readArchiveIntentLocked(dirFD, euid int) (archiveIntentRecord, error) {
	fd, err := unix.Openat(dirFD, archiveIntentLeaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return archiveIntentRecord{}, err
	}
	f := os.NewFile(uintptr(fd), archiveIntentLeaf)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return archiveIntentRecord{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || int(st.Uid) != euid || st.Nlink != 1 || st.Size <= 0 || st.Size > archiveIntentLimit {
		return archiveIntentRecord{}, errors.New("archive intent record has unsafe metadata or size")
	}
	data, err := io.ReadAll(io.LimitReader(f, archiveIntentLimit+1))
	if err != nil || len(data) > archiveIntentLimit {
		return archiveIntentRecord{}, errors.New("archive intent record unreadable")
	}
	var intent archiveIntentRecord
	if err := json.Unmarshal(data, &intent); err != nil {
		return archiveIntentRecord{}, fmt.Errorf("parse archive intent: %w", err)
	}
	if intent.Version != 1 || intent.BackupDir == "" || !strings.HasPrefix(intent.BackupDir, "metadata-backup-") ||
		filepath.Base(intent.BackupDir) != intent.BackupDir || strings.ContainsAny(intent.BackupDir, "/\\") {
		return archiveIntentRecord{}, errors.New("archive intent record has invalid backup directory")
	}
	return intent, nil
}

func acquireArchiveStoreLock(dirFD int) (int, string, error) {
	lockFD, err := unix.Openat(dirFD, "metadata.db.juicemount-store.lock", unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return -1, "error", fmt.Errorf("open metadata store lock: %w", err)
	}
	if err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(lockFD)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return -1, "active", errors.New("metadata store is currently open by another process")
		}
		return -1, "error", fmt.Errorf("lock metadata store: %w", err)
	}
	return lockFD, "", nil
}

func releaseArchiveStoreLock(lockFD int) {
	_ = unix.Flock(lockFD, unix.LOCK_UN)
	_ = unix.Close(lockFD)
}

func statPrivateArchiveFile(dirFD int, leaf string, euid int) (unix.Stat_t, bool, string, error) {
	var st unix.Stat_t
	err := unix.Fstatat(dirFD, leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return unix.Stat_t{}, false, "", nil
	}
	if err != nil {
		return unix.Stat_t{}, false, "error", fmt.Errorf("stat %s: %w", leaf, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return unix.Stat_t{}, false, "invalid_path", fmt.Errorf("%s is not a regular file", leaf)
	}
	if int(st.Uid) != euid {
		return unix.Stat_t{}, false, "invalid_path", fmt.Errorf("%s is not owned by the current user", leaf)
	}
	if st.Nlink != 1 {
		return unix.Stat_t{}, false, "invalid_path", fmt.Errorf("%s has %d hard links", leaf, st.Nlink)
	}
	return st, true, "", nil
}

// sqliteReadOnlyURI encodes canonicalDB as an RFC 3986 file URI so literal '%'
// or whitespace characters in parent directory names cannot redirect SQLite to
// a different filesystem path.
func sqliteReadOnlyURI(canonicalDB string) string {
	u := &url.URL{Scheme: "file", Path: canonicalDB}
	return u.String() + "?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)"
}

// inspectUnfinishedSpoolReadOnly opens canonicalDB read-only (never running a
// WAL checkpoint or mutating files), verifies that SQLite's main database is
// the exact inode in expectedStat, and counts all unfinished spool, offline
// mutation, and unresolved recovery records. Any open or query error fails closed.
func inspectUnfinishedSpoolReadOnly(canonicalDB string, expectedStat unix.Stat_t) (pending, failed, other int, err error) {
	db, err := sql.Open("sqlite", sqliteReadOnlyURI(canonicalDB))
	if err != nil {
		return 0, 0, 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	// Verify the file SQLite actually opened matches canonicalDB and expectedStat.
	mainPath, err := sqliteMainDatabaseFile(db)
	if err != nil {
		return 0, 0, 0, err
	}
	if filepath.Clean(mainPath) != canonicalDB {
		return 0, 0, 0, fmt.Errorf("SQLite opened %q instead of %q", mainPath, canonicalDB)
	}
	var openedStat unix.Stat_t
	if err := unix.Lstat(mainPath, &openedStat); err != nil {
		return 0, 0, 0, fmt.Errorf("stat opened database: %w", err)
	}
	if openedStat.Dev != expectedStat.Dev || openedStat.Ino != expectedStat.Ino {
		return 0, 0, 0, errors.New("SQLite opened a different file identity than the target metadata.db")
	}

	tables := map[string]bool{}
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type='table'`)
	if err != nil {
		return 0, 0, 0, err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return 0, 0, 0, err
		}
		tables[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, 0, err
	}
	_ = rows.Close()

	if tables["spool_entries"] {
		var unknownState int
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state IN ('writing','ready','draining')`).Scan(&pending); err != nil {
			return 0, 0, 0, err
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state = 'failed'`).Scan(&failed); err != nil {
			return 0, 0, 0, err
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state NOT IN ('writing','ready','draining','failed','done')`).Scan(&unknownState); err != nil {
			return 0, 0, 0, err
		}
		pending += unknownState
	}

	// Refuse whenever any offline mutation, set-aside save, or unresolved
	// crash-recovery journal (online_mutations, prepared_creates, hidden_holds,
	// active bindings/fronts/completion effects) still exists.
	otherQueries := []struct {
		table string
		query string
	}{
		{"pending_symlinks", `SELECT COUNT(*) FROM pending_symlinks`},
		{"pending_dirs", `SELECT COUNT(*) FROM pending_dirs`},
		{"set_aside_files", `SELECT COUNT(*) FROM set_aside_files`},
		{"waiting_moves", `SELECT COUNT(*) FROM waiting_moves`},
		{"waiting_attrs", `SELECT COUNT(*) FROM waiting_attrs`},
		{"online_mutations", `SELECT COUNT(*) FROM online_mutations`},
		{"prepared_creates", `SELECT COUNT(*) FROM prepared_creates`},
		{"hidden_holds", `SELECT COUNT(*) FROM hidden_holds`},
		{"spool_fronts", `SELECT COUNT(*) FROM spool_fronts`},
		{"spool_bindings", `SELECT COUNT(*) FROM spool_bindings WHERE phase != 'retired'`},
		{"bound_completion_effects", `SELECT COUNT(*) FROM bound_completion_effects WHERE phase != 'retired'`},
		{"spool_completion_holds", `SELECT COUNT(*) FROM spool_completion_holds`},
		{"spool_takeouts", `SELECT COUNT(*) FROM spool_takeouts`},
		{"spool_custody", `SELECT COUNT(*) FROM spool_custody WHERE phase NOT IN ('published','canceled')`},
		{"spool_replacement_publications", `SELECT COUNT(*) FROM spool_replacement_publications WHERE phase NOT IN ('cleaned','superseded')`},
	}
	for _, q := range otherQueries {
		if !tables[q.table] {
			continue
		}
		var n int
		if err := db.QueryRow(q.query).Scan(&n); err != nil {
			return 0, 0, 0, err
		}
		other += n
	}
	return pending, failed, other, nil
}

func sqliteMainDatabaseFile(db *sql.DB) (string, error) {
	rows, err := db.Query(`PRAGMA database_list`)
	if err != nil {
		return "", fmt.Errorf("query SQLite database_list: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var seq int
		var name, file string
		if err := rows.Scan(&seq, &name, &file); err != nil {
			return "", err
		}
		if name == "main" {
			if file == "" {
				return "", errors.New("SQLite main database has no backing file path")
			}
			return file, nil
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return "", errors.New("SQLite database_list missing main entry")
}

func formatSpoolRefusal(pending, failed, other int) string {
	var parts []string
	if pending > 0 {
		parts = append(parts, fmt.Sprintf("%d pending/in-progress upload(s)", pending))
	}
	if failed > 0 {
		parts = append(parts, fmt.Sprintf("%d failed upload(s)", failed))
	}
	if other > 0 {
		parts = append(parts, fmt.Sprintf("%d unresolved local change(s)", other))
	}
	return "refused to archive local metadata: " + strings.Join(parts, ", ") + " still exist; finish uploading or resolve local recovery first"
}

func createTimestampedBackupDir(dirFD int, now time.Time) (string, int, error) {
	base := "metadata-backup-" + now.Format("20060102-150405")
	for attempt := 0; attempt < 100; attempt++ {
		name := base
		if attempt > 0 {
			name = fmt.Sprintf("%s-%d", base, attempt)
		}
		if err := unix.Mkdirat(dirFD, name, 0o700); err != nil {
			if errors.Is(err, unix.EEXIST) {
				continue
			}
			return "", -1, err
		}
		fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			_ = unix.Unlinkat(dirFD, name, unix.AT_REMOVEDIR)
			return "", -1, err
		}
		return name, fd, nil
	}
	return "", -1, errors.New("could not allocate unique backup directory name")
}
