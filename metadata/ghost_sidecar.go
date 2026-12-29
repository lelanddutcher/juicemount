package metadata

import (
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// GHOSTS: "._" ROWS WHOSE FILE IS GONE.
//
// macOS keeps the tags of "shot.png" in "._shot.png" when the volume has no
// extended attributes of its own. If the server loses that file and the mirror
// keeps the row, macOS finds the name, cannot read it, and refuses every save of
// shot.png ("The file doesn't exist"). So a "._" row goes when the server says
// that the file is gone, also while its main file exists.
//
// HGETALL and the full SCAN list "._" files like any other. They were once
// thought to leave them out, and no path dropped such a row while its main file
// lived. What the rule protected is real: a row that goes while a save here is
// on its way takes the handle that macOS writes through (STALE in the middle of
// a copy). Hence two conditions, for each path that drops a "._" row:
//
//   - no save on this Mac needs the name (nfs.SpoolStore.KeepsName), and
//   - the row is the same one, unchanged, as before the server was asked.
//
// The end of an upload changes the row before the save lets go of the name. So
// both together mean that every upload had ended when the server answered.
//
// They also decide for a row that is still marked local only. That mark stays
// after the upload until a listing shows the file, and a file that the server
// lost before that would be a ghost for ever.

// AppleDouble reports whether the name of p is that of a "._" file.
func AppleDouble(p string) bool { return strings.HasPrefix(path.Base(p), "._") }

// appleDoublePruneEnabled: JM_PRUNE_APPLEDOUBLE=0 keeps every "._" row, as
// before 2026-07-10.
func appleDoublePruneEnabled() bool { return os.Getenv("JM_PRUNE_APPLEDOUBLE") != "0" }

// sidecarMayGo reports whether the "._" row e may go if the server does not have
// its file. The caller has shown that e did not change since before it asked.
func (rc *RedisClient) sidecarMayGo(e *Entry) bool {
	if e == nil || !appleDoublePruneEnabled() {
		return false
	}
	guard := rc.loadSpoolGuard()
	if guard == nil {
		return !e.LocalOnly // nobody can say yet whether a save waits
	}
	return !guard(e.Path)
}

// localFileMayGo reports whether a regular file marked LocalOnly may go if the
// server does not have it. An uploaded file keeps LocalOnly until a listing sees
// it on the server; if a peer deletes the file before that listing, it would
// otherwise stay as a ghost forever (FILES-7). Callers must also prove the row
// did not change since before the server was asked so an upload finishing under
// an old listing is never pruned. Directories and symlinks are excluded because
// pending offline folders and symlinks are tracked outside the file-spool guard.
func (rc *RedisClient) localFileMayGo(e *Entry) bool {
	if e == nil || e.IsDir || !e.Mode.IsRegular() {
		return false
	}
	if AppleDouble(e.Name) {
		return rc.sidecarMayGo(e)
	}
	if !e.LocalOnly {
		return true
	}
	guard := rc.loadSpoolGuard()
	if guard == nil {
		return false // nobody can say yet whether a save waits
	}
	return !guard(e.Path)
}

// noteSidecarsGone moves the date of each folder that lost a "._" row of paths.
// macOS keeps the name in its cache until then, and a new tag on the main file
// would go to the file that is gone.
func (rc *RedisClient) noteSidecarsGone(paths []string) {
	noted := make(map[string]bool)
	for _, p := range paths {
		if dir := path.Dir(p); AppleDouble(p) && !noted[dir] {
			noted[dir] = true
			rc.store.NoteDirectoryChanged(dir)
		}
	}
}

// DeleteLost is DeletePathsConditional for files that the server lost. The
// handle of a "._" file among them is stale from here on (evictedShadow.Lost).
func (s *Store) DeleteLost(entries []*Entry) error { return s.deletePathsConditional(entries, true) }

// markLostLocked marks the parked record of the "._" file e. The caller holds s.mu.
func (s *Store) markLostLocked(e *Entry) {
	if rec, ok := s.recentlyEvicted[e.Inode]; ok && !e.IsDir && AppleDouble(e.Path) {
		rec.Lost = true
		s.recentlyEvicted[e.Inode] = rec
	}
}

// The full SCAN proves a ghost with a look at the mount, or by its absence in
// PruneThreshold SCANs. An engine without a mount cannot look, a tunnel looks at
// a few names, and the next SCAN can be a day away. A folder read needs neither.
// So the SCAN has each folder read in which such a row is left, some at a time.

const (
	// ghostFoldersPerScan bounds what one SCAN asks for.
	ghostFoldersPerScan = 4096
	// ghostFoldersAtOnce is well under the push's burst ceiling (200 folders),
	// past which it would start another full SCAN.
	ghostFoldersAtOnce = 64
)

// ghostFolderPause is longer than the push waits to join events.
var ghostFolderPause = 10 * time.Second

type ghostFolders struct {
	mu   sync.Mutex
	dirs map[string]struct{}
	wake chan struct{} // nil before Start
}

// readFoldersOfGhosts notes the folders of the "._" rows that the SCAN did not
// find and could not drop. Without such a row it asks the server nothing.
func (rc *RedisClient) readFoldersOfGhosts() {
	dirs := make(map[string]struct{})
	for p := range rc.pruneAbsent {
		dir := path.Dir(p)
		if _, gone := rc.pruneAbsent[dir]; gone || !AppleDouble(p) || len(dirs) >= ghostFoldersPerScan {
			continue
		}
		if e := rc.store.LookupByPath(p); e != nil && !e.IsDir && rc.sidecarMayGo(e) {
			dirs[dir] = struct{}{}
		}
	}
	rc.ghosts.mu.Lock()
	defer rc.ghosts.mu.Unlock()
	rc.ghosts.dirs = dirs
	if len(dirs) == 0 {
		return
	}
	jmlog.Info("metadata sync: folders with \"._\" files that the server does not list are read again", "folders", len(dirs))
	select {
	case rc.ghosts.wake <- struct{}{}:
	default: // awake, or not started: ghostLoop looks first
	}
}

func (rc *RedisClient) ghostLoop() {
	for {
		more := rc.readSomeGhostFolders()
		var next <-chan time.Time
		if more {
			next = time.After(ghostFolderPause)
		}
		select {
		case <-rc.stopCh:
			return
		case <-next:
		case <-rc.ghosts.wake:
		}
	}
}

// readSomeGhostFolders reports whether folders are left. They wait for a push
// session, which reads them.
func (rc *RedisClient) readSomeGhostFolders() (more bool) {
	rc.ghosts.mu.Lock()
	defer rc.ghosts.mu.Unlock()
	if rc.keyspaceRequeue.Load() == nil {
		return len(rc.ghosts.dirs) > 0
	}
	n := 0
	for dir := range rc.ghosts.dirs {
		if n++; n > ghostFoldersAtOnce {
			return true
		}
		delete(rc.ghosts.dirs, dir)
		rc.requeueFolderOf(path.Join(dir, "._"))
	}
	return false
}
