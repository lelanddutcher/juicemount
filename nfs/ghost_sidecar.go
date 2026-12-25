package nfs

import (
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// dropGhostSidecar is for a read of the "._" file name that found no file on the
// volume. It takes the row out of the mirror if Redis does not have the file
// either, and reports whether the row went (metadata/ghost_sidecar.go says why,
// and when a row stays). It looks at the row before it asks Redis and at the
// saves of this Mac after the answer; DeleteLost refuses a row that changed.
//
// A row stays for any other answer: no answer in time, a Redis that was away in
// the last minute, or a file that another client made or moved meanwhile. The
// mount alone does not decide: it can be behind for a second.
func (h *JuiceMountHandler) dropGhostSidecar(name string) bool {
	name = strings.TrimPrefix(name, "/")
	rc := h.redisClient.Load()
	if rc == nil || !metadata.AppleDouble(name) || rc.RecentlyDegraded(60*time.Second) {
		return false
	}
	row := h.store.LookupByPath(name)
	if row == nil || row.IsDir || row.Version.IsZero() {
		return false
	}
	if h.volumeHas(row.Inode, name, fuseStatTimeout()) != fileGone || h.sidecarNeeded(row) {
		return false
	}
	if err := h.store.DeleteLost([]*metadata.Entry{row}); err != nil {
		jmlog.Debug("a \"._\" file that is gone stays listed for now", "path", name, "error", err.Error())
		return false
	}
	// macOS drops the name from its cache when the folder's date moves.
	h.store.NoteDirectoryChanged(path.Dir(name))
	jmlog.Info("a \"._\" file that the server lost is not listed any more", "path", name)
	return true
}

// sidecarNeeded reports that a save on this Mac needs the "._" row, or that
// nobody can say yet.
func (h *JuiceMountHandler) sidecarNeeded(row *metadata.Entry) bool {
	spool := h.spool.Load()
	if spool == nil {
		return row.LocalOnly || h.hasActiveWriter(row.Path)
	}
	return h.hasActiveWriter(row.Path) || spool.KeepsName(row.Path)
}

// lookedForGhosts are the folders that were read again for their "._" files
// since the start of the app.
type lookedForGhosts struct {
	mu      sync.Mutex
	folders map[string]struct{}
	since   time.Time
	n       int // folders since then
}

// A program that walks a whole volume must not fill the push queue, which starts
// a full SCAN at 200 folders. A folder past the limit asks at a later LOOKUP.
const (
	ghostLooks     = 32
	ghostLooksTime = 10 * time.Second
)

// first reports whether folder dir comes for the first time and may be read now,
// and notes it.
func (l *lookedForGhosts) first(dir string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, seen := l.folders[dir]; seen {
		return false
	}
	if now := time.Now(); now.Sub(l.since) > ghostLooksTime {
		l.since, l.n = now, 0
	}
	if l.n++; l.n > ghostLooks {
		return false
	}
	if l.folders == nil || len(l.folders) >= 1<<16 {
		l.folders = make(map[string]struct{})
	}
	l.folders[dir] = struct{}{}
	return true
}

func (l *lookedForGhosts) forget(dir string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.folders, dir)
}

// lookForGhosts is for the first LOOKUP of a listed "._" file in a folder since
// the start of the app. macOS sends it before it reads the tags, and the first
// READ of a ghost fails the save that asked. So the folder is read again beside
// the LOOKUP, which does not wait: one HGETALL for a folder.
func (h *JuiceMountHandler) lookForGhosts(name string) {
	rc, name := h.redisClient.Load(), strings.TrimPrefix(name, "/")
	if rc == nil || !metadata.AppleDouble(name) || pin.IsOffline() {
		return
	}
	if dir := path.Dir(name); h.ghostFolders.first(dir) {
		// A folder read drops nothing in the minute after a trouble with Redis.
		if rc.RecentlyDegraded(60*time.Second) || !rc.RereadFolder(dir) {
			h.ghostFolders.forget(dir)
		}
	}
}
