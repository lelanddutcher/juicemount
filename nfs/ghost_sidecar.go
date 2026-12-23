package nfs

import (
	"path"
	"strings"
	"time"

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
