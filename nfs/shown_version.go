package nfs

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Is the file on the server still the one that this Mac showed?
//
// A save without a link has only the mirror's row to go by: the number, the length
// and the date of the file, and when this Mac last heard of it. A teammate can change
// the file and set the length and the date back, in the seconds before this Mac
// noticed that its link was gone, or with a clock that is slow. The row then fits,
// and the save would replace a version that nobody saw here.
//
// When this Mac read the file, it also has the list of its blocks, and mostly its
// change time (cache/known_version.go). The save keeps both, and the upload compares
// them before it replaces the file. When neither is the same, it cannot tell, and
// keeps both versions.

// addShownBlocks adds to base, the file of row e, what this Mac knows of its blocks.
func (h *JuiceMountHandler) addShownBlocks(base *metadata.SpoolBase, e *metadata.Entry) {
	reader := h.cacheReader.Load()
	if reader == nil || !e.MtimeNsecKnown {
		return
	}
	digest, ctime, ok := reader.KnownVersion(base.Ino, cache.ResidentAttr{Size: e.Size, MtimeNS: e.Mtime.UnixNano(), Valid: true})
	if ok {
		base.Blocks, base.BlocksCtimeNs = string(digest[:]), ctime
	}
}

// blocksDecide reports that st fits what the row of the save says, and that only the
// blocks can tell whether it is the same version.
func (d *Drainer) blocksDecide(base metadata.SpoolBase, st *unix.Stat_t) bool {
	return base.Kind == metadata.SpoolBaseReplace && base.Blocks != "" && base.CtimeNs <= 0 && expectOf(base).matches(st) &&
		d.ns != nil && d.ns.redisClient.Load() != nil // else a folder that stands for the volume (tests)
}

const shownVersionTimeout = 30 * time.Second

// isShownVersion compares st, the server's file now, with the version that the save
// replaces. The caller lets the save take its place only while st does not change.
func (d *Drainer) isShownVersion(row *metadata.SpoolRow, base metadata.SpoolBase, st *unix.Stat_t) (bool, error) {
	if base.BlocksCtimeNs > 0 && base.BlocksCtimeNs == st.Ctim.Nano() {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), shownVersionTimeout)
	defer cancel()
	now, err := cache.VersionOnServer(ctx, d.ns.redisClient.Load().RawDB(), base.Ino, base.Len)
	if err != nil && !errors.Is(err, cache.ErrNoBlockList) {
		return false, err
	}
	if err == nil && string(now[:]) == base.Blocks {
		return true, nil
	}
	jmlog.Warn("drain: the file has the length and the date that this Mac showed, but other blocks; both versions are kept",
		"path", row.NFSPath, "inode", base.Ino)
	return false, nil
}
