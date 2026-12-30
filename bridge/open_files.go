package main

import (
	"github.com/lelanddutcher/juicemount/internal/openfiles"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// Which programs have a file of the volume open for writing (nfs/who_writes.go). The
// file service asks this before it takes the silence of a large save for its end.
//
// The volume is named by the number that the kernel gave the mount of this app, never by
// its path: macOS answers a path from its cache, or not at all. No mount of ours, no
// answer, and every save ends by the rules that need none.
func openFilesOfVolume() jmnfs.OpenFiles {
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	if c == nil || !c.Active() {
		return nil
	}
	r := c.Record()
	if r == nil || r.Mount == nil || r.Mount.FSID == [2]int32{} {
		return nil
	}
	return jmnfs.OpenFilesOf(openfiles.Volume{FSID: r.Mount.FSID, Path: r.Mount.Path})
}
