package nfs

import (
	"path"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A TEAMMATE'S FRESH FILE.
//
// The mirror learns of a teammate's change in two steps: Redis says that a
// folder changed, and a moment later the feed reads the folder
// (metadata/fresh_folder.go). A request that comes between the two has the
// folder read at once. Three kinds of request also wait for that read,
// because the NFS client keeps their answer:
//
//   - a LOOKUP of a name that the mirror does not have: "no such file" stays
//     in the client for as long as the folder's attributes look unchanged;
//   - the attributes of the folder itself, which tell the client whether its
//     names are still good;
//   - the folder's list.
//
// A program that opens a file asks for the attributes of its folder first, so
// the open of a file that the mirror has waits too. That is what shows a file
// that a teammate replaced at once. A request about the file itself (its
// attributes, a READ) does not wait: the old file is a right answer until the
// folder is read.
//
// None of this happens while this Mac changes names itself (ownWork): then
// the change that the feed knows of is nearly always its own, which the
// mirror has already. It does not happen offline either: there is no feed.

// freshFolderWait bounds the wait of one request. The read takes two to four
// round trips for a folder of up to a thousand files, and on a far link another
// folder's read can be under way before it. After the limit the request is
// answered from the list as it is, which is what every request got before.
// The waits also have a limit in sum, for each folder and for all of them
// (metadata/folder_waits.go).
var freshFolderWait = metadata.FolderWaitOne

// ownEcho is how long after this Mac's own change of a name the feed's news
// of a folder still counts as its own.
const ownEcho = 2 * time.Second

// ownWork counts the name changes and uploads of this Mac that are under way.
type ownWork struct {
	running atomic.Int64
	ended   atomic.Int64 // UnixNano of the last end
}

func (o *ownWork) begin() { o.running.Add(1) }

func (o *ownWork) end() {
	o.ended.Store(time.Now().UnixNano())
	o.running.Add(-1)
}

func (o *ownWork) busy() bool {
	return o.running.Load() > 0 || time.Since(time.Unix(0, o.ended.Load())) < ownEcho
}

// teammateChanged reports whether the feed knows of a changed folder that it
// has not read, and this Mac is not the one that changes names. It costs two
// atomic loads when there is none, which is nearly always.
func (h *JuiceMountHandler) teammateChanged() bool {
	rc := h.redisClient.Load()
	return rc != nil && rc.AnyFolderUnread() && !h.own.busy() && !pin.IsOffline()
}

// freshFolder has folder dir read now when the feed knows of a change of it
// that the mirror does not have. With wait it returns when the folder is
// read, or after freshFolderWait, and reports whether it was read.
func (h *JuiceMountHandler) freshFolder(dir string, wait bool) bool {
	if !h.teammateChanged() {
		return false
	}
	inode := uint64(1) // the root
	if dir = strings.Trim(dir, "/"); dir != "" && dir != "." {
		e := h.store.LookupByPath(dir)
		if e == nil || !e.IsDir {
			return false
		}
		inode = e.Inode
	}
	limit := time.Duration(0)
	if wait {
		limit = freshFolderWait
	}
	return h.redisClient.Load().HurryFolder(inode, limit)
}

// freshAbout is freshFolder for a request about name: the folder that holds
// the name is read now. When name is a folder itself, the request waits for
// the read of it, because its attributes say whether its names changed.
func (h *JuiceMountHandler) freshAbout(name string) {
	if !h.teammateChanged() {
		return
	}
	name = strings.Trim(name, "/")
	if name == "" || name == "." {
		h.freshFolder("", true)
		return
	}
	h.freshFolder(path.Dir(name), false)
	if e := h.store.LookupByPath(name); e != nil && e.IsDir {
		h.freshFolder(name, true)
	}
}

// FolderChanged implements internal/nfs.FolderRefresher: a LOOKUP did not find
// a name in dir.
func (jfs *juiceFS) FolderChanged(dir string) {
	jfs.handler.freshFolder(dir, true)
}
