package metadata

import (
	"io/fs"
	"os"
	"sync/atomic"
	"syscall"
	"time"
)

// currentUID and currentGID are cached at init time so that every
// NFS GETATTR/LOOKUP response reports the mount user's identity.
// Without this, entries served from the metadata cache have UID=0/GID=0
// (root:wheel), causing macOS Finder to show the red "no access" badge.
var (
	currentUID uint32
	currentGID uint32
)

func init() {
	currentUID = uint32(os.Getuid())
	currentGID = uint32(os.Getgid())
}

// Entry represents a single file or directory in the metadata store.
type Entry struct {
	// cacheIdentity changes on every RAM publication, including reusing the same
	// pointer with identical values. It is not persisted or part of the wire ABI.
	cacheIdentity uint64
	Path          string
	Name          string
	ParentPath    string
	IsDir         bool
	Size          int64
	Mtime         time.Time
	// MtimeNsecKnown is true only for a full filesystem/Redis attr observation.
	// A legacy seconds-only timestamp is not an exact zero-nanosecond value.
	MtimeNsecKnown bool
	// Ctime is the inode status change time (zero when unknown, in which case
	// NFSCtime falls back to NFSMtime). Preserving true ctime prevents macOS
	// XNU from misclassifying freshly copied AppleDouble sidecars with old
	// preserved mtimes as stale and deleting them.
	Ctime     time.Time
	Inode     uint64
	Mode      fs.FileMode
	LocalOnly bool // true = created locally, not yet confirmed in Redis
	// Version identifies the durable mirror observation carried by this entry.
	// Zero means an unversioned legacy producer, not a newly captured observation.
	Version MirrorToken
	// span is what a Redis publication read of the file besides mtime and
	// size (mtime_span.go). Set only on an entry handed to a publication;
	// never in a cached row.
	span *attrSpan
	// ObservedAt is when this process published this entry from a live
	// observation (UnixNano). Unpersisted; 0 for rows loaded from SQLite at boot.
	ObservedAt int64
	// inodeYielded is set on an input entry after bulkInsertBatchWithEpoch
	// commits when yieldInode rewrote its snapshot to a temporary synthetic
	// inode because a local save still holds the server inode. Callers must
	// never call NoteFileHeard on the held server inode when this is true.
	inodeYielded bool

	// getAttrCache is shared by immutable read snapshots of this entry. The
	// payload is published atomically because GETATTR is a hot concurrent path.
	// Store mutations replace the cache pointer before publishing the new
	// scalar values, so an older snapshot can never repopulate stale XDR bytes
	// for a newer size/mode/mtime generation.
	getAttrCache *entryGetAttrCache
}

type entryGetAttrBody struct {
	body []byte
}

type entryGetAttrCache struct {
	body atomic.Pointer[entryGetAttrBody]
}

// prepareGetAttrCache initializes the cache before an Entry is published in
// Store's RAM indexes. Caller must own the Entry or hold Store.mu for writing.
func (e *Entry) prepareGetAttrCache() {
	if e != nil && e.getAttrCache == nil {
		e.getAttrCache = &entryGetAttrCache{}
	}
}

// ResetGetAttrCache detaches this Entry from any previously serialized
// attributes. Use whenever a clone changes a field encoded by NFS GETATTR.
func (e *Entry) ResetGetAttrCache() {
	if e != nil {
		e.getAttrCache = &entryGetAttrCache{}
	}
}

// CachedGetAttr returns immutable pre-serialized NFS GETATTR bytes, if any.
func (e *Entry) CachedGetAttr() []byte {
	if e == nil || e.getAttrCache == nil {
		return nil
	}
	if cached := e.getAttrCache.body.Load(); cached != nil {
		return cached.body
	}
	return nil
}

// CacheGetAttr atomically publishes immutable pre-serialized NFS GETATTR
// bytes. The caller hands ownership of body to Entry and must not mutate it.
func (e *Entry) CacheGetAttr(body []byte) {
	if e == nil || e.getAttrCache == nil || len(body) == 0 {
		return
	}
	e.getAttrCache.body.Store(&entryGetAttrBody{body: body})
}

// snapshot returns a stable scalar view for callers outside Store's lock.
// The concurrency-safe GETATTR cache remains shared until a mutation replaces
// the cached Entry's cache pointer.
func (e *Entry) snapshot() *Entry {
	if e == nil {
		return nil
	}
	clone := *e
	if clone.getAttrCache == nil {
		clone.getAttrCache = &entryGetAttrCache{}
	}
	return &clone
}

// FileInfo implements fs.FileInfo for an Entry.
type FileInfo struct {
	entry         *Entry
	mtimeOverride time.Time
	number        uint64 // the file number that is shown, if it is not the row's
}

func (e *Entry) FileInfo() *FileInfo {
	return &FileInfo{entry: e}
}

// FileInfoWithModTime preserves the concrete *metadata.FileInfo type (and its
// pre-serialized GETATTR cache) while allowing the NFS adapter to expose a
// push-driven directory visibility generation. The override is never persisted
// and is ignored for zero values.
func (e *Entry) FileInfoWithModTime(mtime time.Time) *FileInfo {
	return &FileInfo{entry: e, mtimeOverride: mtime}
}

// WithNumber shows the file under another number than its row has
// (file_identity.go). The row's pre-serialized GETATTR is not for it.
func (fi *FileInfo) WithNumber(number uint64) *FileInfo {
	if number != fi.entry.Inode {
		fi.number = number
	}
	return fi
}

// Renumbered reports that the row's number is not the one that is shown.
func (fi *FileInfo) Renumbered() bool { return fi.number != 0 }

// Entry returns the underlying metadata Entry.
func (fi *FileInfo) Entry() *Entry { return fi.entry }

func (fi *FileInfo) Name() string      { return fi.entry.Name }
func (fi *FileInfo) Size() int64       { return fi.entry.Size }
func (fi *FileInfo) Mode() fs.FileMode { return fi.entry.Mode }
func (fi *FileInfo) ModTime() time.Time {
	if !fi.mtimeOverride.IsZero() {
		return fi.mtimeOverride
	}
	return fi.entry.NFSMtime()
}
func (fi *FileInfo) ChangeTime() time.Time {
	if !validCtime(fi.entry.Ctime) {
		return fi.ModTime()
	}
	if !fi.mtimeOverride.IsZero() && fi.mtimeOverride.After(fi.entry.Ctime) {
		return fi.mtimeOverride
	}
	return fi.entry.Ctime
}
func (fi *FileInfo) IsDir() bool { return fi.entry.IsDir }

// Sys returns a *syscall.Stat_t with the correct UID, GID, and Ino so that
// the NFS file attribute builder (internal/nfs/file) reports the current
// user's identity instead of root:wheel. This is what makes Finder show
// folders as accessible instead of showing the red minus badge.
func (fi *FileInfo) Sys() any {
	number := fi.entry.Inode
	if fi.number != 0 {
		number = fi.number
	}
	return &syscall.Stat_t{
		Ino:   number,
		Uid:   currentUID,
		Gid:   currentGID,
		Nlink: 1,
	}
}
