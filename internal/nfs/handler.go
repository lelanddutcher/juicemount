package nfs

import (
	"context"
	"io/fs"
	"net"

	billy "github.com/go-git/go-billy/v5"
)

// Handler represents the interface of the file system / vfs being exposed over NFS
type Handler interface {
	// Required methods

	Mount(context.Context, net.Conn, MountRequest) (MountStatus, billy.Filesystem, []AuthFlavor)

	// Change can return 'nil' if filesystem is read-only
	// If the returned value can be cast to `UnixChange`, mknod and link RPCs will be available.
	Change(billy.Filesystem) billy.Change

	// Optional methods - generic helpers or trivial implementations can be sufficient depending on use case.

	// Fill in information about a file system's free space.
	FSStat(context.Context, billy.Filesystem, *FSStat) error

	// represent file objects as opaque references
	// Can be safely implemented via helpers/cachinghandler.
	ToHandle(fs billy.Filesystem, path []string) []byte
	FromHandle(fh []byte) (billy.Filesystem, []string, error)
	InvalidateHandle(billy.Filesystem, []byte) error

	// How many handles can be safely maintained by the handler.
	HandleLimit() int
}

// StableHandler is implemented by a Handler whose handles never need
// InvalidateHandle.
type StableHandler interface {
	StableHandles()
}

// handleToInvalidate returns the handle of a name that a RENAME or REMOVE is
// about to take away, for InvalidateHandle. A resent call names something that
// is gone already, so a StableHandler is not asked to make a handle for it.
func handleToInvalidate(h Handler, fs billy.Filesystem, path []string) []byte {
	if _, ok := h.(StableHandler); ok {
		return nil
	}
	return h.ToHandle(fs, path)
}

// UnmountNoter is an optional Handler method. The client sends the UMNT request
// of the MOUNT protocol when somebody unmounts the volume in the ordinary way.
type UnmountNoter interface {
	Unmounted(net.Conn)
}

// ParentRenameObservation is the original export handle and the scalar file ID
// obtained from a successful parent Stat before the rename interleaving window.
// Proven is false when ToFileAttribute had to synthesize a pathname hash.
type ParentRenameObservation struct {
	Handle []byte
	Fileid uint64
	Proven bool
}

// ParentObservedRenamer optionally rechecks both parent identities inside the
// filesystem's namespace admission. Generic billy filesystems use Rename.
type ParentObservedRenamer interface {
	RenameWithParentObservations(oldpath, newpath string, from, to ParentRenameObservation) error
}

// MutationPrincipalSetter is implemented by a filesystem that remembers a
// namespace mutation which finished after its RPC was answered JUKEBOX, so it
// can answer the client's resend instead of running it again. The resend
// carries a new XID, so the request is matched by its contents and, as
// defense in depth for AUTH_SYS clients, this principal (see requestPrincipal).
// Under AUTH_NONE every client shares one principal; safety must not depend on
// it. The filesystem value must be per-RPC.
type MutationPrincipalSetter interface {
	SetMutationPrincipal(principal string)
}

// LateFolderMaker is a filesystem that remembers a MKDIR which finished after
// its RPC was answered JUKEBOX. It answers true once for the request that comes
// again.
type LateFolderMaker interface {
	FolderMadeLate(name string) (bool, error)
}

// ResendProver answers what a request that comes again after a crash needs to
// know before it is called done (resend_log.go).
type ResendProver interface {
	// FileNumber is the number of the file at name, 0 if there is none.
	FileNumber(name string) uint64
	// IsFile reports that the file at name is the one with that number.
	IsFile(name string, number uint64) bool
	// IsEmptyNewSave reports that name is a save of this client that waits for
	// its first byte.
	IsEmptyNewSave(name string) bool
}

// UnixChange extends the billy `Change` interface with support for special files.
type UnixChange interface {
	billy.Change
	Mknod(path string, mode uint32, major uint32, minor uint32) error
	Mkfifo(path string, mode uint32) error
	Socket(path string) error
}

// CachingHandler represents the optional caching work that a user may wish to over-ride with
// their own implementations, but which can be otherwise provided through defaults.
type CachingHandler interface {
	// VerifierFor is a hash of a folder list: another list, another verifier.
	VerifierFor(path string, contents []fs.FileInfo) uint64

	// DirLists is where the handler keeps its folder lists. Always the same one.
	DirLists() *DirLists
}
