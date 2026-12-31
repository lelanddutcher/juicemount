package nfs

import (
	"context"
	"io/fs"
	"syscall"
	"time"
)

// Engine is the storage boundary of package nfs (Issue #120 item 1a-1).
// FUSEEngine (engine_fuse.go) wraps the hidden FUSE mount with no change of
// behaviour; a later engine reaches JuiceFS without macFUSE. This step
// covers reads, prefetch, control messages and the mount identity.

// NodeRef identifies a remote JuiceFS node. Ino is 0 when unknown; a
// synthetic inode is refused. RelPath is relative to the volume root.
type NodeRef struct {
	Ino     uint64
	RelPath string
}

// EngineCaps describes what an engine can do.
type EngineCaps struct {
	UsesFUSE               bool // reads still touch the FUSE mount
	SupportsDirectPrefetch bool // Prefetch warms the cache with no copy here
	SupportsControlRPC     bool // Control runs over RPC, not .control
	ReadLaneWidth          int  // most reads in flight at once
	SupportsMetaRPC        bool // Stat/Lookup/ReadDir/Readlink/StatFS run over RPC, not FUSE
	SupportsWriteRPC       bool // writes, namespace mutations, and bulk control run over RPC
}

// EngineIdentity identifies the mounted volume. MountGen is the epoch.
type EngineIdentity struct {
	VolumeID  string
	SessionID uint64
	MountGen  uint64
	Dev       uint64 // st_dev of the FUSE mount; 0 without FUSE
}

// EngineAttr is a node's attributes as the engine saw them.
type EngineAttr struct {
	Ino, Dev uint64
	Mode     fs.FileMode
	Size     int64
	Mtime    time.Time
	Ctime    time.Time
}

// ControlClass picks the control channel of a JuiceMount control message.
type ControlClass uint8

const (
	ControlMeta  ControlClass = iota // shared channel: 1101-1106, in order
	ControlQuick                     // control lane (patch 0033): 1107
)

// ReadHandle is an open reader bound to one engine epoch.
type ReadHandle interface {
	Ino() uint64
	Epoch() uint64
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
	Stat(ctx context.Context) (EngineAttr, error)
	Close() error
}

// Engine: every method taking a NodeRef refuses a synthetic inode with
// EINVAL; every method answers os.ErrClosed after Close.
type Engine interface {
	Caps() EngineCaps
	Identity(ctx context.Context) (EngineIdentity, error)
	OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error)
	Prefetch(ctx context.Context, ref NodeRef, off, length int64) error
	// Control sends one control message (1101-1107) and reads until the
	// reply holds wantLen(reply) bytes; the context deadline bounds it.
	Control(ctx context.Context, class ControlClass, msg []byte, maxReply int, wantLen func([]byte) int) ([]byte, error)
	OnEpochChange(fn func(newEpoch uint64))
	Close() error
}

// checkEngineRef refuses a node that exists only locally.
func checkEngineRef(ref NodeRef) error {
	if syntheticInode(ref.Ino) {
		return syscall.EINVAL
	}
	return nil
}

// WithEngine replaces the default FUSEEngine; the caller closes e.
func WithEngine(e Engine) HandlerOption {
	return func(o *handlerOptions) { o.engine = e }
}

// Engine returns the handler's engine (nil: no FUSE path, no WithEngine).
func (h *JuiceMountHandler) Engine() Engine {
	if h == nil {
		return nil
	}
	return h.engine
}
