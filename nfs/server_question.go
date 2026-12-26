package nfs

import (
	"context"
	"errors"
	"math"
	"net"
	"path"
	"syscall"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/gather"
	"github.com/lelanddutcher/juicemount/metadata"
)

// ServerQuestion returns what the first READ of a cached file has to ask the
// server: whether the path still leads to this file, and its lists of blocks.
// Nil: nothing. The READ asks before it takes a buffer, and gives its place in
// the server up meanwhile, so hundreds of files that are opened together ask
// together (path_questions.go, cache/mapping_renew.go).
//
// It grants nothing. The routes below check the path, the lists and the bytes as
// ever; they only find the answers here. It spares a small file the open and the
// size through the mount too: PrepareResidentRead can answer at once.
func (f *cachedFile) ServerQuestion(offset uint64, count uint32) func() error {
	if f == nil || f.handler == nil || f.cacheReader == nil || !f.verifiedSSDEnabled() || f.handler.testVerifiedSSD != nil ||
		count == 0 || offset > math.MaxInt64 || f.cacheIdentityConflict || f.pinGeneration != "" ||
		f.snapshotProof != nil || f.sidecarProof != nil || cacheableMetaName(path.Base(f.name)) || pin.IsOffline() ||
		f.cacheIdentity.Path != f.name || f.cacheIdentity.Inode == 0 || f.cacheIdentity.Inode != f.inode ||
		offset >= uint64(max(f.cacheIdentity.Size, 0)) || f.handler.contentRefreshPending(f.inode) {
		return nil
	}
	h, identity := f.handler, f.cacheIdentity
	binding, bound := f.cacheReader.VolumeBinding()
	b := h.cacheBinding.Load()
	if !bound || b == nil || b.paths == nil || b.session == nil || b.readProof == nil || h.cacheBackendError() != nil {
		return nil
	}
	epoch, ready := b.session.RemoteObservation()
	if !ready {
		return nil
	}
	selected := metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}
	first := int64(offset) / cache.ChunkSize
	last := min(int64(offset)+int64(count), identity.Size) - 1
	last /= cache.ChunkSize
	unproven := !b.paths.CachePathEligible(selected, identity)
	lists := f.cacheReader.MappingsNeeded(f.inode, first, last)
	if !unproven && !lists {
		return nil
	}
	if live, ok := h.store.LookupCachedFileIdentity(f.name); !ok || live != identity {
		return nil // the ordinary route has the answer to that
	}
	return func() error {
		f.startOverlappedOpen(int64(offset))
		timeout := mappingTimeout()
		var listed chan struct{}
		if lists {
			listed = make(chan struct{})
			silent := false
			go func() {
				defer close(listed)
				err := f.cacheReader.NeedMappings(f.inode, first, last, timeout)
				b.refuseIdentity(err)
				silent = noAnswerInTime(err)
			}()
			defer func() {
				// The server said nothing for the time of one question. The routes
				// below must not ask again and wait that time once more.
				if <-listed; silent {
					f.pathRefused = true
				}
			}()
		}
		if !unproven {
			return nil
		}
		_, err := b.proveForRead(context.Background(), selected, identity, epoch, timeout)
		if err == nil {
			if listed != nil {
				<-listed
			}
			f.cacheReader.DropOtherVersion(f.inode, cache.ResidentAttr{Size: identity.Size, MtimeNS: identity.MtimeNS, Valid: true})
			return nil
		}
		if errors.Is(err, syscall.EAGAIN) {
			if f.changedUnderRead() {
				return nil // P4 of readVerifiedSSD: the live file is read instead
			}
			return err
		}
		f.pathRefused = errors.Is(err, cache.ErrCacheMiss)
		return nil
	}
}

// noAnswerInTime reports that a question ended because the server said nothing:
// for the time that the caller gave it, or for the time of the connection.
func noAnswerInTime(err error) bool {
	var late net.Error
	return errors.Is(err, gather.ErrSilent) || errors.As(err, &late) && late.Timeout()
}
