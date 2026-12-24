package nfs

import (
	"context"
	"os"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func onGetAttr(ctx context.Context, w *response, userHandle Handler) error {
	handle, err := xdr.ReadOpaque(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	fs, path, err := userHandle.FromHandle(handle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}

	fullPath := fs.Join(path...)
	info, err := fs.Lstat(fullPath)
	for try := 0; err != nil && os.IsNotExist(err) && try < resolveTries; try++ {
		// Another client renamed it since the handle was resolved.
		now, moved, rerr := resolveAgain(userHandle, handle, path)
		if rerr != nil {
			return &NFSStatusError{NFSStatusStale, rerr}
		}
		if !moved {
			break
		}
		path, fullPath = now, fs.Join(now...)
		info, err = fs.Lstat(fullPath)
	}
	if err != nil {
		// [JM6 tier-1.7] Offline fail-fast: distinguish "media not
		// available offline" from "file doesn't exist." Returning
		// NFSStatusNoEnt would cause the macOS NFS client to invalidate
		// its file handle cache for this path — after recovery the
		// file wouldn't reappear in Finder without a remount.
		// NFSStatusNXIO preserves the handle cache while still
		// surfacing the failure to apps.
		if pin.IsOfflineNotAvailable(err) {
			return &NFSStatusError{NFSStatusNXIO, err}
		}
		if os.IsNotExist(err) {
			return &NFSStatusError{NFSStatusNoEnt, err}
		}
		return &NFSStatusError{NFSStatusIO, err}
	}

	// [JM5] Fast path: if the underlying FileInfo has pre-serialized XDR
	// bytes (from our metadata cache), skip XDR marshaling entirely.
	// This eliminates reflection-based encoding on the hottest NFS path.
	if fi, ok := info.(*metadata.FileInfo); ok && !fi.Renumbered() {
		if entry := fi.Entry(); entry != nil {
			if cached := entry.CachedGetAttr(); cached != nil {
				if err := w.Write(cached); err != nil {
					return &NFSStatusError{NFSStatusServerFault, err}
				}
				return nil
			}
		}
	}

	// Slow path: compute FileAttribute and encode via XDR.
	attr := ToFileAttribute(info, fullPath)

	// [JM5] Use pooled buffer instead of allocating a new one.
	writer := getResponseBuffer()
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := xdr.Write(writer, attr); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	bodyBytes := make([]byte, writer.Len())
	copy(bodyBytes, writer.Bytes())
	putResponseBuffer(writer)

	// Cache the pre-serialized bytes on the Entry for next time. Skip under
	// SQLite serve (review fix, LOW): each serve accessor returns a FRESH
	// throwaway Entry, so caching on it is marshaled-then-discarded work with
	// no next-time hit. No new lock, no correctness change.
	if !metadata.ServeFromSQLite() {
		if fi, ok := info.(*metadata.FileInfo); ok && !fi.Renumbered() {
			if entry := fi.Entry(); entry != nil {
				entry.CacheGetAttr(bodyBytes)
			}
		}
	}

	if err := w.Write(bodyBytes); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}
