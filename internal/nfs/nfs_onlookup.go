package nfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// LookupAlias binds an original stored name, handle and local attributes in one
// lookup-only resolution. It avoids the ordinary ToHandle synthetic/FUSE fallback
// if the candidate disappears after enumeration. Mutations never use this API.
type LookupAlias struct {
	Name   string
	Handle []byte
	Info   os.FileInfo
}

// NameDoubter is implemented by a filesystem whose cache-only stat can fail to
// find a name because a change of it is in work or failed. NameInDoubt returns
// that reason, or nil.
type NameDoubter interface {
	NameInDoubt(path string) error
}

// NameFollower is implemented by a filesystem that can say where a name is now, when the
// client knows its folder by a name that another client has changed. "" is: not known.
type NameFollower interface {
	FollowedName(path string) string
}

// LookupObserver is implemented by a filesystem that wants to know which names
// a client was told exist.
type LookupObserver interface {
	LookupFound(path string)
}

type lookupAliasResolver interface {
	ResolveLookupAlias(parent, name string) (*LookupAlias, error)
}

// FolderRefresher is implemented by a filesystem whose list of a folder can be
// behind a change that it knows of. FolderChanged has the folder dir read, and
// can wait for that.
type FolderRefresher interface {
	FolderChanged(dir string)
}

// nameHolder is optionally implemented by a filesystem whose files can be out of
// reach for a moment. HeldName returns why a file that exists cannot be looked
// up now, and nil for any other name: "no such file" would be wrong for it.
type nameHolder interface {
	HeldName(path string) error
}

func unicodeLookupName(name string) bool {
	return utf8.ValidString(name) && strings.IndexFunc(name, func(r rune) bool { return r > 127 }) >= 0 &&
		!strings.ContainsAny(name, "/\x00") && name != "." && name != ".."
}

func lookupAliasResponse(alias *LookupAlias, dirPath []string, fs billy.Filesystem) ([]byte, error) {
	writer := new(bytes.Buffer)
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return nil, err
	}
	if err := xdr.Write(writer, alias.Handle); err != nil {
		return nil, err
	}
	if err := WritePostOpAttrs(writer, ToFileAttribute(alias.Info, fs.Join(append(append([]string(nil), dirPath...), alias.Name)...))); err != nil {
		return nil, err
	}
	// Parent attrs are optional. Do not turn an alias response into a FUSE
	// lookup when the parent has left the local cache.
	var parentAttrs *FileAttribute
	if cs, ok := fs.(cacheStater); ok {
		if info, found := cs.StatCacheOnly(fs.Join(dirPath...)); found && info != nil {
			parentAttrs = ToFileAttribute(info, fs.Join(dirPath...))
		}
	}
	if err := WritePostOpAttrs(writer, parentAttrs); err != nil {
		return nil, err
	}
	return writer.Bytes(), nil
}

func lookupSuccessResponse(handle []byte, entPath, dirPath []string, fs billy.Filesystem) ([]byte, error) {
	writer := bytes.NewBuffer([]byte{})
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return nil, err
	}
	if err := xdr.Write(writer, handle); err != nil {
		return nil, err
	}
	if err := WritePostOpAttrs(writer, tryStat(fs, entPath)); err != nil {
		return nil, err
	}
	if err := WritePostOpAttrs(writer, tryStat(fs, dirPath)); err != nil {
		return nil, err
	}
	return writer.Bytes(), nil
}

func onLookup(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = opAttrErrorFormatter
	obj := DirOpArg{}
	err := xdr.Read(w.req.Body, &obj)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	for try := 0; ; try++ {
		var in []string // the folder's path, as this try resolved it
		err := lookupIn(w, userHandle, obj, &in)
		var status *NFSStatusError
		if err == nil || w.responded || try == resolveTries || !errors.As(err, &status) ||
			(status.NFSStatus != NFSStatusNoEnt && status.NFSStatus != NFSStatusNotDir) {
			return err
		}
		// "No such file" in a folder that another client renamed meanwhile says
		// nothing about the file.
		if _, moved, rerr := resolveAgain(userHandle, obj.Handle, in); rerr != nil {
			return &NFSStatusError{NFSStatusStale, rerr}
		} else if !moved {
			return err
		}
	}
}

func lookupIn(w *response, userHandle Handler, obj DirOpArg, in *[]string) error {
	fs, p, err := userHandle.FromHandle(obj.Handle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}
	*in = p
	// A FUSE-stat TIMEOUT verifying the parent dir must NOT fail the lookup.
	// `p` is a directory by construction (the client holds its handle and is
	// looking up a child in it); under heavy copy load this sanity Lstat can
	// fall through to a contended FUSE mount (parent LRU-evicted mid-large-copy)
	// and exceed the 2s bound. Returning NotDir wrapping ErrFUSETimeout makes
	// the RPC layer reply NFS3ERR_JUKEBOX (conn.go), so the client RETRIES the
	// LOOKUP; during a sustained slow spell those retries storm and accumulate
	// past the ~40s soft-mount timeout → "error 100060" aborts the copy
	// (2026-06-14: a LOOKUP storm of +22k retries was the observed stall). On an
	// ambiguous timeout, skip the check and proceed to the child Lstat below
	// (which resolves from cache, or returns NoEnt so a CREATE can proceed).
	// OFFLINE the same applies: this FUSE Lstat returns ErrOfflineNotAvailable,
	// which must NOT fail the lookup — the parent is a dir by construction and
	// the child resolves from the cache below. Treating it as NotDir aborted an
	// offline copy with "device disappeared" (2026-06-14, offline-ingest).
	dirInfo, err := fs.Lstat(fs.Join(p...))
	if err != nil {
		if !errors.Is(err, ErrFUSETimeout) && !pin.IsOfflineNotAvailable(err) {
			if !os.IsNotExist(err) {
				return nfsStatusErrorFrom(err)
			}
			return &NFSStatusError{NFSStatusNotDir, err}
		}
	} else if !dirInfo.IsDir() {
		return &NFSStatusError{NFSStatusNotDir, err}
	}

	// Special cases for "." and ".."
	if bytes.Equal(obj.Filename, []byte(".")) {
		resp, err := lookupSuccessResponse(obj.Handle, p, p, fs)
		if err != nil {
			return &NFSStatusError{NFSStatusServerFault, err}
		}
		if err := w.Write(resp); err != nil {
			return &NFSStatusError{NFSStatusServerFault, err}
		}
		return nil
	}
	if bytes.Equal(obj.Filename, []byte("..")) {
		if len(p) == 0 {
			return &NFSStatusError{NFSStatusAccess, os.ErrPermission}
		}
		pPath := p[0 : len(p)-1]
		pHandle := userHandle.ToHandle(fs, pPath)
		resp, err := lookupSuccessResponse(pHandle, pPath, p, fs)
		if err != nil {
			return &NFSStatusError{NFSStatusServerFault, err}
		}
		if err := w.Write(resp); err != nil {
			return &NFSStatusError{NFSStatusServerFault, err}
		}
		return nil
	}

	reqPath := append(p, string(obj.Filename))
	// Resolve the child from the metadata cache with NO FUSE round-trip — BOTH
	// online AND offline. A cache MISS returns NoEnt: for a copy that's a
	// brand-new name the client is about to CREATE, and the cache mirrors the
	// full backend tree (the same completeness offline-navigation relies on).
	//
	// OFFLINE this is critical: the kernel does a LOOKUP before EVERY
	// CREATE/MKDIR, and the old offline path took a FUSE Lstat that returns
	// ErrOfflineNotAvailable → NXIO, which aborted an offline copy with Finder
	// "the device disappeared" (2026-06-14, offline-ingest sprint). Returning
	// NoEnt instead lets the create proceed (into the spool / cache). This does
	// NOT invalidate live handles: a file the kernel holds a handle for was
	// looked up before, so it's in the cache → a cache HIT here → resolves
	// fine. Data-unavailability offline is enforced at the READ layer
	// (cachedFile.ReadAt → NXIO), where it belongs — not at lookup. Online this
	// also avoided an 800ms FUSE Lstat per new file (deep-tree "error 100060").
	// Filesystems without the cache-only stat keep the FUSE-Lstat path (offline
	// cache-miss → NXIO via the handle-preservation branch below).
	// WAVE 0: record the LOOKUP resolve outcome (hit vs noent). QA-35-safe —
	// a single atomic increment on the existing cache-only resolve, no extra
	// FUSE syscall (StatCacheOnly is the RAM path; the Lstat fallback below is
	// only for filesystems without the cache-only stat).
	if cs, ok := fs.(cacheStater); ok {
		_, found := cs.StatCacheOnly(fs.Join(reqPath...))
		if follower, ok := fs.(NameFollower); ok && !found {
			if to := follower.FollowedName(fs.Join(reqPath...)); to != "" {
				reqPath, found = strings.Split(to, "/"), true
			}
		}
		if !found {
			// The folder can have a change that is known and not read yet. NOENT
			// stays in the client for as long as the folder looks unchanged.
			// Look again in every case: during the wait another program of this
			// Mac can have made the file, also when the folder was not read.
			if fr, ok := fs.(FolderRefresher); ok {
				fr.FolderChanged(fs.Join(p...))
				_, found = cs.StatCacheOnly(fs.Join(reqPath...))
				if follower, ok := fs.(NameFollower); ok && !found {
					if to := follower.FollowedName(fs.Join(reqPath...)); to != "" {
						reqPath, found = strings.Split(to, "/"), true
					}
				}
			}
		}
		if !found {
			// "Not known" is not "not there" while an operation holds the name.
			// A client that is told NOENT here creates the file anew.
			if doubter, ok := fs.(NameDoubter); ok {
				if err := doubter.NameInDoubt(fs.Join(reqPath...)); err != nil {
					return nfsStatusErrorFrom(err)
				}
			}
			if resolver, ok := fs.(lookupAliasResolver); ok && unicodeLookupName(string(obj.Filename)) {
				alias, resolveErr := resolver.ResolveLookupAlias(fs.Join(p...), string(obj.Filename))
				if resolveErr != nil && !errors.Is(resolveErr, os.ErrNotExist) {
					return nfsStatusErrorFrom(resolveErr)
				}
				if resolveErr == nil && alias != nil && alias.Name != "" && alias.Name != "." && alias.Name != ".." && utf8.ValidString(alias.Name) && !strings.ContainsAny(alias.Name, "/\x00") && len(alias.Handle) != 0 && alias.Info != nil {
					resp, err := lookupAliasResponse(alias, p, fs)
					if err != nil {
						return &NFSStatusError{NFSStatusServerFault, err}
					}
					metrics.Default().IncLookupHit()
					if err := w.Write(resp); err != nil {
						return &NFSStatusError{NFSStatusServerFault, err}
					}
					return nil
				}
			}
			if holder, ok := fs.(nameHolder); ok {
				if err := holder.HeldName(fs.Join(reqPath...)); err != nil {
					return nfsStatusErrorFrom(err)
				}
			}
			metrics.Default().IncLookupNoent()
			return &NFSStatusError{NFSStatusNoEnt, os.ErrNotExist}
		}
		if observer, ok := fs.(LookupObserver); ok {
			observer.LookupFound(fs.Join(reqPath...))
		}
		metrics.Default().IncLookupHit()
	} else if _, err = fs.Lstat(fs.Join(reqPath...)); err != nil {
		metrics.Default().IncLookupNoent()
		if pin.IsOfflineNotAvailable(err) {
			return &NFSStatusError{NFSStatusNXIO, err}
		}
		return &NFSStatusError{NFSStatusNoEnt, os.ErrNotExist}
	} else {
		metrics.Default().IncLookupHit()
	}

	newHandle := userHandle.ToHandle(fs, reqPath)
	if len(newHandle) == 0 { // gone since the check above
		return &NFSStatusError{NFSStatusNoEnt, os.ErrNotExist}
	}
	resp, err := lookupSuccessResponse(newHandle, reqPath, p, fs)
	if err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := w.Write(resp); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}
