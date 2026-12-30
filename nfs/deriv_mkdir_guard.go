package nfs

import (
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// deriv_mkdir_guard.go — client-side enforcement of the proxy's FILES_ONLY rule
// for the shared derivative tree (internal/respproxy/server_rules.go).
//
// WHY THIS EXISTS (FARM-2 / 26zq). The farm keeps its files flat inside
// /.juicemount/derivatives/<asset>/ and replaces/removes them by name, so the
// RESP proxy refuses any Mac principal creating a subfolder inside an <asset>
// directory or moving directories into/out of the derivative tree (FILES_ONLY).
// Without a matching client guard on the Mac NFS handler, spooled MKDIR
// (spooled_mkdir.go) and offline/local renames accepted the directory locally
// into the mirror and pending_dirs, answered OK to the Mac, and then looped
// retrying against the proxy's refusal every 5 minutes forever.
//
// THE RULE (mirrors internal/respproxy/server_rules.go derivativeFolders):
//   - /.juicemount, /.juicemount/derivatives, and /.juicemount/derivatives/<asset>
//     MAY be created by mkdir (clients create them when first writing a
//     derivative for an asset).
//   - Any directory below /.juicemount/derivatives/<asset>/ (depth >= 4) is
//     refused at once with EACCES — online and offline, FUSE and direct engines,
//     spooled and synchronous mkdir.
//   - Directory renames that place a directory below /.juicemount/derivatives/<asset>/,
//     move an external directory into /.juicemount/derivatives/<asset>, replace
//     /.juicemount or /.juicemount/derivatives, or move /.juicemount,
//     /.juicemount/derivatives, or an <asset> directory out of the derivative
//     tree are refused at once with EACCES. Renaming an <asset> directory within
//     /.juicemount/derivatives/ and moving regular files anywhere in/out/within
//     the tree remain allowed.

type derivTreeKind int

const (
	derivPathOutside     derivTreeKind = iota
	derivPathSystem                    // .juicemount
	derivPathRoot                      // .juicemount/derivatives
	derivPathAsset                     // .juicemount/derivatives/<asset>
	derivPathInsideAsset               // .juicemount/derivatives/<asset>/<sub...>
)

func classifyDerivPath(p string) derivTreeKind {
	clean := strings.TrimPrefix(path.Clean("/"+p), "/")
	if clean == "" {
		return derivPathOutside
	}
	parts := strings.Split(clean, "/")
	if parts[0] != ".juicemount" {
		return derivPathOutside
	}
	if len(parts) == 1 {
		return derivPathSystem
	}
	if parts[1] != "derivatives" {
		return derivPathOutside
	}
	switch len(parts) {
	case 2:
		return derivPathRoot
	case 3:
		return derivPathAsset
	default:
		return derivPathInsideAsset
	}
}

// derivativeMkdirRefusal refuses mkdir below /.juicemount/derivatives/<asset>/.
func derivativeMkdirRefusal(dirname string) error {
	if classifyDerivPath(dirname) == derivPathInsideAsset {
		return &os.PathError{Op: "mkdir", Path: dirname, Err: syscall.EACCES}
	}
	return nil
}

// derivativeDirRenameForbidden reports whether moving a directory from oldpath
// to newpath violates the proxy's FILES_ONLY derivative-tree rule.
func derivativeDirRenameForbidden(oldpath, newpath string) bool {
	cleanOld := strings.TrimPrefix(path.Clean("/"+oldpath), "/")
	cleanNew := strings.TrimPrefix(path.Clean("/"+newpath), "/")
	if cleanOld == cleanNew {
		return false
	}
	oldKind := classifyDerivPath(cleanOld)
	newKind := classifyDerivPath(cleanNew)
	switch newKind {
	case derivPathSystem, derivPathRoot, derivPathInsideAsset:
		return true
	case derivPathAsset:
		return oldKind != derivPathAsset
	default: // derivPathOutside
		return oldKind == derivPathSystem || oldKind == derivPathRoot || oldKind == derivPathAsset
	}
}

// derivativeDirRenameRefusal returns an EACCES LinkError when renaming a
// directory from oldpath to newpath is forbidden by the derivative-tree rule.
func derivativeDirRenameRefusal(oldpath, newpath string) error {
	if derivativeDirRenameForbidden(oldpath, newpath) {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
	}
	return nil
}

// isDirForDerivRenameGuard reports whether oldpath is a directory, checking the
// spool (pending dirs / pending files) and mirror first and only probing the
// backing engine (FUSE or direct) when online and unmirrored.
func (h *JuiceMountHandler) isDirForDerivRenameGuard(oldpath string, offline bool) bool {
	oldpath = strings.TrimPrefix(path.Clean("/"+oldpath), "/")
	if oldpath == "" {
		return false
	}
	if spool := h.spool.Load(); spool != nil {
		if _, ok := spool.pendingDir(oldpath); ok {
			return true
		}
		if spool.HasPending(oldpath) {
			return false
		}
	}
	if e := h.store.LookupByPath(oldpath); e != nil {
		return e.IsDir
	}
	if offline {
		return false
	}
	if fi, err, ok := h.lstatErrRel(metrics.FUSESrcForeground, oldpath, fuseStatTimeout()); ok && err == nil && fi != nil {
		return fi.IsDir()
	}
	return false
}
