package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// pinRootWalkerFor walks pinned roots through the FUSE mount at fusePath,
// given and returning pin store paths under mountPath. Both come from the
// start config, as the prefetcher's do. It is nil without a FUSE mount
// (JM_ENGINE=direct): walking the user-facing mount would send this process
// NFS calls to itself and keep the volume busy at eject.
func pinRootWalkerFor(mountPath, fusePath string) pin.RootWalker {
	mountPath, fusePath = strings.TrimRight(mountPath, "/"), strings.TrimRight(fusePath, "/")
	if mountPath == "" || fusePath == "" {
		return nil
	}
	return func(ctx context.Context, root string, needSize func(string) bool) ([]pin.Entry, error) {
		if root != mountPath && !strings.HasPrefix(root, mountPath+"/") {
			return nil, fmt.Errorf("pinned root %q is outside the mount %q", root, mountPath)
		}
		entries, err := pin.WalkPinRoot(ctx, fusePath+strings.TrimPrefix(root, mountPath), func(p string) bool {
			return needSize(translateFUSEToMount(p, fusePath, mountPath))
		})
		for i := range entries {
			entries[i].Path = translateFUSEToMount(entries[i].Path, fusePath, mountPath)
			entries[i].PinRoot = root
		}
		return entries, pinWalkErrToMount(err, fusePath, mountPath)
	}
}

// pinWalkErrToMount names the folders of a walk error by their user-facing
// paths; /cache-status shows the text.
func pinWalkErrToMount(err error, fusePath, mountPath string) error {
	if err == nil || fusePath == "" || mountPath == "" || errors.Is(err, fs.ErrNotExist) || errors.Is(err, context.Canceled) {
		return err
	}
	rebase := func(s string) string { return strings.ReplaceAll(s, fusePath, mountPath) }
	var werr *pin.WalkError
	if !errors.As(err, &werr) {
		return errors.New(rebase(err.Error()))
	}
	out := &pin.WalkError{Root: rebase(werr.Root), Count: werr.Count, First: errors.New(rebase(werr.First.Error()))}
	for _, p := range werr.Failed {
		out.Failed = append(out.Failed, rebase(p))
	}
	return out
}
