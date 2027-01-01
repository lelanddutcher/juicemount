package main

import "github.com/lelanddutcher/juicemount/internal/cache/pin"

// pinRootWalker walks a pinned root where the first pin walk did
// (pinRootResultWithStore): through the FUSE mount when there is one. Paths go
// in and come out as pin store paths.
func pinRootWalker(root string, needSize func(string) bool) ([]pin.Entry, error) {
	globalMu.Lock()
	mountPath, fusePath := globalMountPath, globalFUSEPath
	globalMu.Unlock()
	entries, err := pin.WalkPinRoot(translateMountToFUSE(root, mountPath, fusePath), func(p string) bool {
		return needSize(translateFUSEToMount(p, fusePath, mountPath))
	})
	for i := range entries {
		entries[i].Path = translateFUSEToMount(entries[i].Path, fusePath, mountPath)
		entries[i].PinRoot = root
	}
	return entries, err
}
