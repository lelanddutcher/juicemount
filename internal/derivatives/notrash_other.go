//go:build !linux

package derivatives

import "golang.org/x/sys/unix"

// The farm runs on Linux (notrash_linux.go); elsewhere these are the plain
// operations.

func commitName(dfd int, staged, final string) error {
	return unix.Renameat(dfd, staged, dfd, final)
}

func removeName(dfd int, name string) { _ = unix.Unlinkat(dfd, name, 0) }
