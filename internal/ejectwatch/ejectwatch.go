// Package ejectwatch hears from macOS that somebody ejects a volume, before the
// unmount begins.
//
// Finder and diskutil unmount through DiskArbitration. It first asks every
// program that has registered for it, also about an NFS volume, and waits for the
// answers, up to about 10 s for each. umount(8), macOS' own removal of a dead
// mount, and JuiceMount's own unmounts do not go that way: nobody is asked.
package ejectwatch

import "errors"

// ErrUnsupported: this system has no DiskArbitration.
var ErrUnsupported = errors.New("ejectwatch: not on this system")
