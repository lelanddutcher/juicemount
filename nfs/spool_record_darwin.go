//go:build darwin

package nfs

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// readBootID: the UUID of this boot session, or the time of the boot.
func readBootID() string {
	if id, err := unix.Sysctl("kern.bootsessionuuid"); err == nil && id != "" {
		return id
	}
	if tv, err := unix.SysctlTimeval("kern.boottime"); err == nil {
		return fmt.Sprintf("boot-%d-%d", tv.Sec, tv.Usec)
	}
	return "unknown"
}

// attrMissing: there is no such attribute.
func attrMissing(err error) bool { return errors.Is(err, unix.ENOATTR) }
