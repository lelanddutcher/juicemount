//go:build linux

package nfs

import (
	"errors"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// readBootID: the kernel makes a new one at each boot.
func readBootID() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "unknown-" + err.Error()
	}
	return strings.TrimSpace(string(b))
}

// attrMissing: there is no such attribute.
func attrMissing(err error) bool { return errors.Is(err, unix.ENODATA) }
