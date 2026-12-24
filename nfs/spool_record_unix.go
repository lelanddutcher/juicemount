//go:build linux || darwin

package nfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// setFileAttr is a variable for the tests, which break it.
var setFileAttr = func(f *os.File, name string, value []byte) error {
	return unix.Fsetxattr(int(f.Fd()), name, value, 0)
}

func getFileAttr(f *os.File, name string) ([]byte, error) {
	buf := make([]byte, 4096)
	for {
		n, err := unix.Fgetxattr(int(f.Fd()), name, buf)
		if errors.Is(err, unix.ERANGE) {
			size, serr := unix.Fgetxattr(int(f.Fd()), name, nil)
			if serr != nil {
				return nil, serr
			}
			buf = make([]byte, size+64)
			continue
		}
		if err != nil {
			return nil, err
		}
		return buf[:n], nil
	}
}

func removeFileAttr(f *os.File, name string) error {
	return unix.Fremovexattr(int(f.Fd()), name)
}

// attrTooLarge: the file system takes attributes, but not one of this size.
func attrTooLarge(err error) bool {
	return errors.Is(err, unix.E2BIG) || errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.ERANGE)
}
