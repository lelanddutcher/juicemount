//go:build !darwin && !linux

package nfs

import (
	"fmt"
	"syscall"
)

func renameStreamNoReplace(oldPath, newPath string) error {
	return fmt.Errorf("atomic no-replace stream rename is unsupported on this platform")
}

func renameatNoReplace(dirfd int, oldName, newName string) error {
	return syscall.ENOSYS
}

func renameat2NoReplace(oldDirFD int, oldName string, newDirFD int, newName string) error {
	return syscall.ENOSYS
}
