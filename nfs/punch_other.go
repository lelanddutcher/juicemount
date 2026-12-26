//go:build !darwin && !linux

package nfs

import (
	"os"
	"syscall"
)

const seekData, seekHole = -1, -1

func punchHoleOS(*os.File, int64, int64) error { return syscall.ENOTSUP }
