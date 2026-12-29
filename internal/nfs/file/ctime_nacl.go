//go:build nacl

package file

import (
	"syscall"
	"time"
)

func statCtime(_ *syscall.Stat_t) time.Time { return time.Time{} }
