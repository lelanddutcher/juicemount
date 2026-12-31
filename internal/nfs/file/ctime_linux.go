//go:build linux || solaris

package file

import (
	"syscall"
	"time"
)

func statCtime(s *syscall.Stat_t) time.Time {
	if s.Ctim.Sec <= 0 && s.Ctim.Nsec <= 0 {
		return time.Time{}
	}
	return time.Unix(int64(s.Ctim.Sec), int64(s.Ctim.Nsec))
}
