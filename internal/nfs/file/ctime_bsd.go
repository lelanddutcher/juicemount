//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package file

import (
	"syscall"
	"time"
)

func statCtime(s *syscall.Stat_t) time.Time {
	if s.Ctimespec.Sec == 0 && s.Ctimespec.Nsec == 0 {
		return time.Time{}
	}
	return time.Unix(int64(s.Ctimespec.Sec), int64(s.Ctimespec.Nsec))
}
