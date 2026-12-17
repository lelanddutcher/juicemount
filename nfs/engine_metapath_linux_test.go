//go:build linux

package nfs

import (
	"syscall"
	"time"
)

func statMtime(st *syscall.Stat_t) time.Time { return time.Unix(st.Mtim.Unix()) }
