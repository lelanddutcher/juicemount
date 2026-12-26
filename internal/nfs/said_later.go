package nfs

import (
	"errors"
	"sync/atomic"
	"time"
)

// lastLater is when a call was last told to come again (NFS3ERR_JUKEBOX).
var lastLater atomic.Pointer[time.Time]

func noteLater(err error) {
	var s *NFSStatusError
	if errors.As(err, &s) && s.NFSStatus == NFSStatusJukebox {
		now := time.Now()
		lastLater.Store(&now)
	}
}

// SaidLater reports that a call was told to come again in the last d. macOS calls a mount
// "not responding" while a call gets that answer again and again, though the service works.
func SaidLater(d time.Duration) bool {
	last := lastLater.Load()
	return last != nil && time.Since(*last) < d
}
