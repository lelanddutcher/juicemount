package nfs

import "time"

func setRetryClock(s *Server, now func() time.Time) { s.retries.clock = now }
