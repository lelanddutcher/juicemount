package health

import (
	"time"

	"golang.org/x/sys/unix"
)

// sleptSoFar is how long this Mac has slept since it started: one clock goes on
// during sleep, the other stands still.
var sleptSoFar = func() time.Duration {
	return clockNow(unix.CLOCK_MONOTONIC_RAW) - clockNow(unix.CLOCK_UPTIME_RAW)
}

// awakeSoFar is how long this Mac has been awake. It stands still while the Mac
// sleeps, and goes on while macOS keeps this process from running.
var awakeSoFar = func() time.Duration { return clockNow(unix.CLOCK_UPTIME_RAW) }

func clockNow(id int32) time.Duration {
	var ts unix.Timespec
	if unix.ClockGettime(id, &ts) != nil {
		return 0
	}
	return time.Duration(ts.Nano())
}
