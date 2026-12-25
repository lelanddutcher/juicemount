package main

import (
	"testing"
	"time"
)

// shortStopLimits: a stop waits only this long for what hangs.
func shortStopLimits(t *testing.T, limit time.Duration) {
	t.Helper()
	old := stopServerTime
	t.Cleanup(func() { stopServerTime = old })
	stopServerTime = limit
}
