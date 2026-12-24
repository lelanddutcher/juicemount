package main

import (
	"testing"
	"time"
)

// shortStopLimits: a stop waits only this long for what hangs.
func shortStopLimits(t *testing.T, limit time.Duration) {
	t.Helper()
	old := []*time.Duration{&stopServerTime, &engineCallsLook, &engineCallsTime, &engineUploadTime, &engineAfterEnd}
	for _, v := range old {
		was := *v
		t.Cleanup(func() { *v = was })
		*v = limit
	}
	serverAnswers(t)
}
