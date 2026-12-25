//go:build !darwin

package health

import "time"

var sleptSoFar = func() time.Duration { return 0 }

var processStart = time.Now()

var awakeSoFar = func() time.Duration { return time.Since(processStart) }
