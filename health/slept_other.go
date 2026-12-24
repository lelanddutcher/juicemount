//go:build !darwin

package health

import "time"

var sleptSoFar = func() time.Duration { return 0 }
