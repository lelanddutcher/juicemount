package chunk

import (
	"math"
	"sync/atomic"
)

// jmRatio is the part of the disk that the cache leaves free. checkLockFile raises
// it while checkFreeSpace, the eviction and the pins read it.
type jmRatio struct{ bits atomic.Uint32 }

func (r *jmRatio) Load() float32   { return math.Float32frombits(r.bits.Load()) }
func (r *jmRatio) Store(v float32) { r.bits.Store(math.Float32bits(v)) }
