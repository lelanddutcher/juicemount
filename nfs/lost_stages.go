package nfs

import (
	"errors"
	"maps"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// STAGES THAT NOBODY OWNS.
//
// An upload writes into a hidden file (a stage) first. When the link is slow or
// dies, the call that makes the stage can end without an answer and still take
// effect afterwards. The upload begins again with another stage, and the first one
// stayed on the server. The same is true for the delete of a stage that ended
// without an answer. So such a name is looked at again until it is certain.
//
// The name is new for each stage and has this spool's number in it: whatever is
// there is this one. After a stop nobody remembers it; that is for SweepDrainStages.

// lostStageEvery is the time between two looks.
var lostStageEvery = 5 * time.Second

// lostStageFor is how long a stage has to be away until it does not come any more. It
// counts from the first look that the server answered: the link can be away for hours.
var lostStageFor = 2 * time.Minute

type lostStages struct {
	mu      sync.Mutex
	away    map[string]time.Time // by the stage's path: since when it is not there; zero: not known
	looked  time.Time            // dispatch loop only
	looking atomic.Bool
}

// stageUnsure reports that a call on a stage may have taken effect, or may still do so.
func stageUnsure(err error) bool {
	return err != nil && !errors.Is(err, os.ErrExist) && !errors.Is(err, os.ErrNotExist)
}

// stageMayStay remembers a stage whose create or delete got no answer.
func (d *Drainer) stageMayStay(stage string, err error) {
	if d == nil || !stageUnsure(err) {
		return
	}
	d.lost.mu.Lock()
	defer d.lost.mu.Unlock()
	if d.lost.away == nil {
		d.lost.away = make(map[string]time.Time)
	}
	d.lost.away[stage] = time.Time{}
}

// startLostStages looks at the remembered stages beside the uploads. Only the
// dispatch loop calls it, and only while the volume can be written.
func (d *Drainer) startLostStages(rt drainRoute) {
	d.lost.mu.Lock()
	n := len(d.lost.away)
	d.lost.mu.Unlock()
	if n == 0 || time.Since(d.lost.looked) < lostStageEvery || !d.lost.looking.CompareAndSwap(false, true) {
		return
	}
	d.lost.looked = time.Now()
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		defer d.lost.looking.Store(false)
		d.removeLostStages(rt)
	}()
}

func (d *Drainer) removeLostStages(rt drainRoute) {
	d.lost.mu.Lock()
	stages := maps.Clone(d.lost.away)
	d.lost.mu.Unlock()
	for stage, away := range stages {
		select {
		case <-d.stop:
			return
		default:
		}
		if !d.folderReady(rt, stage) {
			continue
		}
		err := d.nsUnlink(rt, stage)
		if stageUnsure(err) && !refusedForGood(err) {
			return // the server does not answer now
		}
		d.lost.mu.Lock()
		switch {
		case !errors.Is(err, os.ErrNotExist) || !away.IsZero() && time.Since(away) >= lostStageFor:
			delete(d.lost.away, stage)
		case away.IsZero():
			d.lost.away[stage] = time.Now() // it can still come
		}
		d.lost.mu.Unlock()
	}
}
