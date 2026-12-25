package nfscustody

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// Start gave up while the administrator prompt was open, and the user approves
// it while the failed Start is being settled. The new mount must stay.
func TestSettleFailedStartLeavesALateMountAlone(t *testing.T) {
	for _, custodian := range []bool{true, false} {
		c, _, spec := noMountController(t)
		w := &countWriter{}
		var mu sync.Mutex
		mounted := false
		row := mounttable.MountEntry{Path: spec.MountPath, Source: spec.Source, Type: "nfs", FSID: [2]int32{31, 41}}
		c.creator.Observe = func(context.Context) (mounttable.Snapshot, error) {
			mu.Lock()
			defer mu.Unlock()
			s := mounttable.Snapshot{Version: 1, BootID: "boot", Entries: []mounttable.MountEntry{}}
			if mounted {
				s.Entries = append(s.Entries, row)
			}
			return s, nil
		}
		c.started = true
		inPrompt, approve := make(chan struct{}), make(chan struct{})
		job := c.createOperation(context.Background(), func(rec mountbroker.Record) error {
			c.mu.Lock()
			c.record = &rec
			c.mu.Unlock()
			close(inPrompt)
			<-approve
			done := make(chan struct{})
			close(done)
			c.mu.Lock()
			c.commandDone, c.commandStarted = done, true
			if custodian {
				c.session = &Session{stdin: w, events: make(chan received, 2), waitDone: make(chan struct{}), gate: make(chan struct{}, 1),
					session: "0123456789abcdef0123456789abcdef", boot: "boot", operation: rec.OperationID, path: spec.MountPath, source: spec.Source, ready: true, fsid: row.FSID}
				c.session.gate <- struct{}{}
			}
			c.mu.Unlock()
			mu.Lock()
			mounted = true
			mu.Unlock()
			return nil
		})
		<-inPrompt
		c.stopObservedJob = func() { close(approve) }
		err := c.SettleFailedStart(context.Background(), 2*time.Second)
		<-job
		c.mu.Lock()
		admitting := c.session != nil && !custodian
		c.mu.Unlock()
		if err == nil || w.writes.Load() != 0 || admitting || c.Retired() {
			t.Errorf("custodian=%v: err=%v, detach commands=%d, custodian started=%v, retired=%v; want the late mount left alone",
				custodian, err, w.writes.Load(), admitting, c.Retired())
		}
	}
}
