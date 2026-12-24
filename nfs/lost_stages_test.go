package nfs

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// lateDoor is a server whose answer to the create of a stage is lost.
type lateDoor struct {
	*pubDoorClient
	creates atomic.Int32      // calls whose answer is lost
	hold    func(make func()) // when the lost create takes effect
}

func (c *lateDoor) Create(ctx context.Context, parent uint64, name string, mode, x uint16, flags uint32) (uint64, wire.Attr, error) {
	if !strings.HasPrefix(name, drainStagePrefix) || c.creates.Add(-1) < 0 {
		return c.pubDoorClient.Create(ctx, parent, name, mode, x, flags)
	}
	c.hold(func() { _, _, _ = c.pubDoorClient.Create(context.Background(), parent, name, mode, x, flags) })
	return 0, wire.Attr{}, context.DeadlineExceeded
}

func stagesIn(names []string) (n int) {
	for _, name := range names {
		if strings.HasPrefix(name, drainStagePrefix) {
			n++
		}
	}
	return n
}

func quickLostStages(t *testing.T) {
	every, long := lostStageEvery, lostStageFor
	lostStageEvery, lostStageFor = 0, 300*time.Millisecond
	t.Cleanup(func() { lostStageEvery, lostStageFor = every, long })
}

// The rule: a stage whose create ended without an answer can be there, now or later.
func TestStageThatComesWithoutAnAnswer(t *testing.T) {
	quickLostStages(t)
	for name, hold := range map[string]func(func()){
		"it was made":       func(make func()) { make() },
		"it is made later":  func(make func()) { time.AfterFunc(120*time.Millisecond, make) },
		"it was never made": func(func()) {},
	} {
		t.Run(name, func(t *testing.T) {
			f := newPubDirectFixture(t, "")
			door := &lateDoor{pubDoorClient: f.cl, hold: hold}
			door.creates.Store(1)
			src := f.eng.src.(*dSource)
			src.mu.Lock()
			src.cl = door
			src.mu.Unlock()
			inst, _ := f.drainer.instanceID()
			rt := f.drainer.nsRoute()
			if _, err := f.drainer.createDrainStageRoute(rt, "w/clip.mov", inst, 7); err == nil {
				t.Fatal("the create has an answer")
			}
			f.drainer.Start()
			time.Sleep(200 * time.Millisecond) // the late one is made
			lostStagesEnd(t, f.drainer)
			if left := f.cl.listNames("w"); stagesIn(left) > 0 {
				t.Fatalf("left on the server: %q", left)
			}
		})
	}
}

// The delete of a stage can end without an answer too. A stage of a running upload stays.
func TestStageWhoseDeleteHasNoAnswer(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root deletes in every folder")
	}
	d := &Drainer{stop: make(chan struct{}), fuseRoot: t.TempDir()}
	make := func(row int64) *drainStage {
		stage, err := d.createDrainStageRoute(drainRoute{}, filepath.Join(d.fuseRoot, "clip.mov"), testInstance, row)
		if err != nil {
			t.Fatal(err)
		}
		_ = stage.f.Close()
		return stage
	}
	runs := make(1)
	for what, mode := range map[string]os.FileMode{"no answer to the look": 0, "no answer to the delete": 0o555} {
		gone := make(2)
		_ = os.Chmod(d.fuseRoot, mode)
		gone.discard()
		_ = os.Chmod(d.fuseRoot, 0o755)
		if _, err := os.Lstat(gone.path); err != nil {
			t.Fatalf("%s: the test did not keep the stage: %v", what, err)
		}
		d.removeLostStages(drainRoute{})
		if _, err := os.Lstat(gone.path); !os.IsNotExist(err) {
			t.Errorf("%s: the stage is still there", what)
		}
	}
	if _, err := os.Lstat(runs.path); err != nil {
		t.Errorf("the stage of the running upload: %v", err)
	}
	if len(d.lost.away) > 0 {
		t.Errorf("still looked for: %v", d.lost.away)
	}
}

func lostStagesEnd(t *testing.T, d *Drainer) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		d.lost.mu.Lock()
		n := len(d.lost.away)
		d.lost.mu.Unlock()
		if n == 0 {
			return
		}
	}
	t.Fatal("the drainer still looks for the stage")
}
