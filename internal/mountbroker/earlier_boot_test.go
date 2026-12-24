package mountbroker

import (
	"context"
	"errors"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

func TestRetireEarlierBoot(t *testing.T) {
	later := testSnapshot()
	later.BootID = "boot-b"
	for name, tc := range map[string]struct {
		now     mounttable.Snapshot
		err     error
		unknown bool // the mount command never reported
		want    bool
	}{
		"earlier boot":                       {now: later, want: true},
		"earlier boot, mount never reported": {now: later, unknown: true, want: true},
		"this boot":                          {now: testSnapshot()},
		"no list":                            {now: later, err: errors.New("the probe hangs")},
		"incomplete list":                    {now: mounttable.Snapshot{Version: 1, BootID: "boot-b"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := testCreator(t)
			calls := 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				if calls++; calls == 1 || tc.unknown {
					return testSnapshot(), nil
				}
				return testSnapshot(testEntry()), nil
			}
			c.Create(context.Background(), testSpec(), func() error { return nil })
			if state := readRecord(t, c).State; state == Retired {
				t.Fatalf("fixture: %s", state)
			}
			c.Observe = func(context.Context) (mounttable.Snapshot, error) { return tc.now, tc.err }
			err := c.RetireEarlierBoot(context.Background(), testSpec().MountPath)
			if retired := readRecord(t, c).State == Retired; retired != tc.want || (err == nil) != tc.want {
				t.Fatalf("retired=%v err=%v, want %v", retired, err, tc.want)
			}
		})
	}
	c := testCreator(t)
	c.Observe = func(context.Context) (mounttable.Snapshot, error) { return later, nil }
	if err := c.RetireEarlierBoot(context.Background(), testSpec().MountPath); err != nil {
		t.Fatalf("no record: %v", err)
	}
}
