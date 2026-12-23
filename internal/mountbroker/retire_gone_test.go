package mountbroker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

func TestRetireGone(t *testing.T) {
	none := func() error { return nil }
	other := mounttable.MountEntry{Path: "/Volumes/other", Source: "nas:/other", Type: "nfs", FSID: [2]int32{9, 9}}
	at := func(change func(*mounttable.MountEntry)) mounttable.Snapshot {
		e := testEntry()
		change(&e)
		return testSnapshot(other, e)
	}
	gone := testSnapshot(other)
	otherBoot := testSnapshot()
	otherBoot.BootID = "boot-b"
	for name, tc := range map[string]struct {
		lists   []mounttable.Snapshot
		err     error
		command func() error
		state   State
		want    bool
	}{
		"gone twice":            {lists: []mounttable.Snapshot{gone, gone}, want: true},
		"still there":           {lists: []mounttable.Snapshot{at(func(*mounttable.MountEntry) {}), gone}},
		"comes back":            {lists: []mounttable.Snapshot{gone, at(func(*mounttable.MountEntry) {})}},
		"path taken":            {lists: []mounttable.Snapshot{at(func(e *mounttable.MountEntry) { e.Source, e.FSID = "nas:/x", [2]int32{1, 1} }), gone}},
		"source elsewhere":      {lists: []mounttable.Snapshot{at(func(e *mounttable.MountEntry) { e.Path, e.FSID = "/Volumes/x", [2]int32{1, 1} }), gone}},
		"fsid elsewhere":        {lists: []mounttable.Snapshot{at(func(e *mounttable.MountEntry) { e.Path, e.Source = "/Volumes/x", "nas:/x" }), gone}},
		"incomplete list":       {lists: []mounttable.Snapshot{{Version: 1, BootID: "boot-a"}, gone}},
		"no list":               {lists: []mounttable.Snapshot{gone, gone}, err: errors.New("the probe hangs")},
		"another boot":          {lists: []mounttable.Snapshot{otherBoot, otherBoot}},
		"mount command runs":    {lists: []mounttable.Snapshot{gone, gone}, command: func() error { return errors.New("mount_nfs runs") }},
		"still being mounted":   {lists: []mounttable.Snapshot{gone, gone}, state: InFlight},
		"its result is unknown": {lists: []mounttable.Snapshot{gone, gone}, state: Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			c := testCreator(t)
			calls := 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				if calls++; calls == 1 {
					return testSnapshot(), nil
				}
				return testSnapshot(testEntry()), nil
			}
			result := c.Create(context.Background(), testSpec(), func() error { return nil })
			if result.State != Observed {
				t.Fatalf("fixture: %+v", result)
			}
			calls = 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				calls++
				return tc.lists[min(calls, len(tc.lists))-1], tc.err
			}
			expected := *result.Record
			if tc.state != "" {
				expected.State = tc.state
			}
			if tc.command == nil {
				tc.command = none
			}
			started := time.Now()
			err := c.RetireGone(context.Background(), expected, 20*time.Millisecond, tc.command)
			retired := readRecord(t, c).State == Retired
			if (err == nil) != tc.want || retired != tc.want {
				t.Fatalf("retired=%v err=%v after %d lists, want retired=%v", retired, err, calls, tc.want)
			}
			if tc.want && (calls != 2 || time.Since(started) < 20*time.Millisecond) {
				t.Fatalf("%d lists in %v: two lists, apart, are needed", calls, time.Since(started))
			}
		})
	}
}
