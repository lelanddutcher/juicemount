//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// macOS asks before it unmounts for Finder. The program that waits for room gets
// its error before the unmount begins, and a moment to close the file.
func TestTheWritesOfAnEjectedVolumeEndBeforeTheUnmount(t *testing.T) {
	m := newFullMac(t)
	oldHold, oldQuiet := ejectHold, ejectQuiet
	t.Cleanup(func() { ejectHold, ejectQuiet = oldHold, oldQuiet })
	ejectHold, ejectQuiet = 5*time.Second, 50*time.Millisecond
	answer := m.write()

	ejectAsked("/Volumes/another")
	select {
	case err := <-answer:
		t.Fatalf("the eject of another volume ended the WRITE: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	began := time.Now()
	ejectAsked(m.cfg.MountPoint)
	took := time.Since(began)
	select {
	case err := <-answer:
		if !errors.Is(err, jmnfs.ErrVolumeEnds) {
			t.Fatal(err)
		}
	default:
		t.Fatal("the unmount begins while a WRITE waits")
	}
	if took < ejectQuiet || took >= ejectHold {
		t.Fatalf("the eject was held for %v", took)
	}
	began = time.Now()
	ejectAsked(m.cfg.MountPoint)
	if took := time.Since(began); took >= ejectQuiet {
		t.Fatalf("an eject with no WRITE that waits was held for %v", took)
	}
}

// The kernel knows a mount by its number until the unmount has ended.
func TestTheKernelSaysThatTheUnmountRuns(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	old := askNFSState
	was := saidLater // a test before this one can have told a call to come again
	saidLater = func(time.Duration) bool { return false }
	t.Cleanup(func() { askNFSState, saidLater = old, was })
	e := volumeEjection{globalMountFlights}
	r := globalNFSController.Record()
	for name, c := range map[string]struct {
		change func(*mounttable.NFSState)
		err    error
		want   bool
		silent bool
	}{
		"it knows the mount":         {want: true},
		"the server does not answer": {change: func(s *mounttable.NFSState) { s.Waiting = true }, want: true, silent: true},
		"it does not know it":        {err: errors.New("no such file or directory")},
		"it has given the mount up":  {change: func(s *mounttable.NFSState) { s.Dead = true }, silent: true},
		"of another boot":            {change: func(s *mounttable.NFSState) { s.BootID = "other" }},
	} {
		askNFSState = func(_ context.Context, fsid [2]int32) (mounttable.NFSState, error) {
			s := mounttable.NFSState{Version: 1, BootID: r.BootID, FSID: fsid}
			if c.change != nil {
				c.change(&s)
			}
			return s, c.err
		}
		if known, silent := e.Kernel(); known != c.want || silent != c.silent {
			t.Errorf("%s: known %v, silent %v", name, known, silent)
		}
	}
}

var _ health.NFSEjection = volumeEjection{}
