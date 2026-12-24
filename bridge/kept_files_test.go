//go:build !serviceclient

package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

func askMountStatus(t *testing.T) mountStatus {
	t.Helper()
	r := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "mount-status"})
	var got mountStatus
	if err := json.Unmarshal([]byte(r.Text), &got); r.Error != "" || err != nil {
		t.Fatalf("%+v %v", r, err)
	}
	return got
}

func markKeptSeen(t *testing.T, folder string) {
	t.Helper()
	r := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "kept-files-seen", Strings: []string{folder}})
	if r.Error != "" || r.Int != 1 {
		t.Fatalf("%+v", r)
	}
}

// The user hears once about files that moved out of the mount folder: also
// after a crash in the middle and after a restart of the service, and with what
// is in the folder now.
func TestKeptFilesAreToldOnce(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(map[bool]string{false: "noted", true: "the note cannot be written"}[broken], func(t *testing.T) {
			servingDesiredFixture(t)
			if broken {
				old := publishServingLeaf
				publishServingLeaf = func(appisolation.Scope, string, []byte) error { return errors.New("disk full") }
				t.Cleanup(func() { publishServingLeaf = old; keptFilesUnsaved = nil })
			}
			home := t.TempDir()
			first, second, empty := filepath.Join(home, "1"), filepath.Join(home, "2"), filepath.Join(home, "3")
			for _, dir := range []string{first, second, empty} {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				announceKeptFiles(dir) // before anything moves
			}
			if got := askMountStatus(t); len(got.Kept) != 0 {
				t.Fatalf("nothing has moved yet: %+v", got)
			}
			for _, name := range []string{"a", "b", "c", "d", "e", "f", ".DS_Store", "._a"} {
				if err := os.WriteFile(filepath.Join(first, name), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(second, "x"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			got := askMountStatus(t).Kept
			if len(got) != 2 || got[0].Folder != first || got[0].Count != 6 || !slices.Equal(got[0].Names, []string{"a", "b", "c", "d", "e"}) || got[1].Count != 1 {
				t.Fatalf("%+v", got)
			}
			markKeptSeen(t, first)
			if got := askMountStatus(t).Kept; len(got) != 1 || got[0].Folder != second {
				t.Fatalf("after the first was seen: %+v", got)
			}
			markKeptSeen(t, second)
			markKeptSeen(t, second)
			if got := askMountStatus(t).Kept; len(got) != 0 {
				t.Fatalf("told again: %+v", got)
			}
			if _, err := os.Stat(filepath.Join(first, "a")); err != nil {
				t.Fatal("the files must stay")
			}
		})
	}
}

// The folder opens when the person quits after "Stop everything", and at no other
// moment: a copy that still runs must not go on to the Mac's own disk.
func TestTheFolderOpensOnlyAtAQuitAfterAStop(t *testing.T) {
	m := newSimMac(t)
	released := 0
	releaseMountFolder = func(string) error { released++; return nil }
	step := func(name string, want int, do func()) {
		t.Helper()
		released = 0
		do()
		if released != want {
			t.Fatalf("%s: opened %d times, want %d", name, released, want)
		}
	}
	call := func(method string, ints ...int) func() {
		return func() {
			t.Helper()
			if r := m.call(method, ints...); r.Int != 1 {
				t.Fatalf("%s: %+v %+v", method, r, lastShutdownOutcome())
			}
		}
	}
	m.launch()
	step("while the volume is on", 0, releaseFolderAfterStoppedQuit)
	step("Quit", 0, call("quit", 0))
	m.launch()
	step("Stop everything", 0, call("shutdown-forced"))
	step("an update after the Stop", 0, func() { shutdownServerFor(stopByQuit, true) })
	mine := m.mounts
	m.mounts = append(m.mounts, mounttable.MountEntry{Path: m.cfg.MountPoint, Source: "other", Type: "smbfs", FSID: [2]int32{7, 7}})
	step("below another mount", 0, releaseFolderAfterStoppedQuit)
	m.mounts = mine
	step("Quit after the Stop", 1, call("quit", 0))
	m.start()
	step("Quit after a new Start", 0, call("quit", 0))
	m.launch()
	step("Stop mount", 0, call("stop-mount"))
	step("Quit after Stop mount", 0, call("quit", 0))
}
