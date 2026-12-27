//go:build linux

package openfiles

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// procTree is a /proc of our own: the volume is mount number id at /vol, and program 77 has
// descriptor 3 open for writing on file 5 of it.
func procTree(t *testing.T, id int) (mounted func(id int), fdinfo string) {
	t.Helper()
	was := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = was })
	for _, dir := range []string{"self", "77/fdinfo"} {
		if err := os.MkdirAll(filepath.Join(procRoot, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mounted = func(id int) {
		row := "20 1 0:20 / / rw - ext4 disk rw\n"
		if id != 0 {
			row += fmt.Sprintf("%d 20 0:50 / /vol rw - nfs server rw\n", id)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/mountinfo"), []byte(row), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mounted(id)
	fdinfo = filepath.Join(procRoot, "77/fdinfo/3")
	return mounted, fdinfo
}

// The volume leaves, or another one takes its place, while a walk runs. The walk has no answer.
func TestVolumeThatLeavesDuringAWalkIsNoAnswer(t *testing.T) {
	for what, after := range map[string]int{"the same mount": 40, "no mount": 0, "another mount": 41} {
		t.Run(what, func(t *testing.T) {
			mounted, fdinfo := procTree(t, 40)
			// The walk stands still here until the test writes to the pipe.
			if err := syscall.Mkfifo(fdinfo, 0o644); err != nil {
				t.Fatal(err)
			}
			go func() {
				pipe, err := os.OpenFile(fdinfo, os.O_WRONLY, 0)
				if err != nil {
					return
				}
				mounted(after)
				_, _ = pipe.WriteString("flags:\t0100000\nmnt_id:\t40\nino:\t5\n") // open for reading
				_ = pipe.Close()
			}()
			vol, err := MountedAt("/vol")
			if err != nil {
				t.Fatal(err)
			}
			look, err := Writers(vol)
			if after == 40 && (err != nil || !look.Whole) {
				t.Errorf("a walk of a volume that stayed: whole %v, %v", look.Whole, err)
			}
			if after != 40 && !errors.Is(err, ErrNoVolume) {
				t.Errorf("a walk of a volume that left has an answer: %+v, %v", look, err)
			}
		})
	}
}

// Another mount at the same place is another volume for every question.
func TestAnotherMountIsAnotherVolume(t *testing.T) {
	mounted, fdinfo := procTree(t, 40)
	if err := os.WriteFile(fdinfo, []byte("flags:\t0100001\nmnt_id:\t40\nino:\t5\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	vol, err := MountedAt("/vol")
	if err != nil {
		t.Fatal(err)
	}
	look, err := Writers(vol)
	if err != nil || len(look.Writers) != 1 {
		t.Fatalf("the program is not seen: %+v, %v", look, err)
	}
	if holds, err := Holds(vol, look.Writers[0]); err != nil || !holds {
		t.Errorf("the short question: %v, %v", holds, err)
	}
	mounted(41)
	next, err := MountedAt("/vol")
	if err != nil || next.FSID == vol.FSID {
		t.Errorf("the next mount has the number %v, as the one before (%v)", next.FSID, err)
	}
	if _, err := Writers(vol); !errors.Is(err, ErrNoVolume) {
		t.Errorf("a walk of the mount that left: %v", err)
	}
	if _, err := Holds(vol, look.Writers[0]); !errors.Is(err, ErrNoVolume) {
		t.Errorf("a short question about the mount that left: %v", err)
	}
}

// A descriptor that cannot be read is not a closed one.
func TestDescriptorThatCannotBeReadIsNotClosed(t *testing.T) {
	_, fdinfo := procTree(t, 40)
	if err := os.Mkdir(fdinfo, 0o755); err != nil { // reading it fails with EISDIR
		t.Fatal(err)
	}
	vol, err := MountedAt("/vol")
	if err != nil {
		t.Fatal(err)
	}
	look, err := Writers(vol)
	if err != nil || look.Whole || look.Missed != 1 || look.MissedErr == "" {
		t.Errorf("the walk: %+v, %v", look, err)
	}
	if holds, err := Holds(vol, Holder{PID: 77, FD: 3, File: 5}); err == nil {
		t.Errorf("the short question has an answer: %v", holds)
	}
}
