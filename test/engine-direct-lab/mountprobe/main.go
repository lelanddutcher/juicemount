//go:build linux

// Command mountprobe stands in for juicemount-mount-probe on Linux, so that the
// lab's fuse arm can run the app's own FUSE manager (health.FUSEManager) and
// mount with the arguments the app itself builds.
//
// The app's helper reads the mount table and holds the mount's root through
// macOS calls. This one answers the same two protocols from /proc and umount2:
//
//	mountprobe                                    the mount table, one JSON object
//	mountprobe --fuse-custodian-capability        "available"
//	mountprobe --fuse-custodian ROOT CHILD PARENT SOURCE SESSION
//
// A JuiceFS FUSE mount is reported as type "macfuse", the only type the app
// accepts as its own. Nothing outside the lab may use this program: it cannot
// prove who owns a mount, which is the real helper's purpose.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/fusecustody"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

func main() {
	args := os.Args[1:]
	switch {
	case len(args) == 0:
		snap, err := snapshot()
		if err != nil {
			fmt.Fprintln(os.Stderr, "mountprobe:", err)
			os.Exit(1)
		}
		_ = json.NewEncoder(os.Stdout).Encode(snap)
	case args[0] == "--fuse-custodian-capability":
		emit(fusecustody.Event{Version: 1, State: "available"})
	case args[0] == "--fuse-custodian" && len(args) == 6:
		custodian(args[1], args[5])
	default:
		fmt.Fprintln(os.Stderr, "mountprobe: unsupported arguments")
		os.Exit(64)
	}
}

func emit(e fusecustody.Event) { _ = json.NewEncoder(os.Stdout).Encode(e) }

func snapshot() (mounttable.Snapshot, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return mounttable.Snapshot{}, err
	}
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return mounttable.Snapshot{}, err
	}
	s := mounttable.Snapshot{Version: 1, BootID: strings.TrimSpace(string(boot)), Entries: []mounttable.MountEntry{}}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		// ID PARENT MAJOR:MINOR ROOT PATH OPTIONS [TAGS...] - TYPE SOURCE SUPEROPTIONS
		left, right, ok := strings.Cut(line, " - ")
		l, r := strings.Fields(left), strings.Fields(right)
		if !ok || len(l) < 5 || len(r) < 2 {
			return s, fmt.Errorf("mountinfo line %q", line)
		}
		major, minor, _ := strings.Cut(l[2], ":")
		ma, _ := strconv.Atoi(major)
		mi, _ := strconv.Atoi(minor)
		kind := r[0]
		if kind == "fuse.juicefs" {
			kind = "macfuse"
		}
		s.Entries = append(s.Entries, mounttable.MountEntry{
			Path: l[4], Source: r[1], Type: kind, FSID: [2]int32{int32(ma + 1), int32(mi + 1)},
		})
	}
	return s, nil
}

// custodian holds the mount's root open and detaches it when the app asks.
func custodian(root, session string) {
	refuse := func(err error) {
		fmt.Fprintln(os.Stderr, "mountprobe: custodian:", err)
		emit(fusecustody.Event{Version: 1, Session: session, State: "admission_refused"})
		os.Exit(78)
	}
	snap, err := snapshot()
	if err != nil {
		refuse(err)
	}
	var fsid [2]int32
	for _, e := range snap.Entries {
		if e.Path == root && e.Type == "macfuse" {
			fsid = e.FSID
		}
	}
	raw, err := os.ReadFile(root + "/.config")
	if err != nil {
		refuse(err)
	}
	var cfg struct{ Format struct{ UUID string } }
	if err := json.Unmarshal(raw, &cfg); err != nil || fsid == [2]int32{} {
		refuse(fmt.Errorf("not a JuiceFS root (%v)", err))
	}
	readOnly := false
	emit(fusecustody.Event{Version: 1, Session: session, State: "root_admitted", UUID: cfg.Format.UUID, ReadOnly: &readOnly, FSID: fsid})
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		var req struct {
			ID uint64 `json:"id"`
			Op string `json:"op"`
		}
		if json.Unmarshal(in.Bytes(), &req) != nil {
			break
		}
		state := "command_refused"
		switch req.Op {
		case "detach":
			state = "detached_child_join_required"
			if err := syscall.Unmount(root, syscall.MNT_DETACH); err != nil {
				state = "retained_retry"
			}
		case "release":
			state = "released"
		}
		emit(fusecustody.Event{Version: 1, Session: session, ID: req.ID, State: state})
		if state == "released" {
			return
		}
	}
	for { // the app went away: keep custody, as the real helper does
		time.Sleep(time.Hour)
	}
}
