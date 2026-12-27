package nfs

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The states that the rules of two changes make together, and everything that can happen
// in each of them. In the end the server has every version that somebody saved last, each
// once, this Mac shows the same names, and nothing waits.

var newerTheirs = patternedPayload(6600, 11)

// savedState is a save of /d/x that waits, in one of the states.
type savedState struct {
	prepare func(a *offlineApp) // the uploads are held in the end
	mine    []byte              // what the waiting save has
	offline bool                // the state exists only without a link
	// want is what the server has when nothing else happens, and what it has after each of
	// the other things (nil: as when nothing else happens).
	want map[string]map[string][]byte
}

// cp writes over a file in place, as cp does.
func cpOver(name string, body []byte) moveStep {
	return moveStep{"cp over " + name, func(a *offlineApp) bool {
		st, fh := a.c.lookup("/" + name)
		return st == stOK && a.c.cut(fh) && a.c.fill(fh, body)
	}}
}

func TestEachStateAndWhatHappensInIt(t *testing.T) {
	type files = map[string][]byte
	const copied = "d/x (conflict)"
	states := map[string]savedState{
		// A teammate's version that nobody here has read has the name. The save goes
		// beside it, in place of this Mac's copy from before.
		"conflict copy": {
			prepare: func(a *offlineApp) {
				a.uploads(false)
				a.steps(cpOver("d/x", teamMine))
				a.teammate("d/x", teamTheirs)
				a.uploads(true)
				untilTrue(a.t, "the first copy is there", func() bool { a.send(); return a.waiting() == 0 && len(a.conflictCopies("d/x")) == 1 })
				a.uploads(false)
				a.steps(cpOver("d/x", teamAgain))
			},
			want: map[string]files{
				"nothing":           {"d/x": teamTheirs, copied: teamAgain},
				"a second save":     {"d/x": teamTheirs, copied: teamAgain[:4000]},
				"a rename":          {"d/x": teamTheirs, copied: teamMine, "d/z": teamAgain},
				"a delete":          {"d/x": teamTheirs, copied: teamMine},
				"a teammate's save": {"d/x": newerTheirs, copied: teamAgain},
			},
		},
		// A program moved the old file away offline, and gave its name to the new one.
		"moved away offline": {
			offline: true,
			prepare: func(a *offlineApp) { a.offline(); a.steps(blenderSaves("d/x", teamMine)...) },
			want: map[string]files{
				"nothing":           {"d/x": teamMine, "d/x1": teamOld},
				"a second save":     {"d/x": teamAgain[:4000], "d/x1": teamOld},
				"a rename":          {"d/z": teamMine, "d/x1": teamOld},
				"a delete":          {"d/x1": teamOld},
				"a teammate's save": {"d/x": newerTheirs, copied: teamMine},
			},
		},
		// The server's file belongs to somebody else: it gets the bytes and keeps its owner.
		"another owner": {
			prepare: func(a *offlineApp) {
				a.offline()
				a.steps(cpOver("d/x", teamMine))
				a.uploads(false)
				a.online()
			},
			want: map[string]files{
				"nothing":           {"d/x": teamMine},
				"a second save":     {"d/x": teamAgain[:4000]},
				"a rename":          {"d/z": teamMine},
				"a delete":          {},
				"a teammate's save": {"d/x": newerTheirs, copied: teamMine},
			},
		},
		// The folder is read-only here. On the server it stays open until the save is there.
		"closed folder": {
			prepare: func(a *offlineApp) {
				a.uploads(false)
				a.steps(cpOver("d/x", teamMine))
				a.chmod("d", 0o555)
			},
			want: map[string]files{
				"nothing":           {"d/x": teamMine},
				"a second save":     {"d/x": teamAgain[:4000]},
				"a rename":          {"d/z": teamMine},
				"a delete":          {},
				"a teammate's save": {"d/x": newerTheirs, copied: teamMine},
			},
		},
	}
	kill := func(a *offlineApp) { a.idle(); a.stopAndStart(theStop{}) }
	happens := map[string]func(a *offlineApp, s savedState){
		"nothing":     func(*offlineApp, savedState) {},
		"a kill":      func(a *offlineApp, _ savedState) { kill(a) },
		"a power cut": func(a *offlineApp, _ savedState) { a.idle(); a.stopAndStart(theStop{machine: true}) },
		"a quit":      func(a *offlineApp, _ savedState) { a.restart() },
		"offline": func(a *offlineApp, s savedState) {
			if !s.offline {
				a.offline()
			}
			a.idle()
			a.steps(moveStep{"look", func(a *offlineApp) bool {
				_, body, err := a.c.read("/d/x")
				return err == nil && string(body) == string(s.mine)
			}})
		},
		"a second save": func(a *offlineApp, _ savedState) { a.spool.sweepOnce(0); a.steps(cpOver("d/x", teamAgain[:4000])) },
		"a rename":      func(a *offlineApp, _ savedState) { a.steps(stepMove("d/x", "d/z")) },
		"a delete":      func(a *offlineApp, _ savedState) { a.steps(stepRemove("d/x")) },
		"a teammate's save": func(a *offlineApp, _ savedState) {
			nas := filepath.Join(a.nas, "d/x")
			_ = os.Chmod(a.nas, 0o755) // the teammate has a link
			swapFile(a.t, nas, newerTheirs)
			if a.cut.Load() {
				_ = os.Chmod(a.nas, 0)
			}
		},
	}
	for state, s := range states {
		s.mine = teamMine
		if state == "conflict copy" {
			s.mine = teamAgain
		}
		for what, happen := range happens {
			for _, killed := range []bool{false, true} { // and a kill directly after it
				if killed && (what == "nothing" || what == "a kill" || what == "a power cut" || what == "a quit") {
					continue
				}
				name := state + "/" + what
				if killed {
					name += ", then a kill"
				}
				t.Run(name, func(t *testing.T) {
					a := startStoppableApp(t, false)
					a.folder("d")
					a.t.Cleanup(func() { _ = os.Chmod(filepath.Join(a.nas, "d"), 0o755) })
					a.onServer("/d/x", teamOld)
					a.known("d/x")
					before := inodeAt(t, filepath.Join(a.nas, "d/x"))
					if state == "another owner" {
						me := derivClobberEUID
						derivClobberEUID = func() int { return os.Geteuid() + 1 }
						t.Cleanup(func() { derivClobberEUID = me })
					}
					s.prepare(a)
					happen(a, s)
					if killed {
						kill(a)
					}
					a.uploads(true)
					a.online()
					want := s.want[what]
					if want == nil {
						want = s.want["nothing"]
					}
					all := files{"d/": nil}
					for name, body := range want {
						all[name] = body
					}
					if state == "conflict copy" && what == "a rename" {
						// The folder is read again (showAgain). Here is no Redis for that.
						untilTrue(t, "the saves end", func() bool { a.send(); return a.waiting() == 0 })
						if err := a.srv.Handler().settleName("d/x"); err != nil {
							t.Fatal(err)
						}
					}
					a.treeIs(all)
					if state == "closed folder" {
						a.closesTo("d")
					}
					if fi, err := os.Lstat(filepath.Join(a.nas, "d/x")); state == "another owner" && err == nil && what != "a teammate's save" && statInode(fi) != before {
						t.Error("the file has a new owner")
					}
					if saves, err := a.spool.FailedSaves(); err != nil || len(saves) != 0 {
						t.Errorf("%d failed saves, %v", len(saves), err)
					}
				})
			}
		}
	}
}

// The link goes directly after the upload of a conflict copy, before this Mac has looked
// at it again. The next save still takes its place, but not when somebody changed it.
func TestLinkGoesWhenAConflictCopyIsSent(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("a teammate changes the copy: %v", changed), func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.folder("d")
			a.onServer("/d/x", teamOld)
			a.known("d/x")
			a.uploads(false)
			a.steps(cpOver("d/x", teamMine))
			a.teammate("d/x", teamTheirs)
			a.uploads(true)
			conflict := func() (c metadata.FileConflict) {
				if open, err := a.spool.Meta().UnseenFileConflicts(); err != nil {
					t.Fatal(err)
				} else if len(open) == 1 {
					c = open[0]
				}
				return c
			}
			untilTrue(t, "the first copy is there", func() bool { a.send(); return a.waiting() == 0 && conflict().Ino != 0 })
			a.uploads(false)
			sent := conflict()
			if err := a.spool.Meta().FileConflictSent(sent.RowID, 0, 0, 0); err != nil {
				t.Fatal(err)
			}
			a.spool.conflicts.mu.Lock()
			a.spool.conflicts.open[0].Ino = 0
			a.spool.conflicts.mu.Unlock()
			a.offline()
			copied := filepath.Join(a.nas, sent.Copy)
			a.drainer.noteConflictCopySent(&pendingDrain{row: &metadata.SpoolRow{ID: sent.RowID, NFSPath: sent.Copy, Size: sent.Len}, dest: copied,
				mtime: time.Unix(0, sent.MtimeNs), backingIdentity: fmt.Sprintf("0:%d", sent.Ino)})
			if changed {
				a.behindTheLink(func() error { return os.WriteFile(copied, newerTheirs, 0o644) })
			}
			a.steps(cpOver("d/x", teamAgain))
			a.uploads(true)
			a.online()
			untilTrue(t, "the saves end", func() bool { a.send(); return a.waiting() == 0 })
			var have, want []int
			for _, name := range a.conflictCopies("d/x") {
				body, err := os.ReadFile(name)
				if err != nil {
					t.Fatal(err)
				}
				have = append(have, len(body))
			}
			if want = []int{len(teamAgain)}; changed {
				want = append(want, len(newerTheirs))
			}
			if slices.Sort(have); !slices.Equal(have, want) {
				t.Errorf("the conflict copies have %v bytes, want %v", have, want)
			}
		})
	}
}

// A save that waits beside a teammate's unread version is renamed over another file, or
// into a free name, with and without a link. It takes that name alone: the version stays
// where it is, and the file that the save replaces goes as in any rename.
func TestRenameOfASaveBesideAVersion(t *testing.T) {
	for _, offline := range []bool{false, true} {
		for to, want := range map[string]map[string][]byte{
			"y": {"x": teamTheirs, "x (conflict)": teamMine, "y": teamAgain},
			"z": {"x": teamTheirs, "x (conflict)": teamMine, "y": teamOld, "z": teamAgain},
		} {
			t.Run(to+map[bool]string{false: ", online", true: ", offline"}[offline], func(t *testing.T) {
				a := startOfflineApp(t)
				a.unread("x", teamMine)
				a.onServer("/y", teamOld)
				a.known("y")
				a.uploads(false)
				if offline {
					a.offline()
				}
				a.steps(cpOver("x", teamAgain), stepMove("x", to))
				a.uploads(true)
				a.online()
				untilTrue(t, "the saves end", func() bool { a.send(); return a.waiting() == 0 })
				if err := a.srv.Handler().settleName("x"); err != nil {
					t.Fatal(err)
				}
				a.endsAs(want)
			})
		}
	}
}
