//go:build linux || darwin

package nfs

import (
	"bytes"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A waiting save that moves away while the mirror holds a teammate's file at
// its name keeps its own synthetic inode (after a restart and for saves that
// go beside an unseen version), never lets an open program write into the
// teammate's file, and immediately restores the teammate's file at the former
// name.

// hearTeammate makes this Mac's mirror learn of the teammate's file at name on
// both engines: via ReconcileSubtree on fuse, and via InsertFromFeed from the
// fake direct engine on direct.
func hearTeammate(t *testing.T, a *offlineApp, name string) uint64 {
	t.Helper()
	body, ino := a.serverFile(name)
	if a.cl == nil {
		if err := a.srv.Handler().redisClient.Load().ReconcileSubtree(1, 1); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "the list has the teammate's file", func() bool {
			row := a.store.LookupByPath(name)
			return row != nil && row.Inode == ino
		})
		return ino
	}
	attr, ok := a.cl.fileAttr(name)
	if !ok {
		t.Fatalf("direct fake client missing %q", name)
	}
	e := metadata.MakeEntry(name, false, int64(len(body)), time.Unix(0, attr.Mtime), ino)
	e.MtimeNsecKnown = true
	if _, err := a.store.InsertFromFeed(e); err != nil {
		t.Fatal(err)
	}
	if row := a.store.LookupByPath(name); row == nil || row.Inode != ino {
		t.Fatalf("mirror did not take teammate row: %+v, want %d", row, ino)
	}
	return ino
}

// restartPaused restarts a without letting the drainer upload between start
// and uploads(false). Any beforeOnline hooks run while offline, before the
// drainer can dispatch a row.
func restartPaused(t *testing.T, a *offlineApp, restart func(), crash bool, beforeOnline ...func()) {
	t.Helper()
	a.offline()
	if crash {
		a.kill()
		root := a.nas
		if a.cl != nil {
			root = t.TempDir()
		}
		truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, root, false)
	} else {
		restart()
	}
	a.uploads(false)
	for _, fn := range beforeOnline {
		fn()
	}
	a.online()
}

// After restart or crash (both DrainReady via waitingEntry and DrainWriting
// via reopenSave), a waiting save does not inherit the teammate's inode number
// from the mirror, so moving it away gives x1 its own synthetic inode, sends no
// rename event, and lets uploads finish cleanly in any order.
func TestMovedSaveAfterRestartHasOwnInode(t *testing.T) {
	for _, state := range []string{"ready", "writing"} {
		for _, crash := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s,crash=%v", state, crash), func(t *testing.T) {
				noUploadSteps(t)
				askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
					a.onServer("/x", teamOld)
					a.known("x")
					a.uploads(false)
					if state == "ready" {
						a.steps(textEditSaves("x", teamMine, false)...)
						a.spool.sweepOnce(0)
					} else {
						a.steps(stepMove("x", "x.sb-1a2b"), stepRemove("x.sb-1a2b"))
						fh := a.created("x")
						a.put(fh, 0, teamMine)
						if st := a.c.commit(fh); st != stOK {
							t.Fatalf("COMMIT status %d", st)
						}
						if crash {
							a.store.SetClientsKept(true)
						}
					}
					a.teammate("x", teamTheirs)
					number := hearTeammate(t, a, "x")
					restartPaused(t, a, restart, crash, func() {
						a.atStep("x1", "named", func() {
							untilTrue(t, "the other upload ends", func() bool {
								row, _ := a.spool.Meta().LookupUndrainedByPath("x")
								return row == nil
							})
						})
					})

					if active, ok := a.spool.LookupActive("x"); !ok || active.Inode() == number || !syntheticInode(active.Inode()) {
						t.Fatalf("after restart: active save at x = %v (ok=%v), teammate inode = %d", active, ok, number)
					}
					var told atomic.Bool
					hear := func(evt metadata.MetadataEvent) {
						if evt.Op == "rename" && evt.OldPath == "x" {
							told.Store(true)
						}
					}
					a.srv.Handler().hearEvent.Store(&hear)
					a.steps(blenderSaves("x", teamAgain)...)
					row := a.store.LookupByPath("x1")
					if row == nil || row.Inode == number || !syntheticInode(row.Inode) || row.Size != int64(len(teamMine)) {
						t.Errorf("row of x1 = %+v, teammate inode = %d", row, number)
					}
					if told.Load() {
						t.Error("teammates received rename event for their file")
					}
					if size, body, err := a.c.read("/x1"); err != nil || size != int64(len(teamMine)) || !bytes.Equal(body, teamMine) {
						t.Errorf("read /x1 = size %d len %d err %v, want teamMine (%d)", size, len(body), err, len(teamMine))
					}
					a.uploads(true)
					a.bothStay(teamTheirs, teamAgain, teamMine)
					for name, size := range map[string]int{"x": len(teamTheirs), "x1": len(teamMine)} {
						if r := a.store.LookupByPath(name); r == nil || r.Size != int64(size) {
							t.Errorf("mirror row for %s = %+v, want size %d", name, r, size)
						}
					}
				})
			})
		}
	}
}

// Moving a waiting save while the drainer has just claimed its row (DrainDraining
// before beginInstallLease) must never steal or rename the teammate's file on the
// server.
func TestMovedSaveWhileDrainerClaimedKeepsTeammateFile(t *testing.T) {
	askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.uploads(false)
		a.steps(textEditSaves("x", teamMine, false)...)
		a.spool.sweepOnce(0)
		a.teammate("x", teamTheirs)
		number := hearTeammate(t, a, "x")
		restartPaused(t, a, restart, false)

		r, err := a.spool.Meta().LookupByPath("x")
		if err != nil || r == nil {
			t.Fatalf("lookup waiting row: %+v %v", r, err)
		}
		if ok, err := a.spool.Meta().MarkDraining(r.ID); err != nil || !ok {
			t.Fatalf("MarkDraining: %v %v", ok, err)
		}
		a.steps(stepMove("x", "x1"))
		if body, ino := a.serverFile("x"); ino != number || !bytes.Equal(body, teamTheirs) {
			t.Errorf("server x = ino %d len %d, want teammate ino %d len %d", ino, len(body), number, len(teamTheirs))
		}
		if row := a.store.LookupByPath("x"); row == nil || row.Inode != number || row.Size != int64(len(teamTheirs)) {
			t.Errorf("mirror x = %+v, want teammate inode %d size %d", row, number, len(teamTheirs))
		}
		if row1 := a.store.LookupByPath("x1"); row1 == nil || row1.Inode == number || row1.Size != int64(len(teamMine)) {
			t.Errorf("mirror x1 = %+v, want own inode size %d", row1, len(teamMine))
		}
		a.uploads(true)
		a.bothStay(teamTheirs, teamMine)
	})
}

// Open-handle safety after restart/crash:
//  1. A program that looks up x after restart gets the save's synthetic handle,
//     not the teammate's inode; after mv x x1 its writes go to x1, never into x.
//  2. A program that already held the open save's synthetic handle before a crash
//     keeps writing to the save after mv x x1, never into the teammate's file.
//  3. A program that holds the teammate's handle directly gets ESTALE while the
//     save shadows x (never looping JUKEBOX) and EROFS after mv x x1 exposes the
//     unread teammate file — never corrupting the teammate's bytes on the server.
func TestOpenProgramAfterRestartNeverWritesTeammateFile(t *testing.T) {
	t.Run("opened_after_restart", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.spool.sweepOnce(0)
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")
			restartPaused(t, a, restart, false)

			st, fh := a.c.lookup("/x")
			if st != stOK {
				t.Fatalf("LOOKUP /x status %d", st)
			}
			ino, err := a.srv.Handler().export.inode(fh)
			if err != nil {
				t.Fatal(err)
			}
			if ino == number || !syntheticInode(ino) {
				t.Fatalf("open handle after restart = %d, must be synthetic and != teammate %d", ino, number)
			}
			a.steps(stepMove("x", "x1"))
			extra := []byte("WRITTEN-BY-OPEN-PROGRAM")
			if wst := a.c.writeOnce(fh, extra); wst != stOK {
				t.Errorf("write on synthetic handle after mv x x1 = status %d, want OK (into moved save)", wst)
			}
			// Teammate's file on the server must remain untouched.
			got, _ := a.serverFile("x")
			if !bytes.Equal(got, teamTheirs) {
				t.Fatalf("CORRUPTED TEAMMATE FILE: server x starts with %q", got[:min(len(got), 32)])
			}
			// The write landed in the moved save at x1.
			_, got1, err := a.c.read("/x1")
			if err != nil || !bytes.HasPrefix(got1, extra) {
				t.Errorf("moved save at x1 did not receive write: err=%v prefix=%q", err, got1[:min(len(got1), len(extra))])
			}
		})
	})

	t.Run("held_across_crash", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(stepMove("x", "x.sb-1a2b"), stepRemove("x.sb-1a2b"))
			fh := a.created("x")
			a.put(fh, 0, teamMine)
			if st := a.c.commit(fh); st != stOK {
				t.Fatalf("COMMIT status %d", st)
			}
			beforeIno, err := a.srv.Handler().export.inode(fh)
			if err != nil || !syntheticInode(beforeIno) {
				t.Fatalf("created inode = %d, err = %v", beforeIno, err)
			}
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")
			a.store.SetClientsKept(true)
			restartPaused(t, a, restart, true)

			active, ok := a.spool.LookupActive("x")
			if !ok || active.Inode() != beforeIno {
				t.Fatalf("reopened save inode = %d (ok=%v), want original synthetic %d", active.Inode(), ok, beforeIno)
			}
			a.steps(stepMove("x", "x1"))
			// Mint handle for the preserved synthetic inode on the restarted export.
			keptFH := a.srv.Handler().export.handle(beforeIno)
			extra := []byte("WRITTEN-ACROSS-CRASH")
			if wst := a.c.writeOnce(keptFH, extra); wst != stOK {
				t.Errorf("write on preserved handle after mv x x1 = status %d, want OK", wst)
			}
			got, _ := a.serverFile("x")
			if !bytes.Equal(got, teamTheirs) {
				t.Fatalf("CORRUPTED TEAMMATE FILE (ino %d): server x starts with %q", number, got[:min(len(got), 32)])
			}
			_, got1, err := a.c.read("/x1")
			if err != nil || !bytes.HasPrefix(got1, extra) {
				t.Errorf("moved save at x1 did not receive write: err=%v prefix=%q", err, got1[:min(len(got1), len(extra))])
			}
		})
	})

	t.Run("teammate_handle_refused", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.spool.sweepOnce(0)
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")
			restartPaused(t, a, restart, false)

			// Fabricate a handle pointing directly at the teammate's server inode.
			teammateFH := a.srv.Handler().export.handle(number)
			extra := []byte("MUST-NEVER-HIT-TEAMMATE")
			// While our save shadows x, writing through the teammate's handle must
			// fail immediately with STALE (70), not loop JUKEBOX or corrupt x.
			st := a.c.writeOnce(teammateFH, extra)
			if st != 70 { // NFS3ERR_STALE
				t.Errorf("write through teammate handle while save waits = status %d, want STALE (70)", st)
			}
			if got, _ := a.serverFile("x"); !bytes.Equal(got, teamTheirs) {
				t.Fatalf("teammate file damaged while save waited")
			}

			// Move the save away so x exposes the unread teammate file.
			a.steps(stepMove("x", "x1"))
			st = a.c.writeOnce(teammateFH, extra)
			if st == stOK {
				t.Errorf("write through teammate handle after mv x x1 succeeded; must be refused for unread teammate file")
			}
			if got, _ := a.serverFile("x"); !bytes.Equal(got, teamTheirs) {
				t.Fatalf("CORRUPTED TEAMMATE FILE after mv x x1: server x starts with %q", got[:min(len(got), 32)])
			}
		})
	})

	t.Run("teammate_handle_refused_after_prior_refusal", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.spool.sweepOnce(0)
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")
			restartPaused(t, a, restart, false)

			h := a.srv.Handler()
			// Simulate a prior refusal so checkResend("x", 0) invokes refuseOtherFile("x", 0).
			h.refusedWrites.again(number)
			teammateFH := h.export.handle(number)
			if st := a.c.writeOnce(teammateFH, []byte("MUST-NOT-LOOP")); st != 70 {
				t.Errorf("write through teammate handle after prior refusal = status %d, want STALE (70)", st)
			}
			if got, _ := a.serverFile("x"); !bytes.Equal(got, teamTheirs) {
				t.Fatalf("teammate file damaged after prior refusal")
			}
		})
	})
}

// Moving a save that went beside a version this Mac never showed
// (SpoolBaseAtomicConflict) must also give x1 its own synthetic inode and
// restore x, both without and with a restart and offline.
func TestMovedBesideSaveHasOwnInode(t *testing.T) {
	for _, mode := range []string{"online", "restart", "offline"} {
		t.Run(mode, func(t *testing.T) {
			noUploadSteps(t)
			askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
				waitX1 := func() {
					a.atStep("x1", "named", func() {
						untilTrue(t, "the other upload ends", func() bool {
							row, _ := a.spool.Meta().LookupUndrainedByPath("x")
							return row == nil
						})
					})
				}
				a.onServer("/x", teamOld)
				if mode != "restart" {
					restartPaused(t, a, restart, false, waitX1)
				} else {
					restartPaused(t, a, restart, false)
				}
				a.teammate("x", teamTheirs)
				a.saveOver("x", teamMine)
				number := hearTeammate(t, a, "x")
				switch mode {
				case "restart":
					a.spool.sweepOnce(0)
					restartPaused(t, a, restart, false, waitX1)
				case "offline":
					a.offline()
				}
				var told atomic.Bool
				hear := func(evt metadata.MetadataEvent) {
					if evt.Op == "rename" && evt.OldPath == "x" {
						told.Store(true)
					}
				}
				a.srv.Handler().hearEvent.Store(&hear)
				a.steps(blenderSaves("x", teamAgain)...)
				row := a.store.LookupByPath("x1")
				if row == nil || row.Inode == number || !syntheticInode(row.Inode) || row.Size != int64(len(teamMine)) {
					t.Errorf("row of x1 = %+v, teammate inode = %d", row, number)
				}
				if told.Load() {
					t.Error("teammates received rename event for their file")
				}
				if size, body, err := a.c.read("/x1"); err != nil || size != int64(len(teamMine)) || !bytes.Equal(body, teamMine) {
					t.Errorf("read /x1 = size %d len %d err %v, want teamMine (%d)", size, len(body), err, len(teamMine))
				}
				if mode == "offline" {
					a.online()
				}
				a.uploads(true)
				a.bothStay(teamTheirs, teamAgain, teamMine)
				for name, size := range map[string]int{"x": len(teamTheirs), "x1": len(teamMine)} {
					if r := a.store.LookupByPath(name); r == nil || r.Size != int64(size) {
						t.Errorf("mirror row for %s = %+v, want size %d", name, r, size)
					}
				}
			})
		})
	}
}

// After `mv x x1` alone, the teammate's file at x is immediately restored in
// this Mac's mirror (online and offline), with no fake menu conflict, protected
// against unread overwrite until a program reads x, and deleted if the teammate
// had already removed x on the server.
func TestMoveAloneRestoresTeammateImmediately(t *testing.T) {
	t.Run("online_and_read_clears_unseen", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")

			a.steps(stepMove("x", "x1"))
			// Immediately after mv x x1 (no sleep, no folder re-read):
			row := a.store.LookupByPath("x")
			if row == nil || row.Inode != number || row.Size != int64(len(teamTheirs)) {
				t.Fatalf("immediately after mv x x1: mirror x = %+v, want inode %d size %d", row, number, len(teamTheirs))
			}
			row1 := a.store.LookupByPath("x1")
			if row1 == nil || row1.Inode == number || !syntheticInode(row1.Inode) || row1.Size != int64(len(teamMine)) {
				t.Fatalf("immediately after mv x x1: mirror x1 = %+v, want synthetic inode size %d", row1, len(teamMine))
			}
			// No phantom conflict copy should appear in the app status menu.
			status, err := BuildSpoolStatus(a.spool, a.drainer)
			if err != nil {
				t.Fatal(err)
			}
			if len(status.FileConflicts) != 0 {
				t.Errorf("phantom FileConflicts in menu after mv x x1 alone: %+v", status.FileConflicts)
			}
			// Reading x succeeds immediately with teamTheirs and marks it seen.
			if size, body, err := a.c.read("/x"); err != nil || size != int64(len(teamTheirs)) || !bytes.Equal(body, teamTheirs) {
				t.Fatalf("read /x = size %d len %d err %v, want teamTheirs (%d)", size, len(body), err, len(teamTheirs))
			}
			if c := a.spool.conflicts.unseen("x", a.srv.Handler()); c != nil {
				t.Errorf("x remained unseen after reading it: %+v", c)
			}
			a.uploads(true)
			a.bothStay(teamTheirs, teamMine)
			// Because the user has now read x, saving over x replaces it cleanly
			// without creating an unnecessary conflict copy.
			a.saveByRename("x", teamAgain)
			a.bothStay(teamAgain, teamMine)
		})
	})

	t.Run("offline_restores_and_protects", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.teammate("x", teamTheirs)
			number := hearTeammate(t, a, "x")

			a.offline()
			a.steps(stepMove("x", "x1"))
			row := a.store.LookupByPath("x")
			if row == nil || row.Inode != number || row.Size != int64(len(teamTheirs)) {
				t.Fatalf("offline after mv x x1: mirror x = %+v, want inode %d size %d", row, number, len(teamTheirs))
			}
			// A follow-up save over x offline (without reading x) must still go
			// beside teamTheirs when back online.
			a.steps(stepSave("x@", teamAgain), stepMove("x@", "x"))
			a.uploads(true)
			a.online()
			a.bothStay(teamTheirs, teamAgain, teamMine)
		})
	})

	t.Run("online_teammate_already_deleted", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.uploads(false)
			a.steps(textEditSaves("x", teamMine, false)...)
			a.teammate("x", teamTheirs)
			hearTeammate(t, a, "x")
			a.gone("x")

			a.steps(stepMove("x", "x1"))
			if row := a.store.LookupByPath("x"); row != nil {
				t.Errorf("mirror kept phantom row %+v for deleted x", row)
			}
			if c := a.spool.conflicts.unseen("x", a.srv.Handler()); c != nil {
				t.Errorf("deleted x was marked unseen: %+v", c)
			}
			a.uploads(true)
			a.bothStay(teamMine)
		})
	})
}

// Moving a waiting save over an existing server file (SpoolBaseReplace from
// saveByRename, or SpoolBasePresent from saveOver) after a teammate replaced
// that file on the server must never rename the teammate's file on the server,
// broadcast a rename event, or alias x1 to the teammate's inode — online, after
// restart, and offline.
func TestMovedSaveOverReplacedServerFileKeepsTeammateFile(t *testing.T) {
	for _, way := range []string{"by_rename", "in_place"} {
		for _, mode := range []string{"online", "restart", "offline"} {
			t.Run(fmt.Sprintf("%s/%s", way, mode), func(t *testing.T) {
				askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
					a.onServer("/x", teamOld)
					a.known("x")
					a.uploads(false)
					if way == "by_rename" {
						a.saveByRename("x", teamMine)
					} else {
						a.saveOver("x", teamMine)
					}
					a.spool.sweepOnce(0)
					a.teammate("x", teamTheirs)
					number := hearTeammate(t, a, "x")
					switch mode {
					case "restart":
						restartPaused(t, a, restart, false)
					case "offline":
						a.offline()
					}
					var told atomic.Bool
					hear := func(evt metadata.MetadataEvent) {
						if evt.Op == "rename" && evt.OldPath == "x" {
							told.Store(true)
						}
					}
					a.srv.Handler().hearEvent.Store(&hear)
					a.steps(stepMove("x", "x1"))
					if told.Load() {
						t.Errorf("teammates received rename event for their file")
					}
					if row := a.store.LookupByPath("x"); row == nil || row.Inode != number {
						t.Errorf("mirror x = %+v, want teammate inode %d", row, number)
					}
					if row1 := a.store.LookupByPath("x1"); row1 == nil || row1.Inode == number || !syntheticInode(row1.Inode) || row1.Size != int64(len(teamMine)) {
						t.Errorf("mirror x1 = %+v, want synthetic inode != %d size %d", row1, number, len(teamMine))
					}
					if mode == "offline" && a.spool.movesWaiting() != 0 {
						t.Errorf("offline waiting moves = %d, want 0 (save moved alone)", a.spool.movesWaiting())
					}
					if spRow, err := a.spool.Meta().LookupByPath("x1"); err != nil || spRow == nil {
						t.Errorf("spool row x1 = %+v, %v", spRow, err)
					} else if base, _, err := a.spool.Meta().DrainBase(spRow.ID); err != nil || base.Kind != metadata.SpoolBaseAbsent {
						t.Errorf("migrated x1 DrainBase = %+v, %v; want SpoolBaseAbsent", base, err)
					}
					if size, body, err := a.c.read("/x1"); err != nil || size != int64(len(teamMine)) || !bytes.Equal(body, teamMine) {
						t.Errorf("read /x1 = size %d len %d err %v, want teamMine (%d)", size, len(body), err, len(teamMine))
					}
					if mode == "offline" {
						a.online()
					}
					if body, ino := a.serverFile("x"); ino != number || !bytes.Equal(body, teamTheirs) {
						t.Errorf("server x = ino %d len %d, want teammate ino %d len %d", ino, len(body), number, len(teamTheirs))
					}
					a.uploads(true)
					a.bothStay(teamTheirs, teamMine)
				})
			})
		}
	}
}

// Moving a waiting save away remaps its synthetic handle to the new name, and
// removing the moved save forgets that synthetic handle so a late READ on the
// deleted handle can never fall back to the teammate's /x, clear unread
// protection, or allow a follow-up save to overwrite the teammate's file.
func TestMovedSaveRemapsAndForgetsSyntheticHandle(t *testing.T) {
	askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.uploads(false)
		a.steps(textEditSaves("x", teamMine, false)...)
		a.spool.sweepOnce(0)
		a.teammate("x", teamTheirs)
		hearTeammate(t, a, "x")
		restartPaused(t, a, restart, false)

		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatalf("LOOKUP /x status %d", st)
		}
		syn, err := a.srv.Handler().export.inode(fh)
		if err != nil || !syntheticInode(syn) {
			t.Fatalf("lookup /x inode = %d, err = %v", syn, err)
		}
		a.steps(stepMove("x", "x1"))
		if p, ok := a.store.SyntheticHandlePath(syn); !ok || p != "x1" {
			t.Errorf("after mv x x1: SyntheticHandlePath(%x) = %q, %v; want \"x1\", true", syn, p, ok)
		}
		a.steps(stepRemove("x1"))
		if p, ok := a.store.SyntheticHandlePath(syn); ok {
			t.Errorf("after rm x1: SyntheticHandlePath(%x) = %q, true; want forgotten", syn, p)
		}
		if rst, _ := a.c.readBy(fh); rst == stOK {
			t.Errorf("READ on deleted synthetic handle succeeded (status 0) — resolved stale handle to teammate /x")
		}
		if a.spool.conflicts.unseen("x", a.srv.Handler()) == nil {
			t.Errorf("late READ on deleted synthetic handle cleared unseen protection on teammate /x")
		}
		a.saveByRename("x", teamAgain)
		a.uploads(true)
		a.bothStay(teamTheirs, teamAgain)
	})
}

// An in-place beside save (startOver -> SpoolBaseAtomicConflict) over a known
// unseen teammate file works on its open handle and, when moved to x2 without a
// restart (online or offline), isolates x2 onto its own synthetic inode and
// keeps the teammate's file at x.
func TestMovedInPlaceBesideSaveWithoutRestart(t *testing.T) {
	for _, offline := range []bool{false, true} {
		t.Run(fmt.Sprintf("offline=%v", offline), func(t *testing.T) {
			askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.uploads(false)
				a.steps(textEditSaves("x", teamMine, false)...)
				a.teammate("x", teamTheirs)
				number := hearTeammate(t, a, "x")
				a.steps(stepMove("x", "x1")) // restores x as unread teammate T
				a.saveOver("x", teamAgain)   // in-place beside save over known unseen T
				if offline {
					a.offline()
				}
				a.steps(stepMove("x", "x2"))
				if row := a.store.LookupByPath("x"); row == nil || row.Inode != number {
					t.Errorf("mirror x = %+v, want teammate inode %d", row, number)
				}
				if row2 := a.store.LookupByPath("x2"); row2 == nil || row2.Inode == number || !syntheticInode(row2.Inode) || row2.Size != int64(len(teamAgain)) {
					t.Errorf("mirror x2 = %+v, want synthetic inode != %d size %d", row2, number, len(teamAgain))
				}
				if size, body, err := a.c.read("/x2"); err != nil || size != int64(len(teamAgain)) || !bytes.Equal(body, teamAgain) {
					t.Errorf("read /x2 = size %d len %d err %v, want teamAgain (%d)", size, len(body), err, len(teamAgain))
				}
				if offline {
					a.online()
				}
				a.uploads(true)
				a.nothingWaits(20 * time.Second)
				names, _ := a.server()
				if !slices.Equal(names, []string{"x", "x1", "x2"}) {
					t.Errorf("server files = %q, want [\"x\" \"x1\" \"x2\"]", names)
				}
				for name, want := range map[string][]byte{"x": teamTheirs, "x1": teamMine, "x2": teamAgain} {
					if body, _ := a.serverFile(name); !bytes.Equal(body, want) {
						t.Errorf("server %s len = %d, want %d", name, len(body), len(want))
					}
				}
			})
		})
	}
}

// If a teammate deletes a restored unread file /x on the server, a subsequent
// long-upload rename (renameKnown) into /x clears the stale unread marker and
// takes /x directly instead of creating a spurious conflict copy beside nothing.
func TestRenameKnownOverDeletedUnreadFileDoesNotConflict(t *testing.T) {
	askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.uploads(false)
		a.steps(textEditSaves("x", teamMine, false)...)
		a.teammate("x", teamTheirs)
		hearTeammate(t, a, "x")
		a.steps(stepMove("x", "x1")) // restores x and marks unread
		a.gone("x")                  // teammate deletes x on server
		// Long upload at x.tmp is already on the server, then renamed to x via renameKnown.
		a.teammate("x.tmp", teamAgain)
		hearTeammate(t, a, "x.tmp")
		a.steps(stepMove("x.tmp", "x"))
		a.uploads(true)
		a.nothingWaits(20 * time.Second)
		names, _ := a.server()
		if !slices.Equal(names, []string{"x", "x1"}) {
			t.Errorf("server files = %q, want [\"x\" \"x1\"]", names)
		}
		if body, _ := a.serverFile("x"); !bytes.Equal(body, teamAgain) {
			t.Errorf("server x len = %d, want teamAgain (%d)", len(body), len(teamAgain))
		}
		if list, err := a.spool.Meta().ListUnreadFiles(); err != nil || len(list) != 0 {
			t.Errorf("unread_files = %+v, %v; want empty", list, err)
		}
	})
}

// Crashing after moving an in-place beside save while still DrainWriting must
// never re-alias x2 to the teammate's real inode from the pre-rename on-disk
// record (both when settleMovedSave already wrote x2 and when the crash fell
// before mirror settlement).
func TestMovedInPlaceBesideSaveCrashReopenKeepsSyntheticInode(t *testing.T) {
	for _, midRename := range []bool{false, true} {
		name := "settled_before_crash"
		if midRename {
			name = "crash_before_mirror_settled"
		}
		t.Run(name, func(t *testing.T) {
			askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.uploads(false)
				a.steps(textEditSaves("x", teamMine, false)...)
				a.teammate("x", teamTheirs)
				number := hearTeammate(t, a, "x")
				a.steps(stepMove("x", "x1")) // restores x as unread teammate T
				a.saveOver("x", teamAgain)   // in-place beside save (DrainWriting, rec.Inode=T)
				a.steps(stepMove("x", "x2")) // moves SQL row to x2, settles synthetic syn2
				synBefore := a.store.LookupByPath("x2").Inode
				if !syntheticInode(synBefore) {
					t.Fatalf("before crash mirror x2 inode = %x, want synthetic", synBefore)
				}
				if midRename {
					if err := a.store.Delete("x2"); err != nil {
						t.Fatalf("simulate mid-rename crash by deleting mirror x2: %v", err)
					}
				}
				restartPaused(t, a, restart, true)
				active, ok := a.spool.LookupActive("x2")
				if !ok {
					t.Fatal("after crash: no active save at x2")
				}
				gotIno := active.Inode()
				if !syntheticInode(gotIno) || gotIno == number {
					t.Errorf("after crash: active(x2).Inode() = %x (teammate=%x), want synthetic != teammate", gotIno, number)
				}
				if !midRename && gotIno != synBefore {
					t.Errorf("after crash: active(x2).Inode() = %x, want preserved %x", gotIno, synBefore)
				}
				if p, ok := a.store.SyntheticHandlePath(gotIno); !ok || p != "x2" {
					t.Errorf("after crash: SyntheticHandlePath(%x) = %q, %v; want \"x2\", true", gotIno, p, ok)
				}
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					r1, r2 := a.store.LookupByPath("x"), a.store.LookupByPath("x2")
					if r1 != nil && r1.Inode == number && r2 != nil && r2.Inode == gotIno {
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				if row := a.store.LookupByPath("x"); row == nil || row.Inode != number {
					t.Errorf("after crash: mirror x = %+v, want teammate inode %x", row, number)
				}
				if row2 := a.store.LookupByPath("x2"); row2 == nil || row2.Inode != gotIno || !syntheticInode(row2.Inode) {
					t.Errorf("after crash: mirror x2 = %+v, want synthetic inode %x", row2, gotIno)
				}
				a.uploads(true)
				a.spool.sweepOnce(0)
				a.nothingWaits(20 * time.Second)
				names, _ := a.server()
				if !slices.Equal(names, []string{"x", "x1", "x2"}) {
					t.Errorf("server files = %q, want [\"x\" \"x1\" \"x2\"]", names)
				}
				for f, want := range map[string][]byte{"x": teamTheirs, "x1": teamMine, "x2": teamAgain} {
					if body, _ := a.serverFile(f); !bytes.Equal(body, want) {
						t.Errorf("server %s len = %d, want %d", f, len(body), len(want))
					}
				}
			})
		})
	}
}

// Directly removing a shadowed waiting save (rm x) must forget its synthetic
// handle from the active spool entry even when the mirror holds the teammate's
// real inode, so a late READ on fh(S) cannot read teammate's /x or clear
// unread_files protection.
func TestDirectRemoveShadowedSaveForgetsSyntheticHandle(t *testing.T) {
	askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.uploads(false)
		a.steps(textEditSaves("x", teamMine, false)...)
		a.teammate("x", teamTheirs)
		number := hearTeammate(t, a, "x")
		a.steps(stepMove("x", "x1")) // restores x as unread teammate T
		a.saveOver("x", teamAgain)   // in-place beside save over unread T
		a.spool.sweepOnce(0)
		restartPaused(t, a, restart, false) // x now has synthetic S shadowing mirror T

		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatalf("LOOKUP /x status %d", st)
		}
		syn, err := a.srv.Handler().export.inode(fh)
		if err != nil || !syntheticInode(syn) {
			t.Fatalf("lookup /x inode = %x, err = %v", syn, err)
		}
		a.steps(stepRemove("x"))
		if p, ok := a.store.SyntheticHandlePath(syn); ok {
			t.Errorf("after rm x: SyntheticHandlePath(%x) = %q, true; want forgotten", syn, p)
		}
		// Ensure teammate's /x is back in the mirror before probing the stale handle.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if row := a.store.LookupByPath("x"); row != nil && row.Inode == number {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if rst, _ := a.c.readBy(fh); rst == stOK {
			t.Errorf("READ on deleted synthetic handle succeeded after rm x — read teammate /x")
		}
		if a.spool.conflicts.unseen("x", a.srv.Handler()) == nil {
			t.Errorf("late READ on deleted handle cleared unread_files protection on teammate /x")
		}
		a.saveByRename("x", teamAgain)
		a.uploads(true)
		a.nothingWaits(20 * time.Second)
		if body, _ := a.serverFile("x"); !bytes.Equal(body, teamTheirs) {
			t.Errorf("server x len = %d, want teammate teamTheirs (%d)", len(body), len(teamTheirs))
		}
		names, _ := a.server()
		if len(names) != 3 {
			t.Errorf("server files = %q, want 3 files (x, x1, conflict copy)", names)
		}
	})
}

// Renaming another file over an unuploaded synthetic save (standalone from a
// server file or local waiting save, shadowed hitting renameBeside, or shadowed
// offline via keepReplaced) must forget the overwritten save's synthetic handle
// so a late READ on its old handle never returns the replacing or teammate
// file's bytes.
func TestRenameOverUnuploadedSyntheticSaveForgetsHandle(t *testing.T) {
	for _, mode := range []string{"standalone", "standalone_from_save", "shadowed_beside", "shadowed_offline"} {
		t.Run(mode, func(t *testing.T) {
			askingEngines(t, func(t *testing.T, a *offlineApp, restart func()) {
				if mode != "standalone_from_save" {
					a.onServer("/y", moveBackup)
					a.known("y")
				}
				switch mode {
				case "shadowed_beside", "shadowed_offline":
					a.onServer("/x", teamOld)
					a.known("x")
					a.uploads(false)
					a.steps(textEditSaves("x", teamMine, false)...)
					a.spool.sweepOnce(0)
					a.teammate("x", teamTheirs)
					hearTeammate(t, a, "x")
					restartPaused(t, a, restart, false)
					if mode == "shadowed_offline" {
						a.offline()
					}
				case "standalone_from_save":
					a.uploads(false)
					a.saveByRename("y", moveBackup)
					a.saveByRename("x", teamMine)
					a.spool.sweepOnce(0)
				default:
					a.uploads(false)
					a.saveByRename("x", teamMine)
					a.spool.sweepOnce(0)
				}
				st, fh := a.c.lookup("/x")
				if st != stOK {
					t.Fatalf("LOOKUP /x status %d", st)
				}
				syn, err := a.srv.Handler().export.inode(fh)
				if err != nil || !syntheticInode(syn) {
					t.Fatalf("lookup /x inode = %x, err = %v", syn, err)
				}
				a.steps(stepMove("y", "x"))
				if p, ok := a.store.SyntheticHandlePath(syn); ok {
					t.Errorf("after mv y x: SyntheticHandlePath(%x) = %q, true; want forgotten", syn, p)
				}
				if rst, body := a.c.readBy(fh); rst == stOK {
					t.Errorf("READ on overwritten synthetic handle succeeded (len=%d, eq y=%v); want STALE", len(body), bytes.Equal(body, moveBackup))
				}
				if mode == "shadowed_offline" {
					a.online()
				}
				a.uploads(true)
				a.nothingWaits(20 * time.Second)
				switch mode {
				case "standalone", "standalone_from_save":
					if body, _ := a.serverFile("x"); !bytes.Equal(body, moveBackup) {
						t.Errorf("server x len = %d, want moveBackup (%d)", len(body), len(moveBackup))
					}
				case "shadowed_beside", "shadowed_offline":
					// Teammate's unread /x must remain intact while y lands in a conflict copy.
					if body, _ := a.serverFile("x"); !bytes.Equal(body, teamTheirs) {
						t.Errorf("server x len = %d, want teamTheirs (%d)", len(body), len(teamTheirs))
					}
					names, _ := a.server()
					if len(names) != 2 {
						t.Errorf("server files = %q, want 2 files (x and conflict copy of y)", names)
					}
				}
			})
		})
	}
}
