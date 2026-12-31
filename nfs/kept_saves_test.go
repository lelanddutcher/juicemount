//go:build linux || darwin

package nfs

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A program renames a file of the server over a save that waits, and there is no link. The
// server follows later, or says no. The text of the save is never lost, and nobody sees a
// failed save that is none (kept_saves.go).

var keptNotes = []byte("notes ")

// keptAll is every failed save that the person sees: name -> its bytes.
func (a *offlineApp) keptAll() map[string]string {
	a.t.Helper()
	list, err := a.spool.FailedSaves()
	if err != nil {
		a.t.Fatal(err)
	}
	all := map[string]string{}
	for _, f := range list {
		body, err := os.ReadFile(f.file)
		if err != nil || f.Kind != FailedKept {
			a.t.Errorf("%s is listed as %q: %v", f.Path, f.Kind, err)
		}
		all[f.Path] = string(body)
	}
	status, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil {
		a.t.Fatal(err)
	}
	if status.FailedFiles != len(list) {
		a.t.Errorf("the menu counts %d failed saves, and the list has %d", status.FailedFiles, len(list))
	}
	return all
}

// keptIs compares the list of failed saves with name, body, name, body.
func (a *offlineApp) keptIs(when string, want ...string) {
	a.t.Helper()
	got := a.keptAll()
	ok := len(got) == len(want)/2
	for i := 0; i < len(want); i += 2 {
		ok = ok && got[want[i]] == want[i+1]
	}
	if !ok {
		a.t.Errorf("%s: the list of failed saves is %q, want %q; %s", when, got, want, a.rows())
	}
}

// showsSoon is shows, once the list of this Mac has followed: the record of a move ends a
// moment before that.
func (a *offlineApp) showsSoon(when string, want map[string][]byte) {
	a.t.Helper()
	untilTrue(a.t, when+": the list follows the server", func() bool {
		infos, err := (&juiceFS{handler: a.srv.Handler()}).ReadDir("")
		if err != nil || len(infos) != len(want) {
			return false
		}
		return !slices.ContainsFunc(infos, func(fi os.FileInfo) bool {
			body, ok := want[fi.Name()]
			return !ok || fi.Size() != int64(len(body))
		})
	})
	a.shows(when, want)
}

// spoolHas: the folder of the local copies has n files, and used bytes count as room.
func (a *offlineApp) spoolHas(when string, n int, used int64) {
	a.t.Helper()
	files, err := os.ReadDir(filepath.Join(a.dir, "spool", SpoolFilesSubdir))
	if err != nil || len(files) != n {
		a.t.Errorf("%s: %d local copies (%v), want %d; %s", when, len(files), err, n, a.rows())
	}
	// The room is free a moment after the record has ended.
	got := a.spool.used.Load()
	for end := time.Now().Add(5 * time.Second); got != used && time.Now().Before(end); got = a.spool.used.Load() {
		time.Sleep(5 * time.Millisecond)
	}
	if got != used {
		a.t.Errorf("%s: %d bytes of the room are taken, want %d", when, got, used)
	}
}

// removedThere: a teammate removes name while this Mac has no link.
func (a *offlineApp) removedThere(name string) {
	if a.cl != nil {
		a.gone(name)
		return
	}
	a.behindTheLink(func() error { return os.Remove(filepath.Join(a.nas, name)) })
}

// refused: the server refuses each rename of these files until the app gives up.
func (a *offlineApp) refused(names ...string) (end func()) {
	giveUpAfter(a.t, 100*time.Millisecond, 10*time.Second)
	var no atomic.Pointer[syscall.Errno]
	eacces := syscall.EACCES
	no.Store(&eacces)
	refuses(a.t, &no, func(name string) bool { return slices.Contains(names, name) })
	return func() {
		a.t.Helper()
		untilTrue(a.t, "the app gives up", func() bool {
			a.drainer.wakeNonBlocking()
			gaveUp := true
			a.spool.eachMove(func(m metadata.WaitingMove) bool { gaveUp = m.Home != "" && m.To == m.Home; return gaveUp })
			return gaveUp
		})
		no.Store(nil)
	}
}

// saveUnderAMove: x.json has a save that waits, and a file of the server takes its name.
func (a *offlineApp) saveUnderAMove(over bool, cut func()) {
	a.t.Helper()
	a.onServer("/theirs.json", teamTheirs)
	a.known("theirs.json")
	if over {
		a.onServer("/x.json", teamOld)
		a.known("x.json")
	}
	a.uploads(false)
	a.saveByRename("x.json", keptNotes)
	cut()
	if st := a.c.renameStatus("/theirs.json", "/x.json"); st != stOK {
		a.t.Fatalf("status %d; %v", st, a.c.log)
	}
	a.keptIs("while the move waits")
	a.spoolHas("while the move waits", 1, int64(len(keptNotes)))
}

func TestOfflineMoveOverASaveThatWaits(t *testing.T) {
	notes := string(keptNotes)
	for _, end := range []struct {
		name string
		act  func(a *offlineApp, over bool) (then func())
		want map[string][]byte // on the server, without the old x.json
		old  bool              // the old x.json stays
		kept []string
	}{
		{"the server makes it", nil, map[string][]byte{"x.json": teamTheirs}, false, nil},
		{"the server refuses it", func(a *offlineApp, _ bool) func() { return a.refused("theirs.json") },
			map[string][]byte{"theirs.json": teamTheirs}, true, []string{"x.json", notes}},
		{"a teammate has removed the file", func(a *offlineApp, _ bool) func() { a.removedThere("theirs.json"); return nil },
			map[string][]byte{}, true, []string{"x.json", notes}},
		{"the answer of the server gets lost", func(a *offlineApp, _ bool) func() {
			lost := false
			onSettle(a.t, func(after bool, call, name string) error {
				if after && call == "rename" && !lost {
					lost = true
					return os.ErrDeadlineExceeded
				}
				return nil
			})
			return nil
		}, map[string][]byte{"x.json": teamTheirs}, false, nil},
	} {
		for _, over := range []bool{false, true} {
			for _, stop := range []string{"no stop", "restart", "kill"} {
				t.Run(fmt.Sprintf("%s, over a version of the server=%v, %s", end.name, over, stop), func(t *testing.T) {
					eachEngine(t, func(t *testing.T, a *offlineApp) {
						a.saveUnderAMove(over, a.offline)
						var then func()
						if end.act != nil {
							then = end.act(a, over)
						}
						switch stop {
						case "restart":
							a.restart()
						case "kill":
							a.kill()
						}
						a.keptIs("after the start")
						a.spoolHas("after the start", 1, int64(len(keptNotes)))
						a.uploads(true)
						a.online()
						if then != nil {
							then()
						}
						want := map[string][]byte{}
						for name, body := range end.want {
							want[name] = body
						}
						if over && end.old {
							want["x.json"] = teamOld
						}
						a.ends(want)
						a.showsSoon("at the end", want)
						a.keptIs("at the end", end.kept...)
						a.spoolHas("at the end", len(end.kept)/2, 0)
						a.kill()
						a.keptIs("after one more start", end.kept...)
						a.spoolHas("after one more start", len(end.kept)/2, 0)
						if len(end.kept) == 0 {
							return
						}
						res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
						if err != nil || len(res.Saved) != 1 {
							t.Fatalf("save to this Mac: %+v, %v", res, err)
						}
						if body, err := os.ReadFile(res.Saved[0].File); err != nil || string(body) != notes {
							t.Errorf("the file on this Mac has %q, %v", body, err)
						}
						a.keptIs("after the way out")
					})
				})
			}
		}
	}
}

// The link dies in the moment of the rename, and the app goes on alone.
func TestLinkDiesInAMoveOverASaveThatWaits(t *testing.T) {
	for _, over := range []bool{false, true} {
		for _, k := range []struct{ made, refused bool }{{true, false}, {false, false}, {false, true}} {
			t.Run(fmt.Sprintf("over a version of the server=%v, made=%v, refused later=%v", over, k.made, k.refused), func(t *testing.T) {
				a := startOfflineDirectApp(t) // the dead mount of the tests answers the look before
				a.saveUnderAMove(over, func() { a.linkDies(k.made) })
				var then func()
				want, kept := map[string][]byte{"x.json": teamTheirs}, []string(nil)
				if k.refused {
					then = a.refused("theirs.json")
					want, kept = map[string][]byte{"theirs.json": teamTheirs}, []string{"x.json", string(keptNotes)}
					if over {
						want["x.json"] = teamOld
					}
				}
				a.uploads(true)
				a.linkComesBack()
				if then != nil {
					then()
				}
				a.ends(want)
				a.showsSoon("at the end", want)
				a.keptIs("at the end", kept...)
				a.spoolHas("at the end", len(kept)/2, 0)
			})
		}
	}
}

// The program goes on after the move. What it ends itself does not come back; everything
// else does, when the server refuses. Without a refusal nothing is listed.
func TestStepsAfterAMoveOverASaveThatWaits(t *testing.T) {
	type files = map[string][]byte
	notes, more := string(keptNotes), "more notes"
	tmp := func(name, body string) []moveStep {
		return []moveStep{stepSave(name+".tmp", []byte(body)), stepMove(name+".tmp", name)}
	}
	for _, k := range []struct {
		name  string
		steps []moveStep
		no    []string // the server refuses the renames of these
		gone  string   // or a teammate has removed this
		want  files    // then
		kept  []string
		done  files // when the server follows
	}{
		{"a second save over it", tmp("x", more), []string{"f"}, "",
			files{"f": moveOld, "g": moveBackup, "x": []byte(more)}, nil, files{"g": moveBackup, "x": []byte(more)}},
		{"a second save in place", []moveStep{stepSave("x", []byte(more))}, []string{"f"}, "",
			files{"f": moveOld, "g": moveBackup, "x": []byte(more)}, nil, files{"g": moveBackup, "x": []byte(more)}},
		{"a second file over it, refused", []moveStep{stepMove("g", "x")}, []string{"f", "g"}, "",
			files{"f": moveOld, "g": moveBackup}, []string{"x", notes}, files{"x": moveBackup}},
		{"a second file over it, gone", []moveStep{stepMove("g", "x")}, []string{"f"}, "g",
			files{"f": moveOld}, []string{"x", notes}, files{"x": moveBackup}},
		{"a second file over it, only the first is refused", []moveStep{stepMove("g", "x")}, []string{"f"}, "",
			nil, nil, files{"x": moveBackup}},
		{"it moves on", []moveStep{stepMove("x", "y")}, []string{"f"}, "",
			files{"f": moveOld, "g": moveBackup}, []string{"x", notes}, files{"g": moveBackup, "y": moveOld}},
		{"it moves on over another save", append(tmp("y", more), stepMove("x", "y")), []string{"f"}, "",
			files{"f": moveOld, "g": moveBackup}, []string{"x", notes, "y", more}, files{"g": moveBackup, "y": moveOld}},
		{"it moves back", []moveStep{stepMove("x", "f")}, []string{"f"}, "",
			nil, nil, files{"f": moveOld, "g": moveBackup}},
		{"it moves back, gone", []moveStep{stepMove("x", "f")}, nil, "f",
			files{"g": moveBackup}, []string{"x", notes}, files{"f": moveOld, "g": moveBackup}},
		{"it moves back over a save, gone", append(tmp("f", more), stepMove("x", "f")), nil, "f",
			files{"g": moveBackup}, []string{"x", notes, "f", more}, files{"f": moveOld, "g": moveBackup}},
		{"another file moves back over a save, gone", append([]moveStep{stepMove("g", "h")}, append(tmp("g", more), stepMove("h", "g"))...), nil, "g",
			files{"x": moveOld}, []string{"g", more}, files{"g": moveBackup, "x": moveOld}},
		{"it is deleted", []moveStep{stepRemove("x")}, []string{"f"}, "",
			nil, nil, files{"g": moveBackup}},
		{"it is deleted, gone", []moveStep{stepRemove("x")}, nil, "f",
			files{"g": moveBackup}, nil, files{"g": moveBackup}},
		{"it is deleted, and its first name has a new save", append(tmp("f", more), stepRemove("x")), nil, "",
			nil, nil, files{"f": []byte(more), "g": moveBackup}},
		{"a program saves as TextEdit does", textEditSaves("x", []byte(more), false), []string{"f"}, "",
			nil, nil, files{"g": moveBackup, "x": []byte(more)}},
		{"a program saves as Blender does", blenderSaves("x", []byte(more)), nil, "f",
			files{"g": moveBackup, "x": []byte(more)}, []string{"x", notes}, files{"g": moveBackup, "x": []byte(more), "x1": moveOld}},
	} {
		for _, no := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, the server says no=%v", k.name, no), func(t *testing.T) {
				onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
					for _, kill := range []bool{false, true} {
						a := start(t)
						a.onServer("/f", moveOld)
						a.onServer("/g", moveBackup)
						a.offline()
						a.steps(tmp("x", notes)...)
						a.steps(stepMove("f", "x"))
						if kill {
							a.kill()
						}
						for _, s := range k.steps {
							a.steps(s)
							if kill {
								a.spool.sweepOnce(0)
								a.kill()
							}
						}
						a.keptIs("offline")
						want, kept, then := k.done, []string(nil), func() {}
						if no && k.want != nil {
							want, kept = k.want, k.kept
						}
						if no && len(k.no) > 0 {
							then = a.refused(k.no...)
						}
						if no && k.gone != "" {
							a.removedThere(k.gone)
						}
						a.online()
						if no && k.want == nil {
							// The program ended the save itself: the list stays empty, whatever the server does.
							then()
							a.nothingWaits(20 * time.Second)
						} else {
							then()
							a.ends(want)
							a.showsSoon("at the end", want)
						}
						a.keptIs("at the end", kept...)
						a.spoolHas("at the end", len(kept)/2, 0)
					}
				})
			})
		}
	}
}

// A teammate has the name on the server. The moved file goes beside it, so the server has
// followed, and the save ends.
func TestMoveOverASaveBesideATeammate(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.saveUnderAMove(false, a.offline)
		put := func() error { a.teammate("x.json", teamMine); return nil }
		if a.cl != nil {
			_ = put()
		} else {
			a.behindTheLink(put)
		}
		a.uploads(true)
		a.online()
		a.nothingWaits(20 * time.Second)
		untilTrue(t, "this Mac lists both", func() bool {
			infos, err := (&juiceFS{handler: a.srv.Handler()}).ReadDir("")
			if err != nil || len(infos) != 2 {
				return false
			}
			return slices.ContainsFunc(infos, func(fi os.FileInfo) bool {
				return fi.Name() == "x.json" && fi.Size() == int64(len(teamMine))
			})
		})
		a.beside("x.json", teamMine, teamTheirs)
		a.keptIs("at the end")
		a.spoolHas("at the end", 0, 0)
	})
}

// A file that another one was to replace goes back, because that one does not come. What the
// program ended before stays ended.
func TestFileGoesBackWithoutTheSaveThatItHadReplaced(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/f", moveOld)
	a.onServer("/g", moveBackup)
	a.offline()
	a.steps(stepSave("x", keptNotes), stepMove("f", "x"), stepRemove("x"), stepMove("g", "f"))
	var f, g metadata.WaitingMove
	a.spool.eachMove(func(m metadata.WaitingMove) bool {
		if m.Shown == "f" {
			f = m
		} else {
			g = m
		}
		return true
	})
	if len(f.Kept) != 1 {
		t.Fatalf("setup: %+v", f)
	}
	f.Home, f.Places = "f", []string{".between"}
	if err := a.spool.putMoves([]metadata.WaitingMove{f}); err != nil {
		t.Fatal(err)
	}
	if err := a.drainer.doesNotCome(g); err != nil {
		t.Fatal(err)
	}
	if now, ok := a.spool.moveOf(f.File.Ino); !ok || now.To != "f" || len(now.Kept) != 0 {
		t.Errorf("the record is %+v, %v", now, ok)
	}
	a.spoolHas("then", 0, 0)
	a.keptIs("then")
}

// The start does not report a kept save as a file that nobody knows.
func TestStartKnowsAKeptSave(t *testing.T) {
	a := startOfflineApp(t)
	a.saveUnderAMove(false, a.offline)
	a.stop()
	store, err := metadata.Open(filepath.Join(a.dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(filepath.Join(a.dir, "spool"), 1<<30, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	report, err := spool.RecoverOnBoot(t.Context())
	if err != nil || report.SetAside != 0 || spool.used.Load() != int64(len(keptNotes)) {
		t.Errorf("%+v, %v, %d bytes of the room", report, err, spool.used.Load())
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	a.run()
}

// The list of this Mac has lost the moved file, so the start gives the move up.
func TestStartGivesUpAMoveOverASave(t *testing.T) {
	a := startOfflineApp(t)
	a.saveUnderAMove(false, a.offline)
	if err := a.store.Delete("x.json"); err != nil {
		t.Fatal(err)
	}
	a.kill()
	a.keptIs("after the start", "x.json", string(keptNotes))
	a.spoolHas("after the start", 1, 0)
	if n := a.spool.movesWaiting(); n != 0 {
		t.Errorf("%d moves wait", n)
	}
	a.uploads(true)
	a.online()
	a.ends(map[string][]byte{"theirs.json": teamTheirs})
	a.keptIs("at the end", "x.json", string(keptNotes))
}

// Teammates hear of no rename when the file is back under the name that it always had there.
func TestMoveBackOverASaveTellsNobody(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/f", moveOld)
	a.known("f")
	a.offline()
	a.steps(stepMove("f", "y"), stepSave("f", keptNotes), stepMove("y", "f"))
	a.keptIs("offline")
	hear := func(e metadata.MetadataEvent) { t.Errorf("teammates hear %s %s %s", e.Op, e.OldPath, e.Path) }
	a.srv.Handler().hearEvent.Store(&hear)
	a.online()
	a.ends(map[string][]byte{"f": moveOld})
	a.keptIs("at the end")
	a.spoolHas("at the end", 0, 0)
}

// The folder of the save is not on the server yet and gets another name. The person knows
// the save under the new one.
func TestFolderOfAKeptSaveIsRenamed(t *testing.T) {
	for _, kill := range []bool{false, true} {
		t.Run(fmt.Sprintf("a stop=%v", kill), func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/f", moveOld)
			a.offline()
			if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll("née", 0o755); err != nil {
				t.Fatal(err)
			}
			a.steps(stepSave("née/x", keptNotes), stepMove("f", "née/x"), stepMove("née", "later"))
			if kill {
				a.kill()
			}
			a.keptIs("offline")
			then := a.refused("f")
			a.online()
			then()
			a.nothingWaits(20 * time.Second)
			a.keptIs("at the end", "later/x", string(keptNotes))
		})
	}
}

// The database refuses to end the save, or the disk is full. The program hears an error,
// and nothing has changed, here or for the server.
func TestMoveOverASaveThatFailsHere(t *testing.T) {
	for what, step := range map[string]string{
		"the row of the save": "BEFORE DELETE ON spool_entries",
		"the line for it":     "BEFORE INSERT ON set_aside_files",
		"the record":          "BEFORE UPDATE OF kept ON waiting_moves WHEN NEW.kept<>'[]'",
	} {
		t.Run(what, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/theirs.json", teamTheirs)
				a.known("theirs.json")
				a.uploads(false)
				a.saveByRename("x.json", keptNotes)
				a.offline()
				if _, err := a.store.DB().Exec("CREATE TRIGGER fails " + step + " BEGIN SELECT RAISE(ABORT,'the disk is full'); END"); err != nil {
					t.Fatal(err)
				}
				if st := a.c.renameStatus("/theirs.json", "/x.json"); st == stOK {
					t.Error("the rename is made")
				}
				if _, err := a.store.DB().Exec("DROP TRIGGER fails"); err != nil {
					t.Fatal(err)
				}
				want := map[string][]byte{"x.json": keptNotes, "theirs.json": teamTheirs}
				a.shows("after the error", want)
				if n := a.spool.movesWaiting(); n != 0 {
					t.Errorf("%d moves wait", n)
				}
				a.spoolHas("after the error", 1, int64(len(keptNotes)))
				a.uploads(true)
				a.online()
				a.ends(want)
				a.keptIs("at the end")
			})
		})
	}
}

// The app dies in the middle of the move: after the record of it, or after the end of the
// save and before the list of this Mac has the new name.
func TestMoveOverASaveIsCutOff(t *testing.T) {
	for _, gone := range []bool{false, true} {
		for _, step := range []string{"the record", "the save"} {
			t.Run(fmt.Sprintf("after %s, a teammate has removed the file=%v", step, gone), func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/theirs.json", teamTheirs)
				a.known("theirs.json")
				a.uploads(false)
				a.saveByRename("x.json", keptNotes)
				a.offline()
				h := a.srv.Handler()
				c, err := h.moveAlone("theirs.json", "x.json", a.store.LookupByPath("theirs.json"), a.store.LookupByPath("x.json"), localSave{})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := c.record("x.json"); err != nil {
					t.Fatal(err)
				}
				want, kept := map[string][]byte{"x.json": keptNotes}, []string(nil)
				if !gone {
					want["theirs.json"] = teamTheirs
				}
				if step == "the save" {
					if err := h.keepReplaced("x.json"); err != nil {
						t.Fatal(err)
					}
					want = map[string][]byte{"x.json": teamTheirs}
					if gone {
						want, kept = map[string][]byte{}, []string{"x.json", string(keptNotes)}
					}
				}
				a.kill()
				a.keptIs("after the start")
				a.spoolHas("after the start", 1, int64(len(keptNotes)))
				if step == "the save" {
					a.shows("after the start", map[string][]byte{"x.json": teamTheirs})
				}
				if gone {
					a.removedThere("theirs.json")
				}
				a.uploads(true)
				a.online()
				a.nothingWaits(20 * time.Second)
				a.ends(want)
				a.keptIs("at the end", kept...)
			})
		}
	}
}

// The local copy of a kept save goes away after the disk knows why, and before its line:
// a stop between the two leaves no file that nothing names.
func TestKeptSaveGoesAwayInOrder(t *testing.T) {
	a := startOfflineApp(t)
	a.saveUnderAMove(false, a.offline)
	var file string
	a.spool.eachMove(func(m metadata.WaitingMove) bool { file = m.Kept[0]; return true })
	flush, there := testFlushLog, false
	defer func() { testFlushLog = flush }()
	testFlushLog = func(s *metadata.Store) error {
		_, err := os.Stat(file)
		there = err == nil
		return flush(s)
	}
	if _, err := a.store.DB().Exec("CREATE TRIGGER fails BEFORE DELETE ON set_aside_files BEGIN SELECT RAISE(ABORT,'the app stops'); END"); err != nil {
		t.Fatal(err)
	}
	var m metadata.WaitingMove
	a.spool.eachMove(func(w metadata.WaitingMove) bool { m = w; return true })
	if err := a.spool.dropKept(&m); err == nil || !there {
		t.Errorf("ended with %v, the copy was there at the flush: %v", err, there)
	}
	a.kill()
	a.keptIs("after the start")
	a.spoolHas("after the start", 0, 0)
	if _, err := a.store.DB().Exec("DROP TRIGGER fails"); err != nil {
		t.Fatal(err)
	}
	a.uploads(true)
	a.online()
	a.ends(map[string][]byte{"x.json": teamTheirs})
	a.keptIs("at the end")
}

// A file without bytes has no text, and a preview is made again: nothing is kept.
func TestMoveOverASaveWithoutAText(t *testing.T) {
	for name, body := range map[string][]byte{"x.json": nil, ".juicemount/derivatives/p.jpg": keptNotes} {
		t.Run(filepath.Base(name), func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/f", moveOld)
			a.offline()
			e, err := a.spool.OpenWrite(name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.WriteAt(body, 0); err != nil {
				t.Fatal(err)
			}
			m, known := a.srv.Handler().fileOnServer(a.spool, "f", a.store.LookupByPath("f"), localSave{})
			m.To = name
			if err := a.spool.putMoves([]metadata.WaitingMove{m}); err != nil || !known {
				t.Fatal(err, known)
			}
			if err := a.srv.Handler().keepReplaced(name); err != nil {
				t.Fatal(err)
			}
			a.spoolHas(name, 0, 0)
			if err := a.spool.putMoves(nil, m.File.Ino); err != nil {
				t.Fatal(err)
			}
			a.keptIs(name)
		})
	}
}

// A part of the save is on the server already, in its hidden file. It stays there as long
// as the save does, and the person gets the whole file.
func TestMoveOverALargeSaveThatWaits(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for _, gone := range []bool{false, true} {
		for _, stop := range []bool{false, true} {
			t.Run(fmt.Sprintf("a teammate has removed the file=%v, a stop=%v", gone, stop), func(t *testing.T) {
				eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/theirs.mov", teamTheirs)
					a.known("theirs.mov")
					fh := a.created("x.mov")
					a.put(fh, 0, body[:testHalf])
					a.movedAlready("x.mov")
					a.offline()
					// The program changes its beginning, which is on the server only.
					again := patternedPayload(1<<20, 5)
					a.put(fh, 0, again)
					whole := append(slices.Clone(again), body[len(again):testHalf]...)
					if st := a.c.renameStatus("/theirs.mov", "/x.mov"); st != stOK {
						t.Fatal(st, a.c.log)
					}
					a.keptIs("while the move waits")
					if used := a.spool.used.Load(); used <= 0 || used > testRoom {
						t.Errorf("%d bytes of the room are taken", used)
					}
					used := a.spool.used.Load()
					if stop {
						a.kill()
						a.smallRoom()
						// The start counts what the disk has. macOS can have written the last freed
						// part back to it, so that can be more than before.
						var real int64
						a.spool.eachMove(func(m metadata.WaitingMove) bool {
							f, err := os.Open(m.Kept[0])
							if err != nil {
								t.Fatal(err)
							}
							defer f.Close()
							real = testHalf - extentBytes(holesOf(f, testHalf))
							return true
						})
						if now := a.spool.used.Load(); now != real || now < used || now >= testHalf {
							t.Errorf("after the start %d bytes of the room are taken, the disk has %d, before it were %d", now, real, used)
						}
						a.keptIs("after the start")
					}
					if !gone {
						a.online()
						a.allSent(map[string][]byte{"x.mov": teamTheirs})
						a.keptIs("at the end")
						a.spoolHas("at the end", 0, 0)
						return
					}
					a.removedThere("theirs.mov")
					a.online()
					untilTrue(t, "the move ends", func() bool { a.send(); return a.spool.movesWaiting() == 0 })
					a.spoolHas("then", 1, 0)
					res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
					if err != nil || len(res.Saved) != 1 {
						t.Fatalf("save to this Mac: %+v, %v", res, err)
					}
					if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, whole) {
						t.Errorf("the file on this Mac has %d bytes, %v", len(got), err)
					}
					a.allSent(map[string][]byte{})
				})
			})
		}
	}
}

// The app sends a second part of the save at the moment of the move. It still knows then how
// much of the local copy it has freed, and gives back that much room, and no more.
func TestMoveOverALargeSaveWhileAPartGoesUp(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/theirs.mov", teamTheirs)
		a.known("theirs.mov")
		sent, there, goOn := atomic.Int32{}, make(chan struct{}), make(chan struct{})
		at := func(step string, _ *SpoolEntry) {
			if step == "sent" && sent.Add(1) == 2 {
				close(there)
				select {
				case <-goOn:
				case <-time.After(20 * time.Second):
				}
			}
		}
		testFrontStep.Store(&at)
		fh, body := a.created("x.mov"), patternedPayload(testLarge, 1)
		written := make(chan struct{})
		go func() { // it needs more room than there is, and hears of the move
			defer close(written)
			for off := 0; off < len(body); off += 1 << 20 {
				if _, _, ok := a.c.writeAt(fh, off, body[off:off+1<<20]); !ok {
					return
				}
			}
		}()
		<-there
		other := a.dial()
		a.offline()
		if st := other.renameStatus("/theirs.mov", "/x.mov"); st != stOK {
			t.Fatal(st, other.log)
		}
		used := a.spool.used.Load()
		close(goOn)
		<-written
		var busy bool
		untilTrue(t, "the part is over", func() bool {
			busy = false
			a.spool.fronts.busy.Range(func(any, any) bool { busy = true; return false })
			return !busy
		})
		a.spool.eachMove(func(m metadata.WaitingMove) bool {
			if fi, err := os.Stat(m.Kept[0]); err != nil || a.spool.localBytes(m.Kept[0], fi.Size()) != used {
				t.Errorf("the copy counts as %d bytes, and it took %d; %v", a.spool.localBytes(m.Kept[0], fi.Size()), used, err)
			}
			return true
		})
		a.online()
		a.allSent(map[string][]byte{"x.mov": teamTheirs})
	})
}

// The upload of the save has begun when the link dies, so the server can have its bytes
// under the name. They leave it for the moved file, which then does not come.
func TestMoveOverASaveWhoseUploadHasBegun(t *testing.T) {
	type files = map[string][]byte
	for _, k := range []struct{ upload, moved string }{{"n", "x"}, {"x", "y"}} {
		for _, no := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s over %s, refused=%v", k.moved, k.upload, no), func(t *testing.T) {
				a := startSentApp(t, startOfflineApp)
				at := files{"x": moveOld, "y": moveBackup}
				for name, body := range at {
					a.onServer("/"+name, body)
					a.known(name)
				}
				a.offline()
				a.steps(stepSave(k.upload, moveSaves[0]))
				a.begunUpload(k.upload, nil)
				a.steps(stepMove(k.moved, k.upload))
				a.keptIs("offline")
				a.restart()
				if !no {
					a.online()
					at[k.upload] = at[k.moved]
					delete(at, k.moved)
					a.treeIs(at)
					a.keptIs("at the end")
					a.spoolHas("at the end", 0, 0)
					return
				}
				then := a.refused(k.moved)
				a.online()
				then()
				a.nothingWaits(20 * time.Second)
				a.keptIs("at the end", k.upload, string(moveSaves[0]))
				if got := a.tree()[k.moved]; !bytes.Equal(got, at[k.moved]) {
					t.Errorf("the server's %s has %d bytes", k.moved, len(got))
				}
			})
		}
	}
}

// An app from before opens the database while a move waits. It does not know that the move
// keeps the save: it shows the save, with its name, and nothing is lost. A database from
// before gets the new column.
func TestKeptSaveAndAnOlderApp(t *testing.T) {
	a := startOfflineApp(t)
	a.saveUnderAMove(false, a.offline)
	db := a.store.DB()
	var name, file, reason string
	if err := db.QueryRow(`SELECT path,file,reason FROM set_aside_files`).Scan(&name, &file, &reason); err != nil || name != "x.json" || !strings.Contains(reason, file) {
		t.Errorf("the older app shows %q, %q, %q, %v", name, file, reason, err)
	}
	// The older app moves the file on, in its own words, and does not end the kept save.
	if _, err := db.Exec(`INSERT INTO waiting_moves(inode, shown, places, to_name, mtime_ns, ctime_ns, size, ended_ns, moved_ns, home, created_at)
 SELECT inode, shown, places, 'y.json', mtime_ns, ctime_ns, size, ended_ns, moved_ns, home, created_at FROM waiting_moves WHERE true
 ON CONFLICT(inode) DO UPDATE SET to_name=excluded.to_name`); err != nil {
		t.Fatal(err)
	}
	moves, err := a.spool.Meta().WaitingMoves()
	if err != nil || len(moves) != 1 || moves[0].To != "y.json" || !slices.Equal(moves[0].Kept, []string{file}) {
		t.Errorf("the record is %+v, %v", moves, err)
	}
	if _, err := db.Exec(`UPDATE waiting_moves SET to_name='x.json'`); err != nil {
		t.Fatal(err)
	}
	// The older app ends the record. The save stays on the list.
	if _, err := db.Exec(`DELETE FROM waiting_moves`); err != nil {
		t.Fatal(err)
	}
	a.keptIs("after the older app", "x.json", string(keptNotes))
	if _, err := db.Exec(`ALTER TABLE waiting_moves DROP COLUMN kept`); err != nil {
		t.Fatal(err)
	}
	a.kill()
	a.keptIs("with the database of the older app", "x.json", string(keptNotes))
	if _, err := a.spool.Meta().WaitingMoves(); err != nil {
		t.Error(err)
	}
}

// ---- the random run --------------------------------------------------------

// keptModel says what a person expects of each text. A file of the server has the texts
// behind it that its moves replaced.
type keptModel struct {
	at     map[string]string   // name -> the text that this Mac shows there
	over   map[string]string   // name -> the file of the server that the save there replaces
	behind map[string][]string // file of the server -> texts
	home   map[string]string   // file of the server -> its name there
}

func (m *keptModel) isFile(text string) bool { _, ok := m.home[text]; return ok }

func (m *keptModel) save(name, text string) {
	if was := m.at[name]; m.isFile(was) {
		m.over[name] = was
	}
	delete(m.behind, m.over[name]) // the program saved over the name: it wants none of them
	m.at[name] = text
}

func (m *keptModel) move(from, to string) {
	text, there := m.at[from], m.at[to]
	carrier := text
	if !m.isFile(text) {
		carrier = m.over[from]
	}
	var texts []string
	if m.isFile(text) {
		texts = m.behind[text]
		switch {
		case m.isFile(there):
			texts = append(texts, m.behind[there]...)
		case there != "":
			texts = append(texts, there)
		}
	}
	delete(m.behind, there)
	delete(m.over, to)
	delete(m.over, from)
	delete(m.at, from)
	m.at[to] = text
	if carrier != "" {
		m.behind[carrier] = texts
		if carrier != text {
			m.over[to] = carrier
		}
	}
}

func (m *keptModel) remove(name string) {
	delete(m.behind, m.at[name])
	delete(m.at, name)
	delete(m.over, name)
}

// Saves, moves and deletes without a link, in any order, with stops of the app. Then the
// link is back, the server refuses some moves, and teammates have changed some names. No
// text is lost, and none is listed that the program ended itself or that is on the server.
//
// JM_KEPT_ROUNDS and JM_KEPT_SEED: more of it.
func TestAnyStepsWithMovesOverSaves(t *testing.T) {
	number := func(name string, or int) int {
		if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
			return n
		}
		return or
	}
	first := number("JM_KEPT_SEED", 1)
	var sum keptCount
	for seed := first; seed < first+number("JM_KEPT_ROUNDS", 12); seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) { sum.add(keptRound(t, int64(seed))) })
	}
	t.Logf("%+v", sum)
}

type keptCount struct{ steps, made, refusedHere, behind, listed, stops, refusedThere, removed, taken int }

func (c *keptCount) add(o keptCount) {
	c.steps += o.steps
	c.made += o.made
	c.refusedHere += o.refusedHere
	c.behind += o.behind
	c.listed += o.listed
	c.stops += o.stops
	c.refusedThere += o.refusedThere
	c.removed += o.removed
	c.taken += o.taken
}

func keptRound(t *testing.T, seed int64) (count keptCount) {
	rng := rand.New(rand.NewSource(seed))
	a := startOfflineAppOn(t, seed%2 == 0)
	m := &keptModel{map[string]string{}, map[string]string{}, map[string][]string{}, map[string]string{}}
	names := []string{"a", "b", "c", "d", "e"}
	for _, name := range names[:3] {
		text := fmt.Sprintf("file %s of the server, %s", name, strings.Repeat(name, 20+rng.Intn(20)))
		a.onServer("/"+name, []byte(text))
		if rng.Intn(2) == 0 {
			a.known(name)
		}
		m.at[name], m.home[text] = text, name
	}
	a.offline()
	var log []string
	texts := []string{}
	pick := func(good func(text string) bool, or string) string {
		for _, i := range rng.Perm(len(names)) {
			if good(m.at[names[i]]) && rng.Intn(4) > 0 {
				return names[i]
			}
		}
		return or
	}
	for n := range 4 + rng.Intn(10) {
		from, to := names[rng.Intn(len(names))], names[rng.Intn(len(names))]
		count.steps++
		switch what := rng.Intn(20); {
		case what < 7:
			text := fmt.Sprintf("text %d of round %d %s", n, seed, strings.Repeat("x", rng.Intn(30)))
			ok := false
			if rng.Intn(3) > 0 {
				ok = a.c.save("/"+to+".tmp", []byte(text)) && a.c.renameStatus("/"+to+".tmp", "/"+to) == stOK
				if !ok {
					a.c.remove("/" + to + ".tmp")
				}
			} else if m.at[to] == "" || !m.isFile(m.at[to]) {
				ok = a.c.save("/"+to, []byte(text))
			}
			log = append(log, fmt.Sprintf("save %s %q: %v", to, text, ok))
			if ok {
				m.save(to, text)
				texts = append(texts, text)
			}
		case what < 16:
			// Mostly a file of the server, over a save that waits.
			from = pick(func(text string) bool { return m.isFile(text) }, from)
			to = pick(func(text string) bool { return text != "" && !m.isFile(text) }, to)
			if from == to || m.at[from] == "" {
				continue
			}
			st := a.c.renameStatus("/"+from, "/"+to)
			log = append(log, fmt.Sprintf("move %s %s: %d", from, to, st))
			if st != stOK {
				count.refusedHere++
				continue
			}
			count.made++
			m.move(from, to)
		case what < 18:
			if m.at[from] == "" {
				continue
			}
			st := a.c.remove("/" + from)
			log = append(log, fmt.Sprintf("remove %s: %d", from, st))
			if st == stOK {
				m.remove(from)
			}
		default:
			count.stops++
			a.spool.sweepOnce(0) // one that a stop finds unfinished is listed, with or without a move
			if rng.Intn(2) == 0 {
				a.restart()
			} else {
				a.kill()
			}
			log = append(log, "stop")
		}
		if list := a.keptAll(); len(list) != 0 {
			t.Errorf("offline: listed %q", list)
		}
	}
	for _, b := range m.behind {
		count.behind += len(b)
	}
	// What the others do.
	var no []string
	for _, name := range names[:3] {
		switch rng.Intn(4) {
		case 0:
			no = append(no, name)
			count.refusedThere++
		case 1:
			a.removedThere(name)
			log = append(log, "a teammate removes "+name)
			count.removed++
		}
	}
	if free := names[3+rng.Intn(2)]; rng.Intn(3) == 0 {
		put := func() error { a.teammate(free, []byte("a teammate's "+free)); return nil }
		if a.cl != nil {
			_ = put()
		} else {
			a.behindTheLink(put)
		}
		log = append(log, "a teammate makes "+free)
		count.taken++
	}
	log = append(log, fmt.Sprintf("the server refuses %q", no))
	then := func() {}
	if len(no) > 0 {
		then = a.refused(no...)
	}
	for range rng.Intn(3) { // the link comes and goes
		a.online()
		time.Sleep(time.Duration(rng.Intn(30)) * time.Millisecond)
		a.offline()
		if rng.Intn(3) == 0 {
			a.kill()
		}
	}
	a.online()
	then()
	a.nothingWaits(30 * time.Second)
	// The texts, where they are now.
	server, read := a.server()
	on := map[string]string{}
	for _, name := range server {
		on[string(read(name))] = name
		if isAside(name) {
			t.Errorf("the server has %s", name)
		}
	}
	listed := map[string]bool{}
	saves, err := a.spool.FailedSaves()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range saves {
		body, err := os.ReadFile(f.file)
		if err != nil {
			t.Error(f.Path, err)
		}
		listed[string(body)] = true
	}
	count.listed = len(listed)
	state := map[string]string{}
	for name, text := range m.at {
		state[text] = "shown at " + name
	}
	want := map[string]bool{} // on the list
	for file, behind := range m.behind {
		at, there := on[file]
		name := ""
		for n, text := range m.at {
			if text == file || m.over[n] == file {
				name = n
			}
		}
		came := there && (at == name || strings.HasPrefix(at, name+" (conflict"))
		for _, text := range behind {
			want[text] = !came
			state[text] = fmt.Sprintf("behind %s, which came to %q: %v", m.home[file], name, came)
		}
	}
	for _, text := range texts {
		_, there := on[text]
		_, isBehind := want[text]
		shown := strings.HasPrefix(state[text], "shown")
		switch {
		case shown && !there:
			t.Errorf("LOST: %q, %s, listed %v", text, state[text], listed[text])
		case isBehind && want[text] && !there && !listed[text]:
			t.Errorf("LOST: %q, %s", text, state[text])
		case listed[text] && !want[text]:
			t.Errorf("a false report: %q, %s", text, state[text])
		}
	}
	a.spoolHas("at the end", len(saves), 0)
	if t.Failed() {
		t.Logf("seed %d:\n%s\nserver %q\nlisted %v\n%s", seed, strings.Join(log, "\n"), on, listed, a.rows())
	}
	return count
}
