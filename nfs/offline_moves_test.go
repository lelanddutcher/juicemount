package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Programs that move the old file away before they give its name to the new one,
// while the Mac is offline. The calls are those of macOS on a mount without
// attributes of its own: a file with a "._" file takes that along.

var (
	moveOld, moveTag = patternedPayload(5000, 1), patternedPayload(4096, 2)
	moveBackup       = patternedPayload(4700, 9)
	moveSaves        = [][]byte{patternedPayload(4000, 3), patternedPayload(3000, 4), patternedPayload(4500, 5)}
)

type moveStep struct {
	what string
	run  func(a *offlineApp) bool
}

func stepSave(name string, body []byte) moveStep {
	return moveStep{"save " + name, func(a *offlineApp) bool { return a.c.save("/"+name, body) }}
}

func stepMove(from, to string) moveStep {
	return moveStep{"rename " + from + " " + to, func(a *offlineApp) bool { return a.c.renameStatus("/"+from, "/"+to) == stOK }}
}

func stepRemove(name string) moveStep {
	return moveStep{"remove " + name, func(a *offlineApp) bool { return a.c.remove("/"+name) == stOK }}
}

// textEditSaves: x -> x.sb-N, the new file in, the old one deleted.
func textEditSaves(name string, body []byte, tagged bool) []moveStep {
	away := name + ".sb-1a2b"
	s := []moveStep{stepSave(name+".tmp", body), stepMove(name, away)}
	if tagged {
		s = append(s, stepMove("._"+name, "._"+away))
	}
	s = append(s, stepMove(name+".tmp", name), stepRemove(away))
	if tagged {
		s = append(s, stepRemove("._"+away))
	}
	return s
}

// previewSaves: the program has the old file open, so its delete is a rename to a
// hidden name, and the kernel deletes that when the program closes the file.
func previewSaves(name string, body []byte) []moveStep {
	away, hidden := name+".sb-3c4d", ".nfs.2005111e.4617"
	return []moveStep{stepSave(name+".tmp", body), stepMove(name, away), stepMove(name+".tmp", name), stepMove(away, hidden), stepRemove(hidden)}
}

// blenderSaves keeps the old version as name+"1".
func blenderSaves(name string, body []byte) []moveStep {
	return []moveStep{stepSave(name+"@", body), stepMove(name, name+"1"), stepMove(name+"@", name)}
}

func (a *offlineApp) steps(steps ...moveStep) {
	a.t.Helper()
	for _, s := range steps {
		a.quick(s.what, func() bool { return s.run(a) })
	}
}

func onBothEngines(t *testing.T, run func(t *testing.T, start func(*testing.T) *offlineApp)) {
	t.Run("mount", func(t *testing.T) { run(t, startOfflineApp) })
	t.Run("direct", func(t *testing.T) { run(t, startOfflineDirectApp) })
}

func TestOfflineSaveThatMovesTheOldFileAway(t *testing.T) {
	type files = map[string][]byte
	join := func(parts ...[]moveStep) (all []moveStep) {
		for _, p := range parts {
			all = append(all, p...)
		}
		return all
	}
	for name, tc := range map[string]struct {
		server files
		steps  []moveStep
		want   files
	}{
		"TextEdit":            {files{"x": moveOld}, textEditSaves("x", moveSaves[0], false), files{"x": moveSaves[0]}},
		"TextEdit with a tag": {files{"x": moveOld, "._x": moveTag}, textEditSaves("x", moveSaves[0], true), files{"x": moveSaves[0]}},
		"TextEdit three times": {files{"x": moveOld},
			join(textEditSaves("x", moveSaves[0], false), textEditSaves("x", moveSaves[1], false), textEditSaves("x", moveSaves[2], false)),
			files{"x": moveSaves[2]}},
		"Preview":       {files{"x": moveOld}, previewSaves("x", moveSaves[0]), files{"x": moveSaves[0]}},
		"Preview twice": {files{"x": moveOld}, join(previewSaves("x", moveSaves[0]), previewSaves("x", moveSaves[1])), files{"x": moveSaves[1]}},
		"Blender":       {files{"x": moveOld}, blenderSaves("x", moveSaves[0]), files{"x": moveSaves[0], "x1": moveOld}},
		"Blender with an old backup": {files{"x": moveOld, "x1": moveBackup},
			blenderSaves("x", moveSaves[0]), files{"x": moveSaves[0], "x1": moveOld}},
		"Blender three times with an old backup": {files{"x": moveOld, "x1": moveBackup},
			join(blenderSaves("x", moveSaves[0]), blenderSaves("x", moveSaves[1]), blenderSaves("x", moveSaves[2])),
			files{"x": moveSaves[2], "x1": moveSaves[1]}},
		"mv":                  {files{"x": moveOld}, []moveStep{stepMove("x", "y")}, files{"y": moveOld}},
		"mv and back":         {files{"x": moveOld}, []moveStep{stepMove("x", "y"), stepMove("y", "x")}, files{"x": moveOld}},
		"mv twice":            {files{"x": moveOld}, []moveStep{stepMove("x", "y"), stepMove("y", "z")}, files{"z": moveOld}},
		"mv over":             {files{"x": moveOld, "y": moveBackup}, []moveStep{stepMove("x", "y")}, files{"y": moveOld}},
		"mv and rm":           {files{"x": moveOld}, []moveStep{stepMove("x", "y"), stepRemove("y")}, files{}},
		"two swapped":         {files{"x": moveOld, "y": moveBackup}, []moveStep{stepMove("x", "t"), stepMove("y", "x"), stepMove("t", "y")}, files{"x": moveBackup, "y": moveOld}},
		"in a circle":         {files{"x": moveOld, "y": moveBackup, "z": moveTag}, []moveStep{stepMove("x", "t"), stepMove("y", "x"), stepMove("z", "y"), stepMove("t", "z")}, files{"x": moveBackup, "y": moveTag, "z": moveOld}},
		"one after the other": {files{"x": moveOld, "y": moveBackup}, []moveStep{stepMove("y", "z"), stepMove("x", "y")}, files{"y": moveOld, "z": moveBackup}},
		"moved, then a new file and another one over the moved": {files{"x": moveOld},
			[]moveStep{stepMove("x", "y"), stepSave("x", moveSaves[0]), stepSave("y.tmp", moveSaves[1]), stepMove("y.tmp", "y")},
			files{"x": moveSaves[0], "y": moveSaves[1]}},
		"moved back over the new file": {files{"x": moveOld},
			[]moveStep{stepMove("x", "y"), stepSave("x", moveSaves[0]), stepMove("y", "x")}, files{"x": moveOld}},
		"moved and saved in place": {files{"x": moveOld},
			[]moveStep{stepMove("x", "y"), stepSave("y", moveSaves[0])}, files{"y": moveSaves[0]}},
		"saved in place, then as Blender does": {files{"x": moveOld},
			join([]moveStep{stepSave("x", moveSaves[1])}, blenderSaves("x", moveSaves[0])), files{"x": moveSaves[0], "x1": moveSaves[1]}},
		"saved by rename, then as TextEdit does": {files{"x": moveOld},
			join([]moveStep{stepSave("x.tmp", moveSaves[1]), stepMove("x.tmp", "x")}, textEditSaves("x", moveSaves[0], false)), files{"x": moveSaves[0]}},
		"TextEdit, then the save is deleted": {files{"x": moveOld},
			append(textEditSaves("x", moveSaves[0], false), stepRemove("x")), files{}},
	} {
		t.Run(name, func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				for name, body := range tc.server {
					a.onServer("/"+name, body)
				}
				a.offline()
				a.steps(tc.steps...)
				a.shows("offline", tc.want)
				a.restart()
				a.shows("after a restart", tc.want)
				a.online()
				a.ends(tc.want)
				a.shows("online", tc.want)
				if held := a.held(); len(held) > 0 {
					t.Errorf("names are still held: %q", held)
				}
			})
		})
	}
}

// The first save runs while the app does not know yet that the link is gone. The call
// on its way ends without an answer, and may have happened. The save goes on.
func TestLinkDiesWhileTheOldFileIsMovedAway(t *testing.T) {
	for _, landed := range []bool{false, true} {
		for name, steps := range map[string][]moveStep{
			"TextEdit": textEditSaves("x", moveSaves[0], false),
			"Blender":  blenderSaves("x", moveSaves[0]),
		} {
			t.Run(name+map[bool]string{false: ", not done", true: ", done"}[landed], func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x", moveOld)
				a.known("x")
				a.steps(steps[0]) // the new file is only here
				cut := func(from, to string) error {
					if landed {
						if err := os.Rename(from, to); err != nil {
							t.Error(err)
						}
					}
					a.onRename.Store(nil)
					a.offline()
					return &os.LinkError{Op: "rename", Old: from, New: to, Err: os.ErrDeadlineExceeded}
				}
				a.onRename.Store(&cut)
				for _, s := range steps[1:] {
					if !s.run(a) {
						t.Fatalf("%s failed: %s", s.what, strings.Join(a.c.log, "\n"))
					}
				}
				a.online()
				want := map[string][]byte{"x": moveSaves[0]}
				if name == "Blender" {
					want["x1"] = moveOld
				}
				a.ends(want)
			})
		}
	}
}

func (a *offlineApp) conflictCopies(name string) []string {
	files, _ := filepath.Glob(filepath.Join(a.nas, name+" (conflict*"))
	return files
}

var conflictTag = regexp.MustCompile(` \(conflict [^)]*\)`)

// tree is every file of the server, with "(conflict)" for the name of any conflict
// copy, and its folders with a slash. It looks again when a name moves meanwhile.
func (a *offlineApp) tree() map[string][]byte {
	a.t.Helper()
	all := map[string][]byte{}
	err := os.ErrNotExist
	for end := time.Now().Add(5 * time.Second); errors.Is(err, os.ErrNotExist) && time.Now().Before(end); {
		clear(all)
		err = a.walk(all)
	}
	if err != nil {
		a.t.Fatal(err)
	}
	return all
}

func (a *offlineApp) walk(all map[string][]byte) error {
	return filepath.WalkDir(a.nas, func(p string, e os.DirEntry, err error) error {
		name, _ := filepath.Rel(a.nas, p)
		if err != nil || name == "." {
			return err
		}
		if e.IsDir() {
			all[name+"/"] = nil
			return nil
		}
		name = conflictTag.ReplaceAllString(name, " (conflict)")
		if _, twice := all[name]; twice {
			a.t.Errorf("two files are %q", name)
		}
		all[name], err = os.ReadFile(p)
		return err
	})
}

// treeIs compares the server with want, once nothing waits, and then the list of this
// Mac with the server.
func (a *offlineApp) treeIs(want map[string][]byte) {
	a.t.Helper()
	a.send()
	for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if n := a.waiting(); n != 0 {
		a.t.Errorf("%d changes wait still: %s", n, a.rows())
	}
	all := a.tree()
	for name, body := range want {
		if got, ok := all[name]; !ok {
			a.t.Errorf("the server has no %q; %s", name, a.rows())
		} else if !bytes.Equal(got, body) {
			a.t.Errorf("the server's %q has other bytes", name)
		}
	}
	for name := range all {
		if _, ok := want[name]; !ok {
			a.t.Errorf("the server also has %q", name)
		}
	}
	// Files only, and folder by folder: these tests have no feed that brings a
	// teammate's new folders.
	jfs := &juiceFS{handler: a.srv.Handler()}
	dirs, files := map[string]bool{"": true, "d": true}, map[string]bool{}
	for name := range all {
		if strings.HasSuffix(name, "/") {
			dirs[strings.TrimSuffix(name, "/")] = true
		} else {
			files[name] = true
		}
	}
	var here map[string]bool
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		here = map[string]bool{}
		for dir := range dirs {
			infos, err := jfs.ReadDir(dir)
			if err != nil && !os.IsNotExist(err) {
				a.t.Errorf("list %q: %v", dir, err)
			}
			for _, fi := range infos {
				if !fi.IsDir() {
					here[conflictTag.ReplaceAllString(filepath.Join(dir, fi.Name()), " (conflict)")] = true
				}
			}
		}
		if maps.Equal(here, files) {
			a.copiesAreListed()
			return
		}
	}
	a.t.Errorf("this Mac lists %v, the server has %v", here, files)
}

// copiesAreListed: each conflict copy on the server is in the list that the menu shows.
func (a *offlineApp) copiesAreListed() {
	a.t.Helper()
	status, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil {
		a.t.Fatal(err)
	}
	_ = filepath.WalkDir(a.nas, func(p string, e os.DirEntry, err error) error {
		name, _ := filepath.Rel(a.nas, p)
		if err == nil && strings.Contains(name, " (conflict ") && !slices.ContainsFunc(status.FileConflicts, func(c FileConflictView) bool { return c.ConflictPath == name }) {
			a.t.Errorf("%s is not in the list of conflict copies: %+v", name, status.FileConflicts)
		}
		return err
	})
}

// A teammate changes the names or the bytes while this Mac is offline and a program
// saves by moving the old file away. Each version that somebody made is there in the
// end, and nothing that this Mac has not seen goes away.
func TestTeammateAndAFileThatWasMovedAway(t *testing.T) {
	type files = map[string][]byte
	theirs, mine := patternedPayload(5200, 21), moveSaves[0]
	write := func(name string) func(t *testing.T, nas string) {
		return func(t *testing.T, nas string) { overwrite(t, filepath.Join(nas, name), theirs, false) }
	}
	swap := func(t *testing.T, nas string) { swapFile(t, filepath.Join(nas, "d/x"), theirs) }
	ren := func(from, to string) func(t *testing.T, nas string) {
		return func(t *testing.T, nas string) {
			if err := os.Rename(filepath.Join(nas, from), filepath.Join(nas, to)); err != nil {
				t.Fatal(err)
			}
		}
	}
	del := func(t *testing.T, nas string) {
		if err := os.Remove(filepath.Join(nas, "d/x")); err != nil {
			t.Fatal(err)
		}
	}
	create := func(name string) func(t *testing.T, nas string) {
		return func(t *testing.T, nas string) {
			if err := os.WriteFile(filepath.Join(nas, name), theirs, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	textEdit, blender := textEditSaves("d/x", mine, false), blenderSaves("d/x", mine)
	mv, mvrm := []moveStep{stepMove("d/x", "d/y")}, []moveStep{stepMove("d/x", "d/y"), stepRemove("d/y")}
	for name, tc := range map[string]struct {
		backup bool // the server has an old d/x1 too
		steps  []moveStep
		change func(t *testing.T, nas string)
		want   files
	}{
		"TextEdit, changed":              {false, textEdit, write("d/x"), files{"d/x": theirs, "d/x (conflict)": mine}},
		"TextEdit, replaced":             {false, textEdit, swap, files{"d/x": theirs, "d/x (conflict)": mine}},
		"TextEdit, deleted":              {false, textEdit, del, files{"d/x": mine}},
		"TextEdit, renamed":              {false, textEdit, ren("d/x", "d/z"), files{"d/x": mine, "d/z": moveOld}},
		"TextEdit, folder renamed":       {false, textEdit, ren("d", "e"), files{"d/x": mine, "e/": nil, "e/x": moveOld}},
		"TextEdit, the hidden name":      {false, textEdit, create("d/x.sb-1a2b"), files{"d/x": mine, "d/x.sb-1a2b": theirs}},
		"Blender, changed":               {false, blender, write("d/x"), files{"d/x": theirs, "d/x (conflict)": mine}},
		"Blender, replaced":              {false, blender, swap, files{"d/x": theirs, "d/x (conflict)": mine}},
		"Blender, deleted":               {false, blender, del, files{"d/x": mine}},
		"Blender, renamed":               {false, blender, ren("d/x", "d/z"), files{"d/x": mine, "d/z": moveOld}},
		"Blender, folder renamed":        {false, blender, ren("d", "e"), files{"d/x": mine, "e/": nil, "e/x": moveOld}},
		"Blender, the backup's name":     {false, blender, create("d/x1"), files{"d/x": mine, "d/x1": theirs, "d/x1 (conflict)": moveOld}},
		"Blender, the backup changed":    {true, blender, write("d/x1"), files{"d/x": mine, "d/x1": theirs, "d/x1 (conflict)": moveOld}},
		"Blender with a backup, changed": {true, blender, write("d/x"), files{"d/x": theirs, "d/x (conflict)": mine, "d/x1": moveBackup}},
		"Blender with a backup, deleted": {true, blender, del, files{"d/x": mine, "d/x1": moveBackup}},
		"mv, changed":                    {false, mv, write("d/x"), files{"d/y": theirs}},
		"mv, replaced":                   {false, mv, swap, files{"d/x": theirs}},
		"mv, deleted":                    {false, mv, del, files{}},
		"mv, renamed":                    {false, mv, ren("d/x", "d/z"), files{"d/z": moveOld}},
		"mv, folder renamed":             {false, mv, ren("d", "e"), files{"e/": nil, "e/x": moveOld}},
		"mv, the new name":               {false, mv, create("d/y"), files{"d/y": theirs, "d/y (conflict)": moveOld}},
		"saved and moved, changed":       {false, []moveStep{stepSave("d/x", mine), stepMove("d/x", "d/y")}, write("d/x"), files{"d/y": theirs, "d/y (conflict)": mine}},
		"moved and saved, changed":       {false, []moveStep{stepMove("d/x", "d/y"), stepSave("d/y", mine)}, write("d/x"), files{"d/y": theirs, "d/y (conflict)": mine}},
		"moved and saved, replaced":      {false, []moveStep{stepMove("d/x", "d/y"), stepSave("d/y", mine)}, swap, files{"d/x": theirs, "d/y": mine}},
		"mv and rm, changed":             {false, mvrm, write("d/x"), files{"d/x": theirs}},
		"mv and rm, replaced":            {false, mvrm, swap, files{"d/x": theirs}},
		"mv and rm, renamed":             {false, mvrm, ren("d/x", "d/z"), files{"d/z": moveOld}},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll("d", 0o755); err != nil {
				t.Fatal(err)
			}
			a.onServer("/d/x", moveOld)
			if tc.backup {
				a.onServer("/d/x1", moveBackup)
			}
			a.offline()
			a.steps(tc.steps...)
			a.link(true)
			time.Sleep(20 * time.Millisecond) // the clock of file times has steps
			tc.change(t, a.nas)
			a.online()
			if _, moved := tc.want["e/"]; !moved || tc.want["d/x"] != nil {
				tc.want["d/"] = nil
			}
			a.treeIs(tc.want)
		})
	}
}

// The file of the server goes to another folder, also to one that is made offline,
// and a folder is made where it was.
func TestOfflineMoveToAnotherFolder(t *testing.T) {
	type files = map[string][]byte
	mkdir := func(name string) moveStep {
		return moveStep{"mkdir " + name, func(a *offlineApp) bool {
			return (&juiceFS{handler: a.srv.Handler()}).MkdirAll(name, 0o755) == nil
		}}
	}
	// A folder that was made a moment before the link went away.
	waits := func(name string) moveStep {
		return moveStep{"folder " + name, func(a *offlineApp) bool {
			dir := metadata.MakeEntry(name, true, 0, time.Now(), 1<<63|uint64(len(name)))
			dir.LocalOnly = true
			return errors.Join(a.spool.loadPendingDirs(), a.spool.addPendingDir(name, dir.Inode), a.store.Insert(dir)) == nil
		}}
	}
	for name, tc := range map[string]struct {
		steps []moveStep
		want  files
	}{
		"a folder of the server": {[]moveStep{stepMove("d/x", "e/x")}, files{"d/": nil, "e/": nil, "e/x": moveOld}},
		"and a save over it": {append([]moveStep{stepMove("d/x", "e/x")}, textEditSaves("e/x", moveSaves[0], false)...),
			files{"d/": nil, "e/": nil, "e/x": moveSaves[0]}},
		"a new folder": {[]moveStep{mkdir("n"), mkdir("n/m"), stepMove("d/x", "n/m/y")},
			files{"d/": nil, "e/": nil, "n/": nil, "n/m/": nil, "n/m/y": moveOld}},
		"a new folder that gets another name": {[]moveStep{waits("n"), stepMove("d/x", "n/x"), stepMove("n", "m")},
			files{"d/": nil, "e/": nil, "m/": nil, "m/x": moveOld}},
		"a folder that waits, with its name": {[]moveStep{stepMove("d/x", "d/y"), waits("d/x"), stepMove("d/y", "d/x/y")},
			files{"d/": nil, "e/": nil, "d/x/": nil, "d/x/y": moveOld}},
		"a folder with its name": {[]moveStep{stepMove("d/x", "d/y"), mkdir("d/x"), stepMove("d/y", "d/x/y")},
			files{"d/": nil, "e/": nil, "d/x/": nil, "d/x/y": moveOld}},
		"a new file in a folder with its name": {[]moveStep{stepMove("d/x", "d/y"), mkdir("d/x"), stepSave("d/x/z", moveSaves[0])},
			files{"d/": nil, "e/": nil, "d/x/": nil, "d/x/z": moveSaves[0], "d/y": moveOld}},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			jfs := &juiceFS{handler: a.srv.Handler()}
			for _, dir := range []string{"d", "e"} {
				if err := jfs.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			untilTrue(t, "the folders are there", func() bool { _, err := os.Stat(filepath.Join(a.nas, "e")); return err == nil })
			a.onServer("/d/x", moveOld)
			a.offline()
			a.steps(tc.steps...)
			a.restart()
			a.online()
			a.treeIs(tc.want)
		})
	}
}

// The upload of a save has begun when the link dies. Then a program moves files
// around it, and in the end the server has them as they are here.
func TestOfflineMoveAroundABegunUpload(t *testing.T) {
	type files = map[string][]byte
	for name, tc := range map[string]struct {
		upload string
		steps  []moveStep
		want   files
	}{
		"Blender over it":              {"x", blenderSaves("x", moveSaves[1]), files{"x": moveSaves[1], "x1": moveSaves[0], "y": moveBackup}},
		"TextEdit over it":             {"x", textEditSaves("x", moveSaves[1], false), files{"x": moveSaves[1], "y": moveBackup}},
		"another file moved over it":   {"x", []moveStep{stepMove("y", "x")}, files{"x": moveBackup}},
		"it is moved over another":     {"x", []moveStep{stepMove("x", "y")}, files{"y": moveSaves[0]}},
		"a new file, another moved on": {"n", []moveStep{stepMove("x", "n")}, files{"n": moveOld, "y": moveBackup}},
		"swapped with another":         {"x", []moveStep{stepMove("x", "t"), stepMove("y", "x"), stepMove("t", "y")}, files{"x": moveBackup, "y": moveSaves[0]}},
	} {
		for _, half := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", whole", true: ", half"}[half], func(t *testing.T) {
				a := startSentApp(t, startOfflineApp)
				a.onServer("/x", moveOld)
				a.onServer("/y", moveBackup)
				a.known("x")
				a.known("y")
				var part func(string)
				if half {
					part = firstPart(t)
					if tc.upload == "x" {
						a.twoNames("x")
					}
				}
				a.offline()
				a.steps(stepSave(tc.upload, moveSaves[0]))
				a.begunUpload(tc.upload, part)
				a.steps(tc.steps...)
				a.restart()
				a.online()
				a.treeIs(tc.want)
				a.noneKept()
			})
		}
	}
}

// The link dies at each step of a save, and comes back at each later one. The app
// says "try later" while it brings the server in order, as macOS expects.
func TestLinkComesAndGoesDuringASave(t *testing.T) {
	for name, steps := range map[string][]moveStep{
		"TextEdit": textEditSaves("x", moveSaves[0], false),
		"Preview":  previewSaves("x", moveSaves[0]),
		"Blender":  blenderSaves("x", moveSaves[0]),
	} {
		for from := range steps {
			for to := from + 1; to <= len(steps); to++ {
				t.Run(fmt.Sprintf("%s, offline from step %d to %d", name, from, to), func(t *testing.T) {
					onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
						a := start(t)
						a.onServer("/x", moveOld)
						a.known("x")
						for i, s := range steps {
							if i == from {
								a.offline()
							} else if i == to {
								a.link(true)
								pin.SetOffline(false)
							}
							if !s.run(a) {
								t.Fatalf("%s: %s", s.what, strings.Join(a.c.log[max(0, len(a.c.log)-12):], "\n"))
							}
						}
						if to == len(steps) {
							a.online()
						}
						want := map[string][]byte{"x": moveSaves[0]}
						if name == "Blender" {
							want["x1"] = moveOld
						}
						a.ends(want)
						a.shows("online", want)
						if held := a.held(); len(held) > 0 {
							t.Errorf("names are still held: %q", held)
						}
					})
				})
			}
		}
	}
}

// The delete of a file ends without an answer: of the one that a program moved away,
// and of one that a person deletes. It goes on here, and the server follows.
func TestLinkDiesDuringTheDeleteOfTheOldFile(t *testing.T) {
	was := mountRemove
	defer func() { mountRemove = was }()
	for name, tc := range map[string]struct {
		steps []moveStep
		want  map[string][]byte
	}{
		"TextEdit": {textEditSaves("x", moveSaves[0], false), map[string][]byte{"x": moveSaves[0]}},
		"rm":       {[]moveStep{stepRemove("x")}, map[string][]byte{}},
	} {
		for _, landed := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", not done", true: ", done"}[landed], func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x", moveOld)
				a.known("x")
				last := len(tc.steps) - 1
				for _, s := range tc.steps[:last] {
					if !s.run(a) {
						t.Fatal(s.what, a.c.log)
					}
				}
				mountRemove = func(name string) error {
					if landed {
						if err := os.Remove(name); err != nil {
							t.Error(err)
						}
					}
					mountRemove = was
					a.offline()
					return &os.PathError{Op: "remove", Path: name, Err: os.ErrDeadlineExceeded}
				}
				if !tc.steps[last].run(a) {
					t.Fatalf("%s: %s", tc.steps[last].what, strings.Join(a.c.log, "\n"))
				}
				a.shows("offline", tc.want)
				a.online()
				a.ends(tc.want)
			})
		}
	}
}

// The app stops after it wrote the change down and before its list has it. The
// program got no answer, so nothing has happened.
func TestStopBetweenTheRecordAndTheList(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/y", moveBackup)
	a.known("x")
	a.known("y")
	a.offline()
	h := a.srv.Handler()
	c, err := h.moveAlone("x", "y", a.store.LookupByPath("x"), a.store.LookupByPath("y"), localSave{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.record("y"); err != nil {
		t.Fatal(err)
	}
	a.restart()
	want := map[string][]byte{"x": moveOld, "y": moveBackup}
	a.shows("after the start", want)
	if a.waiting() != 0 {
		t.Error("the record is still there")
	}
	a.online()
	a.ends(want)
}

// The server does a waiting rename, and its answer is lost. Nothing is done twice.
func TestAnswerOfAWaitingRenameIsLost(t *testing.T) {
	was := drainRenameNoReplace
	defer func() { drainRenameNoReplace = was }()
	for name, tc := range map[string]struct {
		steps []moveStep
		want  map[string][]byte
	}{
		"Blender":     {blenderSaves("x", moveSaves[0]), map[string][]byte{"x": moveSaves[0], "x1": moveOld, "y": moveBackup}},
		"two swapped": {[]moveStep{stepMove("x", "t"), stepMove("y", "x"), stepMove("t", "y")}, map[string][]byte{"x": moveBackup, "y": moveOld}},
	} {
		a := startOfflineApp(t)
		a.onServer("/x", moveOld)
		a.onServer("/y", moveBackup)
		a.offline()
		a.steps(tc.steps...)
		var mu sync.Mutex
		lost := map[string]bool{}
		drainRenameNoReplace = func(from, to string) error {
			err := was(from, to)
			mu.Lock()
			defer mu.Unlock()
			if key := filepath.Base(from); err == nil && !lost[key] && !strings.Contains(from, drainStagePrefix) {
				lost[key] = true
				return &os.LinkError{Op: "rename", Old: from, New: to, Err: os.ErrDeadlineExceeded}
			}
			return err
		}
		a.online()
		a.ends(tc.want)
		mu.Lock()
		if len(lost) == 0 {
			t.Errorf("%s: no answer was lost", name)
		}
		mu.Unlock()
		drainRenameNoReplace = was
	}
}

// The server refuses the new name for good. The save goes on, and nothing is lost. A
// link that gives errors is no refusal, and neither is one that is soon over.
func TestServerRefusesAWaitingRename(t *testing.T) {
	was, wait := drainRenameNoReplace, moveGivesUpAfter
	defer func() { drainRenameNoReplace, moveGivesUpAfter = was, wait }()
	done := map[string][]byte{"x": moveSaves[0], "x1": moveOld, "d/": nil}
	notDone := map[string][]byte{"x": moveOld, "x (conflict)": moveSaves[0], "d/": nil}
	const always = 1 << 20
	for name, tc := range map[string]struct {
		no    error
		times int32
		after time.Duration
		want  map[string][]byte
	}{
		"no access":                           {syscall.EACCES, always, 200 * time.Millisecond, notDone},
		"a teammate has the project's lease":  {syscall.EROFS, always, 200 * time.Millisecond, notDone},
		"the lease comes back after a moment": {syscall.EROFS, 2 * sentTries, time.Hour, done},
		"no answer":                           {syscall.EIO, 4 * sentTries, 0, done},
	} {
		t.Run(name, func(t *testing.T) {
			moveGivesUpAfter = tc.after
			a := startOfflineApp(t)
			if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll("d", 0o755); err != nil {
				t.Fatal(err)
			}
			a.onServer("/x", moveOld)
			a.offline()
			a.steps(blenderSaves("x", moveSaves[0])...)
			var n atomic.Int32
			drainRenameNoReplace = func(from, to string) error {
				if strings.HasSuffix(to, "/x1") && n.Add(1) <= tc.times {
					return &os.LinkError{Op: "rename", Old: from, New: to, Err: tc.no}
				}
				return was(from, to)
			}
			a.online()
			for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
				a.drainer.wakeNonBlocking()
			}
			a.treeIs(tc.want)
		})
	}
}

// News about names that wait for the server stays out of the list of this Mac.
func TestNewsAboutANameThatWaits(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.known("x")
	row := a.store.LookupByPath("x")
	was := metadata.MakeEntry("x", false, row.Size, row.Mtime, row.Inode)
	a.offline()
	a.steps(stepMove("x", "y"), stepSave("x", moveSaves[0]))
	for _, name := range []string{"x", "y"} {
		if !a.store.ForegroundOwned(name) {
			t.Errorf("a scan of the server can change %s", name)
		}
	}
	if written, err := a.store.InsertFromFeed(was); written || err != nil {
		t.Errorf("the server's old row of x is written: %v, %v", written, err)
	}
	a.shows("offline", map[string][]byte{"x": moveSaves[0], "y": moveOld})
	a.online()
	a.ends(map[string][]byte{"x": moveSaves[0], "y": moveOld})
	if a.store.ForegroundOwned("x") || a.store.ForegroundOwned("y") {
		t.Error("news is still kept out after the server is in order")
	}
}

// The link comes back, and this Mac reads the server's folder before the server has the
// new name. The file can be read under its new name then, and also after that.
func TestFolderIsReadBeforeTheServerHasTheNewName(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		for _, over := range []bool{false, true} {
			t.Run(map[bool]string{false: "moved", true: "moved and saved"}[over], func(t *testing.T) {
				a := start(t)
				rc, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", a.store)
				if err != nil {
					t.Fatal(err)
				}
				rc.SetSpoolGuard(a.spool.KeepsName) // as internal/serve/runtime.go
				anchorTestServerTime(a)
				a.onServer("/x", moveOld)
				a.known("x")
				row := a.store.LookupByPath("x")
				listed := func() { // the server's folder still has the former name
					e := metadata.MakeEntry("x", false, row.Size, row.Mtime, row.Inode)
					a.store.YieldInode(e, 1)
				}
				a.offline()
				a.steps(stepMove("x", "y"))
				want := moveOld
				if over {
					a.steps(stepSave("y", moveSaves[0]))
					want = moveSaves[0]
				}
				listed()
				if !over && a.store.SavedOver(row.Inode, "y") {
					t.Error("the moved file cannot be read while the server does not have its new name")
				}
				a.online()
				a.ends(map[string][]byte{"y": want})
				if a.store.SavedOver(row.Inode, "y") {
					t.Error("the file cannot be read under its new name")
				}
			})
		}
	})
}

// The bytes of a moved file that this Mac has are there under the new name, for a
// program that opens it and for one that has it open.
func TestReadOfAFileThatWasMovedOffline(t *testing.T) {
	useSpoolFixtureMutationBound(t)
	x := newBoundCacheFixture(t)
	if err := metadata.InitSpoolSchema(x.store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(x.store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewDrainer(spool, DrainerConfig{FuseRoot: x.fuseRoot}); err != nil { // not started
		t.Fatal(err)
	}
	x.jfs.handler.SetSpool(spool, nil)
	if err := openBoundCacheFile(t, x).Close(); err != nil {
		t.Fatal(err)
	}
	if got, n, err := readClip(x); n == 0 || got[0] != 'B' {
		t.Fatal("the first read:", err)
	}
	read := func(name string) error {
		f, err := x.jfs.OpenFile(name, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		got := make([]byte, 4096)
		if n, err := f.ReadAt(got, 0); err != nil || n != len(got) {
			return fmt.Errorf("%d bytes: %w", n, err)
		}
		if !bytes.Equal(got, x.want[:len(got)]) { // the mount has other bytes than the cache
			return fmt.Errorf("not from the cache: %q", got[:4])
		}
		return nil
	}
	x.session.SetOnline(false)
	pin.SetOffline(true)
	for _, to := range []string{"media/clip.mov.sb-1", "media/clip2.mov"} {
		from := "media/clip.mov"
		if to == "media/clip2.mov" {
			from = "media/clip.mov.sb-1"
		}
		if err := x.jfs.Rename(from, to); err != nil {
			t.Fatal(err)
		}
		if err := read(to); err != nil {
			t.Errorf("read %s: %v", to, err)
		}
		if err := read(from); !os.IsNotExist(err) {
			t.Errorf("read %s: %v", from, err)
		}
	}
	// A new handler, as after a start: only the database knows.
	x.jfs.handler.checkMoves(x.jfs.handler.spool.Load())
	if err := read("media/clip2.mov"); err != nil {
		t.Error(err)
	}
}

// Moved away, replaced and deleted is one save for the server: the old file is there
// until the new one takes its place, also when the upload takes long.
func TestOldFileStaysUntilTheNewOneIsThere(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/x", moveOld)
		a.offline()
		a.steps(textEditSaves("x", moveSaves[0], false)...)
		a.admission(func(func(string) *namespaceOperation, string) *namespaceOperation { return nil }) // no upload gets a name
		a.online()
		untilTrue(t, "the names are in order", func() bool {
			moves, err := a.spool.Meta().WaitingMoves()
			return err == nil && len(moves) == 0
		})
		if names, read := a.server(); !bytes.Equal(read("x"), moveOld) {
			t.Errorf("the server has %q, and x with %d bytes", names, len(read("x")))
		}
		a.atAdmission.Store(nil)
		a.ends(map[string][]byte{"x": moveSaves[0]})
	})
}

// The link is back, and the server does not answer yet to the change of the names.
// This Mac shows its own names, the uploads wait, and a change of these names is told
// to come again.
func TestNamesWhileTheServerIsNotInOrder(t *testing.T) {
	was := drainRenameNoReplace
	defer func() { drainRenameNoReplace = was }()
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/y", moveBackup)
	a.offline()
	a.steps(stepMove("y", "z"), stepMove("x", "x1"), stepSave("x", moveSaves[0]))
	var silent atomic.Bool
	silent.Store(true)
	drainRenameNoReplace = func(from, to string) error {
		if silent.Load() && !strings.Contains(from, drainStagePrefix) {
			return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		}
		return was(from, to)
	}
	a.online()
	time.Sleep(500 * time.Millisecond) // some rounds of the uploader
	jfs := &juiceFS{handler: a.srv.Handler()}
	if infos, err := jfs.ReadDir(""); err != nil || len(infos) != 3 {
		t.Errorf("the folder lists %v, %v", infos, err)
	}
	for _, look := range []func(string) (os.FileInfo, error){jfs.Stat, jfs.Lstat} {
		if _, err := look("y"); !os.IsNotExist(err) {
			t.Errorf("the former name y: %v", err)
		}
	}
	entries, err := os.ReadDir(a.nas)
	if err != nil {
		t.Fatal(err)
	}
	for _, fi := range jfs.coldDirListing(metrics.FUSESrcForeground, ".", entries, nfsLstatGate).infos {
		if fi.Name() == "y" {
			t.Error("the server's list of the folder shows y")
		}
	}
	if !a.spool.KeepsName("z") || a.spool.KeepsName("y") {
		t.Error("a scan can remove z, which the server does not have yet")
	}
	if b, err := os.ReadFile(filepath.Join(a.nas, "x")); err != nil || !bytes.Equal(b, moveOld) || len(a.conflictCopies("x")) != 0 {
		t.Errorf("the new x went before the old one had its name: %d bytes, %v", len(b), err)
	}
	usual := holdFor // the server says nothing for longer than a request waits
	holdFor = 100 * time.Millisecond
	defer func() { holdFor = usual }()
	for what, err := range map[string]error{
		"rename":   jfs.Rename("z", "w"),
		"remove":   jfs.Remove("x1"),
		"take y":   jfs.Rename("x", "y"),
		"new file": func() error { _, err := jfs.Create("y"); return err }(),
		"read":     func() error { _, err := jfs.OpenFile("z", os.O_RDONLY, 0); return err }(),
	} {
		if !errors.Is(err, errFUSETimeout) {
			t.Errorf("%s: %v, not \"try later\"", what, err)
		}
	}
	holdFor = usual
	time.AfterFunc(300*time.Millisecond, func() { silent.Store(false) })
	a.c.log = nil
	if !a.c.rename("/z", "/w") || a.c.triedAgain() {
		t.Errorf("a rename did not wait for the names: %s", strings.Join(a.c.log, "\n"))
	}
	a.ends(map[string][]byte{"x": moveSaves[0], "x1": moveOld, "w": moveBackup})
}

// A teammate saved a moment before the program moved the file away. So the program
// took the teammate's version along, and then the link died before the delete. That
// version becomes a conflict copy, as with a link.
func TestLinkDiesThenATeammatesVersionWasMoved(t *testing.T) {
	theirs := patternedPayload(5200, 21)
	changed := func(file string) { overwrite(t, file, theirs, false) }
	replaced := func(file string) { swapFile(t, file, theirs) }
	textEdit, preview := textEditSaves("d/x", moveSaves[0], false), []moveStep{stepSave("d/x.tmp", moveSaves[0]), stepMove("d/x", "d/x.sb-3c4d"),
		stepMove("d/x.tmp", "d/x"), stepMove("d/x.sb-3c4d", "d/.nfs.2005111e.4617"), stepRemove("d/.nfs.2005111e.4617")}
	for name, tc := range map[string]struct {
		steps  []moveStep
		change func(file string)
	}{
		"TextEdit, changed": {textEdit, changed}, "TextEdit, replaced": {textEdit, replaced},
		"Preview, changed": {preview, changed}, "Preview, replaced": {preview, replaced},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll("d", 0o755); err != nil {
				t.Fatal(err)
			}
			a.onServer("/d/x", moveOld)
			a.known("d/x")
			last := len(tc.steps) - 1
			if !tc.steps[0].run(a) {
				t.Fatal(a.c.log)
			}
			time.Sleep(20 * time.Millisecond) // the clock of file times has steps
			tc.change(filepath.Join(a.nas, "d/x"))
			for _, s := range tc.steps[1:last] {
				if !s.run(a) {
					t.Fatal(s.what, a.c.log)
				}
			}
			a.offline()
			a.steps(tc.steps[last])
			a.online()
			a.treeIs(map[string][]byte{"d/": nil, "d/x": moveSaves[0], "d/x (conflict)": theirs})
		})
	}
}

// `rm` of a file that a program has open: macOS gives it a hidden name, and deletes
// that when the program closes it, also without a link.
func TestHiddenFileIsDeletedOffline(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		const hidden = ".nfs.2005111e.4617"
		a := start(t)
		a.onServer("/x", moveOld)
		a.known("x")
		if !a.c.rename("/x", "/"+hidden) {
			t.Fatal(a.c.log)
		}
		a.offline()
		a.steps(stepRemove(hidden))
		a.shows("offline", nil)
		a.online()
		a.ends(nil)
	})
}

// The upload of a save starts just when the file below it gets another name. It waits
// for that name, or the save would become a conflict copy.
func TestUploadThatBeganBeforeTheMove(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(blenderSaves("x", moveSaves[0])...)
	moves, err := a.spool.Meta().WaitingMoves()
	if err != nil || len(moves) != 1 {
		t.Fatal(moves, err)
	}
	if err := a.spool.putMoves(nil, moves[0].File.Ino); err != nil { // the uploader does not know yet
		t.Fatal(err)
	}
	var once sync.Once
	a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
		if name == "x" {
			once.Do(func() {
				if err := a.spool.putMoves(moves); err != nil {
					t.Error(err)
				}
			})
		}
		return admit(name)
	})
	a.online()
	a.ends(map[string][]byte{"x": moveSaves[0], "x1": moveOld})
}

// The server does a waiting rename, the link dies before the answer, and the user
// gives the file one more name. It is found where that rename left it.
func TestAnswerIsLostAndTheFileMovesOn(t *testing.T) {
	was := drainRenameNoReplace
	defer func() { drainRenameNoReplace = was }()
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(stepMove("x", "y"))
	var once sync.Once
	gone := make(chan struct{})
	drainRenameNoReplace = func(from, to string) error {
		err := was(from, to)
		once.Do(func() {
			a.offline()
			close(gone)
			err = &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		})
		return err
	}
	a.online()
	<-gone
	untilTrue(t, "the name is free", func() bool { return len(a.held()) == 0 })
	a.steps(stepMove("y", "z"))
	a.shows("offline", map[string][]byte{"z": moveOld})
	a.online()
	a.ends(map[string][]byte{"z": moveOld})
}

// With files that are kept offline, a name that is not here says "not available
// offline". The former name of a file that was moved here says "no such file".
func TestFormerNameIsNotThere(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	pins, err := pin.Open(filepath.Join(a.dir, "pins.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	a.srv.Handler().SetPinStore(pins, "/volume")
	a.offline()
	a.steps(stepMove("x", "y"))
	jfs := &juiceFS{handler: a.srv.Handler()}
	for name, look := range map[string]func(string) (os.FileInfo, error){"stat": jfs.Stat, "lstat": jfs.Lstat} {
		if _, err := look("x"); !os.IsNotExist(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	a.online()
	a.ends(map[string][]byte{"y": moveOld})
}

// A folder has the name of a file that was moved away, and the server does not answer
// to that yet. The folder waits, and is not taken for the file.
func TestFolderWaitsForAFileWithItsName(t *testing.T) {
	was := drainRenameNoReplace
	defer func() { drainRenameNoReplace = was }()
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(stepMove("x", "y"))
	dir := metadata.MakeEntry("x", true, 0, time.Now(), 1<<63|5)
	dir.LocalOnly = true
	if err := errors.Join(a.spool.loadPendingDirs(), a.spool.addPendingDir("x", dir.Inode), a.store.Insert(dir)); err != nil {
		t.Fatal(err)
	}
	var tries atomic.Int32
	drainRenameNoReplace = func(from, to string) error {
		if tries.Add(1) <= 6 {
			return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		}
		return was(from, to)
	}
	a.online()
	for end := time.Now().Add(20 * time.Second); (a.waiting() > 0 || a.spool.pendingDirCount() > 0) && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if _, waits := a.spool.pendingDir("x"); !waits && tries.Load() <= 6 {
			t.Fatal("the folder counts as made while the file still has its name")
		}
		a.drainer.wakeNonBlocking()
	}
	if all := a.tree(); len(all) != 2 || !bytes.Equal(all["y"], moveOld) || all["x/"] != nil {
		t.Errorf("the server has %d names", len(all))
	}
	if _, folder := a.tree()["x/"]; !folder {
		t.Error("the server has no folder x")
	}
}

// The server did not say in time what a save in place is over (a weak base, or one
// without a link's look). Then the program moves that save away.
func TestMoveOfASaveThatTheServerDidNotAnswer(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/x", moveOld)
		a.known("x")
		was := a.store.LookupByPath("x")
		a.offline()
		a.steps(stepSave("x", moveSaves[1]))
		if _, err := a.store.DB().Exec(`UPDATE spool_entries SET base_ino=-2, base_mtime_ns=?, base_ctime_ns=0, base_len=?
 WHERE nfs_path='x' AND drain_state='writing'`, was.Mtime.UnixNano(), was.Size); err != nil {
			t.Fatal(err)
		}
		if save := a.srv.Handler().localSave("x"); save.base.Kind != metadata.SpoolBaseWeak {
			t.Fatal(a.rows())
		}
		a.steps(blenderSaves("x", moveSaves[0])...)
		want := map[string][]byte{"x": moveSaves[0], "x1": moveSaves[1]}
		a.shows("offline", want)
		a.online()
		a.ends(want)
	})
}

// The metadata store asks which names wait while it writes the news of the server. The
// record of another name waits for that write to end, so the answer may not wait for
// the record.
func TestNamesAreAnsweredWhileARecordIsWritten(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.known("x")
	a.offline()
	if !a.c.rename("/x", "/x.sb-1a2b") {
		t.Fatal(a.c.log)
	}
	conn, err := a.store.DB().Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	spool := a.srv.Handler().spool.Load()
	written := make(chan error, 1)
	go func() { written <- spool.putMoves(nil, 4711) }()
	time.Sleep(200 * time.Millisecond)
	answered := make(chan bool, 1)
	go func() { answered <- spool.waitsForServer("x") }()
	select {
	case yes := <-answered:
		if !yes {
			t.Error("x does not wait for the server")
		}
	case <-time.After(2 * time.Second):
		t.Error("no answer while the database is busy")
	}
	select {
	case err := <-written:
		t.Errorf("the record did not wait for the database: %v", err)
	default:
	}
	if _, err := conn.ExecContext(t.Context(), "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil {
		t.Error(err)
	}
	a.online()
	a.ends(map[string][]byte{"x.sb-1a2b": moveOld})
}

// Without a link, an upload can be done on the server while this Mac waits to finish
// its last step. The names of that save cannot change then. The program hears of a
// failure, so nothing has happened: the server must not follow later.
func TestRefusedOfflineChangeLeavesTheServer(t *testing.T) {
	for name, change := range map[string]func(*juiceFS) error{
		"it is moved away":           func(j *juiceFS) error { return j.Rename("x", "x.old") },
		"another file moves over it": func(j *juiceFS) error { return j.Rename("y", "x") },
		"it is deleted":              func(j *juiceFS) error { return j.Remove("x") },
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", moveOld)
			a.onServer("/y", moveBackup)
			a.known("x")
			a.known("y")
			a.offline()
			hold := func() {
				t.Helper()
				if _, err := a.store.DB().Exec(`INSERT INTO spool_completion_holds(completion_id,spool_id,nfs_path,spool_file,size)
 SELECT 'held',id,nfs_path,spool_file,size FROM spool_entries WHERE nfs_path='x' ORDER BY id DESC LIMIT 1`); err != nil {
					t.Fatal(err)
				}
			}
			hold()
			jfs := &juiceFS{handler: a.srv.Handler()}
			a.spool.noteRecentMove("y", "x") // as after the first step of such a save
			var held *metadata.PendingDrainCompletion
			if err := change(jfs); !errors.As(err, &held) {
				t.Fatalf("the change ended with %v", err)
			}
			if n := a.spool.movesWaiting(); n != 0 {
				t.Errorf("%d changes wait for the server", n)
			}
			if _, err := a.store.DB().Exec(`DELETE FROM spool_completion_holds`); err != nil {
				t.Fatal(err)
			}
			a.online()
			a.ends(map[string][]byte{"x": moveOld, "y": moveBackup})
			untilTrue(t, "the names are free again", func() bool { return len(a.held()) == 0 })
		})
	}
}

// A save that replaces a file of the server moves over a new file whose upload had
// begun. Both leave something on the server, and both are written down.
func TestSaveMovesOverABegunUploadOffline(t *testing.T) {
	a := startSentApp(t, startOfflineApp)
	a.onServer("/x", moveOld)
	a.known("x")
	a.offline()
	a.steps(stepSave("n", moveSaves[0]))
	a.begunUpload("n", nil)
	a.steps(stepSave("x", moveSaves[1]), stepMove("x", "n"))
	a.online()
	a.treeIs(map[string][]byte{"n": moveSaves[1]})
	a.noneKept()
}
