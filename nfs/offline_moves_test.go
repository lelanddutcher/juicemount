package nfs

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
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

var conflictTag = regexp.MustCompile(` \(conflict [^)]*\)`)

// tree is every file of the server, with "(conflict)" for the name of any conflict
// copy, and its folders with a slash.
func (a *offlineApp) tree() map[string][]byte {
	a.t.Helper()
	all := map[string][]byte{}
	if err := filepath.WalkDir(a.nas, func(p string, e os.DirEntry, err error) error {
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
	}); err != nil {
		a.t.Fatal(err)
	}
	return all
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
			return
		}
	}
	a.t.Errorf("this Mac lists %v, the server has %v", here, files)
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
