package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// The server follows what this Mac did offline in several calls. Here something happens
// between every two of them: a teammate changes the files, or the app stops.

var theirVersion = patternedPayload(5200, 21)

// settleHook, when set, runs before and after each call of a settle to the server. An
// error before: the call is not sent. An error after: its answer is lost.
var settleHook atomic.Pointer[func(after bool, call, name string) error]

func init() {
	look, ren, unl := settleLook, settleRename, settleUnlink
	around := func(call, name string, do func() error) error {
		hook := settleHook.Load()
		if hook == nil {
			return do()
		}
		if err := (*hook)(false, call, name); err != nil {
			return err
		}
		err := do()
		if lost := (*hook)(true, call, name); lost != nil {
			return lost
		}
		return err
	}
	settleLook = func(d *Drainer, rt drainRoute, name string) (st unix.Stat_t, err error) {
		err = around("look", name, func() (err error) { st, err = look(d, rt, name); return err })
		return st, err
	}
	settleRename = func(d *Drainer, rt drainRoute, from, to string, flags uint32) error {
		return around("rename", from, func() error { return ren(d, rt, from, to, flags) })
	}
	settleUnlink = func(d *Drainer, rt drainRoute, name string) error {
		return around("unlink", name, func() error { return unl(d, rt, name) })
	}
}

func onSettle(t *testing.T, hook func(after bool, call, name string) error) {
	settleHook.Store(&hook)
	t.Cleanup(func() { settleHook.Store(nil) })
}

// moveCases are the ways to move files of the server away offline, in the folder d.
var moveCases = []struct {
	name    string
	server  map[string][]byte
	steps   func(d string) []moveStep
	want    map[string][]byte
	deletes string // this file goes away for good
}{
	{"rename", map[string][]byte{"x": moveOld},
		func(d string) []moveStep { return []moveStep{stepMove(d+"x", d+"y")} }, map[string][]byte{"y": moveOld}, ""},
	{"delete", map[string][]byte{"x": moveOld},
		func(d string) []moveStep { return []moveStep{stepMove(d+"x", d+"y"), stepRemove(d + "y")} }, nil, "x"},
	{"replace", map[string][]byte{"x": moveOld, "y": moveBackup},
		func(d string) []moveStep { return []moveStep{stepMove(d+"x", d+"y")} }, map[string][]byte{"y": moveOld}, "y"},
	{"swap", map[string][]byte{"x": moveOld, "y": moveBackup},
		func(d string) []moveStep {
			return []moveStep{stepMove(d+"x", d+"t"), stepMove(d+"y", d+"x"), stepMove(d+"t", d+"y")}
		}, map[string][]byte{"x": moveBackup, "y": moveOld}, ""},
	{"Blender", map[string][]byte{"x": moveOld, "x1": moveBackup},
		func(d string) []moveStep { return blenderSaves(d+"x", moveSaves[0]) }, map[string][]byte{"x": moveSaves[0], "x1": moveOld}, "x1"},
	{"TextEdit", map[string][]byte{"x": moveOld},
		func(d string) []moveStep { return textEditSaves(d+"x", moveSaves[0], false) }, map[string][]byte{"x": moveSaves[0]}, "x"},
}

// allOnServer makes the files of one case in each folder.
func (a *offlineApp) allOnServer(files map[string][]byte, dirs ...string) {
	a.t.Helper()
	for _, dir := range dirs {
		if err := (&juiceFS{handler: a.srv.Handler()}).MkdirAll(dir, 0o755); err != nil {
			a.t.Fatal(err)
		}
		for name, body := range files {
			if !a.c.save("/"+dir+"/"+name, body) {
				a.t.Fatal(a.c.log)
			}
		}
	}
	a.send()
	if a.uploaded(20*time.Second) != 0 {
		a.t.Fatal(a.rows())
	}
}

func (a *offlineApp) nothingWaits(limit time.Duration) {
	a.t.Helper()
	a.send()
	for end := time.Now().Add(limit); a.waiting() > 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		a.drainer.wakeNonBlocking()
	}
	if n := a.waiting(); n != 0 {
		a.t.Errorf("%d changes wait still: %s", n, a.rows())
	}
}

// teammate is one client's change of the files of a folder on the server. It returns
// what the server must have afterwards for it: a file at a name, or, for "", anywhere.
type teammate struct {
	name string
	act  func(t *testing.T, dir string, open map[string]*os.File) (at string)
}

// tookOld reports that the teammate saved over the moved file, which had its new name.
func tookOld(dir, file string) bool {
	b, err := os.ReadFile(filepath.Join(dir, file))
	return err == nil && bytes.Equal(b, moveOld)
}

var teammates = func() []teammate {
	saves := func(file string) teammate { // a save by rename, also of a file that is gone now
		return teammate{"saves " + file, func(t *testing.T, dir string, _ map[string]*os.File) string {
			p := filepath.Join(dir, file)
			if err := errors.Join(os.WriteFile(p+".new", theirVersion, 0o644), os.Rename(p+".new", p)); err != nil {
				t.Error(err)
			}
			return file
		}}
	}
	writes := func(file string) teammate { // through a descriptor that is open since before
		return teammate{"writes into " + file, func(t *testing.T, _ string, open map[string]*os.File) string {
			f := open[file]
			if f == nil {
				return "none"
			}
			if _, err := f.WriteAt(theirVersion, 0); err != nil {
				t.Error(err)
			}
			return ""
		}}
	}
	return []teammate{saves("x"), saves("y"), saves("x1"), writes("x"), writes("y"), writes("x1"),
		{"renames x", func(_ *testing.T, dir string, _ map[string]*os.File) string {
			_ = os.Rename(filepath.Join(dir, "x"), filepath.Join(dir, "z")) // it can be gone
			return "none"
		}},
		{"deletes x", func(_ *testing.T, dir string, _ map[string]*os.File) string {
			_ = os.Remove(filepath.Join(dir, "x"))
			return "none"
		}},
	}
}()

func TestTeammateBetweenEveryTwoCalls(t *testing.T) {
	const calls = 14 // more than any case has; a later one is after the end
	for _, tc := range moveCases {
		for _, mate := range teammates {
			t.Run(tc.name+", a teammate "+mate.name, func(t *testing.T) {
				a := startOfflineApp(t)
				// One folder for each moment, so that one start of the app is enough.
				type moment struct {
					n     int
					did   bool
					at    string
					last  string // the call that came next
					over  bool   // the teammate saved over the moved file
					files map[string]*os.File
				}
				moments, dirs := map[string]*moment{}, []string{}
				for i := range calls {
					dir := fmt.Sprintf("d%02d", i)
					moments[dir], dirs = &moment{}, append(dirs, dir)
				}
				a.allOnServer(tc.server, dirs...)
				for dir, m := range moments {
					m.files = map[string]*os.File{}
					for name := range tc.server {
						f, err := os.OpenFile(filepath.Join(a.nas, dir, name), os.O_RDWR, 0)
						if err != nil {
							t.Fatal(err)
						}
						defer f.Close()
						m.files[name] = f
					}
				}
				a.offline()
				for _, dir := range dirs {
					a.steps(tc.steps(dir + "/")...)
				}
				time.Sleep(10 * time.Millisecond) // the clock of file times has steps
				var mu sync.Mutex
				onSettle(t, func(after bool, call, name string) error {
					mu.Lock()
					defer mu.Unlock()
					dir, _, _ := strings.Cut(name, "/")
					m := moments[dir]
					if after || m == nil {
						return nil
					}
					if fmt.Sprintf("d%02d", m.n) == dir {
						m.did, m.last = true, call
						m.over = strings.HasPrefix(mate.name, "saves y") && tookOld(filepath.Join(a.nas, dir), "y")
						m.at = mate.act(t, filepath.Join(a.nas, dir), m.files)
					}
					m.n++
					return nil
				})
				a.online()
				a.nothingWaits(20 * time.Second)
				settleHook.Store(nil)
				all := a.tree()
				for _, dir := range dirs {
					m := moments[dir]
					if !m.did {
						continue
					}
					var names []string
					found, mine, old := false, false, false
					for name, body := range all {
						if path.Dir(name) != dir || strings.HasSuffix(name, "/") {
							continue
						}
						names = append(names, fmt.Sprintf("%s(%d)", path.Base(name), len(body)))
						if isAside(name) {
							t.Errorf("before call %s (%s): %s has a technical name", dir, m.last, name)
						}
						theirs := bytes.Equal(body, theirVersion)
						found = found || theirs && (m.at == "" || path.Base(name) == m.at)
						mine, old = mine || bytes.Equal(body, moveSaves[0]), old || bytes.Equal(body, moveOld)
					}
					// The last look is directly before the delete. A teammate who has the file
					// open and writes after it writes into the trash of the volume.
					if m.at != "none" && !found && !(m.at == "" && m.last == "unlink") {
						t.Errorf("before call %s (%s): the teammate's version is lost: %q", dir, m.last, names)
					}
					if tc.want["x"] != nil && bytes.Equal(tc.want["x"], moveSaves[0]) && !mine {
						t.Errorf("before call %s (%s): the own save is lost: %q", dir, m.last, names)
					}
					if tc.deletes != "x" && strings.HasPrefix(mate.name, "saves y") && !old && !m.over {
						t.Errorf("before call %s (%s): the moved file is lost: %q", dir, m.last, names)
					}
				}
				if last := moments[dirs[calls-1]]; !moments["d00"].did || last.did {
					t.Errorf("%d calls for one folder", last.n)
				}
			})
		}
	}
}

// The app stops before or after each call. It starts again, and the server gets what the
// programs made, once, with no technical name.
func TestStopBetweenEveryTwoCalls(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) { stopsEverywhere(t, start, nil) })
	// And while the app is not there, a teammate saves x, which can be gone for now.
	t.Run("a teammate saves x", func(t *testing.T) { stopsEverywhere(t, startOfflineApp, theirVersion) })
}

func stopsEverywhere(t *testing.T, start func(*testing.T) *offlineApp, theirs []byte) {
	{
		for _, tc := range moveCases {
			t.Run(tc.name, func(t *testing.T) {
				for stop := 0; ; stop++ {
					if !stopAt(t, start(t), stop, tc.server, tc.steps(""), tc.want, theirs, tc.name) || t.Failed() {
						if stop < 2 { // TextEdit: one look, and the save replaces the file
							t.Errorf("only %d moments", stop)
						}
						return
					}
				}
			})
		}
	}
}

// stopAt stops the app at the moment n, and reports whether there was such a moment. What
// the app does after that is not in its database, as after a crash.
func stopAt(t *testing.T, a *offlineApp, n int, server map[string][]byte, steps []moveStep, want map[string][]byte, theirs []byte, name string) bool {
	t.Helper()
	for file, body := range server {
		if !a.c.save("/"+file, body) {
			t.Fatal(a.c.log)
		}
	}
	a.send()
	if a.uploaded(20*time.Second) != 0 {
		t.Fatal(a.rows())
	}
	a.offline()
	a.steps(steps...)
	stopped := make(chan string, 1)
	image := filepath.Join(a.dir, "stopped.db")
	var mu sync.Mutex
	moment, over := 0, false
	onSettle(t, func(after bool, call, file string) error {
		mu.Lock()
		defer mu.Unlock()
		if moment == n && !over {
			if _, err := a.store.DB().Exec(`VACUUM INTO ?`, image); err != nil {
				t.Error(err)
			}
			if err := os.CopyFS(filepath.Join(a.dir, "stopped"), os.DirFS(filepath.Join(a.dir, "spool"))); err != nil {
				t.Error(err)
			}
			a.admission(func(func(string) *namespaceOperation, string) *namespaceOperation { return nil }) // no upload begins
			over = true
			stopped <- fmt.Sprintf("%s %s, after it: %v", call, file, after)
		}
		moment++
		if over {
			return syscall.EIO
		}
		return nil
	})
	a.online()
	var where string
	for end := time.Now().Add(20 * time.Second); where == "" && a.waiting() > 0 && time.Now().Before(end); {
		select {
		case where = <-stopped:
		case <-time.After(10 * time.Millisecond):
			a.drainer.wakeNonBlocking()
		}
	}
	if where == "" {
		select {
		case where = <-stopped:
		default:
			settleHook.Store(nil)
			return false
		}
	}
	a.stop()
	db := filepath.Join(a.dir, "meta.db")
	spool := filepath.Join(a.dir, "spool")
	if err := errors.Join(os.Rename(image, db), os.RemoveAll(db+"-wal"), os.RemoveAll(db+"-shm"),
		os.RemoveAll(spool), os.Rename(filepath.Join(a.dir, "stopped"), spool)); err != nil {
		t.Fatal(err)
	}
	settleHook.Store(nil)
	if theirs != nil {
		swapFile(t, filepath.Join(a.nas, "x"), theirs)
	}
	a.run()
	a.nothingWaits(20 * time.Second)
	if theirs != nil {
		all := a.tree()
		if !bytes.Equal(all["x"], theirs) {
			t.Error("the teammate's file is not there")
		}
		for name := range all {
			if isAside(name) {
				t.Errorf("%s has a technical name", name)
			}
		}
		if mine := want["x"]; bytes.Equal(mine, moveSaves[0]) && !bytes.Equal(all["x (conflict)"], mine) {
			t.Error("the own save is not beside it")
		}
	} else {
		a.ends(want)
		a.shows("after the stop", want)
	}
	if t.Failed() {
		t.Errorf("%s, stopped at moment %d: %s", name, n, where)
	}
	pin.SetOffline(false)
	return true
}

// A teammate gives the folder another name just when a file in it has its name in
// between. The list of this Mac hears of it, and the file gets its name.
func TestFolderIsRenamedWhileAFileHasTheNameInBetween(t *testing.T) {
	a := startOfflineApp(t)
	a.allOnServer(map[string][]byte{"x": moveOld}, "d")
	a.offline()
	a.steps(stepMove("d/x", "d/y"))
	var once sync.Once
	onSettle(t, func(after bool, call, name string) error {
		if after && call == "rename" {
			once.Do(func() {
				if err := os.Rename(filepath.Join(a.nas, "d"), filepath.Join(a.nas, "e")); err != nil {
					t.Error(err)
				}
			})
		}
		return nil
	})
	a.online()
	a.nothingWaits(20 * time.Second)
	a.namesComeBack("e", map[string][]byte{"e/": nil, "e/x": moveOld})
}

// namesComeBack lets the news of the folder dir reach this Mac, and waits until the
// server is want.
func (a *offlineApp) namesComeBack(dir string, want map[string][]byte) {
	a.t.Helper()
	entries, err := os.ReadDir(filepath.Join(a.nas, dir))
	if err != nil {
		a.t.Fatal(err)
	}
	for _, e := range entries {
		fi, err := e.Info()
		if err != nil {
			a.t.Fatal(err)
		}
		if err := a.store.Insert(metadata.MakeEntry(path.Join(dir, e.Name()), false, fi.Size(), fi.ModTime(), statInode(fi))); err != nil {
			a.t.Fatal(err)
		}
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		a.drainer.namesLooked.Store(0)
		a.drainer.wakeNonBlocking()
		if maps.EqualFunc(a.tree(), want, bytes.Equal) {
			break
		}
	}
	all := a.tree()
	for name, body := range want {
		if got, ok := all[name]; !ok || !bytes.Equal(got, body) {
			a.t.Errorf("%s has %d bytes, want %d", name, len(got), len(body))
		}
	}
	if len(all) != len(want) {
		a.t.Errorf("the server has %d names, want %d", len(all), len(want))
	}
}

// The record of a file with a name in between is lost, as with a new local database. The
// name says what the file was called. One of another Mac waits a day for that Mac.
func TestNameInBetweenWithoutARecord(t *testing.T) {
	for name, tc := range map[string]struct {
		mac   string // "" is this one
		gone  bool
		taken bool
		want  map[string][]byte
	}{
		"of this Mac":                {"", false, false, map[string][]byte{"x": moveOld}},
		"of this Mac, was to go":     {"", true, false, map[string][]byte{"x": moveOld}},
		"of this Mac, name is taken": {"", false, true, map[string][]byte{"x": theirVersion, "x (conflict)": moveOld}},
		"of another Mac":             {"00112233445566ff", false, false, nil},
		"of another Mac, to go":      {"00112233445566ff", true, false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			aside := path.Base(a.drainer.asideName("x", 77, tc.gone))
			if tc.mac != "" {
				instance, _ := a.drainer.instanceID()
				aside = strings.Replace(aside, instance, tc.mac, 1)
				tc.want = map[string][]byte{aside: moveOld}
			}
			if err := os.WriteFile(filepath.Join(a.nas, aside), moveOld, 0o644); err != nil {
				t.Fatal(err)
			}
			if tc.taken {
				if err := os.WriteFile(filepath.Join(a.nas, "x"), theirVersion, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			a.namesComeBack("", tc.want)
		})
	}
}

// refuses lets the server say err to the renames for which yes is true.
func refuses(t *testing.T, err *atomic.Pointer[syscall.Errno], yes func(name string) bool) {
	onSettle(t, func(after bool, call, name string) error {
		if no := err.Load(); !after && call == "rename" && no != nil && yes(name) {
			return *no
		}
		return nil
	})
}

func giveUpAfter(t *testing.T, refused, stuck time.Duration) {
	r, s := moveGivesUpAfter, moveStuckAfter
	moveGivesUpAfter, moveStuckAfter = refused, stuck
	t.Cleanup(func() { moveGivesUpAfter, moveStuckAfter = r, s })
}

// The server refuses a change after it began, for good or with an error that lasts. No
// file keeps the name in between, and one that another file was moved over stays.
func TestGiveUpInTheMiddle(t *testing.T) {
	type files = map[string][]byte
	aside, notAside := isAside, func(name string) bool { return !isAside(name) }
	swap := []moveStep{stepMove("x", "t"), stepMove("y", "x"), stepMove("t", "y")}
	for name, tc := range map[string]struct {
		no    syscall.Errno
		steps []moveStep
		where func(string) bool
		want  files
	}{
		// All further renames are refused, also the way back, until the lease is there again.
		"swap, refused":        {syscall.EROFS, swap, aside, files{"x": moveOld, "y": moveBackup}},
		"swap, an error":       {syscall.EIO, swap, aside, files{"x": moveOld, "y": moveBackup}},
		"over y, refused":      {syscall.EACCES, []moveStep{stepMove("x", "y")}, aside, files{"x": moveOld, "y": moveBackup}},
		"over y, not even off": {syscall.EACCES, []moveStep{stepMove("x", "y")}, notAside, files{"x": moveOld, "y": moveBackup}},
		"Blender, refused":     {syscall.EROFS, blenderSaves("x", moveSaves[0]), aside, files{"x": moveOld, "x (conflict)": moveSaves[0], "y": moveBackup}},
	} {
		t.Run(name, func(t *testing.T) {
			giveUpAfter(t, 200*time.Millisecond, 400*time.Millisecond)
			a := startOfflineApp(t)
			a.allOnServer(files{"x": moveOld, "y": moveBackup}, ".")
			a.offline()
			a.steps(tc.steps...)
			var no atomic.Pointer[syscall.Errno]
			no.Store(&tc.no)
			refuses(t, &no, tc.where)
			a.online()
			gaveUp := func() bool {
				a.drainer.wakeNonBlocking()
				moves, err := a.spool.Meta().WaitingMoves()
				for _, m := range moves {
					if m.To != m.Home {
						return false
					}
				}
				return err == nil
			}
			untilTrue(t, "the change is given up", gaveUp)
			if name == "swap, refused" {
				// Not even the way back works. A program must not wait for ever.
				jfs := &juiceFS{handler: a.srv.Handler()}
				untilTrue(t, "a program gets an answer", func() bool {
					a.drainer.wakeNonBlocking()
					_, err := jfs.OpenFile("y", os.O_RDONLY, 0)
					return errors.Is(err, syscall.EIO) && !errors.Is(err, errFUSETimeout)
				})
			}
			no.Store(nil)
			a.treeIs(tc.want)
		})
	}
}

// The metadata server refuses to say what the file is. That is a refusal too.
func TestServerRefusesToSayWhatAMovedFileIs(t *testing.T) {
	giveUpAfter(t, 200*time.Millisecond, time.Hour)
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(stepMove("x", "y"))
	onSettle(t, func(after bool, call, _ string) error {
		if after && call == "look" {
			return errServerRefuses
		}
		return nil
	})
	a.online()
	if status, err := BuildSpoolStatus(a.spool, a.drainer); err != nil || status.PendingFiles != 1 {
		t.Errorf("the app says that %d changes wait, %v", status.PendingFiles, err)
	}
	a.treeIs(map[string][]byte{"x": moveOld})
}

// A rename dies with the link, and the server did it. Then a teammate writes as many
// bytes into the file and sets the date back, and here the file is deleted. The time of
// the change says that it is not the file of before.
func TestTeammateWritesAfterALostRename(t *testing.T) {
	theirs := patternedPayload(len(moveOld), 7)
	for name, change := range map[string]func(file string){
		"changed": func(file string) { overwrite(t, file, theirs, true) },
		"nothing": func(string) {},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", moveOld)
			a.known("x")
			cut := func(from, to string) error {
				if err := os.Rename(from, to); err != nil {
					t.Error(err)
				}
				a.onRename.Store(nil)
				a.offline()
				return &os.LinkError{Op: "rename", Old: from, New: to, Err: os.ErrDeadlineExceeded}
			}
			a.onRename.Store(&cut)
			if !stepMove("x", "y").run(a) {
				t.Fatal(a.c.log)
			}
			a.link(true)
			time.Sleep(20 * time.Millisecond) // the clock of file times has steps
			change(filepath.Join(a.nas, "y"))
			a.link(false)
			a.steps(stepRemove("y"))
			a.online()
			want := map[string][]byte{}
			if name == "changed" {
				want["x (conflict)"] = theirs
			}
			a.treeIs(want)
		})
	}
}

// With a link a person renames a file and makes a new one at its name. The link goes,
// and the person deletes the renamed one within a minute. A teammate changed that one
// after the rename, so it keeps the name that it has.
func TestTeammateChangesAFileAfterItWasMoved(t *testing.T) {
	for name, change := range map[string]func(file string){
		"replaced": func(file string) { swapFile(t, file, theirVersion) },
		"changed":  func(file string) { overwrite(t, file, theirVersion, false) },
		"nothing":  func(string) {},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.allOnServer(map[string][]byte{"report": moveOld}, "d")
			a.known("d/report")
			if !stepMove("d/report", "d/old").run(a) || !a.c.save("/d/report", moveSaves[0]) {
				t.Fatal(a.c.log)
			}
			a.offline()
			a.steps(stepRemove("d/old"))
			a.link(true)
			time.Sleep(20 * time.Millisecond) // the clock of file times has steps
			change(filepath.Join(a.nas, "d/old"))
			a.online()
			want := map[string][]byte{"d/": nil, "d/report": moveSaves[0]}
			if name != "nothing" {
				want["d/old"] = theirVersion
			}
			a.treeIs(want)
		})
	}
}

// The app stops after it wrote down that a moved file is deleted, or moved once more,
// and before its list has it. The program got no answer, and it is told no when it asks
// again. So the server gets what the list shows.
func TestStopBetweenTheSecondRecordAndTheList(t *testing.T) {
	for name, second := range map[string]func(h *JuiceMountHandler, row *metadata.Entry) error{
		"delete": func(h *JuiceMountHandler, row *metadata.Entry) error {
			_, err := h.deleteAlone("y", row, h.localSave("y"), false)
			return err
		},
		"rename": func(h *JuiceMountHandler, row *metadata.Entry) error {
			c, err := h.moveAlone("y", "z", row, nil, localSave{})
			if err == nil {
				_, err = c.record("z")
			}
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", moveOld)
			a.known("x")
			a.offline()
			a.steps(stepMove("x", "y"))
			if err := second(a.srv.Handler(), a.store.LookupByPath("y")); err != nil {
				t.Fatal(err)
			}
			a.restart()
			want := map[string][]byte{"y": moveOld}
			a.shows("after the start", want)
			a.online()
			a.ends(want)
			a.shows("online", want)
		})
	}
}

// A save that was set aside is on this Mac only. The file of the server that it goes
// over stays then, although the program deleted it.
func TestFileStaysForASaveThatWasSetAside(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(textEditSaves("x", moveSaves[0], false)...)
	if _, err := a.store.DB().Exec(`UPDATE spool_entries SET drain_state='failed', last_error='set aside' WHERE nfs_path='x' AND drain_state<>'done'`); err != nil {
		t.Fatal(err)
	}
	a.link(true)
	a.drainer.settleWaitingMoves(a.drainer.nsRoute(), nil) // before the uploader tries the save again
	if moves, err := a.spool.Meta().WaitingMoves(); err != nil || len(moves) != 0 {
		t.Errorf("%d records, %v", len(moves), err)
	}
	if all := a.tree(); len(all) != 1 || !bytes.Equal(all["x"], moveOld) {
		t.Errorf("the server has %d files", len(all))
	}
}

// A file gets the name of one that was moved away and deleted, and then a save goes over
// it. The save replaces that file, and the deleted one goes.
func TestSaveOverTheNextFileAtAName(t *testing.T) {
	for name, steps := range map[string][]moveStep{
		"deleted last":  {stepMove("x", "y"), stepMove("z", "x"), stepSave("x", moveSaves[0]), stepRemove("y")},
		"in two steps":  {stepMove("z", "t"), stepMove("x", "y"), stepMove("t", "x"), stepSave("x", moveSaves[0]), stepRemove("y")},
		"deleted first": {stepMove("x", "y"), stepRemove("y"), stepMove("z", "x"), stepSave("x", moveSaves[0])},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", moveOld)
			a.onServer("/z", moveBackup)
			a.offline()
			a.steps(steps...)
			var mu sync.Mutex
			unlinked := map[string]bool{}
			onSettle(t, func(after bool, call, name string) error {
				if after && call == "unlink" {
					b, _ := readInBetween(name)
					mu.Lock()
					unlinked[b.was] = true
					mu.Unlock()
				}
				return nil
			})
			a.online()
			a.ends(map[string][]byte{"x": moveSaves[0]})
			settleHook.Store(nil)
			mu.Lock()
			defer mu.Unlock()
			if !unlinked["x"] {
				t.Errorf("the save took the place of the wrong file: %v", unlinked)
			}
		})
	}
}

// The user goes on just when the server is brought in order for a file.
func TestUserGoesOnDuringTheSettle(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(stepMove("x", "y"))
	var once sync.Once
	a.atPhase.Store(func(phase, name string) {
		if phase != "settle" {
			return
		}
		once.Do(func() {
			moves, err := a.spool.Meta().WaitingMoves()
			if err != nil || len(moves) != 1 {
				t.Error(moves, err)
				return
			}
			moves[0].To = "z"
			row := a.store.LookupByPath("y")
			if err := errors.Join(a.spool.putMoves(moves), a.store.Delete("y"), a.store.Insert(metadata.MakeEntry("z", false, row.Size, row.Mtime, row.Inode))); err != nil {
				t.Error(err)
			}
		})
	})
	a.online()
	a.ends(map[string][]byte{"z": moveOld})
}

// Teammates hear of a rename and a delete when the server has them, and not before.
func TestTeammatesHearOfAMoveWhenItIsDone(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/v", moveBackup)
	var mu sync.Mutex
	var heard []string
	hear := func(e metadata.MetadataEvent) {
		mu.Lock()
		defer mu.Unlock()
		if e.Op == "rename" || e.Op == "delete" {
			heard = append(heard, e.Op+" "+e.OldPath+" "+e.Path)
		}
	}
	a.srv.Handler().hearEvent.Store(&hear)
	said := func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(heard) }
	a.offline()
	a.steps(stepMove("x", "y"), stepMove("v", "w"), stepRemove("w"))
	if s := said(); len(s) != 0 {
		t.Errorf("offline, teammates hear %q", s)
	}
	a.online()
	a.ends(map[string][]byte{"y": moveOld})
	s := said()
	slices.Sort(s)
	if !slices.Equal(s, []string{"delete  v", "rename x y"}) {
		t.Errorf("teammates hear %q", s)
	}
}

// A file that goes away gets the name that an NFS client gives a file which it hides
// before the delete, in its own folder and straight from its own name. The version
// history of the server knows then which file it was. macOS never makes such a name.
func TestDeletedFileIsHiddenAsTheHistoryExpects(t *testing.T) {
	hidden := func(name string) bool { // jmHiddenName of the JuiceFS patch for the history
		rest, ok := strings.CutPrefix(path.Base(name), ".nfs")
		return ok && rest != "" && strings.Trim(rest, "0123456789abcdefABCDEF.") == ""
	}
	long := strings.Repeat("ä", 120)
	for name, tc := range map[string]struct {
		file  string
		steps []moveStep
	}{
		"mv and rm":        {"d/x", []moveStep{stepMove("d/x", "e/y"), stepRemove("e/y")}},
		"mv over":          {"d/y", []moveStep{stepMove("d/x", "d/y")}},
		"a long name":      {"d/" + long, []moveStep{stepMove("d/"+long, "d/y"), stepRemove("d/y")}},
		"swapped and gone": {"d/y", []moveStep{stepMove("d/x", "d/t"), stepMove("d/y", "d/x"), stepMove("d/t", "d/y"), stepRemove("d/x")}},
	} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineApp(t)
			a.allOnServer(map[string][]byte{"x": moveOld, "y": moveBackup, long: moveTag}, "d", "e")
			a.offline()
			a.steps(tc.steps...)
			var mu sync.Mutex
			var renamed, unlinked []string
			onSettle(t, func(after bool, call, name string) error {
				mu.Lock()
				defer mu.Unlock()
				if !after && call == "rename" {
					renamed = append(renamed, name)
				} else if !after && call == "unlink" {
					unlinked = append(unlinked, name)
				}
				return nil
			})
			a.online()
			a.nothingWaits(20 * time.Second)
			mu.Lock()
			defer mu.Unlock()
			found := false
			for _, name := range unlinked {
				b, _ := readInBetween(name)
				if !hidden(name) || hiddenName(name) || !b.gone || b.was == "" || len(path.Base(name)) > 255 {
					t.Errorf("deleted under the name %q", name)
				}
				found = found || path.Dir(name) == path.Dir(tc.file) && strings.HasPrefix(path.Base(tc.file), b.was)
			}
			if !found || !slices.Contains(renamed, tc.file) {
				t.Errorf("%q was renamed from %q", unlinked, renamed)
			}
		})
	}
}

// The server's file had the first form when the link went away in the middle of a swap,
// and then the user deleted it. It gets its own name first.
func TestDeleteOfAFileThatHadANameInBetween(t *testing.T) {
	a := startOfflineApp(t)
	a.allOnServer(map[string][]byte{"x": moveOld, "y": moveBackup}, "d")
	a.offline()
	a.steps(stepMove("d/x", "d/t"), stepMove("d/y", "d/x"), stepMove("d/t", "d/y"))
	var once sync.Once
	cut := make(chan struct{})
	var mu sync.Mutex
	var from []string
	onSettle(t, func(after bool, call, name string) error {
		err := error(nil)
		if after && call == "look" && isAside(name) {
			once.Do(func() { a.offline(); close(cut); err = syscall.EIO })
		}
		mu.Lock()
		defer mu.Unlock()
		if !after && call != "look" {
			from = append(from, call+" "+name)
		}
		return err
	})
	a.online()
	<-cut
	untilTrue(t, "the names are free", func() bool { return len(a.held()) == 0 })
	a.steps(stepRemove("d/x"), stepRemove("d/y"))
	a.online()
	a.treeIs(map[string][]byte{"d/": nil})
	mu.Lock()
	defer mu.Unlock()
	for i, call := range from {
		if name, unlink := strings.CutPrefix(call, "unlink "); unlink {
			if b, _ := readInBetween(name); !b.gone || !slices.Contains(from[:i], "rename d/"+b.was) {
				t.Errorf("%q after %q", call, from[:i])
			}
		}
	}
}
