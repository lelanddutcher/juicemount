package nfscustody

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type mountFolder struct {
	t          *testing.T
	path, home string
	announced  []string
	now        time.Time
}

// newMountFolder is a folder as the administrator helper leaves it, and a home
// for the files found in it. Nothing here mounts anything.
func newMountFolder(t *testing.T) *mountFolder {
	t.Helper()
	root := t.TempDir()
	f := &mountFolder{t: t, path: filepath.Join(root, "Vol"), home: filepath.Join(root, "home"),
		now: time.Date(2026, 12, 24, 9, 5, 7, 0, time.UTC)}
	for _, dir := range []string{f.path, f.home} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	old := targetACL
	targetACL = func(int, bool) error { return nil }
	t.Cleanup(func() {
		targetACL = old
		_ = os.Chmod(f.path, 0o700) // or TempDir cannot remove it
		_ = os.Chmod(f.home, 0o700)
	})
	return f
}

func (f *mountFolder) guard() *targetGuard {
	f.t.Helper()
	parentPath := filepath.Dir(f.path)
	parent, err := unix.Open(parentPath, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	leaf, err := unix.Open(f.path, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	g := &targetGuard{parent: parent, leaf: leaf, name: filepath.Base(f.path), parentPath: parentPath}
	if err := errors.Join(unix.Fstat(parent, &g.parentStat), unix.Fstat(leaf, &g.stat)); err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(g.Close)
	return g
}

func (f *mountFolder) prepare() error {
	f.t.Helper()
	g := f.guard()
	if err := g.identity(); err != nil {
		return err
	}
	return g.prepare(keptPlace{home: f.home, now: f.now, announce: func(p string) { f.announced = append(f.announced, p) }})
}

func (f *mountFolder) put(name, text string) {
	f.t.Helper()
	mode := f.mode()
	if err := errors.Join(os.Chmod(f.path, 0o700), os.WriteFile(filepath.Join(f.path, name), []byte(text), 0o600), os.Chmod(f.path, mode)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *mountFolder) mode() os.FileMode {
	f.t.Helper()
	st, err := os.Stat(f.path)
	if err != nil {
		f.t.Fatal(err)
	}
	return st.Mode().Perm()
}

func (f *mountFolder) names(dir string) (out []string) {
	f.t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		f.t.Fatal(err)
	}
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// kept lists every file below the kept folders as "name=text".
func (f *mountFolder) kept() (out []string) {
	f.t.Helper()
	paths, _ := filepath.Glob(filepath.Join(f.home, KeptFolderPrefix+"Vol", "*", "*"))
	hidden, _ := filepath.Glob(filepath.Join(f.home, KeptFolderPrefix+"Vol", "*", ".*"))
	for _, p := range append(paths, hidden...) {
		if text, err := os.ReadFile(p); err == nil {
			out = append(out, filepath.Base(p)+"="+string(text))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (f *mountFolder) wantReady() {
	f.t.Helper()
	if got := f.names(f.path); !slices.Equal(got, []string{MountMarker}) || f.mode() != closedFolder {
		f.t.Fatalf("not ready for a mount: %q mode %o", got, f.mode())
	}
}

// A crash may stop between any two steps; each state below is one of them. The
// first is also what 0.5.2 leaves behind.
func TestMountFolderEveryStateBecomesReadyWithoutAPassword(t *testing.T) {
	for _, tc := range []struct {
		name          string
		marker, found bool
		mode          os.FileMode
	}{
		{"new, or from 0.5.2", false, false, 0o700},
		{"marker made, still open", true, false, 0o700},
		{"ready", true, false, 0o500},
		{"closed without a marker", false, false, 0o500},
		{"a file, no marker", false, true, 0o700},
		{"a file beside the marker", true, true, 0o500},
		{"a file, moving had begun", true, true, 0o700},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMountFolder(t)
			if tc.marker {
				f.put(MountMarker, "")
			}
			var want []string
			if tc.found {
				f.put("cut.mov", "frames")
				want = []string{"cut.mov=frames"}
			}
			if err := os.Chmod(f.path, tc.mode); err != nil {
				t.Fatal(err)
			}
			for range 2 { // the second start finds the first one's result
				if err := f.prepare(); err != nil {
					t.Fatal(err)
				}
				f.wantReady()
				if got := f.kept(); !slices.Equal(got, want) {
					t.Fatalf("kept %q, want %q", got, want)
				}
			}
			if len(f.announced) != len(want) {
				t.Fatalf("announced %q", f.announced)
			}
			st, err := os.Lstat(filepath.Join(f.path, MountMarker))
			if err != nil || st.Size() != 0 || !tc.marker && st.Mode() != 0o400 {
				t.Fatalf("marker: %v %v", st, err)
			}
			if len(f.names(f.home)) != len(want) {
				t.Fatalf("home: %q", f.names(f.home))
			}
		})
	}
}

// While the volume is away, a program that goes on writing gets an error.
func TestMountFolderRefusesAWriterWhileTheVolumeIsAway(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores the mode")
	}
	f := newMountFolder(t)
	if err := f.prepare(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.path, "render.mov"), []byte("x"), 0o600); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("a write into the closed folder gave %v", err)
	}
}

// Moved files never replace each other, each run has its own dated folder, and
// files of the Finder alone move without a message.
func TestFoundFilesMoveWithoutLoss(t *testing.T) {
	f := newMountFolder(t)
	f.put(".DS_Store", "view")
	f.put("._cut.mov", "tags")
	if err := f.prepare(); err != nil {
		t.Fatal(err)
	}
	f.wantReady()
	if len(f.announced) != 0 || !slices.Equal(f.kept(), []string{"._cut.mov=tags", ".DS_Store=view"}) && !slices.Equal(f.kept(), []string{".DS_Store=view", "._cut.mov=tags"}) {
		t.Fatalf("announced %q kept %q", f.announced, f.kept())
	}
	for _, text := range []string{"one", "two"} { // the same name in the same second
		f.put("cut.mov", text)
		if err := f.prepare(); err != nil {
			t.Fatal(err)
		}
	}
	f.wantReady()
	if len(f.announced) != 2 || f.announced[0] == f.announced[1] {
		t.Fatalf("announced %q", f.announced)
	}
	for i, text := range []string{"one", "two"} {
		if got, err := os.ReadFile(filepath.Join(f.announced[i], "cut.mov")); err != nil || string(got) != text {
			t.Fatalf("%s: %q %v", f.announced[i], got, err)
		}
	}
	if want := filepath.Join(f.home, "JuiceMount files kept from Vol", "2026-12-24 09.05.07 (2)"); f.announced[0] != want {
		t.Fatalf("folder %q, want %q", f.announced[0], want)
	}
}

func TestRenameNeverReplaces(t *testing.T) {
	f := newMountFolder(t)
	f.put("a", "new")
	f.put("b", "old")
	g := f.guard()
	if err := renameNoReplace(g.leaf, "a", g.leaf, "b"); err == nil {
		t.Fatal("an existing file was replaced")
	}
}

// The folder in the home is new each time. A file of the same name that somebody
// puts there while the files move is still not replaced, and nothing is mounted.
func TestFoundFilesNeverReplaceAKeptFile(t *testing.T) {
	f := newMountFolder(t)
	f.put("clip.mov", "from the mount folder")
	err := f.guard().prepare(keptPlace{home: f.home, now: f.now, announce: func(place string) {
		if err := os.WriteFile(filepath.Join(place, "clip.mov"), []byte("somebody's"), 0o600); err != nil {
			t.Fatal(err)
		}
	}})
	var occupied *OccupiedError
	if !errors.As(err, &occupied) || !slices.Equal(f.kept(), []string{"clip.mov=somebody's"}) || !slices.Contains(f.names(f.path), "clip.mov") {
		t.Fatalf("%v; kept %v, in the folder %v", err, f.kept(), f.names(f.path))
	}
}

// Only an empty ordinary file of this user is the marker. Anything else of that
// name is somebody's file.
func TestMarkerOfAnotherKindIsAFoundFile(t *testing.T) {
	for name, make := range map[string]func(string) error{
		"with text": func(p string) error { return os.WriteFile(p, []byte("notes"), 0o600) },
		"a folder":  func(p string) error { return os.Mkdir(p, 0o700) },
		"a link":    func(p string) error { return os.Symlink("/etc/hosts", p) },
		"two names": func(p string) error {
			return errors.Join(os.WriteFile(p, nil, 0o600), os.Link(p, filepath.Join(filepath.Dir(filepath.Dir(p)), "second")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newMountFolder(t)
			if err := make(filepath.Join(f.path, MountMarker)); err != nil {
				t.Fatal(err)
			}
			if err := f.prepare(); err != nil {
				t.Fatal(err)
			}
			f.wantReady()
			if len(f.announced) != 1 || !slices.Equal(f.names(f.announced[0]), []string{MountMarker}) {
				t.Fatalf("announced %q", f.announced)
			}
		})
	}
}

// What cannot be moved is never hidden under a mount: the error names it, the
// file stays, and the folder is closed again.
func TestFileThatCannotMoveStopsTheMount(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may write everywhere")
	}
	f := newMountFolder(t)
	f.put("cut.mov", "frames")
	if err := os.Chmod(f.home, 0o500); err != nil {
		t.Fatal(err)
	}
	err := f.prepare()
	var occupied *OccupiedError
	if !errors.As(err, &occupied) || !slices.Equal(occupied.Names, []string{"cut.mov"}) ||
		!strings.Contains(err.Error(), f.path) || !strings.Contains(err.Error(), "cut.mov") || !strings.Contains(err.Error(), "Mount Now") {
		t.Fatalf("error: %v", err)
	}
	if text, err := os.ReadFile(filepath.Join(f.path, "cut.mov")); err != nil || string(text) != "frames" || f.mode() != closedFolder {
		t.Fatalf("%q %v mode %o", text, err, f.mode())
	}
	if err := os.Chmod(f.home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := f.prepare(); err != nil { // the next try goes on
		t.Fatal(err)
	}
	f.wantReady()
}

// Finder copies into the closed folder after it asks for a password, and may
// leave files and folders of root. Whatever the system allows, each is
// afterwards in exactly one place, and a mount happens only when all have moved.
func TestFilesOfRootAreMovedOrStopTheMount(t *testing.T) {
	if os.Getuid() == 0 || exec.Command("sudo", "-n", "true").Run() != nil {
		t.Skip("needs sudo without a password")
	}
	f := newMountFolder(t)
	if err := f.prepare(); err != nil {
		t.Fatal(err)
	}
	owner := []string{"-n", "sh", "-c", `echo root > "$1/of-root.mov" && mkdir "$1/Folder of root" && echo x > "$1/Folder of root/in.mov"`, "-", f.path}
	if out, err := exec.Command("sudo", owner...).CombinedOutput(); err != nil {
		t.Skipf("sudo: %s", out)
	}
	t.Cleanup(func() {
		_ = exec.Command("sudo", "-n", "chown", "-R", strings.TrimSpace(output("id", "-u")), f.path, f.home).Run()
	})
	err := f.prepare()
	var occupied *OccupiedError
	if err != nil && !errors.As(err, &occupied) {
		t.Fatal(err)
	}
	t.Logf("result: %v", err)
	if len(f.announced) != 1 || f.mode() != closedFolder {
		t.Fatalf("announced %q, mode %o", f.announced, f.mode())
	}
	here, there := f.names(f.path), f.names(f.announced[0])
	for _, name := range []string{"of-root.mov", "Folder of root"} {
		if slices.Contains(here, name) == slices.Contains(there, name) {
			t.Errorf("%q: in the mount folder %q, kept %q", name, here, there)
		}
		if named := occupied != nil && slices.Contains(occupied.Names, name); named != slices.Contains(here, name) {
			t.Errorf("%q: named=%v", name, named)
		}
	}
	if !slices.Contains(there, "of-root.mov") {
		t.Error("a file of root in the user's own folder must move")
	}
	if g := f.guard(); (g.Revalidate() == nil) != (err == nil) {
		t.Error("a mount would hide a file")
	}
}

func output(name string, args ...string) string {
	out, _ := exec.Command(name, args...).Output()
	return string(out)
}

// "Stop everything" hands the folder back as 0.5.2 expects it: empty and open.
func TestReleasedFolderSuitsAnOlderApp(t *testing.T) {
	f := newMountFolder(t)
	if err := f.prepare(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.guard().release(); err != nil {
			t.Fatal(err)
		}
		if got := f.names(f.path); len(got) != 0 || f.mode() != openFolder {
			t.Fatalf("released: %q mode %o", got, f.mode())
		}
	}
	if err := f.prepare(); err != nil {
		t.Fatal(err)
	}
	f.put("cut.mov", "frames")
	if err := f.guard().release(); err == nil || f.mode() != closedFolder || len(f.names(f.path)) != 2 {
		t.Fatalf("a folder with files was released: %v mode %o %q", err, f.mode(), f.names(f.path))
	}
}

// The checks of the folder itself stay: owner, mode, and no swap.
func TestMountFolderIdentity(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*mountFolder) error
		ok     bool
	}{
		"open":               {func(f *mountFolder) error { return os.Chmod(f.path, 0o700) }, true},
		"closed":             {func(f *mountFolder) error { return os.Chmod(f.path, 0o500) }, true},
		"writable by others": {func(f *mountFolder) error { return os.Chmod(f.path, 0o722) }, false},
		"not readable":       {func(f *mountFolder) error { return os.Chmod(f.path, 0o300) }, false},
		"swapped": {func(f *mountFolder) error {
			return errors.Join(os.Rename(f.path, f.path+"-old"), os.Mkdir(f.path, 0o700))
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newMountFolder(t)
			g := f.guard()
			if err := tc.change(f); err != nil {
				t.Fatal(err)
			}
			if err := g.identity(); (err == nil) != tc.ok {
				t.Fatalf("identity: %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// The whole start with the real checks: the child sees a closed folder with the
// marker, the found file is safe, and the folder stays ready after a failure.
func TestStartCommandPreparesTheFolder(t *testing.T) {
	requireDarwinNativeTarget(t)
	c, _, spec := harmlessMountChild(t, `ls -lA "$6" > "$0.saw"; exit 7`)
	if err := os.WriteFile(filepath.Join(spec.MountPath, "cut.mov"), []byte("frames"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.home = t.TempDir()
	var announced []string
	c.SetKeptFiles(func(p string) { announced = append(announced, p) })
	t.Cleanup(func() { _ = os.Chmod(spec.MountPath, 0o700) })
	<-c.createOperation(context.Background(), c.startCommand)
	saw, err := os.ReadFile(c.mountExecutable + ".saw")
	if err != nil || strings.Contains(string(saw), "cut.mov") || !strings.Contains(string(saw), "-r--------") || !strings.Contains(string(saw), MountMarker) {
		t.Fatalf("the mount command saw %q (%v); job: %v", saw, err, c.jobErr)
	}
	if len(announced) != 1 {
		t.Fatalf("announced %q", announced)
	}
	if text, err := os.ReadFile(filepath.Join(announced[0], "cut.mov")); err != nil || string(text) != "frames" {
		t.Fatalf("kept: %q %v", text, err)
	}
	if err := ReleaseFolder(spec.MountPath); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(context.Background(), 2*time.Second); err != nil {
		t.Fatal(err)
	}
}

// A folder of root with files in it: no password prompt for a change that the
// helper then refuses. The marker of another account is no such file.
func TestOccupiedFolderOfRootAsksForNoPassword(t *testing.T) {
	f := newMountFolder(t)
	if err := occupiedFolder(f.path); err != nil {
		t.Fatal(err)
	}
	f.put(MountMarker, "")
	if err := occupiedFolder(f.path); err != nil {
		t.Fatal(err)
	}
	f.put("cut.mov", "frames")
	var occupied *OccupiedError
	if err := occupiedFolder(f.path); !errors.As(err, &occupied) || !strings.Contains(err.Error(), "cut.mov") {
		t.Fatalf("got %v", err)
	}
}

// The administrator step takes a folder over only when nothing of anybody is in
// it: no file at all, or the empty marker.
func TestOnlyAFreeFolderIsHandedOver(t *testing.T) {
	for _, tc := range []struct {
		name         string
		fill         func(*mountFolder) error
		free, marked bool
	}{
		{"empty", func(*mountFolder) error { return nil }, true, false},
		{"the marker", func(f *mountFolder) error { f.put(MountMarker, ""); return nil }, true, true},
		{"a marker with text", func(f *mountFolder) error { f.put(MountMarker, "x"); return nil }, false, false},
		{"a file", func(f *mountFolder) error { f.put("a", ""); return nil }, false, false},
		{"a file beside the marker", func(f *mountFolder) error { f.put(MountMarker, ""); f.put(".DS_Store", ""); return nil }, false, false},
		{"a folder", func(f *mountFolder) error { return os.Mkdir(filepath.Join(f.path, MountMarker), 0o700) }, false, false},
		{"a link", func(f *mountFolder) error { return os.Symlink("x", filepath.Join(f.path, MountMarker)) }, false, false},
		{"a marker with a second name", func(f *mountFolder) error {
			f.put(MountMarker, "")
			return os.Link(filepath.Join(f.path, MountMarker), filepath.Join(f.home, "b"))
		}, false, false},
	} {
		f := newMountFolder(t)
		if err := tc.fill(f); err != nil {
			t.Fatal(err)
		}
		before := f.names(f.path)
		marked, err := freeToHandOver(f.guard().leaf)
		if (err == nil) != tc.free || marked != tc.marked || !slices.Equal(f.names(f.path), before) {
			t.Errorf("%s: marked=%v %v", tc.name, marked, err)
		}
	}
}

// Another account's folder is named with its owner and what helps, before the
// password and after a refusal.
func TestAFolderOfAnotherAccountIsNamed(t *testing.T) {
	f := newMountFolder(t)
	me := uint32(os.Getuid())
	if foreignFolder(f.path, me) != nil || foreignFolder("/", me) != nil || foreignFolder(filepath.Join(f.path, "gone"), me+1) != nil {
		t.Fatal("our folder, the system's or none is not another account's")
	}
	owner := accountName(me)
	if owner == "" || accountName(4000000001) != "with the number 4000000001" {
		t.Fatalf("names %q %q", owner, accountName(4000000001))
	}
	var foreign *ForeignFolderError
	cause := errors.New("cause")
	if err := needsAdministrator(f.path, me+1, cause); !errors.Is(err, ErrNeedsAdministrator) || !errors.As(err, &foreign) || foreign.Refused ||
		!strings.Contains(err.Error(), "account "+owner) || !strings.Contains(err.Error(), "Mount Now") {
		t.Fatal(err)
	}
	if err := needsAdministrator(f.path, me, cause); !errors.Is(err, ErrNeedsAdministrator) || !errors.Is(err, cause) || errors.As(err, &foreign) {
		t.Fatal(err)
	}

	req := testProvisionRequest()
	req.Path, req.UID = f.path, me+1
	raw, err := json.Marshal(provisionReceipt{Request: req, State: "refused", NoEffects: true})
	if err != nil {
		t.Fatal(err)
	}
	c := &Controller{}
	if err := c.finishProvision(req, raw, nil, nil, nil); !errors.As(err, &foreign) || !foreign.Refused || !c.provisionSettled || !strings.Contains(err.Error(), "account "+owner) {
		t.Fatal(err)
	}
}

// Nothing moved, nothing left behind in the user's home.
func TestUnusedKeptFolderGoesAway(t *testing.T) {
	f := newMountFolder(t)
	k, err := openKeptFolder(f.home, "Vol", f.now)
	if err != nil {
		t.Fatal(err)
	}
	k.close()
	if left := f.names(f.home); len(left) != 0 {
		t.Fatalf("home: %q", left)
	}
}
