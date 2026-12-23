package derivatives

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// These run as root on a real JuiceFS mount, JM_TEST_DERIV_JFS, whose trash
// nobody else fills at that time. The trash lab does that (test/trash-lab,
// part farm): no other test reaches the code that talks to the mount.

func onJuiceFS(t *testing.T) (*os.File, string) {
	t.Helper()
	root := os.Getenv("JM_TEST_DERIV_JFS")
	if root == "" {
		t.Skip("set JM_TEST_DERIV_JFS to a JuiceFS mount, as root")
	}
	p := filepath.Join(root, "derivtest", t.Name())
	_ = os.RemoveAll(p)
	if err := os.MkdirAll(p, 0o755); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if jfsControl(int(d.Fd())) == "" {
		t.Fatal("no control file: this would test the plain way")
	}
	return d, p
}

// inTrash is the set of names in the volume's trash.
func inTrash(t *testing.T) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	top := filepath.Join(os.Getenv("JM_TEST_DERIV_JFS"), ".trash")
	hours, err := os.ReadDir(top)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hours {
		es, _ := os.ReadDir(filepath.Join(top, h.Name()))
		for _, e := range es {
			out[h.Name()+"/"+e.Name()] = true
		}
	}
	return out
}

// noTrash fails when something came into the trash since before.
func noTrash(t *testing.T, before map[string]bool) {
	t.Helper()
	for n := range inTrash(t) {
		if !before[n] {
			t.Errorf("in the trash: %s", n)
		}
	}
}

func put(t *testing.T, p, s string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

// holds compares the whole tree under p: "name=contents", folders "name/".
func holds(t *testing.T, p string, want ...string) {
	t.Helper()
	var got []string
	_ = filepath.WalkDir(p, func(q string, d fs.DirEntry, err error) error {
		if err != nil || q == p {
			return err
		}
		rel, _ := filepath.Rel(p, q)
		if d.IsDir() {
			got = append(got, rel+"/")
		} else if d.Type()&fs.ModeSymlink != 0 {
			to, _ := os.Readlink(q)
			got = append(got, rel+"->"+to)
		} else {
			b, _ := os.ReadFile(q)
			got = append(got, rel+"="+string(b))
		}
		return nil
	})
	sort.Strings(got)
	sort.Strings(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("holds %q, want %q", got, want)
	}
}

func TestJuiceFSReplaceAndRemoveLeaveNoTrash(t *testing.T) {
	d, p := onJuiceFS(t)
	before := inTrash(t)
	for i := range 5 {
		if err := WriteFileAt(d, "manifest.json", fmt.Appendf(nil, "version %d", i), 0o644); err != nil {
			t.Fatal(err)
		}
		holds(t, p, fmt.Sprintf("manifest.json=version %d", i))
		staged, err := StageReaderAt(d, "poster.jpg", strings.NewReader("poster"), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			DiscardStagedAt(d, staged)
		} else if err := CommitStagedAt(d, staged, "poster.jpg"); err != nil {
			t.Fatal(err)
		}
		removeName(int(d.Fd()), "poster.jpg")
	}
	holds(t, p, "manifest.json=version 4")
	noTrash(t, before)
}

func TestJuiceFSFolderAtTheFinalName(t *testing.T) {
	d, p := onJuiceFS(t)
	put(t, p+"/manifest.json/inner/keep.txt", "a user's file")
	before := inTrash(t)
	if err := WriteFileAt(d, "manifest.json", []byte("new"), 0o644); !errors.Is(err, unix.EISDIR) {
		t.Errorf("got %v, want 'is a directory'", err)
	}
	holds(t, p, "manifest.json/", "manifest.json/inner/", "manifest.json/inner/keep.txt=a user's file")
	noTrash(t, before)
}

func TestJuiceFSLinkAtTheFinalName(t *testing.T) {
	d, p := onJuiceFS(t)
	put(t, p+"/user.mov", "a user's clip")
	if err := errors.Join(os.Symlink("user.mov", p+"/poster.jpg"), os.Link(p+"/user.mov", p+"/strip.jpg")); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(WriteFileAt(d, "poster.jpg", []byte("poster"), 0o644), WriteFileAt(d, "strip.jpg", []byte("strip"), 0o644)); err != nil {
		t.Fatal(err)
	}
	holds(t, p, "user.mov=a user's clip", "poster.jpg=poster", "strip.jpg=strip")
}

// The request to JuiceFS would take a folder with everything in it.
func TestJuiceFSRemoveIsForFilesOnly(t *testing.T) {
	d, p := onJuiceFS(t)
	put(t, p+"/sub/inner/keep.txt", "x")
	before := inTrash(t)
	removeName(int(d.Fd()), "sub")
	holds(t, p, "sub/", "sub/inner/", "sub/inner/keep.txt=x")
	noTrash(t, before)
}

// Several workers replace files while other programs start and end, as ffmpeg
// does in the farm.
func TestJuiceFSManyWritersOfOneFile(t *testing.T) {
	d, p := onJuiceFS(t)
	before := inTrash(t)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				_ = exec.Command("true").Run()
			}
		}
	}()
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 25 {
				if err := WriteFileAt(d, "manifest.json", bytes.Repeat([]byte{byte('a' + w)}, 4096+i), 0o644); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	b, _ := os.ReadFile(p + "/manifest.json")
	if len(b) < 4096 || bytes.Count(b, b[:1]) != len(b) {
		t.Errorf("%d bytes, not the whole file of one writer", len(b))
	}
	holds(t, p, "manifest.json="+string(b))
	noTrash(t, before)
}

func TestJuiceFSSweepLeavesNoTrash(t *testing.T) {
	d, p := onJuiceFS(t)
	put(t, p+"/.stage-60-5-proxy.mp4", "half a file")
	before := inTrash(t)
	sweepUnfinished(int(d.Fd()), time.Now().Add(unfinishedAge+time.Minute))
	holds(t, p)
	noTrash(t, before)
}

// The remembered control file is of another mount, or a folder without a path
// was asked for first: the next replace finds the right one.
func TestJuiceFSControlFileIsCheckedAgain(t *testing.T) {
	d, p := onJuiceFS(t)
	var st unix.Stat_t
	if err := unix.Fstat(int(d.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	before := inTrash(t)
	other := filepath.Join(t.TempDir(), ".control")
	put(t, other, "")
	jfsControls.Store(st.Dev, other)
	for i := range 2 {
		if err := WriteFileAt(d, "manifest.json", fmt.Appendf(nil, "%d", i), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if b, _ := os.ReadFile(other); len(b) != 0 {
		t.Errorf("a request went into another file: %q", b)
	}
	noTrash(t, before)

	jfsControls.Delete(st.Dev)
	gone := filepath.Join(p, "gone")
	if err := os.Mkdir(gone, 0o755); err != nil {
		t.Fatal(err)
	}
	g, err := os.Open(gone)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	if ctl := jfsControl(int(g.Fd())); ctl != "" {
		t.Errorf("found %q for a folder that is gone", ctl)
	}
	before = inTrash(t)
	if err := WriteFileAt(d, "manifest.json", []byte("2"), 0o644); err != nil {
		t.Fatal(err)
	}
	noTrash(t, before)
}
