package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// readShown reads what a program on this Mac sees under name.
func readShown(t *testing.T, jfs *juiceFS, name string) string {
	t.Helper()
	f, err := jfs.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// saved writes name as a program on this Mac does, and leaves it in the spool.
func saved(t *testing.T, jfs *juiceFS, name, text string) {
	t.Helper()
	tmp := name + ".saving"
	simulateNFSCreateThenWrite(t, jfs, tmp, []byte(text), 1<<20)
	if err := jfs.Rename(tmp, name); err != nil {
		t.Fatal(err)
	}
}

func add(word string) func([]byte) ([]byte, error) {
	return func(old []byte) ([]byte, error) { return append(bytes.Clone(old), word...), nil }
}

func noTemporaries(t *testing.T, jfs *juiceFS, dir string) {
	t.Helper()
	list, err := jfs.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, fi := range list {
		if strings.HasPrefix(fi.Name(), ".jm-") {
			t.Errorf("%s stays in the folder", fi.Name())
		}
	}
}

// A program saved the file a moment ago and it is not uploaded. The edit starts from
// that save, and the mount and the volume get both.
func TestEditFileStartsFromASaveThatWaits(t *testing.T) {
	jfs, spool, drainer, volume := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "old ")
	if err := h.EditFile([]string{"a.json", "b.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" {
		t.Errorf("the mount shows %q", got)
	}
	if !spool.HasPending("a.json") {
		t.Error("the edit did not take the way of a save")
	}
	waitFor(t, 20*time.Second, func() bool {
		spool.sweepOnce(0)
		drainAllForTest(t, drainer)
		return !spool.HasPending("a.json")
	})
	if got, err := os.ReadFile(filepath.Join(volume, "a.json")); err != nil || string(got) != "old new" {
		t.Errorf("the volume has %q (%v)", got, err)
	}
	noTemporaries(t, jfs, "")
	if list, _ := os.ReadDir(volume); len(list) != 1 {
		t.Errorf("the volume has %v", list)
	}
}

// The names count in their order, and a new file gets the first one. The rights of the
// file stay.
func TestEditFileTakesTheFirstNameThatIsThere(t *testing.T) {
	jfs, spool, drainer, volume := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	names := []string{"a.json", "b.json"}
	saved(t, jfs, "b.json", "b")
	if err := h.Change(jfs).Chmod("b.json", 0o600); err != nil {
		t.Fatal(err)
	}
	if err := h.EditFile(names, 1<<20, add("+")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "b.json"); got != "b+" {
		t.Errorf("b.json is %q", got)
	}
	if _, err := jfs.Stat("a.json"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a.json: %v", err)
	}
	seen := "not asked"
	if err := h.EditFile([]string{"/c.json", "d.json"}, 1<<20, func(old []byte) ([]byte, error) {
		seen = fmt.Sprint(old == nil)
		return []byte("c"), nil
	}); err != nil || seen != "true" {
		t.Fatalf("a new file: %v, no old text: %s", err, seen)
	}
	if got := readShown(t, jfs, "c.json"); got != "c" {
		t.Errorf("c.json is %q", got)
	}
	waitFor(t, 20*time.Second, func() bool {
		spool.sweepOnce(0)
		drainAllForTest(t, drainer)
		return !spool.HasPending("b.json") && !spool.HasPending("c.json")
	})
	for name, want := range map[string]os.FileMode{"b.json": 0o600, "c.json": 0o644} {
		if fi, err := os.Stat(filepath.Join(volume, name)); err != nil || fi.Mode().Perm() != want {
			t.Errorf("%s has the rights %v (%v), want %v", name, fi.Mode(), err, want)
		}
	}
	noTemporaries(t, jfs, "")
}

// A program saves the file while the edit is on its way: the edit starts again from
// that save. A file that never stops changing keeps the last save.
func TestEditFileKeepsASaveInBetween(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	defer func() { beforeEditRename = func(_, _ string) {} }()
	for name, there := range map[string]bool{"was-there.json": true, "was-not-there.json": false} {
		if there {
			saved(t, jfs, name, "old ")
		}
		saves := 0
		beforeEditRename = func(_, _ string) {
			if saves++; saves <= 2 {
				saved(t, jfs, name, fmt.Sprintf("save %d ", saves))
			}
		}
		if err := h.EditFile([]string{name}, 1<<20, add("new")); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := readShown(t, jfs, name); got != "save 2 new" {
			t.Errorf("%s is %q", name, got)
		}
	}
	saves := 0
	beforeEditRename = func(_, _ string) { saves++; saved(t, jfs, "x.json", fmt.Sprint("save ", saves)) }
	err := h.EditFile([]string{"x.json"}, 1<<20, add("new"))
	if got := readShown(t, jfs, "x.json"); !errors.Is(err, ErrEditChanged) || got != fmt.Sprint("save ", editTries) {
		t.Errorf("a file that never stops changing: %v, %q", err, got)
	}
	noTemporaries(t, jfs, "")
}

// Nothing changes when the edit refuses the text, has nothing to do, or the file is
// not one to edit.
func TestEditFileLeavesTheFile(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "text")
	refused := errors.New("not understood")
	if err := jfs.MkdirAll("folder.json", 0o755); err != nil {
		t.Fatal(err)
	}
	for what, c := range map[string]struct {
		name  string
		limit int64
		edit  func([]byte) ([]byte, error)
		want  func(error) bool
	}{
		"refused":       {"a.json", 100, func([]byte) ([]byte, error) { return nil, refused }, func(e error) bool { return errors.Is(e, refused) }},
		"nothing to do": {"a.json", 100, func([]byte) ([]byte, error) { return nil, nil }, func(e error) bool { return e == nil }},
		"too large":     {"a.json", 3, add("x"), func(e error) bool { return e != nil }},
		"a folder":      {"folder.json", 100, add("x"), func(e error) bool { return e != nil }},
		"no folder":     {"no/such/a.json", 100, add("x"), func(e error) bool { return errors.Is(e, os.ErrNotExist) }},
	} {
		if err := h.EditFile([]string{c.name}, c.limit, c.edit); !c.want(err) {
			t.Errorf("%s: %v", what, err)
		}
	}
	if got := readShown(t, jfs, "a.json"); got != "text" {
		t.Errorf("a.json is %q", got)
	}
	if _, err := jfs.Stat("no"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a folder was made: %v", err)
	}
	noTemporaries(t, jfs, "")
}

// The rename takes longer than a call may, and goes on. The edit asks again and is done.
func TestEditFileWhoseRenameIsSlow(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	holds := installPhaseHolds(jfs)
	saved(t, jfs, "a.json", "old ")
	defer func() { beforeEditRename = func(_, _ string) {} }()
	beforeEditRename = func(_, tmp string) {
		slow := holds.hold("publish", tmp)
		t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "250")
		go func() {
			<-slow.entered
			time.Sleep(400 * time.Millisecond)
			close(slow.release)
		}()
	}
	if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" || !spool.HasPending("a.json") {
		t.Errorf("a.json is %q", got)
	}
	noTemporaries(t, jfs, "")
}

// Edits at one moment: each one is in the file at the end.
func TestEditFileManyAtOneMoment(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "a.json", "")
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add(fmt.Sprintf("<%d>", i))); err != nil {
				t.Errorf("edit %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	got := readShown(t, jfs, "a.json")
	for i := 0; i < 20; i++ {
		if !strings.Contains(got, fmt.Sprintf("<%d>", i)) {
			t.Errorf("edit %d is not in %q", i, got)
		}
	}
	noTemporaries(t, jfs, "")
}

// A teammate saved the file and the list of this Mac does not show it yet. The edit is
// a save like any other: the teammate's version stays under the name.
func TestEditFileLeavesATeammatesVersion(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.onServer("/x.json", teamOld)
	a.known("x.json")
	h := a.srv.Handler()
	var once sync.Once
	defer func() { beforeEditRename = func(_, _ string) {} }()
	beforeEditRename = func(_, _ string) { once.Do(func() { a.teammate("x.json", teamTheirs) }) }
	if err := h.EditFile([]string{"x.json"}, 1<<20, func([]byte) ([]byte, error) { return []byte(teamMine), nil }); err != nil {
		t.Fatal(err)
	}
	a.beside("x.json", teamTheirs, teamMine)
}
