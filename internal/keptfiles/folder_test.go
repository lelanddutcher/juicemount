package keptfiles

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var at = time.Date(2026, 12, 24, 9, 5, 7, 0, time.Local)

func put(t *testing.T, f *Folder, name, body string) string {
	t.Helper()
	src := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(src, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := f.Place(name)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Prepare(src); err != nil {
		t.Fatal(err)
	}
	if moved, err := p.Move(src); !moved || err != nil {
		t.Fatalf("%s: %v %v", name, moved, err)
	}
	if _, err := os.Lstat(src); !os.IsNotExist(err) {
		t.Fatalf("the source is still there: %v", err)
	}
	if got, err := os.ReadFile(p.Path); err != nil || string(got) != body {
		t.Fatalf("%s holds %q, %v", p.Path, got, err)
	}
	rel, _ := filepath.Rel(f.Path, p.Path)
	return rel
}

func TestNamesNeverMeet(t *testing.T) {
	for _, otherDisk := range []bool{false, true} {
		restore := AlwaysCopyForTest(otherDisk)
		f, err := Open(t.TempDir(), "Studio", at)
		if err != nil {
			t.Fatal(err)
		}
		long := strings.Repeat("ü", 125) + ".mov" // 254 bytes
		for _, c := range []struct{ name, want string }{
			{"d/clip.mov", "d/clip.mov"},
			{"d/clip.mov", "d/clip (2).mov"},
			{"d/clip.mov", "d/clip (3).mov"},
			{"/d/./.profile", "d/.profile"},
			{"d/.profile", "d/.profile (2)"},
			{"x", "x"},
			{"x/inside", "x (2)/inside"}, // a file has the folder's name
			{"d", "d (2)"},               // a folder has the file's name
			{long, long},
			{long, strings.Repeat("ü", 123) + " (2).mov"},
		} {
			if got := put(t, f, c.name, c.name+c.want); got != c.want {
				t.Errorf("%q went to %q, want %q", c.name, got, c.want)
			}
		}
		for _, bad := range []string{"", "/", "../x", "a/../../x"} {
			if p, err := f.Place(bad); err == nil {
				t.Errorf("%q got the place %s", bad, p.Path)
			}
		}
		f.Close()
		restore()
	}
}

func TestMoveNeverReplaces(t *testing.T) {
	for _, otherDisk := range []bool{false, true} {
		restore := AlwaysCopyForTest(otherDisk)
		f, err := Open(t.TempDir(), "Studio", at)
		if err != nil {
			t.Fatal(err)
		}
		src := filepath.Join(t.TempDir(), "source")
		if err := os.WriteFile(src, []byte("mine"), 0o600); err != nil {
			t.Fatal(err)
		}
		p, err := f.Place("a.mov")
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Prepare(src); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p.Path, []byte("theirs"), 0o600); err != nil { // meanwhile
			t.Fatal(err)
		}
		if moved, err := p.Move(src); moved || err == nil {
			t.Fatalf("replaced a file: %v %v", moved, err)
		}
		p.Close()
		mine, _ := os.ReadFile(src)
		theirs, _ := os.ReadFile(filepath.Join(f.Path, "a.mov"))
		if string(mine) != "mine" || string(theirs) != "theirs" {
			t.Fatalf("source %q, place %q", mine, theirs)
		}
		if names, _ := os.ReadDir(f.Path); len(names) != 1 {
			t.Fatalf("an unfinished copy is left: %v", names)
		}
		f.Close()
		restore()
	}
}

func TestFolderNames(t *testing.T) {
	home := t.TempDir()
	first, err := Open(home, "My/Vol", at)
	if err != nil {
		t.Fatal(err)
	}
	put(t, first, "a", "a")
	first.Close()
	second, err := Open(home, "My/Vol", at) // in the same second
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(home, "JuiceMount files kept from My-Vol")
	if first.Path != filepath.Join(base, "2026-12-24 09.05.07") || second.Path != first.Path+" (2)" {
		t.Fatalf("%s, %s", first.Path, second.Path)
	}
	if p, err := second.Place("folder/that/stays/empty"); err != nil {
		t.Fatal(err)
	} else {
		p.Close()
	}
	second.Close()
	if names, _ := os.ReadDir(base); len(names) != 1 {
		t.Fatalf("empty folders are left: %v", names)
	}
	// Somebody put a link where the folder goes: it is not followed.
	other := t.TempDir()
	if err := os.Symlink(other, filepath.Join(home, FolderPrefix+"Linked")); err != nil {
		t.Fatal(err)
	}
	if f, err := Open(home, "Linked", at); err == nil {
		t.Fatalf("followed a link to %s", f.Path)
	}
	if names, _ := os.ReadDir(other); len(names) != 0 {
		t.Fatalf("made %v behind the link", names)
	}
}

// The app stopped in a copy. Only what this package made and did not finish goes.
func TestRemoveStopped(t *testing.T) {
	defer AlwaysCopyForTest(true)()
	home := t.TempDir()
	f, err := Open(home, "Studio", at)
	if err != nil {
		t.Fatal(err)
	}
	put(t, f, "d/whole.mov", "whole")
	src := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(src, []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	var temps []string
	for _, name := range []string{"d/deep/a.mov", "b.mov", "only a folder/c.mov"} {
		p, err := f.Place(name) // no Close: the app is gone
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(name, "only") {
			continue
		}
		if err := p.Prepare(src); err != nil {
			t.Fatal(err)
		}
		temps = append(temps, filepath.Join(filepath.Dir(p.Path), p.temp))
	}
	const name = ".juicemount-copy-12-34"
	target := filepath.Join(t.TempDir(), "target")
	keep := []string{name + ".txt", "x" + name, ".juicemount-copy-a-b", "d/notes.txt"}
	for _, k := range keep {
		if err := os.WriteFile(filepath.Join(f.Path, k), []byte("theirs"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(target, []byte("theirs"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(f.Path, name)); err != nil {
		t.Fatal(err)
	}
	inName := filepath.Join(f.Path, "d", name) // a folder with that name, and a file in it
	if err := os.Mkdir(inName, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inName, "x"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(home, name) // not in the folder of the run
	if err := os.WriteFile(outside, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RemoveStopped(f.Path); err != nil {
		t.Fatal(err)
	}
	for _, p := range append(temps, filepath.Join(f.Path, "only a folder"), filepath.Join(f.Path, "d/deep")) {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Errorf("%s is left: %v", p, err)
		}
	}
	for _, p := range append(keep, "d/whole.mov", name, "d/"+name+"/x") {
		if _, err := os.Lstat(filepath.Join(f.Path, p)); err != nil {
			t.Errorf("a file that is not a copy is gone: %v", err)
		}
	}
	for _, p := range []string{outside, target} {
		if _, err := os.Lstat(p); err != nil {
			t.Error(err)
		}
	}

	// A run that moved nothing leaves no folder.
	empty, err := Open(home, "Other", at)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.Place("a/b/c.mov"); err != nil {
		t.Fatal(err)
	}
	if err := RemoveStopped(empty.Path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Dir(empty.Path)); !os.IsNotExist(err) {
		t.Errorf("empty folders are left: %v", err)
	}
	// Gone, or not ours: nothing to do. The disk is away: try again later.
	if err := RemoveStopped(empty.Path); err != nil {
		t.Errorf("a folder that is gone: %v", err)
	}
	theirs := filepath.Join(home, "Documents", "x", name)
	if err := os.MkdirAll(filepath.Dir(theirs), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(theirs, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RemoveStopped(filepath.Dir(theirs)); err != nil {
		t.Errorf("another folder: %v", err)
	}
	if _, err := os.Lstat(theirs); err != nil {
		t.Errorf("cleaned a folder of the person: %v", err)
	}
	if err := RemoveStopped(filepath.Join(home, "not there", FolderPrefix+"Studio", "x")); err == nil {
		t.Error("a home folder that is away counts as clean")
	}
	// A link in the place of the dated folder is not followed.
	linked := filepath.Join(filepath.Dir(f.Path), "linked")
	if err := os.WriteFile(filepath.Join(f.Path, ".juicemount-copy-1-1"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(f.Path, linked); err != nil {
		t.Fatal(err)
	}
	if err := RemoveStopped(linked); err != nil {
		t.Error(err)
	}
	if _, err := os.Lstat(filepath.Join(f.Path, ".juicemount-copy-1-1")); err != nil {
		t.Errorf("followed the link: %v", err)
	}
}
