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
