package nfs

import (
	"os"
	"sort"
	"strings"
	"testing"
)

func TestReaddirPairsAppleDoubleBeforePrincipal(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "1")
	names := []string{"z.mov", "._a.mov", "a.mov", ".DS_Store", "._z.mov", "middle", "._orphan"}
	sort.Slice(names, func(i, j int) bool { return readdirEntryLess(names[i], names[j]) })
	want := []string{".DS_Store", "._a.mov", "a.mov", "middle", "._orphan", "._z.mov", "z.mov"}
	if strings.Join(names, "\n") != strings.Join(want, "\n") {
		t.Fatalf("paired order = %q, want %q", names, want)
	}
}

func TestReaddirAppleDoublePairingRollback(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "0")
	names := []string{"z.mov", "._a.mov", "a.mov", "._z.mov"}
	sort.Slice(names, func(i, j int) bool { return readdirEntryLess(names[i], names[j]) })
	want := []string{"._a.mov", "._z.mov", "a.mov", "z.mov"}
	if strings.Join(names, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rollback order = %q, want lexical %q", names, want)
	}
}

func TestOrderReadDirEntriesPairsSortedAndUnsortedInput(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "1")
	want := []string{".DS_Store", "._a.mov", "a.mov", "middle", "._orphan", "._z.mov", "z.mov"}
	for _, names := range [][]string{
		{".DS_Store", "._a.mov", "._orphan", "._z.mov", "a.mov", "middle", "z.mov"},
		{"z.mov", "._a.mov", "a.mov", ".DS_Store", "._z.mov", "middle", "._orphan"},
	} {
		entries := make([]os.FileInfo, 0, len(names))
		for _, name := range names {
			entries = append(entries, &mockFileInfo{name: name})
		}
		orderReadDirEntries(entries)
		got := make([]string, 0, len(entries))
		for _, entry := range entries {
			got = append(got, entry.Name())
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("linear paired order = %q, want %q", got, want)
		}
	}
}

func TestReaddirSidecarBeforePrincipalPreventsRecursiveDeleteENOENT(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "1")
	names := []string{"clip.mov", "._clip.mov", "sub", "._sub", "plain.txt", "._orphan"}
	entries := make([]os.FileInfo, 0, len(names))
	live := make(map[string]bool, len(names))
	for _, name := range names {
		entries = append(entries, &mockFileInfo{name: name})
		live[name] = true
	}
	orderReadDirEntries(entries)

	// Model macOS XNU vn_unlink/vn_rmdir: deleting principal "x" auto-deletes "._x".
	for _, entry := range entries {
		name := entry.Name()
		if !live[name] {
			t.Fatalf("recursive delete hit ENOENT on %q (already auto-removed with principal)", name)
		}
		delete(live, name)
		if !strings.HasPrefix(name, "._") {
			delete(live, "._"+name)
		}
	}
	if len(live) != 0 {
		t.Fatalf("unremoved entries remain: %v", live)
	}
}

func TestOrderReadDirEntriesRollbackIsLexical(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "0")
	entries := []os.FileInfo{
		&mockFileInfo{name: "z.mov"},
		&mockFileInfo{name: "._a.mov"},
		&mockFileInfo{name: "a.mov"},
		&mockFileInfo{name: "._z.mov"},
	}
	orderReadDirEntries(entries)
	got := make([]string, 0, len(entries))
	for _, entry := range entries {
		got = append(got, entry.Name())
	}
	want := []string{"._a.mov", "._z.mov", "a.mov", "z.mov"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rollback order = %q, want lexical %q", got, want)
	}
}
