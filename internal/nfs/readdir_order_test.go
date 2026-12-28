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

// On a mount without native extended attributes, macOS VFS (xattrfile_remove)
// unlinks "._foo" automatically when "foo" is removed. If READDIR returns "foo"
// before "._foo", shutil.rmtree / rm -rf deletes "foo" (which also removes
// "._foo") and then fails with ENOENT when it tries to unlink "._foo".
func TestReaddirSidecarBeforePrincipalPreventsRecursiveDeleteENOENT(t *testing.T) {
	t.Setenv("JM_READDIR_PAIR_APPLEDOUBLE", "1")
	initial := []string{"x", "._x", "sub", "._sub", "._orphan", ".DS_Store", "._._nested", "._nested", "nested"}
	_, h := newFolder(initial...)
	listed, err := readRest(t, h, 0)
	if err != nil {
		t.Fatalf("READDIR: %v", err)
	}
	// Simulate macOS rmtree: walk the READDIR listing in order, unlinking each
	// entry. Removing a principal "p" also removes its "._p" sidecar via XNU
	// xattrfile_remove.
	present := make(map[string]bool, len(initial))
	for _, n := range initial {
		present[n] = true
	}
	for _, n := range listed {
		if n == "." || n == ".." {
			continue
		}
		if !present[n] {
			t.Fatalf("rmtree unlink(%q): ENOENT (already removed when its principal was unlinked; order=%q)", n, listed)
		}
		delete(present, n)
		if _, sidecar := appleDoubleSortKey(n); !sidecar {
			delete(present, "._"+n)
		}
	}
	if len(present) != 0 {
		t.Fatalf("entries left after rmtree: %v", present)
	}
	// Verify orderReadDirEntries and readdirEntryLess agree identically on edge cases.
	edge := append([]string{"._"}, initial...)
	byLess := append([]string(nil), edge...)
	sort.Slice(byLess, func(i, j int) bool { return readdirEntryLess(byLess[i], byLess[j]) })
	infos := make([]os.FileInfo, 0, len(edge))
	for _, n := range edge {
		infos = append(infos, &mockFileInfo{name: n})
	}
	orderReadDirEntries(infos)
	byMerge := make([]string, len(infos))
	for i, fi := range infos {
		byMerge[i] = fi.Name()
	}
	if strings.Join(byMerge, "\n") != strings.Join(byLess, "\n") {
		t.Fatalf("orderReadDirEntries = %q, readdirEntryLess = %q", byMerge, byLess)
	}
}
