package voltrash

import "testing"

// TestFolderPath: what can be branched or compared. Hidden names hold the
// server's own files, and an unplain path could name one of them.
func TestFolderPath(t *testing.T) {
	for p, names := range map[string]int{
		"/Work": 1, "/Work/Proj A/": 2, "/a/b..c": 2,
		"": 0, "/": 0, "//": 0, "Work": 0, "/Work/../etc": 0, "/Work/./a": 0, "/Work//a": 0, "/Work//": 0,
		"/.juicemount": 0, "/.juicemount/history": 0, "/.trash/x": 0, "/Work/.config": 0, "/a\x00b": 0,
	} {
		got, err := FolderPath(p)
		if len(got) != names || (err == nil) != (names > 0) {
			t.Errorf("%q: %v %v, want %d names", p, got, err, names)
		}
	}
}
