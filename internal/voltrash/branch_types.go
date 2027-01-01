package voltrash

import (
	"fmt"
	"path"
	"strings"
)

// Codes of an Error of a branch, beside those of the trash.
const (
	CodeExists = "exists"     // something has the name of the new branch
	CodeNotDir = "not_folder" // a branch and a comparison need folders
)

// Branched is what a branch did. Entries counts its files and folders.
type Branched struct {
	Entries uint64 `json:"entries"`
}

// DiffLimits bounds one comparison: Entries the names that are read on both
// sides together, Changes the rows that are
// kept.
type DiffLimits struct {
	Entries, Changes int
	// Pending bounds the bytes of the paths of the folders that wait to be
	// read; 0 takes the default.
	Pending int
}

// Change is one row of a comparison. Sizes are those of files; times are the
// content's last change, unix ms.
type Change struct {
	Path      string `json:"path"`   // inside the compared folders
	Change    string `json:"change"` // added | removed | changed
	Kind      string `json:"kind"`
	FromSize  int64  `json:"from_size,omitempty"`
	ToSize    int64  `json:"to_size,omitempty"`
	FromMTime int64  `json:"from_mtime,omitempty"`
	ToMTime   int64  `json:"to_mtime,omitempty"`
}

// Diff is what differs between two folders.
type Diff struct {
	Added   int      `json:"added"`
	Removed int      `json:"removed"`
	Changed int      `json:"changed"`
	Scanned int      `json:"scanned"`
	Changes []Change `json:"changes"`
	// More: Changes does not hold every row; the counts do.
	More bool `json:"more,omitempty"`
	// Partial says why the comparison stopped before the end. The counts are
	// then only those of the part that was read.
	Partial string `json:"partial,omitempty"`
}

// FolderPath checks a path of a folder that a person wants to branch or to
// compare, and returns its names. It is a path from the top of the volume.
// Hidden names are refused: the server keeps its own files in them
// (/.juicemount, /.trash) and the engine answers to others (.config, .control).
func FolderPath(p string) ([]string, error) {
	bad := func(why string) ([]string, error) { return nil, fmt.Errorf("%q %s", p, why) }
	if !strings.HasPrefix(p, "/") {
		return bad("is not a path from the top of the volume: it starts with /")
	}
	q := strings.TrimSuffix(p, "/")
	if q == "" || q == "/" {
		return bad("is the whole volume: choose a folder in it")
	}
	if path.Clean(q) != q || strings.ContainsRune(q, 0) {
		return bad("is not written plainly: no \"..\", \".\" or double /")
	}
	names := strings.Split(q[1:], "/")
	if len(names) > 200 {
		return bad("is nested too deep")
	}
	for _, n := range names {
		switch {
		case strings.HasPrefix(n, "."):
			return bad("goes through a hidden or system folder")
		case len(n) > 255:
			return bad("has a name longer than 255 bytes")
		}
	}
	return names, nil
}
