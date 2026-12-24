// Package historypath holds what the version history shares with other parts:
// the place of its folder, and the attribute by which a client tells it the
// name that a file had.
package historypath

import (
	"strconv"
	"strings"
)

// Dir holds every kept version, as
//
//	Dir/<number of the folder>/<file name>/<time it was replaced>-<file number>
//
// It is under /.juicemount because every client leaves that folder out of its
// list of the volume, and because the proxy keeps it in its place. A rule that
// keeps other logins out of the history needs this one path. Only the server's
// `bg` login writes there (internal/voltrash).
const Dir = "/.juicemount/history"

// FormerNameAttr is an extended attribute of a file that gets a hidden name.
//
// When a program replaces a file that is still open, macOS does not delete the
// old one: it renames it to ".nfs.<number>" and deletes that some seconds
// later. The name that says which file it was is then lost. So the client
// writes it into this attribute together with the rename: the JuiceFS of
// JuiceMount does (third_party/juicefs, patch 0045). The mover reads it from
// the file in the trash. The value is made by FormerName and has no other text.
// A file that gets a normal name again loses the attribute.
//
// It counts only when its folder is the one that the hidden file was deleted
// from. So a rename to a hidden name in another folder leaves no version, and
// nobody can add versions to a file in a folder where they cannot save.
const FormerNameAttr = "user.juicemount.former-name"

// FormerName is the value for a file with that name in the folder with that
// number: "<number>/<name>", in the bytes of the name.
func FormerName(folder uint64, name string) []byte {
	return append(strconv.AppendUint(nil, folder, 10), "/"+name...)
}

// ParseFormerName reads a value of FormerName. ok is false for anything else.
func ParseFormerName(val []byte) (folder uint64, name string, ok bool) {
	num, name, ok := strings.Cut(string(val), "/")
	folder, err := strconv.ParseUint(num, 10, 64)
	if !ok || err != nil || folder == 0 || strconv.FormatUint(folder, 10) != num ||
		name == "" || name == "." || name == ".." || len(name) > 255 || strings.ContainsAny(name, "/\x00") {
		return 0, "", false
	}
	return folder, name, true
}
