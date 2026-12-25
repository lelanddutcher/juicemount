package nfs

import (
	"os"
	"strings"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/historypath"
)

// closedToPrograms refuses a name in the version history of the volume. Its folder
// belongs to root with the rights 0700, so that nobody deletes a version by
// accident. The user of a Mac counts as the owner of every folder (juicefs patch
// 0049), so the rights alone do not keep programs out any more.
func closedToPrograms(name string) error {
	const closed = historypath.Dir
	if rest, ok := strings.CutPrefix("/"+name, closed); ok && (rest == "" || rest[0] == '/') {
		return &os.PathError{Op: "open", Path: name, Err: syscall.EACCES}
	}
	return nil
}
