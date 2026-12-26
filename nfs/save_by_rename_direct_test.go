package nfs

import "testing"

// A teammate saves, this Mac's list does not show it yet, and a program saves the same
// file here by a rename. Without a mount the server's word is the only look there is, and
// it must not count as what this Mac showed: the teammate's version stays, and the save
// goes beside it.
func TestSaveByRenameOverAVersionThatTheListDoesNotShow(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.onServer("/x.txt", teamOld)
	a.known("x.txt")
	a.teammate("x.txt", teamTheirs)
	a.saveByRename("x.txt", teamMine)
	a.beside("x.txt", teamTheirs, teamMine)
}
