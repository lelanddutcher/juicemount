package meta

import (
	"errors"
	"time"
)

// JuiceMount patch 0050: a rename does not make the trash folder of the hour
// inside its own transaction.
//
// The trash has one folder for each hour. The client that first throws
// something away in an hour makes that folder, with a transaction on the trash.
// doRename did this inside the transaction of the rename that replaces a file.
// A transaction holds one of nlocks locks, chosen by a hash of its first key.
// Where the folder of the rename and the trash have the same lock, the rename
// waited for itself, for ever, and with it every later change in all folders
// with that lock. One folder of 1024 is such a folder.
//
// Now the rename ends its transaction before it wrote anything
// (errJMTrashFirst), finds or makes the folder, and starts again. That happens
// once in an hour, and only when a rename replaces something.

var errJMTrashFirst = errors.New("the trash folder of this hour is not known yet")

// jmHourTrash is checkTrash without a question to the server: the trash folder
// for something thrown away from folder parent, 0 when it goes to no trash.
// known is false when this client has not used the folder of this hour yet.
func (m *baseMeta) jmHourTrash(parent Ino) (trash Ino, known bool) {
	if !m.toTrash(parent) {
		return 0, true
	}
	name := time.Now().UTC().Format("2006-01-02-15")
	m.Lock()
	defer m.Unlock()
	if name != m.subTrash.name {
		return 0, false
	}
	return m.subTrash.inode, true
}
