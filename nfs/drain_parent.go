package nfs

import (
	"fmt"

	"github.com/lelanddutcher/juicemount/metadata"
)

// THE FOLDER OF AN UPLOAD.
//
// An upload makes the folder of its file when the volume does not have it (a
// folder from an offline copy, or one that another client removed). Between the
// moment that an upload is picked and the moment that it starts, the program can
// move the save elsewhere and remove the folder. TextEdit does that in every
// save: it writes in "note.txt.sb-A/", renames the file out of it and removes it.
// The upload then made the folder again, for everyone and for good.
//
// So a missing folder is made only while the upload owns the name, which keeps
// the rename and the RMDIR out, and only when the save is still there. A folder that
// another client renamed is not missing: the save goes after it (folder_follow.go).

// makeParentOfRow is false when it has already disposed of the row.
func (d *Drainer) makeParentOfRow(rt drainRoute, row *metadata.SpoolRow) bool {
	if gone, there := d.uploadFollows(rt, row, nil); gone || there {
		return there
	}
	op, ok := d.beginInstallLease(row)
	if !ok {
		return false
	}
	claimed, err := d.drainStillClaimed(row)
	if err == nil && claimed {
		err = d.nsMkdirAll(rt, dirRelFromNFSPath(row.NFSPath), 0o755)
	}
	if op != nil {
		op.finish(nil)
	}
	if err != nil {
		d.failTransient(row, fmt.Errorf("mkdir parent: %w", err))
		return false
	}
	return true // openDrainTarget ends the upload of a save that is not there any more
}

// makeParentOfSave is makeParentOfRow for a save that is still being written.
func (d *Drainer) makeParentOfSave(rt drainRoute, e *SpoolEntry) (bool, error) {
	name := e.NFSPath()
	id := e.ID()
	folder, ancestors, err := d.spool.Meta().SaveFolderRef(id)
	if err != nil {
		return false, err
	}
	there, moved, err := d.folderOf(rt, name, folder, ancestors)
	if there || err != nil {
		return there, err
	}
	if moved != nil {
		_, err := d.followFolder(rt, savedAt{id: id, name: name, still: func() (bool, error) {
			at, ok := d.spool.LookupActive(name)
			return ok && at == e && e.ID() == id, nil
		}}, nil, moved)
		return false, err // the next piece goes there
	}
	if d.onDrainAdmission != nil {
		op := d.onDrainAdmission(name)
		if op == nil {
			return false, nil
		}
		defer op.finish(nil)
	}
	if at, ok := d.spool.LookupActive(name); !ok || at != e {
		return false, nil
	}
	if err := d.nsMkdirAll(rt, dirRelFromNFSPath(name), 0o755); err != nil {
		return false, err
	}
	return true, nil
}

func (d *Drainer) hasParent(rt drainRoute, name string) bool {
	fi, err := d.nsStat(rt, dirRelFromNFSPath(name), true)
	return err == nil && fi.IsDir()
}
