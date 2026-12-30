package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A "._" FILE THAT macOS DELETED ON THE SERVER.
//
// On a mount without native extended attributes, macOS treats "._clip.mov" as
// a part of "clip.mov" (xnu bsd/vfs/kpi_vfs.c, vn_rename and xattrfile_remove).
// Renaming another file over "clip.mov", or removing "clip.mov", deletes
// "._clip.mov" too. This Mac's own uploads avoid that (drainStagePrefix), but
// another Mac with an older version, or another program, can still do it to a
// "._" file that was just uploaded here. Nobody asked for that deletion, so the
// file is sent again from the local copy.
//
// Nothing on the server says who deleted a file. One fact tells the two apart:
// macOS deletes the "._" file only together with a change of its main file, so
// the name of the main file then holds another file than before. A person who
// deletes the "._" file, or removes a tag, leaves the main file alone. The
// main file is looked at when the upload of the "._" file starts and at each
// look that finds the "._" file on the server.
//
//	main file replaced, or removed and saved again   macOS deleted it: send again
//	replaced only by this Mac's own uploads          they delete no "._" file
//	the same main file                               somebody deleted it
//	no main file                                     the file was deleted
//	not known (the app was started again)            not known
//
// In every case but the first the local copy is set aside and listed.

// mainFile is the file at the name that a "._" file belongs to. The inode number
// is enough: JuiceFS never gives a number twice.
type mainFile struct {
	known bool // the server answered
	ino   uint64
}

// mainFileOf returns the name that the "._" file at name belongs to.
func mainFileOf(name string) (string, bool) {
	base, ok := strings.CutPrefix(path.Base(name), "._")
	if !ok || base == "" || strings.HasPrefix(base, "._") || metadata.StreamPartialName(base) {
		return "", false
	}
	return path.Join(path.Dir(name), base), true
}

// lookAtMainFile reports which file has the name main on the server now.
func (d *Drainer) lookAtMainFile(rt drainRoute, main string) mainFile {
	st, err := d.nsLstatUnix(rt, path.Join(d.fuseRoot, main))
	switch {
	case err == nil:
		return mainFile{known: true, ino: uint64(st.Ino)} //nolint:unconvert // platform-dependent
	case errors.Is(err, os.ErrNotExist):
		if !rt.active() {
			if ok, _ := pin.FUSEIdentityFresh(); !ok {
				return mainFile{}
			}
		}
		return mainFile{known: true}
	}
	return mainFile{}
}

// macOSTookSidecar reports whether the "._" file of main went with a change of
// main. before is what had the name while the "._" file was there. An error asks
// for a later try.
func (d *Drainer) macOSTookSidecar(rt drainRoute, main string, before mainFile) (bool, error) {
	if !before.known {
		return false, nil
	}
	now := d.lookAtMainFile(rt, main)
	if !now.known {
		return false, fmt.Errorf("the server does not say which file is at %q", main)
	}
	if now.ino == before.ino {
		return false, nil
	}
	if now.ino == 0 { // removed; a save that waits here puts it back
		return d.ns != nil && d.ns.waitsHere(main), nil
	}
	// Take away what this Mac's own uploads did to the name since: what is left
	// is another file than before, or not.
	d.installedMu.Lock()
	defer d.installedMu.Unlock()
	placed := make(map[uint64]uint64)
	for _, own := range d.installed {
		if own.placed {
			placed[own.ino] = own.over
		}
	}
	at := now.ino
	for at != 0 && at != before.ino {
		over, own := placed[at]
		if !own {
			return true, nil
		}
		delete(placed, at)
		at = over
	}
	return at != before.ino, nil // the name was free before this Mac's upload
}

// sendSidecarAgain takes the finished upload of a "._" file back, so that an
// ordinary attempt sends it. The caller holds the name's lease. The mirror row
// may be gone: the deletion was reported as an event too.
func (d *Drainer) sendSidecarAgain(row *metadata.SpoolRow, item metadata.DrainCommitItem, result metadata.DrainCommitResult) error {
	meta := d.spool.Meta()
	owner := meta.Owner()
	if owner == nil {
		return metadata.ErrMirrorConflict
	}
	if err := meta.ReopenDrainCompletion(item, result); err != nil {
		return err
	}
	if owner.LookupByPath(row.NFSPath) == nil {
		at := time.Now()
		if fi, err := os.Lstat(row.SpoolFile); err == nil {
			at = fi.ModTime()
		}
		e := metadata.MakeEntry(row.NFSPath, false, row.Size, at, result.Inode)
		e.Ctime = time.Now()
		e.Mode, e.LocalOnly = result.Mode, true
		if err := owner.Insert(e); err != nil {
			// The upload then fails with a reason and keeps the local copy.
			jmlog.Warn("a \"._\" file that is sent again could not be listed", "path", row.NFSPath, "error", err.Error())
		} else {
			owner.NoteDirectoryChanged(path.Dir(row.NFSPath))
		}
	}
	jmlog.Warn("macOS deleted a \"._\" file on the server together with a change of its main file; it is sent again", "path", row.NFSPath)
	d.failTransient(row, fmt.Errorf("the uploaded \"._\" file is not on the server any more: %w", syscall.ENOENT))
	return nil
}
