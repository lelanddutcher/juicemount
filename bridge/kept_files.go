package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
)

// Files that somebody put into the mount folder while the volume was away move
// to a dated folder in the user's home before the next mount
// (internal/nfscustody/target.go). The user must hear of it once, also when the
// service mounts at login without the app, or stops in the middle. So the
// folder is written down before the first file moves, and the app reads its
// content from the disk.

const keptFilesLeaf = "kept-files.json"
const maxKeptNames = 5

type keptFilesRecord struct {
	Version int      `json:"version"`
	Folders []string `json:"folders"`
}

// keptFilesNotice is one entry of mountStatus.
type keptFilesNotice struct {
	Folder string   `json:"folder"`
	Count  int      `json:"count"`
	Names  []string `json:"names"` // the first few
}

// mountStatus is what the app shows about the user's volume beside /health. The
// app gets it over the private control socket.
type mountStatus struct {
	Problem *mountProblem     `json:"problem,omitempty"`
	Kept    []keptFilesNotice `json:"kept,omitempty"`
}

var keptFilesMu sync.Mutex
var keptFilesUnsaved []string // the record could not be written

func readKeptFolders() []string {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return nil
	}
	dir, err := os.Open(scope.Root)
	if err != nil {
		return nil
	}
	defer dir.Close()
	f, err := privatefile.OpenAt(dir, keptFilesLeaf, os.O_RDONLY, 0)
	if err != nil {
		return nil
	}
	defer f.Close()
	var r keptFilesRecord
	if privateOwnerRecord(f, servingDesiredLimit) != nil ||
		json.NewDecoder(io.LimitReader(f, servingDesiredLimit)).Decode(&r) != nil || r.Version != 1 {
		return nil
	}
	return r.Folders
}

func writeKeptFolders(folders []string) error {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return err
	}
	data, err := json.Marshal(keptFilesRecord{Version: 1, Folders: folders})
	if err != nil {
		return err
	}
	if len(data) > servingDesiredLimit {
		return errors.New("too many folders")
	}
	return publishServingLeaf(scope, keptFilesLeaf, data)
}

// announceKeptFiles runs before the first file moves into folder.
func announceKeptFiles(folder string) {
	keptFilesMu.Lock()
	defer keptFilesMu.Unlock()
	jmlog.Warn("the mount folder holds files that are only on this Mac; moving them", "to", folder)
	if err := writeKeptFolders(append(readKeptFolders(), folder)); err != nil {
		jmlog.Warn("could not note the folder of moved files", "folder", folder, "error", err.Error())
		keptFilesUnsaved = append(keptFilesUnsaved, folder)
	}
}

// keptFilesNotices lists what is in the noted folders now. A folder that is
// empty, or that the user has removed, is no news.
func keptFilesNotices() (out []keptFilesNotice) {
	keptFilesMu.Lock()
	defer keptFilesMu.Unlock()
	for _, folder := range append(readKeptFolders(), keptFilesUnsaved...) {
		entries, err := os.ReadDir(folder)
		if err != nil {
			continue
		}
		n := keptFilesNotice{Folder: folder}
		for _, e := range entries {
			if nfscustody.SystemLitter(e.Name()) {
				continue
			}
			if n.Count++; len(n.Names) < maxKeptNames {
				n.Names = append(n.Names, e.Name())
			}
		}
		if n.Count > 0 {
			out = append(out, n)
		}
	}
	return out
}

// keptFilesSeen: the user has read about this folder. Its files stay.
func keptFilesSeen(folder string) error {
	keptFilesMu.Lock()
	defer keptFilesMu.Unlock()
	is := func(f string) bool { return f == folder }
	keptFilesUnsaved = slices.DeleteFunc(keptFilesUnsaved, is)
	folders := readKeptFolders()
	if !slices.ContainsFunc(folders, is) {
		return nil
	}
	return writeKeptFolders(slices.DeleteFunc(folders, is))
}

// releaseMountFolder is nfscustody.ReleaseFolder (a test seam).
var releaseMountFolder = nfscustody.ReleaseFolder

// releaseFolderAfterStoppedQuit opens the mount folder when the person quits the
// app after their own Stop. An older JuiceMount, which somebody may install next,
// refuses a closed folder with the marker, and Quit is a step of the way back to
// it (docs/mount-folder.md).
//
// Not at the Stop itself: a copy that still runs then would go on into the open
// folder, onto the Mac's own disk. In the closed one it gets an error at once. A
// Quit without a Stop, and an update, leave the folder closed: the volume comes
// back there. A mount of anybody else at the path keeps us away.
func releaseFolderAfterStoppedQuit() {
	r, err := readServingDesired()
	if err != nil || r.Desired != "stopped" || !filepath.IsAbs(r.Config.MountPoint) {
		return
	}
	if r.Owner != (volumeOwnerIntent{}) {
		return // "Stop mount" keeps its records open, and an older version refuses those
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil || servingComesBack(r, readStopNote(scope, r.Revision).Reason) {
		return
	}
	path := r.Config.MountPoint
	if err := nothingMountedAt(path); err != nil {
		jmlog.Warn("mount folder not released", "mount_point", path, "error", err.Error())
		return
	}
	if err := releaseMountFolder(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		jmlog.Info("mount folder stays closed", "mount_point", path, "reason", err.Error())
	}
}

//export NFSServerMountStatus
func NFSServerMountStatus() *C.char {
	if serviceClientBuild {
		return forwardServiceText("mount-status", nil, nil)
	}
	data, _ := json.Marshal(currentMountStatus())
	return C.CString(string(data))
}

func currentMountStatus() mountStatus {
	return mountStatus{Problem: currentMountProblem(), Kept: keptFilesNotices()}
}

//export NFSServerKeptFilesSeen
func NFSServerKeptFilesSeen(folder *C.char) C.int {
	if serviceClientBuild {
		return forwardServiceInt("kept-files-seen", []string{C.GoString(folder)}, nil)
	}
	if err := keptFilesSeen(C.GoString(folder)); err != nil {
		jmlog.Warn("could not note that the moved files were seen", "error", err.Error())
		return 0
	}
	return 1
}
