package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	savingFolder = "note.txt.sb-1"
	savingName   = "note.txt.sb-1/note.txt"
)

// startSafeSave is TextEdit's save up to the moment that its upload is picked:
// the folder is on the volume, and the new file waits in it.
func startSafeSave(t *testing.T, folder bool) (*juiceFS, *SpoolStore, *Drainer, string, []byte, *metadata.SpoolRow) {
	t.Helper()
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	p := filepath.Join(root, savingFolder)
	if err := os.Mkdir(p, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry(savingFolder, true, 0, time.Now(), inodeOfPath(t, p))); err != nil {
		t.Fatal(err)
	}
	body := patternedPayload(27000, 3)
	simulateNFSCreateThenWrite(t, jfs, savingName, body, 32<<10)
	spool.sweepOnce(0)
	rows, err := spool.Meta().ListAll()
	if err != nil || len(rows) != 1 {
		t.Fatalf("%d uploads wait, %v", len(rows), err)
	}
	if ok, err := spool.Meta().MarkDraining(rows[0].ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if !folder {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	return jfs, spool, d, root, body, rows[0]
}

func endSafeSave(t *testing.T, jfs *juiceFS) {
	t.Helper()
	if err := jfs.Rename(savingName, "note.txt"); err != nil {
		t.Error(err)
	}
	if err := jfs.RemoveDirectory(savingFolder); err != nil {
		t.Error(err)
	}
}

func noFolder(t *testing.T, root string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(root, savingFolder)); !os.IsNotExist(err) {
		t.Errorf("the folder that the program removed is on the volume again (%v)", err)
	}
}

// The upload was picked, and the program ends its save before the upload starts.
// The upload made the folder again, and it stayed on the volume.
func TestUploadDoesNotBringARemovedFolderBack(t *testing.T) {
	jfs, _, d, root, body, row := startSafeSave(t, true)
	endSafeSave(t, jfs)
	d.drainOne(row)
	noFolder(t, root)
	drainAllForTest(t, d)
	noFolder(t, root)
	if got, err := os.ReadFile(filepath.Join(root, "note.txt")); err != nil || !bytes.Equal(got, body) {
		t.Errorf("the save on the volume: %d bytes, %v", len(got), err)
	}
}

// The same between the look for the folder and the moment that the upload owns
// the name.
func TestUploadLooksAgainOnceItOwnsTheName(t *testing.T) {
	for _, what := range []string{"whole file", "while it is written"} {
		t.Run(what, func(t *testing.T) {
			jfs, spool, d, root, _, row := startSafeSave(t, false)
			own := d.onDrainAdmission
			d.onDrainAdmission = func(name string) *namespaceOperation {
				d.onDrainAdmission = own
				endSafeSave(t, jfs)
				return own(name)
			}
			if what == "whole file" {
				d.drainOne(row)
			} else if e, ok := spool.LookupActive(savingName); !ok {
				t.Fatal("no save is open")
			} else if made, err := d.makeParentOfSave(d.nsRoute(), e); made || err != nil {
				t.Errorf("made %v, %v", made, err)
			}
			noFolder(t, root)
		})
	}
}

// The program's own call has the name at this moment: the upload waits for it.
func TestUploadMakesNoFolderInAnotherOperation(t *testing.T) {
	jfs, spool, d, root, body, row := startSafeSave(t, false)
	op := jfs.handler.namespace.begin([]string{savingFolder})
	e, ok := spool.LookupActive(savingName)
	if !ok {
		t.Fatal("no save is open")
	}
	if made, err := d.makeParentOfSave(d.nsRoute(), e); made || err != nil {
		t.Errorf("made %v, %v", made, err)
	}
	d.drainOne(row)
	noFolder(t, root)
	op.finish(nil)
	drainAllForTest(t, d)
	if got, err := os.ReadFile(filepath.Join(root, savingName)); err != nil || !bytes.Equal(got, body) {
		t.Errorf("the save on the volume: %d bytes, %v", len(got), err)
	}
}

// A folder that is missing, with the save still in it, is made.
func TestUploadMakesAMissingFolder(t *testing.T) {
	_, spool, d, root, body, row := startSafeSave(t, false)
	if e, ok := spool.LookupActive(savingName); !ok {
		t.Fatal("no save is open")
	} else if made, err := d.makeParentOfSave(d.nsRoute(), e); !made || err != nil {
		t.Errorf("made %v, %v", made, err)
	}
	if err := os.Remove(filepath.Join(root, savingFolder)); err != nil {
		t.Fatal(err)
	}
	d.drainOne(row)
	if got, err := os.ReadFile(filepath.Join(root, savingName)); err != nil || !bytes.Equal(got, body) {
		t.Errorf("the save on the volume: %d bytes, %v", len(got), err)
	}
}
