package main

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Overwriting a file that is already on the NAS uploads into that file: it is
// emptied and then filled. A kill leaves a part of this Mac's bytes under the
// public name, where another client can write too while the app is down.

var olderCut = pattern(20<<20, 7)

// overwriteThenDie saves big over clip.mov and kills the app when at least
// stopAt bytes are in the file on the NAS.
func overwriteThenDie(stopAt int64) func(*lab) error {
	return func(l *lab) error {
		nas := l.path("nas", "clip.mov")
		if err := os.WriteFile(nas, olderCut, 0o644); err != nil {
			return err
		}
		if err := l.start(appConfig{Seed: []string{"clip.mov"}}); err != nil {
			return err
		}
		if err := tryLater(func() error { _, err := l.v.Create("clip.mov", 0o644); return err }); err != nil {
			return err
		}
		if err := l.save("clip.mov", big, true); err != nil {
			return err
		}
		emptied := false
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Microsecond) {
			fi, err := os.Stat(nas)
			if err != nil {
				return err
			}
			// The file changes size when the upload empties it.
			emptied = emptied || fi.Size() != int64(len(olderCut))
			if !emptied || fi.Size() < stopAt {
				continue
			}
			l.kill()
			if n, _ := countRows(l.db(), "draining"); n != 1 {
				return errTooLate
			}
			return nil
		}
		return errors.New("the upload never started")
	}
}

// midOverwrite kills the app at a random moment of such an upload.
func midOverwrite(round int) scenario {
	stopAt := rand.New(rand.NewSource(int64(round))).Int63n(int64(len(big)))
	return scenario{name: fmt.Sprintf("mid-upload kill, overwrite %d", round), want: big, mustRecover: true, run: overwriteThenDie(stopAt)}
}

// editedMeanwhile lets another client write theirs into the same file on the
// NAS while the app is down.
func editedMeanwhile(what string, theirs []byte) scenario {
	return scenario{name: "overwrite: killed half way, then another client saves " + what, want: big, foreign: theirs, mustList: true, run: func(l *lab) error {
		if err := overwriteThenDie(int64(len(big) / 2))(l); err != nil {
			return err
		}
		return os.WriteFile(l.path("nas", "clip.mov"), theirs, 0o644) // the same file number
	}}
}

// conflictCopies counts the copies that the app put beside a file.
func (l *lab) conflictCopies() (n int) {
	files, _ := os.ReadDir(l.path("nas"))
	for _, f := range files {
		if strings.Contains(strings.ToLower(f.Name()), "conflict") {
			n++
		}
	}
	return n
}

// swapDatabase runs one start with another database, then puts this one back.
// The start must change nothing in the folder of waiting files.
func swapDatabase(l *lab) error {
	if err := l.moveDatabase(l.db(), l.path("right.db")); err != nil {
		return err
	}
	before, err := folderState(l.path("spool", "files"))
	if err != nil {
		return err
	}
	if err := l.start(appConfig{}); err != nil {
		return err
	}
	time.Sleep(time.Second)
	held, err := l.held()
	l.kill()
	if err != nil {
		return err
	}
	if len(held) == 0 {
		return errors.New("the start with another database did not list the waiting file")
	}
	if after, err := folderState(l.path("spool", "files")); err != nil || after != before {
		return fmt.Errorf("the start with another database changed the waiting files: %s -> %s, %v", before, after, err)
	}
	if err := l.moveDatabase(l.db(), l.path("wrong.db")); err != nil {
		return err
	}
	return l.moveDatabase(l.path("right.db"), l.db())
}

func (l *lab) moveDatabase(from, to string) error {
	for _, part := range []string{"", "-wal", "-shm"} {
		if err := os.Rename(from+part, to+part); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func folderState(dir string) (string, error) {
	var out strings.Builder
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if fi, err := d.Info(); err != nil {
			return err
		} else if !d.IsDir() {
			fmt.Fprintf(&out, "%s %d %d;", d.Name(), fi.Size(), fi.ModTime().UnixNano())
		}
		return nil
	})
	return out.String(), err
}

// withoutSpoolFiles runs one start while the folder of waiting files is empty.
func withoutSpoolFiles(l *lab) error {
	files := l.path("spool", "files")
	if err := os.Rename(files, files+".away"); err != nil {
		return err
	}
	if err := l.start(appConfig{}); err != nil {
		return err
	}
	time.Sleep(time.Second)
	l.kill()
	if err := os.Remove(files); err != nil {
		return err
	}
	return os.Rename(files+".away", files)
}

// forgetSave is a power cut that the file survives and its record does not: the
// database goes back to the state before the save.
func forgetSave(l *lab) error {
	if err := l.start(appConfig{NoDrain: true}); err != nil {
		return err
	}
	for _, part := range []string{"", "-wal"} {
		b, err := os.ReadFile(l.db() + part)
		if err != nil {
			return err
		}
		if err := os.WriteFile(l.path("before.db")+part, b, 0o600); err != nil {
			return err
		}
	}
	if err := l.save("clip.mov", saved, true); err != nil {
		return err
	}
	if err := waitState(l, "ready"); err != nil {
		return err
	}
	l.kill()
	if err := l.moveDatabase(l.db(), l.path("lost.db")); err != nil {
		return err
	}
	return l.moveDatabase(l.path("before.db"), l.db())
}

// unconfirmed leaves an upload whose last step did not finish and whose file is
// gone from the NAS: the local copy is the only one.
var unconfirmed = sqlEdit(holdRow, `UPDATE spool_completion_holds SET backing_identity='1:1'`,
	`UPDATE spool_entries SET drain_state='done'`)

// undoneMove is a power cut that takes back the move to quarantine/, after the
// record of the move is on the disk.
func undoneMove(l *lab) error {
	if err := unconfirmed(l); err != nil {
		return err
	}
	if err := l.start(appConfig{}); err != nil {
		return err
	}
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		moved, _ := filepath.Glob(l.path("spool", "quarantine", "*"))
		if len(moved) == 1 {
			time.Sleep(200 * time.Millisecond)
			l.kill()
			return os.Rename(moved[0], l.strayFile(filepath.Base(moved[0])))
		}
	}
	return errors.New("the local copy never moved")
}

func odderScenarios() []scenario {
	return []scenario{
		editedMeanwhile("the same size", pattern(len(big), 21)),
		editedMeanwhile("a longer file", pattern(len(big)+5<<20, 22)),
		editedMeanwhile("a shorter file", pattern(3<<20, 23)),
		editedMeanwhile("the size of the old file", pattern(len(olderCut), 24)),
		{name: "state: NAS copy missing, the local copy cannot move to quarantine/", mustList: true, run: planted(func(l *lab) error {
			if err := os.WriteFile(l.path("spool", "quarantine"), nil, 0o600); err != nil {
				return err
			}
			return unconfirmed(l)
		})},
		{name: "one start with another database", mustRecover: true, run: planted(swapDatabase)},
		{name: "one start with the folder of waiting files empty", mustRecover: true, run: planted(withoutSpoolFiles)},
		{name: "power cut: the database forgets the save", mustList: true, run: forgetSave},
		{name: "power cut: the move to quarantine/ is undone", mustList: true, run: planted(undoneMove)},
	}
}
