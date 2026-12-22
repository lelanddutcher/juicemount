package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// This file covers starts on an odd disk or database state.

func drainPasses(t *testing.T, d *Drainer, n int) {
	t.Helper()
	for range n {
		drainAllForTest(t, d)
		time.Sleep(3 * time.Millisecond)
	}
}

// folderState describes every file under dir with its bytes and time.
func folderState(t *testing.T, dir string) string {
	t.Helper()
	var b strings.Builder
	err := filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		fi, err := e.Info()
		if err != nil {
			return err
		}
		body, err := os.ReadFile(p)
		fmt.Fprintf(&b, "%s %d %x\n", p, fi.ModTime().UnixNano(), body)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// The server lost or changed the uploaded file and the local copy cannot move
// to quarantine/. The copy and its receipt stay until it can.
func TestUnconfirmedUploadKeepsLocalCopyWithoutQuarantine(t *testing.T) {
	for _, server := range []string{"missing", "changed"} {
		t.Run(server, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			body := patternedPayload(64<<10, 5)
			simulateNFSCreateThenWrite(t, jfs, "clip.mov", body, 32<<10)
			spool.sweepOnce(0)
			d.SetOnDrainEffects(func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error { return syscall.EIO })
			drainAllForTest(t, d)
			block := filepath.Join(spool.Root(), "quarantine")
			if err := os.WriteFile(block, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			dest := filepath.Join(root, "clip.mov")
			if err := os.Remove(dest); err != nil {
				t.Fatal(err)
			}
			if server == "changed" {
				if err := os.WriteFile(dest, []byte("a teammate's file"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			next, spool2, d2 := relaunch(t, jfs, spool, root)
			rows, err := spool2.Meta().ListAll()
			if err != nil || len(rows) != 1 {
				t.Fatalf("rows = (%v, %v)", rows, err)
			}
			drainPasses(t, d2, 8)
			requireSetAsideFile(t, spool2, rows[0].SpoolFile, string(body), false)
			if held, err := spool2.Meta().HeldCompletions(); err != nil || len(held) != 1 {
				t.Fatalf("the receipt is gone: (%v, %v)", held, err)
			}
			if err := os.Remove(block); err != nil {
				t.Fatal(err)
			}
			_, spool3, d3 := relaunch(t, next, spool2, root)
			drainPasses(t, d3, 8)
			requireSetAsideFile(t, spool3, rows[0].SpoolFile, string(body), true)
			if held, err := spool3.Meta().HeldCompletions(); err != nil || len(held) != 0 {
				t.Fatalf("receipt left: (%v, %v)", held, err)
			}
		})
	}
}

// One start with a new, empty database changes nothing in the spool folder.
// With the right database back, every waiting save uploads.
func TestStartWithOtherDatabaseKeepsWaitingSaves(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	bodies := map[string][]byte{}
	for i, name := range []string{"a.mov", "b.mov", "c.prproj"} {
		bodies[name] = patternedPayload(48<<10+i, byte(i+1))
		simulateNFSCreateThenWrite(t, jfs, name, bodies[name], 16<<10)
	}
	spool.sweepOnce(0)
	files := filepath.Join(spool.Root(), SpoolFilesSubdir)
	before := folderState(t, files)
	_, other, d := startVolume(t, filepath.Join(t.TempDir(), "meta.db"), spool.Root(), root)
	drainPasses(t, d, 3)
	if after := folderState(t, files); after != before {
		t.Fatal("a start with another database changed the waiting files")
	}
	if n := spoolStatus(t, other).FailedFiles; n != len(bodies) {
		t.Fatalf("status lists %d files, want %d", n, len(bodies))
	}
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 5)
	for name, body := range bodies {
		requireUploaded(t, next, spool2, d2, root, name, body)
	}
}

// The spool folder is empty for one start (its disk was away). The saves
// upload when the files are back.
func TestStartWithoutSpoolFilesKeepsWaitingSaves(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(48<<10, 7)
	simulateNFSCreateThenWrite(t, jfs, "a.mov", body, 16<<10)
	spool.sweepOnce(0)
	files := filepath.Join(spool.Root(), SpoolFilesSubdir)
	if err := os.Rename(files, files+".away"); err != nil {
		t.Fatal(err)
	}
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 3)
	if f, err := next.OpenFile("a.mov", os.O_RDONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("a missing save opened as if nothing was wrong")
	}
	if n := spoolStatus(t, spool2).FailedFiles; n != 1 {
		t.Fatalf("status lists %d failed files, want 1", n)
	}
	if err := os.Remove(files); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(files+".away", files); err != nil {
		t.Fatal(err)
	}
	last, spool3, d3 := relaunch(t, next, spool2, root)
	requireUploaded(t, last, spool3, d3, root, "a.mov", body)
}

// The record comes first: when it cannot be written, nothing moves.
func TestSetAsideFileRecordsBeforeItMoves(t *testing.T) {
	_, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	file := dropFile(t, spool.Root(), "copy", []byte("bytes"))
	if _, err := spool.Meta().Owner().DB().Exec(`CREATE TRIGGER no_list BEFORE INSERT ON set_aside_files BEGIN SELECT RAISE(ABORT,'disk I/O error'); END`); err != nil {
		t.Fatal(err)
	}
	if moved, err := spool.setAsideFile(file, "a.mov", "why."); err == nil || moved {
		t.Fatalf("set aside without a record = (%v, %v)", moved, err)
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "bytes" {
		t.Fatalf("the file moved: (%q, %v)", got, err)
	}
}

// Only the server's own answer counts as "the uploaded file is not there".
func TestServerLooksCountOnlyAnswers(t *testing.T) {
	_, _, d, _ := newSpoolWiredHandlerNoDrain(t)
	for range 10 {
		d.retryCompletionLater(1, syscall.EIO)
	}
	if h := d.held[1]; h.looks != 0 || h.tries != 10 {
		t.Fatalf("after 10 other failures: %+v", *h)
	}
	d.retryCompletionLater(1, fmt.Errorf("%w: x", errServerCopyNotSeen))
	if h := d.held[1]; h.looks != 1 {
		t.Fatalf("after an answer: %+v", *h)
	}
	d.backoffBase = time.Second
	if got := d.backoffDuration(500); got != 30*time.Second {
		t.Fatalf("backoff after 500 attempts = %v", got)
	}
}

// A disk that stops answering costs one file one start, not the volume.
func TestStalledReadPostponesOneSave(t *testing.T) {
	old := spoolReadStall
	t.Cleanup(func() { spoolReadStall = old })
	spoolReadStall = 20 * time.Millisecond
	fifo := filepath.Join(t.TempDir(), "stuck")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&SpoolStore{}).hashSpoolFileWatched(fifo); !errors.Is(err, errSpoolReadStalled) {
		t.Fatalf("a read without progress = %v", err)
	}
	if w, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
		_ = w.Close() // ends the blocked read
	}
	spoolReadStall = old

	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	bodies := map[string][]byte{"slow.mov": patternedPayload(40<<10, 1), "fine.mov": patternedPayload(40<<10, 2)}
	for name, body := range bodies {
		simulateNFSCreateThenWrite(t, jfs, name, body, 16<<10)
	}
	spool.sweepOnce(0)
	slow, err := spool.Meta().LookupByPath("slow.mov")
	if err != nil {
		t.Fatal(err)
	}
	meta := spool.Meta()
	next, err := NewSpoolStore(spool.Root(), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(next.Stop)
	next.hashFileOnRecovery = func(p string) ([]byte, int64, error) {
		if p == slow.SpoolFile {
			return nil, 0, errSpoolReadStalled
		}
		return hashSpoolFile(p)
	}
	if _, err := next.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("one stalled file refused the start: %v", err)
	}
	if _, ok := next.LookupActive("fine.mov"); !ok || !next.ReadFault("slow.mov") {
		t.Fatal("the healthy save does not serve, or the stalled one does")
	}
	last, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 5)
	for name, body := range bodies {
		requireUploaded(t, last, spool2, d2, root, name, body)
	}
}

// A held file does not block the folders above it, and keeps its bytes.
func TestHeldFileDoesNotBlockItsFolders(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	for _, dir := range []string{"proj", "proj/day1"} {
		if err := jfs.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	body := patternedPayload(32<<10, 4)
	simulateNFSCreateThenWrite(t, jfs, "proj/day1/edit.prproj", body, 16<<10)
	next, spool2, d2 := relaunch(t, jfs, spool, root) // the save is not finished
	drainPasses(t, d2, 3)
	rows, err := spool2.Meta().ListAll()
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows = (%v, %v)", rows, err)
	}
	requireHeld(t, spool2.Meta(), rows[0].ID)
	kept := func(want string) {
		t.Helper()
		row := requireHeld(t, spool2.Meta(), rows[0].ID)
		if got, err := os.ReadFile(row.SpoolFile); row.NFSPath != want || err != nil || !bytes.Equal(got, body) {
			t.Fatalf("held row at %q with %d bytes, %v; want %q", row.NFSPath, len(got), err, want)
		}
		if st := spoolStatus(t, spool2); st.FailedFiles != 1 {
			t.Fatalf("status lists %d failed files", st.FailedFiles)
		}
	}
	if err := next.Rename("proj/day1", "proj/day2"); err != nil {
		t.Fatalf("rename the folder: %v", err)
	}
	kept("proj/day2/edit.prproj")
	if err := next.Rename("proj", "project"); err != nil {
		t.Fatalf("rename the folder above: %v", err)
	}
	const held = "project/day2/edit.prproj"
	kept(held)
	if f, err := next.OpenFile(held, os.O_RDONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("the held file opened as if it was complete")
	}
	if f, err := next.Create("project/day2/new.mov"); err != nil {
		t.Fatalf("a new file beside it: %v", err)
	} else {
		_ = f.Close()
	}
	if err := next.Remove("project/day2/new.mov"); err != nil {
		t.Fatal(err)
	}
	if err := next.RemoveDirectory("project/day2"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("remove a folder that still shows the held file = %v", err)
	}
	if err := next.Remove(held); err != nil {
		t.Fatalf("delete the held file: %v", err)
	}
	if err := next.RemoveDirectory("project/day2"); err != nil {
		t.Fatalf("delete the folder: %v", err)
	}
	kept(held)
	_, spool2, _ = relaunch(t, next, spool2, root)
	kept(held)
}

// The server refuses the rename of a folder: the held file in it keeps its place
// in the list, and its name stays protected.
func TestRefusedFolderRenameKeepsHeldFileInPlace(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	for _, dir := range []string{"proj", "proj/day1"} {
		if err := jfs.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	const held = "proj/day1/edit.prproj"
	simulateNFSCreateThenWrite(t, jfs, held, patternedPayload(32<<10, 4), 16<<10)
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 3)
	if err := os.Chmod(filepath.Join(root, "proj"), 0o555); err != nil {
		t.Fatal(err)
	}
	err := next.Rename("proj/day1", "proj/day2")
	_ = os.Chmod(filepath.Join(root, "proj"), 0o755)
	if err == nil {
		t.Skip("this user may rename in a read-only folder")
	}
	if st := spoolStatus(t, spool2); len(st.Entries) != 1 || st.Entries[0].Path != held {
		t.Errorf("the list after the refused rename: %+v", st.Entries)
	}
	if !spool2.heldName(held) || spool2.heldName("proj/day2/edit.prproj") {
		t.Error("the block left the visible name")
	}
	if f, err := next.Create(held); err == nil {
		_ = f.Close()
		t.Error("the visible name of the held file was saved over")
	}
}

// A file made after a restart must not take the file number of a save that
// still waits: the waiting save would leave the folder listing.
func TestNewFileAfterRestartKeepsWaitingSaveListed(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "waiting.mov", patternedPayload(8<<10, 1), 8<<10)
	spool.sweepOnce(0)
	next, _, _ := relaunch(t, jfs, spool, root)
	for i := range 3 {
		simulateNFSCreateThenWrite(t, next, fmt.Sprintf("new%d.mov", i), patternedPayload(8<<10, 2), 8<<10)
	}
	if next.handler.store.LookupByPath("waiting.mov") == nil {
		t.Fatal("the waiting save is no longer listed")
	}
}
