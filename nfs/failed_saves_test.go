package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/keptfiles"
	"github.com/lelanddutcher/juicemount/metadata"
)

var keptAt = time.Date(2026, 12, 24, 9, 5, 7, 0, time.Local)

// stoppedSaves is a volume after a stop in the middle of these saves.
func stoppedSaves(t *testing.T, bodies map[string][]byte) (*juiceFS, *SpoolStore, *Drainer, string) {
	t.Helper()
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	for name, body := range bodies {
		if dir := filepath.Dir(name); dir != "." {
			if err := jfs.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		simulateNFSCreateThenWrite(t, jfs, name, body, 64<<10)
	}
	next, spool2, d := relaunch(t, jfs, spool, root)
	return next, spool2, d, root
}

// One click brings every set-aside save out of the app's folder, under its own
// name and folders, with its bytes and its date, and the list is empty.
func TestKeptSavesMoveToThisMac(t *testing.T) {
	bodies := map[string][]byte{
		"a.mov":                  patternedPayload(200<<10, 1),
		"day 1/ünï/b.mov":        patternedPayload(70<<10, 2),
		"day 1/ünï/._b.mov":      patternedPayload(4<<10, 3),
		"day 1/project.prproj":   patternedPayload(9<<10, 4),
		"day 2/clip with \"\\.x": patternedPayload(1<<10, 5),
	}
	for _, otherDisk := range []bool{false, true} {
		t.Run(fmt.Sprintf("other disk %v", otherDisk), func(t *testing.T) {
			t.Cleanup(keptfiles.AlwaysCopyForTest(otherDisk))
			_, spool, d, _ := stoppedSaves(t, bodies)
			dates := map[string]time.Time{}
			saves, err := spool.FailedSaves()
			if err != nil || len(saves) != len(bodies) {
				t.Fatalf("%d of %d saves listed, %v", len(saves), len(bodies), err)
			}
			for _, f := range saves {
				fi, err := os.Stat(f.file)
				if err != nil || f.Kind != FailedKept || f.Size != int64(len(bodies[f.Path])) {
					t.Fatalf("%+v, %v", f, err)
				}
				dates[f.Path] = fi.ModTime()
			}
			home := t.TempDir()
			res, err := spool.TakeOutKept(home, "Studio", keptAt)
			want := filepath.Join(home, "JuiceMount files kept from Studio", "2026-12-24 09.05.07")
			if err != nil || len(res.Left) != 0 || len(res.Saved) != len(bodies) || res.Folder != want {
				t.Fatalf("result %+v, %v", res, err)
			}
			for name, body := range bodies {
				got, err := os.ReadFile(filepath.Join(want, name))
				if err != nil || !bytes.Equal(got, body) {
					t.Fatalf("%s: %d of %d bytes, %v", name, len(got), len(body), err)
				}
				if fi, err := os.Stat(filepath.Join(want, name)); err != nil || !fi.ModTime().Equal(dates[name]) {
					t.Errorf("%s has another date: %v, was %v", name, fi.ModTime(), dates[name])
				}
			}
			requireNothingKept(t, spool, d)
		})
	}
}

func requireNothingKept(t *testing.T, spool *SpoolStore, d *Drainer) {
	t.Helper()
	drainPasses(t, d, 2)
	if st := spoolStatus(t, spool); st.FailedFiles != 0 || st.PendingFiles != 0 {
		t.Fatalf("still listed: %+v", st)
	}
	if rows, err := spool.Meta().ListAll(); err != nil || len(rows) != 0 {
		t.Fatalf("rows left: %v %v", rows, err)
	}
	if left, err := os.ReadDir(filepath.Join(spool.Root(), SpoolFilesSubdir)); err != nil || len(left) != 0 {
		t.Fatalf("local copies left: %v %v", left, err)
	}
	if moves, err := spool.Meta().Takeouts(); err != nil || len(moves) != 0 {
		t.Fatalf("records left: %v %v", moves, err)
	}
}

// A stop at each step leaves every file in at least one of the two places, and
// the next start ends what was begun.
func TestTakeOutSurvivesAStopAtEachStep(t *testing.T) {
	body := patternedPayload(100<<10, 7)
	for _, otherDisk := range []bool{false, true} {
		for _, step := range []string{"recorded", "moved"} {
			t.Run(fmt.Sprintf("%s, other disk %v", step, otherDisk), func(t *testing.T) {
				t.Cleanup(keptfiles.AlwaysCopyForTest(otherDisk))
				jfs, spool, _, root := stoppedSaves(t, map[string][]byte{"p/a.mov": body})
				rows, err := spool.Meta().ListAll()
				if err != nil || len(rows) != 1 {
					t.Fatal(rows, err)
				}
				takeoutFault = func(at string) error {
					if at == step {
						return errors.New("the app stops here")
					}
					return nil
				}
				t.Cleanup(func() { takeoutFault = func(string) error { return nil } })
				home := t.TempDir()
				res, err := spool.TakeOutKept(home, "Studio", keptAt)
				if err != nil || len(res.Left) != 1 {
					t.Fatalf("%+v, %v", res, err)
				}
				inHome := filepath.Join(home, "JuiceMount files kept from Studio", "2026-12-24 09.05.07", "p/a.mov")
				places := 0
				for _, p := range []string{rows[0].SpoolFile, inHome} {
					if got, err := os.ReadFile(p); err == nil && bytes.Equal(got, body) {
						places++
					}
				}
				if places == 0 {
					t.Fatal("the save is in neither place")
				}
				if moves, _ := spool.Meta().Takeouts(); len(moves) != 1 || moves[0].Dest != inHome {
					t.Fatalf("record: %+v", moves)
				}
				_, spool2, d2 := relaunch(t, jfs, spool, root)
				takeoutFault = func(string) error { return nil }
				if step == "moved" {
					requireNothingKept(t, spool2, d2)
				} else if st := spoolStatus(t, spool2); st.FailedFiles != 1 || st.Entries[0].Size != int64(len(body)) {
					t.Fatalf("the save is not listed any more: %+v", st)
				} else if res, err := spool2.TakeOutKept(home, "Studio", keptAt); err != nil || len(res.Saved) != 1 {
					t.Fatalf("again: %+v %v", res, err)
				} else {
					inHome = res.Saved[0].File
					requireNothingKept(t, spool2, d2)
				}
				if got, err := os.ReadFile(inHome); err != nil || !bytes.Equal(got, body) {
					t.Fatalf("the save at its new place: %d bytes, %v", len(got), err)
				}
			})
		}
	}
}

// A move that fails takes nothing from the list, and the next file goes on.
func TestTakeOutLeavesWhatItCannotMove(t *testing.T) {
	_, spool, _, _ := stoppedSaves(t, map[string][]byte{"a.mov": []byte("aaaa"), "b.mov": []byte("bb")})
	saves, _ := spool.FailedSaves()
	var blocked FailedSave
	for _, f := range saves {
		if f.Path == "a.mov" {
			blocked = f
		}
	}
	// The row changes between the list and the move.
	takeoutFault = func(string) error { return nil }
	if err := spool.meta.ForgetTakeout("none"); err != nil {
		t.Fatal(err)
	}
	stale := *blocked.row
	stale.QualificationHold = "another reason"
	folder, err := keptfiles.Open(t.TempDir(), "Studio", keptAt)
	if err != nil {
		t.Fatal(err)
	}
	changed := blocked
	changed.row = &stale
	if _, err := spool.takeOut(folder, changed); !errors.Is(err, metadata.ErrTakeoutChanged) {
		t.Fatalf("a save that changed was moved: %v", err)
	}
	folder.Close()
	if got, err := os.ReadFile(blocked.file); err != nil || string(got) != "aaaa" {
		t.Fatalf("its local copy: %q %v", got, err)
	}
	if moves, _ := spool.Meta().Takeouts(); len(moves) != 0 {
		t.Fatalf("records left: %+v", moves)
	}
	// No home folder: nothing moves, nothing is lost.
	if _, err := spool.TakeOutKept(filepath.Join(t.TempDir(), "missing"), "Studio", keptAt); err == nil {
		t.Fatal("saved into a folder that is not there")
	}
	if st := spoolStatus(t, spool); st.FailedFiles != 2 {
		t.Fatalf("status %+v", st)
	}
	spool.takeoutMu.Lock()
	_, err = spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
	spool.takeoutMu.Unlock()
	if !errors.Is(err, ErrTakeoutRuns) {
		t.Fatalf("a second call beside the first: %v", err)
	}
}

// A set-aside save over a file that the server has: the folder shows the older
// version, programs read it, and the name works as any other. The save itself
// stays on the list until a person decides.
func TestSetAsideNameShowsTheServersFile(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	old, save := []byte("the version on the server"), patternedPayload(80<<10, 9)
	simulateNFSCreateThenWrite(t, jfs, "edit.prproj", old, 64<<10)
	spool.sweepOnce(0)
	requireUploaded(t, jfs, spool, d, root, "edit.prproj", old)
	// An atomic save: a new file is renamed over the old one, and the app stops
	// before the save is complete.
	simulateNFSCreateThenWrite(t, jfs, "edit.tmp", save, 64<<10)
	if err := jfs.Rename("edit.tmp", "edit.prproj"); err != nil {
		t.Fatal(err)
	}
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 2)
	info, err := next.Stat("edit.prproj")
	if err != nil || info.Size() != int64(len(old)) {
		t.Fatalf("the folder shows %+v, %v", info, err)
	}
	f, err := next.OpenFile("edit.prproj", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil || !bytes.Equal(got, old) {
		t.Fatalf("a program reads %q, %v", got, err)
	}
	listed := func(when string) {
		t.Helper()
		saves, err := spool2.FailedSaves()
		if err != nil || len(saves) != 1 || saves[0].Size != int64(len(save)) || saves[0].Kind != FailedKept {
			t.Fatalf("%s: %+v %v", when, saves, err)
		}
	}
	listed("after the start")
	// The name is an ordinary one again. Nothing done to it touches the save.
	if err := next.Rename("edit.prproj", "old.prproj"); err != nil {
		t.Fatal(err)
	}
	listed("after a rename of the older version")
	simulateNFSCreateThenWrite(t, next, "edit.prproj", []byte("a new save"), 64<<10)
	spool2.sweepOnce(0)
	drainPasses(t, d2, 3)
	if got, err := os.ReadFile(filepath.Join(root, "edit.prproj")); err != nil || string(got) != "a new save" {
		t.Fatalf("the new save on the server: %q %v", got, err)
	}
	listed("after a new save under the name")
	if err := next.Remove("edit.prproj"); err != nil {
		t.Fatal(err)
	}
	listed("after the name was deleted")
	res, err := spool2.TakeOutKept(t.TempDir(), "Studio", keptAt)
	if err != nil || len(res.Saved) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, save) {
		t.Fatalf("the save: %d bytes, %v", len(got), err)
	}
}

// An upload stopped while it rewrote the server's own file, and then the local
// copy turns out bad. The half file is not shown as if it was one.
func TestHalfWrittenServerFileStaysBlocked(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "edit.mov", patternedPayload(64<<10, 1), 64<<10)
	spool.sweepOnce(0)
	row, err := spool.Meta().LookupByPath("edit.mov")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.Meta().MarkDraining(row.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	half := filepath.Join(root, "edit.mov")
	if err := os.WriteFile(half, []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(half, &st); err != nil {
		t.Fatal(err)
	}
	if err := spool.Meta().ClaimDrainBase(row.ID, uint64(st.Ino)); err != nil { //nolint:unconvert
		t.Fatal(err)
	}
	if err := os.WriteFile(row.SpoolFile, patternedPayload(64<<10, 2), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = d
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	drainPasses(t, d2, 2)
	if f, err := next.OpenFile("edit.mov", os.O_RDONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("the half-written file opened")
	}
	saves, err := spool2.FailedSaves()
	if err != nil || len(saves) != 1 || !saves[0].ServerIncomplete {
		t.Fatalf("%+v %v", saves, err)
	}
	res, err := spool2.TakeOutKept(t.TempDir(), "Studio", keptAt)
	if err != nil || len(res.Saved) != 1 || !res.Saved[0].ServerIncomplete {
		t.Fatalf("%+v %v", res, err)
	}
	drainPasses(t, d2, 2)
	f, err := next.OpenFile("edit.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("the name cannot be saved to after the way out: %v", err)
	}
	_ = f.Close()
}

// While the server does not answer, a name that it may have is an error, not an
// empty file, and a name that only this Mac made is gone.
func TestSetAsideNameWhileTheServerIsAway(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "both.prproj", []byte("on the server"), 64<<10)
	spool.sweepOnce(0)
	requireUploaded(t, jfs, spool, d, root, "both.prproj", []byte("on the server"))
	simulateNFSCreateThenWrite(t, jfs, "t.tmp", []byte("newer"), 64<<10)
	if err := jfs.Rename("t.tmp", "both.prproj"); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, "new.mov", []byte("only here"), 64<<10)
	// A teammate made the same new name before this Mac could upload.
	simulateNFSCreateThenWrite(t, jfs, "mates.mov", []byte("mine"), 64<<10)
	if err := jfs.handler.store.Insert(metadata.MakeEntry("mates.mov", false, 8, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	if next.handler.store.LookupByPath("mates.mov") == nil {
		t.Fatal("a teammate's file left the folder")
	}
	if next.handler.store.LookupByPath("new.mov") != nil {
		t.Fatal("the folder shows a file that is not on the server")
	}
	if f, err := next.OpenFile("both.prproj", os.O_RDONLY, 0); !errors.Is(err, syscall.EIO) {
		if err == nil {
			_ = f.Close()
		}
		t.Fatalf("open before the server was asked = %v", err)
	}
	// A new file under a free name does not wait for the server.
	simulateNFSCreateThenWrite(t, next, "new.mov", []byte("again"), 64<<10)
	drainPasses(t, d2, 1)
	if f, err := next.OpenFile("both.prproj", os.O_RDONLY, 0); err != nil {
		t.Fatalf("open after the server answered: %v", err)
	} else {
		_ = f.Close()
	}
	if saves, err := spool2.FailedSaves(); err != nil || len(saves) != 3 {
		t.Fatalf("%+v %v", saves, err)
	}
	if e, ok := spool2.LookupActive("new.mov"); !ok || e.WrittenEnd() != 5 {
		t.Fatal("the new save lost its name")
	}
}

// The answer of a retry counts what cannot be uploaded.
func TestRetryLeavesSetAsideSaves(t *testing.T) {
	_, spool, _, _ := stoppedSaves(t, map[string][]byte{"held.mov": []byte("held")})
	r := finishedSave(t, spool, "again.mov", []byte("again"))
	if _, err := spool.meta.MarkFailed(r.ID, "link down"); err != nil {
		t.Fatal(err)
	}
	if n, err := spool.RetryFailed(); n != 1 || err != nil {
		t.Fatalf("retry started %d uploads, %v", n, err)
	}
	saves, err := spool.FailedSaves()
	if err != nil || len(saves) != 1 || saves[0].Path != "held.mov" || !strings.Contains(saves[0].LastError, "not finished") {
		t.Fatalf("%+v %v", saves, err)
	}
}
