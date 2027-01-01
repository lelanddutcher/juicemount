package nfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// requireHeld asserts how recovery sets a save aside: the row stays, failed,
// with a reason, and nothing can upload it.
func requireHeld(t *testing.T, meta *metadata.SpoolStore, id int64) *metadata.SpoolRow {
	t.Helper()
	row, err := meta.Get(id)
	if err != nil {
		t.Fatalf("held row %d: %v", id, err)
	}
	if row.DrainState != metadata.DrainFailed || row.QualificationHold == "" || row.LastError != row.QualificationHold {
		t.Fatalf("row %d is not held with a reason: %+v", id, row)
	}
	if ok, err := meta.ResetForRetry(id); err == nil && ok {
		t.Fatalf("held row %d accepted an upload", id)
	}
	return row
}

func spoolStatus(t *testing.T, s *SpoolStore) SpoolStatusResponse {
	t.Helper()
	status, err := BuildSpoolStatus(s, nil)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

// requireSetAsideFile asserts that the status lists the file that holds body
// with its place, and that the place is right: a file without a row stays at
// old, and the leftover of an upload moves away from it. It returns the place.
func requireSetAsideFile(t *testing.T, s *SpoolStore, old, body string, moved bool) string {
	t.Helper()
	files, err := s.meta.ListSetAsideFiles(SpoolStatusEntryCap)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		got, err := os.ReadFile(f.File)
		if err != nil || string(got) != body {
			continue
		}
		if _, err := os.Lstat(old); moved != os.IsNotExist(err) || moved == (f.File == old) {
			t.Fatalf("%s: listed at %s, moved=%v, lstat %v", old, f.File, moved, err)
		}
		for _, e := range spoolStatus(t, s).Entries {
			if e.DrainState == string(metadata.DrainFailed) && strings.Contains(e.LastError, f.File) {
				return f.File
			}
		}
		t.Fatalf("status does not show %s", f.File)
	}
	t.Fatalf("no set-aside file holds %q; listed: %+v", body, files)
	return ""
}

// relaunch opens the database files as a killed process leaves them, runs the
// start-up checks and returns the volume that serves next.
func relaunch(t *testing.T, jfs *juiceFS, spool *SpoolStore, fuseRoot string) (*juiceFS, *SpoolStore, *Drainer) {
	t.Helper()
	var seq int
	var name, live string
	if err := jfs.handler.store.DB().QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &live); err != nil {
		t.Fatal(err)
	}
	copied := filepath.Join(t.TempDir(), "meta.db")
	for _, suffix := range []string{"", "-wal", "-shm"} {
		b, err := os.ReadFile(live + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copied+suffix, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return startVolume(t, copied, spool.Root(), fuseRoot)
}

// startVolume is one start of the app with this database and spool folder.
func startVolume(t *testing.T, db, spoolRoot, fuseRoot string) (*juiceFS, *SpoolStore, *Drainer) {
	t.Helper()
	store, err := metadata.Open(db)
	if err != nil {
		t.Fatalf("relaunch: open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckSpoolRecovery(); err != nil {
		t.Fatalf("relaunch: %v", err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	next, err := NewSpoolStore(spoolRoot, 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(next.Stop)
	if _, err := next.RecoverOnBoot(context.Background()); err != nil {
		t.Fatalf("relaunch: %v", err)
	}
	d, err := NewDrainer(next, DrainerConfig{FuseRoot: fuseRoot, BackoffBase: time.Millisecond, PollFallback: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(store, fuseRoot)
	t.Cleanup(func() { h.StopHandler() })
	h.SetSpool(next, nil)
	jfs := &juiceFS{handler: h}
	wireDrainerForTest(d, jfs)
	return jfs, next, d
}

func wireDrainerForTest(d *Drainer, jfs *juiceFS) {
	h := jfs.handler
	d.ns = h
	d.SetOnDrainCommit(h.store.DrainComplete)
	d.SetOnDrainAdmission(func(name string) *namespaceOperation { return h.namespace.beginDrain([]string{name}) })
	d.SetOnDrainEffects(h.applyLegacyDrainEffects)
}

// requireUploaded drains until the server holds body under name and nothing is
// left to do or to show.
func requireUploaded(t *testing.T, jfs *juiceFS, spool *SpoolStore, d *Drainer, fuseRoot, name string, body []byte) {
	t.Helper()
	for range 20 {
		drainAllForTest(t, d)
		time.Sleep(5 * time.Millisecond)
	}
	if got, err := os.ReadFile(filepath.Join(fuseRoot, name)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("server copy: %d of %d bytes, %v", len(got), len(body), err)
	}
	if status := spoolStatus(t, spool); status.PendingFiles != 0 || status.FailedFiles != 0 || status.StalledFiles != 0 || status.Error != "" {
		t.Fatalf("status after the upload: %+v", status)
	}
	if used, _ := spool.Capacity(); used != 0 {
		t.Fatalf("the upload still holds %d bytes of space", used)
	}
	if files, err := os.ReadDir(filepath.Join(spool.Root(), SpoolFilesSubdir)); err != nil || len(files) != 0 {
		t.Fatalf("local copies left: %v, %v", files, err)
	}
	if copies, _ := filepath.Glob(filepath.Join(fuseRoot, "*onflict*")); len(copies) != 0 {
		t.Fatalf("the save conflicted with itself: %v", copies)
	}
	f, err := jfs.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("the name is not usable: %v", err)
	}
	_ = f.Close()
}

func TestUploadInterruptedByCrashResumes(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(256<<10, 3)
	simulateNFSCreateThenWrite(t, jfs, "master.mov", body, 64<<10)
	spool.sweepOnce(0)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	drainPreOpenHook = func(*metadata.SpoolRow) { once.Do(func() { close(entered) }); <-release }
	t.Cleanup(func() { drainPreOpenHook = nil })
	go func() { defer close(done); drainAllForTest(t, d) }()
	<-entered
	next, spool2, d2 := relaunch(t, jfs, spool, root)
	// The first process is dead for the next one: it must not finish.
	d.SetOnDrainCommit(func(metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		return metadata.DrainCommitResult{}, errors.New("process gone")
	})
	d.fuseRoot = t.TempDir()
	close(release)
	<-done
	drainPreOpenHook = nil
	requireUploaded(t, next, spool2, d2, root, "master.mov", body)
}

func TestLastUploadStepIsRetried(t *testing.T) {
	for _, fault := range []string{"attributes", "first commit", "done commit", "local copy"} {
		t.Run(fault, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			body := patternedPayload(128<<10, 9)
			simulateNFSCreateThenWrite(t, jfs, "project.prproj", body, 32<<10)
			spool.sweepOnce(0)
			db := jfs.handler.store.DB()
			clearFault := func() {}
			trigger := func(on string) {
				if _, err := db.Exec(`CREATE TRIGGER one_fault BEFORE ` + on + ` BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
					t.Fatal(err)
				}
				clearFault = func() {
					if _, err := db.Exec(`DROP TRIGGER one_fault`); err != nil {
						t.Fatal(err)
					}
				}
			}
			switch fault {
			case "attributes":
				apply, calls := d.onDrainEffects, 0
				d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
					if calls++; calls == 1 {
						return syscall.EIO
					}
					return apply(i, r, f, b)
				})
			case "first commit":
				trigger(`INSERT ON spool_completion_holds`)
			case "done commit":
				trigger(`UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='done'`)
			case "local copy":
				trigger(`DELETE ON spool_completion_holds`)
			}
			drainAllForTest(t, d)
			clearFault()
			requireUploaded(t, jfs, spool, d, root, "project.prproj", body)
		})
	}
}

// A crash after the upload is done but before the local copy is removed: the
// next run checks the server copy before it removes the local one.
func TestFinishedUploadIsCheckedAfterCrash(t *testing.T) {
	for _, server := range []string{"whole", "missing", "changed"} {
		t.Run(server, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			body := patternedPayload(64<<10, 5)
			simulateNFSCreateThenWrite(t, jfs, "clip.mov", body, 32<<10)
			spool.sweepOnce(0)
			d.SetOnDrainEffects(func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error { return syscall.EIO })
			drainAllForTest(t, d)
			next, spool2, d2 := relaunch(t, jfs, spool, root)
			dest := filepath.Join(root, "clip.mov")
			switch server {
			case "whole":
				requireUploaded(t, next, spool2, d2, root, "clip.mov", body)
				return
			case "missing":
				if err := os.Remove(dest); err != nil {
					t.Fatal(err)
				}
			case "changed":
				if err := os.WriteFile(dest+".new", []byte("a teammate's file"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(dest+".new", dest); err != nil {
					t.Fatal(err)
				}
			}
			rows, err := spool2.Meta().ListAll()
			if err != nil || len(rows) != 1 {
				t.Fatalf("rows = (%v, %v)", rows, err)
			}
			for range 20 {
				drainAllForTest(t, d2)
				time.Sleep(5 * time.Millisecond)
			}
			requireSetAsideFile(t, spool2, rows[0].SpoolFile, string(body), true)
			if got, _ := os.ReadFile(dest); server == "changed" && string(got) != "a teammate's file" {
				t.Fatalf("the teammate's file changed: %q", got)
			}
		})
	}
}

// The app stops between the replacing rename of an atomic save and its
// record. The save must not take its own file for a teammate's.
func TestLandedReplaceDoesNotConflictWithItself(t *testing.T) {
	jfs, spool, d, dest, _, body := atomicSaveFixture(t, 64<<10)
	spool.sweepOnce(0)
	d.SetOnDrainCommit(func(metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		return metadata.DrainCommitResult{}, errors.New("process gone")
	})
	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER no_claim BEFORE UPDATE OF base_ino ON spool_entries BEGIN SELECT RAISE(ABORT,'process gone'); END`); err != nil {
		t.Fatal(err)
	}
	drainAllForTest(t, d)
	if _, err := db.Exec(`DROP TRIGGER no_claim`); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("precondition: the rename did not land: %d bytes, %v", len(got), err)
	}
	next, spool2, d2 := relaunch(t, jfs, spool, filepath.Dir(dest))
	requireUploaded(t, next, spool2, d2, filepath.Dir(dest), "edit.prproj", body)
}

// An in-place write whose result this Mac could not record seals its file
// only until the drainer has read the server's file.
func TestDrainerSettlesFailedInPlaceWrite(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	store := jfs.handler.store
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 7))
	seedFile(t, jfs, store, root, "taken.mov", patternedPayload(4096, 8))
	// reel.mov: the local database refuses the new length.
	if _, err := store.DB().Exec(`CREATE TRIGGER no_size BEFORE UPDATE OF size ON entries BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	write := func(name string) error {
		f, err := jfs.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		return f.Truncate(1024)
	}
	if err := write("reel.mov"); err == nil {
		t.Fatal("the failed write was acknowledged")
	}
	// taken.mov: a teammate's file takes the name during the write.
	jfs.handler.testAfterInPlaceMutation = func(string, string) {
		p := filepath.Join(root, "taken.mov")
		if err := os.WriteFile(p+".new", patternedPayload(9000, 1), 0o644); err != nil {
			t.Error(err)
		}
		if err := os.Rename(p+".new", p); err != nil {
			t.Error(err)
		}
	}
	if err := write("taken.mov"); err == nil {
		t.Fatal("a write to a replaced file was acknowledged")
	}
	jfs.handler.testAfterInPlaceMutation = nil
	for _, name := range []string{"reel.mov", "taken.mov"} {
		if _, err := jfs.Stat(name); !errors.Is(err, syscall.EIO) {
			t.Fatalf("%s before it is settled = %v, want EIO", name, err)
		}
	}
	if status := spoolStatus(t, spool); status.StalledFiles != 2 || len(status.Entries) != 2 || status.Entries[0].LastError == "" {
		t.Fatalf("status does not show the unsettled writes: %+v", status)
	}
	if !d.finishHeldWork(d.nsRoute()) {
		t.Fatal("the write was settled without the database")
	}
	// A try of the program meanwhile: JuiceFS keeps the error of the write in it.
	full := filepath.Join(root, "reel.mov")
	tried, err := jfs.handler.fdPool.GetWrite(full, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	jfs.handler.fdPool.ReleaseWrite(full)
	if _, err := store.DB().Exec(`DROP TRIGGER no_size`); err != nil {
		t.Fatal(err)
	}
	if d.finishHeldWork(d.nsRoute()) {
		t.Fatal("writes stay unsettled")
	}
	for name, size := range map[string]int64{"reel.mov": 1024, "taken.mov": 9000} {
		if fi, err := jfs.Stat(name); err != nil || fi.Size() != size {
			t.Fatalf("%s = (%v, %v), want the server's %d bytes", name, fi, err, size)
		}
	}
	if _, err := tried.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("the descriptor from before is still open: %v", err)
	}
	if err := write("reel.mov"); err != nil {
		t.Fatalf("the next write was refused: %v", err)
	}
}

// The log says that a write was settled only when one was. A write that ends
// by itself after the drainer listed it is not an interrupted one.
func TestLogNamesOnlyASettledWrite(t *testing.T) {
	jfs, _, d, root := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	logs := captureRefreshLogs(t)
	const line = "an interrupted write is settled"
	journal := func(id, name string) {
		t.Helper()
		seedFile(t, jfs, store, root, name, patternedPayload(4096, 7))
		if _, err := store.DB().Exec(`INSERT INTO online_mutations VALUES (?,'truncate',?,'store','inc',1,'backing','mount',4096,0,0,0)`, id, name); err != nil {
			t.Fatal(err)
		}
	}
	admit := d.onDrainAdmission
	d.onDrainAdmission = func(name string) *namespaceOperation {
		if name == "running.mov" { // its own write ends here
			if _, err := store.DB().Exec(`DELETE FROM online_mutations WHERE path=?`, name); err != nil {
				t.Error(err)
			}
		}
		return admit(name)
	}
	journal("00112233445566778899aabbccddeeff", "running.mov")
	if d.settleOnlineWrites(d.nsRoute()) || logs.count(line) != 0 {
		t.Fatalf("a write that ended by itself was logged %d times as settled", logs.count(line))
	}
	journal("ffeeddccbbaa99887766554433221100", "reel.mov")
	if d.settleOnlineWrites(d.nsRoute()) || logs.count(line) != 1 {
		t.Fatalf("an interrupted write was logged %d times as settled, want once", logs.count(line))
	}
}
