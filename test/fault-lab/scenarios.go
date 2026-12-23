package main

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"
)

// scenario is one fault. run ends with the app dead and the disk as the fault
// left it; judge then relaunches and measures.
type scenario struct {
	name string
	run  func(*lab) error
	// The file under test. orOld is also right when the client never got an
	// answer for the last change.
	target string
	want   []byte
	orOld  []byte
	// foreign is what another client wrote under the name while the app was
	// down. It must stay, and want must land beside it.
	foreign []byte

	stray       bool // only a stray file, no save, is at stake
	mustList    bool // the status must name it
	mustRecover bool // the app must finish the save alone
	noBytes     bool // nothing was acknowledged
	wholeVolume bool // refusing to start is right
}

func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(int64(seed))).Read(b)
	return b
}

var (
	bystanderBody = pattern(70_000, 1)
	saved         = pattern(300_000, 2)
	oldBody       = pattern(200_000, 3)
	strayBody     = pattern(5_000, 4)
	big           = pattern(48<<20, 5)
)

func (s scenario) file() (string, []byte) {
	name, body := s.target, s.want
	if name == "" {
		name = "clip.mov"
	}
	if body == nil {
		body = saved
	}
	return name, body
}

func on(event string) *fault   { return &fault{When: event, Kill: true} }
func once(event string) *fault { return &fault{When: event} }

const (
	atReady    = "UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='ready'"
	atClaim    = "UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='draining'"
	atInstall  = "UPDATE OF base_ino ON spool_entries WHEN NEW.base_ino>0 AND OLD.drain_state='draining'"
	atHold     = "INSERT ON spool_completion_holds"
	atDone     = "UPDATE OF drain_state ON spool_entries WHEN NEW.drain_state='done'"
	atCleanup  = "DELETE ON spool_completion_holds"
	atMoveRow  = "UPDATE OF nfs_path ON spool_entries"
	atMirrorUp = "DELETE ON entries"
	atJournal  = "INSERT ON online_mutations"
	atJournalX = "DELETE ON online_mutations"
)

var (
	errSurvived = errors.New("the fault did not fire")
	errTooLate  = errors.New("the upload was over before the kill")
)

// start launches the first run of the app; the NAS already holds seed files.
func (l *lab) start(cfg appConfig) error {
	cfg.Seed = append(cfg.Seed, bystander)
	refused, err := l.launch(cfg)
	if err == nil && refused != "" {
		err = errors.New("first launch refused: " + refused)
	}
	return err
}

// saveThenDie saves clip.mov with a kill armed at one step.
func saveThenDie(f *fault) func(*lab) error {
	return func(l *lab) error {
		if err := l.start(appConfig{Fault: f}); err != nil {
			return err
		}
		if err := l.save("clip.mov", saved, true); err != nil {
			return err
		}
		if !l.waitDeath(15 * time.Second) {
			return errSurvived
		}
		return nil
	}
}

// saveWithError saves clip.mov while one statement fails once, gives the app
// time to retry, then ends the process.
func saveWithError(f *fault) func(*lab) error {
	return func(l *lab) error {
		if err := l.start(appConfig{Fault: f}); err != nil {
			return err
		}
		if err := l.save("clip.mov", saved, true); err != nil {
			return err
		}
		for deadline := time.Now().Add(9 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if n, err := countRows(l.db(), "done"); err == nil && n == 1 && l.queued() == 0 && l.copies(saved) == 1 {
				break // retried and finished
			}
		}
		l.kill()
		return nil
	}
}

// replaceThenDie saves over a file on the NAS as editors do: a temporary file,
// then a rename over the original.
func replaceThenDie(f *fault) func(*lab) error {
	return func(l *lab) error {
		if err := os.WriteFile(l.path("nas", "clip.mov"), oldBody, 0o644); err != nil {
			return err
		}
		if err := l.start(appConfig{Fault: f, Seed: []string{"clip.mov"}}); err != nil {
			return err
		}
		if err := l.save("clip.tmp", saved, true); err != nil {
			return err
		}
		if err := l.v.Rename("clip.tmp", "clip.mov"); err != nil && f.When != atMoveRow && f.When != atMirrorUp {
			return err
		}
		if !l.waitDeath(15 * time.Second) {
			return errSurvived
		}
		return nil
	}
}

// renamePending renames a saved file that is still queued.
func renamePending(f *fault) func(*lab) error {
	return func(l *lab) error {
		if err := l.start(appConfig{Fault: f, NoDrain: true}); err != nil {
			return err
		}
		if err := l.save("draft.mov", saved, true); err != nil {
			return err
		}
		if err := waitState(l, "ready"); err != nil {
			return err
		}
		_ = l.v.Rename("draft.mov", "final.mov")
		if !l.waitDeath(5 * time.Second) {
			return errSurvived
		}
		return nil
	}
}

// writeInPlace overwrites part of a file that is already on the NAS.
func writeInPlace(f *fault, retry bool) func(*lab) error {
	return func(l *lab) error {
		if err := os.WriteFile(l.path("nas", "clip.mov"), oldBody, 0o644); err != nil {
			return err
		}
		if err := l.start(appConfig{Fault: f, Seed: []string{"clip.mov"}}); err != nil {
			return err
		}
		patch := func() error {
			w, err := l.v.OpenFile("clip.mov", 0o644)
			if err == nil {
				if _, err = w.Write(patched[:4096]); err == nil {
					err = w.Close()
				}
			}
			return err
		}
		err := patch()
		if f.Kill {
			if !l.waitDeath(5 * time.Second) {
				return errSurvived
			}
			return nil
		}
		if err == nil {
			return errSurvived
		}
		if retry {
			_ = patch()
		}
		l.kill()
		return nil
	}
}

var patched = append(append([]byte{}, strayPatch...), oldBody[4096:]...)
var strayPatch = pattern(4096, 6)

func waitState(l *lab, state string) error {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if n, err := countRows(l.db(), state); err == nil && n > 0 {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("no row reached %q", state)
}

// planted saves clip.mov, stops the app while the upload is still queued, and
// edits the disk into a state an older build, a crash or a person can leave.
func planted(edit func(*lab) error) func(*lab) error {
	return func(l *lab) error {
		if err := l.start(appConfig{NoDrain: true}); err != nil {
			return err
		}
		if err := l.save("clip.mov", saved, true); err != nil {
			return err
		}
		if err := waitState(l, "ready"); err != nil {
			return err
		}
		l.kill()
		return edit(l)
	}
}

func sqlEdit(statements ...string) func(*lab) error {
	return func(l *lab) error { return labSQL(l.db(), statements...) }
}

func (l *lab) strayFile(name string) string { return l.path("spool", "files", name) }

const (
	hex32   = "0123456789abcdef0123456789abcdef"
	holdRow = `INSERT INTO spool_completion_holds(completion_id,spool_id,nfs_path,spool_file,size)
 SELECT '` + hex32 + `',id,nfs_path,spool_file,size FROM spool_entries`
)

func scenarios() []scenario {
	list := []scenario{
		// Save.
		{name: "save: killed between the write and the fsync answer", noBytes: true, run: func(l *lab) error {
			if err := l.start(appConfig{}); err != nil {
				return err
			}
			err := l.save("clip.mov", saved, false)
			l.kill()
			return err
		}},
		{name: "save: killed right after the fsync answer", run: func(l *lab) error {
			if err := l.start(appConfig{}); err != nil {
				return err
			}
			err := l.save("clip.mov", saved, true)
			l.kill()
			return err
		}},
		{name: "save: killed while the save is marked ready", run: saveThenDie(on(atReady))},
		// Upload.
		{name: "upload: killed as the upload is claimed", run: saveThenDie(on(atClaim)), mustRecover: true},
		{name: "upload: killed after the copy, before the name is taken", run: saveThenDie(on(atInstall)), mustRecover: true},
		{name: "upload: killed with the file whole on the NAS", run: saveThenDie(on(atHold)), mustRecover: true},
		{name: "upload: killed before the row is marked done", run: saveThenDie(on(atDone)), mustRecover: true},
		{name: "upload: killed before the last clean-up", run: saveThenDie(on(atCleanup)), mustRecover: true},
		{name: "upload: first completion statement fails once", run: saveWithError(once(atHold)), mustRecover: true},
		{name: "upload: marking the row done fails once", run: saveWithError(once(atDone)), mustRecover: true},
		{name: "upload: the last clean-up fails once", run: saveWithError(once(atCleanup)), mustRecover: true},
		{name: "upload: the NAS refuses writes until retries end", run: func(l *lab) error {
			if err := os.Chmod(l.path("nas"), 0o555); err != nil {
				return err
			}
			defer os.Chmod(l.path("nas"), 0o755)
			if err := l.start(appConfig{}); err != nil {
				return err
			}
			if err := l.save("clip.mov", saved, true); err != nil {
				return err
			}
			if err := waitState(l, "failed"); err != nil {
				return err
			}
			for i := 0; i < 15; i++ { // Finder looks at the folder
				_, _ = l.v.Getattr("clip.mov")
				_, _ = l.v.ReadDirPlus("/")
				time.Sleep(100 * time.Millisecond)
			}
			l.kill()
			return nil
		}},
		// Rename and replace.
		{name: "rename of a queued file: killed before the row moves", run: renamePending(on(atMoveRow)), target: "draft.mov", mustRecover: true},
		{name: "rename of a queued file: killed after the row moved", run: renamePending(on(atMirrorUp)), target: "final.mov"},
		{name: "rename of a folder with a queued file: the NAS refuses", target: "final/a.mov", run: func(l *lab) error {
			if err := os.Mkdir(l.path("nas", "proj"), 0o755); err != nil {
				return err
			}
			if err := l.start(appConfig{NoDrain: true, Seed: []string{"proj"}}); err != nil {
				return err
			}
			if err := l.save("proj/a.mov", saved, true); err != nil {
				return err
			}
			if err := waitState(l, "ready"); err != nil {
				return err
			}
			if err := os.Chmod(l.path("nas"), 0o555); err != nil {
				return err
			}
			defer os.Chmod(l.path("nas"), 0o755)
			if err := l.v.Rename("proj", "final"); err == nil {
				return errSurvived
			}
			l.kill()
			return nil
		}},
		{name: "replace: killed after the copy, before the swap", run: replaceThenDie(on(atInstall)), mustRecover: true},
		{name: "replace: killed after the swap", run: replaceThenDie(on(atHold)), mustRecover: true},
		{name: "replace: killed before the last clean-up", run: replaceThenDie(on(atCleanup)), mustRecover: true},
		// In-place write.
		{name: "in-place write: killed before the bytes", run: writeInPlace(on(atJournal), false), want: patched, orOld: oldBody, mustRecover: true},
		{name: "in-place write: killed after the bytes", run: writeInPlace(on(atJournalX), false), want: patched, orOld: oldBody, mustRecover: true},
		{name: "in-place write: one failure, the client retries", run: writeInPlace(once(atJournalX), true), want: patched, mustRecover: true},
		// States an older build, a crash or a person can leave.
		{name: "state: upload was running", run: planted(sqlEdit(`UPDATE spool_entries SET drain_state='draining'`)), mustRecover: true},
		{name: "state: completion hold on a running upload", run: planted(sqlEdit(`UPDATE spool_entries SET drain_state='draining'`, holdRow)), mustRecover: true},
		{name: "state: completion hold on a done row, NAS copy whole", mustRecover: true, run: planted(func(l *lab) error {
			p := l.path("nas", "clip.mov")
			if err := os.WriteFile(p, saved, 0o644); err != nil {
				return err
			}
			return labSQL(l.db(), holdRow, fmt.Sprintf(`UPDATE spool_completion_holds SET backing_identity='%s'`, identityOf(p)),
				`UPDATE spool_entries SET drain_state='done'`)
		})},
		{name: "state: completion hold on a done row, NAS copy missing", run: planted(sqlEdit(holdRow,
			`UPDATE spool_completion_holds SET backing_identity='1:1'`, `UPDATE spool_entries SET drain_state='done'`))},
		{name: "state: done row, spool file still there", run: planted(sqlEdit(`UPDATE spool_entries SET drain_state='done'`))},
		{name: "state: queued file missing from the folder tree", run: planted(sqlEdit(`DELETE FROM entries WHERE path='clip.mov'`))},
		{name: "state: part of the saved file was freed", run: planted(sqlEdit(`UPDATE spool_entries SET punched_end=4096`))},
		{name: "state: failed row without a size", run: planted(sqlEdit(`UPDATE spool_entries SET drain_state='failed',size=0,sha256=NULL`))},
		{name: "state: unfinished private file record", run: planted(sqlEdit(`INSERT INTO spool_bindings(spool_id,incarnation,phase,birth_id,birth_path,birth_file,birth_identity)
 SELECT id,'x','bound','` + hex32 + `',nfs_path,spool_file,'1:1' FROM spool_entries`))},
		{name: "state: unfinished publication record", run: planted(sqlEdit(`INSERT INTO spool_bindings(spool_id,incarnation,phase,stage_path,publish_path)
 SELECT id,'x','publishing','stage',nfs_path FROM spool_entries`))},
		{name: "state: unfinished stage record", run: planted(sqlEdit(`INSERT INTO spool_custody(operation_id,source_id,spool_id,spool_file,source_identity,store_id,incarnation,target_path,target_revision,epoch,phase,stage_path,target_eof)
 SELECT '` + hex32 + `','` + hex32 + `',id,spool_file,'1:1','s','i',nfs_path,1,1,'allocating','.stage',size FROM spool_entries`))},
		{name: "state: damaged replacement record", run: planted(sqlEdit(`UPDATE spool_entries SET replacement_witness=x'00'`))},
		{name: "state: unfinished completion effects record", run: planted(sqlEdit(`INSERT INTO bound_completion_effects(completion_id,spool_id,birth_id,nfs_path,incarnation,published_revision,original_inode,size,source_sha256,phase)
 SELECT '` + hex32 + `',id,'b',nfs_path,'i',1,1,size,sha256,'ready' FROM spool_entries`))},
		{name: "state: a folder where the saved file should be", run: planted(func(l *lab) error {
			files, err := filepath.Glob(l.strayFile("*"))
			if err != nil || len(files) != 1 {
				return fmt.Errorf("spool files: %v %v", files, err)
			}
			if err := os.Rename(files[0], files[0]+".moved"); err != nil {
				return err
			}
			return os.Mkdir(files[0], 0o755)
		})},
		{name: "state: saved bytes changed on this disk", noBytes: true, run: planted(func(l *lab) error {
			files, _ := filepath.Glob(l.strayFile("*"))
			f, err := os.OpenFile(files[0], os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteAt([]byte("bit rot"), 1000)
			return err
		})},
		{name: "state: unfinished create record", mustRecover: true, run: planted(sqlEdit(`INSERT INTO prepared_creates(op_id,path,store_id,mirror_epoch,parent_path,parent_incarnation,mount_generation)
 VALUES('` + hex32 + `','new.mov','s',0,'.','root','m')`))},
		{name: "state: .DS_Store in the spool folder", mustRecover: true, run: planted(func(l *lab) error {
			return os.WriteFile(l.strayFile(".DS_Store"), []byte("Bud1"), 0o644)
		})},
		{name: "state: unknown file in the spool folder", stray: true, mustList: true, run: planted(func(l *lab) error {
			return os.WriteFile(l.strayFile("deadbeef-0001"), strayBody, 0o600)
		})},
		{name: "state: unknown private file marker", stray: true, mustList: true, run: planted(func(l *lab) error {
			dir := l.path("spool", "birth-intents")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dir, "deadbeef.json"), strayBody, 0o600)
		})},
		{name: "control: the local database is unreadable", wholeVolume: true, run: planted(func(l *lab) error {
			_ = os.Remove(l.db() + "-wal")
			return os.WriteFile(l.db(), pattern(64<<10, 9), 0o600)
		})},
	}
	return append(list, odderScenarios()...)
}

// midUpload kills the app at a random moment of a large upload.
func midUpload(round int) scenario {
	return scenario{name: fmt.Sprintf("mid-upload kill %d", round), want: big, target: "render.mov", mustRecover: true, run: func(l *lab) error {
		if err := l.start(appConfig{}); err != nil {
			return err
		}
		if err := l.save("render.mov", big, true); err != nil {
			return err
		}
		stopAt := rand.New(rand.NewSource(int64(round))).Int63n(int64(len(big)))
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			files, _ := os.ReadDir(l.path("nas"))
			for _, f := range files {
				if fi, err := f.Info(); err == nil && f.Name() != bystander && fi.Size() > stopAt {
					l.kill()
					if n, _ := countRows(l.db(), "draining"); n != 1 {
						return errTooLate
					}
					return nil
				}
			}
			time.Sleep(200 * time.Microsecond)
		}
		return errors.New("the upload never started")
	}}
}
