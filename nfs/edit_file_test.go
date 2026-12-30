package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// readShown reads what a program on this Mac sees under name.
func readShown(t *testing.T, jfs *juiceFS, name string) string {
	t.Helper()
	f, err := jfs.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// saved writes name as a program on this Mac does, and leaves it in the spool.
func saved(t *testing.T, jfs *juiceFS, name, text string) {
	t.Helper()
	tmp := name + ".saving"
	simulateNFSCreateThenWrite(t, jfs, tmp, []byte(text), 1<<20)
	client := fileEdit{jfs: jfs, until: time.Now().Add(5 * time.Second)}
	if err := client.again(func() error { return jfs.Rename(tmp, name) }); err != nil {
		t.Fatal(err)
	}
}

func add(word string) func([]byte) ([]byte, error) {
	return func(old []byte) ([]byte, error) { return append(bytes.Clone(old), word...), nil }
}

// noTemporaries: the folder shows the files of programs only.
func noTemporaries(t *testing.T, jfs *juiceFS, dir string) {
	t.Helper()
	list, err := jfs.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, fi := range list {
		if strings.HasPrefix(fi.Name(), ".") {
			t.Errorf("%s stays in the folder", fi.Name())
		}
	}
	if marks, err := jfs.handler.store.MetaUnder(editMark); err != nil || len(marks) != 0 {
		t.Errorf("the marks %v stay (%v)", marks, err)
	}
}

// A program saved the file a moment ago and it is not uploaded. The edit starts from
// that save, and the mount and the volume get both.
func TestEditFileStartsFromASaveThatWaits(t *testing.T) {
	jfs, spool, drainer, volume := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "old ")
	if err := h.EditFile([]string{"a.json", "b.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" {
		t.Errorf("the mount shows %q", got)
	}
	if !spool.HasPending("a.json") {
		t.Error("the edit did not take the way of a save")
	}
	waitFor(t, 20*time.Second, func() bool {
		spool.sweepOnce(0)
		drainAllForTest(t, drainer)
		return !spool.HasPending("a.json")
	})
	if got, err := os.ReadFile(filepath.Join(volume, "a.json")); err != nil || string(got) != "old new" {
		t.Errorf("the volume has %q (%v)", got, err)
	}
	noTemporaries(t, jfs, "")
	if list, _ := os.ReadDir(volume); len(list) != 1 {
		t.Errorf("the volume has %v", list)
	}
}

// The names count in their order, and a new file gets the first one. The rights of the
// file stay.
func TestEditFileTakesTheFirstNameThatIsThere(t *testing.T) {
	jfs, spool, drainer, volume := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	names := []string{"a.json", "b.json"}
	saved(t, jfs, "b.json", "b")
	if err := h.Change(jfs).Chmod("b.json", 0o600); err != nil {
		t.Fatal(err)
	}
	if err := h.EditFile(names, 1<<20, add("+")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "b.json"); got != "b+" {
		t.Errorf("b.json is %q", got)
	}
	if _, err := jfs.Stat("a.json"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a.json: %v", err)
	}
	seen := "not asked"
	if err := h.EditFile([]string{"/c.json", "d.json"}, 1<<20, func(old []byte) ([]byte, error) {
		seen = fmt.Sprint(old == nil)
		return []byte("c"), nil
	}); err != nil || seen != "true" {
		t.Fatalf("a new file: %v, no old text: %s", err, seen)
	}
	if got := readShown(t, jfs, "c.json"); got != "c" {
		t.Errorf("c.json is %q", got)
	}
	waitFor(t, 20*time.Second, func() bool {
		spool.sweepOnce(0)
		drainAllForTest(t, drainer)
		return !spool.HasPending("b.json") && !spool.HasPending("c.json")
	})
	for name, want := range map[string]os.FileMode{"b.json": 0o600, "c.json": 0o644} {
		if fi, err := os.Stat(filepath.Join(volume, name)); err != nil || fi.Mode().Perm() != want {
			t.Errorf("%s has the rights %v (%v), want %v", name, fi.Mode(), err, want)
		}
	}
	noTemporaries(t, jfs, "")
}

// A program saves the file while the edit is on its way: the edit starts again from
// that save. A file that never stops changing keeps the last save.
func TestEditFileKeepsASaveInBetween(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	defer func() { beforeEditRename = func(_, _ string) {} }()
	for name, there := range map[string]bool{"was-there.json": true, "was-not-there.json": false} {
		if there {
			saved(t, jfs, name, "old ")
		}
		saves := 0
		beforeEditRename = func(_, _ string) {
			if saves++; saves <= 2 {
				saved(t, jfs, name, fmt.Sprintf("save %d ", saves))
			}
		}
		if err := h.EditFile([]string{name}, 1<<20, add("new")); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := readShown(t, jfs, name); got != "save 2 new" {
			t.Errorf("%s is %q", name, got)
		}
	}
	saves := 0
	beforeEditRename = func(_, _ string) {
		saves++
		saved(t, jfs, "x.json", fmt.Sprint("save ", saves))
		if saves == 7 { // the server stops, so nobody waits out the ten seconds
			h.edits.stop()
		}
	}
	err := h.EditFile([]string{"x.json"}, 1<<20, add("new"))
	if got := readShown(t, jfs, "x.json"); !errors.Is(err, ErrEditChanged) || got != "save 7" {
		t.Errorf("a file that never stops changing: %v, %q", err, got)
	}
	noTemporaries(t, jfs, "")
}

// The program saves after the last look at the text, just before the rename: as a new file
// under the name, into the file, and with a WRITE that has begun and not written yet.
func TestEditFileKeepsASaveAfterTheLastLook(t *testing.T) {
	for what, save := range map[string]func(t *testing.T, jfs *juiceFS){
		"a new file":    func(t *testing.T, jfs *juiceFS) { saved(t, jfs, "a.json", "theirs ") },
		"into the file": func(t *testing.T, jfs *juiceFS) { simulateNFSCreateThenWrite(t, jfs, "a.json", []byte("theirs "), 3) },
		"a write on its way": func(t *testing.T, jfs *juiceFS) {
			f, err := jfs.OpenFile("a.json", os.O_RDWR, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				time.Sleep(200 * time.Millisecond)
				if _, err := f.Write([]byte("theirs ")); err != nil {
					t.Error(err)
				}
				f.Close()
			}()
		},
	} {
		t.Run(what, func(t *testing.T) {
			jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
			saved(t, jfs, "a.json", "old ")
			defer func() { afterEditLook = func(string) {} }()
			var once sync.Once
			afterEditLook = func(string) { once.Do(func() { save(t, jfs) }) }
			if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add("new")); err != nil {
				t.Fatal(err)
			}
			if got := readShown(t, jfs, "a.json"); got != "theirs new" {
				t.Errorf("a.json is %q", got)
			}
			noTemporaries(t, jfs, "")
		})
	}
}

// A program renames the folder, or deletes the file, while the edit is on its way. The
// edit fails, and makes neither of them again.
func TestEditFileDoesNotMakeAgainWhatWentAway(t *testing.T) {
	changes := map[string]func(jfs *juiceFS) error{
		"the folder has another name": func(jfs *juiceFS) error { return jfs.Rename("dir", "dir2") },
		"the folder is another one": func(jfs *juiceFS) error {
			return errors.Join(jfs.Rename("dir", "dir2"), jfs.MkdirAll("dir", 0o755))
		},
		"the file is gone": func(jfs *juiceFS) error { return jfs.Remove("dir/a.json") },
	}
	for what, change := range changes {
		for _, name := range []string{"dir/a.json", "dir/new.json"} {
			if name == "dir/new.json" && what == "the file is gone" {
				continue
			}
			for _, when := range []string{"before the new text", "before the last look", "after it"} {
				t.Run(what+" "+when+" "+name, func(t *testing.T) {
					jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
					if err := jfs.MkdirAll("dir", 0o755); err != nil {
						t.Fatal(err)
					}
					saved(t, jfs, "dir/a.json", "old ")
					defer func() { beforeEditRename, afterEditLook = func(_, _ string) {}, func(string) {} }()
					var once sync.Once
					now := func(at string) {
						if at == when {
							once.Do(func() {
								if err := change(jfs); err != nil {
									t.Error(err)
								}
							})
						}
					}
					beforeEditRename = func(_, _ string) { now("before the last look") }
					afterEditLook = func(string) { now("after it") }
					start := time.Now()
					err := jfs.handler.EditFile([]string{name}, 1<<20, func(old []byte) ([]byte, error) {
						now("before the new text")
						return append(bytes.Clone(old), "new"...), nil
					})
					if !errors.Is(err, os.ErrNotExist) || time.Since(start) > 3*time.Second {
						t.Errorf("the edit: %v after %v", err, time.Since(start))
					}
					want := map[string]string{"dir/a.json": "gone", "dir/new.json": "gone", "dir2/new.json": "gone", "dir2/a.json": "old "}
					if what == "the file is gone" {
						want["dir2/a.json"] = "gone"
					}
					for name, text := range want {
						if _, err := jfs.Stat(name); text == "gone" {
							if !errors.Is(err, os.ErrNotExist) {
								t.Errorf("%s: %v", name, err)
							}
						} else if got := readShown(t, jfs, name); got != text {
							t.Errorf("%s is %q", name, got)
						}
					}
					for _, dir := range []string{"dir", "dir2"} {
						if _, err := jfs.Stat(dir); err == nil {
							noTemporaries(t, jfs, dir)
						}
					}
				})
			}
		}
	}
}

// A program saves again and again while edits run. After each of its saves the file has
// that save, and no edit fails.
func TestEditFileAmongManySaves(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "a.json", "save 0 ")
	var edits atomic.Int32
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond): // else one of the two never gets its turn
			}
			if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add("+")); err != nil {
				t.Errorf("edit %d: %v", edits.Load(), err)
			}
			edits.Add(1)
		}
	}()
	saves, text := 0, ""
	const (
		softLimit = 20 * time.Second
		hardLimit = 45 * time.Second
	)
	for start := time.Now(); (saves < 200 || edits.Load() < 200) && (time.Since(start) < softLimit || (edits.Load() < 20 && time.Since(start) < hardLimit)); time.Sleep(time.Duration(saves%7) * time.Millisecond) {
		// On a slow machine an edit takes longer than each pause between two saves. It gives
		// up after 10 s of that, as it should. So the saves wait for one edit now and then.
		for n := edits.Load(); saves%5 == 4 && edits.Load() == n && time.Since(start) < hardLimit; {
			time.Sleep(time.Millisecond)
		}
		saves++
		text = fmt.Sprintf("save %d ", saves)
		saved(t, jfs, "a.json", text)
		if got := readShown(t, jfs, "a.json"); !strings.HasPrefix(got, text) {
			t.Fatalf("after save %d the file is %q", saves, got)
		}
	}
	close(stop)
	<-done
	if got := readShown(t, jfs, "a.json"); edits.Load() < 20 || !strings.HasPrefix(got, text) {
		t.Errorf("%d saves, %d edits, the file is %q", saves, edits.Load(), got)
	}
	noTemporaries(t, jfs, "")
}

// Another change of this name takes long. The edit waits for it, but not when the app stops.
func TestEditFileDoesNotHoldTheStop(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "old ")
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "50")
	release, held := make(chan struct{}), make(chan struct{})
	defer close(release)
	defer func() { afterEditLook = func(string) {} }()
	var once sync.Once
	afterEditLook = func(string) {
		once.Do(func() {
			go func() {
				_ = jfs.namespaceMutation([]string{"a.json"}, func(*namespaceOperation) error { close(held); <-release; return nil })
			}()
			<-held
		})
	}
	done := make(chan error, 1)
	go func() { done <- h.EditFile([]string{"a.json"}, 1<<20, add("new")) }()
	<-held
	time.Sleep(200 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("setup: the edit did not wait: %v", err)
	default:
	}
	start := time.Now()
	<-h.edits.stop()
	if err := <-done; err == nil || time.Since(start) > 3*time.Second {
		t.Errorf("the edit: %v after %v", err, time.Since(start))
	}
}

// The file has its name in the other spelling of the same letters: it is that file.
func TestEditFileFindsTheOtherSpelling(t *testing.T) {
	const nfc, nfd = "caf\u00e9.json", "cafe\u0301.json"
	for there, asked := range map[string]string{nfc: nfd, nfd: nfc} {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		saved(t, jfs, there, "old ")
		if err := jfs.handler.EditFile([]string{asked, "b.json"}, 1<<20, add("new")); err != nil {
			t.Fatal(err)
		}
		list, err := jfs.ReadDir("")
		if err != nil || len(list) != 1 || list[0].Name() != there {
			t.Errorf("%+q was there, and now the folder has %v (%v)", there, list, err)
		}
		if got := readShown(t, jfs, there); got != "old new" {
			t.Errorf("%+q is %q", there, got)
		}
	}
}

// The app stops while an edit is on its way. The edit ends at once, takes its temporary
// file away, and no other one begins.
func TestEditFileEndsWhenTheServerStops(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "old ")
	defer func() { afterEditLook = func(string) {} }()
	var once sync.Once
	rounds, came := 0, make(chan struct{})
	afterEditLook = func(string) {
		rounds++
		saved(t, jfs, "a.json", fmt.Sprint("save ", rounds))
		once.Do(func() { close(came) })
	}
	done := make(chan error, 1)
	go func() { done <- h.EditFile([]string{"a.json"}, 1<<20, add("new")) }()
	<-came
	start := time.Now()
	stopped := h.StopHandler()
	if took := time.Since(start); !stopped || took > 3*time.Second {
		t.Errorf("the stop: %v after %v", stopped, took)
	}
	if err := <-done; !errors.Is(err, ErrEditChanged) {
		t.Errorf("the edit: %v", err)
	}
	if err := h.EditFile([]string{"a.json"}, 1<<20, add("new")); err == nil {
		t.Error("an edit began after the stop")
	}
	if h.store.LookupByPath("a.json") == nil {
		t.Error("a.json is gone")
	}
	var left int
	if err := h.store.DB().QueryRow(`SELECT count(*) FROM spool_entries WHERE nfs_path LIKE '%.jm-%'`).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d temporary files (%v)", left, err)
	}
}

// The app ends between the write of the temporary file and the rename. While the edit
// runs, and after the next start, no teammate sees that file; then it is gone here too.
func TestEditFileCutOffByACrash(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.json", []byte("old "))
		only := func(when string) {
			t.Helper()
			for range 5 {
				a.send()
				time.Sleep(20 * time.Millisecond)
			}
			if names, read := a.server(); len(names) != 1 || string(read("x.json")) != "old " {
				t.Errorf("%s: the server has %q", when, names)
			}
		}
		defer func() { beforeEditRename = func(_, _ string) {} }()
		beforeEditRename = func(_, _ string) { only("during the edit"); panic("the app ends here") }
		func() {
			defer func() { _ = recover() }()
			_ = a.srv.Handler().EditFile([]string{"x.json"}, 1<<20, add("new"))
		}()
		beforeEditRename = func(_, _ string) {}
		if a.waiting() != 1 {
			t.Fatalf("setup: %s", a.rows())
		}
		a.kill()
		only("after the start")
		noTemporaries(t, &juiceFS{handler: a.srv.Handler()}, "")
		if a.waiting() != 0 {
			t.Errorf("waits: %s", a.rows())
		}
		if left, _ := os.ReadDir(a.spool.root); len(left) != 0 {
			for _, f := range left {
				if !f.IsDir() && strings.HasSuffix(f.Name(), ".spool") {
					t.Errorf("%s stays on the disk", f.Name())
				}
			}
		}
		if err := a.srv.Handler().EditFile([]string{"x.json"}, 1<<20, add("new")); err != nil {
			t.Fatal(err)
		}
		a.ends(map[string][]byte{"x.json": []byte("old new")})
	})
}

// The save that waited is uploaded while the edit runs, and then the edit ends without its
// rename. The next start removes the temporary file: its text is an old one. It does not
// come back beside the file, or under a name that a program has removed since.
func TestEditFileCutOffAfterTheUpload(t *testing.T) {
	for _, k := range []struct {
		name  string
		since func(a *offlineApp)
		want  map[string][]byte
	}{
		{"nothing else", func(*offlineApp) {}, map[string][]byte{"x.json": []byte("notes ")}},
		{"a newer save", func(a *offlineApp) { a.saveByRename("x.json", teamMine) }, map[string][]byte{"x.json": teamMine}},
		{"removed", func(a *offlineApp) {
			if st := a.c.remove("/x.json"); st != stOK {
				a.t.Fatal(st, a.c.log)
			}
		}, nil},
		{"renamed", func(a *offlineApp) { a.move("x.json", "y.json") }, map[string][]byte{"y.json": []byte("notes ")}},
	} {
		for how, stop := range map[string]func(a *offlineApp){"killed": (*offlineApp).kill, "restarted": (*offlineApp).restart} {
			t.Run(k.name+", "+how, func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					a.uploads(false)
					a.saveByRename("x.json", []byte("notes "))
					defer func() { beforeEditRename = func(_, _ string) {} }()
					beforeEditRename = func(_, _ string) {
						a.uploads(true)
						untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 1 })
						panic("the app ends here")
					}
					func() {
						defer func() { _ = recover() }()
						_ = a.srv.Handler().EditFile([]string{"x.json"}, 1<<20, add("new"))
					}()
					beforeEditRename = func(_, _ string) {}
					k.since(a)
					untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 1 })
					stop(a)
					a.ends(k.want)
					noTemporaries(t, a.fs(), "")
				})
			})
		}
	}
}

// A power cut after the COMMIT of the temporary file. The disk has what the last flush put
// there: the mark and the row are in it, or the next start takes the file for a save.
func TestEditFileCutOffByAPowerCut(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		var last int64
		onDisk := map[string]string{}
		flush := testFlushLog
		defer func() {
			testFlushLog, beforeEditRename = flush, func(_, _ string) {}
			testBootID.Store(nil)
		}()
		testFlushLog = func(s *metadata.Store) error {
			if err := s.DB().QueryRow(`SELECT COALESCE(max(id), 0) FROM spool_entries`).Scan(&last); err != nil {
				t.Error(err)
			}
			onDisk, _ = s.MetaUnder(editMark)
			return flush(s)
		}
		tmp := ""
		beforeEditRename = func(_, at string) { tmp = at; panic("the power goes") }
		func() {
			defer func() { _ = recover() }()
			_ = a.srv.Handler().EditFile([]string{"x.json"}, 1<<20, add("new"))
		}()
		db := a.store.DB()
		for _, err := range []error{
			errOf(db.Exec(`DELETE FROM spool_entries WHERE id>?`, last)),
			errOf(db.Exec(`UPDATE sqlite_sequence SET seq=? WHERE name='spool_entries'`, last)),
			errOf(db.Exec(`DELETE FROM entries WHERE path=? AND ?=0`, tmp, len(onDisk))),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(onDisk) == 0 {
			_ = a.store.DeleteMeta(editMark + tmp)
		}
		testBootID.Store(&[16]byte{0x42})
		a.kill()
		a.ends(map[string][]byte{"x.json": teamOld})
		noTemporaries(t, a.fs(), "")
	})
}

func errOf(_ any, err error) error { return err }

// A program has a file whose name looks like a temporary file of an edit. It is a file like
// any other.
func TestAFileNamedLikeATemporaryFileOfAnEdit(t *testing.T) {
	const name = ".jm-0123456789abcdef.tmp"
	a := startOfflineDirectApp(t)
	a.onServer("/"+name, teamMine)
	a.saveByRename(name, teamAgain)
	a.kill()
	a.ends(map[string][]byte{name: teamAgain})
}

// The rename waits for another change of the name. Meanwhile a program sweeps hidden files
// away, also the temporary one. The edit is made all the same, or fails; it is never
// "done" without the text.
func TestEditFileWhoseTemporaryFileIsRemoved(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "old ")
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "50")
	defer func() { beforeEditRename, afterEditLook = func(_, _ string) {}, func(string) {} }()
	var tmp string
	beforeEditRename = func(_, name string) { tmp = name }
	var once sync.Once
	afterEditLook = func(string) {
		once.Do(func() {
			held := make(chan struct{})
			go func() {
				_ = jfs.namespaceMutation([]string{"a.json"}, func(*namespaceOperation) error { close(held); time.Sleep(200 * time.Millisecond); return nil })
			}()
			<-held
			sweep := tmp
			time.AfterFunc(70*time.Millisecond, func() {
				err := jfs.Remove(sweep)
				for ; comeAgain(err); err = jfs.Remove(sweep) {
					time.Sleep(5 * time.Millisecond) // the edit has the name now; a client asks again too
				}
				if err != nil && !errors.Is(err, os.ErrNotExist) { // on a slow machine the edit can be first
					t.Error(err)
				}
			})
		})
	}
	if err := h.EditFile([]string{"a.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" {
		t.Errorf("the edit is done, and the file is %q", got)
	}
	noTemporaries(t, jfs, "")
}

// The same just before the rename. The edit begins again: "there is no such file" would
// say that the file itself is gone.
func TestEditFileWhoseTemporaryFileGoesBeforeTheRename(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "a.json", "old ")
	defer func() { beforeEditRename, afterEditLook = func(_, _ string) {}, func(string) {} }()
	var tmp string
	beforeEditRename = func(_, name string) { tmp = name }
	var once sync.Once
	afterEditLook = func(string) {
		once.Do(func() {
			if err := jfs.Remove(tmp); err != nil {
				t.Error(err)
			}
		})
	}
	if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" {
		t.Errorf("the edit is done, and the file is %q", got)
	}
	noTemporaries(t, jfs, "")
}

// Nothing changes when the edit refuses the text, has nothing to do, or the file is
// not one to edit.
func TestEditFileLeavesTheFile(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	saved(t, jfs, "a.json", "text")
	refused := errors.New("not understood")
	if err := jfs.MkdirAll("folder.json", 0o755); err != nil {
		t.Fatal(err)
	}
	for what, c := range map[string]struct {
		name  string
		limit int64
		edit  func([]byte) ([]byte, error)
		want  func(error) bool
	}{
		"refused":       {"a.json", 100, func([]byte) ([]byte, error) { return nil, refused }, func(e error) bool { return errors.Is(e, refused) }},
		"nothing to do": {"a.json", 100, func([]byte) ([]byte, error) { return nil, nil }, func(e error) bool { return e == nil }},
		"too large":     {"a.json", 3, add("x"), func(e error) bool { return errors.Is(e, ErrEditTooLarge) }},
		"a folder":      {"folder.json", 100, add("x"), func(e error) bool { return e != nil }},
		"no folder":     {"no/such/a.json", 100, add("x"), func(e error) bool { return errors.Is(e, os.ErrNotExist) }},
	} {
		if err := h.EditFile([]string{c.name}, c.limit, c.edit); !c.want(err) {
			t.Errorf("%s: %v", what, err)
		}
	}
	if got := readShown(t, jfs, "a.json"); got != "text" {
		t.Errorf("a.json is %q", got)
	}
	if _, err := jfs.Stat("no"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a folder was made: %v", err)
	}
	noTemporaries(t, jfs, "")
}

// The rename takes longer than a call may, and goes on. The edit asks again and is made
// once.
func TestEditFileWhoseRenameIsSlow(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	holds := installPhaseHolds(jfs)
	saved(t, jfs, "a.json", "old ")
	defer func() { beforeEditRename = func(_, _ string) {} }()
	var once sync.Once
	beforeEditRename = func(_, tmp string) {
		once.Do(func() {
			slow := holds.hold("publish", tmp)
			t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "250")
			go func() {
				<-slow.entered
				time.Sleep(400 * time.Millisecond)
				close(slow.release)
			}()
		})
	}
	if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add("new")); err != nil {
		t.Fatal(err)
	}
	if got := readShown(t, jfs, "a.json"); got != "old new" || !spool.HasPending("a.json") {
		t.Errorf("a.json is %q", got)
	}
	noTemporaries(t, jfs, "")
}

// Edits at one moment: each one is in the file at the end.
func TestEditFileManyAtOneMoment(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	saved(t, jfs, "a.json", "")
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := jfs.handler.EditFile([]string{"a.json"}, 1<<20, add(fmt.Sprintf("<%d>", i))); err != nil {
				t.Errorf("edit %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	got := readShown(t, jfs, "a.json")
	for i := 0; i < 20; i++ {
		if !strings.Contains(got, fmt.Sprintf("<%d>", i)) {
			t.Errorf("edit %d is not in %q", i, got)
		}
	}
	noTemporaries(t, jfs, "")
}

// A teammate saved the file and the list of this Mac does not show it yet. The edit is
// a save like any other: the teammate's version stays under the name.
func TestEditFileLeavesATeammatesVersion(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.onServer("/x.json", teamOld)
	a.known("x.json")
	h := a.srv.Handler()
	var once sync.Once
	defer func() { beforeEditRename = func(_, _ string) {} }()
	beforeEditRename = func(_, _ string) { once.Do(func() { a.teammate("x.json", teamTheirs) }) }
	if err := h.EditFile([]string{"x.json"}, 1<<20, func([]byte) ([]byte, error) { return []byte(teamMine), nil }); err != nil {
		t.Fatal(err)
	}
	a.beside("x.json", teamTheirs, teamMine)
}

// A file that is still written has no whole text to read. After its end it has, also
// before the upload.
func TestReadFileGivesWholeFilesOnly(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	simulateNFSCreateThenWrite(t, jfs, "clip.mov", []byte("half"), 1<<20)
	got := ""
	read := func(f io.ReaderAt, size int64) error {
		b := make([]byte, size)
		_, err := f.ReadAt(b, 0)
		got = string(b)
		return err
	}
	if err := h.ReadFile("clip.mov", read); !errors.Is(err, ErrStillWritten) || got != "" {
		t.Errorf("a file that is still written: %v, %q", err, got)
	}
	spool.sweepOnce(0)
	if !spool.HasPending("clip.mov") {
		t.Fatal("setup: the file is uploaded already")
	}
	if err := h.ReadFile("/clip.mov", read); err != nil || got != "half" {
		t.Errorf("a file that waits for its upload: %v, %q", err, got)
	}
	if err := h.ReadFile("no.mov", read); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no file: %v", err)
	}
}
