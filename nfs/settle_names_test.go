package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// openJournal records a change of name whose outcome is not known.
func openJournal(t *testing.T, store *metadata.Store, id, name string) {
	t.Helper()
	if _, err := store.DB().Exec(`INSERT INTO online_mutations VALUES (?,'truncate',?,'store','inc',1,'backing','mount',4096,0,0,0)`, id, name); err != nil {
		t.Fatal(err)
	}
}

// loseFromMemory takes the row of name from memory and leaves it in the
// database, as two events of a teammate in the wrong order do.
func loseFromMemory(t *testing.T, store *metadata.Store, name string) {
	t.Helper()
	if err := store.Insert(metadata.MakeEntry("stray.mov", false, 3, time.Now(), store.LookupByPath(name).Inode)); err != nil {
		t.Fatal(err)
	}
	if row, err := store.LookupDurable(name); store.LookupByPath(name) != nil || err != nil || row == nil {
		t.Fatalf("precondition: only the database has the name: %v, %v", row, err)
	}
}

// An append to a file that only the database has: LOOKUP says "not found", so
// macOS sends CREATE. That must not open an empty upload over the file.
func TestCreateOfANameThatOnlyTheDatabaseHas(t *testing.T) {
	for _, offline := range []bool{false, true} {
		t.Run(fmt.Sprintf("offline=%v", offline), func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			old, line := patternedPayload(20480, 5), []byte("one more line\n")
			simulateNFSCreateThenWrite(t, jfs, "a.mov", old, 20480)
			deliverAll(t, jfs, spool, d)
			loseFromMemory(t, jfs.handler.store, "a.mov")
			c := newWireClient(t, jfs)
			if offline {
				pin.SetOffline(true)
				t.Cleanup(func() { pin.SetOffline(false) })
			}
			if st := c.lookup("a.mov"); st != nfslib.NFSStatusNoEnt {
				t.Fatalf("precondition: LOOKUP = %v", st)
			}
			if st := c.create("a.mov"); st != nfslib.NFSStatusExist {
				t.Fatalf("CREATE = %v, want exists", st)
			}
			if _, ok := spool.LookupActive("a.mov"); ok {
				t.Fatal("CREATE opened an upload")
			}
			if st := c.lookup("a.mov"); st != nfslib.NFSStatusOk {
				t.Fatalf("LOOKUP after \"exists\" = %v", st)
			}
			if fi, ok := jfs.StatCacheOnly("a.mov"); !ok || fi.Size() != int64(len(old)) {
				t.Fatalf("size here: %v %+v", ok, fi)
			}
			if offline {
				return
			}
			f, err := jfs.OpenFile("a.mov", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.(io.WriterAt).WriteAt(line, int64(len(old)))
			if err := errors.Join(err, f.Close()); err != nil {
				t.Fatal(err)
			}
			deliverAll(t, jfs, spool, d)
			requireVolume(t, root, "a.mov", append(append([]byte{}, old...), line...))
		})
	}
	// The volume does not have the file any more: the name is free.
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("old"), 3)
	deliverAll(t, jfs, spool, d)
	loseFromMemory(t, jfs.handler.store, "a.mov")
	removeFile(t, filepath.Join(root, "a.mov"))
	if st := newWireClient(t, jfs).create("a.mov"); st != nfslib.NFSStatusOk {
		t.Fatalf("CREATE of a name whose file is gone = %v", st)
	}
}

// 32 programs open one new log file at once and append one line each. All of them
// see "not found" first. Then each does what macOS does for open(O_CREAT): CREATE,
// and from the start again on "exists".
func TestManyProgramsAppendToOneNewFile(t *testing.T) {
	const programs, rounds = 32, 10
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	clients := make([]*wireClient, programs)
	for i := range clients {
		clients[i] = newWireClient(t, jfs)
	}
	var mu sync.Mutex
	answers := map[uint32]int{} // NFS status of CREATE -> count
	for r := range rounds {
		name := fmt.Sprintf("log-%02d.txt", r)
		var size int64 // one Mac's NFS client puts its appends in order
		var appends sync.Mutex
		var all, looked sync.WaitGroup
		looked.Add(programs)
		start := make(chan struct{})
		for i := range programs {
			all.Go(func() {
				// send repeats one request while it is told to try later.
				send := func(f func(string) nfslib.NFSStatus) nfslib.NFSStatus {
					st := f(name)
					for deadline := time.Now().Add(30 * time.Second); st == nfslib.NFSStatusJukebox && time.Now().Before(deadline); st = f(name) {
						time.Sleep(time.Millisecond)
					}
					return st
				}
				create := func(name string) nfslib.NFSStatus { return clients[i].create(name) }
				open := func() nfslib.NFSStatus {
					first := true
					for {
						st := send(clients[i].lookup)
						if first { // nobody has created the file yet
							first = false
							looked.Done()
							<-start
						}
						if st != nfslib.NFSStatusNoEnt {
							return st
						}
						st = send(create)
						mu.Lock()
						answers[uint32(st)]++
						mu.Unlock()
						if st != nfslib.NFSStatusExist {
							return st
						}
					}
				}
				if st := open(); st != nfslib.NFSStatusOk {
					t.Errorf("round %d, program %d: open = %v", r, i, st)
					return
				}
				line := []byte(fmt.Sprintf("program %02d\n", i))
				appends.Lock()
				defer appends.Unlock()
				for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
					f, err := jfs.OpenFile(name, os.O_RDWR, 0)
					if err == nil {
						_, err = f.(io.WriterAt).WriteAt(line, size)
						err = errors.Join(err, f.Close())
					}
					if err == nil {
						size += int64(len(line))
						return
					}
					if !errors.Is(err, errFUSETimeout) || time.Now().After(deadline) {
						t.Errorf("round %d, program %d: append = %v", r, i, err)
						return
					}
				}
			})
		}
		looked.Wait()
		close(start)
		all.Wait()
	}
	if answers[uint32(nfslib.NFSStatusOk)] != rounds || answers[uint32(nfslib.NFSStatusExist)] < rounds*createExistingMax {
		t.Fatalf("CREATE answers %v: the test does not meet the case", answers)
	}
	deliverAll(t, jfs, spool, d)
	untilNothingHeld(t, spool, d)
	for r := range rounds {
		got, err := os.ReadFile(filepath.Join(root, fmt.Sprintf("log-%02d.txt", r)))
		if err != nil || len(got) != programs*len("program 00\n") {
			t.Fatalf("round %d: %d bytes, %v", r, len(got), err)
		}
		for i := range programs {
			if n := bytes.Count(got, []byte(fmt.Sprintf("program %02d\n", i))); n != 1 {
				t.Fatalf("round %d has %d lines of program %d", r, n, i)
			}
		}
	}
	t.Logf("LOG FILES programs=%d rounds=%d answers=%v", programs, rounds, answers)
}

// The count of "exists" answers ends a repeat that no LOOKUP helps, and nothing
// else.
func TestRepeatLimitEndsOnlyTheEndlessCase(t *testing.T) {
	start := time.Now()
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	var burst existingCreates
	for i := range 1000 {
		if !burst.note("a", at(i)) {
			t.Fatalf("answer %d of a burst was refused", i)
		}
	}
	var spread existingCreates // each program finds the name after its answer
	for i := range 100 {
		if !spread.note("a", at(i*500)) {
			t.Fatalf("healthy program %d was refused", i)
		}
		spread.found("a")
	}
	if len(spread.seen) != 0 || spread.n.Load() != 0 {
		t.Fatalf("%d names are still counted", len(spread.seen))
	}
	var many existingCreates // names that are never looked up do not stay
	for i := range 5000 {
		many.note(fmt.Sprint(i), at(i*100))
	}
	if len(many.seen) > 1025 {
		t.Fatalf("%d names are counted", len(many.seen))
	}
	for _, pause := range []int{1, 300, 5000} { // no LOOKUP finds it, fast or slow
		var endless existingCreates
		n := 0
		for endless.note("a", at(n*pause)) {
			if n++; n > 5000 {
				t.Fatalf("one request each %d ms never ends", pause)
			}
		}
		if n < createExistingMax {
			t.Fatalf("one request each %d ms ended after %d answers", pause, n)
		}
		if !endless.note("b", at(n*pause)) {
			t.Fatal("another name was refused")
		}
		if !endless.note("a", at(n*pause).Add(createExistingIdle)) {
			t.Fatal("the count does not end")
		}
	}
}

func TestLookupEndsTheCountOfCreates(t *testing.T) {
	jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "a.log", []byte("content"), 7)
	deliverAll(t, jfs, spool, d)
	c := newWireClient(t, jfs)
	counted := &jfs.handler.existingCreates.n
	if st := c.create("a.log"); st != nfslib.NFSStatusExist || counted.Load() != 1 {
		t.Fatalf("CREATE = %v, %d names counted", st, counted.Load())
	}
	if st := c.lookup("b.log"); st != nfslib.NFSStatusNoEnt || counted.Load() != 1 {
		t.Fatalf("LOOKUP of another name = %v, %d names counted", st, counted.Load())
	}
	if st := c.lookup("a.log"); st != nfslib.NFSStatusOk || counted.Load() != 0 {
		t.Fatalf("LOOKUP = %v, %d names counted", st, counted.Load())
	}
}

// Settling looks for what still waits on this Mac before it asks the volume.
func TestSettleKeepsWhatWaitsHere(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	// A save from before the start: its row is in the database only.
	simulateNFSCreateThenWrite(t, jfs, "save.mov", []byte("content"), 7)
	spool.sweepOnce(0)
	spool.index.Delete("save.mov")
	if _, ok := spool.LookupActive("save.mov"); ok {
		t.Fatal("precondition: the save has an open entry")
	}
	if err := h.settleName("save.mov"); err != nil || h.store.LookupByPath("save.mov") == nil {
		t.Fatalf("settle = %v; the row of an unsent save is gone", err)
	}
	// A folder that is not on the volume yet, and whose row was lost.
	if err := spool.addPendingDir("new folder", 4711); err != nil {
		t.Fatal(err)
	}
	if err := h.settleName("new folder"); err != nil {
		t.Fatal(err)
	}
	if e := h.store.LookupByPath("new folder"); e == nil || !e.IsDir || e.Inode != 4711 {
		t.Fatalf("the row of a waiting folder: %+v", e)
	}
	// A file: the size that is served does not stay above the volume's.
	seedFile(t, jfs, h.store, root, "cut.mov", patternedPayload(4096, 1))
	h.trackWriteSize("cut.mov", 9000)
	if err := os.WriteFile(filepath.Join(root, "cut.mov"), patternedPayload(4000, 1), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := h.settleName("cut.mov"); err != nil {
		t.Fatal(err)
	}
	if fi, err := jfs.Stat("cut.mov"); err != nil || fi.Size() != 4000 {
		t.Fatalf("size after the settle: %v %v, want the volume's 4000", fi, err)
	}
}

// The volume is not asked while it cannot answer.
func TestSettleNeedsAVolumeThatAnswers(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	h := jfs.handler
	seedFile(t, jfs, store, root, "a.mov", []byte("content"))
	pin.SetOffline(true)
	if fi, err := h.volumeLstat("a.mov"); !errors.Is(err, pin.ErrOfflineNotAvailable) {
		t.Errorf("offline: %v, %v", fi, err)
	}
	pin.SetOffline(false)
	refused := &cacheBinding{}
	refused.identityRefused.Store(true)
	before := h.cacheBinding.Load()
	h.cacheBinding.Store(refused) // another volume than the one this Mac knows
	fi, err := h.volumeLstat("a.mov")
	h.cacheBinding.Store(before)
	if err == nil {
		t.Errorf("another volume: %v, want an error", fi)
	}
	if fi, err := h.volumeLstat("a.mov"); err != nil || fi == nil {
		t.Errorf("a healthy volume: %v, %v", fi, err)
	}
}

func TestSettledRename(t *testing.T) {
	t.Run("a folder takes its children along", func(t *testing.T) {
		jfs, store, root := newIntegrityHarness(t)
		seedFile(t, jfs, store, root, "d/x.mov", []byte("content"))
		mirror(t, store, root, "d", true)
		row := store.LookupByPath("d")
		if err := os.Rename(filepath.Join(root, "d"), filepath.Join(root, "e")); err != nil {
			t.Fatal(err)
		}
		source := renameDone
		moved, err := jfs.handler.settleRename(row, "d", "e", false, &source)
		if err != nil || !moved || store.LookupByPath("e/x.mov") == nil || store.LookupByPath("d/x.mov") != nil {
			t.Fatalf("moved=%v err=%v new=%v old=%v", moved, err, store.LookupByPath("e/x.mov"), store.LookupByPath("d/x.mov"))
		}
	})
	t.Run("a name with an open journal is left alone", func(t *testing.T) {
		jfs, store, root := newIntegrityHarness(t)
		seedFile(t, jfs, store, root, "a.mov", []byte("content"))
		openJournal(t, store, "00112233445566778899aabbccddeeff", "a.mov")
		var source uint64
		if _, err := jfs.handler.settleRename(store.LookupByPath("a.mov"), "a.mov", "b.mov", true, &source); !errors.Is(err, errHeldByJournal) {
			t.Fatalf("settle = %v, want it refused", err)
		}
		requireVolume(t, root, "a.mov", []byte("content"))
	})
	for _, tc := range []struct {
		teammate, noFirstLook, unknown bool
	}{
		{}, {teammate: true},
		{noFirstLook: true}, {noFirstLook: true, teammate: true},
		{noFirstLook: true, unknown: true},
	} {
		teammate := tc.teammate
		t.Run(fmt.Sprintf("the file on the volume follows its save, %+v", tc), func(t *testing.T) {
			jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
			store := jfs.handler.store
			seedFile(t, jfs, store, root, "a.mov", []byte("on the volume"))
			row := store.LookupByPath("a.mov")
			simulateNFSCreateThenWrite(t, jfs, "b.mov", []byte("waits here"), 10) // what the spool's move left
			var source uint64
			want := inodeOfPath(t, filepath.Join(root, "a.mov"))
			if tc.unknown { // the mirror has only a local number for the file
				copied := *row
				copied.Inode, want = jfs.handler.nextSyntheticInode(), 0
				row = &copied
			}
			wasOffline := pin.IsOffline()
			t.Cleanup(func() { pin.SetOffline(wasOffline) })
			pin.SetOffline(tc.noFirstLook) // the volume does not say what it holds
			landed, err := jfs.handler.renameLanded(row, "a.mov", "b.mov", true, &source)
			pin.SetOffline(wasOffline)
			if (err != nil) != tc.noFirstLook || landed || source != want {
				t.Fatalf("precondition: landed=%v source=%d %v", landed, source, err)
			}
			if teammate { // puts a file of their own at the old name meanwhile
				swapFile(t, filepath.Join(root, "a.mov"), []byte("a teammate's file"))
			}
			if _, err := jfs.handler.settleRename(row, "a.mov", "b.mov", true, &source); err != nil {
				t.Fatal(err)
			}
			if teammate {
				requireVolume(t, root, "a.mov", []byte("a teammate's file"))
				if _, err := os.Lstat(filepath.Join(root, "b.mov")); !os.IsNotExist(err) {
					t.Fatalf("the teammate's file was moved: %v", err)
				}
				if store.LookupByPath("a.mov") == nil {
					t.Fatal("the teammate's file is not listed")
				}
				return
			}
			if tc.unknown { // whose file it is nobody can tell: it stays, and both names are listed
				requireVolume(t, root, "a.mov", []byte("on the volume"))
				if store.LookupByPath("a.mov") == nil || store.LookupByPath("b.mov") == nil {
					t.Fatal("a name is missing in the list")
				}
				return
			}
			requireVolume(t, root, "b.mov", []byte("on the volume"))
			if store.LookupByPath("a.mov") != nil || store.LookupByPath("b.mov") == nil {
				t.Fatal("the list does not follow the rename")
			}
		})
	}
}

// The rename of a save that waits here worked, and then the mirror refused the
// new name. A file at the old name on the volume is another client's.
func TestRenameWhoseOldNameIsTakenOnTheVolume(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("my save"), 7)
	theirs := []byte("a teammate's file that this Mac does not list yet")
	if err := os.WriteFile(filepath.Join(root, "a.mov"), theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	jfs.handler.namespace.phase = func(phase, name string) {
		if phase == "publish" && name == "a.mov" {
			if err := store.Delete(name); err != nil {
				t.Error(err)
			}
		}
	}
	_ = jfs.Rename("a.mov", "b.mov")
	jfs.handler.namespace.phase = nil
	awaitNamespaceIdle(t, &jfs.handler.namespace)
	requireVolume(t, root, "a.mov", theirs)
	deliverAll(t, jfs, spool, d)
	requireVolume(t, root, "a.mov", theirs)
	requireVolume(t, root, "b.mov", []byte("my save"))
}

// The volume refuses a rename and then does not say what it holds: the names
// stay held until it does.
func TestRenameWithoutAnAnswerHoldsItsNames(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write into any folder")
	}
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "d/a.mov", []byte("content"))
	mirror(t, store, root, "d", true)
	dir := filepath.Join(root, "d")
	unmount := deadMount(t)
	unmount()
	if ok, _ := pin.FUSEIdentityFresh(); ok {
		t.Fatal("precondition: the mount is seen as alive")
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := jfs.Rename("d/a.mov", "d/b.mov"); err == nil {
		t.Fatal("the rename worked")
	}
	if held := heldNames(jfs.handler); len(held) != 2 {
		t.Fatalf("held %q, want both names", held)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	pin.ResetFUSEIdentityForTest() // the volume answers again
	awaitNamespaceIdle(t, &jfs.handler.namespace)
	if store.LookupByPath("d/a.mov") == nil || store.LookupByPath("d/b.mov") != nil {
		t.Fatal("the list does not show the volume")
	}
	if err := jfs.Rename("d/a.mov", "d/b.mov"); err != nil {
		t.Fatalf("the next rename = %v", err)
	}
}

// CREATE without a spool: a row whose file is gone does not stop it.
func TestCreateWithoutSpoolOverARowWithoutAFile(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "a.mov", []byte("content"))
	removeFile(t, filepath.Join(root, "a.mov"))
	f, err := jfs.Create("a.mov")
	if err != nil {
		t.Fatalf("CREATE = %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	requireVolume(t, root, "a.mov", nil)
}

// The mirror refuses the row of a new file: its empty upload goes, and the name
// is free at once.
func TestCreateTakesItsEmptyUploadBack(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER one_fault BEFORE INSERT ON entries BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	if f, err := jfs.Create("a.mov"); err == nil {
		_ = f.Close()
		t.Fatal("the create worked")
	}
	if _, err := db.Exec(`DROP TRIGGER one_fault`); err != nil {
		t.Fatal(err)
	}
	if _, ok := spool.LookupActive("a.mov"); ok || len(heldNames(jfs.handler)) != 0 {
		t.Fatalf("upload left: %v, held %q", ok, heldNames(jfs.handler))
	}
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("content"), 7)
	deliverAll(t, jfs, spool, d)
	requireVolume(t, root, "a.mov", []byte("content"))
}

// A stopping server does not settle, and does not wait for it.
func TestNoSettlingWhileTheServerStops(t *testing.T) {
	var c namespaceCoordinator
	settled := make(chan struct{}, 8)
	c.settle = func([]string) error { settled <- struct{}{}; return nil }
	op := c.begin([]string{"a.mov"})
	stopped := make(chan bool)
	go func() { stopped <- c.stop(30 * time.Second) }()
	untilTrue(t, "the stop", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.stopping })
	op.mutated = true
	op.finish(syscall.EIO)
	if <-stopped {
		t.Fatal("stop reports that nothing is left")
	}
	if len(settled) != 0 {
		t.Fatal("a stopping server settled a name")
	}
}

// A teammate's event about a name waits while the name is settled: the settle
// writes what it saw before, and that would replace the newer state.
func TestEventsWaitForTheSettleLoop(t *testing.T) {
	var c namespaceCoordinator
	looks, release := make(chan struct{}, 1), make(chan struct{})
	c.settle = func([]string) error { looks <- struct{}{}; <-release; return nil }
	op := c.begin([]string{"d/a.mov"})
	op.mutated = true
	done := make(chan struct{})
	go func() { op.finish(syscall.EIO); close(done) }()
	<-looks
	if !c.ownsForBackground("d/a.mov") || c.ownsForBackground("d") || c.ownsForBackground("d/b.mov") {
		t.Error("exactly the name in work must be owned")
	}
	close(release)
	<-done
	untilTrue(t, "the settle", func() bool { return !c.ownsForBackground("d/a.mov") })
}

// The answers for a name that a failed change holds, and for a file in a folder
// that one holds: never "permission denied" and never "not a directory".
func TestStatusOfNamesInWork(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "d/a.mov", []byte("content"))
	mirror(t, store, root, "d", true)
	c := newWireClient(t, jfs)
	inD := jfs.handler.ToHandle(jfs, []string{"d"})
	noAttrs := []any{uint32(0), uint32(0), uint32(0), uint32(0), uint32(0), uint32(0)}
	calls := map[string]func() nfslib.NFSStatus{
		"MKDIR": func() nfslib.NFSStatus {
			st, _ := c.call(nfslib.NFSProcedureMkDir, append([]any{c.root(), "new"}, noAttrs...)...)
			return st
		},
		"SYMLINK": func() nfslib.NFSStatus {
			st, _ := c.call(nfslib.NFSProcedureSymlink, append(append([]any{c.root(), "new"}, noAttrs...), "target")...)
			return st
		},
		"SYMLINK in a folder": func() nfslib.NFSStatus {
			st, _ := c.call(nfslib.NFSProcedureSymlink, append(append([]any{inD, "link"}, noAttrs...), "target")...)
			return st
		},
		"LOOKUP in a folder": func() nfslib.NFSStatus {
			st, _ := c.call(nfslib.NFSProcedureLookup, inD, "a.mov")
			return st
		},
	}
	jfs.handler.namespace.settle = func([]string) error { return errors.New("the volume does not answer") }
	op := jfs.handler.namespace.begin([]string{"d", "new"})
	op.mutated = true
	op.finish(syscall.EIO)
	for what, call := range calls {
		if st := call(); st != nfslib.NFSStatusJukebox {
			t.Errorf("%s while the name is settled = %v, want try later", what, st)
		}
	}
	jfs.handler.namespace.mu.Lock()
	op.failedAt = op.failedAt.Add(-settleGrace)
	jfs.handler.namespace.mu.Unlock()
	for what, call := range calls {
		if st := call(); st != nfslib.NFSStatusIO {
			t.Errorf("%s after the grace = %v, want an I/O error", what, st)
		}
	}
	discardFailedNamespaceForTest(jfs.handler)
}

// A save can wait here without a row. CREATE says "exists" for it, so it has to
// make the row, or the save is never recorded as uploaded.
func TestCreateOfASaveWithoutARowMakesTheRow(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	entry, err := spool.OpenWrite("a.mov")
	if err != nil {
		t.Fatal(err)
	}
	entry.ReleaseHandle()
	if row := jfs.handler.store.LookupByPath("a.mov"); row != nil || entry.Inode() != 0 {
		t.Fatalf("precondition: row %+v, inode %d", row, entry.Inode())
	}
	if st := newWireClient(t, jfs).create("a.mov"); st != nfslib.NFSStatusExist {
		t.Fatalf("CREATE = %v, want exists", st)
	}
	body := patternedPayload(4096, 3)
	simulateNFSCreateThenWrite(t, jfs, "a.mov", body, 4096)
	spool.sweepOnce(0)
	untilNothingHeld(t, spool, d)
	requireVolume(t, root, "a.mov", body)
	if fi, ok := jfs.StatCacheOnly("a.mov"); !ok || fi.Size() != 4096 {
		t.Fatalf("LOOKUP does not find the file: %v %+v", ok, fi)
	}
}
