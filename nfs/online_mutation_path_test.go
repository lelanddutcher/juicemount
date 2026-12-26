package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/go-git/go-billy/v5"

	"github.com/lelanddutcher/juicemount/metadata"
)

func requirePathIntent(t *testing.T, store *metadata.Store, kind string, oldEOF, targetEOF int64) metadata.OnlineMutation {
	t.Helper()
	pending, err := store.InspectOnlineMutations()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("pending mutations = %+v, want one", pending)
	}
	m := pending[0]
	if m.Kind != kind || m.Path != "reel.mov" || m.OldEOF != oldEOF || m.TargetEOF != targetEOF ||
		m.OpID == "" || m.BackingIdentity == "" || m.MountGeneration == "" {
		t.Fatalf("unexpected pending intent: %+v", m)
	}
	return m
}

func TestOnlineMutationIntentPrecedesBackingSyscall(t *testing.T) {
	for _, kind := range []string{"truncate", "write"} {
		t.Run(kind, func(t *testing.T) {
			jfs, store, root := newIntegrityHarness(t)
			original := patternedPayload(4096, 181)
			seedFile(t, jfs, store, root, "reel.mov", original)
			f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			seen := false
			jfs.handler.testBeforeInPlaceMutation = func(_ string, operation string) error {
				if operation != kind {
					t.Fatalf("operation = %q, want %q", operation, kind)
				}
				end := int64(0)
				if kind == "write" {
					end = 8192
				}
				requirePathIntent(t, store, kind, 4096, end)
				if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, original) {
					t.Fatal("backing bytes changed before durable intent was inspected")
				}
				if _, err := jfs.Stat("reel.mov"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("in-process read fence = %v, want retry", err)
				}
				seen = true
				return nil
			}
			if kind == "write" {
				_, err = f.(io.WriterAt).WriteAt(patternedPayload(4096, 183), 4096)
			} else {
				err = f.Truncate(0)
			}
			if err != nil || !seen {
				t.Fatalf("mutation = %v, saw pre-syscall intent = %v", err, seen)
			}
			if pending, err := store.InspectOnlineMutations(); err != nil || len(pending) != 0 {
				t.Fatalf("completed mutation left intent: %+v, %v", pending, err)
			}
		})
	}
}

func TestOnlineMutationSyncFailureKeepsFileUsable(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 187))
	failed := errors.New("injected backing sync failure")
	jfs.handler.testSyncOnlineMutation = func(*os.File) error { return failed }
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(0); !errors.Is(err, failed) {
		t.Fatalf("truncate = %v, want sync error", err)
	}
	// The client has its error. The file shows what the server has now.
	if fi, err := jfs.Stat("reel.mov"); err != nil || fi.Size() != int64(len(onDisk(t, root, "reel.mov"))) {
		t.Fatalf("serving after failed sync = (%v, %v)", fi, err)
	}
	requireNoPathIntent(t, store)
	jfs.handler.testSyncOnlineMutation = nil
	if err := f.Truncate(2048); err != nil {
		t.Fatalf("the retry was refused: %v", err)
	}
}

// JuiceFS keeps the error of a write for as long as a descriptor of the file is open. So
// the next write gets another one, whoever settled the first: the write itself, or the
// uploader when the server answers again.
func TestNextWriteAfterAFailedOneHasANewDescriptor(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 3))
	dead := map[*os.File]bool{}
	fail := true
	jfs.handler.testSyncOnlineMutation = func(f *os.File) error {
		if fail || dead[f] {
			fail, dead[f] = false, true
			return syscall.EIO
		}
		return f.Sync()
	}
	write := func() error { // one WRITE of the client
		f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
		if err != nil {
			return err
		}
		_, err = f.(io.WriterAt).WriteAt([]byte("line"), 0)
		return errors.Join(err, f.Close())
	}
	if err := write(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("the write that fails: %v", err)
	}
	for f := range dead {
		untilTrue(t, "the old descriptor is closed", func() bool { _, err := f.Stat(); return errors.Is(err, os.ErrClosed) })
	}
	if err := write(); err != nil {
		t.Errorf("the next one: %v", err)
	}
}

// Another client changed the length of the file: a write that starts from the
// old length is refused each time, not only once.
func TestInPlaceWriteRefusesUnexpectedLength(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 3))
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	theirs := patternedPayload(9000, 4)
	if err := os.WriteFile(filepath.Join(root, "reel.mov"), theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := f.(io.WriterAt).WriteAt([]byte("late"), 0); err == nil {
			t.Fatal("a write over a file with an unexpected length was accepted")
		}
	}
	if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, theirs) {
		t.Fatal("the other client's bytes changed")
	}
}

func requireNoPathIntent(t *testing.T, store *metadata.Store) {
	t.Helper()
	if pending, err := store.InspectOnlineMutations(); err != nil || len(pending) != 0 {
		t.Fatalf("settled mutation left a journal row: %+v, %v", pending, err)
	}
}

func TestOnlineMutationPreSyscallErrorSettles(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	original := patternedPayload(4096, 189)
	seedFile(t, jfs, store, root, "reel.mov", original)
	failed := errors.New("injected pre-syscall failure")
	jfs.handler.testBeforeInPlaceMutation = func(_, _ string) error { return failed }
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.(io.WriterAt).WriteAt([]byte("growth"), 4096); !errors.Is(err, failed) {
		t.Fatalf("write = %v, want pre-syscall error", err)
	}
	requireNoPathIntent(t, store)
	if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, original) {
		t.Fatal("backing bytes changed despite pre-syscall error")
	}
}

func TestOnlineMutationCompletionFailureRetainsIntent(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 191))
	if _, err := store.DB().Exec(`CREATE TRIGGER fail_online_publish BEFORE UPDATE OF size ON entries BEGIN SELECT RAISE(FAIL, 'injected'); END`); err != nil {
		t.Fatal(err)
	}
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.(io.WriterAt).WriteAt([]byte("growth"), 4096); err == nil {
		t.Fatal("write acknowledged failed durable completion")
	}
	requirePathIntent(t, store, "write", 4096, 4102)
	if got := store.LookupByPath("reel.mov").Size; got != 4096 {
		t.Fatalf("failed completion published mirror size %d", got)
	}
}

func TestOnlineMutationReplacementBeforeCompletionRetainsIntent(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	original := patternedPayload(4096, 193)
	seedFile(t, jfs, store, root, "reel.mov", original)
	jfs.handler.testAfterInPlaceMutation = func(_ string, operation string) {
		if operation != "truncate" {
			t.Fatalf("operation = %q", operation)
		}
		if err := os.Rename(filepath.Join(root, "reel.mov"), filepath.Join(root, "retired.mov")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "reel.mov"), original, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(0); !errors.Is(err, metadata.ErrMirrorConflict) {
		t.Fatalf("replacement race = %v, want identity conflict", err)
	}
	requirePathIntent(t, store, "truncate", 4096, 0)
	if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, original) {
		t.Fatal("replacement bytes were changed")
	}
}

func TestOnlineMutationTruncateAfterCreateOfExistingNameUsesIntent(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 197))
	seen := false
	jfs.handler.testBeforeInPlaceMutation = func(_, operation string) error {
		if operation != "truncate" {
			t.Fatalf("operation = %q, want truncate", operation)
		}
		requirePathIntent(t, store, "truncate", 4096, 0)
		if got := len(onDisk(t, root, "reel.mov")); got != 4096 {
			t.Fatalf("existing file truncated before intent: %d", got)
		}
		seen = true
		return nil
	}
	if f, err := jfs.Create("reel.mov"); !errors.Is(err, os.ErrExist) {
		_ = closeNamespaceFile(f)
		t.Fatalf("CREATE of an existing file = %v, want EEXIST", err)
	}
	if got := len(onDisk(t, root, "reel.mov")); got != 4096 || seen {
		t.Fatalf("CREATE changed the existing file: %d bytes", got)
	}
	// What macOS does next for O_TRUNC.
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if !seen || store.LookupByPath("reel.mov").Size != 0 || len(onDisk(t, root, "reel.mov")) != 0 {
		t.Fatal("the truncate did not publish a journaled zero EOF")
	}
	if err := os.WriteFile(filepath.Join(root, "unmirrored.mov"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if f, err := jfs.Create("unmirrored.mov"); !errors.Is(err, os.ErrExist) {
		if f != nil {
			_ = f.Close()
		}
		t.Fatalf("unmirrored existing CREATE = %v, want exclusive conflict", err)
	}
	if got := string(onDisk(t, root, "unmirrored.mov")); got != "keep" {
		t.Fatalf("unmirrored backing was overwritten: %q", got)
	}
}

// A change that is on the server is done, whoever has the name of the file when the
// request closes it: the drainer, that settles the journal, or a rename that comes next.
func TestADoneChangeIsNotToldToComeLater(t *testing.T) {
	for how, change := range map[string]func(f billy.File) error{
		"write":    func(f billy.File) error { _, err := f.(io.WriterAt).WriteAt([]byte("line"), 4096); return err },
		"truncate": func(f billy.File) error { return f.Truncate(1000) },
	} {
		for who, names := range map[string][]string{"the name": {"reel.mov"}, "all places": nil} {
			t.Run(how+", somebody has "+who, func(t *testing.T) {
				jfs, store, root := newIntegrityHarness(t)
				body := patternedPayload(4096, 7)
				seedFile(t, jfs, store, root, "reel.mov", body)
				f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := change(f); err != nil {
					t.Fatal(err)
				}
				for i := 0; names == nil && i < 24 || i < len(names); i++ {
					name := fmt.Sprintf("other%d", i)
					if names != nil {
						name = names[i]
					}
					op := jfs.handler.namespace.begin([]string{name})
					if op == nil {
						t.Fatalf("%s is not free", name)
					}
					defer op.finish(nil)
				}
				if err := f.Close(); err != nil {
					t.Errorf("the request that made the change hears %v", err)
				}
				want := append(bytes.Clone(body), "line"...)
				if how == "truncate" {
					want = body[:1000]
				}
				if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, want) {
					t.Errorf("the server has %d bytes, want %d", len(got), len(want))
				}
			})
		}
	}
}

// But a change that failed is not done, and neither is a request without a change.
func TestTheEndOfAFailedChangeSaysSo(t *testing.T) {
	failed := errors.New("injected")
	for how, change := range map[string]func(f billy.File) error{
		"nothing changed": func(billy.File) error { return nil },
		"one done, one failed": func(f billy.File) error {
			w := f.(io.WriterAt)
			if _, err := w.WriteAt([]byte("line"), 0); err != nil {
				return err
			}
			f.(*writeFile).handler.testBeforeInPlaceMutation = func(_, _ string) error { return failed }
			if _, err := w.WriteAt([]byte("line"), 4); !errors.Is(err, failed) {
				return fmt.Errorf("the second write: %v", err)
			}
			return nil
		},
	} {
		t.Run(how, func(t *testing.T) {
			jfs, store, root := newIntegrityHarness(t)
			t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
			seedFile(t, jfs, store, root, "reel.mov", patternedPayload(4096, 7))
			f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := change(f); err != nil {
				t.Fatal(err)
			}
			if op := jfs.handler.namespace.begin([]string{"reel.mov"}); op != nil {
				defer op.finish(nil)
			}
			if err := f.Close(); err == nil {
				t.Error("the end of the request says that all is done")
			}
		})
	}
}
