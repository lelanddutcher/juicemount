package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

type recordingNFSLogger struct {
	nfslib.DefaultLogger
	mu     sync.Mutex
	errors []string
	warns  []string
	infos  []string
}

func (l *recordingNFSLogger) Error(args ...interface{}) {
	l.mu.Lock()
	l.errors = append(l.errors, fmt.Sprint(args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	l.errors = append(l.errors, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) Warn(args ...interface{}) {
	l.mu.Lock()
	l.warns = append(l.warns, fmt.Sprint(args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) Info(args ...interface{}) {
	l.mu.Lock()
	l.infos = append(l.infos, fmt.Sprint(args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) Infof(format string, args ...interface{}) {
	l.mu.Lock()
	l.infos = append(l.infos, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *recordingNFSLogger) snapshot() (errs, warns, infos []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errors...), append([]string(nil), l.warns...), append([]string(nil), l.infos...)
}

func assertBusyRetryableNotWedged(t *testing.T, label string, err error, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got nil error, want retryable busy error", label)
	}
	if !errors.Is(err, errFUSETimeout) {
		t.Fatalf("%s: errors.Is(err, errFUSETimeout) = false for %v (must still map to JUKEBOX)", label, err)
	}
	if strings.Contains(strings.ToLower(err.Error()), "mount wedged") {
		t.Fatalf("%s: busy error misleadingly says %q", label, err.Error())
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("%s: error %q does not contain %q", label, err.Error(), wantSubstr)
	}
}

// SAVE-90: busy-name refusals on CREATE/REMOVE and other namespace operations must
// still map to retryable JUKEBOX (errors.Is(err, errFUSETimeout)) while carrying
// a clear busy-name reason instead of ErrFUSETimeout's "mount wedged" string.
func TestBusyNameRefusalDoesNotSayMountWedged(t *testing.T) {
	t.Run("active_create", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		op := jfs.handler.namespace.begin([]string{"busy-create.txt"})
		if op == nil {
			t.Fatal("setup: failed to hold busy-create.txt")
		}
		defer op.finish(nil)

		_, err := jfs.CreateMode("busy-create.txt", nfslib.CreateHow{Mode: nfslib.CreateGuarded})
		assertBusyRetryableNotWedged(t, "CreateMode on busy name", err, "busy-create.txt")
	})

	t.Run("active_remove", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		saved(t, jfs, "busy-remove.txt", "hello")
		op := jfs.handler.namespace.begin([]string{"busy-remove.txt"})
		if op == nil {
			t.Fatal("setup: failed to hold busy-remove.txt")
		}
		defer op.finish(nil)

		err := jfs.Remove("busy-remove.txt")
		assertBusyRetryableNotWedged(t, "Remove on busy name", err, "busy-remove.txt")
	})

	t.Run("settling_failed_op", func(t *testing.T) {
		c := &namespaceCoordinator{}
		op := c.begin([]string{"settling.txt"})
		op.poison = true
		op.settle = func() error { return errors.New("still checking") }
		op.finish(nil)
		t.Cleanup(func() { c.stop(0) })

		err := c.refusal("settling.txt")
		assertBusyRetryableNotWedged(t, "refusal on settling name", err, "settle")
	})

	t.Run("active_cap", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		ops := make([]*namespaceOperation, 0, 24)
		for i := range 24 {
			op := jfs.handler.namespace.begin([]string{fmt.Sprintf("slot-%02d.txt", i)})
			if op == nil {
				t.Fatalf("setup: failed to hold slot %d", i)
			}
			ops = append(ops, op)
		}
		defer func() {
			for _, op := range ops {
				op.finish(nil)
			}
		}()

		_, err := jfs.CreateMode("overcap.txt", nfslib.CreateHow{Mode: nfslib.CreateGuarded})
		assertBusyRetryableNotWedged(t, "CreateMode past active cap", err, "in flight")
	})

	t.Run("stopping", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		jfs.handler.namespace.stop(time.Second)
		err := jfs.handler.namespace.refusal("stopping.txt")
		assertBusyRetryableNotWedged(t, "refusal while stopping", err, "stopping")

		<-jfs.handler.edits.stop()
		editErr := jfs.handler.EditFile([]string{"stopping.txt"}, 1<<20, add("x"))
		assertBusyRetryableNotWedged(t, "EditFile while stopping", editErr, "stopping")
	})

	t.Run("worker_deadline_preserves_mount_wedged", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "40")
		release := make(chan struct{})
		jfs.handler.namespace.phase = func(phase, name string) {
			if name == "wedged-create.txt" {
				<-release
			}
		}
		t.Cleanup(func() { close(release) })

		_, err := jfs.CreateMode("wedged-create.txt", nfslib.CreateHow{Mode: nfslib.CreateGuarded})
		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("wedged worker deadline err = %v, want errFUSETimeout", err)
		}
		if errors.Is(err, nfslib.ErrNameBusy) {
			t.Fatalf("wedged worker deadline must NOT match ErrNameBusy (got %v)", err)
		}
		if !strings.Contains(strings.ToLower(err.Error()), "mount wedged") {
			t.Fatalf("wedged worker deadline error %q lost 'mount wedged' signal", err.Error())
		}
	})
}

// SAVE-90 review regression: a genuinely hung/wedged worker on CREATE with zero
// name contention must STILL log ERROR ... "mount wedged" over NFS (never
// downgraded to INFO "deferred (busy)").
func TestWedgedMountWorkerDeadlineStillLogsMountWedgedError(t *testing.T) {
	a := startOfflineDirectApp(t)
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "40")

	release := make(chan struct{})
	a.srv.Handler().namespace.phase = func(phase, name string) {
		if name == "wedged-nfs.txt" {
			<-release
		}
	}
	t.Cleanup(func() { close(release) })

	rec := &recordingNFSLogger{}
	rec.SetLevel(nfslib.InfoLevel)
	nfslib.SetLogger(rec)
	t.Cleanup(func() { nfslib.SetLogger(nil) })

	rootDir := a.c.dir("/wedged-nfs.txt")
	r, err := a.c.v.Call(&struct {
		rpc.Header
		Dir                                    []byte
		Name                                   string
		How, SetMode, Mode, UID, GID, Size, At uint32
		Mt                                     uint32
	}{hdr(nfsc.NFSProc3Create), rootDir, "wedged-nfs.txt", 1, 1, 0o644, 0, 0, 0, 0, 0})
	if err != nil {
		t.Fatalf("CREATE RPC failed: %v", err)
	}
	st, err := xdr.ReadUint32(r)
	if err != nil {
		t.Fatalf("CREATE status read failed: %v", err)
	}
	if st != stJukebox {
		t.Fatalf("wedged CREATE returned status %d, want NFS3ERR_JUKEBOX (%d)", st, stJukebox)
	}

	errs, _, infos := rec.snapshot()
	var sawWedgedErr bool
	for _, line := range errs {
		if strings.Contains(line, "wedged-nfs.txt") && strings.Contains(strings.ToLower(line), "mount wedged") {
			sawWedgedErr = true
		}
	}
	if !sawWedgedErr {
		t.Errorf("genuinely wedged CREATE did not emit ERROR 'mount wedged'; errors=%q infos=%q", errs, infos)
	}
	for _, line := range infos {
		if strings.Contains(line, "wedged-nfs.txt") && strings.Contains(line, "busy") {
			t.Errorf("genuinely wedged CREATE was misclassified as INFO busy: %q", line)
		}
	}
}

// SAVE-90: over NFSv3, a CREATE or REMOVE hitting a busy name must still return
// NFS3ERR_JUKEBOX, and must NOT emit an ERROR "mount wedged" log line.
func TestBusyCreateAndRemoveLogCleanlyOverNFS(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.onServer("/victim.txt", []byte("data"))
	a.known("victim.txt")

	rec := &recordingNFSLogger{}
	rec.SetLevel(nfslib.InfoLevel)
	nfslib.SetLogger(rec)
	t.Cleanup(func() { nfslib.SetLogger(nil) })

	callOnce := func(args any) uint32 {
		t.Helper()
		r, err := a.c.v.Call(args)
		if err != nil {
			t.Fatalf("RPC call failed: %v", err)
		}
		st, err := xdr.ReadUint32(r)
		if err != nil {
			t.Fatalf("RPC status read failed: %v", err)
		}
		return st
	}

	rootDir := a.c.dir("/busy-new.txt")
	createOp := a.srv.Handler().namespace.begin([]string{"busy-new.txt"})
	if createOp == nil {
		t.Fatal("setup: failed to hold busy-new.txt")
	}
	createStatus := callOnce(&struct {
		rpc.Header
		Dir                                    []byte
		Name                                   string
		How, SetMode, Mode, UID, GID, Size, At uint32
		Mt                                     uint32
	}{hdr(nfsc.NFSProc3Create), rootDir, "busy-new.txt", 1, 1, 0o644, 0, 0, 0, 0, 0})
	createOp.finish(nil)
	if createStatus != stJukebox {
		t.Fatalf("NFS CREATE on busy name returned status %d, want NFS3ERR_JUKEBOX (%d)", createStatus, stJukebox)
	}

	removeOp := a.srv.Handler().namespace.begin([]string{"victim.txt"})
	if removeOp == nil {
		t.Fatal("setup: failed to hold victim.txt")
	}
	removeStatus := callOnce(&struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3Remove), rootDir, "victim.txt"})
	removeOp.finish(nil)
	if removeStatus != stJukebox {
		t.Fatalf("NFS REMOVE on busy name returned status %d, want NFS3ERR_JUKEBOX (%d)", removeStatus, stJukebox)
	}

	errs, _, infos := rec.snapshot()
	for _, line := range errs {
		if strings.Contains(line, "busy-new.txt") || strings.Contains(line, "victim.txt") || strings.Contains(strings.ToLower(line), "mount wedged") {
			t.Errorf("unexpected ERROR log on busy CREATE/REMOVE: %q", line)
		}
	}
	var sawCreateBusy, sawRemoveBusy bool
	for _, line := range infos {
		if strings.Contains(line, "busy-new.txt") && strings.Contains(line, "busy") && !strings.Contains(strings.ToLower(line), "mount wedged") {
			sawCreateBusy = true
		}
		if strings.Contains(line, "victim.txt") && strings.Contains(line, "busy") && !strings.Contains(strings.ToLower(line), "mount wedged") {
			sawRemoveBusy = true
		}
	}
	if !sawCreateBusy {
		t.Errorf("expected INFO busy-name log for CREATE busy-new.txt; infos=%q", infos)
	}
	if !sawRemoveBusy {
		t.Errorf("expected INFO busy-name log for REMOVE victim.txt; infos=%q", infos)
	}
}

// SAVE-90: when .jm-*.tmp cleanup fails because the name is busy past the ~1s
// synchronous drop window, EditFile must hand off cleanup so the temporary file
// and its edit mark are automatically removed once the busy name frees.
func TestEditFileTempRemovedWhenBusyNameFrees(t *testing.T) {
	t.Run("same_folder", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		h := jfs.handler
		if err := jfs.MkdirAll("dir", 0o755); err != nil {
			t.Fatal(err)
		}
		saved(t, jfs, "dir/a.json", "old ")

		defer func() { beforeEditRename = func(_, _ string) {} }()
		var (
			once   sync.Once
			tmp    string
			holdOp *namespaceOperation
		)
		beforeEditRename = func(_, at string) {
			once.Do(func() {
				tmp = at
				// Remove the target so replaceBy returns errLookAgain and EditFile exits
				// with os.ErrNotExist after running e.drop(tmp, number).
				if err := jfs.Remove("dir/a.json"); err != nil {
					t.Errorf("setup remove target: %v", err)
				}
				holdOp = h.namespace.begin([]string{at})
				if holdOp == nil {
					t.Errorf("setup hold %s failed", at)
				}
			})
		}

		err := h.EditFile([]string{"dir/a.json"}, 1<<20, add("new"))
		if !errors.Is(err, os.ErrNotExist) {
			if holdOp != nil {
				holdOp.finish(nil)
			}
			t.Fatalf("EditFile = %v, want os.ErrNotExist", err)
		}
		if tmp == "" || holdOp == nil {
			t.Fatal("setup: beforeEditRename did not capture temp file")
		}

		// While the name is still held, the temporary file and its edit mark must remain
		// protected (never unmarked prematurely so it cannot be uploaded as a user save).
		if _, statErr := jfs.Stat(tmp); statErr == nil {
			// Expected either busy or present; edit mark must still exist.
		}
		if marks, merr := h.store.MetaUnder(editMark); merr != nil || len(marks) != 1 {
			holdOp.finish(nil)
			t.Fatalf("while busy, edit mark must stay intact: marks=%v err=%v", marks, merr)
		}

		// Release the busy name: background retry must promptly remove .jm-*.tmp and clear its mark.
		holdOp.finish(nil)
		waitFor(t, 5*time.Second, func() bool {
			_, statErr := jfs.Stat(tmp)
			marks, merr := h.store.MetaUnder(editMark)
			return errors.Is(statErr, os.ErrNotExist) && merr == nil && len(marks) == 0
		})
		noTemporaries(t, jfs, "dir")
	})

	t.Run("folder_renamed_while_busy", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		h := jfs.handler
		if err := jfs.MkdirAll("dir", 0o755); err != nil {
			t.Fatal(err)
		}
		saved(t, jfs, "dir/a.json", "old ")

		defer func() { beforeEditRename = func(_, _ string) {} }()
		var (
			once    sync.Once
			movedTo string
			holdOp  *namespaceOperation
		)
		beforeEditRename = func(_, at string) {
			once.Do(func() {
				if err := jfs.Rename("dir", "dir2"); err != nil {
					t.Errorf("setup rename folder: %v", err)
					return
				}
				movedTo = path.Join("dir2", path.Base(at))
				holdOp = h.namespace.begin([]string{movedTo})
				if holdOp == nil {
					t.Errorf("setup hold %s failed", movedTo)
				}
			})
		}

		err := h.EditFile([]string{"dir/a.json"}, 1<<20, add("new"))
		if !errors.Is(err, os.ErrNotExist) {
			if holdOp != nil {
				holdOp.finish(nil)
			}
			t.Fatalf("EditFile = %v, want os.ErrNotExist", err)
		}
		if movedTo == "" || holdOp == nil {
			t.Fatal("setup: beforeEditRename did not run")
		}

		holdOp.finish(nil)
		waitFor(t, 5*time.Second, func() bool {
			_, statErr := jfs.Stat(movedTo)
			marks, merr := h.store.MetaUnder(editMark)
			return errors.Is(statErr, os.ErrNotExist) && merr == nil && len(marks) == 0
		})
		noTemporaries(t, jfs, "dir2")
	})

	t.Run("stop_cancels_retry_promptly", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		h := jfs.handler
		if err := jfs.MkdirAll("dir", 0o755); err != nil {
			t.Fatal(err)
		}
		saved(t, jfs, "dir/a.json", "old ")

		defer func() { beforeEditRename = func(_, _ string) {} }()
		var (
			once   sync.Once
			holdOp *namespaceOperation
		)
		beforeEditRename = func(_, at string) {
			once.Do(func() {
				_ = jfs.Remove("dir/a.json")
				holdOp = h.namespace.begin([]string{at})
			})
		}

		err := h.EditFile([]string{"dir/a.json"}, 1<<20, add("new"))
		if !errors.Is(err, os.ErrNotExist) {
			if holdOp != nil {
				holdOp.finish(nil)
			}
			t.Fatalf("EditFile = %v, want os.ErrNotExist", err)
		}
		if holdOp == nil {
			t.Fatal("setup: holdOp nil")
		}

		start := time.Now()
		select {
		case <-h.edits.stop():
		case <-time.After(2 * time.Second):
			holdOp.finish(nil)
			t.Fatal("h.edits.stop() hung waiting for background temp-file drop retry")
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("h.edits.stop() took %v, want prompt exit", elapsed)
		}
		// Mark stays intact so endCutEdits cleans it up on next start.
		if marks, merr := h.store.MetaUnder(editMark); merr != nil || len(marks) != 1 {
			t.Errorf("after stop before removal, edit mark should remain for next start: marks=%v err=%v", marks, merr)
		}
		holdOp.finish(nil)
	})

	t.Run("permanent_error_does_not_leak_retry_goroutine", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		h := jfs.handler
		// Isolate from process-global pin.OfflineEnded() set by earlier offline tests
		// in the same package run so op.failedAt = now - 2*settleGrace is not masked
		// by a recent linkBack grace window.
		h.namespace.linkBack = func() time.Time { return time.Time{} }
		if err := jfs.MkdirAll("dir", 0o755); err != nil {
			t.Fatal(err)
		}
		saved(t, jfs, "dir/a.json", "old ")

		defer func() { beforeEditRename = func(_, _ string) {} }()
		var (
			once     sync.Once
			poisonOp *namespaceOperation
		)
		beforeEditRename = func(_, at string) {
			once.Do(func() {
				_ = jfs.Remove("dir/a.json")
				// Poison `at` with a failed op past settleGrace whose settle keeps
				// failing, so Remove returns permanent syscall.EIO instead of ErrNameBusy.
				op := h.namespace.begin([]string{at})
				if op == nil {
					t.Errorf("setup hold %s failed", at)
					return
				}
				poisonOp = op
				op.poison = true
				op.settle = func() error { return errors.New("volume unreachable") }
				op.failedAt = time.Now().Add(-2 * settleGrace)
				op.finish(nil)
			})
		}
		t.Cleanup(func() {
			if poisonOp != nil {
				h.namespace.mu.Lock()
				delete(h.namespace.active, poisonOp)
				h.namespace.signalLocked()
				h.namespace.mu.Unlock()
			}
		})

		start := time.Now()
		err := h.EditFile([]string{"dir/a.json"}, 1<<20, add("new"))
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("EditFile = %v, want syscall.EIO", err)
		}
		// Permanent error must give up promptly (no 1s sync loop, no background goroutine).
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Errorf("EditFile on permanent EIO took %v, expected immediate give-up", elapsed)
		}
		if marks, merr := h.store.MetaUnder(editMark); merr != nil || len(marks) != 1 {
			t.Errorf("edit mark must stay intact for boot recovery: marks=%v err=%v", marks, merr)
		}
		// Verify no background retry goroutine is running (busy WaitGroup is at 0).
		done := make(chan struct{})
		go func() { h.edits.busy.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
			t.Fatal("permanent Remove error leaked a background retryDropEdit goroutine")
		}
	})

	t.Run("non_held_busy_does_not_spin_on_unrelated_changes", func(t *testing.T) {
		jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
		h := jfs.handler
		changed, quit := h.namespace.changes()
		stopCh := h.edits.stopped()

		// Fire a rapid burst of unrelated namespace changes while target cur is NOT held.
		burstDone := make(chan struct{})
		go func() {
			defer close(burstDone)
			for i := range 20 {
				if op := h.namespace.begin([]string{fmt.Sprintf("unrelated-%d", i)}); op != nil {
					op.finish(nil)
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		defer func() { <-burstDone }()

		pause := 120 * time.Millisecond
		start := time.Now()
		ok := h.waitEditDropRetry("dir/.jm-notheld.tmp", busyNamespace{msg: "nfs: too many name changes in flight"}, changed, quit, stopCh, &pause)
		elapsed := time.Since(start)
		if !ok {
			t.Fatal("waitEditDropRetry returned false while server running")
		}
		if elapsed < 90*time.Millisecond {
			t.Fatalf("waitEditDropRetry returned after %v on unrelated namespace churn when cur was not held (busy-spin)", elapsed)
		}
		if pause <= 120*time.Millisecond {
			t.Fatalf("expected exponential backoff on non-held busy wait, pause=%v", pause)
		}
	})
}
