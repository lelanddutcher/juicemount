package manager

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Mock SyncFuncs for deterministic test paths.
func runnerForeverUntilCanceled(ctx context.Context, _ string, _ RunSyncSpec, _, _ string, _ SyncOptions, _ []string, _ chan<- ProgressEvent) error {
	<-ctx.Done()
	return context.Canceled
}

func runnerErrorImmediately(_ context.Context, _ string, _ RunSyncSpec, _, _ string, _ SyncOptions, _ []string, _ chan<- ProgressEvent) error {
	return errors.New("simulated sync failure")
}

func runnerSucceedImmediately(_ context.Context, _ string, _ RunSyncSpec, _, _ string, _ SyncOptions, _ []string, _ chan<- ProgressEvent) error {
	return nil
}

func TestJobIDFormat(t *testing.T) {
	id := newJobID()
	if len(id) < 20 {
		t.Fatalf("job ID too short: %q", id)
	}
	if id[0] != 'j' {
		t.Errorf("job ID should start with 'j', got %q", id[0:1])
	}
	// Two consecutive IDs should differ (monotonic ms + random suffix)
	id2 := newJobID()
	if id == id2 {
		t.Errorf("two consecutive newJobID() returned the same value: %q", id)
	}
}

func TestJobManagerSubmitListGet(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerForeverUntilCanceled)
	defer m.StopAll()

	// Submit one job — should kick off immediately (active==nil).
	j1, err := m.Submit("/tmp/src1", "/jfs/dst1", DefaultSyncOptions(), 0, "")
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if j1.ID == "" {
		t.Errorf("job ID is empty")
	}
	if j1.Source != "/tmp/src1" || j1.Destination != "/jfs/dst1" {
		t.Errorf("source/dest not preserved: %+v", j1)
	}

	// Get by ID round-trip.
	got := m.Get(j1.ID)
	if got == nil || got.ID != j1.ID {
		t.Errorf("Get round-trip failed: %v", got)
	}

	// Submit a second job — should queue (active is the first).
	j2, _ := m.Submit("/tmp/src2", "/jfs/dst2", DefaultSyncOptions(), 0, "")
	if j2.ID == j1.ID {
		t.Errorf("two jobs got same ID")
	}

	// List should return both in insertion order.
	jobs := m.List()
	if len(jobs) != 2 {
		t.Fatalf("List returned %d jobs, want 2", len(jobs))
	}
	if jobs[0].ID != j1.ID || jobs[1].ID != j2.ID {
		t.Errorf("List order broken: got %s,%s want %s,%s",
			jobs[0].ID, jobs[1].ID, j1.ID, j2.ID)
	}
}

func TestJobManagerCancel(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerForeverUntilCanceled)

	j, _ := m.Submit("/tmp/x", "/jfs/y", DefaultSyncOptions(), 0, "")
	// Wait for the job to actually transition to Running.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if m.Get(j.ID).GetState() == JobRunning {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if m.Get(j.ID).GetState() != JobRunning {
		t.Fatalf("job did not enter Running state, got %s", m.Get(j.ID).GetState())
	}

	if !m.Cancel(j.ID) {
		t.Fatalf("Cancel returned false for running job")
	}

	// Job state should be Canceled within a short window.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m.Get(j.ID).GetState() == JobCanceled {
			if got := m.Get(j.ID).GetSnapshot().Last.UpdatedAt; got == 0 {
				t.Fatal("canceled job did not retain its terminal progress timestamp")
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("job did not reach Canceled state in 2s, last state=%s",
		m.Get(j.ID).GetState())
}

func TestJobManagerErrorPropagates(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerErrorImmediately)

	j, _ := m.Submit("/tmp/src", "/jfs/dst", DefaultSyncOptions(), 0, "")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m.Get(j.ID).GetState() == JobError {
			snap := m.Get(j.ID).GetSnapshot()
			if snap.Error == "" {
				t.Errorf("job error field empty after errored runner")
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("job did not reach Error state in 2s, got %s", m.Get(j.ID).GetState())
}

func TestJobManagerSuccessReachesDone(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerSucceedImmediately)

	j, _ := m.Submit("/tmp/src", "/jfs/dst", DefaultSyncOptions(), 0, "")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m.Get(j.ID).GetState() == JobDone {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("job did not reach Done state in 2s, got %s", m.Get(j.ID).GetState())
}

func TestJobManagerSubscribe(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerSucceedImmediately)

	j, _ := m.Submit("/tmp/src", "/jfs/dst", DefaultSyncOptions(), 0, "")
	ch, cleanup, ok := m.Subscribe(j.ID)
	if !ok {
		t.Fatalf("Subscribe returned ok=false")
	}
	defer cleanup()

	// Drain the channel until close. Time-bounded.
	deadline := time.After(3 * time.Second)
	got := 0
	for {
		select {
		case _, more := <-ch:
			if !more {
				if got == 0 {
					t.Errorf("subscribe channel closed without emitting any events")
				}
				return
			}
			got++
		case <-deadline:
			t.Errorf("subscribe channel did not close in 3s")
			return
		}
	}
}

func TestJobManagerSubscribeAfterTerminalGetsSnapshot(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerSucceedImmediately)

	j, _ := m.Submit("/tmp/src", "/jfs/dst", DefaultSyncOptions(), 0, "")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && m.Get(j.ID).GetState() != JobDone {
		time.Sleep(time.Millisecond)
	}
	if got := m.Get(j.ID).GetState(); got != JobDone {
		t.Fatalf("job did not reach Done before late subscribe: %s", got)
	}

	ch, cleanup, ok := m.Subscribe(j.ID)
	if !ok {
		t.Fatal("Subscribe returned ok=false")
	}
	defer cleanup()
	ev, more := <-ch
	if !more {
		t.Fatal("terminal subscription closed before its snapshot")
	}
	if ev.UpdatedAt == 0 {
		t.Fatal("terminal subscription snapshot has no timestamp")
	}
	if _, more := <-ch; more {
		t.Fatal("terminal subscription stayed open after its snapshot")
	}
	if got := m.Get(j.ID).GetSnapshot().Last.UpdatedAt; got == 0 {
		t.Fatal("completed job did not retain its terminal progress timestamp")
	}
}

func TestJobManagerStopAll(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetRunner(runnerForeverUntilCanceled)

	_, _ = m.Submit("/tmp/a", "/jfs/a", DefaultSyncOptions(), 0, "")
	_, _ = m.Submit("/tmp/b", "/jfs/b", DefaultSyncOptions(), 0, "")
	time.Sleep(100 * time.Millisecond)

	m.StopAll()

	// All jobs should be Canceled within a short window.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		all := m.List()
		allCanceled := true
		for _, j := range all {
			s := j.GetState()
			if s != JobCanceled && s != JobDone && s != JobError {
				allCanceled = false
				break
			}
		}
		if allCanceled {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, j := range m.List() {
		t.Errorf("job %s in state %s after StopAll", j.ID, j.GetState())
	}
}

func TestJobManagerGetMissing(t *testing.T) {
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	if got := m.Get("nope"); got != nil {
		t.Errorf("Get for missing ID should return nil, got %v", got)
	}
	if m.Cancel("nope") {
		t.Errorf("Cancel for missing ID should return false")
	}
	if _, _, ok := m.Subscribe("nope"); ok {
		t.Errorf("Subscribe for missing ID should return ok=false")
	}
}

func TestSetStateFileIdempotent(t *testing.T) {
	// Guards against the rename-era regression: a defensive second
	// SetStateFile call MUST NOT re-read the on-disk snapshot, or
	// jobs submitted between the two calls would be clobbered by
	// the stale serialized state.
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte(`{"schema_version":1,"jobs":{"j1":{"id":"j1","source":"/s","destination":"/d","state":"done","created_at":1}},"order":["j1"]}`), 0o600); err != nil {
		t.Fatalf("write seed state: %v", err)
	}

	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	// Submit below starts a runner goroutine that persists its terminal state.
	// Drain it before TempDir's cleanup removes the state directory; otherwise
	// the final atomic .tmp write can race RemoveAll and make the suite flaky.
	t.Cleanup(func() {
		m.StopAll()
		deadline := time.Now().Add(2 * time.Second)
		for {
			m.mu.RLock()
			idle := m.active == nil
			m.mu.RUnlock()
			if idle {
				return
			}
			if time.Now().After(deadline) {
				t.Error("job manager did not become idle before TempDir cleanup")
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	m.SetStateFile(path)
	if got := m.Get("j1"); got == nil {
		t.Fatalf("first SetStateFile didn't load seed job")
	}

	// Add a NEW job in-memory that doesn't exist on disk yet.
	live, err := m.Submit("/new-src", "/new-dst", DefaultSyncOptions(), 0, "")
	if err != nil {
		t.Fatalf("Submit live job: %v", err)
	}

	// Truncate the state file on disk (simulate stale snapshot) then
	// call SetStateFile again. If the guard is broken, the live job
	// would disappear from m.jobs.
	if err := os.WriteFile(path, []byte(`{"schema_version":1,"jobs":{},"order":[]}`), 0o600); err != nil {
		t.Fatalf("truncate state: %v", err)
	}
	m.SetStateFile(path)

	if got := m.Get(live.ID); got == nil {
		t.Errorf("second SetStateFile clobbered live job %s (idempotency guard regressed)", live.ID)
	}
	if got := m.Get("j1"); got == nil {
		t.Errorf("second SetStateFile dropped originally-loaded job j1")
	}
}

func TestMergeProgress(t *testing.T) {
	// Locks in the merge semantic: monotonic max for counters; latest
	// non-zero for Current/ETA/BPS/UpdatedAt. Prevents the regex
	// parser's Bytes=0 final flush from clobbering the metrics
	// poller's accurate Bytes total at end-of-job.
	prev := ProgressEvent{Files: 1000, Bytes: 500_000_000, Current: "old.mov", ETASec: 60, UpdatedAt: 100}

	t.Run("regex-final-flush does not clobber metrics bytes", func(t *testing.T) {
		flush := ProgressEvent{Files: 1234, Bytes: 0, UpdatedAt: 200}
		got := mergeProgress(prev, flush)
		if got.Files != 1234 {
			t.Errorf("Files: got %d want 1234", got.Files)
		}
		if got.Bytes != 500_000_000 {
			t.Errorf("Bytes clobbered: got %d want 500000000", got.Bytes)
		}
		if got.UpdatedAt != 200 {
			t.Errorf("UpdatedAt: got %d want 200", got.UpdatedAt)
		}
	})

	t.Run("monotonic max on counters", func(t *testing.T) {
		next := ProgressEvent{Files: 999, Bytes: 600_000_000, Errors: 5, UpdatedAt: 200}
		got := mergeProgress(prev, next)
		if got.Files != 1000 {
			t.Errorf("Files should stay max: got %d want 1000", got.Files)
		}
		if got.Bytes != 600_000_000 {
			t.Errorf("Bytes should advance: got %d", got.Bytes)
		}
		if got.Errors != 5 {
			t.Errorf("Errors should advance: got %d", got.Errors)
		}
	})

	t.Run("empty Current preserves previous", func(t *testing.T) {
		next := ProgressEvent{Current: "", UpdatedAt: 200}
		got := mergeProgress(prev, next)
		if got.Current != "old.mov" {
			t.Errorf("Current cleared: got %q want %q", got.Current, "old.mov")
		}
	})

	t.Run("new Current replaces previous", func(t *testing.T) {
		next := ProgressEvent{Current: "new.mov", UpdatedAt: 200}
		got := mergeProgress(prev, next)
		if got.Current != "new.mov" {
			t.Errorf("Current: got %q want %q", got.Current, "new.mov")
		}
	})
}

// state.json is written atomically with owner-only permissions: the final
// file is 0600 and no temp file is left behind.
func TestSaveStateAtomic0600(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetStateFile(path)
	m.SaveState()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("state.json mode = %v, want 0600", fi.Mode().Perm())
	}
	ents, _ := os.ReadDir(dir)
	if len(ents) != 1 {
		t.Errorf("leftover files after save: %v", ents)
	}
	// Overwriting keeps it 0600 even when a looser file was there before.
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	m.SaveState()
	if fi, _ = os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("after rewrite mode = %v, want 0600", fi.Mode().Perm())
	}
}

// A damaged state.json is copied aside (0600) before the first save replaces
// it, the load says so loudly, and the Overview warning carries the path.
func TestCorruptStateFileIsPreserved(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	// A truncated write: the schedules it held would be lost on the next save.
	damaged := `{"schema_version":2,"jobs":{},"order":[],"maintenance_schedules":[{"kind":"gc","cron":"0 3 * * 0","enabled":true}`
	if err := os.WriteFile(path, []byte(damaged), 0o644); err != nil {
		t.Fatal(err)
	}
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetStateFile(path)

	w := m.StateWarning()
	if w == "" || !strings.Contains(w, "not valid JSON") || !strings.Contains(w, "state.json.corrupt.") {
		t.Fatalf("StateWarning = %q", w)
	}
	matches, _ := filepath.Glob(path + ".corrupt.*")
	if len(matches) != 1 {
		t.Fatalf("corrupt copies = %v", matches)
	}
	got, err := os.ReadFile(matches[0])
	if err != nil || string(got) != damaged {
		t.Fatalf("copy differs from the damaged file: %q err=%v", got, err)
	}
	if fi, _ := os.Stat(matches[0]); fi.Mode().Perm() != 0o600 {
		t.Errorf("corrupt copy mode = %v, want 0600", fi.Mode().Perm())
	}
	// A save (a background tick, a job) must NOT replace the damaged file:
	// it stays byte for byte until an operator repairs it.
	m.SaveState()
	if cur, _ := os.ReadFile(path); string(cur) != damaged {
		t.Fatalf("SaveState replaced the damaged state.json: %q", cur)
	}
	if m.StateWarning() == "" {
		t.Error("warning cleared by a save")
	}
	// After an operator repairs the file and restarts, it loads and saves.
	if err := os.WriteFile(path, []byte(`{"schema_version":2,"jobs":{},"order":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	m2 := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m2.SetStateFile(path)
	if m2.StateWarning() != "" {
		t.Errorf("a repaired file warned: %q", m2.StateWarning())
	}
	m2.SaveState()
	if got, _ := os.ReadFile(matches[0]); string(got) != damaged {
		t.Error("the corrupt copy was changed by a later save")
	}
}

// An unreadable state.json (not "missing") gets the same protection as a
// corrupt one: a warning, and no save over it.
func TestUnreadableStateFileIsNotOverwritten(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.Mkdir(path, 0o700); err != nil { // read fails with EISDIR
		t.Fatal(err)
	}
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetStateFile(path)
	if w := m.StateWarning(); !strings.Contains(w, "could not be read") {
		t.Fatalf("StateWarning = %q", w)
	}
	m.SaveState()
	if fi, err := os.Stat(path); err != nil || !fi.IsDir() {
		t.Fatalf("SaveState replaced the unreadable state path: %v %v", fi, err)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Errorf("stray files after a blocked save: %v", ents)
	}
}

// A missing state.json is a fresh install, not an error.
func TestMissingStateFileIsFine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetStateFile(path)
	if m.StateWarning() != "" {
		t.Fatalf("fresh install warned: %q", m.StateWarning())
	}
	m.SaveState()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("fresh install did not save: %v", err)
	}
}

// With a damaged state.json the default weekly compact must stay off (it
// would run, record itself and, were saves allowed, replace the file), and
// the damaged file stays as it was.
func TestDamagedStateKeepsDefaultCompactOff(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := Register(http.NewServeMux(), "", Config{JuiceFSBin: "/dev/null", FUSEMount: "/mnt/juicefs", DestMount: "/jfs", StateFile: path, AdminKey: destTestAdminKey})
	t.Cleanup(mgr.StopAll)
	ms, ok := mgr.maintenanceSchedules.(*maintenanceScheduler)
	if !ok || ms == nil {
		t.Fatal("maintenance scheduler not wired")
	}
	for _, info := range ms.list() {
		if info.Enabled {
			t.Errorf("%s is on by default although state.json is damaged", info.Kind)
		}
	}
	mgr.SaveState()
	if got, _ := os.ReadFile(path); string(got) != "{broken" {
		t.Errorf("damaged state.json replaced: %q", got)
	}
	if m, _ := filepath.Glob(path + ".corrupt.*"); len(m) != 1 {
		t.Errorf("quarantined copies = %v", m)
	}

	// Control: a healthy state file keeps the default on.
	good := filepath.Join(dir, "good", "state.json")
	mgr2 := Register(http.NewServeMux(), "", Config{JuiceFSBin: "/dev/null", FUSEMount: "/mnt/juicefs", DestMount: "/jfs", StateFile: good, AdminKey: destTestAdminKey})
	t.Cleanup(mgr2.StopAll)
	ms2 := mgr2.maintenanceSchedules.(*maintenanceScheduler)
	on := false
	for _, info := range ms2.list() {
		on = on || info.Enabled
	}
	if !on {
		t.Error("default compact-meta not on with a healthy (new) state file")
	}
}

// When no copy of a damaged file can be made, the file is never replaced.
func TestCorruptStateFileNotOverwrittenWithoutCopy(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("directory permissions do not stop root")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	m := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	m.SetStateFile(path)
	if !strings.Contains(m.StateWarning(), "could not be copied aside") {
		t.Fatalf("StateWarning = %q", m.StateWarning())
	}
	os.Chmod(dir, 0o700)
	m.SaveState()
	if got, _ := os.ReadFile(path); string(got) != "{broken" {
		t.Errorf("damaged state file was overwritten: %q", got)
	}
}
