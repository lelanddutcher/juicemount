package manager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func waitUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out: %s", what)
}

// backupStore is a job manager with a schedule "nightly" and the given runner.
func backupStore(t *testing.T, state string, run SyncFunc) (*JobManager, *scheduleStoreImpl) {
	t.Helper()
	m := NewJobManager("juicefs", RunSyncSpec{Mode: ModeStandalone, MetaURL: "redis://x:1/1", VolName: "zpool"})
	m.SetRunner(run)
	m.SetStateFile(state)
	// The last job writes the state file once more after it ended: let it
	// finish before the test's folder goes away.
	t.Cleanup(func() {
		m.StopAll()
		waitUntil(t, "no job runs", func() bool {
			m.mu.RLock()
			defer m.mu.RUnlock()
			return m.active == nil
		})
	})
	dests, err := newDestinationStore("test-admin-key-please-do-not-use-prod")
	if err != nil {
		t.Fatal(err)
	}
	m.SetDestinations(dests)
	s := newScheduleStore(m, dests, "")
	s.SetOnChange(m.SaveState)
	m.SetSchedules(s)
	if !dests.exists("off") {
		if err := dests.upsert(Destination{Name: "off", Kind: "s3", Config: map[string]string{
			"endpoint": "https://s3.example.com", "bucket": "films", "access_key": "ak", "secret_key": "sk-value"}}, false); err != nil {
			t.Fatal(err)
		}
		m.SaveState()
	}
	if len(s.list()) == 0 {
		if err := s.upsert(Schedule{Name: "nightly", Source: SourceSpec{Path: "/jfs/a", Direction: DirectionOut},
			Destination: DestinationRef{Name: "off"}, Cron: "0 2 * * *"}, false); err != nil {
			t.Fatal(err)
		}
	}
	return m, s
}

func TestScheduleHistoryGetsTheRealEndState(t *testing.T) {
	result := make(chan error)
	m, s := backupStore(t, filepath.Join(t.TempDir(), "state.json"),
		func(ctx context.Context, _ string, _ RunSyncSpec, _, _ string, opts SyncOptions, _ []string, p chan<- ProgressEvent) error {
			if !opts.backup {
				t.Error("a scheduled run is not marked as a backup")
			}
			select {
			case err := <-result:
				if err == nil {
					p <- ProgressEvent{MetadataDump: "dump-x", SkippedLinks: 2}
				}
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	row := func() scheduleHistoryRow { return s.list()[0].History[0] }
	ended := func() bool { return row().State != "running" }

	s.fire("nightly")
	if row().State != "running" {
		t.Fatalf("state = %q while the job runs", row().State)
	}
	result <- nil
	waitUntil(t, "done", ended)
	if h := row(); h.State != "done" || h.FinishedAt == 0 || h.MetadataDump != "dump-x" || h.SkippedLinks != 2 || s.list()[0].LastSuccess != h.FinishedAt {
		t.Fatalf("row = %+v, last success %d", h, s.list()[0].LastSuccess)
	}
	good := s.list()[0].LastSuccess

	if _, err := s.runNow("nightly"); err != nil {
		t.Fatal(err)
	}
	result <- errors.New("juicefs sync exited: exit status 1 — last stderr:\n2026/01/01 juicefs[7] <INFO>: x\n2026/01/01 juicefs[7] <FATAL>: list s3: 403 Forbidden")
	waitUntil(t, "failed", ended)
	if h := row(); h.State != "error" || h.Error != "login or access refused: juicefs sync exited: exit status 1: list s3: 403 Forbidden" {
		t.Fatalf("row = %+v", h)
	}
	if s.list()[0].LastSuccess != good {
		t.Fatal("a failed run moved the last success")
	}

	// A dry run copies nothing: it is no good backup.
	s.mu.Lock()
	s.rows[0].Options.DryRun = true
	s.mu.Unlock()
	time.Sleep(2 * time.Millisecond) // a later finish time than the good run
	if _, err := s.runNow("nightly"); err != nil {
		t.Fatal(err)
	}
	result <- nil
	waitUntil(t, "dry run done", ended)
	if s.list()[0].LastSuccess != good {
		t.Fatal("a dry run moved the last success")
	}

	id, _ := s.runNow("nightly")
	m.Cancel(id)
	if h := row(); h.State != "canceled" || h.Error != "" {
		t.Fatalf("stopped by the user: %+v", h)
	}
}

// An hourly schedule whose copy takes a day: one run copies, one waits.
func TestScheduleQueuesOneRun(t *testing.T) {
	m, s := backupStore(t, filepath.Join(t.TempDir(), "state.json"),
		func(ctx context.Context, _ string, _ RunSyncSpec, _, _ string, _ SyncOptions, _ []string, _ chan<- ProgressEvent) error {
			<-ctx.Done()
			return ctx.Err()
		})
	s.fire("nightly")
	waitUntil(t, "the first run copies", func() bool { return m.List()[0].GetState() == JobRunning })
	for i := 0; i < 5; i++ {
		s.fire("nightly")
	}
	if n, h := len(m.List()), len(s.list()[0].History); n != 2 || h != 2 {
		t.Fatalf("%d jobs, %d history rows, want 2 and 2", n, h)
	}
	m.Cancel(m.List()[1].ID) // the waiting one
	s.fire("nightly")
	if n := len(m.List()); n != 3 {
		t.Fatalf("%d jobs after the waiting one was stopped, want 3", n)
	}
}

// A backup that finished while the clock ran a year ahead must not silence
// the overdue warning for a year.
func TestLastSuccessInTheFuture(t *testing.T) {
	m, s := backupStore(t, filepath.Join(t.TempDir(), "state.json"),
		func(context.Context, string, RunSyncSpec, string, string, SyncOptions, []string, chan<- ProgressEvent) error {
			return nil
		})
	now := time.Now()
	ahead := now.AddDate(1, 0, 0).UnixMilli()
	s.mu.Lock()
	s.rows[0].LastSuccess = ahead
	s.rows[0].History = []scheduleHistoryRow{{JobID: "old", State: "done", FinishedAt: ahead}}
	s.mu.Unlock()
	if w := s.warnings(now); len(w) != 1 || w[0].Code != "backup_clock" {
		t.Fatalf("warnings = %+v", w)
	}
	// The next good run sets the date, also after a restart, when the old
	// row is still in the history.
	s.fire("nightly")
	waitUntil(t, "done", func() bool { return s.list()[0].History[0].State == "done" })
	if got := s.list()[0].LastSuccess; got < now.UnixMilli() || got >= ahead {
		t.Fatalf("last success = %v", time.UnixMilli(got))
	}
	s2 := newScheduleStore(m, nil, "")
	s2.load(s.snapshot())
	if w := s2.warnings(time.Now()); len(w) != 0 {
		t.Fatalf("after a restart: %+v", w)
	}
}

// The history names the cause, not "failed to handle N objects", and holds
// no login.
func TestShortJobErrorNamesTheCause(t *testing.T) {
	const head, foot = "juicefs sync exited: exit status 1 — last stderr:\n2026/12/23 07:05:24.0 juicefs[2] <INFO>: Syncing\n",
		"\n2026/12/23 07:05:24.1 juicefs[2] <INFO>: Found: 30, copied: 27, failed: 3 [Sync@sync.go:1680]\n2026/12/23 07:05:24.2 juicefs[2] <FATAL>: failed to handle 3 objects [main@main.go:31]"
	for _, c := range []struct{ line, want string }{
		{"<ERROR>: Failed to copy object big/9.bin: PUT big/9.bin: HTTP 507 [worker@sync.go:912]", "disk full or quota reached: juicefs sync exited: exit status 1: Failed to copy object big/9.bin: PUT big/9.bin: HTTP 507"},
		{"<ERROR>: Failed to copy object a: dial tcp: lookup dav.lab on 1.1.1.1:53: no such host [worker@sync.go:912]", "no connection: juicefs sync exited: exit status 1: Failed to copy object a: dial tcp: lookup dav.lab on 1.1.1.1:53: no such host"},
		{`<ERROR>: Failed to copy object a: Get "https://me:pw@dav.lab/a": HTTP 403 [worker@sync.go:912]`, `login or access refused: juicefs sync exited: exit status 1: Failed to copy object a: Get "https://dav.lab/a": HTTP 403`},
		{`<ERROR>: Failed to copy object a: sftp: "Failure" (SSH_FX_FAILURE) [worker@sync.go:912]`, `the SFTP server gave no reason, often its disk is full: juicefs sync exited: exit status 1: Failed to copy object a: sftp: "Failure" (SSH_FX_FAILURE)`},
		{"<ERROR>: Failed to copy object take 403 x.mov: a.mov changed during sync [worker@sync.go:912]", "juicefs sync exited: exit status 1: Failed to copy object take 403 x.mov: a.mov changed during sync"},
	} {
		if got := shortJobError(head + "2026/12/23 07:05:24.0 juicefs[2] " + c.line + foot); got != c.want {
			t.Errorf("got  %s\nwant %s", got, c.want)
		}
	}
	if got := shortJobError(head + strings.TrimSpace(foot)); got != "juicefs sync exited: exit status 1: failed to handle 3 objects" {
		t.Errorf("no error line: %s", got)
	}
}

// A Manager that dies in the middle of a job: the next one says so, and also
// settles rows that older builds left at "running".
func TestScheduleHistoryAfterARestart(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	started := make(chan struct{}, 1)
	m, s := backupStore(t, state, func(ctx context.Context, _ string, _ RunSyncSpec, _, _ string, _ SyncOptions, _ []string, _ chan<- ProgressEvent) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	if _, err := s.runNow("nightly"); err != nil {
		t.Fatal(err)
	}
	<-started
	killed, err := os.ReadFile(state) // what a kill -9 leaves on disk
	if err != nil {
		t.Fatal(err)
	}
	m.StopAll()
	if h := s.list()[0].History[0]; h.State != "canceled" || !strings.Contains(h.Error, "Manager shut down") {
		t.Fatalf("after a clean shutdown: %+v", h)
	}
	state2 := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(state2, killed, 0o600); err != nil {
		t.Fatal(err)
	}
	m2, s2 := backupStore(t, state2, nil)
	defer m2.StopAll()
	if h := s2.list()[0].History[0]; h.State != "error" || !strings.Contains(h.Error, "interrupted by container restart") || h.FinishedAt == 0 {
		t.Fatalf("after a kill: %+v", h)
	}
	if w := s2.warnings(time.Now()); len(w) != 1 || w[0].Code != "backup_failed" {
		t.Fatalf("warnings = %+v", w)
	}
	if b, _ := os.ReadFile(state2); strings.Contains(string(b), `"state": "running"`) {
		t.Fatal("the end state is not in the state file")
	}
}

func TestBackupWarnings(t *testing.T) {
	now := time.Date(2026, 5, 6, 12, 0, 0, 0, time.Local) // a Wednesday
	at := func(day, hour int) int64 { return time.Date(2026, 5, day, hour, 10, 0, 0, time.Local).UnixMilli() }
	run := func(state, errText string, day int) scheduleHistoryRow {
		return scheduleHistoryRow{JobID: "j", State: state, Error: errText, StartedAt: at(day, 2)}
	}
	for _, c := range []struct {
		name string
		row  scheduleState
		want string
	}{
		{"last night was fine", scheduleState{Cron: "0 2 * * *", LastSuccess: at(6, 2)}, ""},
		{"one night missed is not yet twice the period", scheduleState{Cron: "0 2 * * *", LastSuccess: at(5, 2)}, ""},
		{"two nights missed", scheduleState{Cron: "0 2 * * *", LastSuccess: at(4, 2)}, "backup_overdue"},
		{"a run that never ends", scheduleState{Cron: "0 2 * * *", LastSuccess: at(4, 2), History: []scheduleHistoryRow{run("running", "", 5), run("done", "", 4)}}, "backup_overdue"},
		{"never finished", scheduleState{Cron: "0 2 * * *", ActiveSince: at(3, 2)}, "backup_overdue"},
		{"set up today", scheduleState{Cron: "0 2 * * *", ActiveSince: at(6, 10)}, ""},
		{"resumed today after a month", scheduleState{Cron: "0 2 * * *", LastSuccess: at(1, 2), ActiveSince: at(6, 10)}, ""},
		{"weekly, five days old", scheduleState{Cron: "0 3 * * 0", LastSuccess: at(1, 2)}, ""},
		{"failed last night", scheduleState{Cron: "0 2 * * *", LastSuccess: at(5, 2), History: []scheduleHistoryRow{run("error", "403", 6), run("done", "", 5)}}, "backup_failed"},
		{"failed, and runs again now", scheduleState{Cron: "0 2 * * *", LastSuccess: at(5, 2), History: []scheduleHistoryRow{run("running", "", 6), run("error", "403", 6)}}, "backup_failed"},
		{"stopped by the user", scheduleState{Cron: "0 2 * * *", LastSuccess: at(5, 2), History: []scheduleHistoryRow{run("canceled", "", 6)}}, ""},
		{"paused", scheduleState{Cron: "0 2 * * *", LastSuccess: at(1, 2), Paused: true}, ""},
		{"dry run", scheduleState{Cron: "0 2 * * *", LastSuccess: at(6, 2), Options: SyncOptions{DryRun: true}}, "backup_dry_run"},
	} {
		c.row.Name = "nightly"
		s := &scheduleStoreImpl{rows: []scheduleState{c.row}}
		got := ""
		for _, w := range s.warnings(now) {
			got += w.Code
			if !strings.Contains(w.Message, `"nightly"`) {
				t.Errorf("%s: message %q", c.name, w.Message)
			}
		}
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// Weekdays only: quiet from Friday's run until Tuesday's is due.
	fri := time.Date(2026, 5, 1, 2, 10, 0, 0, time.Local)
	if at, ok := overdueAt("0 2 * * 1-5", fri); !ok || !at.Equal(time.Date(2026, 5, 5, 2, 0, 0, 0, time.Local)) {
		t.Errorf("weekday schedule overdue at %v", at)
	}
}
