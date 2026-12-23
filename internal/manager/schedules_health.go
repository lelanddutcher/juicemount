package manager

import (
	"fmt"
	"strings"
	"time"
)

// What a schedule's history and the Overview say about its runs.

// jobsChanged copies the end state of finished jobs into the history rows
// that still say "running". The JobManager calls it when a job ends or is
// stopped and once at startup, when a job cut off by a restart (or finished
// under an older build, which never wrote the state back) is settled too.
//
// It must not be called with JobManager.mu held: it reads jobs through the
// JobManager, and saving state takes the locks in the order JobManager.mu,
// scheduleStoreImpl.mu.
func (s *scheduleStoreImpl) jobsChanged() {
	if s.mgr == nil {
		return
	}
	var open []string
	s.mu.RLock()
	for _, r := range s.rows {
		for _, h := range r.History {
			if h.State == string(JobRunning) && h.JobID != "" {
				open = append(open, h.JobID)
			}
		}
	}
	s.mu.RUnlock()
	ended := map[string]*Job{}
	for _, id := range open {
		j := s.mgr.Get(id)
		if j == nil {
			ended[id] = &Job{State: JobError, Error: "the record of this run is gone"}
			continue
		}
		if snap := j.GetSnapshot(); snap.State != JobPending && snap.State != JobRunning {
			ended[id] = &snap
		}
	}
	if len(ended) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.rows {
		// A new slice: list and snapshot hand out the old one.
		hist := append([]scheduleHistoryRow(nil), s.rows[i].History...)
		for k := range hist {
			j, ok := ended[hist[k].JobID]
			if !ok || hist[k].State != string(JobRunning) {
				continue
			}
			hist[k].State = string(j.State)
			hist[k].FinishedAt = j.FinishedAt
			hist[k].Error = shortJobError(j.Error)
			hist[k].MetadataDump = j.Last.MetadataDump
			if j.State == JobDone && !j.Options.DryRun && j.FinishedAt > s.rows[i].LastSuccess {
				s.rows[i].LastSuccess = j.FinishedAt
			}
		}
		s.rows[i].History = hist
	}
}

// shortJobError is a job's error in one line: what failed, and the last line
// juicefs printed, which names the cause. The job keeps the full text.
func shortJobError(text string) string {
	text = strings.TrimSpace(text)
	first, rest, multi := strings.Cut(text, "\n")
	if multi {
		lines := strings.Split(strings.TrimSpace(rest), "\n")
		last := lines[len(lines)-1]
		if i := strings.Index(last, ">: "); i >= 0 { // "<date> juicefs[1] <FATAL>: "
			last = last[i+3:]
		}
		first = strings.TrimSuffix(first, " — last stderr:") + ": " + last
	}
	if r := []rune(first); len(r) > 400 {
		first = string(r[:400]) + "…"
	}
	return first
}

// overdueAt is the moment a backup that last succeeded (or was set up) at
// base counts as overdue: twice its period later, and not before two of its
// runs were due, so that a weekday schedule is quiet over the weekend.
func overdueAt(cronExpr string, base time.Time) (time.Time, bool) {
	_, sched, err := resolveCronExpr(cronExpr)
	if err != nil {
		return time.Time{}, false
	}
	first := sched.Next(base)
	second := sched.Next(first)
	if first.IsZero() || second.IsZero() {
		return time.Time{}, false // fires at most once more
	}
	at := base.Add(2 * second.Sub(first))
	if at.Before(second) {
		at = second
	}
	return at, true
}

// warnings is the Overview's view of the backups: one line per schedule that
// failed, was cut off, is overdue or copies nothing. A paused schedule is
// silent: the operator turned it off.
func (s *scheduleStoreImpl) warnings(now time.Time) []SafetyWarning {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []SafetyWarning
	ago := func(ms int64) string { return humanAge(now.Sub(time.UnixMilli(ms))) + " ago" }
	for _, r := range s.rows {
		if r.Paused {
			continue
		}
		success := "It has never finished."
		if r.LastSuccess > 0 {
			success = "The last good run finished " + ago(r.LastSuccess) + "."
		}
		if r.Options.DryRun {
			out = append(out, SafetyWarning{Code: "backup_dry_run", Level: safetyInfo,
				Message: fmt.Sprintf("Backup %q is set to dry run: it copies nothing.", r.Name)})
			continue
		}
		var last *scheduleHistoryRow
		for i := range r.History {
			if r.History[i].State != string(JobRunning) {
				last = &r.History[i]
				break
			}
		}
		if last != nil && last.State != string(JobDone) && last.Error != "" {
			out = append(out, SafetyWarning{Code: "backup_failed", Level: safetyWarn,
				Message: fmt.Sprintf("Backup %q failed %s: %s. %s", r.Name, ago(last.StartedAt), strings.TrimSuffix(last.Error, "."), success)})
			continue
		}
		base := r.ActiveSince
		if r.LastSuccess > base {
			base = r.LastSuccess
		}
		if at, ok := overdueAt(r.Cron, time.UnixMilli(base)); ok && base > 0 && now.After(at) {
			out = append(out, SafetyWarning{Code: "backup_overdue", Level: safetyWarn,
				Message: fmt.Sprintf("Backup %q is overdue: it has not finished for twice its period. %s", r.Name, success)})
		}
	}
	return out
}
