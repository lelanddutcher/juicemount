package manager

// history.go: the version history. A save that replaces a file leaves the old
// one in the trash; every few minutes the Manager takes the old versions of
// project files out of it, so that they stay when the trash lets go of them
// (internal/voltrash/history.go has the rules and says how). The work runs in
// the trash helper. This file decides when, keeps the settings and what the
// last pass said, and turns it into warnings. history_api.go is the page.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
	"github.com/redis/go-redis/v9"
)

const (
	historyEvery = 5 * time.Minute
	// historyThinEvery: the rules about time and space read every version.
	historyThinEvery = time.Hour
	historyStartWait = time.Minute
	// historyLate: without a pass that worked for so long, the card warns.
	historyLate = time.Hour
	// historyCallWait: how long a change of the trash waits for a pass.
	historyCallWait = 10 * time.Minute
	// historyLockKey says that a Manager moves versions now. Of the logins that
	// clients have, only the farm's and the Manager's may write such a key.
	historyLockKey = "juicefarm:history:mover"
)

// historyLockTTL: how long the lock of a Manager that was killed stays.
var historyLockTTL = time.Minute

// historyState is kept in history.json beside the state file.
type historyState struct {
	Rules voltrash.HistoryRules `json:"rules"`
	// Names are the names of the switched-on folders when they were chosen.
	Names map[uint64]string `json:"names,omitempty"`
	Root  uint64            `json:"root,omitempty"`

	Started  int64                   `json:"started,omitempty"` // unix ms
	Ended    int64                   `json:"ended,omitempty"`
	Good     int64                   `json:"good,omitempty"` // the last pass that worked, or when it was switched on
	Thinned  int64                   `json:"thinned,omitempty"`
	Error    string                  `json:"error,omitempty"`
	Code     string                  `json:"code,omitempty"`
	Report   *voltrash.HistoryReport `json:"report,omitempty"`
	Usage    voltrash.HistoryUsage   `json:"usage"`
	Over     bool                    `json:"over,omitempty"`     // above the space limit
	Early    int                     `json:"early,omitempty"`    // versions the space limit removed
	EarlyAt  int64                   `json:"early_at,omitempty"` // the last time it did
	TrashOff int64                   `json:"trash_off,omitempty"`
	// Missed is the last time without versions, because nobody took them out
	// of the trash in time.
	Missed *historyGap `json:"missed,omitempty"`
}

type historyGap struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

type historyKeeper struct {
	trash     *volumeTrash
	auditDir  string
	stateFile string // "" = cannot be switched on
	now       func() time.Time
	every     time.Duration
	started   time.Time
	turn      chan struct{} // held by the pass that runs

	mu       sync.Mutex
	st       historyState
	running  int    // passes that run or wait for their turn
	unread   string // history.json is there and cannot be read
	wantThin bool   // the rules changed
	forgot   bool   // the volume has a history, and there are no settings
}

func newHistoryKeeper(trash *volumeTrash, managerState string, now func() time.Time) *historyKeeper {
	h := &historyKeeper{trash: trash, now: now, every: historyEvery, started: now(), turn: make(chan struct{}, 1)}
	if d, err := time.ParseDuration(os.Getenv("JM_HISTORY_EVERY")); err == nil && d > 0 { // for test/history-lab
		h.every = d
	}
	if h.auditDir = strings.TrimSpace(os.Getenv("JM_AUDIT_DIR")); h.auditDir == "" {
		if dir := strings.TrimSpace(os.Getenv("JM_RESPPROXY_DIR")); dir != "" {
			h.auditDir = filepath.Join(dir, "audit")
		}
	}
	h.st.Rules = voltrash.DefaultHistoryRules()
	if managerState != "" {
		h.stateFile = filepath.Join(filepath.Dir(managerState), "history.json")
		b, err := os.ReadFile(h.stateFile)
		if err == nil {
			err = json.Unmarshal(b, &h.st)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			// Never start with the defaults in its place: they are "off".
			h.unread = h.stateFile + " cannot be read (" + err.Error() + "). The version history does not run. Repair the file, or remove it and choose the folders again."
			h.st = historyState{Rules: voltrash.DefaultHistoryRules()}
			log.Printf("manager: %s", h.unread)
		}
	}
	return h
}

func (h *historyKeeper) saveLocked() error {
	if h.stateFile == "" || h.unread != "" {
		return nil
	}
	b, err := json.Marshal(h.st)
	if err == nil {
		err = writeFileAtomic0600(h.stateFile, b)
	}
	if err != nil {
		log.Printf("manager: could not save %s: %v", h.stateFile, err)
	}
	return err
}

// neededLocked: with nothing switched on, what is kept already is still
// thinned out.
func (h *historyKeeper) neededLocked() bool {
	return h.unread == "" && (len(h.st.Rules.Folders) > 0 || h.st.Usage.Versions > 0)
}

func (h *historyKeeper) nextLocked() time.Time {
	at := h.started.Add(min(historyStartWait, h.every))
	last := time.UnixMilli(max(h.st.Started, h.st.Ended))
	if h.st.Ended == 0 || last.After(h.now()) { // never, cut off by a restart, or the clock was wrong
		return at
	}
	due := last.Add(h.every)
	if h.st.Error == "" && h.st.Report != nil && h.st.Report.More {
		due = last.Add(min(h.every, 10*time.Second))
	}
	if due.Before(at) {
		return at
	}
	return due
}

// dueLocked: while a pass runs, the next one is not due.
func (h *historyKeeper) dueLocked() bool {
	return h.running == 0 && h.neededLocked() && !h.now().Before(h.nextLocked())
}

// run makes a pass every few minutes until ctx ends.
func (h *historyKeeper) run(ctx context.Context) {
	tick := time.NewTicker(min(h.every, 10*time.Second))
	defer tick.Stop()
	h.mu.Lock()
	asked := h.st.Started != 0 || h.st.Good != 0
	h.mu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !asked {
			asked = h.lookForgotten(ctx)
		}
		h.mu.Lock()
		due := h.dueLocked()
		h.mu.Unlock()
		if due {
			_ = h.pass(ctx, voltrash.HistoryRequest{})
		}
	}
}

// lookForgotten: settings that were lost look like "never switched on". The
// volume knows better.
func (h *historyKeeper) lookForgotten(ctx context.Context) (asked bool) {
	v, err := h.trash.reader()
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	has, err := v.HasHistory(ctx)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.forgot = has
	return err == nil
}

var errHistoryBusy = errors.New("Another Manager is moving versions at this moment, or this one was stopped in the middle less than a minute ago. The next try is in some minutes.")

// pass runs the mover once and keeps what it said. how carries TakeWaiting,
// TrashDays and Thin; the rest comes from the settings.
func (h *historyKeeper) pass(ctx context.Context, how voltrash.HistoryRequest) error {
	h.mu.Lock()
	h.running++
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.running--
		h.mu.Unlock()
	}()
	select {
	case h.turn <- struct{}{}:
	case <-ctx.Done():
		return errors.New("The last pass of the version history has not ended yet.")
	}
	defer func() { <-h.turn }()

	h.mu.Lock()
	if h.unread != "" {
		h.mu.Unlock()
		return errors.New(h.unread)
	}
	start := h.now()
	how.Rules, how.Root = h.st.Rules, h.st.Root
	how.Rules.Folders, how.Rules.Kinds = slices.Clone(how.Rules.Folders), slices.Clone(how.Rules.Kinds)
	how.Thin = how.Thin || h.wantThin || start.Sub(time.UnixMilli(h.st.Thinned)) >= historyThinEvery || h.st.Thinned > start.UnixMilli()
	h.st.Started, h.st.Ended = start.UnixMilli(), 0
	h.saveLocked()
	h.mu.Unlock()

	reply := h.locked(ctx, &how)

	h.mu.Lock()
	defer h.mu.Unlock()
	end := h.now()
	h.st.Ended, h.st.Error, h.st.Code = end.UnixMilli(), "", ""
	var err error
	if reply.Err != nil {
		h.st.Error, h.st.Code = trashMessage(reply.Err), reply.Err.Code
		err = reply.Err
		log.Printf("manager: the version history: %s", h.st.Error)
	}
	if r := reply.History; r != nil {
		h.takeInLocked(r, how.Thin && reply.Err == nil, reply.Err, start, end)
	}
	if serr := h.saveLocked(); err == nil && serr != nil {
		err = serr
	}
	return err
}

func (h *historyKeeper) takeInLocked(r *voltrash.HistoryReport, thinned bool, failed *voltrash.Error, start, end time.Time) {
	st := &h.st
	if r.Root != 0 {
		st.Root = r.Root
	}
	if r.Usage != nil {
		st.Usage, st.Over = *r.Usage, r.StillOver
	} else {
		st.Usage.Versions += int64(r.Moved)
		st.Usage.Bytes += r.MovedBytes
	}
	if r.OverSpace > 0 {
		st.Early += r.OverSpace
		st.EarlyAt = end.UnixMilli()
	}
	if took := end.Sub(start); r.Moved > 0 || r.Thinned > 0 || r.OverSpace > 0 || r.Failed > 0 || took > 10*time.Second {
		log.Printf("manager: version history: %d kept, %d left by age, %d for space, %d failed, %.1f s %s", r.Moved, r.Thinned, r.OverSpace, r.Failed, took.Seconds(), r.Error)
	}
	if thinned {
		st.Thinned = end.UnixMilli()
		h.wantThin = false
	}
	if len(st.Rules.Folders) > 0 {
		good := time.UnixMilli(st.Good)
		switch {
		case failed != nil && failed.Code == voltrash.CodeTrashOff:
			if st.TrashOff == 0 {
				st.TrashOff = max(st.Good, 1)
			}
		case failed != nil || r.Failed > 0:
		default:
			if st.TrashOff != 0 {
				st.Missed = &historyGap{From: st.TrashOff, To: start.UnixMilli()}
			} else if left := start.Add(-time.Duration(r.TrashDays) * 24 * time.Hour); st.Good != 0 && good.Before(left) {
				st.Missed = &historyGap{From: st.Good, To: left.UnixMilli()}
			}
			st.TrashOff = 0
			st.Good = start.UnixMilli()
		}
	}
	r.Usage = nil
	st.Report = r
}

// locked runs the helper while this Manager holds the lock.
func (h *historyKeeper) locked(ctx context.Context, req *voltrash.HistoryRequest) *voltrash.Reply {
	fail := func(code string, err error) *voltrash.Reply {
		return &voltrash.Reply{Err: &voltrash.Error{Code: code, Msg: err.Error()}}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	release, err := holdHistoryLock(ctx, h.trash.metaURL, cancel)
	if errors.Is(err, errHistoryBusy) {
		return fail(voltrash.CodeInterrupt, err)
	}
	if err != nil {
		return fail(voltrash.CodeIO, fmt.Errorf("The metadata server did not answer (%w).", err))
	}
	defer release()
	url, password := metaHelperLogin(h.trash.metaURL)
	return h.trash.run.Run(ctx, voltrash.Request{Op: voltrash.OpHistory, MetaURL: url, History: req}, password, nil)
}

// metaHelperLogin is the address and the password of the helper's login.
func metaHelperLogin(metaURL string) (url, password string) {
	url, env := metaArgvEnv(metaURL, metaRoleBG)
	for _, kv := range env {
		if p, ok := strings.CutPrefix(kv, "META_PASSWORD="); ok {
			password = p
		}
	}
	return url, password
}

// holdHistoryLock takes the lock and renews it. lost is called when it is
// gone. The lock saves work; it does not keep the files safe: two movers at
// once share the work and lose nothing.
func holdHistoryLock(ctx context.Context, metaURL string, lost func()) (release func(), err error) {
	opts, err := redisurl.Parse(metaURL)
	if err != nil {
		return nil, errors.New("the metadata address is not a valid Redis URL")
	}
	opts.PoolSize, opts.DialTimeout, opts.ReadTimeout = 1, 5*time.Second, 10*time.Second
	rdb := redis.NewClient(opts)
	me := rand.Text()
	ok, err := rdb.SetNX(ctx, historyLockKey, me, historyLockTTL).Result()
	if err == nil && !ok {
		err = errHistoryBusy
	}
	if err != nil {
		rdb.Close()
		return nil, err
	}
	stop, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		renewed := time.Now()
		t := time.NewTicker(historyLockTTL / 5)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			now := time.Now()
			got, err := rdb.Get(ctx, historyLockKey).Result()
			if err == nil && got == me {
				err = rdb.PExpire(ctx, historyLockKey, historyLockTTL).Err()
			} else if err == nil || err == redis.Nil {
				lost()
				return
			}
			if err == nil {
				renewed = now
			} else if time.Since(renewed) > historyLockTTL {
				lost()
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-ended
		end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if got, err := rdb.Get(end, historyLockKey).Result(); err == nil && got == me {
			rdb.Del(end, historyLockKey)
		}
		rdb.Close()
	}, nil
}

// beforeTrashChange takes the versions out of the trash before the user
// empties it or shortens its time. An error means: do not go on.
func (h *historyKeeper) beforeTrashChange(ctx context.Context, how voltrash.HistoryRequest) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	on, unread := len(h.st.Rules.Folders) > 0, h.unread
	h.mu.Unlock()
	if !on && unread == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, historyCallWait)
	defer cancel()
	for {
		err := h.pass(ctx, how)
		var e *voltrash.Error
		if errors.As(err, &e) && e.Code == voltrash.CodeTrashOff {
			return nil // what was still there is taken
		}
		h.mu.Lock()
		more, failed, why := false, 0, ""
		if r := h.st.Report; err == nil && r != nil {
			more, failed, why = r.More, r.Failed, r.Error
		}
		h.mu.Unlock()
		if err == nil && failed > 0 {
			err = fmt.Errorf("%d versions could not be moved: %s", failed, why)
		}
		if err != nil {
			return fmt.Errorf("Nothing was changed, because the version history could not take its versions out of the trash first: %w", err)
		}
		if !more {
			return nil
		}
	}
}

// change replaces the settings.
func (h *historyKeeper) change(rules voltrash.HistoryRules, names map[uint64]string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case h.unread != "":
		return errors.New(h.unread)
	case h.stateFile == "":
		return errors.New("The Manager has no folder to keep settings in (JM_STATE_FILE), so the version history would be off again after a restart.")
	}
	old := h.st
	if len(old.Rules.Folders) == 0 && len(rules.Folders) > 0 {
		h.st.Good, h.st.TrashOff, h.st.Missed = h.now().UnixMilli(), 0, nil
	}
	h.st.Rules, h.st.Names = rules, names
	if err := h.saveLocked(); err != nil {
		h.st = old
		return errors.New("The settings could not be saved: " + err.Error())
	}
	h.wantThin = true
	return nil
}

// historyStatus is what the pages show. Times are unix ms.
type historyStatus struct {
	// Status: off, on, or problem when nothing is kept now.
	Status    string                  `json:"status"`
	FoldersOn int                     `json:"folders_on"`
	Running   bool                    `json:"running,omitempty"`
	LastAt    int64                   `json:"last_at,omitempty"` // the last pass that worked
	NextAt    int64                   `json:"next_at,omitempty"`
	Usage     voltrash.HistoryUsage   `json:"usage"`
	Early     int                     `json:"early,omitempty"`
	TrashDays int                     `json:"trash_days,omitempty"`
	Report    *voltrash.HistoryReport `json:"report,omitempty"`
	Warnings  []SafetyWarning         `json:"warnings"`
}

func (h *historyKeeper) status() historyStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, now := &h.st, h.now()
	s := historyStatus{Status: "off", FoldersOn: len(st.Rules.Folders), Running: h.running > 0, Usage: st.Usage, Early: st.Early, Report: st.Report, Warnings: []SafetyWarning{}}
	if st.Report != nil {
		s.TrashDays = st.Report.TrashDays
	}
	warn := func(code, level, msg string) {
		s.Warnings = append(s.Warnings, SafetyWarning{Code: code, Level: level, Message: msg})
	}
	if h.unread != "" {
		s.Status = "problem"
		warn("history_unread", safetyCritical, h.unread)
		return s
	}
	if h.neededLocked() {
		s.NextAt = h.nextLocked().UnixMilli()
	}
	if s.FoldersOn == 0 {
		if h.forgot && st.Good == 0 {
			warn("history_forgotten", safetyWarn, "This volume has a version history, but the Manager has no settings for it, so no new versions are kept. Was the Manager's state folder lost? Choose the folders again under Version history.")
		}
		return s
	}
	s.Status, s.LastAt = "on", st.Good
	day := func(ms int64) string { return time.UnixMilli(ms).Local().Format("2006-01-02 15:04") }
	quiet := now.Sub(time.UnixMilli(st.Good))
	switch {
	case st.Code == voltrash.CodeTrashOff || st.Code == voltrash.CodeMovedAway:
		s.Status = "problem"
		warn("history_"+st.Code, safetyCritical, "The version history cannot work: "+st.Error)
	case quiet > historyLate:
		s.Status = "problem"
		msg, level := "No versions were kept for "+humanAge(quiet)+".", safetyWarn
		if st.Error != "" {
			msg += " The last try failed: " + st.Error
		} else if r := st.Report; r != nil && r.Failed > 0 {
			msg += fmt.Sprintf(" %d versions could not be moved: %s", r.Failed, r.Error)
		}
		if days := s.TrashDays; days > 0 {
			ends := time.UnixMilli(st.Good).Add(time.Duration(days) * 24 * time.Hour)
			msg += " Until " + ends.Local().Format("2006-01-02 15:04") + " nothing is lost: the old versions wait in the trash."
			if ends.Sub(now) < time.Duration(days)*6*time.Hour {
				level = safetyCritical
			}
		}
		warn("history_late", level, msg)
	}
	if m := st.Missed; m != nil {
		warn("history_missed", safetyWarn, "The versions of files that were replaced between "+day(m.From)+" and "+day(m.To)+" are not in the history: nobody took them out of the trash in time.")
	}
	if st.Over {
		warn("history_over", safetyWarn, "The version history is larger than its space limit, although each file has only its last version left. Raise the limit or switch a folder off.")
	} else if st.EarlyAt != 0 && now.Sub(time.UnixMilli(st.EarlyAt)) < 7*24*time.Hour {
		warn("history_early", safetyInfo, fmt.Sprintf("The space limit of the version history removed versions before their time, the last ones on %s (%d since the start). They are in the trash for now.", day(st.EarlyAt), st.Early))
	}
	if r := st.Report; r != nil && quiet <= historyLate && r.Failed > 0 {
		warn("history_failed", safetyInfo, fmt.Sprintf("%d versions could not be moved in the last pass (%s). They are in the trash, and the next pass tries again.", r.Failed, r.Error))
	}
	return s
}

func inoText(n uint64) string { return strconv.FormatUint(n, 10) }
