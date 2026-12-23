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
	"maps"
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
	// historyMany versions are a reason to warn. Each one needs about 300 bytes
	// in the metadata server, which holds the whole volume in memory: that is
	// 150 MB, as much as half a million more files. It is about what 250 files
	// make that are replaced 300 times on every day of the first week.
	historyMany = 500000
	// historyNoteDays: how long a page says that versions were lost.
	historyNoteDays = 30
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
	// What the last pass that came to its end left in the trash: the last
	// contents of deleted files by their hour, and the oldest hour with
	// something that it could not take.
	TrashDays int            `json:"trash_days,omitempty"`
	Waits     map[string]int `json:"waits,omitempty"`
	LeftHour  string         `json:"left_hour,omitempty"`
	// Off says when folders were switched off (unix ms).
	Off map[uint64]int64 `json:"off,omitempty"`
	// Away is where the history folder is now, when somebody moved it.
	Away  string        `json:"away,omitempty"`
	Notes []historyNote `json:"notes,omitempty"`
}

// historyNote is a time from which versions are missing. Times are unix ms.
type historyNote struct {
	Kind string `json:"kind"`
	At   int64  `json:"at"` // when it was noted
	From int64  `json:"from,omitempty"`
	To   int64  `json:"to,omitempty"`
	N    int    `json:"n,omitempty"`
	Name string `json:"name,omitempty"`
}

const (
	noteMissed  = "missed"  // nobody took the versions of From to To out of the trash in time
	noteWaiting = "waiting" // up to N last contents of deleted files left with the trash
	noteEmptied = "emptied" // N versions went because the trash was emptied without the history
	noteOff     = "off"     // the folder Name was switched off
)

func (st *historyState) noteLocked(n historyNote) {
	st.Notes = append(st.Notes, n)
	if len(st.Notes) > 10 {
		st.Notes = st.Notes[len(st.Notes)-10:]
	}
}

// safeUntil: when the trash lets go of the first version that no pass has
// taken, if none comes from now on.
func (st *historyState) safeUntil() time.Time {
	hour := voltrash.TrashHour(time.UnixMilli(st.Good))
	if st.LeftHour != "" {
		hour = min(hour, st.LeftHour)
	}
	for h := range st.Waits {
		hour = min(hour, h)
	}
	at, _ := voltrash.TrashLeaves(hour, st.TrashDays)
	return at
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
	h.st.Ended, h.st.Error, h.st.Code, h.st.Away = end.UnixMilli(), "", "", ""
	var err error
	if reply.Err != nil {
		h.st.Error, h.st.Code, h.st.Away = trashMessage(reply.Err), reply.Err.Code, reply.Err.Where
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
	if took := end.Sub(start); r.Moved > 0 || r.Thinned > 0 || r.Gone > 0 || r.OverSpace > 0 || r.Failed > 0 || took > 10*time.Second {
		log.Printf("manager: version history: %d kept, %d left by age, %d because their file is gone, %d for space, %d failed, %.1f s %s", r.Moved, r.Thinned, r.Gone, r.OverSpace, r.Failed, took.Seconds(), r.Error)
	}
	if thinned {
		st.Thinned = end.UnixMilli()
		h.wantThin = false
	}
	if len(st.Rules.Folders) > 0 {
		// The trash lets go of whole hours, those that started before this.
		left := start.Add(-time.Duration(r.TrashDays) * 24 * time.Hour)
		expired := func(hour string) bool { at, ok := voltrash.TrashLeaves(hour, r.TrashDays); return ok && at.Before(start) }
		if failed == nil {
			lost, from := -r.Late, ""
			for hour, n := range st.Waits {
				if expired(hour) {
					lost += n
					if from == "" || hour < from {
						from = hour
					}
				}
			}
			if lost > 0 {
				at, _ := voltrash.TrashLeaves(from, 0)
				st.noteLocked(historyNote{Kind: noteWaiting, At: start.UnixMilli(), From: at.UnixMilli(), To: left.UnixMilli(), N: lost})
			}
		}
		switch {
		case failed != nil && failed.Code == voltrash.CodeTrashOff:
			if st.TrashOff == 0 {
				st.TrashOff = max(st.Good, 1)
			}
		case failed != nil || r.Failed > 0:
		default:
			from := voltrash.TrashHour(time.UnixMilli(st.Good))
			if st.LeftHour != "" {
				from = min(from, st.LeftHour)
			}
			if st.TrashOff != 0 {
				st.noteLocked(historyNote{Kind: noteMissed, At: start.UnixMilli(), From: st.TrashOff, To: start.UnixMilli()})
			} else if st.Good != 0 && expired(from) {
				at, _ := voltrash.TrashLeaves(from, 0)
				if from == voltrash.TrashHour(time.UnixMilli(st.Good)) {
					at = time.UnixMilli(st.Good)
				}
				st.noteLocked(historyNote{Kind: noteMissed, At: start.UnixMilli(), From: at.UnixMilli(), To: max(left.UnixMilli(), at.UnixMilli())})
			}
			st.TrashOff = 0
			st.Good = start.UnixMilli()
		}
		if failed == nil {
			st.TrashDays, st.Waits, st.LeftHour = r.TrashDays, r.WaitHours, r.LeftHour
		}
	}
	r.WaitHours = nil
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
// empties it or shortens its time. An error means: do not go on. It is a
// *historyRefusal, which the page offers to overrule. going reports what
// leaves the trash.
func (h *historyKeeper) beforeTrashChange(ctx context.Context, how voltrash.HistoryRequest, going func(*voltrash.Entry) bool) error {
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
			return &historyRefusal{err: err, versions: h.wouldLose(ctx, going)}
		}
		if !more {
			return nil
		}
	}
}

// wouldLose counts what a change of the trash would lose now; -1 when that is
// not known.
func (h *historyKeeper) wouldLose(ctx context.Context, going func(*voltrash.Entry) bool) int {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	n, err := h.lost(ctx, false, going)
	if err != nil {
		log.Printf("manager: version history: the versions in the trash could not be counted: %v", err)
		return -1
	}
	return n
}

// historyRefusal: the trash was not changed, because the history could not take
// its versions first. versions is how many would be lost, -1 when nobody knows.
type historyRefusal struct {
	err      error
	versions int
}

func (e *historyRefusal) Unwrap() error { return e.err }

func (e *historyRefusal) Error() string {
	return fmt.Sprintf("Nothing was changed, because the version history could not take its versions out of the trash first: %s "+
		"You can go on without the history. Then %s.", strings.TrimSuffix(e.err.Error(), ".")+".", e.lost())
}

func (e *historyRefusal) lost() string {
	switch e.versions {
	case -1:
		return "the versions that are still in the trash are lost; their number could not be read"
	case 0:
		return "no version is lost"
	case 1:
		return "1 version is lost"
	}
	return fmt.Sprintf("%d versions are lost", e.versions)
}

// lost counts the versions among the entries of the trash that go reports.
// With taken they are those that a pass leaves there.
func (h *historyKeeper) lost(ctx context.Context, taken bool, going func(*voltrash.Entry) bool) (int, error) {
	v, err := h.trash.reader()
	if err != nil {
		return 0, err
	}
	rules, _ := h.rules()
	h.mu.Lock()
	unread, days := h.unread != "", h.st.TrashDays
	h.mu.Unlock()
	if days == 0 {
		days = 7 // no pass has told it yet
	}
	if unread { // it can be any folder
		top, err := v.HistoryTop(ctx)
		if err != nil {
			return 0, err
		}
		for _, d := range top {
			rules.Folders = append(rules.Folders, d.Ino)
		}
	}
	if len(rules.Folders) == 0 {
		return 0, nil
	}
	return v.LostVersions(ctx, rules, days, taken, going)
}

// emptied notes that the user went on without the history: n versions leave
// with those hours of the trash that gone reports.
func (h *historyKeeper) emptied(n int, gone func(hour string) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n != 0 {
		h.st.noteLocked(historyNote{Kind: noteEmptied, At: h.now().UnixMilli(), N: n})
	}
	h.st.Waits = maps.Clone(h.st.Waits)
	maps.DeleteFunc(h.st.Waits, func(hour string, _ int) bool { return gone(hour) })
	if gone(h.st.LeftHour) {
		h.st.LeftHour = ""
	}
	h.saveLocked()
}

// removed: the user let n versions of a file go.
func (h *historyKeeper) removed(n int, bytes int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	u := &h.st.Usage
	u.Versions, u.Bytes = max(0, u.Versions-int64(n)), max(0, u.Bytes-bytes)
	h.wantThin = true // that counts again
	h.saveLocked()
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
		h.st.Good, h.st.TrashOff, h.st.Waits, h.st.LeftHour = h.now().UnixMilli(), 0, nil, ""
	}
	h.st.Notes, h.st.Off = slices.Clone(old.Notes), maps.Clone(old.Off)
	if h.st.Off == nil {
		h.st.Off = map[uint64]int64{}
	}
	now := h.now()
	for _, n := range old.Rules.Folders {
		if !slices.Contains(rules.Folders, n) {
			h.st.Off[n] = now.UnixMilli()
		}
	}
	// What is still in the trash comes to the history now. The rest is missing.
	left := now.Add(-time.Duration(old.TrashDays) * 24 * time.Hour).UnixMilli()
	for _, n := range rules.Folders {
		if at, ok := h.st.Off[n]; ok {
			delete(h.st.Off, n)
			if at < left {
				h.st.noteLocked(historyNote{Kind: noteOff, At: now.UnixMilli(), From: at, To: left, Name: names[n]})
			}
		}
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
	// Away is where the history folder is, when a click can put it back.
	Away   string                  `json:"away,omitempty"`
	Report    *voltrash.HistoryReport `json:"report,omitempty"`
	Warnings  []SafetyWarning         `json:"warnings"`
}

func (h *historyKeeper) status() historyStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, now := &h.st, h.now()
	s := historyStatus{Status: "off", FoldersOn: len(st.Rules.Folders), Running: h.running > 0, Usage: st.Usage, Early: st.Early, Away: st.Away, Report: st.Report, Warnings: []SafetyWarning{}}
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
		if days := st.TrashDays; days > 0 {
			ends := st.safeUntil()
			if ends.After(now) {
				msg += " Until " + day(ends.UnixMilli()) + " nothing is lost: the old versions wait in the trash."
			} else {
				msg += " Since " + day(ends.UnixMilli()) + " versions can be lost: the trash lets go of them."
			}
			if ends.Sub(now) < time.Duration(days)*6*time.Hour {
				level = safetyCritical
			}
		}
		warn("history_late", level, msg)
	}
	for _, m := range st.Notes {
		if now.Sub(time.UnixMilli(m.At)) > historyNoteDays*24*time.Hour {
			continue
		}
		switch m.Kind {
		case noteMissed:
			warn("history_missed", safetyWarn, "The versions of files that were replaced between "+day(m.From)+" and "+day(m.To)+" are not in the history: nobody took them out of the trash in time.")
		case noteWaiting:
			warn("history_missed", safetyWarn, fmt.Sprintf("The last content of up to %d files that were deleted between %s and %s is lost, if nobody restored them: it waited in the trash, and the trash let go of it while no pass worked. Their older versions are still here.", m.N, day(m.From), day(m.To)))
		case noteEmptied:
			n := strconv.Itoa(m.N) + " versions"
			if m.N < 0 {
				n = "Versions (nobody could count them)"
			}
			warn("history_emptied", safetyInfo, n+" left with the trash on "+day(m.At)+", because it was changed without waiting for the history.")
		case noteOff:
			warn("history_was_off", safetyInfo, "The folder "+m.Name+" was switched off from "+day(m.From)+". Versions of files that were replaced or deleted from then until "+day(m.To)+" are not in the history.")
		}
	}
	if st.Over {
		warn("history_over", safetyWarn, "The version history is larger than its space limit, although each file has only its last version left. Raise the limit, or open files that you do not need and remove their versions.")
	} else if st.EarlyAt != 0 && now.Sub(time.UnixMilli(st.EarlyAt)) < 7*24*time.Hour {
		warn("history_early", safetyInfo, fmt.Sprintf("The space limit of the version history removed versions before their time, the last ones on %s (%d since the start). They are in the trash for now.", day(st.EarlyAt), st.Early))
	}
	if n := st.Usage.Versions; n >= historyMany {
		warn("history_many", safetyWarn, fmt.Sprintf("The version history holds %d versions. They need about %d MB of the metadata server's memory, and the server slows down when that runs out. Keep fewer kinds of files, or keep versions for a shorter time.", n, n*300/1000000))
	}
	if r := st.Report; r != nil && quiet <= historyLate && r.Failed > 0 {
		warn("history_failed", safetyInfo, fmt.Sprintf("%d versions could not be moved in the last pass (%s). They are in the trash, and the next pass tries again.", r.Failed, r.Error))
	}
	return s
}

func inoText(n uint64) string { return strconv.FormatUint(n, 10) }
