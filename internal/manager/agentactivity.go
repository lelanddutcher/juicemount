package manager

// agentactivity.go: M5, what an agent changed, and undoing it through the
// version history.
//
//	GET  /api/agent-activity/{token id}       the record and what an undo would do
//	POST /api/agent-activity/{token id}/undo  do what is not done yet
//	                                          (?uncertain=1: also what may be
//	                                          done; ?again=1: all of it)
//
// Both need the admin key and are refused to agents. A token that is gone
// from the store still answers: the logs name it.
//
// Sources. The Manager's catalog audit log holds the agent's collection
// edits, refusals and undos. File changes come from the proxy's
// audit log, from the records that carry the token's ID (Record.Agent).
//
// THE SEAM: today's jm-respproxy sets Record.Agent on nothing. It knows a
// login, and an agent writes through its Mac's. So file changes are not
// listed and there is nothing to undo until the proxy has a login per agent
// token and stamps Record.Agent and Record.AgentName on that login's intent
// and modified records. Nothing here guesses by Mac or by time: that would
// undo the person's own work.
//
// Undo. For each file name the agent touched, the state before its first
// change counts: the file that the name held then, which the unit that
// removed it says (the trash entry names it). Its version in the history
// comes back as a COPY beside the file (history restore). Nothing is
// overwritten, moved or deleted, so later work of other people stays. What
// an undo cannot bring back is listed with its reason: files the agent made
// (they stay), renames (the file is intact where it is), writes into a file
// in place (no version exists), files outside the history, and collection
// edits.
//
// Complete or nothing. With a record missing (cut by retention, lost, not
// read) an agent's later change would pass for its first, and an undo would
// restore the agent's own work. Such a record is listed, never undone.
//
// Each restored version is noted in the catalog audit log by the number of
// its file, so an undo that ended halfway is finished by the next one. A
// restore on record without its end (the outcome was not written, or the
// helper did not answer) may have made its copy: it is shown as uncertain and
// not repeated unasked. While an undo runs no other one is planned.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
)

const (
	agentUndoAction = "agent-undo"
	// agentUndoFileAction: one restore of an undo; Inode is the file number
	// of the version.
	agentUndoFileAction  = "agent-undo-file"
	agentActivityRecords = 200
	// agentClockSlack: a record this much older than the token can be its.
	agentClockSlack = 5 * time.Minute
)

var (
	// agentReadTime bounds one read of the proxy's log, agentUndoWait how
	// long an undo is waited for before 202 (variables for tests).
	agentReadTime = 20 * time.Second
	agentUndoWait = trashAnswerWait
)

var errRestoreUnknown = errors.New("the restore did not answer, so the copy may be there")

var (
	// agentUndoPlanned runs when an undo has read its plan; agentUndoLost says
	// after a restore that its outcome record is not written (tests).
	agentUndoPlanned = func() {}
	agentUndoLost    = func(path string) bool { return false }
)

// What happened to a name.
const (
	agentReplaced = "replaced"
	agentRemoved  = "removed"
	agentMoved    = "moved"
	agentCreated  = "created"
	agentInPlace  = "written in place"
)

type agentChange struct {
	Path   string `json:"path"`
	Change string `json:"change"`
	// Version is what an undo restores ("" = nothing, and Why says why).
	Version    string `json:"version,omitempty"`
	ReplacedAt int64  `json:"replaced_at,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Why        string `json:"why,omitempty"`
	// Undone: an undo has restored this version already. Uncertain: one
	// began to, and its end is not on record.
	Undone    bool `json:"undone,omitempty"`
	Uncertain bool `json:"uncertain,omitempty"`
	ino       uint64
	// Of an undo: where the copy is, or why there is none.
	RestoredAt string `json:"restored_at,omitempty"`
	Error      string `json:"error,omitempty"`
}

type agentUndoRun struct {
	Running  bool          `json:"running"`
	Total    int           `json:"total"`
	Done     int           `json:"done"`
	Failed   int           `json:"failed"`
	Restored []agentChange `json:"restored"`
	// Uncertain: versions left out because a copy may be there already.
	Uncertain int `json:"uncertain,omitempty"`
}

type agentActivityJSON struct {
	Agent string          `json:"agent"`
	Token *AgentTokenView `json:"token,omitempty"`
	// Catalog: collection edits, refusals and undos, newest first. An undo
	// does not take collection edits back.
	Catalog []auditlog.Record `json:"catalog"`
	Files   []agentChange     `json:"files"`
	// FileRecords: records of the proxy's log that name this agent.
	FileRecords int    `json:"file_records"`
	FileNote    string `json:"file_note,omitempty"`
	// Warnings: why the list may be short. Partial: records are or may be
	// missing, so an undo is refused. Undoable: versions not restored yet.
	// Uncertain: versions that may be. UndoneAt: when the last was restored
	// (0: not all are).
	Warnings  []string      `json:"warnings"`
	Partial   bool          `json:"partial,omitempty"`
	Undoable  int           `json:"undoable"`
	Uncertain int           `json:"uncertain,omitempty"`
	UndoneAt  int64         `json:"undone_at,omitempty"`
	Run       *agentUndoRun `json:"undo_run,omitempty"`
}

// incomplete: records of the agent are, or may be, missing.
func (a *agentActivityJSON) incomplete(why string) {
	a.Partial = true
	if !slices.Contains(a.Warnings, why) {
		a.Warnings = append(a.Warnings, why)
	}
}

type agentActivity struct {
	api      *API
	people   *PrincipalStore
	prefix   string
	auditDir string      // the proxy's log ("" = not configured)
	watch    *auditWatch // its health and anchors (nil without a log)
	mu       sync.Mutex
	runs     map[string]*agentUndoRun
}

func (a *API) registerAgentActivity(mux routeMux, prefix string, people *PrincipalStore, auditDir string, watch *auditWatch) {
	h := &agentActivity{api: a, people: people, prefix: prefix, auditDir: auditDir, watch: watch, runs: map[string]*agentUndoRun{}}
	mux.HandleFunc(prefix+"/api/agent-activity/", a.auth(h.serve))
}

func (h *agentActivity) serve(w http.ResponseWriter, r *http.Request) {
	parts, ok := routeParts(r.URL.Path, h.prefix+"/api/agent-activity")
	if !ok || len(parts) == 0 || !agentTokenIDRe.MatchString(parts[0]) || len(parts) > 2 || len(parts) == 2 && parts[1] != "undo" {
		http.Error(w, "no such route", http.StatusNotFound)
		return
	}
	if want := map[int]string{1: http.MethodGet, 2: http.MethodPost}[len(parts)]; r.Method != want {
		http.Error(w, want+" only", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	// Looked at before the plan is read: one read while an undo runs lacks what
	// that one restores, and begin only notices a run that starts after this.
	var was *agentUndoRun
	if len(parts) == 2 {
		h.mu.Lock()
		was = h.runs[parts[0]]
		running := was != nil && was.Running
		h.mu.Unlock()
		if running {
			writeJSON(w, http.StatusConflict, map[string]any{"error": "an undo of this agent is running; look again when it has ended"})
			return
		}
	}
	out, err := h.activity(ctx, parts[0])
	if err == nil && len(parts) == 2 {
		agentUndoPlanned()
		err = h.undo(w, r, out, was)
		if err == nil {
			return
		}
	}
	if err != nil {
		var he *httpError
		if !errors.As(err, &he) {
			log.Printf("manager: agent %s: %v", parts[0], err)
			he = &httpError{http.StatusInternalServerError, "the agent's record could not be read"}
		}
		writeJSON(w, he.code, map[string]any{"error": he.msg, "activity": out})
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *agentActivity) catalogAudit() *agentAudit { return h.api.agentAudit }

func (h *agentActivity) activity(ctx context.Context, id string) (*agentActivityJSON, error) {
	out := &agentActivityJSON{Agent: id, Catalog: []auditlog.Record{}, Files: []agentChange{}, Warnings: []string{}}
	var since, created int64
	if h.people != nil {
		h.people.mu.Lock()
		if t := h.people.agentTokens[id]; t != nil {
			v := h.people.viewLocked(t)
			out.Token, created, since = &v, t.CreatedAt, t.CreatedAt-agentClockSlack.Milliseconds()
		}
		h.people.mu.Unlock()
	}
	restored, err := h.catalogRecords(id, since, out)
	if err != nil {
		return out, err
	}
	var recs []auditlog.Record
	if h.auditDir != "" {
		if recs, err = h.fileRecords(ctx, id, since, created, out); err != nil {
			return out, err
		}
	}
	out.FileRecords = len(recs)
	if out.Token == nil && len(recs) == 0 && len(out.Catalog) == 0 {
		return out, failf(http.StatusNotFound, "no such agent token, and no log names it")
	}
	switch {
	case h.auditDir == "":
		out.FileNote = "The proxy's audit log is not configured, so file changes are not recorded."
	case len(recs) == 0:
		out.FileNote = "No file change is recorded for this agent. This is not proof that it changed none: a proxy without a login per agent records an agent's file changes as its Mac's."
	}
	out.Files = h.fileChanges(ctx, recs)
	if ctx.Err() != nil {
		out.incomplete("The version history was not read in time. Try again.")
	}
	var last int64
	for i := range out.Files {
		c := &out.Files[i]
		switch at, tried := restored[c.ino]; {
		case c.Version == "":
		case at != 0:
			c.Undone, last = true, max(last, at)
		case tried:
			c.Uncertain = true
			out.Uncertain++
		default:
			out.Undoable++
		}
	}
	if out.Undoable+out.Uncertain == 0 {
		out.UndoneAt = last
	}
	if out.Partial {
		out.Undoable = 0
	}
	out.Run = h.runOf(id)
	return out, nil
}

// catalogRecords reads what the Manager's own log holds about the agent. It
// returns, by file number, when an undo restored that version (0: a restore of
// it began and its end is not on record).
func (h *agentActivity) catalogRecords(id string, since int64, out *agentActivityJSON) (map[uint64]int64, error) {
	restored := map[uint64]int64{}
	a := h.catalogAudit()
	if a == nil || a.dir == "" {
		return restored, nil
	}
	a.mu.Lock()
	w := a.w
	a.mu.Unlock()
	if w != nil {
		_ = w.Sync()
	}
	// Newest first, so an outcome comes before its intent.
	done := map[uint64]auditlog.Record{}
	end := time.Now().Add(agentReadTime)
	for before := uint64(0); ; {
		page, err := auditlog.Query(a.dir, auditlog.Filter{}, before, 1000)
		if err != nil {
			return nil, err
		}
		older := false
		for _, r := range page.Records {
			older = older || r.TS < since
			switch {
			case r.Type == auditlog.TypeOutcome:
				done[r.Unit] = r
				continue
			case r.Agent != id:
				continue
			}
			if r.Type == auditlog.TypeIntent {
				r.Outcome, r.Reason = done[r.Seq].Outcome, done[r.Seq].Reason
			}
			switch {
			case r.Action == agentUndoFileAction:
				switch r.Outcome {
				case auditlog.OutcomeCommitted:
					restored[r.Inode] = max(restored[r.Inode], r.TS)
				case "":
					restored[r.Inode] = max(restored[r.Inode], 0) // the entry counts
				}
			case len(out.Catalog) < agentActivityRecords:
				out.Catalog = append(out.Catalog, r)
			}
		}
		if before = page.Next; before == 0 || older {
			return restored, nil
		}
		if time.Now().After(end) {
			out.incomplete("The Manager's log was not read to its end in time. Try again.")
			return restored, nil
		}
	}
}

// fileRecords reads the agent's records of the proxy's log, oldest first:
// its intents that may have been applied, and its modified records.
func (h *agentActivity) fileRecords(ctx context.Context, id string, since, created int64, out *agentActivityJSON) ([]auditlog.Record, error) {
	var recs []auditlog.Record
	refused := map[uint64]bool{}
	f := auditlog.Filter{Types: []string{auditlog.TypeIntent, auditlog.TypeOutcome, auditlog.TypeModified, auditlog.TypeGap}}
	end := time.Now().Add(agentReadTime)
	for before := uint64(0); ; {
		page, err := auditlog.Query(h.auditDir, f, before, 1000)
		if err != nil {
			return nil, err
		}
		older := false
		for _, r := range page.Records {
			switch {
			case r.TS < since:
				older = true
			case r.Type == auditlog.TypeOutcome:
				if r.Outcome == auditlog.OutcomeRefused {
					refused[r.Unit] = true
				}
			case r.Type == auditlog.TypeGap:
				out.incomplete("The proxy lost records of its log in this time: some changes may be missing.")
			case r.Agent == id && !refused[r.Seq]:
				if r.Omitted > 0 {
					out.incomplete("A record was too large to be logged in full: some changes are missing.")
				}
				recs = append(recs, r)
			}
		}
		if before = page.Next; before == 0 || older {
			break
		}
		if ctx.Err() != nil || time.Now().After(end) {
			out.incomplete("The log was not read to its end in time. Try again.")
			break
		}
	}
	first, ok, err := auditlog.FirstRecord(h.auditDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	// A log that was cut after the token was made, or (never cut) that began
	// after it, may not hold the agent's first changes.
	if ok && first.TS > since && (!auditlog.ZeroPrev(first.Prev) || created != 0 && first.TS > created) {
		out.incomplete("The log does not reach back to the agent's first changes.")
	}
	if h.watch != nil {
		if st := h.watch.status(false); !st.ChainOK || st.Enabled && !st.Healthy {
			out.incomplete("The proxy's audit log has a problem (see the People page): records may be missing.")
		}
	}
	slices.Reverse(recs)
	return recs, nil
}

type agentName struct {
	folder uint64
	name   string
}

// nameState is what the agent did to one name.
type nameState struct {
	path string
	// before: the file the name held before the agent's first change (0:
	// none). unknown: it held one, and the log does not say which.
	before, now uint64
	unknown     bool
	movedTo     string
	// kept: a link or a restore from the trash gave a file this name.
	kept bool
}

// trashedName reads a JuiceFS trash entry's name, "<folder>-<file>-<name>".
func trashedName(s string) (folder, ino uint64, name string, ok bool) {
	a, rest, _ := strings.Cut(s, "-")
	b, name, found := strings.Cut(rest, "-")
	folder, err := strconv.ParseUint(a, 10, 64)
	ino, ierr := strconv.ParseUint(b, 10, 64)
	return folder, ino, name, found && err == nil && ierr == nil
}

// replay follows the agent's units in order. own are the files the agent
// created.
func replay(recs []auditlog.Record) (names []agentName, states map[agentName]*nameState, own map[uint64]bool, inPlace []uint64) {
	states, own = map[agentName]*nameState{}, map[uint64]bool{}
	touch := func(k agentName, before uint64) *nameState {
		s := states[k]
		if s == nil {
			s = &nameState{before: before, now: before, path: fmt.Sprintf("folder %d/%s", k.folder, k.name)}
			states[k], names = s, append(names, k)
		}
		return s
	}
	var written []uint64
	for _, r := range recs {
		if r.Type == auditlog.TypeModified {
			if r.Count > 0 && r.NotCommitted == r.Count {
				continue
			}
			written = append(written, r.Inode)
			continue
		}
		var adds, removes []auditlog.Op
		trashed := map[agentName]uint64{}
		var entries []agentName
		for _, o := range r.Ops {
			switch {
			case o.Trash && o.Op == "add":
				if folder, ino, name, ok := trashedName(o.Name); ok {
					k := agentName{folder, name}
					trashed[k], entries = ino, append(entries, k)
				}
			case o.Trash:
			case o.Op == "add":
				adds = append(adds, o)
			default:
				removes = append(removes, o)
			}
		}
		// A replaced name has no "remove": the trash entry says it held a file.
		for _, k := range entries {
			touch(k, trashed[k]).now = 0
		}
		var gone []auditlog.Op
		for _, o := range removes {
			if _, deleted := trashed[agentName{o.Parent, o.Name}]; !deleted {
				gone = append(gone, o)
			}
		}
		rename := len(gone) == 1 && len(adds) == 1
		for _, o := range removes {
			k := agentName{o.Parent, o.Name}
			var moved uint64
			var to string
			if rename && gone[0] == o {
				moved, to = adds[0].Ino, adds[0].Path
			}
			_, seen := states[k]
			s := touch(k, moved)
			if !seen && moved == 0 && trashed[k] == 0 {
				s.unknown = true // removed with no trash entry
			}
			s.now, s.movedTo = 0, to
			if o.Path != "" {
				s.path = o.Path
			}
		}
		for _, o := range adds {
			s := touch(agentName{o.Parent, o.Name}, 0)
			s.now, s.movedTo = o.Ino, ""
			if o.Path != "" {
				s.path = o.Path
			}
			// Only a "create" makes a file: a link or a restore names one
			// that was there.
			switch r.Action {
			case "create":
				own[o.Ino] = true
			case "link", "restore":
				s.kept = true
			}
		}
	}
	for _, ino := range written {
		if !own[ino] && !slices.Contains(inPlace, ino) {
			inPlace = append(inPlace, ino)
		}
	}
	return names, states, own, inPlace
}

// fileChanges turns the records into the list of what changed, each with the
// version an undo would restore.
func (h *agentActivity) fileChanges(ctx context.Context, recs []auditlog.Record) []agentChange {
	out := []agentChange{}
	names, states, own, inPlace := replay(recs)
	liveAt := map[uint64]string{}
	for _, k := range names {
		if s := states[k]; s.now != 0 {
			liveAt[s.now] = s.path
		}
	}
	var view *voltrash.View
	var viewErr error = errors.New("this Manager has no version history")
	var rules voltrash.HistoryRules
	if h.api.history != nil {
		rules, _ = h.api.history.rules()
		view, viewErr = h.api.volTrash.reader()
	}
	for _, k := range names {
		s := states[k]
		c := agentChange{Path: s.path, Change: agentReplaced, ino: s.before}
		switch {
		case s.unknown:
			c.Change, c.Why = agentRemoved, "it was removed without a trash entry, so no version of it is kept"
		case s.kept && s.before == 0 && s.now != 0:
			c.Change, c.Why = agentCreated, "a name the agent gave a file that was there (a link, or one out of the Trash); an undo deletes nothing"
		case s.before == 0 && !own[s.now], s.before == s.now:
			// A passing name, back as it was, or where a file was moved to
			// (its former name says so).
			continue
		case s.before == 0:
			c.Change, c.Why = agentCreated, "a file the agent made stays; an undo deletes nothing"
		case liveAt[s.before] != "":
			c.Change, c.Why = agentMoved, "the file that was here is intact at "+liveAt[s.before]
		case s.now == 0:
			c.Change = agentRemoved
		}
		if c.Why == "" {
			if viewErr != nil {
				c.Why = "the version history cannot be read: " + viewErr.Error()
			} else if f, err := view.HistoryVersions(ctx, k.folder, k.name, &rules); err != nil {
				c.Why = "the version history of this folder cannot be read: " + err.Error()
			} else if i := slices.IndexFunc(f.Versions, func(v voltrash.Version) bool { return v.Ino == s.before }); i >= 0 {
				v := f.Versions[i]
				c.Version, c.ReplacedAt, c.Size = v.ID.String(), v.Replaced.UnixMilli(), v.Size
			} else {
				c.Why = "no version of it is in the history (folder not switched on, kind or size not kept, or it has left); look in the Trash"
				if s.movedTo != "" {
					c.Why = "the agent moved it to " + s.movedTo + "; " + c.Why
				}
			}
		}
		out = append(out, c)
	}
	for _, ino := range inPlace {
		out = append(out, agentChange{Path: fmt.Sprintf("file number %d", ino), Change: agentInPlace,
			Why: "a write into a file in place leaves no earlier version"})
	}
	return out
}

// undo restores the versions of a plan, one after the other, and answers when
// that has ended or, as the trash does, after some seconds.
func (h *agentActivity) undo(w http.ResponseWriter, r *http.Request, plan *agentActivityJSON, was *agentUndoRun) error {
	again, unsure := r.URL.Query().Get("again") == "1", r.URL.Query().Get("uncertain") == "1"
	var todo []agentChange
	versions, left := 0, 0
	for _, c := range plan.Files {
		if c.Version == "" {
			continue
		}
		versions++
		switch {
		case again || !c.Undone && (!c.Uncertain || unsure):
			todo = append(todo, c)
		case c.Uncertain:
			left++
		}
	}
	switch {
	case !h.api.haveHistory(w):
		return nil
	case plan.Partial:
		return failf(http.StatusConflict, "no automatic undo, the state before the agent is not known. %s Restore single files from Version history.", strings.Join(plan.Warnings, " "))
	case versions == 0:
		return failf(http.StatusConflict, "there is nothing an undo can bring back")
	case len(todo) == 0 && left > 0:
		return failf(http.StatusConflict, "%d file(s) may have a copy already, because the end of their restore is not on record. Look beside them; ?uncertain=1 restores them again", left)
	case len(todo) == 0:
		return failf(http.StatusConflict, "this agent's changes were undone already; ?again=1 makes the copies once more")
	}
	audit := h.catalogAudit()
	if audit == nil {
		return failf(http.StatusServiceUnavailable, "the catalog audit log is not configured; nothing was changed")
	}
	who := auditlog.Record{Principal: collectionAdminActor, Kind: "admin", Agent: plan.Agent}
	run, unit, err := h.begin(audit, who, len(todo), left, was)
	if err != nil {
		return err
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		// Not the request's context: closing the browser must not stop half
		// an undo.
		ctx, cancel := context.WithTimeout(context.Background(), historyCallWait)
		defer cancel()
		ok := 0
		for _, c := range todo {
			// Like every change, each restore is on record before it is made.
			rec := who
			rec.Action, rec.Inode, rec.Detail = agentUndoFileAction, c.ino, c.Path
			file, err := audit.intent(rec)
			if err == nil {
				c.RestoredAt, err = h.restore(ctx, c.Version)
				// With no outcome the record says what is so: not known.
				if !errors.Is(err, errRestoreUnknown) && !agentUndoLost(c.Path) {
					audit.outcome(file, who, err)
				}
			}
			if err != nil {
				c.Error = err.Error()
				log.Printf("manager: agent %s undo: %s: %v", plan.Agent, c.Path, err)
			} else {
				ok++
			}
			h.mu.Lock()
			run.Done, run.Restored = run.Done+1, append(run.Restored, c)
			if err != nil {
				run.Failed++
			}
			h.mu.Unlock()
		}
		var failed error
		if ok < len(todo) {
			failed = fmt.Errorf("incomplete: %d of %d versions restored, %d failed", ok, len(todo), len(todo)-ok)
		}
		audit.outcome(unit, who, failed)
		h.mu.Lock()
		run.Running = false
		h.mu.Unlock()
	}()
	code := http.StatusOK
	select {
	case <-ended:
	case <-time.After(agentUndoWait):
		code = http.StatusAccepted
	case <-r.Context().Done():
	}
	writeJSON(w, code, h.runOf(plan.Agent))
	return nil
}

// begin records the intent of an undo and makes it the agent's running one.
// was is the agent's run, not running, from before the plan was read: any
// other one now has started since, and the plan may restore what it did.
func (h *agentActivity) begin(audit *agentAudit, who auditlog.Record, total, left int, was *agentUndoRun) (*agentUndoRun, uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runs[who.Agent] != was {
		return nil, 0, failf(http.StatusConflict, "another undo of this agent started meanwhile; look again")
	}
	rec := who
	rec.Action, rec.Detail = agentUndoAction, fmt.Sprintf("restore %d versions as copies", total)
	unit, err := audit.intent(rec)
	if err != nil {
		return nil, 0, err
	}
	run := &agentUndoRun{Running: true, Total: total, Uncertain: left, Restored: []agentChange{}}
	h.runs[who.Agent] = run
	return run, unit, nil
}

// runOf is a copy of the agent's last undo of this Manager's run (nil: none).
func (h *agentActivity) runOf(id string) *agentUndoRun {
	h.mu.Lock()
	defer h.mu.Unlock()
	run := h.runs[id]
	if run == nil {
		return nil
	}
	cp := *run
	cp.Restored = slices.Clone(run.Restored)
	return &cp
}

// restore brings one version back as a copy, as POST /api/history/restore.
func (h *agentActivity) restore(ctx context.Context, versionID string) (string, error) {
	id, err := voltrash.ParseVersionID(versionID)
	if err != nil {
		return "", err
	}
	t := h.api.volTrash
	v, err := t.reader()
	if err != nil {
		return "", err
	}
	dir, state, err := v.Where(ctx, id.Folder)
	if err != nil {
		return "", err
	}
	if state != voltrash.FolderLive {
		dir = "/" + voltrash.RestoredVersionsDir
	}
	rules, _ := h.api.history.rules()
	req := voltrash.Request{Op: voltrash.OpHistoryRestore, Items: []voltrash.Item{{ID: versionID}}, History: &voltrash.HistoryRequest{Rules: rules}}
	release, stop, err := t.checkout(ctx, &req, []string{strings.TrimSuffix(dir, "/") + "/" + string(id.Name)})
	if err != nil {
		return "", err
	}
	op, err := t.start("version", 0, false, req, stop, release)
	if err != nil {
		return "", err
	}
	<-op.ended // the helper's run has its own limits
	reply := op.Reply
	switch {
	case reply.Err != nil && reply.Err.Code == voltrash.CodeInterrupt:
		// The helper stopped, maybe after it had made the copy.
		return "", fmt.Errorf("%w (%w)", errRestoreUnknown, reply.Err)
	case reply.Err != nil:
		return "", reply.Err
	case len(reply.Restored) != 1:
		return "", errRestoreUnknown
	case reply.Restored[0].Err != nil:
		return "", reply.Restored[0].Err
	}
	return h.api.userPath(reply.Restored[0].Path), nil
}
