package nfs

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// SpoolStatusResponse is the JSON shape served at /spool and consumed
// by the menu bar app + Manager UI. Exported so the Swift JSON decoder
// can reference the same key names via tags here.
// FolderConflictView is one folder renamed to a conflict name.
type FolderConflictView struct {
	Path         string `json:"path"`
	ConflictPath string `json:"conflict_path"`
	AtUnix       int64  `json:"at_unix"`
}

// FileConflictView is one save that is beside another version of its file.
type FileConflictView struct {
	Path         string `json:"path"`
	ConflictPath string `json:"conflict_path"`
	AtUnix       int64  `json:"at_unix"`
	// Unread: no program on this Mac has read the other version yet.
	Unread bool `json:"unread"`
}

type SpoolStatusResponse struct {
	Enabled         bool   `json:"enabled"`
	RecoveryEnabled *bool  `json:"recovery_enabled,omitempty"`
	Error           string `json:"error,omitempty"`
	PendingFiles    int    `json:"pending_files"`
	PendingSymlinks int    `json:"pending_symlinks"`
	// PendingFolders counts folders created by MKDIR that are not on the
	// server yet. FolderConflicts lists (newest first, at most 20) pending
	// folders renamed to a conflict name because the server had a file with
	// their name.
	PendingFolders int `json:"pending_folders"`
	// DrainPaused is set while the mount check has kept the drainer parked
	// for over 2 minutes: saved files stay on this Mac until it answers.
	DrainPaused     string               `json:"drain_paused,omitempty"`
	FolderConflicts []FolderConflictView `json:"folder_conflicts,omitempty"`
	// FileConflicts lists (newest first, at most 20) the saves that went to a
	// conflict copy. Each of them is an ordinary save, and none is a failed one.
	FileConflicts        []FileConflictView `json:"file_conflicts,omitempty"`
	PendingBytes         int64              `json:"pending_bytes"`
	InProgress           int64              `json:"in_progress"`
	Succeeded            int64              `json:"succeeded"`
	Failed               int64              `json:"failed"`
	Quarantined          int64              `json:"quarantined"`
	ReplacementConflicts int                `json:"replacement_conflicts"`
	ReplacementWaiting   int                `json:"replacement_waiting"`
	// SidecarsSkipped counts ._ AppleDouble rows completed WITHOUT writing a
	// backend file (the empty-sidecar elision, JM_DRAIN_SKIP_EMPTY_SIDECARS).
	//
	// Exposed because the elision was previously UNOBSERVABLE: the counter was
	// incremented and never surfaced, so "is it firing at all, and how often?"
	// could not be answered from outside the process. That cost a whole
	// investigation on 2026-08-19 — sidecars kept appearing on the backend and
	// the reasonable-sounding conclusion was that something re-created them.
	// It had simply never fired: those sidecars carried a 286-byte resource
	// fork, so the predicate correctly refused them. A counter you cannot read
	// invites exactly that kind of confident wrong answer.
	SidecarsSkipped int64 `json:"sidecars_skipped"`
	CapacityUsed    int64 `json:"capacity_used"`
	CapacityTotal   int64 `json:"capacity_total"`
	// StalledFiles counts listed entries flagged Stalled (see
	// SpoolEntryView.Stalled). FailedFiles counts the listed failed
	// rows — i.e. failed rows still relevant to the user (recoverable
	// data on disk, or failed recently), not all-time history.
	// OldestPendingAgeSec is the age of the oldest writing/ready/
	// draining row, so the UI can say "queued · 2h" without timestamp
	// math. All three are LB-5 stuck-spool affordance signals.
	StalledFiles int `json:"stalled_files"`
	// FailedFiles counts only rows that failed for a REASON WE SHOULD FIX.
	// DeclinedFiles counts terminal rows that are a policy decision — today the
	// derivative clobber guard preserving another producer's blob. Both are
	// drain_state=failed underneath; splitting them is the whole point, because
	// lumping them together made "the guard is working" look identical to "your
	// uploads are broken" (measured: failed_files=111, every one a decline).
	FailedFiles         int   `json:"failed_files"`
	DeclinedFiles       int   `json:"declined_files"`
	OldestPendingAgeSec int64 `json:"oldest_pending_age_sec"`
	// SuspectZeroTail counts listed entries flagged suspect_zero_tail (#104):
	// the entry finalized with unwritten hole(s) below its written size — the
	// interrupted preallocate-then-write download signature (drains FULL-SIZE
	// with a zero tail; Premiere black-frames it). Same listed-rows counting
	// convention as StalledFiles/FailedFiles. Detection-only surfacing — a
	// flagged entry's drain proceeded normally.
	SuspectZeroTail int `json:"suspect_zero_tail"`
	// StallWaiters is the number of writes currently PARKED in the capacity
	// stall (spool full, blocking for headroom). Offline reports the current
	// offline state. OfflineBufferFull is the derived UI trigger: while offline
	// and the spool is full with writes waiting, the app should surface
	// "Offline buffer full — N copies paused, reconnect to drain" instead of
	// letting the bare NFS NOSPC read as "your disk is full". (With the graceful
	// stall the copy pauses first, and fails only when nothing goes up for minutes
	// (capacityWaitDeadline), so this is the signal that tells the user WHY it
	// paused and what to do.)
	StallWaiters      int              `json:"stall_waiters"`
	Offline           bool             `json:"offline"`
	OfflineBufferFull bool             `json:"offline_buffer_full"`
	Entries           []SpoolEntryView `json:"entries"`
}

// SpoolEntryView is a single row's worth of UI-facing state.
type SpoolEntryView struct {
	Path             string `json:"path"`
	Size             int64  `json:"size"`
	OnServer         int64  `json:"on_server,omitempty"` // of a large save: in its hidden file already (front.go)
	DrainState       string `json:"drain_state"`
	DrainAttempts    int    `json:"drain_attempts"`
	LastError        string `json:"last_error,omitempty"`
	ReplacementState string `json:"replacement_state,omitempty"`
	UpdatedAtUnix    int64  `json:"updated_at_unix"`
	// AgeSec is now - updated_at, floored at 0.
	AgeSec int64 `json:"age_sec"`
	// Stalled means this entry is making no progress and won't without
	// intervention: a `writing` row quiescent beyond the sweeper's
	// escalation window (leaked handle — the sweeper will force-finalize
	// it, and /spool-recover?action=clear-stalled does so immediately),
	// or a ready/draining row whose drain_attempts already hit the
	// drainer's retry ceiling (it will only fail-permanent on its next
	// claim). Failed rows are NOT stalled — they get FailedFiles and the
	// retry-failed action instead.
	Stalled bool `json:"stalled"`
	// SuspectZeroTail flags a #104 zero-tail suspect (see the response-level
	// counter doc). SuspectZeroTailDetail carries the detector's compact JSON
	// {detected_at,size,contiguous,holes} verbatim for diagnose tooling;
	// omitted when clean (string omitempty — key-absent decodes fine in
	// Swift, unlike JSON null).
	SuspectZeroTail       bool   `json:"suspect_zero_tail"`
	SuspectZeroTailDetail string `json:"suspect_zero_tail_detail,omitempty"`
}

// SpoolStatusEntryCap caps the per-response entry list so menu-bar
// payloads stay small on a 1 Hz poll. Older rows live in SQLite for
// audit but are not returned via this endpoint.
const SpoolStatusEntryCap = 200

// SpoolStatusDoneTailWindow / SpoolStatusDoneTailCap bound the
// "recently finished" tail appended after the active rows. Done rows
// older than the window (or beyond the cap) are history — they live in
// SQLite until DeleteDone GC, but listing them in /spool made the UI
// show 46 rows with pending=0 (Phase-0 observation).
const (
	SpoolStatusDoneTailWindow = 5 * time.Minute
	SpoolStatusDoneTailCap    = 10
)

// SpoolStatusFailedRetention is how long a failed row with NO
// recoverable spool file stays listed (recent-error feedback). Failed
// rows whose spool file still exists are always listed — they are
// actionable via /spool-recover?action=retry-failed.
const SpoolStatusFailedRetention = time.Hour

// BuildSpoolStatus assembles the response struct from a live spool
// store + drainer. Either may be nil — that combination is the
// "spool not enabled" response. Returned error is non-nil only on
// SQL failure; the caller should still serialize the partial response
// in that case so the UI can render a degraded view.
func BuildSpoolStatus(spool *SpoolStore, drainer *Drainer) (SpoolStatusResponse, error) {
	if spool == nil {
		disabled := false
		return SpoolStatusResponse{
			Enabled:         false,
			RecoveryEnabled: &disabled,
			Error:           "spool not enabled (set JM_SPOOL_ENABLE=1 to opt in)",
			// Non-nil empty slice so the JSON is `"entries": []`, never null.
			// A nil Go slice marshals to JSON null, which makes Swift's
			// synthesized Codable throw valueNotFound and abort the whole
			// decode (the CacheStatus roots:null root cause). This disabled
			// branch is the COMMON case — the spool is opt-in.
			Entries: []SpoolEntryView{},
		}, nil
	}

	// Initialize Entries to a non-nil empty slice up front so even the early
	// error returns below (pending-stats / list failures) emit `"entries": []`
	// rather than null — same roots:null decode-abort guard as the branch above.
	resp := SpoolStatusResponse{Enabled: true, Entries: []SpoolEntryView{}}
	if drainer != nil && drainer.replacementDispatch != nil && drainer.replacementDispatch.resume != nil {
		enabled := drainer.replacementDispatch.enabled
		resp.RecoveryEnabled = &enabled
	}

	pendingFiles, pendingBytes, err := spool.Meta().PendingStats()
	if err != nil {
		resp.Error = "pending stats: " + err.Error()
		return resp, err
	}
	resp.PendingFiles = pendingFiles + spool.movesWaiting()
	resp.PendingBytes = pendingBytes
	links, err := spool.Meta().CountPendingSymlinks()
	if err != nil {
		resp.Error = "pending symlinks: " + err.Error()
		return resp, err
	}
	resp.PendingSymlinks = links
	resp.PendingFolders = spool.pendingDirCount()
	resp.DrainPaused = drainer.DrainPausedReason()
	if conflicts, cerr := spool.Meta().ListFolderConflicts(20); cerr == nil {
		for _, c := range conflicts {
			resp.FolderConflicts = append(resp.FolderConflicts, FolderConflictView{
				Path: c.OriginalPath, ConflictPath: c.ConflictPath, AtUnix: c.CreatedAt.Unix()})
		}
	}

	if conflicts, cerr := spool.Meta().ListFileConflicts(20); cerr == nil {
		for _, c := range conflicts {
			resp.FileConflicts = append(resp.FileConflicts, FileConflictView{
				Path: c.Path, ConflictPath: c.Copy, AtUnix: c.CreatedAt.Unix(), Unread: c.Unseen})
		}
	}

	used, total := spool.Capacity()
	resp.CapacityUsed = used
	resp.CapacityTotal = total

	// Offline-buffer-full signal (2026-06-15). With the graceful capacity stall
	// a full spool PAUSES writes instead of failing them, so the app needs an
	// explicit reason to show the user. OfflineBufferFull fires while offline
	// with writes parked in the stall — the cue to reconnect to drain.
	resp.StallWaiters = int(spool.StallWaiters())
	resp.Offline = pin.IsOffline()
	resp.OfflineBufferFull = resp.Offline && resp.StallWaiters > 0

	// QA-38: only fetch the rows the view actually renders (active + the
	// recent-done tail). The old ListAll() scanned the entire spool table —
	// which had grown to 44k+ rows — on every poll, burning CPU + GC and
	// wedging the mount. The loop below already discards done rows older than
	// SpoolStatusDoneTailWindow, so this is output-identical.
	rows, listErr := spool.Meta().ListForStatus(time.Now().Add(-SpoolStatusDoneTailWindow))
	if listErr != nil {
		resp.Error = "list entries: " + listErr.Error()
		// Continue — counters above are still useful for the UI.
	}
	dispositions, dispositionErr := spool.Meta().ReplacementDispositionsForStatus(rows)
	if dispositionErr != nil {
		resp.Error = "replacement dispositions: " + dispositionErr.Error()
		return resp, dispositionErr
	}
	publications, publicationErr := spool.Meta().ReplacementPublicationsForStatus(rows)
	if publicationErr != nil {
		resp.Error = "replacement status: " + publicationErr.Error()
		return resp, publicationErr
	}

	// maxAttempts mirrors the drainer's retry ceiling for the
	// attempts-exhausted stalled signal. With no drainer wired (status
	// built between Stop and Start) fall back to the DrainerConfig
	// default so the signal stays meaningful.
	maxAttempts := 5
	if drainer != nil {
		maxAttempts = drainer.maxAttempts
	}
	// escalateAfter is read the same way the sweeper reads it: set once
	// at construction (or by tests before concurrency starts).
	escalate := spool.escalateAfter
	now := time.Now()
	ageOf := func(updatedAt time.Time) int64 {
		sec := int64(now.Sub(updatedAt) / time.Second)
		if sec < 0 {
			sec = 0
		}
		return sec
	}

	views := make([]SpoolEntryView, 0)
	doneTail := make([]SpoolEntryView, 0)
	// countIfSuspect tallies the #104 response-level counter at each
	// list-append site, so it counts exactly the rows that passed the
	// relevance filters (the StalledFiles/FailedFiles convention: pre-cap,
	// listed-relevant rows only — an ancient unlisted failure doesn't count).
	countIfSuspect := func(v SpoolEntryView) {
		if v.SuspectZeroTail {
			resp.SuspectZeroTail++
		}
	}
	for _, r := range rows {
		unread, _ := spool.isUnread(r.ID)
		v := SpoolEntryView{
			Path:          r.NFSPath,
			Size:          r.Size,
			DrainState:    string(r.DrainState),
			DrainAttempts: r.DrainAttempts,
			LastError:     r.LastError,
			UpdatedAtUnix: r.UpdatedAt.Unix(),
			AgeSec:        ageOf(r.UpdatedAt),
			// #104 zero-tail suspect marker, persisted at finalize.
			SuspectZeroTail:       r.SuspectZeroTail != "",
			SuspectZeroTailDetail: r.SuspectZeroTail,
		}
		if e, ok := spool.LookupActive(r.NFSPath); ok && e.ID() == r.ID {
			v.OnServer = e.MovedBytes()
		}
		if disposition := dispositions[r.ID]; disposition != nil {
			v.ReplacementState = disposition.State
			switch disposition.State {
			case metadata.ReplacementWaitingWriter:
				resp.ReplacementWaiting++
			case metadata.ReplacementWriterChanged:
				resp.ReplacementConflicts++
			}
		}
		if p, ok := publications[r.ID]; ok {
			switch p.Phase {
			case metadata.ReplacementPublicationCommitted, metadata.ReplacementPublicationSettled, metadata.ReplacementPublicationCleaning:
				v.ReplacementState = "finishing"
			case metadata.ReplacementPublicationQueued, metadata.ReplacementPublicationIntent,
				metadata.ReplacementPublicationArming, metadata.ReplacementPublicationArmed:
				if v.ReplacementState == "" {
					switch {
					case resp.RecoveryEnabled != nil && !*resp.RecoveryEnabled:
						v.ReplacementState = "recovery_disabled"
					case resp.Offline:
						v.ReplacementState = "offline"
					case drainer != nil && drainer.replacementDispatch != nil && drainer.replacementDispatch.recentlyUnavailable(p):
						v.ReplacementState = "provider_unavailable"
					default:
						v.ReplacementState = "queued"
					}
				}
			}
		}
		if unread != "" {
			// It waits for its check after the start (spool_unread.go).
			v.DrainState, v.LastError, v.Stalled = string(metadata.DrainReady), unread, true
			resp.StalledFiles++
			if r.DrainState == metadata.DrainFailed { // else it is counted above
				resp.PendingFiles++
				resp.PendingBytes += v.Size
			}
			views = append(views, v)
			continue
		}
		switch r.DrainState {
		case metadata.DrainWriting, metadata.DrainReady, metadata.DrainDraining:
			if r.DrainState == metadata.DrainWriting {
				// `writing` rows persist size=0 until finalize; the live
				// index entry knows the real high-water mark. Overlay it
				// (the CancelForDelete pattern) so the UI never renders
				// "Zero KB" for an entry holding real bytes, and fold the
				// live bytes into pending_bytes so pending_files>0 with
				// pending_bytes=0 can't recur. In-memory lookup only — no
				// per-RPC cost, and /spool runs on the cold control plane.
				if e, ok := spool.index.Lookup(r.NFSPath); ok && e.ID() == r.ID {
					if we := e.WrittenEnd(); we > v.Size {
						resp.PendingBytes += we - v.Size
						v.Size = we
					}
					// Stalled: quiescent beyond the sweeper's escalation
					// window — only a leaked handle looks like this (the
					// same predicate escalateIfStuck enforces).
					if escalate > 0 && now.Sub(e.LastWrite()) >= escalate {
						v.Stalled = true
					}
					if why := e.whyWaiting(); why != "" {
						v.Stalled, v.LastError = false, why
					}
				} else if escalate > 0 && now.Sub(r.UpdatedAt) >= escalate {
					// A writing row with NO live index entry can never
					// finalize (nothing holds it); flag once it's old.
					v.Stalled = true
				}
			} else if r.DrainAttempts >= maxAttempts {
				// Retry budget exhausted — the row will only transition
				// to failed on its next claim; the UI should already be
				// offering recovery.
				v.Stalled = true
			}
			// A drain PAUSED after it already changed the server copy
			// (pauseIfServerCopyAtRisk) is flagged Stalled from its first
			// pause, so the menu shows its last_error ("server copy
			// incomplete — will retry ...") with no app change and no new
			// key in the contract's closed /spool schema.
			if isDrainPaused(r.LastError) {
				v.Stalled = true
			}
			if v.ReplacementState != "" {
				v.Stalled = false
			}
			if v.Stalled {
				resp.StalledFiles++
			}
			if v.AgeSec > resp.OldestPendingAgeSec {
				resp.OldestPendingAgeSec = v.AgeSec
			}
			countIfSuspect(v)
			views = append(views, v)

		case metadata.DrainFailed:
			// Failed rows are listed only while RELEVANT: spool file
			// still on disk (recoverable via retry-failed), or failed
			// recently (error feedback). Ancient failures with no data
			// are history, not UI rows. The os.Stat per failed row is
			// fine here — cold control-plane path, capped row count.
			// A row that was set aside has no size of its own, so the
			// size shown is that of the local copy.
			_, copyInfo := spool.localCopy(r)
			fileExists := copyInfo != nil
			if fileExists {
				v.Size = copyInfo.Size()
			}
			if fileExists || now.Sub(r.UpdatedAt) <= SpoolStatusFailedRetention {
				if isDeclinedReason(r.LastError) {
					resp.DeclinedFiles++
				} else {
					resp.FailedFiles++
				}
				countIfSuspect(v)
				views = append(views, v)
			}

		case metadata.DrainDone:
			// Recently-finished tail only (Phase-0 observation: 46
			// historical done rows listed with pending=0). `succeeded`
			// remains the all-time counter.
			if now.Sub(r.UpdatedAt) <= SpoolStatusDoneTailWindow {
				countIfSuspect(v)
				doneTail = append(doneTail, v)
			}
		}
	}
	views = append(views, spool.setAsideViews(&resp, ageOf)...)
	// Newest-first by SQL id (ListAll preserves insert order; reverse),
	// active rows first, then the recently-done tail.
	reverseViews := func(s []SpoolEntryView) {
		for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
			s[i], s[j] = s[j], s[i]
		}
	}
	reverseViews(views)
	reverseViews(doneTail)
	if len(doneTail) > SpoolStatusDoneTailCap {
		doneTail = doneTail[:SpoolStatusDoneTailCap]
	}
	views = append(views, doneTail...)
	if len(views) > SpoolStatusEntryCap {
		views = views[:SpoolStatusEntryCap]
	}
	resp.Entries = views

	if drainer != nil {
		m := drainer.Metrics()
		resp.InProgress = m.InFlight.Load()
		resp.Succeeded = m.DrainsSucceeded.Load()
		resp.Failed = m.DrainsFailed.Load()
		resp.Quarantined = m.Quarantined.Load()
		resp.SidecarsSkipped = m.SidecarsSkipped.Load()
	}

	return resp, listErr
}

// WriteSpoolStatusJSON is the HTTP-handler-friendly wrapper: serializes
// BuildSpoolStatus to w with the right Content-Type and status code.
// 503 when the spool is disabled (spool == nil), 500 on SQL failure
// (still emits the partial body so the UI can show degraded state),
// 200 on the happy path.
func WriteSpoolStatusJSON(w http.ResponseWriter, spool *SpoolStore, drainer *Drainer) {
	w.Header().Set("Content-Type", "application/json")
	resp, err := BuildSpoolStatus(spool, drainer)
	switch {
	case !resp.Enabled:
		w.WriteHeader(http.StatusServiceUnavailable)
	case err != nil:
		w.WriteHeader(http.StatusInternalServerError)
	}
	if encErr := json.NewEncoder(w).Encode(resp); encErr != nil {
		// Headers already flushed; best-effort. Tests assert payload
		// via direct call to BuildSpoolStatus, not via this writer.
		_ = encErr
	}
}

// Compile-time check: json.NewEncoder wants an io.Writer.
var _ io.Writer = (http.ResponseWriter)(nil)
