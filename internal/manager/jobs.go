// Package manager implements the JuiceMount control plane. SLICE 0
// of the manager roadmap covers the migrator's existing functionality
// — copy-into-JuiceFS via `juicefs sync` exposed as an HTTP API with
// SSE progress. Subsequent slices add overview, trash, destinations,
// backups (schedules), maintenance, and settings tabs.
//
// Consumed by juicemount-server which registers the routes on its
// existing metrics listener — single process, no cross-network plumbing.
package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// JobState is the public state of a sync job exposed via /api/jobs/...
type JobState string

const (
	JobPending  JobState = "pending"
	JobRunning  JobState = "running"
	JobDone     JobState = "done"
	JobError    JobState = "error"
	JobCanceled JobState = "canceled"
)

// ProgressEvent is one tick of a running job's progress. Emitted via
// SSE to subscribers and stored as the job's "last known state" so a
// late subscriber can fetch a snapshot via /api/jobs/{id}.
type ProgressEvent struct {
	Files     int64   `json:"files"`      // copied file count
	Bytes     int64   `json:"bytes"`      // copied byte count
	Errors    int64   `json:"errors"`     // failed entries
	Current   string  `json:"current"`    // last-seen current path
	ETASec    int64   `json:"eta_sec"`    // juicefs's ETA in seconds (-1 = unknown)
	BPS       float64 `json:"bps"`        // throughput, bytes per second
	UpdatedAt int64   `json:"updated_at"` // unix-ms
	// SkippedLinks counts symlinks the sync skipped because following
	// them would leave the sync root (absolute links, links out of the
	// tree); SkippedLinkSample names the first few.
	SkippedLinks      int64    `json:"skipped_links,omitempty"`
	SkippedLinkSample []string `json:"skipped_link_sample,omitempty"`
	// MetadataDump: for a backup of the volume, the metadata dump copied
	// beside the files, or why there was none (runJob).
	MetadataDump string `json:"metadata_dump,omitempty"`
}

// Job tracks the lifecycle of one sync invocation.
type Job struct {
	ID          string      `json:"id"`
	Source      string      `json:"source"`
	Destination string      `json:"destination"`
	Options     SyncOptions `json:"options"`
	State       JobState    `json:"state"`
	CreatedAt   int64       `json:"created_at"` // unix-ms
	StartedAt   int64       `json:"started_at"`
	FinishedAt  int64       `json:"finished_at"`
	// TotalBytes is the pre-computed source size from the UI's preview
	// pane, passed through on job creation. Used by the frontend to
	// render a real % progress bar (vs an indeterminate placeholder).
	// 0 means "unknown" — frontend falls back to indeterminate display.
	TotalBytes int64 `json:"total_bytes"`
	// Direction the job was created in (in/out/between). Persisted so
	// resume after a restart re-submits with the correct direction
	// rather than relying on path-based inference (which breaks for
	// Between once slice-4 lands). Empty/missing on records written
	// before slice-1 — caller treats empty as DirectionIn.
	Direction Direction `json:"direction,omitempty"`
	// ScheduleName is the SLICE-5 annotation for jobs the scheduler
	// goroutine submits. Empty for ad-hoc UI-driven jobs. The Migrations
	// tab UI uses this to render a "scheduled by <name>" tag so users
	// can distinguish ad-hoc imports from recurring backups in the same
	// job list.
	ScheduleName string        `json:"schedule_name,omitempty"`
	Last         ProgressEvent `json:"last"`
	Error        string        `json:"error,omitempty"`

	// runtime-only — not serialized
	cancel    context.CancelFunc `json:"-"`
	listeners []chan ProgressEvent
	mu        sync.Mutex
	// extraEnv carries credential-bearing KEY=VALUE pairs derived from
	// a saved destination profile. NEVER serialized — surviving a
	// process restart would defeat the encrypted-at-rest design from
	// SLICE 4. After a crash, scheduled jobs that were running re-fire
	// on the next tick (and re-derive env from the live profile).
	extraEnv []string
}

// SyncFunc is the signature of a "run one sync" implementation. The
// default is RunSync (which invokes `juicefs sync` via exec). Tests
// override this to mock the subprocess.
//
// extraEnv carries additional KEY=VALUE pairs that the runner appends
// to cmd.Env at exec time. SLICE-5 uses this to ship destination-profile
// credentials (ACCESS_KEY, SECRET_KEY, SFTP_PASSWORD, etc.) into the
// juicefs sync subprocess WITHOUT putting them on argv — secrets in
// argv would leak to any local user via `ps aux`. Pre-SLICE-5 callers
// pass nil; the runner treats nil and empty identically.
type SyncFunc func(ctx context.Context, juicefsBin string, spec RunSyncSpec, source, destination string, opts SyncOptions, extraEnv []string, progress chan<- ProgressEvent) error

// JobManager owns all jobs in this process. Single-worker for v1.
type JobManager struct {
	juicefsBin string
	spec       RunSyncSpec // destination-resolution config

	// runner is the underlying sync implementation. Defaults to
	// RunSync; set via SetRunner() for tests.
	runner SyncFunc

	// stateFileLoaded guards SetStateFile against repeated loads.
	// Without this, a second SetStateFile call (defensive or
	// accidental) would re-read the on-disk snapshot and clobber any
	// jobs submitted since the first call. Set once in SetStateFile.
	stateFileLoaded bool
	// stateWarning is set when state.json could not be read at startup
	// (corrupt JSON): the saved schedules and history did not load. The raw
	// file is kept beside it (state.json.corrupt.<ts>). Shown in Overview.
	stateWarning string
	// stateBlocked: state.json could not be read or parsed at startup. The
	// file is never replaced (saveStateLocked is a no-op) until an operator
	// repairs or removes it and restarts the Manager.
	stateBlocked bool

	// stateFile is an optional JSON file the manager loads on startup
	// and writes after every job state transition. Bind-mount the
	// containing dir to make job history survive container restart.
	// Empty = no persistence (jobs vanish on process exit).
	stateFile string

	mu     sync.RWMutex
	jobs   map[string]*Job
	order  []string
	active *Job

	// destinations is the SLICE-4 hook for the encrypted-at-rest
	// destinations store. Nil until SetDestinations wires one in. When
	// non-nil, saveStateLocked asks the store for its on-disk rows and
	// SetStateFile hands over any v1/v2 destinations slice it loaded.
	//
	// The interface keeps state.go and destinations.go in the same
	// package without forcing JobManager to import a concrete
	// DestinationStore type — Go's structural interface satisfaction
	// avoids the circular reference that would otherwise crop up.
	destinations destinationStore

	// pendingDestinations buffers rows loaded by SetStateFile when no
	// destinations store was attached yet. SetDestinations drains it
	// into the store the moment one is wired in. Without this buffer
	// the normal Register order (SetStateFile, then SetDestinations)
	// would silently drop every persisted destination on startup.
	pendingDestinations []destinationsState

	// schedules is the SLICE-5 hook for the cron-scheduled Backups
	// store. Same pattern as destinations — opaque interface, plus a
	// pending buffer so SetStateFile-then-SetSchedules in Register
	// doesn't drop persisted schedules.
	schedules        scheduleStore
	pendingSchedules []scheduleState

	// maintenanceSchedules is the per-lever GC/FSCK/compact cron store.
	// Same pending-buffer dance as schedules so a state-file load before
	// the store is attached doesn't drop persisted rows.
	maintenanceSchedules  maintenanceScheduleStore
	pendingMaintSchedules []maintenanceScheduleRow

	// settings is the SLICE-8 hook for the per-instance Settings store
	// (per-job defaults, theme, log retention, etc.). Same lifecycle
	// pattern as destinations/schedules — Register attaches the store
	// after construction and the persistence callback writes back
	// through SaveState on every mutation.
	//
	// pendingSettings buffers the row loaded by SetStateFile when no
	// store was attached yet. SetSettings drains it the moment one is
	// wired in. Without this buffer the normal Register order
	// (SetStateFile, then SetSettings) would silently drop the
	// persisted settings on startup.
	settings        settingsStore
	pendingSettings *settingsState

	// smartFolders is the experimental smart-folder service
	// (smartfolders.go), nil unless JM_SMART_FOLDERS=on. StopAll stops it
	// after cancelling jobs and before the FUSE mount goes away.
	smartFolders interface{ Stop() }
	// stoppers end background loops StopAll owns (the people sync).
	stoppers []func()
}

// destinationStore is the minimum surface JobManager needs to keep the
// destinations slice in sync with the on-disk state file. Implemented
// by destinationStore in destinations.go.
type destinationStore interface {
	// snapshot returns the encrypted-at-rest rows to persist.
	snapshot() []destinationsState
	// load installs the destinations slice read from disk on startup.
	load(rows []destinationsState)
}

// scheduleStore is the SLICE-5 counterpart. Same shape as
// destinationStore — opaque to JobManager so the schedules.go file
// owns its own persistence/lifecycle.
type scheduleStore interface {
	snapshot() []scheduleState
	load(rows []scheduleState)
	// jobsChanged settles history rows of ended jobs. Called without m.mu.
	jobsChanged()
	Stop()
}

// maintenanceScheduleStore is the per-lever maintenance cron counterpart.
// Opaque to JobManager — maintenance_schedule.go owns its lifecycle.
type maintenanceScheduleStore interface {
	snapshot() []maintenanceScheduleRow
	load(rows []maintenanceScheduleRow)
	Stop()
}

// settingsStore is the SLICE-8 counterpart. Same shape as
// destinationStore — opaque to JobManager so settings.go owns its own
// persistence/lifecycle. snapshot returns a pointer (not a value) so a
// nil result means "no settings configured yet, omit from state file"
// — matches the persistedState.Settings pointer + omitempty contract.
type settingsStore interface {
	snapshot() *settingsState
	load(s *settingsState)
}

// persistedState is what we serialize to disk. Mirrors the in-memory
// shape but only the JSON-tagged fields of Job (no runtime mutex /
// listener slices). order preserves submission order across restarts.
//
// SLICE 4 extends this with schema_version + destinations (see state.go
// and destinations.go). v1 files have no schema_version and no
// destinations field; the json decoder leaves them at the zero value
// and we treat that as v1. On save we always write schema_version=2 so
// reading an old file and writing it back implicitly upgrades it.
type persistedState struct {
	SchemaVersion int                 `json:"schema_version,omitempty"`
	Jobs          map[string]*Job     `json:"jobs"`
	Order         []string            `json:"order"`
	Destinations  []destinationsState `json:"destinations,omitempty"`
	// SLICE 5: cron-scheduled Backups. omitempty so a fresh install
	// without schedules doesn't pollute the state file with an empty
	// array — the loader treats missing == nil == zero schedules
	// identically. Schema version stays at 2 because v2 readers tolerate
	// unknown keys (Go's json.Unmarshal leaves them at zero values).
	Schedules []scheduleState `json:"schedules,omitempty"`
	// Per-lever maintenance schedules (GC/FSCK/compact-meta on a cron).
	// omitempty + additive to v2, same convention as Schedules.
	MaintenanceSchedules []maintenanceScheduleRow `json:"maintenance_schedules,omitempty"`
	// SLICE 8: per-instance Settings. Pointer + omitempty so that a v1
	// or unseeded v2 state file (no settings key) decodes to nil. The
	// Settings handler treats nil as "use code defaults" — GET returns
	// the hard-coded defaults rather than a half-populated row. The
	// first PUT materializes a settingsState and from that point on the
	// state file carries the configured values.
	Settings *settingsState `json:"settings,omitempty"`
	// Permissions rule #0 — the default owner migrated data is chowned to
	// (RunSyncSpec.OwnerUID). Pointer + omitempty so a v1/unseeded-v2 file
	// (no mount_owner key) decodes to nil = "use the --mount-owner flag that
	// seeded the spec". Schema stays v2 (v2 readers tolerate unknown keys,
	// same as settings/schedules). Grows into a permissions.rules[] list
	// later, with this as rule #0.
	MountOwner *mountOwnerState `json:"mount_owner,omitempty"`
}

// mountOwnerState is the on-disk form of the default migration owner.
// GID == -1 encodes "leave group unchanged" (see chownSpec, sync.go).
type mountOwnerState struct {
	UID int `json:"uid"`
	GID int `json:"gid"`
}

// NewJobManager constructs a JobManager. juicefsBin is the path to
// the juicefs CLI (or just "juicefs" for PATH lookup). spec controls
// destination URL resolution — see RunSyncSpec doc.
func NewJobManager(juicefsBin string, spec RunSyncSpec) *JobManager {
	return &JobManager{
		juicefsBin: juicefsBin,
		spec:       spec,
		runner:     runJob,
		jobs:       make(map[string]*Job),
	}
}

// legacyStateFile is the SLICE 0 fallback path: if the configured
// state file doesn't exist yet, we also check the pre-rename location
// (/var/lib/migrator/jobs.json from the migrator era) so a one-release
// in-place upgrade carries job history forward without manual copying.
// Going forward, writes always go to the new path (state file as
// configured, typically /var/lib/manager/state.json). The fallback
// path is read-only; we never write back to it.
const legacyStateFile = "/var/lib/migrator/jobs.json"

// SetStateFile enables JSON persistence at the given path and loads
// any existing history immediately. Idempotent — repeated calls after
// the first are no-ops (guarded by m.stateFileLoaded) so a defensive
// or accidental second call cannot clobber the in-memory state with a
// stale on-disk snapshot. Empty path is a no-op — useful for the
// default "ephemeral" mode.
//
// SLICE 0 backward-compat: if the configured path doesn't exist but
// the legacy migrator-era path (/var/lib/migrator/jobs.json) does,
// we load from the legacy path and write going forward to the new
// path. Logs a one-shot migration line so the operator sees it
// happened.
//
// Jobs that were Running or Pending at the moment the previous process
// died are marked as JobError on load with the reason "interrupted by
// container restart" — they're not auto-resumed (the user can hit the
// Resume button in the UI if they want to).
func (m *JobManager) SetStateFile(path string) {
	if path == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stateFileLoaded {
		// Already loaded once — refuse to re-read from disk (would
		// clobber any jobs submitted since the first call). Allow the
		// path to be updated for the write side only if it matches
		// what we already set; ignore mismatches.
		return
	}
	m.stateFileLoaded = true
	m.stateFile = path
	data, err := os.ReadFile(path)
	if err != nil && os.IsNotExist(err) && path != legacyStateFile {
		// Fall back to the pre-rename location for one-release compat.
		legacyData, legacyErr := os.ReadFile(legacyStateFile)
		if legacyErr == nil {
			log.Printf("manager: state file %s missing; migrating job history from legacy path %s (will write to new path going forward)", path, legacyStateFile)
			data = legacyData
			err = nil
		}
	}
	if err != nil {
		if !os.IsNotExist(err) {
			// Unreadable (permissions, I/O error, a directory in the way):
			// the saved state may be intact, so never replace it.
			m.stateWarning = fmt.Sprintf("state file %s could not be read (%v): saved backup and maintenance schedules, destinations and job history were NOT loaded, "+
				"and nothing is saved until the file is readable again (fix it, then restart the Manager)", path, err)
			m.stateBlocked = true
			log.Printf("manager: CRITICAL: %s", m.stateWarning)
		}
		return
	}
	var s persistedState
	if err := json.Unmarshal(data, &s); err != nil {
		// Whether or not a copy could be made, the original is never
		// replaced: a background save (a schedule run, a job) must not
		// turn a repairable file into an empty one.
		m.stateWarning, _ = quarantineCorruptState(path, data, err)
		m.stateBlocked = true
		return
	}
	for _, j := range s.Jobs {
		if j == nil {
			continue
		}
		// Crash recovery: any job that was running/pending pre-restart
		// is orphaned. Promote to error so the UI surfaces it (with
		// the Resume button enabled).
		if j.State == JobRunning || j.State == JobPending {
			j.State = JobError
			if j.Error == "" {
				j.Error = "interrupted by container restart"
			}
			if j.FinishedAt == 0 {
				j.FinishedAt = time.Now().UnixMilli()
			}
		}
		m.jobs[j.ID] = j
	}
	m.order = s.Order
	// SLICE 4: hand any destinations rows from the loaded state to the
	// destinations store if one's already attached. If none is attached
	// yet (typical — SetStateFile usually runs before SetDestinations
	// in Register), the rows stay buffered in m.pendingDestinations
	// until SetDestinations wires up.
	if m.destinations != nil {
		m.destinations.load(s.Destinations)
	} else {
		m.pendingDestinations = s.Destinations
	}
	// SLICE 5: same dance for schedules. SetSchedules drains the buffer.
	if m.schedules != nil {
		m.schedules.load(s.Schedules)
	} else {
		m.pendingSchedules = s.Schedules
	}
	// Same dance for the per-lever maintenance schedules.
	if m.maintenanceSchedules != nil {
		m.maintenanceSchedules.load(s.MaintenanceSchedules)
	} else {
		m.pendingMaintSchedules = s.MaintenanceSchedules
	}
	// SLICE 8: same pattern for settings. The settingsStore.load
	// contract distinguishes nil (no settings persisted yet — use code
	// defaults) from a non-nil row, so we pass s.Settings through
	// without materializing a zero value here.
	if m.settings != nil {
		m.settings.load(s.Settings)
	} else {
		m.pendingSettings = s.Settings
	}
	// Permissions rule #0: a runtime-SET default owner (persisted) wins over
	// the --mount-owner flag that seeded m.spec in NewJobManager — the flag
	// is only the bootstrap default. Applied directly to m.spec, the field
	// applyPostSyncPermissions reads per migration job.
	if s.MountOwner != nil {
		m.spec.OwnerUID = s.MountOwner.UID
		m.spec.OwnerGID = s.MountOwner.GID
	}
	// Log v1→v2 schema upgrades distinctly so an operator can spot
	// them in startup logs without diffing the state file.
	if s.SchemaVersion == 0 {
		log.Printf("manager: state file %s is v1 (no schema_version); will upgrade to v%d on next save", path, schemaVersion)
	}
	log.Printf("manager: loaded %d jobs from %s", len(m.jobs), path)
}

// SaveState atomically writes the current in-memory state (jobs +
// destinations snapshot) to the state file. Safe to call from any
// goroutine — acquires m.mu internally. No-op when no state file was
// configured. Used by the destinations store as the persistence
// callback after every CRUD mutation.
func (m *JobManager) SaveState() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveStateLocked()
}

// SetDestinations attaches the destinations store to the JobManager so
// (a) saveStateLocked can persist its rows on every state change, and
// (b) any rows already loaded from disk via SetStateFile get handed
// over. Called once during Register after both the JobManager and the
// destinations store are constructed.
func (m *JobManager) SetDestinations(d destinationStore) {
	m.mu.Lock()
	m.destinations = d
	pending := m.pendingDestinations
	m.pendingDestinations = nil
	m.mu.Unlock()
	if d != nil && pending != nil {
		d.load(pending)
	}
}

// SetSchedules attaches the schedule store. Mirrors SetDestinations —
// drains any pending rows the state-file loader buffered before the
// store was attached.
func (m *JobManager) SetSchedules(s scheduleStore) {
	m.mu.Lock()
	m.schedules = s
	pending := m.pendingSchedules
	m.pendingSchedules = nil
	m.mu.Unlock()
	if s != nil && pending != nil {
		s.load(pending)
		// Runs the last process did not finish have ended (SetStateFile).
		s.jobsChanged()
		m.SaveState()
	}
}

// settleSchedules tells the schedule store that a job ended. Caller must not
// hold m.mu or a job's lock.
func (m *JobManager) settleSchedules() {
	m.mu.RLock()
	s := m.schedules
	m.mu.RUnlock()
	if s != nil {
		s.jobsChanged()
	}
}

// SetMaintenanceSchedules attaches the per-lever maintenance cron store.
// Mirrors SetSchedules — drains any pending rows the state-file loader
// buffered before the store was attached.
func (m *JobManager) SetMaintenanceSchedules(s maintenanceScheduleStore) {
	m.mu.Lock()
	m.maintenanceSchedules = s
	pending := m.pendingMaintSchedules
	m.pendingMaintSchedules = nil
	m.mu.Unlock()
	if s != nil && pending != nil {
		s.load(pending)
	}
}

// SetSettings attaches the settings store. Mirrors SetDestinations /
// SetSchedules — drains any pending row the state-file loader buffered
// before the store was attached. nil pending stays nil (the store's
// load contract treats nil as "no settings configured yet").
func (m *JobManager) SetSettings(s settingsStore) {
	m.mu.Lock()
	m.settings = s
	pending := m.pendingSettings
	m.pendingSettings = nil
	m.mu.Unlock()
	if s != nil {
		// Always call load — even with nil pending — so the store sees
		// the canonical startup signal exactly once. The store treats
		// nil as "use code defaults"; identical to the loader path
		// when no settings key was in the state file.
		s.load(pending)
	}
}

// MountOwner returns the live default migration owner (Permissions rule #0):
// the uid:gid applyPostSyncPermissions chowns a migration's destination to.
// Reads the same m.spec field the migration consumes, so the Permissions tab
// shows the EFFECTIVE owner — the --mount-owner flag default until the first
// SET, the persisted value thereafter. gid < 0 = "leave group unchanged".
func (m *JobManager) MountOwner() (uid, gid int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.spec.OwnerUID, m.spec.OwnerGID
}

// SetMountOwner updates the default migration owner and persists it. Takes
// effect on the next submitted job (run re-reads m.spec under lock). gid < 0
// leaves the group unchanged (chownSpec semantics).
func (m *JobManager) SetMountOwner(uid, gid int) {
	m.mu.Lock()
	m.spec.OwnerUID = uid
	m.spec.OwnerGID = gid
	m.saveStateLocked()
	m.mu.Unlock()
}

// saveStateLocked atomically writes the current jobs map + order to
// stateFile. Caller must hold m.mu (any level). Best-effort — logs
// errors but never blocks the caller; persistence is convenience, not
// correctness-critical.
func (m *JobManager) saveStateLocked() {
	if m.stateFile == "" || m.stateBlocked {
		return
	}
	// Snapshot under read of each job's mutex so we don't catch a
	// half-written field. The outer m.mu (caller-held) already
	// excludes concurrent map writes.
	out := persistedState{
		SchemaVersion: schemaVersion,
		Jobs:          make(map[string]*Job, len(m.jobs)),
		Order:         append([]string(nil), m.order...),
	}
	if m.destinations != nil {
		out.Destinations = m.destinations.snapshot()
	} else if m.pendingDestinations != nil {
		// Round-trip: if a v1/v2 file was loaded before any destinations
		// store was attached, keep the rows intact in the next write so
		// an early save doesn't wipe them.
		out.Destinations = append([]destinationsState(nil), m.pendingDestinations...)
	}
	if m.schedules != nil {
		out.Schedules = m.schedules.snapshot()
	} else if m.pendingSchedules != nil {
		out.Schedules = append([]scheduleState(nil), m.pendingSchedules...)
	}
	if m.maintenanceSchedules != nil {
		out.MaintenanceSchedules = m.maintenanceSchedules.snapshot()
	} else if m.pendingMaintSchedules != nil {
		out.MaintenanceSchedules = append([]maintenanceScheduleRow(nil), m.pendingMaintSchedules...)
	}
	// SLICE 8: persist settings if a store is wired, else round-trip
	// any pending row so an early save (e.g. before SetSettings has
	// fired in Register's ordering window) doesn't blank the settings
	// key. Same round-trip discipline as destinations/schedules.
	if m.settings != nil {
		out.Settings = m.settings.snapshot()
	} else if m.pendingSettings != nil {
		cp := *m.pendingSettings
		out.Settings = &cp
	}
	// Persist the runtime default owner iff a real (non-root) owner is set,
	// so an unset spec never writes a misleading mount_owner:{0,-1}.
	if m.spec.OwnerUID > 0 {
		out.MountOwner = &mountOwnerState{UID: m.spec.OwnerUID, GID: m.spec.OwnerGID}
	}
	for id, j := range m.jobs {
		j.mu.Lock()
		// Shallow copy by value so we don't serialize the mutex.
		// extraEnv is deliberately NOT carried over — that field is
		// runtime-only (it holds plaintext credentials) and persisting
		// it would defeat the encrypted-at-rest design from SLICE 4.
		snap := Job{
			ID:           j.ID,
			Source:       j.Source,
			Destination:  j.Destination,
			Options:      j.Options,
			State:        j.State,
			CreatedAt:    j.CreatedAt,
			StartedAt:    j.StartedAt,
			FinishedAt:   j.FinishedAt,
			TotalBytes:   j.TotalBytes,
			Direction:    j.Direction,
			ScheduleName: j.ScheduleName,
			Last:         j.Last,
			Error:        j.Error,
		}
		j.mu.Unlock()
		out.Jobs[id] = &snap
	}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		log.Printf("manager: marshal state: %v", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(m.stateFile), 0o755); err != nil {
		log.Printf("manager: mkdir state dir: %v", err)
		return
	}
	// Temp file in the same directory, fsync, 0600, rename, then fsync of
	// the directory: a crash leaves the old file or the new one, never a
	// torn one. The file holds encrypted destination credentials and job
	// paths, so it is owner-only.
	if err := writeFileAtomic0600Durable(m.stateFile, data); err != nil {
		log.Printf("manager: write state %s: %v", m.stateFile, err)
	}
}

// StateWarning returns why saved state did not load at startup ("" = fine).
// While it is set, nothing is saved to the state file.
func (m *JobManager) StateWarning() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stateWarning
}

// quarantineCorruptState keeps a copy of an unreadable state file as
// <path>.corrupt.<unix-ms> (0600) before the Manager starts from defaults and
// its next save replaces the original, logs loudly, and returns the text for
// the Overview warning (kept: false when no durable copy could be made). The saved backup schedules, maintenance schedules and
// destinations are in that copy; an operator can repair the JSON and put it
// back.
func quarantineCorruptState(path string, data []byte, parseErr error) (warning string, kept bool) {
	dest := fmt.Sprintf("%s.corrupt.%d", path, time.Now().UnixMilli())
	msg := fmt.Sprintf("state file %s is not valid JSON (%v): saved backup and maintenance schedules, destinations and job history were NOT loaded", path, parseErr)
	const tail = ". Nothing is saved until you repair or remove the file and restart the Manager; the default weekly compact stays off meanwhile"
	// Durable: the copy counts only when it and its directory entry are synced.
	if err := writeFileAtomic0600Durable(dest, data); err != nil {
		log.Printf("manager: CRITICAL: %s; could not keep a copy at %s: %v", msg, dest, err)
		return msg + "; the damaged file could not be copied aside (" + err.Error() + "), so it is left untouched" + tail, false
	}
	log.Printf("manager: CRITICAL: %s; the damaged file is kept at %s", msg, dest)
	return msg + "; the damaged file is kept at " + dest + tail, true
}

// SetRunner swaps the underlying sync implementation. Test-only.
func (m *JobManager) SetRunner(fn SyncFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runner = fn
}

// Submit queues a job. Returns the assigned ID. If the manager has
// no active job, kicks it off immediately on a background goroutine.
// totalBytes is the pre-computed source size (from the UI's preview
// scan); pass 0 for unknown.
func (m *JobManager) Submit(source, destination string, opts SyncOptions, totalBytes int64, direction Direction) (*Job, error) {
	return m.SubmitWithEnv(source, destination, opts, totalBytes, direction, "", nil)
}

// SubmitWithEnv is the SLICE-5 variant of Submit that accepts extra env
// vars (destination-profile credentials) and an optional scheduleName
// annotation. extraEnv flows through to the runner via Job.extraEnv (a
// runtime-only field — never persisted, so a restart-then-resume cycle
// doesn't carry secrets across process boundaries). scheduleName is
// stored on the persisted Job so the UI can group scheduled jobs by
// their schedule.
//
// All ad-hoc UI-driven jobs go through Submit (which forwards with
// nil env + empty schedule); SLICE-5 schedules and SLICE-4 saved-
// destination migrations go through SubmitWithEnv.
func (m *JobManager) SubmitWithEnv(source, destination string, opts SyncOptions, totalBytes int64, direction Direction, scheduleName string, extraEnv []string) (*Job, error) {
	if direction == "" {
		direction = DirectionIn
	}
	id := newJobID()
	j := &Job{
		ID:           id,
		Source:       source,
		Destination:  destination,
		Options:      opts,
		State:        JobPending,
		CreatedAt:    time.Now().UnixMilli(),
		TotalBytes:   totalBytes,
		Direction:    direction,
		ScheduleName: scheduleName,
		extraEnv:     extraEnv,
	}
	m.mu.Lock()
	m.jobs[id] = j
	m.order = append(m.order, id)
	canStart := m.active == nil
	if canStart {
		m.active = j
	}
	m.saveStateLocked()
	m.mu.Unlock()
	if canStart {
		go m.run(j)
	}
	return j, nil
}

// Get returns a snapshot of a job by ID, or nil if not found.
// The returned *Job has its own mutex; use GetState/GetLast to read
// fields that may be mutated by the runner goroutine.
func (m *JobManager) Get(id string) *Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.jobs[id]
}

// scheduleWaits reports whether a run of the schedule is still in the queue.
func (m *JobManager) scheduleWaits(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, j := range m.jobs {
		if j.ScheduleName == name && j.GetState() == JobPending {
			return true
		}
	}
	return false
}

// GetState returns the current state of a job, acquired under the
// job's own lock. Safe to call from any goroutine.
func (j *Job) GetState() JobState {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.State
}

// GetSnapshot returns a copy of the job's current externally-visible
// state for safe serialization. Holds j.mu briefly.
func (j *Job) GetSnapshot() Job {
	j.mu.Lock()
	defer j.mu.Unlock()
	// Copy by value; listeners + cancel + mu are zero-valued in the
	// returned struct. Must include EVERY json-serialized field — this
	// snapshot is what the /api/jobs handlers marshal, so an omission
	// silently drops that field from the API (e.g. schedule_name).
	return Job{
		ID:           j.ID,
		Source:       j.Source,
		Destination:  j.Destination,
		Options:      j.Options,
		State:        j.State,
		CreatedAt:    j.CreatedAt,
		StartedAt:    j.StartedAt,
		FinishedAt:   j.FinishedAt,
		TotalBytes:   j.TotalBytes,
		Direction:    j.Direction,
		ScheduleName: j.ScheduleName,
		Last:         j.Last,
		Error:        j.Error,
	}
}

// List returns all jobs in insertion order.
func (m *JobManager) List() []*Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Job, 0, len(m.order))
	for _, id := range m.order {
		if j, ok := m.jobs[id]; ok {
			out = append(out, j)
		}
	}
	return out
}

// Cancel stops a running or pending job by ID. Returns true if the
// job existed and was cancellable.
func (m *JobManager) Cancel(id string) bool { return m.cancelJob(id, "") }

// cancelJob is Cancel with the reason when it was not the user.
func (m *JobManager) cancelJob(id, reason string) bool {
	m.mu.Lock()
	j, ok := m.jobs[id]
	m.mu.Unlock()
	if !ok {
		return false
	}
	j.mu.Lock()
	canceled := false
	switch j.State {
	case JobPending, JobRunning:
		if j.cancel != nil {
			j.cancel()
		}
		j.State = JobCanceled
		j.Error = reason
		j.FinishedAt = time.Now().UnixMilli()
		j.Last = mergeProgress(j.Last, ProgressEvent{
			Files:     j.Last.Files,
			Bytes:     j.Last.Bytes,
			Errors:    j.Last.Errors,
			Current:   j.Last.Current,
			ETASec:    -1,
			UpdatedAt: j.FinishedAt,
		})
		j.notifyListenersLocked(j.Last)
		j.closeListenersLocked()
		canceled = true
	}
	j.mu.Unlock()
	if canceled {
		// Pending cancellations have no runner completion path to persist them;
		// running cancellations should be durable immediately rather than only
		// after the subprocess notices its context. Do not hold j.mu here because
		// saveStateLocked snapshots every job under that same lock.
		m.settleSchedules()
		m.mu.Lock()
		m.saveStateLocked()
		m.mu.Unlock()
	}
	return canceled
}

// Subscribe returns a channel that receives every subsequent
// ProgressEvent for the job, and a cleanup func the caller must
// invoke when done. Buffered with a small backlog so a slow consumer
// doesn't block the runner; events drop on overflow.
func (m *JobManager) Subscribe(id string) (<-chan ProgressEvent, func(), bool) {
	j := m.Get(id)
	if j == nil {
		return nil, nil, false
	}
	ch := make(chan ProgressEvent, 32)
	j.mu.Lock()
	last := j.Last
	terminal := j.State == JobDone || j.State == JobError || j.State == JobCanceled
	// Every subscriber gets one immediate snapshot, even when the runner emitted
	// no progress events (for example an empty migration that completed before
	// the browser opened its SSE stream). Use the lifecycle timestamp so this is
	// a real point-in-time state, not an all-zero placeholder.
	if last.UpdatedAt == 0 {
		last.UpdatedAt = j.CreatedAt
		if j.StartedAt > last.UpdatedAt {
			last.UpdatedAt = j.StartedAt
		}
		if j.FinishedAt > last.UpdatedAt {
			last.UpdatedAt = j.FinishedAt
		}
	}
	ch <- last
	if terminal {
		close(ch)
	} else {
		// Register while still holding j.mu. The runner uses the same lock to
		// notify and close listeners, so it cannot close ch between this initial
		// send and registration (the old unlock-then-send ordering could panic by
		// sending on a concurrently closed channel).
		j.listeners = append(j.listeners, ch)
	}
	j.mu.Unlock()

	cleanup := func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		for i, c := range j.listeners {
			if c == ch {
				j.listeners = append(j.listeners[:i], j.listeners[i+1:]...)
				break
			}
		}
	}
	return ch, cleanup, true
}

// StopAll cancels every active and pending job. Called on shutdown.
// Also drains the SLICE-5 scheduler (if any) so an in-flight cron tick
// doesn't strand the process.
func (m *JobManager) StopAll() {
	m.mu.RLock()
	sched := m.schedules
	maintSched := m.maintenanceSchedules
	smart := m.smartFolders
	stoppers := m.stoppers
	m.stoppers = nil
	ids := make([]string, 0, len(m.jobs))
	for id := range m.jobs {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	if sched != nil {
		sched.Stop()
	}
	if maintSched != nil {
		maintSched.Stop()
	}
	for _, id := range ids {
		m.cancelJob(id, "stopped because the Manager shut down")
	}
	// After the jobs: smart folders write into the volume too, and their
	// Stop is bounded, so it never holds up cancelling a sync.
	if smart != nil {
		smart.Stop()
	}
	for _, stop := range stoppers {
		stop()
	}
}

// onStopAll registers a function StopAll calls once.
func (m *JobManager) onStopAll(stop func()) {
	m.mu.Lock()
	m.stoppers = append(m.stoppers, stop)
	m.mu.Unlock()
}

// run executes a sync job and updates state as it progresses.
// Called on a goroutine; blocks until the job is in a terminal state.
func (m *JobManager) run(j *Job) {
	ctx, cancel := context.WithCancel(context.Background())
	j.mu.Lock()
	// Cancel/StopAll can win the small window between Submit launching this
	// goroutine and the goroutine acquiring j.mu. Never resurrect that terminal
	// job as Running or start its external sync process.
	if j.State != JobPending {
		j.mu.Unlock()
		cancel()
		m.advanceQueue(j)
		return
	}
	j.cancel = cancel
	j.State = JobRunning
	j.StartedAt = time.Now().UnixMilli()
	j.mu.Unlock()
	m.mu.Lock()
	m.saveStateLocked()
	m.mu.Unlock()

	// Wire progress callbacks into the job's listener fan-out. Cap 64
	// because two concurrent producers (parseSyncProgress + the
	// pollJuicefsMetrics goroutine) both emit here, and bursty stretches
	// — startup, large-file boundaries — would saturate a smaller buffer
	// and silently drop events via the non-blocking sends both producers use.
	progress := make(chan ProgressEvent, 64)
	done := make(chan error, 1)

	m.mu.RLock()
	runner := m.runner
	spec := m.spec
	m.mu.RUnlock()
	// Snapshot the extra env under j.mu so a racing Cancel/StopAll can't
	// observe a half-written slice. extraEnv is set once at Submit time
	// and never mutated, so the snapshot is safe to read concurrently.
	j.mu.Lock()
	extraEnv := j.extraEnv
	j.mu.Unlock()
	go func() {
		done <- runner(ctx, m.juicefsBin, spec, j.Source, j.Destination, j.Options, extraEnv, progress)
		close(progress)
	}()

	for ev := range progress {
		j.mu.Lock()
		// Merge monotonically rather than overwrite. Two concurrent
		// producers feed `progress`: the regex stderr parser and the
		// Prometheus metrics poller. Each may emit events that carry
		// only a SUBSET of the counters (e.g. the regex parser's final
		// "copied 14589" line has Files=14589 but Bytes=0 because the
		// line has no byte unit). Without this merge, that final event
		// clobbers the accurate Bytes value the metrics poller already
		// stored. Files/Bytes/Errors are monotonic in juicefs so max
		// is always the right choice; Current/ETASec/UpdatedAt take
		// the latest value.
		j.Last = mergeProgress(j.Last, ev)
		j.notifyListenersLocked(j.Last)
		j.mu.Unlock()
	}

	err := <-done

	j.mu.Lock()
	j.FinishedAt = time.Now().UnixMilli()
	switch {
	case ctx.Err() != nil:
		j.State = JobCanceled
	case err != nil:
		j.State = JobError
		j.Error = err.Error()
	default:
		j.State = JobDone
	}
	if j.Last.UpdatedAt < j.FinishedAt {
		j.Last.UpdatedAt = j.FinishedAt
	}
	j.notifyListenersLocked(j.Last)
	j.closeListenersLocked()
	j.mu.Unlock()

	m.settleSchedules()
	m.advanceQueue(j)
}

// advanceQueue removes completed from the single active slot and starts the
// next job that is still pending. Job state belongs to Job.mu; reading it only
// under JobManager.mu raced with Cancel, which writes the state under Job.mu.
func (m *JobManager) advanceQueue(completed *Job) {
	m.mu.Lock()
	if m.active == completed {
		m.active = nil
	}
	var nextToRun *Job
	for _, id := range m.order {
		next := m.jobs[id]
		if next.GetState() == JobPending {
			m.active = next
			nextToRun = next
			break
		}
	}
	m.saveStateLocked()
	m.mu.Unlock()
	if nextToRun != nil {
		go m.run(nextToRun)
	}
}

// mergeProgress combines a sparsely-populated incoming event with the
// already-stored last-known state. juicefs counters are monotonic so
// max is correct for Files/Bytes/Errors; Current/ETASec/UpdatedAt
// always take the latest non-zero value (Current "" means "unchanged",
// not "cleared"). See the run() loop comment for the producer
// asymmetry this guards against.
func mergeProgress(prev, next ProgressEvent) ProgressEvent {
	out := prev
	if next.Files > out.Files {
		out.Files = next.Files
	}
	if next.Bytes > out.Bytes {
		out.Bytes = next.Bytes
	}
	if next.Errors > out.Errors {
		out.Errors = next.Errors
	}
	if next.Current != "" {
		out.Current = next.Current
	}
	if next.ETASec != 0 {
		out.ETASec = next.ETASec
	}
	if next.BPS != 0 {
		out.BPS = next.BPS
	}
	if next.UpdatedAt > out.UpdatedAt {
		out.UpdatedAt = next.UpdatedAt
	}
	if next.SkippedLinks > out.SkippedLinks {
		out.SkippedLinks = next.SkippedLinks
	}
	if len(next.SkippedLinkSample) > len(out.SkippedLinkSample) {
		out.SkippedLinkSample = append([]string(nil), next.SkippedLinkSample...)
	}
	if next.MetadataDump != "" {
		out.MetadataDump = next.MetadataDump
	}
	return out
}

// notifyListenersLocked broadcasts an event to all subscribers.
// Drops on a full buffer rather than blocking the runner.
// Caller MUST hold j.mu.
func (j *Job) notifyListenersLocked(ev ProgressEvent) {
	for _, c := range j.listeners {
		select {
		case c <- ev:
		default:
			// listener too slow; drop this event
		}
	}
}

// closeListenersLocked closes every subscriber channel. Called at
// job termination. Caller MUST hold j.mu.
func (j *Job) closeListenersLocked() {
	for _, c := range j.listeners {
		close(c)
	}
	j.listeners = nil
}

// newJobID returns a short, sortable, URL-safe ID. Format:
// j<unix-ms>-<rand4>. Insertion order naturally sorts by time.
func newJobID() string {
	return "j" + time.Now().UTC().Format("20060102T150405.000") + "-" + randHex(4)
}
