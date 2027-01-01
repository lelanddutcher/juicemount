package manager

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/farmqueue"
)

//go:embed static
var staticFS embed.FS

// API holds the HTTP handlers and their shared state.
type API struct {
	jobs                *JobManager
	sourceRoots         []string // allowable host paths under /browse
	destMount           string   // user-facing prefix used in destination paths (e.g. /jfs)
	adminKey            string   // empty = no auth
	prefix              string   // route-mount prefix (e.g. "/manager"); empty for standalone
	fuseMount           string   // for ModeEmbedded dest-traversal check; empty in standalone
	volName             string   // for ModeStandalone dest-validation
	farmStatusPath      string   // juicefarm rollup JSON path (farm-status.json); empty = Farm tab shows "not configured"
	farmStoragePath     string   // local path on the farm backend pool used for free-space safety admission
	farmMinFree         uint64   // explicit reserve; 0 derives max(64 GiB, 1% of filesystem)
	farmStorageCapacity uint64   // optional physical-pool capacity; ZFS statfs is dataset-scoped
	farmStorageStat     func(string) (farmStorageSnapshot, error)
	linkMetaURL         string // backend endpoint used for Link readiness (never returned to clients)
	linkMinIOURL        string // object-store endpoint used for Link readiness (never returned to clients)
	farmNodeMetaURL     string // explicit worker-bootstrap endpoint; returned only by authenticated no-store enrollment
	farmServerImage     string // worker image advertised by enrollment
	farmRenderImage     string // accelerated worker image advertised by enrollment

	// farmChangesPath is the farm's pre-aggregated /derivatives/changes feed
	// (JM-15 #56): the contract changes-array the farm writes next to
	// farm-status.json on every status write. Resolved by
	// deriveFarmChangesPath (explicit config → JM_FARM_CHANGES env →
	// farm-status sibling); empty = the changes route returns 503.
	farmChangesPath string

	// overview is the SLICE-2 fan-out aggregator. Nil only in unit
	// tests that hand-construct an API without going through Register
	// (the handler defensively returns an "overview not configured"
	// snapshot in that case rather than NPE'ing).
	overview *overviewSource

	// maintenance is the SLICE-6 per-kind subprocess runner. Nil only
	// in unit tests that bypass Register; the maintenance handlers
	// defensively return 501 in that case rather than NPE'ing.
	maintenance *MaintenanceManager
	compactEst  estimateRunner // shared, cached compact estimate

	// dests is the SLICE-4 destinations store. Nil in unit tests that
	// bypass Register; handlers return 503 in that case rather than
	// NPE'ing. Wired by Register after the JobManager exists so the
	// persistence callback can flow saveState() through on every
	// mutation.
	dests *destinationStoreImpl

	// schedules is the SLICE-5 Backups store + scheduler. Nil in tests
	// that bypass Register; handlers return 503. The store owns the
	// robfig/cron engine and the goroutine that fires Submit() at each
	// tick. Lifecycle: Register starts it after both dests and the
	// JobManager are wired; mgr.StopAll() drains it on shutdown.
	schedules *scheduleStoreImpl

	// maintenanceSched is the per-lever GC/FSCK/compact cron scheduler.
	// Nil in tests that bypass Register.
	maintenanceSched *maintenanceScheduler

	// settings is the SLICE-8 Settings store (per-job defaults, theme,
	// log retention, admin-key rotation). Nil in tests that bypass
	// Register; handlers return 503. The store delegates rotation to
	// the destinations store via rotateAdminKeyOnStore — keeps the
	// crypto surface in destinations.go + crypto.go untouched and the
	// settings file purely orchestration.
	settings *settingsStoreImpl

	// farmQ is the JM-16 producer-side handle to the juicefarm: Redis
	// job queue (shared with the farm worker + OpenLoupe). Nil when the
	// manager has no meta/redis URL (e.g. embedded mode without
	// OverviewMetaURL, or a hand-constructed API in tests) — the
	// /api/farm/sweep + /api/farm/jobs handlers degrade to 503 /
	// {available:false} rather than NPE'ing. Dialed once in Register
	// from the same metaURL the Overview tab probes. Typed as the small
	// farmQueue interface (farm.go) so tests can fake the queue; the
	// production value is always a *farmqueue.Client.
	farmQ farmQueue

	// volTrash is the trash of a Manager without a mount; nil with one.
	volTrash *volumeTrash
	// history is the version history (history.go); nil with a mount.
	history *historyKeeper
	// branches makes project branches (branches.go); nil with a mount.
	branches *branchKeeper
	// agentAudit is the catalog audit log (agenttokens.go).
	agentAudit *agentAudit

	// continuity is the experimental volume binder (continuity.go), nil
	// unless JM_CONTINUITY=on. Set in Register before serving.
	continuity *continuityService
}

// Config bundles the fields needed to construct + register the API.
//
// Destination-write mode: pick ONE of (FUSEMount) or (MetaURL+VolName).
//
//   - FUSEMount set → embedded mode. Writes go through the in-process
//     juicefs FUSE mount at file:///<FUSEMount>/<path>. Used when the
//     manager runs inside juicemount-server which already has the
//     volume mounted.
//
//   - MetaURL + VolName set → standalone mode. Writes go through
//     jfs://<VolName>/<path> with VolName=MetaURL set as an env var
//     (juicefs sync's URL-alias convention). Used when the manager
//     runs as its own container without a local FUSE mount.
type Config struct {
	JuiceFSBin     string   // path to juicefs binary (or "juicefs" for PATH lookup)
	FUSEMount      string   // embedded mode: in-process FUSE mount path
	MetaURL        string   // standalone mode: redis://host:port/db
	VolName        string   // standalone mode: JuiceFS volume name (e.g. "zpool")
	SourceRoots    []string // host paths the user is allowed to browse from
	DestMount      string   // user-facing destination prefix (e.g. /jfs)
	AdminKey       string   // empty = no auth (LAN-only)
	StateFile      string   // optional JSON path for job-history persistence (empty = ephemeral)
	FarmStatusPath string   // optional path to the juicefarm rollup (farm-status.json) for the Farm tab
	// FarmStoragePath is a local directory on the same physical pool as JuiceFS
	// object/metadata storage. Empty derives the parent of FarmStatusPath. The
	// Manager uses it to auto-pause the shared farm before proxy writes exhaust
	// the backend; remote workers cannot infer backend headroom from local cache.
	FarmStoragePath string
	// FarmMinFreeBytes overrides the safety reserve. Zero derives the larger of
	// 64 GiB and 1% of FarmStorageCapacityBytes (or the probed filesystem when
	// capacity is unset).
	FarmMinFreeBytes uint64
	// FarmStorageCapacityBytes supplies the physical pool capacity when the
	// probed filesystem is dataset-scoped. ZFS statfs reports only the current
	// dataset's referenced bytes plus shared pool availability, so its f_blocks
	// is not the zpool total when child datasets or snapshots hold most blocks.
	FarmStorageCapacityBytes uint64
	// FarmChangesPath optionally overrides where the farm's pre-aggregated
	// derivatives-changes.json feed is read from (JM-15 #56). Normally left
	// empty: it falls back to the JM_FARM_CHANGES env var, then to the
	// sibling of FarmStatusPath (the farm writes the two side by side), so
	// existing deployments need zero new configuration.
	FarmChangesPath string
	// MinIOURL is the http endpoint the SLICE-2 Overview tab pings via
	// /minio/health/live. Optional — when empty the MinIO card on the
	// dashboard renders an "endpoint not configured" hint rather than a
	// false-green reachable state.
	MinIOURL string
	// OverviewMetaURL is the Redis URL the SLICE-2 Overview tab uses for
	// `juicefs status` + Redis INFO probes when running in embedded
	// mode (where MetaURL above stays unset because the FUSE mount
	// handles writes). When OverviewMetaURL is empty we fall back to
	// MetaURL — useful for standalone mode where the one URL serves
	// both purposes.
	OverviewMetaURL string
	// MountOwnerUID/MountOwnerGID: the POSIX owner migrated data is chowned
	// to after an embedded-mode sync, so the client mounting the volume can
	// WRITE the copied data (not just read it). The manager runs as root on
	// the NAS, so `juicefs sync` leaves migrated files root:wheel — a uid-501
	// Mac client can then only read them. Setting this makes "migrate, then
	// use it from the mount" actually work. <= 0 (default) skips the chown
	// and preserves raw sync ownership. Set via --mount-owner / JM_MOUNT_OWNER
	// or the Permissions tab. A future per-user ACL policy supersedes this.
	MountOwnerUID int
	MountOwnerGID int
}

// Register wires the manager's routes onto an existing ServeMux at
// the given prefix (e.g. "/manager"). Returns the JobManager so
// callers can attach lifecycle hooks (StopAll on shutdown).
//
// Static UI is served from <prefix>/, JSON API from <prefix>/api/...
func Register(outer *http.ServeMux, prefix string, cfg Config) *JobManager {
	prefix = strings.TrimSuffix(prefix, "/")
	// Every route refuses agent tokens unless it is on their allowlist
	// (agentguard.go).
	mux := newAgentRouteMux(outer, prefix)
	// H-8B: --meta carries user@host only; in-process clients get the
	// password from JM_META_PASSWORD (principals.go, volume credentials).
	cfg.MetaURL, cfg.OverviewMetaURL = withEnvMetaPassword(cfg.MetaURL), withEnvMetaPassword(cfg.OverviewMetaURL)
	// Derive the RunSync spec from the Config's destination-mode fields.
	// Embedded (FUSEMount) takes precedence; falls back to standalone
	// (MetaURL+VolName) if FUSEMount is unset.
	spec := RunSyncSpec{OwnerUID: cfg.MountOwnerUID, OwnerGID: cfg.MountOwnerGID, SourceRoots: cfg.SourceRoots}
	if cfg.FUSEMount != "" {
		spec.Mode = ModeEmbedded
		spec.FUSEMount = cfg.FUSEMount
	} else {
		spec.Mode = ModeStandalone
		spec.MetaURL = cfg.MetaURL
		spec.VolName = cfg.VolName
	}
	mgr := NewJobManager(cfg.JuiceFSBin, spec)
	mgr.SetStateFile(cfg.StateFile)
	a := &API{
		jobs:           mgr,
		sourceRoots:    cfg.SourceRoots,
		farmStatusPath: cfg.FarmStatusPath,
		farmStoragePath: deriveFarmStoragePath(
			cfg.FarmStoragePath, cfg.FarmStatusPath),
		farmMinFree:         cfg.FarmMinFreeBytes,
		farmStorageCapacity: cfg.FarmStorageCapacityBytes,
		farmStorageStat:     readFarmStorageSnapshot,
		destMount:           cfg.DestMount,
		adminKey:            cfg.AdminKey,
		prefix:              prefix,
		fuseMount:           cfg.FUSEMount,
		volName:             cfg.VolName,
		farmChangesPath: deriveFarmChangesPath(
			cfg.FarmChangesPath, os.Getenv("JM_FARM_CHANGES"), cfg.FarmStatusPath),
	}
	// SLICE 2: wire the overview aggregator. Picks OverviewMetaURL when
	// set (embedded mode passes it explicitly so the dashboard can probe
	// Redis even though writes go through FUSE), falls back to MetaURL
	// (standalone mode). Either may be empty in which case the per-
	// section probes emit an "metaURL not configured" Error and the
	// dashboard shows an actionable hint instead of bogus data.
	overviewMeta := cfg.OverviewMetaURL
	if overviewMeta == "" {
		overviewMeta = cfg.MetaURL
	}
	a.linkMetaURL = overviewMeta
	a.linkMinIOURL = cfg.MinIOURL
	a.farmNodeMetaURL = strings.TrimSpace(os.Getenv("JM_FARM_NODE_META_URL"))
	a.farmServerImage = strings.TrimSpace(os.Getenv("JM_FARM_SERVER_IMAGE"))
	a.farmRenderImage = strings.TrimSpace(os.Getenv("JM_FARM_RENDER_IMAGE"))
	a.overview = newOverviewSource(mgr, cfg.JuiceFSBin, overviewMeta, cfg.MinIOURL)
	looker := newBlockLooker(objectStoreBucketURL(), strings.TrimSpace(os.Getenv("JM_VOL_NAME")),
		strings.TrimSpace(os.Getenv("JM_OBJ_GC_ACCESS_KEY")), os.Getenv("JM_OBJ_GC_SECRET_KEY"), overviewMeta, cfg.StateFile, time.Now)
	a.overview.blockLook = looker.section
	lookCtx, stopLook := context.WithCancel(context.Background())
	mgr.onStopAll(stopLook)
	go looker.run(lookCtx)
	// JM-16: dial the shared juicefarm: job queue on the volume's Redis so
	// the Farm tab can enqueue server-side generation work + read job
	// status back. Prefer MetaURL (standalone mode names the redis URL
	// directly); fall back to OverviewMetaURL (embedded mode passes it
	// explicitly since MetaURL stays unset there). When neither is set the
	// queue is unavailable and the handlers return 503 / {available:false}
	// rather than a nil-deref.
	farmMeta := cfg.MetaURL
	if farmMeta == "" {
		farmMeta = cfg.OverviewMetaURL
	}
	if farmMeta != "" {
		if fq, err := farmqueue.Open(farmMeta); err != nil {
			log.Printf("manager: farm queue init failed: %v (Farm sweep/jobs will be unavailable)", err)
		} else {
			a.farmQ = fq
		}
	}
	if a.farmQ != nil && a.farmStoragePath != "" {
		go a.runFarmStorageGuard()
	}
	mux.HandleFunc(prefix+"/api/sources", a.auth(a.handleSources))
	mux.HandleFunc(prefix+"/api/browse", a.auth(a.handleBrowse))
	// SLICE 1: /api/browse-jfs walks the JuiceFS FUSE mount tree.
	// Needed when the user picks DirectionOut / DirectionBetween in
	// the Migrations tab — the source picker browses /jfs/ instead of
	// /sources/. Path-traversal guard is the same pathAllowed pattern,
	// only checked against the fuseMount root.
	mux.HandleFunc(prefix+"/api/browse-jfs", a.auth(a.handleBrowseJFS))
	mux.HandleFunc(prefix+"/api/preview", a.auth(a.handlePreview))
	mux.HandleFunc(prefix+"/api/resolve-destination", a.auth(a.handleResolveDestination))
	mux.HandleFunc(prefix+"/api/migrate", a.auth(a.handleMigrate))
	mux.HandleFunc(prefix+"/api/jobs", a.auth(a.handleListJobs))
	mux.HandleFunc(prefix+"/api/jobs/", a.auth(a.handleJobOps))
	// SLICE 2: read-only Overview dashboard aggregator. Always returns
	// 200 — per-backend failures surface in OverviewSnapshot.<section>.Error
	// so a hung Redis doesn't break the entire dashboard. Auth-wrapped
	// like every other endpoint (no auth bypass).
	mux.HandleFunc(prefix+"/api/overview", a.auth(a.handleOverview))
	mux.HandleFunc(prefix+"/api/farm", a.auth(a.handleFarm))
	// JM-16: Farm producer surface. /api/farm is registered above as an
	// EXACT pattern (no trailing slash) so these two more-specific exact
	// patterns are distinct and win for their own paths — http.ServeMux
	// only treats a "/api/farm/" subtree as a catch-all, which we don't
	// register. POST /api/farm/sweep enqueues a generation job onto the
	// shared juicefarm: queue; GET /api/farm/jobs reads worker liveness +
	// queue depth + recent job status back. Both admin-key gated.
	mux.HandleFunc(prefix+"/api/farm/sweep", a.auth(a.handleFarmSweep))
	mux.HandleFunc(prefix+"/api/farm/jobs", a.auth(a.handleFarmJobs))
	// Exact path (registered before any subtree) — POST clears terminal
	// job records from the Recent-jobs list + prunes the leaked index.
	mux.HandleFunc(prefix+"/api/farm/jobs/clear", a.auth(a.handleFarmJobsClear))
	mux.HandleFunc(prefix+"/api/farm/queues", a.auth(a.handleFarmQueues))
	mux.HandleFunc(prefix+"/api/farm/job/", a.auth(a.handleFarmJobAction))
	mux.HandleFunc(prefix+"/api/farm/node/", a.auth(a.handleFarmNodeAction))
	mux.HandleFunc(prefix+"/api/farm/control", a.auth(a.handleFarmControl))
	// Farm node config (FARM-NODE-CONFIG spec): manager-owned worker settings.
	mux.HandleFunc(prefix+"/api/farm/config", a.auth(a.handleFarmConfig))
	mux.HandleFunc(prefix+"/api/farm/workers", a.auth(a.handleFarmWorkers))
	mux.HandleFunc(prefix+"/api/farm/workers/control", a.auth(a.handleFarmWorkerControl))
	mux.HandleFunc(prefix+"/api/farm/enrollment", a.auth(a.handleFarmEnrollment))
	// JM-15 #56 (server half): relay the farm's pre-aggregated
	// /derivatives/changes feed (contract derivatives-changes.schema.json,
	// filtered by ?since=&limit=) so the Mac client learns farm-generated
	// derivatives without full sidecar re-sweeps. Same exact-pattern
	// registration + admin-key gate as its /api/farm siblings.
	mux.HandleFunc(prefix+"/api/farm/derivatives/changes", a.auth(a.handleFarmDerivativesChanges))
	// SLICE 3: Trash tab — list/restore/delete/empty/config.
	// /api/trash/empty enforces a typed-confirmation header
	// (X-Confirm-Empty: yes) server-side so a typo'd curl can't wipe
	// a week of retention; /api/trash/config GET reads the current
	// --trash-days value and PUT updates it via `juicefs config`.
	// All endpoints are auth-wrapped like every other manager route.
	if cfg.FUSEMount == "" && cfg.MetaURL != "" {
		a.volTrash = newVolumeTrash(cfg.MetaURL, mgr.projectLeaser)
		a.history = newHistoryKeeper(a.volTrash, cfg.StateFile, time.Now)
		a.overview.history = a.history.status
		historyCtx, stopHistory := context.WithCancel(context.Background())
		mgr.onStopAll(stopHistory)
		go a.history.run(historyCtx)
		branchCtx, stopBranches := context.WithCancel(context.Background())
		mgr.onStopAll(stopBranches)
		a.branches = newBranchKeeper(branchCtx, cfg.StateFile)
	}
	a.registerHistory(mux, prefix)
	a.registerBranches(mux, prefix)
	mux.HandleFunc(prefix+"/api/trash/list", a.auth(a.handleTrashList))
	mux.HandleFunc(prefix+"/api/trash/op", a.auth(a.handleTrashOp))
	mux.HandleFunc(prefix+"/api/trash/prepare", a.auth(a.handleTrashPrepare))
	mux.HandleFunc(prefix+"/api/trash/restore", a.auth(a.handleTrashRestore))
	mux.HandleFunc(prefix+"/api/trash/delete", a.auth(a.handleTrashDelete))
	mux.HandleFunc(prefix+"/api/trash/empty", a.auth(a.handleTrashEmpty))
	mux.HandleFunc(prefix+"/api/trash/config", a.auth(a.handleTrashConfig))

	// Permissions tab (Part 2/3): inspect a path's owner/mode + a "writable
	// by the mount client" verdict; a typed-confirm-gated (X-Confirm-Fix)
	// recursive chown+chmod remedy for root-owned files already on the volume;
	// and the default migration owner (rule #0 of a future ACL list). Embedded
	// mode only (501 in standalone — nothing to chown without a FUSE mount).
	mux.HandleFunc(prefix+"/api/permissions/inspect", a.auth(a.handlePermissionsInspect))
	mux.HandleFunc(prefix+"/api/permissions/fix", a.auth(a.handlePermissionsFix))
	mux.HandleFunc(prefix+"/api/permissions/default-owner", a.auth(a.handlePermissionsDefaultOwner))
	// SLICE 6: Maintenance tab — five operational levers wrapping
	// juicefs CLI subprocesses with SSE-streamed live output. Each
	// kind has its own mutex (one op per kind at a time, 409 if
	// busy); different kinds run concurrently. Stream endpoints
	// live under .../{kind}/stream and are dispatched by a single
	// catch-all handler — the trailing "/stream" suffix selects the
	// SSE path inside handleMaintenanceRoute.
	a.maintenance = newMaintenanceManager(cfg.JuiceFSBin, cfg.FUSEMount, overviewMeta, cfg.DestMount)
	mux.HandleFunc(prefix+"/api/maintenance/gc", a.auth(a.handleMaintenanceGC))
	mux.HandleFunc(prefix+"/api/maintenance/fsck", a.auth(a.handleMaintenanceFSCK))
	mux.HandleFunc(prefix+"/api/maintenance/warmup", a.auth(a.handleMaintenanceWarmup))
	mux.HandleFunc(prefix+"/api/maintenance/cache-flush", a.auth(a.handleMaintenanceCacheFlush))
	mux.HandleFunc(prefix+"/api/maintenance/compact-meta", a.auth(a.handleMaintenanceCompactMeta))
	// Per-kind SSE stream endpoints. Registered explicitly per kind
	// (rather than as a single /api/maintenance/ catch-all) because
	// http.ServeMux already routes the bare-kind POST handlers above
	// at exact paths — a tree-mounted prefix would intercept those.
	mux.HandleFunc(prefix+"/api/maintenance/gc/stream", a.auth(a.handleMaintenanceStreamGC))
	mux.HandleFunc(prefix+"/api/maintenance/fsck/stream", a.auth(a.handleMaintenanceStreamFSCK))
	mux.HandleFunc(prefix+"/api/maintenance/warmup/stream", a.auth(a.handleMaintenanceStreamWarmup))
	mux.HandleFunc(prefix+"/api/maintenance/cache-flush/stream", a.auth(a.handleMaintenanceStreamCacheFlush))
	mux.HandleFunc(prefix+"/api/maintenance/compact-meta/stream", a.auth(a.handleMaintenanceStreamCompactMeta))
	// SLICE 4: Destinations tab — encrypted-at-rest profiles for
	// remote sync endpoints. The store derives an AES-256 key from
	// JM_ADMIN_KEY via HKDF; when adminKey is empty the handlers
	// return 503. Persistence callback flows mutations through to
	// the JobManager's state file (one source of truth on disk).
	store, err := newDestinationStore(cfg.AdminKey)
	if err != nil {
		log.Printf("manager: destinations store init failed: %v (Destinations tab will be disabled)", err)
	} else {
		a.dests = store
		store.fileRootGate = a.pathAllowed
		store.SetOnChange(mgr.SaveState)
		mgr.SetDestinations(store)
	}
	mux.HandleFunc(prefix+"/api/destinations", a.auth(a.handleDestinations))
	mux.HandleFunc(prefix+"/api/destinations/", a.auth(a.handleDestinationItem))
	// SLICE 5: Backups tab — cron-scheduled jobs that reuse the saved
	// destination profiles. The scheduler is a goroutine inside
	// scheduleStoreImpl owned by a robfig/cron engine; Register kicks
	// it off after both the JobManager and the destinations store are
	// fully wired. mgr.StopAll() (called on shutdown by jm5/main.go)
	// drains the engine.
	sched := newScheduleStore(mgr, a.dests, cfg.FUSEMount)
	a.schedules = sched
	sched.SetOnChange(mgr.SaveState)
	mgr.SetSchedules(sched)
	// SECURITY: gate schedule sources exactly like handleMigrate — an In
	// (or default) source must live under sourceRoots, an Out source
	// under /jfs. Without this a backup schedule could juicefs-sync an
	// arbitrary host path (e.g. /etc) to a remote destination as root.
	sched.SetSourceGate(func(path string, dir Direction) error {
		_, err := a.checkSyncSource(path, dir)
		return err
	})
	sched.Start(context.Background())
	a.overview.backupWarnings = sched.warnings
	mux.HandleFunc(prefix+"/api/schedules", a.auth(a.handleSchedules))
	mux.HandleFunc(prefix+"/api/schedules/", a.auth(a.handleScheduleItem))

	// Per-lever maintenance scheduler (GC/FSCK/compact-meta on a cron).
	// Own cron engine; persists via the JobManager alongside backups.
	if a.maintenance != nil {
		ms := newMaintenanceScheduler(a.maintenance)
		// Without a state file a choice of Off is lost at restart, so the
		// default-on schedule would come back each time (embedded jm5).
		// Also when state.json is damaged or unreadable: nothing is saved
		// then, so a default-on weekly compact would run unrecorded and
		// come back after every restart (jobs.go stateBlocked).
		ms.noDefaults = cfg.StateFile == "" || mgr.StateWarning() != ""
		a.maintenanceSched = ms
		ms.SetOnChange(mgr.SaveState)
		mgr.SetMaintenanceSchedules(ms)
		ms.Start(context.Background())
		mux.HandleFunc(prefix+"/api/maintenance/schedules", a.auth(a.handleMaintenanceSchedules))
		mux.HandleFunc(prefix+"/api/maintenance/compact-meta/estimate", a.auth(a.handleCompactEstimate))
	}
	// SLICE 8: Settings tab — per-job defaults, theme, log retention,
	// admin-key rotation. The store wires its persistence callback to
	// SaveState; rotation re-encrypts every destination via
	// rotateAdminKeyOnStore (settings.go) and the same callback flushes
	// the new ciphertext to disk. Auth-wrapped like every other endpoint.
	settingsStore := newSettingsStore()
	a.settings = settingsStore
	settingsStore.SetOnChange(mgr.SaveState)
	mgr.SetSettings(settingsStore)
	mux.HandleFunc(prefix+"/api/settings", a.auth(a.handleSettings))
	mux.HandleFunc(prefix+"/api/settings/rotate-admin-key", a.auth(a.handleRotateAdminKey))

	// JuiceMount Link (Tier-2): pairing + node management
	mux.HandleFunc(prefix+"/api/net/link", a.auth(a.handleLinkStatus))
	mux.HandleFunc(prefix+"/api/net/pair", a.auth(a.handlePair))
	mux.HandleFunc(prefix+"/api/net/paired", a.auth(a.handlePairedNodes))
	mux.HandleFunc(prefix+"/api/net/revoke", a.auth(a.handleRevokeNode))
	// T2.2: subnet-route approval for the embedded NAS node (advertise →
	// approve is headscale's two-step; this surfaces the approve step so
	// operators can verify/repair routing without shelling into the box).
	mux.HandleFunc(prefix+"/api/net/routes/approve", a.auth(a.handleNetRouteApprove))
	// Teams and seats deliberately are not registered for this release
	// candidate. The previous scaffold presented account/session screens but
	// did not authorize manager operations or JuiceFS data access, making the
	// roles misleading. Keep the implementation isolated until an end-to-end
	// authorization model (identity, role enforcement, revocation, and storage
	// policy) is ready to ship as one feature.
	// H-8B: Mac principal enrollment, leases admin, mode switch, and the
	// project checkout for sync/trash restore (principals.go).
	a.registerH8B(mux, prefix, cfg)
	// Experimental smart folders (JM_SMART_FOLDERS=on, standalone mode only).
	// Started after registerH8B so view writes check out their project
	// with the same leaser trash restore uses.
	if svc := a.startSmartFolders(cfg, os.Getenv); svc != nil {
		mgr.mu.Lock()
		mgr.smartFolders = svc
		mgr.mu.Unlock()
	}
	// Experimental continuity volume binder (JM_CONTINUITY=on): read-only
	// lookups by path or asset id, and what the binder observed or missed.
	if svc := a.startContinuity(cfg, os.Getenv); svc != nil {
		a.continuity = svc
		mgr.onStopAll(svc.Stop)
	}
	mux.HandleFunc(prefix+"/api/continuity/assets", a.auth(a.handleContinuityAssets))
	mux.HandleFunc(prefix+"/api/continuity/status", a.auth(a.handleContinuityStatus))
	// Static UI: serve <prefix>/ and <prefix>/<file>. Strip prefix so
	// the existing handleStatic logic still works.
	staticHandler := http.StripPrefix(prefix, http.HandlerFunc(a.handleStatic))
	mux.Handle(prefix+"/", staticHandler)
	if routesRegistered != nil {
		routesRegistered(mux.patterns)
	}
	return mgr
}

// RedirectMigrator returns an http.HandlerFunc that 301-redirects any
// request under the legacy /migrator/* prefix to the corresponding
// /manager/* path, preserving the request's path tail and query
// string. SLICE 0 of the manager roadmap renamed the HTTP mount
// prefix from /migrator/ to /manager/; this redirect is the one-
// release compatibility shim so bookmarks, scripts, and Mac-side
// shortcuts that still point at /migrator/ keep working.
//
// Permanent (301) so browsers and intermediaries can cache it; the
// redirect target itself is stable across the compat period.
func RedirectMigrator() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Strip the legacy prefix and re-attach the new one. We
		// preserve the path tail verbatim (including a trailing
		// slash) so /migrator/ → /manager/ and /migrator/api/sources
		// → /manager/api/sources without surprises.
		target := "/manager"
		tail := strings.TrimPrefix(r.URL.Path, "/migrator")
		if tail != "" {
			target += tail
		} else {
			target += "/"
		}
		if r.URL.RawQuery != "" {
			target += "?" + r.URL.RawQuery
		}
		http.Redirect(w, r, target, http.StatusMovedPermanently)
	}
}

// redirectMigrator is the method form bound to an API receiver. It
// delegates to the package-level RedirectMigrator() — kept as a method
// so future slices can attach instance state (e.g. metrics) without
// changing the call site in jm5/main.go.
func (a *API) redirectMigrator(w http.ResponseWriter, r *http.Request) {
	RedirectMigrator()(w, r)
}

// auth wraps a handler with X-JuiceMount-Admin-Key check.
// Empty configured key disables auth (LAN-only / dev mode).
//
// Also accepts the key via a `?key=...` query parameter — needed for
// the EventSource API which can't set custom HTTP headers from
// JavaScript. The query param is only consulted when the header is
// absent or empty.
//
// **Known limitation (Rule 4 MEDIUM finding):** the metrics HTTP
// server itself does not log request URIs, but a TLS-terminating
// proxy in front of this server (nginx, Caddy, Traefik) typically
// logs full URIs by default — including the `?key=` value. Operators
// behind a logging proxy must either: (a) disable access-log query-
// string capture for /api/jobs/*/stream, or (b) only expose this
// service on the LAN behind a non-logging proxy. Documented in
// `docs/OPEN_BUGS.md` for a future fix (issue: POST-then-stream
// ticket exchange so the key never traverses a URL).
func (a *API) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.adminKey == "" {
			next(w, r)
			return
		}
		got := r.Header.Get("X-JuiceMount-Admin-Key")
		if got == "" {
			// Query-string fallback only for the EventSource path
			// (browser API can't set custom headers on SSE). All other
			// requests MUST use the header — the query-string path
			// ends up in proxy access logs and browser history.
			// Security-reviewer flagged this; the limited fallback is
			// the project's current accepted tradeoff for streaming.
			if strings.HasSuffix(r.URL.Path, "/stream") {
				got = r.URL.Query().Get("key")
			}
		}
		// Constant-time compare so a LAN attacker can't recover the
		// key one character at a time via response timing. crypto/subtle
		// ConstantTimeCompare returns 1 on equal, 0 on different or
		// different lengths. Empty `got` reliably mismatches a
		// non-empty configured key.
		if subtle.ConstantTimeCompare([]byte(got), []byte(a.adminKey)) != 1 {
			http.Error(w, "missing or invalid X-JuiceMount-Admin-Key", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// handleSources returns the configured source roots the user can browse.
func (a *API) handleSources(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"sources":     a.sourceRoots,
		"destination": a.destMount,
	})
}

// handleBrowseJFS lists entries inside the JuiceFS FUSE mount tree.
// SLICE 1 introduces this for DirectionOut / DirectionBetween, where
// the source picker browses /jfs/ instead of /sources/.
//
// The user-facing path the UI shows starts with a.destMount (e.g.
// /jfs/...); on the wire to juicefs sync this is rewritten via
// normalizeAnyURI to file:///<FUSEMount>/... so the kernel mount
// handles the actual reads. handleBrowseJFS performs the same
// rewrite for its own os.ReadDir call — the dest-mount prefix is
// virtual, not a real path the manager process can stat. In
// standalone mode (no FUSE mount), browsing the JuiceFS tree from
// inside the manager isn't supported and the handler returns 501.
//
// Path traversal: confineVolumePath is the gate. It cleans the path,
// and refuses one whose kernel resolution leaves the FUSE mount (a
// symlink stored in the volume that points outside it).
//
// Hidden entries are filtered out — matches handleBrowse's policy
// and avoids surfacing the .trash/ subtree here (that's SLICE 3's
// territory, with restore semantics that handleBrowseJFS shouldn't
// duplicate).
func (a *API) handleBrowseJFS(w http.ResponseWriter, r *http.Request) {
	if a.fuseMount == "" {
		http.Error(w, "browsing the JuiceFS tree requires embedded mode (FUSE mount)", http.StatusNotImplemented)
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		// Default to the volume root so the UI can boot the browser
		// without first knowing where /jfs lives. Mirrors the
		// "default to root" behavior /api/sources clients use.
		path = a.destMount
	}
	// Clean, map to the FUSE mount and confine where the kernel lands:
	// client sees /jfs/foo, server lists /<FUSEMount>/foo. A symlink
	// stored in the volume that leads outside it is refused.
	vp, err := a.confineVolume(path, true)
	if err != nil {
		http.Error(w, "path outside the JuiceFS volume", http.StatusForbidden)
		return
	}
	cleaned, real := vp.User, vp.Fuse
	entries, err := os.ReadDir(real)
	if err != nil {
		// Don't echo err.Error() — it contains the FUSE-resolved
		// absolute path, which leaks the internal mount layout to
		// authenticated clients. Log server-side, return generic.
		log.Printf("manager: browse-jfs ReadDir(%q) failed: %v", real, err)
		http.Error(w, "cannot list directory", http.StatusBadRequest)
		return
	}
	type entry struct {
		Name  string `json:"name"`
		IsDir bool   `json:"is_dir"`
		Size  int64  `json:"size"`
	}
	out := make([]entry, 0, len(entries))
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, entry{
			Name:  e.Name(),
			IsDir: e.IsDir(),
			Size:  info.Size(),
		})
	}
	// Return the user-facing path (the /jfs-prefixed form) so the UI
	// can build the next browse URL by appending "/<entry.name>"
	// without knowing the FUSE-mount path. The user-facing tree stays
	// the only thing the UI ever sees.
	writeJSON(w, http.StatusOK, map[string]any{"path": cleaned, "entries": out})
}

// handleBrowse lists entries under ?path=... and resolves the path
// against the configured sourceRoots to prevent directory traversal.
func (a *API) handleBrowse(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "path is required", http.StatusBadRequest)
		return
	}
	if !a.pathAllowed(path) {
		http.Error(w, "path outside permitted source roots", http.StatusForbidden)
		return
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	type entry struct {
		Name  string `json:"name"`
		IsDir bool   `json:"is_dir"`
		Size  int64  `json:"size"`
	}
	out := make([]entry, 0, len(entries))
	for _, e := range entries {
		// Hide dotfiles to reduce noise; user can browse a dotfile
		// dir by typing the path directly.
		if strings.HasPrefix(e.Name(), ".") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, entry{
			Name:  e.Name(),
			IsDir: e.IsDir(),
			Size:  info.Size(),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"path": path, "entries": out})
}

// migrateRequest is the body of POST /api/migrate. Options is optional;
// missing fields fall back to DefaultSyncOptions(). TotalBytes is the
// pre-computed source size from the UI's preview pane and drives the
// progress bar's % display — 0 means "unknown, show indeterminate."
//
// Direction (SLICE 1) selects In / Out / Between. Empty string is
// treated as DirectionIn for backwards compatibility with pre-SLICE-1
// clients (jmctl scripts, existing UI bundles in the field, etc.) that
// don't know about the field.
type migrateRequest struct {
	Source      string       `json:"source"`
	Destination string       `json:"destination"`
	Direction   Direction    `json:"direction,omitempty"`
	Options     *SyncOptions `json:"options,omitempty"`
	TotalBytes  int64        `json:"total_bytes,omitempty"`
}

func (a *API) handleMigrate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req migrateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Source == "" || req.Destination == "" {
		http.Error(w, "source and destination are required", http.StatusBadRequest)
		return
	}
	dir := req.Direction
	if dir == "" {
		// Default for pre-SLICE-1 clients. validateDirectionPair also
		// recognizes "" as DirectionIn; setting it explicitly here keeps
		// later logic that switches on dir from needing the same check.
		dir = DirectionIn
	}
	if !validDirection(dir) {
		http.Error(w, fmt.Sprintf("unknown direction %q (expected in|out|between)", dir), http.StatusBadRequest)
		return
	}

	source := strings.TrimSpace(req.Source)
	dest := strings.TrimSpace(req.Destination)

	// SLICE-5 wires up the saved-destination dropdown the Migrations
	// tab's JS sets to "<kind>://<name>". When dest matches that shape
	// AND the name exists in the destinations store, resolve it here
	// to a fully-formed sync URI + env vars, then submit directly via
	// SubmitWithEnv (bypassing the path-based validation the
	// host-path branch needs). This is the slice-4 deferred wiring
	// the spec called out.
	if name, ok := parseSavedDestRef(dest); ok {
		a.submitSavedDestination(w, source, name, req, dir)
		return
	}

	// Reject scheme-prefixed strings on both sides. SLICE 0 only checked
	// destinations; SLICE 1 adds the same protection on the source side
	// because Out / Between sources are user-provided too (the user
	// picks a /jfs/... path in the browser).
	if i := strings.Index(source, "://"); i > 0 && i < 10 {
		http.Error(w, "source must be a path, not a URL", http.StatusBadRequest)
		return
	}
	if i := strings.Index(dest, "://"); i > 0 && i < 10 {
		http.Error(w, "destination must be a path, not a URL", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(source, "/") {
		http.Error(w, "source must be an absolute path", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(dest, "/") {
		http.Error(w, "destination must be an absolute path", http.StatusBadRequest)
		return
	}

	// Path-traversal guard for both sides. filepath.Clean removes `..`
	// segments; we then verify the cleaned path still starts with the
	// expected root (destMount for /jfs sides, any sourceRoot for host
	// sides). Without this, "/jfs/../../tmp/evil" would escape the
	// volume into the host filesystem. Mirrors SLICE-0's destination
	// check, but applied symmetrically.
	source = filepath.Clean(source)
	dest = filepath.Clean(dest)
	dmClean := filepath.Clean(a.destMount)

	// Direction-shape gate. Calls validateDirectionPair on the cleaned
	// paths so the rules see the canonical form (no /jfs/../foo
	// bypass).
	if err := validateDirectionPair(dir, source, dest); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	switch dir {
	case DirectionIn:
		if !a.pathAllowed(source) {
			http.Error(w, "source outside permitted source roots", http.StatusForbidden)
			return
		}
		if dest != dmClean && !strings.HasPrefix(dest, dmClean+"/") {
			http.Error(w, "destination must be under "+a.destMount+" (no parent-dir traversal)", http.StatusForbidden)
			return
		}
		if dest == dmClean {
			dest = filepath.Join(dmClean, "imported", time.Now().UTC().Format("20060102-150405"))
		}
		// The destination is written through the FUSE mount; a symlink
		// in the volume must not lead the write outside it.
		if a.fuseMount != "" {
			if _, err := a.confineVolume(dest, true); err != nil {
				http.Error(w, "destination outside the JuiceFS volume", http.StatusForbidden)
				return
			}
		}
	case DirectionOut:
		// Source is /jfs/... — confine it to the FUSE mount, judged
		// where the kernel lands.
		if !a.jfsVolumeSourceAllowed(source) {
			http.Error(w, "source outside /jfs (FUSE mount)", http.StatusForbidden)
			return
		}
		// Destination is an external host path. Reuse the existing
		// pathAllowed (which gates against sourceRoots) — the same
		// bind-mounts that are valid sources of an In are valid
		// targets of an Out. Operators can add or restrict mounts by
		// editing the source-roots config.
		if !a.pathAllowed(dest) {
			http.Error(w, "destination outside permitted roots (Out direction writes to a configured source-root mount)", http.StatusForbidden)
			return
		}
	case DirectionBetween:
		// Unreachable: validateDirectionPair returns an error for
		// DirectionBetween in SLICE 1 (the "Configure a second JuiceFS
		// destination first" stub). The switch case is here for the
		// future SLICE-4 wiring; for now the validate call above
		// already returned 400.
		http.Error(w, "JuiceFS-to-JuiceFS migrations land in slice-4", http.StatusNotImplemented)
		return
	}

	opts := DefaultSyncOptions()
	if req.Options != nil {
		opts = *req.Options
	}
	job, err := a.jobs.Submit(source, dest, opts, req.TotalBytes, dir)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, job.GetSnapshot())
}

// parseSavedDestRef recognizes the "<kind>://<name>" form the SLICE-4
// Migrations-tab dropdown sets into #dest-input. Returns (name, true)
// when the prefix matches a known destination kind. Used by
// handleMigrate to dispatch to the saved-destination submit path.
//
// We intentionally do NOT check the destinations store from inside
// parseSavedDestRef — the store lookup happens in
// submitSavedDestination so the error surface (404 vs malformed) stays
// clean.
func parseSavedDestRef(dest string) (string, bool) {
	i := strings.Index(dest, "://")
	if i <= 0 {
		return "", false
	}
	scheme := dest[:i]
	if _, ok := destinationKinds[scheme]; !ok {
		return "", false
	}
	name := dest[i+3:]
	// Slice-4 destination names are URL-segment-safe; anything else is
	// not a saved-destination reference (and a free-text URL with that
	// shape would fail validateDestinationName).
	if err := validateDestinationName(name); err != nil {
		return "", false
	}
	return name, true
}

// submitSavedDestination resolves a destination profile by name and
// submits a job whose destination URI + env are derived from that
// profile. Source is the user-supplied host or /jfs path (validated
// the same way ad-hoc submits are). On success, returns 202 with the
// new Job object — identical to the host-path submit path.
//
// This is the slice-4 deferred wiring the SLICE-5 spec asked for so
// the Migrations dropdown and Backups schedules submit jobs against
// saved destinations through the same code path.
func (a *API) submitSavedDestination(w http.ResponseWriter, source, name string, req migrateRequest, dir Direction) {
	if a.dests == nil {
		http.Error(w, "destinations subsystem not initialized", http.StatusServiceUnavailable)
		return
	}
	if !strings.HasPrefix(source, "/") {
		http.Error(w, "source must be an absolute path", http.StatusBadRequest)
		return
	}
	cleaned := filepath.Clean(source)
	if code, err := a.checkSyncSource(cleaned, dir); err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	d, err := a.dests.getPlaintext(name)
	if err != nil {
		if errors.Is(err, errDestinationNotFound) {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	opts := DefaultSyncOptions()
	if req.Options != nil {
		opts = *req.Options
	}
	if err := a.dests.checkFileDestRoots(d); err != nil {
		http.Error(w, "destination resolve: "+err.Error(), http.StatusForbidden)
		return
	}
	destURI, env, err := d.ToSyncURI(opts.PreserveStructure)
	if err != nil {
		http.Error(w, "destination resolve: "+err.Error(), http.StatusBadRequest)
		return
	}
	job, err := a.jobs.SubmitWithEnv(cleaned, destURI, backupOptions(opts), req.TotalBytes, dir, "", env)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, job.GetSnapshot())
	// Best-effort scrub of the in-memory plaintext config now that we've
	// pulled out the URI + env. Go's GC doesn't promise prompt zeroing;
	// this limits incidental exposure from a coredump captured mid-
	// handler. The env slice itself is intentionally NOT scrubbed — the
	// JobManager holds it for the lifetime of the job.
	for k := range d.Config {
		d.Config[k] = ""
	}
}

// resolveSavedDestination renders the /api/resolve-destination preview
// response for a saved-destination reference. Mirrors the host-path
// branch but emits a "DestinationURL = <kind>://<name> profile" line
// rather than the literal sync URI (which would leak the bucket /
// endpoint to the API response). Example mappings still come from the
// host-side source walk so users can see what's about to be uploaded.
func (a *API) resolveSavedDestination(w http.ResponseWriter, source, name string, dir Direction, preserveStructure bool) {
	if a.dests == nil {
		http.Error(w, "destinations subsystem not initialized", http.StatusServiceUnavailable)
		return
	}
	if !strings.HasPrefix(source, "/") {
		http.Error(w, "source must be an absolute path", http.StatusBadRequest)
		return
	}
	cleaned := filepath.Clean(source)
	if code, err := a.checkSyncSource(cleaned, dir); err != nil {
		http.Error(w, err.Error(), code)
		return
	}
	if !a.dests.exists(name) {
		http.Error(w, "destination not found: "+name, http.StatusNotFound)
		return
	}
	srcURL := normalizeAnyURI(cleaned, a.fuseMount, preserveStructure)
	// We deliberately do NOT call ToSyncURI here — that would force a
	// decryption + return a URI that, while not carrying credentials in
	// its argv form, still names the remote endpoint. Preview is a UI
	// affordance, not a place to leak the live URI. Surfacing the
	// profile name and kind is enough for the user to confirm the
	// right destination is picked.
	walkRoot := cleaned
	dmClean := filepath.Clean(a.destMount)
	if dir == DirectionOut && a.fuseMount != "" {
		rel := strings.TrimPrefix(cleaned, dmClean)
		walkRoot = strings.TrimSuffix(a.fuseMount, "/") + rel
	}
	samples := sampleSourceFiles(walkRoot, maxResolveExamples)
	mappings := make([]exampleMapping, 0, len(samples))
	for _, s := range samples {
		displayPath := s
		if dir == DirectionOut && a.fuseMount != "" {
			displayPath = cleaned + strings.TrimPrefix(s, walkRoot)
		}
		rel := strings.TrimPrefix(s, walkRoot)
		rel = strings.TrimPrefix(rel, "/")
		mappings = append(mappings, exampleMapping{
			SourcePath: displayPath,
			DestPath:   "[saved] " + name + ":" + rel,
		})
	}
	writeJSON(w, http.StatusOK, resolveDestResponse{
		SourceURL:       srcURL,
		DestinationURL:  "saved://" + name,
		ExampleMappings: mappings,
		Info:            "Files will be uploaded to the saved destination profile \"" + name + "\". Credentials are resolved at submit time and passed to juicefs sync via environment variables.",
	})
}

func (a *API) handleListJobs(w http.ResponseWriter, r *http.Request) {
	// Snapshot each job under its own lock before marshaling. The live
	// *Job pointers List() returns are mutated by the runner goroutine
	// (run() writes State/Last/Error under j.mu), so marshaling them
	// directly races json's field reads. GetSnapshot copies under j.mu.
	live := a.jobs.List()
	snaps := make([]Job, 0, len(live))
	for _, j := range live {
		snaps = append(snaps, j.GetSnapshot())
	}
	writeJSON(w, http.StatusOK, snaps)
}

// handlePreview walks the source path (file or directory) and returns
// aggregate stats: total file count, total size, top file extensions.
// Bounded by maxPreviewEntries to avoid hanging on enormous trees.
// 500k chosen so most personal libraries scan to completion (the prior
// 50k cap left root-level previews showing dramatically undercounted
// totals labeled as if they were final).
const maxPreviewEntries = 500000

func (a *API) handlePreview(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		http.Error(w, "path is required", http.StatusBadRequest)
		return
	}
	// SLICE 1: previews for DirectionOut start at a /jfs/... path the
	// host filesystem can't stat directly. Rewrite to the FUSE-mount
	// path before the os.Stat call; the user-facing reply is the same
	// (numbers don't change). Path-traversal guard switches helper
	// based on which root the request targets.
	statPath := path
	if a.jfsPathAllowed(path) {
		if a.fuseMount == "" {
			http.Error(w, "previewing /jfs requires embedded mode (FUSE mount)", http.StatusNotImplemented)
			return
		}
		vp, err := a.confineVolume(path, true)
		if err != nil {
			http.Error(w, "path outside the JuiceFS volume", http.StatusForbidden)
			return
		}
		statPath = vp.Fuse
	} else if !a.pathAllowed(path) {
		http.Error(w, "path outside permitted source roots", http.StatusForbidden)
		return
	}
	path = statPath
	type preview struct {
		Files       int64            `json:"files"`
		Directories int64            `json:"directories"`
		Bytes       int64            `json:"bytes"`
		ExtCounts   map[string]int64 `json:"ext_counts"` // .mp4 → 142, .mov → 38, ...
		Truncated   bool             `json:"truncated"`
	}
	out := preview{ExtCounts: map[string]int64{}}

	var walk func(p string) error
	visited := int64(0)
	walk = func(p string) error {
		if visited >= maxPreviewEntries {
			out.Truncated = true
			return filepath.SkipAll
		}
		entries, err := os.ReadDir(p)
		if err != nil {
			return err
		}
		for _, e := range entries {
			// Skip hidden entries entirely — matches the junk-filter
			// the sync runner applies AND keeps the visited counter
			// honest. Previously dotfile-heavy trees (e.g. Time
			// Machine backups full of ._ sidecars) would burn through
			// the 50k limit returning truncated=true alongside
			// files=0, which looked like an empty directory in the UI.
			if strings.HasPrefix(e.Name(), ".") {
				continue
			}
			visited++
			if visited >= maxPreviewEntries {
				out.Truncated = true
				return filepath.SkipAll
			}
			full := filepath.Join(p, e.Name())
			info, err := e.Info()
			if err != nil {
				continue
			}
			if e.IsDir() {
				out.Directories++
				if err := walk(full); err == filepath.SkipAll {
					return err
				}
			} else {
				out.Files++
				out.Bytes += info.Size()
				ext := strings.ToLower(filepath.Ext(e.Name()))
				if ext == "" {
					ext = "(no extension)"
				}
				out.ExtCounts[ext]++
			}
		}
		return nil
	}
	// If the path itself is a file, return single-file stats.
	info, err := os.Stat(path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !info.IsDir() {
		out.Files = 1
		out.Bytes = info.Size()
		ext := strings.ToLower(filepath.Ext(path))
		if ext == "" {
			ext = "(no extension)"
		}
		out.ExtCounts[ext] = 1
	} else {
		_ = walk(path)
	}
	writeJSON(w, http.StatusOK, out)
}

// resolveDestRequest mirrors the JSON body of POST /api/resolve-destination.
// Direction (SLICE 1) controls which side gets the host-path-vs-/jfs
// check; empty string defaults to DirectionIn for backwards compat.
type resolveDestRequest struct {
	Source            string    `json:"source"`
	Destination       string    `json:"destination"`
	Direction         Direction `json:"direction,omitempty"`
	PreserveStructure bool      `json:"preserve_structure"`
}

// exampleMapping describes one source→destination path pair for the
// destination preview UI. Helps users see exactly where their files
// will land before they hit Start.
type exampleMapping struct {
	SourcePath string `json:"source"`
	DestPath   string `json:"destination"`
}

// resolveDestResponse is the body returned from /api/resolve-destination.
// SourceURL/DestinationURL are the literal arguments that will be
// handed to `juicefs sync` (so users can verify the trailing-slash
// agreement that juicefs FATALs on). ExampleMappings shows up to
// maxExamples source-relative file paths and the corresponding host-side
// destination path the user will see in Finder.
type resolveDestResponse struct {
	SourceURL       string           `json:"source_url"`
	DestinationURL  string           `json:"destination_url"`
	ExampleMappings []exampleMapping `json:"example_mappings"`
	Info            string           `json:"info"`
}

// handleResolveDestination computes the resolved sync URLs + a few
// example file mappings for the dest-preview UI block. Read-only.
func (a *API) handleResolveDestination(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req resolveDestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Source == "" || req.Destination == "" {
		http.Error(w, "source and destination are required", http.StatusBadRequest)
		return
	}
	dir := req.Direction
	if dir == "" {
		dir = DirectionIn
	}
	if !validDirection(dir) {
		http.Error(w, fmt.Sprintf("unknown direction %q (expected in|out|between)", dir), http.StatusBadRequest)
		return
	}
	source := strings.TrimSpace(req.Source)
	dest := strings.TrimSpace(req.Destination)
	// SLICE-5 saved-destination preview path: when the dest field is a
	// "<kind>://<name>" dropdown selection, render a preview that shows
	// the resolved sync URI (with credentials redacted) so the user can
	// confirm the right profile is picked before hitting Start. The
	// example-mapping walk still uses the source path on disk.
	if name, ok := parseSavedDestRef(dest); ok {
		a.resolveSavedDestination(w, source, name, dir, req.PreserveStructure)
		return
	}
	// Reject URL-scheme strings on both sides — same protection as
	// handleMigrate, so the preview shows the same constraints.
	if i := strings.Index(source, "://"); i > 0 && i < 10 {
		http.Error(w, "source must be a path, not a URL", http.StatusBadRequest)
		return
	}
	if i := strings.Index(dest, "://"); i > 0 && i < 10 {
		http.Error(w, "destination must be a path, not a URL", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(source, "/") {
		http.Error(w, "source must be an absolute path", http.StatusBadRequest)
		return
	}
	if !strings.HasPrefix(dest, "/") {
		http.Error(w, "destination must be an absolute path", http.StatusBadRequest)
		return
	}
	source = filepath.Clean(source)
	dest = filepath.Clean(dest)
	dmClean := filepath.Clean(a.destMount)

	if err := validateDirectionPair(dir, source, dest); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	switch dir {
	case DirectionIn:
		if !a.pathAllowed(source) {
			http.Error(w, "source outside permitted source roots", http.StatusForbidden)
			return
		}
		if dest != dmClean && !strings.HasPrefix(dest, dmClean+"/") {
			http.Error(w, "destination must be under "+a.destMount, http.StatusForbidden)
			return
		}
		if a.fuseMount != "" {
			if _, err := a.confineVolume(dest, true); err != nil {
				http.Error(w, "destination outside the JuiceFS volume", http.StatusForbidden)
				return
			}
		}
	case DirectionOut:
		if !a.jfsVolumeSourceAllowed(source) {
			http.Error(w, "source outside /jfs (FUSE mount)", http.StatusForbidden)
			return
		}
		if !a.pathAllowed(dest) {
			http.Error(w, "destination outside permitted roots", http.StatusForbidden)
			return
		}
	case DirectionBetween:
		// Unreachable: validateDirectionPair already returned the
		// "configure a second JuiceFS destination first" stub error.
		http.Error(w, "JuiceFS-to-JuiceFS preview lands in slice-4", http.StatusNotImplemented)
		return
	}

	// Resolve to the exact URL forms RunSync will use, via the same
	// normalize helpers — no JS-side replica that could drift. Source
	// runs through normalizeAnyURI so /jfs/... sources (Out) get the
	// FUSE-mount rewrite; In direction sources fall through to the
	// plain file:// branch identically to normalizeSourceURI.
	srcURL := normalizeAnyURI(source, a.fuseMount, req.PreserveStructure)
	var destURL string
	switch dir {
	case DirectionIn:
		if a.fuseMount != "" {
			destURL = normalizeDestURIEmbedded(dest, a.fuseMount, req.PreserveStructure)
		} else {
			destURL = normalizeDestURIJFS(dest, a.volName, req.PreserveStructure)
		}
	case DirectionOut:
		// Out-direction dest is a host path, not a JuiceFS path.
		destURL = normalizeAnyURI(dest, "", req.PreserveStructure)
	}

	// Sample up to maxExamples files from the source tree. For a single
	// file, the sample is just that file. For a directory, walk shallow-
	// first and stop at maxExamples to keep the preview snappy.
	//
	// For DirectionOut, the source the UI shows is a /jfs/... path but
	// sampleSourceFiles needs to os.ReadDir on the actual FUSE-mount
	// path. We walk the FUSE-mount form and then rewrite the sampled
	// paths back to the /jfs/... shape so the UI's preview block
	// matches the path the user picked. Without this the preview would
	// either fail to stat (no such file in the host filesystem) or
	// leak the FUSE-mount path into the UI.
	walkRoot := source
	if dir == DirectionOut && a.fuseMount != "" {
		rel := strings.TrimPrefix(source, dmClean)
		walkRoot = strings.TrimSuffix(a.fuseMount, "/") + rel
	}
	samples := sampleSourceFiles(walkRoot, maxResolveExamples)
	mappings := make([]exampleMapping, 0, len(samples))
	for _, s := range samples {
		// Map the FUSE-mount-rooted sample back to the user-facing
		// /jfs/... prefix for the UI. For In, walkRoot == source so
		// the substitution is a no-op.
		displayPath := s
		if dir == DirectionOut && a.fuseMount != "" {
			displayPath = source + strings.TrimPrefix(s, walkRoot)
		}
		// rel is source-relative; same string is also the destination
		// suffix when preserve_structure=true (1:1 mapping). For
		// preserve_structure=false, juicefs sync prepends the source
		// basename, so the destination gains an extra path segment.
		rel := strings.TrimPrefix(s, walkRoot)
		rel = strings.TrimPrefix(rel, "/")
		// Both preserve_structure settings copy the source's contents
		// into the destination itself (RunSync).
		destPath := filepath.Join(dest, rel)
		mappings = append(mappings, exampleMapping{
			SourcePath: displayPath,
			DestPath:   destPath,
		})
	}

	info := "Files will be copied 1:1: the contents of the source folder go into the destination, preserving the folder structure under the source."

	writeJSON(w, http.StatusOK, resolveDestResponse{
		SourceURL:       srcURL,
		DestinationURL:  destURL,
		ExampleMappings: mappings,
		Info:            info,
	})
}

// maxResolveExamples caps the number of sample file paths returned by
// /api/resolve-destination so the preview stays cheap even on large
// trees. The UI shows ~3, so a few extras absorbs hidden/skipped files.
const maxResolveExamples = 5

// sampleSourceFiles walks `root` shallow-first and returns up to `limit`
// regular file paths, skipping dotfiles (which match the auto-junk
// filter). If `root` is a regular file, returns [root].
//
// Each discovered path is re-validated under the resolved root to
// prevent symlinked subdirectories from causing the preview to leak
// filenames from outside the configured source root. Caller has
// already validated `root` itself via pathAllowed; this layer guards
// against symlinks planted in writable source trees by other users.
func sampleSourceFiles(root string, limit int) []string {
	info, err := os.Stat(root)
	if err != nil {
		return nil
	}
	if !info.IsDir() {
		return []string{root}
	}
	rootResolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		rootResolved = root
	}
	underRoot := func(p string) bool {
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil {
			return false
		}
		return resolved == rootResolved || strings.HasPrefix(resolved, rootResolved+string(filepath.Separator))
	}
	out := make([]string, 0, limit)
	// Breadth-first so the user sees representative files near the top
	// of the tree, not the alphabetically-first deep branch.
	queue := []string{root}
	for len(queue) > 0 && len(out) < limit {
		dir := queue[0]
		queue = queue[1:]
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		// Files first, then dirs, so we return file samples sooner.
		var subdirs []string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".") {
				continue
			}
			full := filepath.Join(dir, e.Name())
			if !underRoot(full) {
				continue
			}
			if e.IsDir() {
				subdirs = append(subdirs, full)
			} else if len(out) < limit {
				out = append(out, full)
			}
		}
		queue = append(queue, subdirs...)
	}
	return out
}

// handleJobOps routes /api/jobs/{id} and /api/jobs/{id}/stream.
// Uses a.prefix to strip the mount prefix in embedded mode — without
// this, r.URL.Path is "/manager/api/jobs/..." and TrimPrefix against
// "/api/jobs/" returns the whole path unchanged, causing every job-
// specific endpoint to return 400. Caught by Rule 4 review.
func (a *API) handleJobOps(w http.ResponseWriter, r *http.Request) {
	suffix := strings.TrimPrefix(r.URL.Path, a.prefix+"/api/jobs/")
	if suffix == r.URL.Path {
		// TrimPrefix is a no-op when prefix doesn't match → bug.
		// Fall back to the unprefixed form for safety in standalone
		// mode (a.prefix == "" already, but defensive).
		suffix = strings.TrimPrefix(r.URL.Path, "/api/jobs/")
	}
	if suffix == "" {
		http.Error(w, "job id required", http.StatusBadRequest)
		return
	}
	parts := strings.SplitN(suffix, "/", 2)
	id := parts[0]
	subpath := ""
	if len(parts) > 1 {
		subpath = parts[1]
	}

	switch {
	case r.Method == http.MethodGet && subpath == "":
		j := a.jobs.Get(id)
		if j == nil {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		// Marshal a locked snapshot, not the live pointer — run() mutates
		// the job concurrently (data race with json's field reads). Pass
		// &snap (not snap) so we don't copy the Job's embedded Mutex into
		// the any-arg (go vet copylock); json marshals the pointee fine.
		snap := j.GetSnapshot()
		writeJSON(w, http.StatusOK, &snap)
	case r.Method == http.MethodGet && subpath == "stream":
		a.streamJob(w, r, id)
	case r.Method == http.MethodDelete && subpath == "":
		ok := a.jobs.Cancel(id)
		if !ok {
			http.Error(w, "job not found or not cancellable", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

// streamJob fans out ProgressEvent over Server-Sent Events.
func (a *API) streamJob(w http.ResponseWriter, r *http.Request, id string) {
	ch, cleanup, ok := a.jobs.Subscribe(id)
	if !ok {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	defer cleanup()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, _ := w.(http.Flusher)

	for {
		select {
		case ev, more := <-ch:
			if !more {
				// Channel closed → job is in a terminal state.
				return
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		case <-r.Context().Done():
			return
		}
	}
}

// handleStatic serves the embedded UI assets.
func (a *API) handleStatic(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w.Header())
	path := strings.TrimPrefix(r.URL.Path, "/")
	if path == "" {
		path = "index.html"
	}
	data, err := staticFS.ReadFile("static/" + path)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	// Manager assets are embedded into the release binary and can change at
	// every candidate commit. Require revalidation so a browser cannot keep a
	// previous RC's CSS or client logic after the container is replaced.
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	switch filepath.Ext(path) {
	case ".html":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", cspForHTML(data))
	case ".js":
		w.Header().Set("Content-Type", "application/javascript")
	case ".css":
		w.Header().Set("Content-Type", "text/css")
	case ".svg":
		w.Header().Set("Content-Type", "image/svg+xml")
	case ".woff2":
		w.Header().Set("Content-Type", "font/woff2")
	}
	_, _ = w.Write(data)
}

// jfsPathAllowed returns true iff `p` is the JuiceFS user-facing
// prefix (a.destMount, e.g. "/jfs") or under it. Used for the
// SLICE-1 /api/browse-jfs handler and the DirectionOut source check
// — both need to confirm a user-supplied path resolves inside the
// JuiceFS volume rather than escaping to the host filesystem.
//
// This is a text check only. The volume holds user data, including
// symlinks any client can write, and the kernel follows them when the
// Manager opens a path under the FUSE mount. A caller that opens the
// path must also pass confineVolumePath (jfspath.go), which resolves
// it the way the kernel does.
func (a *API) jfsPathAllowed(p string) bool {
	cleaned := filepath.Clean(p)
	dm := filepath.Clean(a.destMount)
	return cleaned == dm || strings.HasPrefix(cleaned, dm+"/")
}

// validDirection reports whether dir is one of the recognized sync
// directions ("" is the pre-SLICE-1 default and means In).
func validDirection(dir Direction) bool {
	switch dir {
	case "", DirectionIn, DirectionOut, DirectionBetween:
		return true
	}
	return false
}

// checkSyncSource is the single default-deny source gate shared by
// handleMigrate, submitSavedDestination, resolveSavedDestination and the
// schedule gate. In (or "") sources must be under sourceRoots; Out and
// Between sources must be under /jfs and must resolve inside the FUSE
// mount; any other direction is refused.
// It returns the HTTP status to use alongside the error.
func (a *API) checkSyncSource(path string, dir Direction) (int, error) {
	switch dir {
	case DirectionIn, "":
		if !a.pathAllowed(path) {
			return http.StatusForbidden, fmt.Errorf("source outside permitted source roots")
		}
	case DirectionOut, DirectionBetween:
		// Text check plus, in embedded mode, where the kernel lands
		// (confineVolumePath): a symlink stored in the volume must not
		// lead the source outside it.
		if !a.jfsVolumeSourceAllowed(path) {
			return http.StatusForbidden, fmt.Errorf("source outside /jfs (FUSE mount)")
		}
	default:
		return http.StatusBadRequest, fmt.Errorf("unknown direction %q (expected in|out|between)", dir)
	}
	return 0, nil
}

// pathAllowed returns true iff `p` is under one of the configured
// source roots, judged where the kernel would land when opening `p`.
//
// `p` is resolved with walkPhysicalPath (pathresolve.go), the resolver
// shared with the volume side and file destinations: symlinks are
// followed segment by segment, and ".." is applied after the symlink
// before it,
// the same way the kernel does it. ".." is NOT collapsed as text
// first: "<root>/link/../x" lands under link's target, not at
// "<root>/x". Roots are resolved the same way, so a root reached
// through a symlink (macOS /var -> /private/var) still matches a path
// that does not exist yet.
//
// A caller that checks a path must use exactly that text afterwards.
// The check is not atomic with the later open: a symlink swapped in
// after the check is not caught.
func (a *API) pathAllowed(p string) bool {
	resolved, err := walkPhysicalPath(p, false)
	if err != nil {
		return false
	}
	for _, root := range a.sourceRoots {
		rootResolved, err := walkPhysicalPath(root, false)
		if err != nil {
			continue
		}
		if pathWithin(resolved, rootResolved) {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(body)
}

// Compile-time check that the embedded FS resolved.
var _ fs.FS = staticFS
