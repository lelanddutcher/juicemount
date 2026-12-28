package serve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	jmlibnfs "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// ErrCleanupIncomplete marks teardown that retained serving dependencies
// because a component could not prove completion; retry Stop until settled.
var ErrCleanupIncomplete = errors.New("CLI cleanup incomplete; serving dependencies retained")

const (
	backendFailuresToOffline = 2
	cleanupRetryInterval     = 5 * time.Second
)

// Runtime is one live, assembled JuiceMount client stack.
type Runtime struct {
	cfg          Config
	hooks        Hooks
	cleanup      StartupCleanup
	stopMu       sync.Mutex
	stage        int
	partialStart bool
	stopping     atomic.Bool

	store        *metadata.Store
	rc           *metadata.RedisClient
	cacheSession *cache.Session
	cacheNet     *CacheNetworkOwner
	cacheHandler atomic.Pointer[jmnfs.JuiceMountHandler]
	fuseMgr      *health.FUSEManager
	fuseReceipt  *health.MountReceipt
	srv          *jmnfs.Server
	spool        *jmnfs.SpoolStore
	drainer      atomic.Pointer[jmnfs.Drainer]
	leases       *jmnfs.ProjectLeaseClient
	reach        *health.Reachability
	netWatcher   *health.NetWatcher
	monitor      *health.HealthMonitor
	metricsSrv   *metrics.Server
	engineShadow *enginehost.Supervisor
	engineDoor   *enginehost.Door
	engine       jmnfs.Engine
	engineLevel  enginehost.Level
	directSup    *enginehost.Supervisor // LevelDirect: the standalone helper; no FUSE mount
	directEng    *jmnfs.DirectEngine
	directReach  atomic.Pointer[health.Reachability]
	candidates   chan metadata.CacheCandidate

	// Test seam for deterministic rollback-incomplete coverage.
	rollbackFUSEHook func() error
}

func (r *Runtime) Config() Config                     { return r.cfg }
func (r *Runtime) Server() *jmnfs.Server              { return r.srv }
func (r *Runtime) Handler() *jmnfs.JuiceMountHandler  { return r.srv.Handler() }
func (r *Runtime) Store() *metadata.Store             { return r.store }
func (r *Runtime) Redis() *metadata.RedisClient       { return r.rc }
func (r *Runtime) CacheSession() *cache.Session       { return r.cacheSession }
func (r *Runtime) Reachability() *health.Reachability { return r.reach }
func (r *Runtime) NetWatcher() *health.NetWatcher     { return r.netWatcher }
func (r *Runtime) Monitor() *health.HealthMonitor     { return r.monitor }
func (r *Runtime) Drainer() *jmnfs.Drainer            { return r.drainer.Load() }
func (r *Runtime) Spool() *jmnfs.SpoolStore           { return r.spool }
func (r *Runtime) FUSEManager() *health.FUSEManager   { return r.fuseMgr }
func (r *Runtime) MetricsAddr() string {
	if r.metricsSrv != nil {
		return r.metricsSrv.Addr()
	}
	return r.cfg.MetricsAddr
}

// StartupCleanup unwinds acquired resources in reverse order on failure.
type StartupCleanup struct{ Steps []func() }

func (c *StartupCleanup) Add(step func()) { c.Steps = append(c.Steps, step) }

func (c *StartupCleanup) Fail(err error) error {
	for i := len(c.Steps) - 1; i >= 0; i-- {
		c.Steps[i]()
	}
	c.Steps = nil
	return err
}

// OpenCheckedStore opens the SQLite mirror, initializes spool schema, and
// refuses unresolved spool publications before any subsystem touches the volume.
func OpenCheckedStore(path string) (*metadata.Store, error) {
	store, err := metadata.Open(path)
	if err != nil {
		return nil, err
	}
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("initialize spool schema: %w", err)
	}
	if err := store.CheckSpoolRecovery(); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("inspect spool publication before serving: %w", err)
	}
	return store, nil
}

// unfinishedSpoolRows counts undrained spool_entries and pending_symlinks
// matching bridge/cbridge.go's startupUnfinishedSpoolRows.
func unfinishedSpoolRows(db *sql.DB) (int, error) {
	var files, symlinks int
	if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state != ?`, metadata.DrainDone).Scan(&files); err != nil {
		return 0, err
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM pending_symlinks`).Scan(&symlinks); err != nil {
		return 0, err
	}
	return files + symlinks, nil
}

// FailStartup retires the listener, quiesces clients, stops the handler, and
// rolls back FUSE before running cleanup. Incomplete steps retain dependencies.
func FailStartup(err error, retire func() error, quiesce, stopHandler func() bool,
	rollback func() error, cleanup *StartupCleanup) error {
	if retireErr := retire(); retireErr != nil {
		return errors.Join(err, ErrCleanupIncomplete, fmt.Errorf("NFS listener retirement incomplete: %w", retireErr))
	}
	if !quiesce() {
		return errors.Join(err, ErrCleanupIncomplete, errors.New("NFS clients did not quiesce"))
	}
	if !stopHandler() {
		return errors.Join(err, ErrCleanupIncomplete, errors.New("NFS handler cleanup incomplete"))
	}
	if rollbackErr := rollback(); rollbackErr != nil {
		return errors.Join(err, ErrCleanupIncomplete, rollbackErr)
	}
	return cleanup.Fail(err)
}

// RunStartup orders spool recovery, FUSE mount, boot sync, listener, and workers.
func RunStartup(prepareSpool, prepareFUSE func() error, syncMirror func(), startListener func() error,
	startWorkers func(), onFailure func(error) error) error {
	if err := prepareSpool(); err != nil {
		return onFailure(err)
	}
	if err := prepareFUSE(); err != nil {
		return onFailure(err)
	}
	syncMirror()
	if err := startListener(); err != nil {
		return onFailure(err)
	}
	startWorkers()
	return nil
}

// NewReplacementLeases constructs and attaches the replacement-recovery lease
// client without dialing.
func NewReplacementLeases(enabled bool, redisURL string, spool *jmnfs.SpoolStore, drainer *jmnfs.Drainer) (*jmnfs.ProjectLeaseClient, error) {
	if !enabled {
		return nil, nil
	}
	if spool == nil || drainer == nil {
		return nil, errors.New("replacement recovery requires a spool and drainer")
	}
	leases, err := jmnfs.NewProjectLeaseClient(jmnfs.ProjectLeaseConfig{RedisURL: redisURL, Spool: spool})
	if err != nil {
		return nil, err
	}
	drainer.SetProjectLeases(leases)
	return leases, nil
}

// BuildHealthConfig builds health.Config, suppressing client mount probing in
// server-only mode.
func BuildHealthConfig(redisURL, minioURL, fusePath, mountPoint string, serverOnly bool) health.Config {
	redisAddr, _, _ := metadata.ParseRedisURL(redisURL)
	if serverOnly {
		mountPoint = ""
	}
	return health.Config{
		RedisURL:      redisAddr,
		MinIOURL:      minioURL,
		FUSEPath:      fusePath,
		NFSMountPoint: mountPoint,
	}
}

// PrepareServerShutdown disables restarts and quiesces active NFS clients.
func PrepareServerShutdown(srv *jmnfs.Server, deadline time.Duration) bool {
	if err := srv.DisableStart(); err != nil {
		jmlog.Error("cannot retire NFS listener", "error", err)
		return false
	}
	return srv.QuiesceClients(deadline)
}

func buildFUSEConfig(cfg Config, juiceFSBin, routeAddr string) health.FUSEConfig {
	return health.FUSEConfig{
		RedisURL:        cfg.RedisURL,
		MountPoint:      cfg.FUSEPath,
		JuiceFSBin:      juiceFSBin,
		BucketOverride:  cfg.BucketOverride,
		CacheDir:        cfg.FUSECacheDir,
		CacheSize:       cacheSizeArg(cfg.CacheSizeMB),
		FreeSpaceRatio:  cfg.FreeSpaceRatio,
		FUSEMetricsAddr: cfg.FUSEMetricsAddr,
		RouteTarget:     routeAddr,
		ServerGone:      health.ServerGonePath(cfg.DBPath),
		ObjectKey:       health.ObjectKey{AccessKey: cfg.ObjectAccessKey, SecretKey: cfg.ObjectSecretKey},
	}
}

func retryCleanup(ctx context.Context, attempt func() error) error {
	for {
		err := attempt()
		if !errors.Is(err, ErrCleanupIncomplete) {
			return err
		}
		jmlog.Warn("cleanup incomplete; retaining serving dependencies", "error", err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(cleanupRetryInterval):
		}
	}
}

// Start assembles and starts every JuiceMount client subsystem in canonical
// order. When startup fails and teardown completes, Start returns (nil, err).
// If ctx expires while teardown is still incomplete (errors.Is(err,
// ErrCleanupIncomplete)), Start returns (r, err) so the caller retains custody
// of the live dependencies and can retry r.Stop until settled.
func Start(ctx context.Context, cfg Config, hooks Hooks) (*Runtime, error) {
	if err := cfg.Normalize(); err != nil {
		return nil, err
	}
	r := &Runtime{cfg: cfg, hooks: hooks, candidates: make(chan metadata.CacheCandidate, 16)}
	return startRuntime(ctx, r)
}

func startRuntime(ctx context.Context, r *Runtime) (*Runtime, error) {
	store, err := OpenCheckedStore(r.cfg.DBPath)
	if err != nil {
		return nil, fmt.Errorf("open metadata store: %w", err)
	}
	r.store = store
	r.cleanup.Add(func() { _ = store.Close() })

	// Parity with bridge/cbridge.go: even if spool is disabled, unfinished
	// entries from a prior run must force spool recovery on before SyncOnce so
	// reconciliation never prunes undrained LocalOnly rows.
	unfinished, err := unfinishedSpoolRows(store.DB())
	if err != nil {
		return nil, r.cleanup.Fail(fmt.Errorf("inspect unfinished spool entries: %w", err))
	}
	if !r.cfg.SpoolEnabled && unfinished > 0 {
		jmlog.Warn("spool disabled but unfinished entries exist — enabling spool for recovery before serving",
			"unfinished_files", unfinished)
		r.cfg.SpoolEnabled = true
		if r.cfg.SpoolDir == "" {
			if envDir := os.Getenv("JM_SPOOL_DIR"); envDir != "" {
				r.cfg.SpoolDir = envDir
			} else {
				r.cfg.SpoolDir = defaultSpoolDir()
			}
		}
	}

	if err := r.assemble(ctx); err != nil {
		if errors.Is(err, ErrCleanupIncomplete) {
			r.partialStart = true
			return r, err
		}
		return nil, err
	}
	return r, nil
}

func (r *Runtime) assemble(ctx context.Context) error {
	cfg := &r.cfg
	rc, err := metadata.NewRedisClient(cfg.RedisURL, r.store)
	if err != nil {
		return r.cleanup.Fail(fmt.Errorf("Redis connect: %w", err))
	}
	r.rc = rc
	r.cleanup.Add(rc.Stop)

	cachePaths, err := metadata.OpenCachePathEligibility(r.store)
	if err != nil {
		return r.cleanup.Fail(fmt.Errorf("open cache path eligibility: %w", err))
	}
	if r.engineLevel, err = resolveEngineLevel(*cfg); err != nil {
		return r.cleanup.Fail(err)
	}
	jmlog.Info("engine level", "level", r.engineLevel.String())
	direct := r.engineLevel == enginehost.LevelDirect
	juiceFSBin := cfg.JuiceFSBin
	if juiceFSBin == "" && (direct || !cfg.NoFUSE || cfg.ExternalBundled) {
		juiceFSBin = health.ResolveJuiceFSBinary()
	}
	stateDir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return r.cleanup.Fail(fmt.Errorf("cache state directory: %w", err))
	}
	cacheOpts, err := redisurl.Parse(cfg.RedisURL)
	if err != nil {
		return r.cleanup.Fail(fmt.Errorf("cache Redis endpoint: %w", err))
	}
	r.cacheNet = NewCacheNetworkOwner(nil, rc)
	r.cacheNet.onReach = r.hooks.OnReachabilityChange
	r.cacheSession, err = cache.NewSession(cache.SessionConfig{
		Store: r.store, LogicalURL: cfg.RedisURL,
		Selection: []string{cfg.BucketOverride, "", ""},
		Options:   cacheOpts, StateDir: stateDir, JuiceFSBin: juiceFSBin,
		VerifyReader: func(rd *cache.Reader) error {
			if juiceFSBin == "" {
				return cache.ErrReaderUnavailable
			}
			return rd.VerifyWithBinary(context.Background(), juiceFSBin)
		},
		OnReader: func(rd *cache.Reader) {
			if h := r.cacheHandler.Load(); h != nil {
				h.SetCacheReader(rd)
			}
		},
		OnQualified: r.cacheNet.QualificationChanged,
		OnStatus: func(qualified bool, err error) {
			if h := r.cacheHandler.Load(); h != nil {
				h.SetCacheBackendStatus(qualified, err)
			}
		},
	})
	if err != nil {
		return r.cleanup.Fail(fmt.Errorf("bind cache session: %w", err))
	}
	// Clear process singletons AFTER cacheSession.Stop() and cacheNet.Stop()
	// finish (LIFO) so Stop callbacks cannot leave autoOffline latched true.
	r.cleanup.Add(func() { pin.SetAutoOffline(false, "") })
	r.cleanup.Add(r.cacheSession.Stop)
	r.cacheNet.SetSession(r.cacheSession)
	r.cleanup.Add(r.cacheNet.Stop)

	if r.engineLevel >= enginehost.LevelReads && !direct && !cfg.NoFUSE {
		if socketBase, sockErr := engineSocketBase(*cfg); sockErr != nil {
			return r.cleanup.Fail(fmt.Errorf("engine level %s: socket directory: %w", r.engineLevel, sockErr))
		} else {
			r.engineDoor = enginehost.NewDoor(enginehost.DoorConfig{
				SocketBase:    socketBase,
				ExpectVersion: enginehost.ExpectedJuiceFSVersion,
			})
			r.cleanup.Add(r.engineDoor.Close)
		}
	}

	routeAddr, _, _ := metadata.ParseRedisURL(cfg.RedisURL)
	if direct {
		// Standalone engine-direct: no macFUSE mount, no FUSE manager, no
		// FUSE identity path. Every operation goes through the helper socket.
		cfg.FUSEPath = ""
		pin.SetFUSEIdentityPath("") // nothing left over from an earlier FUSE runtime
		pin.SetBlockCacheMetricsAddr("")
		if err := r.startDirect(juiceFSBin, routeAddr); err != nil {
			return r.cleanup.Fail(err)
		}
	} else if !cfg.NoFUSE {
		fuseCfg := buildFUSEConfig(*cfg, juiceFSBin, routeAddr)
		fuseCfg.EngineDoor = r.engineDoor
		r.fuseMgr, err = health.NewGenerationFUSEManager(fuseCfg)
		if err != nil {
			return r.cleanup.Fail(fmt.Errorf("reserve FUSE generation: %w", err))
		}
		cfg.FUSEPath = r.fuseMgr.MountPoint()
		pin.SetBlockCacheMetricsAddr(r.fuseMgr.EffectiveMetricsAddr())
		r.cleanup.Add(func() { pin.SetBlockCacheMetricsAddr("") })
	} else if cfg.FUSEMetricsAddr != "" {
		pin.SetBlockCacheMetricsAddr(cfg.FUSEMetricsAddr)
		r.cleanup.Add(func() { pin.SetBlockCacheMetricsAddr("") })
	}

	if !direct {
		pin.SetFUSEIdentityPath(cfg.FUSEPath)
		r.cleanup.Add(func() { pin.SetFUSEIdentityPath("") })
	}
	srvCfg := jmnfs.Config{ListenAddr: cfg.NFSListenAddr, FUSEPath: cfg.FUSEPath, VolumeName: cfg.VolumeName,
		ExportStateDir: jmnfs.ExportStateDirFor(cfg.DBPath), ExportVolume: jmnfs.ExportVolume(cfg.RedisURL)}
	if cfg.SkipNFSMount {
		// Somebody else mounts the volume, and nobody takes that mount away when
		// this process dies: its programs go on after a crash.
		srvCfg.ExportMounted = mounttable.ShowsExport
	}
	if direct {
		r.srv = jmnfs.NewServerWithOptions(srvCfg, r.store, jmnfs.WithEngine(r.directEng))
	} else if r.engineLevel >= enginehost.LevelReads {
		hybrid := jmnfs.NewHybridEngine(
			jmnfs.NewFUSEEngine(cfg.FUSEPath),
			r.engineDoor,
			jmnfs.WithControlOverDoor(r.engineLevel >= enginehost.LevelControl),
			jmnfs.WithMetaOverDoor(r.engineLevel >= enginehost.LevelMeta),
			jmnfs.WithWritesOverDoor(r.engineLevel >= enginehost.LevelWrites),
		)
		r.engine = hybrid
		r.cleanup.Add(func() { _ = hybrid.Close() })
		r.srv = jmnfs.NewServerWithOptions(srvCfg, r.store, jmnfs.WithEngine(hybrid))
	} else {
		r.srv = jmnfs.NewServer(srvCfg, r.store)
	}
	h := r.srv.Handler()
	h.SetBoundCacheSession(r.cacheSession, rc, cachePaths)
	r.cacheHandler.Store(h)
	if saved := r.cacheSession.Reader(); saved != nil {
		h.SetCacheReader(saved)
	}
	h.SetRedisClient(rc)
	if cfg.DBPath != ":memory:" {
		h.SidecarPersistEnable(filepath.Join(stateDir, "sidecars.gob"))
		r.cleanup.Add(h.SidecarPersistStop)
	}
	if r.fuseMgr != nil {
		r.fuseMgr.SetOnRemount(func() {
			closed, marked := h.FlushStaleFDs()
			jmlog.Info("fd pool flushed after FUSE remount", "closed_idle", closed, "marked_stale_held", marked)
			if r.hooks.OnRemountRecovery != nil {
				r.hooks.OnRemountRecovery()
			}
		})
	}

	// Reconciler path config & candidate sink must land before rc.Start().
	rc.SetPathConfig(cfg.MountPoint, cfg.FUSEPath)
	if cfg.ReconcileEvery > 0 {
		rc.SetReconcileInterval(cfg.ReconcileEvery)
	}
	rc.SetCacheCandidateSink(func(c metadata.CacheCandidate) {
		select {
		case r.candidates <- c:
		default:
		}
	})
	r.buildNetworkMonitors(routeAddr)

	if err := RunStartup(
		func() error { return r.prepareSpool(h) },
		r.prepareFUSE,
		func() { r.bootSync(ctx) },
		func() error {
			if err := r.srv.Start(); err != nil {
				return fmt.Errorf("NFS server start: %w", err)
			}
			return nil
		},
		func() { r.startWorkers(h) },
		func(err error) error {
			return retryCleanup(ctx, func() error {
				return FailStartup(err, r.srv.DisableStart, func() bool {
					return r.srv.QuiesceClients(7 * time.Second)
				}, h.StopHandler, r.rollbackFUSE, &r.cleanup)
			})
		},
	); err != nil {
		return err
	}
	jmlog.Info("nfs server listening", "addr", r.srv.Addr())
	r.finishStart()
	return nil
}

func cacheSizeArg(mb int64) string {
	if mb <= 0 {
		return ""
	}
	return strconv.FormatInt(mb, 10)
}

// DirectHelperConfig is the launch config of the standalone engine-direct
// helper (LevelDirect): read-write, with its own block cache, no macFUSE mount.
// volume gives the FUSEConfig a mount of this volume would get; it is read now
// for the binary and the credentials, and again before each start for the
// settings (health.DirectHelperLaunch). The password goes by the start message.
func DirectHelperConfig(volume func() health.FUSEConfig, socketBase, logPath string, allow func() bool) enginehost.Config {
	v := volume()
	metaURL, metaPassword := health.SplitMetaPassword(v.RedisURL)
	return enginehost.Config{
		Bin: v.JuiceFSBin, Args: []string{"jm-engine", metaURL}, Env: health.DirectHelperEnvironment(v.ServerGone),
		MetaPassword: metaPassword,
		ObjectKey:    enginehost.ObjectKey{AccessKey: v.ObjectKey.AccessKey, SecretKey: v.ObjectKey.SecretKey},
		SocketBase:   socketBase, LogPath: logPath, Allow: allow,
		ExpectVersion: enginehost.ExpectedJuiceFSVersion,
		Prepare:       health.DirectHelperLaunch(volume),
		// The app is offline for the first moments of each start, and ends it in
		// several places. Without a mount every file waits for the helper, so
		// look often; allow reads two flags.
		AllowPollInterval: 200 * time.Millisecond,
	}
}

// DirectHelperEvidence reports the helper's readiness where a FUSE mount's
// steady evidence goes: with no mount, the helper is the "fuse" component.
func DirectHelperEvidence(sup *enginehost.Supervisor) func() health.FUSESteadyEvidence {
	return func() health.FUSESteadyEvidence {
		ready := sup.Status().State == enginehost.StateReady
		return health.FUSESteadyEvidence{Ready: ready, ChildProven: true, ChildAlive: ready,
			Problem: "the JuiceFS engine helper is not running"}
	}
}

// DirectHelperMetrics reads the helper's counters over its socket, where a
// mount has a metrics port.
func DirectHelperMetrics(sup *enginehost.Supervisor) func() ([]byte, bool) {
	return func() ([]byte, bool) {
		cl := sup.Client()
		if cl == nil {
			return nil, false
		}
		st, err := cl.Stats(3 * time.Second)
		return []byte(st.Metrics), err == nil && st.Metrics != ""
	}
}

// startDirect launches the standalone helper and its DirectEngine. Teardown is
// registered on the startup cleanup and repeated, idempotently, by Stop.
func (r *Runtime) startDirect(bin, routeAddr string) error {
	cfg := &r.cfg
	socketBase, err := engineSocketBase(*cfg)
	if err != nil {
		return fmt.Errorf("engine direct: socket directory: %w", err)
	}
	logDir := cfg.LogDir
	if logDir == "" {
		logDir = cfg.DataDir
	}
	allow := func() bool { // paused, not looping in back-off, while offline or unreachable
		if pin.IsOffline() {
			return false
		}
		rc := r.directReach.Load()
		return rc == nil || rc.Reachable()
	}
	volume := buildFUSEConfig(*cfg, bin, routeAddr)
	sup, err := enginehost.StartDirect(DirectHelperConfig(func() health.FUSEConfig { return volume },
		socketBase, filepath.Join(logDir, "juicefs-engine.log"), allow))
	if err != nil {
		return fmt.Errorf("engine direct: %w", err)
	}
	pin.SetBlockCacheMetricsSource(DirectHelperMetrics(sup))
	r.directSup, r.directEng = sup, jmnfs.NewDirectEngine(sup)
	r.engine = r.directEng
	r.cleanup.Add(func() {
		pin.SetBlockCacheMetricsAddr("")
		_ = r.directEng.Close()
		enginehost.StopShadow(r.directSup)
	})
	return nil
}

func (r *Runtime) prepareFUSE() error {
	if r.directSup != nil {
		return nil // no mount; the helper is already starting and fails closed until ready
	}
	if r.cfg.NoFUSE {
		if _, err := os.Stat(r.cfg.FUSEPath); err != nil {
			return fmt.Errorf("FUSE mount not found at %s (use without --no-fuse to auto-mount): %w", r.cfg.FUSEPath, err)
		}
		return nil
	}
	var err error
	if r.fuseReceipt, err = r.fuseMgr.MountWithReceipt(); err != nil {
		return fmt.Errorf("JuiceFS FUSE mount: %w", err)
	}
	return nil
}

func (r *Runtime) rollbackFUSE() error {
	if r.rollbackFUSEHook != nil {
		return r.rollbackFUSEHook()
	}
	if r.fuseMgr != nil {
		if result := r.fuseMgr.Stop(); !result.Complete() {
			return fmt.Errorf("FUSE: %s", result.String())
		}
		return nil
	}
	return r.fuseReceipt.Rollback()
}

func (r *Runtime) prepareSpool(h *jmnfs.JuiceMountHandler) error {
	cfg := &r.cfg
	if !cfg.SpoolEnabled {
		return nil
	}
	capacity := cfg.SpoolMaxBytes
	if capacity <= 0 {
		capacity = jmnfs.AutoSpoolCapacity(cfg.SpoolDir)
	}
	meta := metadata.NewSpoolStore(r.store.DB())
	r.store.SetSpoolStore(meta)
	ss, err := jmnfs.NewSpoolStore(cfg.SpoolDir, capacity, meta)
	if err != nil {
		return fmt.Errorf("open spool store before serving: %w", err)
	}
	r.cleanup.Add(ss.Stop)
	dcfg := jmnfs.DrainerConfig{FuseRoot: cfg.FUSEPath, ReplacementRecovery: cfg.ReplacementRecovery}
	if r.directEng != nil {
		dcfg.Engine = r.directEng // no mount: the drainer publishes over the helper socket
	}
	dr, err := jmnfs.NewDrainer(ss, dcfg)
	if err != nil {
		return fmt.Errorf("construct spool drainer before serving: %w", err)
	}
	rep, recErr := ss.RecoverOnBoot(context.Background()) // it limits its own reading (nfs/spool_unread.go)
	if recErr != nil {
		return fmt.Errorf("recover local spool before serving: %w", recErr)
	}
	if rep.OrphanFilesDeleted > 0 || rep.OrphanRowsFailed > 0 || rep.WritingFailedRows > 0 ||
		rep.DrainingReset > 0 || rep.ReadyResumed > 0 || rep.SetAside > 0 || rep.Unread > 0 {
		jmlog.Info("spool boot recovery", "orphan_files_deleted", rep.OrphanFilesDeleted,
			"orphan_rows_failed", rep.OrphanRowsFailed, "writing_failed", rep.WritingFailedRows,
			"draining_reset", rep.DrainingReset, "ready_resumed", rep.ReadyResumed, "set_aside", rep.SetAside, "unread", rep.Unread)
	}
	leases, err := NewReplacementLeases(cfg.ReplacementRecovery, cfg.RedisURL, ss, dr)
	if err != nil {
		return fmt.Errorf("configure replacement recovery: %w", err)
	}
	if leases != nil {
		r.leases = leases
		r.cleanup.Add(leases.Stop)
	}
	// JM_VOLUME_PATH is where this machine has mounted the export. With it the file
	// service asks the kernel which program has a large save open (nfs/who_writes.go).
	if at := os.Getenv("JM_VOLUME_PATH"); at != "" {
		ss.SetOpenFiles(jmnfs.OpenFilesAt(at))
	}
	h.SetSpool(ss, dr)
	r.rc.SetSpoolGuard(ss.KeepsName)
	r.rc.SetUploadProbe(ss.HasPending)
	r.spool = ss
	r.drainer.Store(dr)
	jmlog.Info("spool ready", "dir", cfg.SpoolDir, "capacity_gb", float64(capacity)/(1<<30))
	return nil
}

func (r *Runtime) bootSync(ctx context.Context) {
	r.cacheSession.SetOnline(true)
	qctx, cancel := context.WithTimeout(ctx, r.cfg.BootSyncTimeout)
	if err := r.cacheSession.Qualify(qctx); err != nil {
		jmlog.Warn("cache backend qualification unavailable; serving local mirror", "error", err)
	}
	cancel()
	// Lift automatic offline synchronously before opening the NFS listener so
	// a healthy qualified boot never serves a 1-second false-offline window.
	r.cacheNet.RecoverIfSafe(r.cfg.FUSEPath)
	jmlog.Info("initial metadata sync starting")
	start := time.Now()
	if err := r.rc.SyncOnce(); err != nil {
		jmlog.Warn("initial sync failed — serving existing mirror; reconcile loop retries", "error", err.Error())
	}
	count, _ := r.store.Count()
	jmlog.Info("initial metadata sync complete", "entries", count,
		"duration_ms", time.Since(start).Round(time.Millisecond).Milliseconds())
}

func (r *Runtime) buildNetworkMonitors(routeAddr string) {
	if routeAddr != "" {
		r.reach = health.NewReachability(routeAddr,
			health.WithFailureThreshold(backendFailuresToOffline),
			health.WithRTTObserver(netprofile.Default().ObserveRTT),
			health.WithLivenessHook(func() time.Duration {
				if d := r.drainer.Load(); d != nil {
					if last := d.LastDrainSuccess(); !last.IsZero() {
						return time.Since(last)
					}
				}
				return time.Duration(math.MaxInt64)
			}),
			health.WithLivenessHook(liveness.ReachabilityHook()),
		)
		r.reach.EndCallsWhenGone(health.ServerGonePath(r.cfg.DBPath)) // before the first OnChange
		r.cacheNet.reach = r.reach
		if sup := r.directSup; sup != nil {
			r.directReach.Store(r.reach)
			r.reach.OnChange(func(up bool, _ string) {
				if up {
					sup.NotifyAllowed()
				}
			})
		}
	}
	if !r.cfg.DisableNetWatcher {
		var opts []health.NetWatcherOption
		if routeAddr != "" {
			opts = append(opts, health.WithBackendTarget(routeAddr))
		}
		r.netWatcher = health.NewNetWatcher(1*time.Second, opts...)
		if routeAddr != "" {
			r.netWatcher.OnBackendRoute(func(iface string, err error) {
				health.DefaultRouteCeiling().Apply(netprofile.Default(), iface, err)
			})
		}
		r.netWatcher.OnChange(func(oldIface, newIface string) {
			jmlog.Info("network interface changed", "old", oldIface, "new", newIface)
			r.cacheNet.interfaceChanged()
		})
	}
}

func (r *Runtime) startWorkers(h *jmnfs.JuiceMountHandler) {
	if r.fuseMgr != nil {
		r.fuseMgr.StartMonitor()
	}
	if r.leases != nil {
		r.leases.Start()
	}
	if d := r.drainer.Load(); d != nil {
		d.Start()
	}
	var reachFn func() bool
	if r.reach != nil {
		reachFn = r.reach.Reachable
	}
	var ifaceFn func() string
	if r.netWatcher != nil {
		r.netWatcher.Start()
		ifaceFn = r.netWatcher.ActiveInterface
	}
	metadata.SetClassSignals(ifaceFn, reachFn)
	h.StartMetadataPreparation(r.candidates)
	r.rc.Start()
	r.cacheNet.start(r.cfg.FUSEPath)
}

func (r *Runtime) startShadowHelper() {
	if r.engineLevel != enginehost.LevelShadow {
		return
	}
	cfg := &r.cfg
	socketBase, sockErr := engineSocketBase(*cfg)
	if sockErr != nil {
		jmlog.Warn("engine helper not started; socket directory unavailable", "error", sockErr.Error())
		return
	}
	bin := cfg.JuiceFSBin
	if bin == "" {
		bin = health.ResolveJuiceFSBinary()
	}
	logDir := cfg.LogDir
	if logDir == "" {
		logDir = cfg.DataDir
	}
	args, metaPassword := health.EngineHelperArgs(cfg.RedisURL, cfg.BucketOverride)
	r.engineShadow = enginehost.StartShadow(enginehost.Config{
		Bin: bin, Args: args, Env: health.EngineHelperEnvironment(), MetaPassword: metaPassword,
		ObjectKey:  enginehost.ObjectKey{AccessKey: cfg.ObjectAccessKey, SecretKey: cfg.ObjectSecretKey},
		SocketBase: socketBase,
		LogPath:    filepath.Join(logDir, "juicefs-engine.log"),
	})
}

func (r *Runtime) finishStart() {
	cfg := &r.cfg
	r.startShadowHelper()
	jmlibnfs.SetObserver(metrics.ObserveRPC)
	r.startHTTP()

	hcfg := BuildHealthConfig(cfg.RedisURL, cfg.MinIOURL, cfg.FUSEPath, cfg.MountPoint, cfg.SkipNFSMount)
	if healthRedisOpts, err := redisurl.Parse(cfg.RedisURL); err == nil {
		hcfg.RedisOptions = healthRedisOpts
	}
	r.monitor = health.New(hcfg)
	if r.fuseMgr != nil {
		r.monitor.SetOwnedFUSEProbe(r.fuseMgr.SteadyEvidence)
	} else if sup := r.directSup; sup != nil {
		// No FUSE mount: the "fuse" component is the engine helper's readiness.
		r.monitor.SetOwnedFUSEProbe(DirectHelperEvidence(sup))
	}
	if r.netWatcher != nil {
		r.monitor.SetNetWatcher(r.netWatcher)
	}
	r.monitor.SetStatsProvider(func() health.MemoryStats {
		open, active, entries, mb, ok := jmnfs.LiveFDStats()
		if !ok {
			return health.MemoryStats{}
		}
		return health.MemoryStats{FDPoolOpen: open, FDPoolActive: active, MemBufEntries: entries, MemBufSizeMB: mb}
	})
	r.monitor.SetDrainProbe(func() (int64, time.Duration) {
		d := r.drainer.Load()
		if d == nil {
			return 0, time.Duration(math.MaxInt64)
		}
		since := time.Duration(math.MaxInt64)
		if last := d.LastDrainSuccess(); !last.IsZero() {
			since = time.Since(last)
		}
		return d.Metrics().InFlight.Load(), since
	})
	r.monitor.Start()
	r.registerMetricsProviders()

	if cfg.SkipNFSMount {
		jmlog.Info("nfs export ready (not mounted)", "export", r.srv.ExportPath(), "addr", r.srv.Addr())
	} else if r.hooks.MountNFS != nil {
		srv, mount := r.srv, r.hooks.MountNFS
		if cfg.AutoMountNFS {
			if err := mount(srv.Addr(), srv.ExportPath(), true); err != nil {
				jmlog.Error("NFS mount outcome incomplete; retaining serving dependencies", "error", err)
			} else {
				jmlog.Info("nfs mounted", "mount_point", cfg.MountPoint)
				if r.hooks.OnMountReady != nil {
					r.hooks.OnMountReady(cfg.MountPoint)
				}
			}
		}
		r.monitor.EnableNFSRemount(func() error { return mount(srv.Addr(), srv.ExportPath(), false) })
	}
}

// DisableNFSRemount prevents background remounting during an intentional unmount.
func (r *Runtime) DisableNFSRemount() {
	r.stopping.Store(true)
	if r.monitor != nil {
		r.monitor.EnableNFSRemount(nil)
		r.monitor.EnableNFSAbsentRemount(nil)
	}
}

func (r *Runtime) startHTTP() {
	if r.cfg.MetricsAddr == "" {
		return
	}
	r.metricsSrv = metrics.NewServer(r.cfg.MetricsAddr, metrics.Default())
	r.metricsSrv.ExtraRoutes = map[string]http.HandlerFunc{
		"/spool": func(w http.ResponseWriter, _ *http.Request) {
			jmnfs.WriteSpoolStatusJSON(w, r.spool, r.drainer.Load())
		},
	}
	if r.hooks.RegisterHTTP != nil {
		r.hooks.RegisterHTTP(r.metricsSrv.ExtraRoutes, r)
	}
	if err := r.metricsSrv.Start(); err != nil {
		jmlog.Warn("metrics server failed to start", "error", err, "addr", r.cfg.MetricsAddr)
	} else {
		jmlog.Info("metrics server listening", "addr", r.metricsSrv.Addr())
	}
}

func (r *Runtime) registerMetricsProviders() {
	mon, srv := r.monitor, r.srv
	snapshot := r.hooks.HealthSnapshot
	if snapshot == nil {
		snapshot = genericHealthSnapshot
	}
	level := r.engineLevel.String()
	metrics.Default().SetHealthProvider(func() metrics.HealthSnapshot {
		snap := snapshot(mon.Status(), srv.IsRunning())
		snap.EngineLevel = level
		return snap
	})
	metrics.Default().SetBackendProvider(func() *metrics.BackendSnapshot {
		bs, ok := pin.BackendStatsSnapshot()
		if !ok {
			return nil
		}
		return &metrics.BackendSnapshot{CacheHits: bs.CacheHits, CacheMiss: bs.CacheMiss,
			CacheHitBytes: bs.CacheHitBytes, CacheMissBytes: bs.CacheMissBytes,
			ObjectGetBytes: bs.ObjectGetBytes, ObjectPutBytes: bs.ObjectPutBytes, MetaOps: bs.MetaOps}
	})
	metrics.Default().SetNetworkProvider(func() *metrics.NetworkSnapshot {
		p := netprofile.Default()
		s, ra := p.Snapshot(), p.Readahead()
		return &metrics.NetworkSnapshot{
			Class: s.Class.String(), RTTMs: float64(s.RTT.Microseconds()) / 1000.0,
			BandwidthMBps: s.BytesPerSec / (1024 * 1024), HaveRTT: s.HaveRTT, HaveBandwidth: s.HaveBW,
			ThroughputN: s.ThroughputN, BootstrappedRTT: s.BootstrappedRTT, LowBandwidth: s.LowBandwidth,
			ReadClass: s.ReadClass.String(), HighLatency: p.HighLatency(),
			ReadaheadEnabled: ra.Enabled, ReadaheadSeq: ra.SeqThreshold,
			ReadaheadBlocks: ra.Blocks, ReadaheadWorkers: ra.Workers,
			BackendTransport: "system-direct",
		}
	})
}

func genericHealthSnapshot(st health.HealthStatus, _ bool) metrics.HealthSnapshot {
	label := func(ok bool, msg string) string {
		if ok {
			return "ok"
		}
		if msg == "" {
			return "unhealthy"
		}
		return msg
	}
	reason := ""
	if !st.Overall {
		reason = "degraded"
	}
	return metrics.HealthSnapshot{Healthy: st.Overall, Reason: reason, Components: map[string]string{
		"redis": label(st.Redis.Healthy, st.Redis.Message), "minio": label(st.MinIO.Healthy, st.MinIO.Message),
		"fuse": label(st.FUSE.Healthy, st.FUSE.Message), "nfs": label(st.NFS.Healthy, st.NFS.Message),
	}}
}

func resetProcessSingletons() {
	metadata.SetClassSignals(nil, nil)
	metrics.Default().SetHealthProvider(nil)
	metrics.Default().SetBackendProvider(nil)
	metrics.Default().SetNetworkProvider(nil)
	jmlibnfs.SetObserver(nil)
	pin.SetBlockCacheMetricsAddr("")
	pin.SetFUSEIdentityPath("")
	pin.SetAutoOffline(false, "")
}

// Stop performs ordered, resumable teardown: quiesce NFS, stop handler/drainer,
// stop leases/helpers/FUSE, then stop monitors, metrics, cache session, Redis,
// reset process singletons, and close SQLite. Also safely completes teardown on
// a partially-started Runtime returned with ErrCleanupIncomplete from Start.
func (r *Runtime) Stop(ctx context.Context) error {
	r.stopMu.Lock()
	defer r.stopMu.Unlock()
	r.DisableNFSRemount()
	for ; r.stage < len(stopStages); r.stage++ {
		if err := ctx.Err(); err != nil {
			return errors.Join(ErrCleanupIncomplete, err)
		}
		if err := stopStages[r.stage](r); err != nil {
			return err
		}
	}
	return nil
}

var stopStages = []func(*Runtime) error{
	func(r *Runtime) error {
		if r.srv == nil {
			return nil
		}
		if !PrepareServerShutdown(r.srv, 7*time.Second) {
			return errors.Join(ErrCleanupIncomplete, errors.New("NFS clients still active"))
		}
		if !r.srv.Handler().StopHandler() {
			return errors.Join(ErrCleanupIncomplete, errors.New("NFS handler still active"))
		}
		return nil
	},
	func(r *Runtime) error {
		if r.leases != nil {
			r.leases.Stop()
		}
		enginehost.StopShadow(r.engineShadow)
		if !r.partialStart && r.hooks.BeforeBackendStop != nil {
			r.hooks.BeforeBackendStop()
		}
		return nil
	},
	func(r *Runtime) error {
		if err := r.rollbackFUSE(); err != nil {
			return errors.Join(ErrCleanupIncomplete, err)
		}
		if r.engineDoor != nil {
			r.engineDoor.Close()
		}
		if r.engine != nil {
			_ = r.engine.Close()
		}
		enginehost.StopShadow(r.directSup) // after the engine: a closed engine issues no more calls
		return nil
	},
	func(r *Runtime) error {
		if r.metricsSrv != nil {
			r.metricsSrv.Stop()
		}
		if r.netWatcher != nil {
			r.netWatcher.Stop()
		}
		if r.monitor != nil {
			r.monitor.Stop()
		}
		if r.partialStart {
			_ = r.cleanup.Fail(nil)
			r.cacheHandler.Store(nil)
			resetProcessSingletons()
			return nil
		}
		if r.cacheNet != nil {
			r.cacheNet.Stop()
		}
		r.cacheHandler.Store(nil)
		if r.srv != nil {
			r.srv.Handler().SidecarPersistStop()
		}
		if r.cacheSession != nil {
			r.cacheSession.Stop()
		}
		if r.rc != nil {
			r.rc.Stop()
		}
		resetProcessSingletons()
		if r.store != nil {
			_ = r.store.Close()
		}
		return nil
	},
}

// resolveEngineLevel reads the engine level: Config.EngineLevel, else JM_ENGINE.
// A level this runtime cannot run is an error, never another level.
func resolveEngineLevel(cfg Config) (enginehost.Level, error) {
	raw := cfg.EngineLevel
	if raw == "" {
		raw = os.Getenv("JM_ENGINE")
	}
	if raw == "" && cfg.EngineShadow {
		return enginehost.LevelShadow, nil
	}
	return enginehost.ParseLevel(raw)
}

func isWithinDir(path, dir string) bool {
	if path == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(path))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// IsInTempDir reports whether path resides inside os.TempDir() (resolving symlinks).
func IsInTempDir(path string) bool {
	tmp := os.TempDir()
	if isWithinDir(path, tmp) {
		return true
	}
	if resolvedTmp, err := filepath.EvalSymlinks(tmp); err == nil && resolvedTmp != tmp {
		if isWithinDir(path, resolvedTmp) {
			return true
		}
		if resolvedPath, err := filepath.EvalSymlinks(path); err == nil && isWithinDir(resolvedPath, resolvedTmp) {
			return true
		}
	}
	return false
}

// EngineSocketBase returns the private run directory for the engine helper
// socket, respecting AppIsolation, avoiding os.TempDir(), and staying within
// Darwin's 103-byte sun_path limit.
func EngineSocketBase(dbPath, dataDir string) (string, error) {
	scope, isolated, err := appisolation.CurrentControl()
	if err != nil {
		return "", err
	}
	if isolated {
		runDir := filepath.Join(scope.Root, "run")
		if len(runDir)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			if err := scope.RequirePrivateChild(runDir, true); err != nil {
				return "", err
			}
			if err := os.MkdirAll(runDir, 0o700); err != nil {
				return "", err
			}
			return runDir, nil
		}
		if len(scope.Root)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			return scope.Root, nil
		}
		return "", fmt.Errorf("isolated engine socket base %s exceeds %d-byte Unix socket limit", scope.Root, enginehost.MaxSocketPath)
	}

	var candidates []string
	if dbPath != "" && dbPath != ":memory:" {
		if parent := filepath.Dir(dbPath); parent != "" && parent != "." && filepath.IsAbs(parent) && !IsInTempDir(parent) {
			candidates = append(candidates, filepath.Join(parent, "run"))
		}
	}
	if dataDir != "" && filepath.IsAbs(dataDir) && !IsInTempDir(dataDir) {
		candidates = append(candidates, filepath.Join(dataDir, "run"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		if runtime.GOOS == "darwin" {
			candidates = append(candidates, filepath.Join(home, "Library", "Application Support", "JuiceMount", "run"))
		}
		candidates = append(candidates,
			filepath.Join(home, ".juicemount", "run"),
			filepath.Join(home, ".jm"),
		)
	}
	for _, cand := range candidates {
		if IsInTempDir(cand) {
			continue
		}
		if len(cand)+enginehost.SocketLeafMaxLen <= enginehost.MaxSocketPath {
			if err := os.MkdirAll(cand, 0o700); err != nil {
				return "", err
			}
			return cand, nil
		}
	}
	return "", fmt.Errorf("no private engine socket directory outside temp dir fits within %d bytes", enginehost.MaxSocketPath)
}

func engineSocketBase(cfg Config) (string, error) {
	return EngineSocketBase(cfg.DBPath, cfg.DataDir)
}
