package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cplane"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/manager"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/nfsexport"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/internal/version"
)

func defaultStr(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}

// withEnvPassword adds META_PASSWORD to a metadata URL that names a user and no
// password. Everybody on the machine can read a command line, not the environment.
func withEnvPassword(raw string) string {
	pw := os.Getenv("META_PASSWORD")
	u, err := url.Parse(raw)
	if pw == "" || err != nil || u.User.Username() == "" {
		return raw
	}
	if _, has := u.User.Password(); has {
		return raw
	}
	u.User = url.UserPassword(u.User.Username(), pw)
	return u.String()
}

func splitNonEmpty(s, sep string) []string {
	parts := strings.Split(s, sep)
	out := parts[:0]
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func main() {
	buildInfo := flag.Bool("build-info", false, "print release version and source commit, then exit")
	replacementRecovery := flag.Bool("replacement-recovery", false, "Recover accepted atomic saves (requires spool and enforcing lease proxy)")
	redisURL := flag.String("redis", "redis://127.0.0.1:6379/1", "Redis URL; when it names a user only, the password comes from the environment, META_PASSWORD")
	fusePath := flag.String("fuse-path", "", "Path to JuiceFS FUSE mount (auto-detected if empty)")
	mountPoint := flag.String("mount", "/Volumes/zpool", "Mount point for NFS volume")
	listenAddr := flag.String("listen", "127.0.0.1:11049", "NFS server listen address")
	dbPath := flag.String("db", "", "SQLite database path (default: ~/.juicemount/metadata.db)")
	noMount := flag.Bool("no-mount", false, "Start NFS server without mounting (for testing)")
	noFuse := flag.Bool("no-fuse", false, "Skip JuiceFS FUSE mount (assume already mounted)")
	externalBundled := flag.Bool("external-juicefs-is-bundled", false, "With --no-fuse: the external mount runs the juicefs beside this executable, so the direct SSD cache reader may verify against it (remote lab)")
	cacheSize := flag.String("cache-size", "100000", "JuiceFS SSD cache size in MB")
	bucketOverride := flag.String("bucket-override", "", "Override the S3 bucket URL stored in Redis (e.g. http://<server-ip>:30151/<bucket>). Empty = use the URL written by juicefs format.")
	logFile := flag.String("log-file", "", "Optional path to additionally write JSON log records")
	logLevel := flag.String("log-level", "info", "Log level: debug, info, warn, error")
	metricsAddr := flag.String("metrics-addr", "127.0.0.1:11050", "HTTP listen address for /metrics and /health")
	managerMinIOURL := flag.String("manager-minio-url", defaultStr(os.Getenv("JM_MINIO_URL"), "http://127.0.0.1:9000"), "Base URL the Overview dashboard probes for MinIO liveness. Use the same value Mac clients connect to so the dashboard reflects what they see.")
	managerSourceRoots := flag.String("manager-source-roots", "", "Comma-separated host paths the manager's web UI may browse from. Empty = manager disabled.")
	managerAdminKey := flag.String("manager-admin-key", "", "Admin key for the manager's X-JuiceMount-Admin-Key header. Empty disables auth. JM_ADMIN_KEY env var used as fallback if neither this nor --migrator-admin-key is set explicitly.")
	migratorSourceRoots := flag.String("migrator-source-roots", "", "DEPRECATED: alias for --manager-source-roots, kept for one-release compat.")
	migratorAdminKey := flag.String("migrator-admin-key", "", "DEPRECATED: alias for --manager-admin-key, kept for one-release compat.")
	flag.Parse()
	*redisURL = withEnvPassword(*redisURL)
	if *buildInfo {
		fmt.Printf("jm5 %s (%s)\n", version.Version, version.Commit)
		return
	}

	spoolEnabled := os.Getenv("JM_SPOOL_ENABLE") == "1"
	if err := serve.ValidateReplacementRecovery(*replacementRecovery, spoolEnabled); err != nil {
		log.Fatal(err)
	}

	// Own stop signals before starting any child or admitting mount effects.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	if err := jmlog.Init(jmlog.Config{
		LogFile: *logFile,
		Level:   jmlog.ParseLevel(*logLevel),
	}); err != nil {
		log.Fatalf("init logger: %v", err)
	}
	defer jmlog.Close()

	if *fusePath == "" {
		*fusePath = filepath.Join(os.Getenv("HOME"), ".juicemount", "fuse-internal")
	}
	if *dbPath == "" {
		dir := filepath.Join(os.Getenv("HOME"), ".juicemount")
		_ = os.MkdirAll(dir, 0755)
		*dbPath = filepath.Join(dir, "metadata.db")
	}

	var cacheSizeMB int64
	if raw := strings.TrimSpace(*cacheSize); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err != nil || v <= 0 {
			jmlog.Warn("invalid --cache-size ignored; using juicefs default", "raw", *cacheSize)
		} else {
			cacheSizeMB = v
		}
	}

	var spoolMaxBytes int64
	if spoolEnabled {
		if s := os.Getenv("JM_SPOOL_SIZE_GB"); s != "" {
			if v, err := strconv.ParseInt(s, 10, 64); err != nil || v < 1 {
				jmlog.Warn("JM_SPOOL_SIZE_GB ignored (must be >= 1), using auto-sized default", "raw", s)
			} else {
				spoolMaxBytes = v << 30
			}
		}
	}

	engineLevel, engineShadow, levelErr := resolveJMEngineConfig(os.Getenv("JM_ENGINE"), *noFuse)
	if levelErr != nil {
		jmlog.Error("refusing to start", "error", levelErr.Error())
		os.Exit(1)
	}

	effectiveSourceRoots := *managerSourceRoots
	if effectiveSourceRoots == "" {
		effectiveSourceRoots = *migratorSourceRoots
	}
	effectiveAdminKey := *managerAdminKey
	if effectiveAdminKey == "" {
		effectiveAdminKey = *migratorAdminKey
	}
	if effectiveAdminKey == "" {
		effectiveAdminKey = os.Getenv("JM_ADMIN_KEY")
	}

	jmlog.Info("starting JuiceMount5",
		"version", version.Version,
		"commit", version.Commit,
		"redis", "configured",
		"fuse", *fusePath,
		"mount", *mountPoint,
		"db", *dbPath,
		"metrics_addr", *metricsAddr,
	)

	cfg := serve.Config{
		RedisURL:            *redisURL,
		BucketOverride:      *bucketOverride,
		DBPath:              *dbPath,
		MountPoint:          *mountPoint,
		FUSEPath:            *fusePath,
		CacheSizeMB:         cacheSizeMB,
		FreeSpaceRatio:      serve.DefaultFreeSpaceRatio,
		NFSListenAddr:       *listenAddr,
		MetricsAddr:         *metricsAddr,
		MinIOURL:            *managerMinIOURL,
		SpoolEnabled:        spoolEnabled,
		SpoolDir:            os.Getenv("JM_SPOOL_DIR"),
		SpoolMaxBytes:       spoolMaxBytes,
		ReplacementRecovery: *replacementRecovery,
		NoFUSE:              *noFuse,
		ExternalBundled:     *externalBundled,
		EngineShadow:        engineShadow,
		EngineLevel:         engineLevel,
		SkipNFSMount:        *noMount,
		AutoMountNFS:        !*noMount,
	}

	if engineLevel == enginehost.LevelDirect.String() {
		cfg.FUSEPath = "" // standalone engine: no macFUSE mount to find or require
	}

	var mgrJobMgr *manager.JobManager
	jm5InstanceID := cplane.LoadOrMintInstanceID(*dbPath)
	hooks := serve.Hooks{
		RegisterHTTP: func(routes map[string]http.HandlerFunc, rt *serve.Runtime) {
			if effectiveSourceRoots != "" {
				roots := splitNonEmpty(effectiveSourceRoots, ",")
				mgrMux := http.NewServeMux()
				mgrJobMgr = manager.Register(mgrMux, "/manager", manager.Config{
					JuiceFSBin:      syncJuicefsBin(),
					FUSEMount:       rt.Config().FUSEPath,
					SourceRoots:     roots,
					DestMount:       "/jfs",
					AdminKey:        effectiveAdminKey,
					MinIOURL:        *managerMinIOURL,
					OverviewMetaURL: *redisURL,
				})
				routes["/manager/"] = mgrMux.ServeHTTP
				routes["/manager"] = func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "/manager/", http.StatusFound)
				}
				redirector := manager.RedirectMigrator()
				routes["/migrator/"] = redirector
				routes["/migrator"] = redirector
				jmlog.Info("manager enabled",
					"prefix", "/manager",
					"source_roots", roots,
					"auth_enabled", effectiveAdminKey != "",
					"migrator_redirect", "/migrator/* → /manager/*")
			}
			routes["/whoami"] = func(w http.ResponseWriter, r *http.Request) {
				served := []string{"/health", "/metrics", "/whoami"}
				for route := range routes {
					served = append(served, route)
				}
				who := jm5WhoAmI(jm5InstanceID, *mountPoint, rt.MetricsAddr(), *dbPath, served)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(who)
			}
		},
		HealthSnapshot: func(st health.HealthStatus, running bool) metrics.HealthSnapshot {
			return jm5HealthSnapshot(st, *noMount, running)
		},
		MountNFS: func(addr, exportPath string, interactive bool) error {
			return mountNFSWithProvisioning(addr, exportPath, *mountPoint, *dbPath, interactive)
		},
		BeforeBackendStop: func() {
			if mgrJobMgr != nil {
				mgrJobMgr.StopAll()
			}
		},
	}

	hooks.SelfAuthRoutes = selfAuthRoutes(effectiveAdminKey)

	rt, err := serve.Start(context.Background(), cfg, hooks)
	if err != nil {
		log.Fatal(err)
	}
	jmlog.Info("juicemount5 serving, awaiting signal")

	<-sigCh

	if !*noMount {
		cliNFSMu.Lock()
		cliNFSStopping = true
		cliNFSMu.Unlock()
	}
	jmlog.Info("shutting down")

	if !*noMount {
		jmlog.Info("unmounting", "mount_point", *mountPoint)
		rt.DisableNFSRemount()
		waitForNFSMountAbsent(*mountPoint, sigCh, 5*time.Second, unmountNFS)
	}

	_ = waitForCLICleanup(func() error {
		return rt.Stop(context.Background())
	}, sigCh, 5*time.Second)
}

// selfAuthRoutes names the built-in Manager pages when they have a sign-in key
// of their own: a browser cannot send the control token. Without a key they
// need the token like every other route.
func selfAuthRoutes(managerAdminKey string) map[string]bool {
	if managerAdminKey == "" {
		return nil
	}
	return map[string]bool{"/manager": true, "/manager/": true, "/migrator": true, "/migrator/": true}
}

func componentLabel(healthy bool, msg string) string {
	if healthy {
		return "ok"
	}
	if msg == "" {
		return "unhealthy"
	}
	return msg
}

func jm5HealthSnapshot(st health.HealthStatus, serverOnly, serverRunning bool) metrics.HealthSnapshot {
	nfsHealthy := st.NFS.Healthy
	nfsMessage := st.NFS.Message
	overall := st.Overall
	if serverOnly {
		nfsHealthy = serverRunning
		nfsMessage = "listener stopped"
		overall = st.Redis.Healthy && st.MinIO.Healthy && st.FUSE.Healthy && serverRunning
	}
	components := map[string]string{
		"redis": componentLabel(st.Redis.Healthy, st.Redis.Message),
		"minio": componentLabel(st.MinIO.Healthy, st.MinIO.Message),
		"fuse":  componentLabel(st.FUSE.Healthy, st.FUSE.Message),
		"nfs":   componentLabel(nfsHealthy, nfsMessage),
	}
	reason := ""
	if !overall {
		reason = "degraded"
	}
	return metrics.HealthSnapshot{Healthy: overall, Components: components, Reason: reason}
}

func cliNFSMountSource(addr, exportPath string) (source, port string, err error) {
	if _, _, ok := nfsexport.ParseExportPath(exportPath); !ok {
		return "", "", fmt.Errorf("invalid NFS export path %q", exportPath)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return "", "", fmt.Errorf("invalid addr: %s", addr)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", "", fmt.Errorf("invalid NFS listener port %q", port)
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return host + ":" + exportPath, port, nil
}

func mountNFS(addr, exportPath, mountPoint, metadataPath string) error {
	return mountNFSWithProvisioning(addr, exportPath, mountPoint, metadataPath, true)
}

func mountNFSNonInteractive(addr, exportPath, mountPoint, metadataPath string) error {
	return mountNFSWithProvisioning(addr, exportPath, mountPoint, metadataPath, false)
}

func mountNFSWithProvisioning(addr, exportPath, mountPoint, metadataPath string, interactive bool) error {
	source, port, err := cliNFSMountSource(addr, exportPath)
	if err != nil {
		return err
	}
	creator, err := newCLINFSMountCreator()
	if err != nil {
		return err
	}
	spec := mountbroker.Spec{
		MountPath: mountPoint, Source: source, Endpoint: addr,
		ExportPath: exportPath, MetadataPath: metadataPath,
	}
	opts := serve.NFSMountOpts(port)
	cliNFSMu.Lock()
	if cliNFSStopping || cliNFSCustody != nil {
		cliNFSMu.Unlock()
		return errors.New("NFS generation already owned or stopping")
	}
	controller, err := newCLINFSCustodyController(creator, spec, opts, interactive)
	if err != nil {
		cliNFSMu.Unlock()
		return err
	}
	cliNFSCustody = controller
	cliNFSMu.Unlock()
	return controller.Start(context.Background())
}

func unmountNFS(mountPoint string) bool {
	cliNFSMu.Lock()
	controller := cliNFSCustody
	cliNFSMu.Unlock()
	if controller != nil {
		if err := controller.Stop(context.Background(), 20*time.Second); err != nil {
			jmlog.Error("NFS custody retirement incomplete", "error", err)
			return false
		}
	}
	creator, err := newCLINFSMountCreator()
	if err != nil {
		return false
	}
	snapshot, err := creator.Observe(context.Background())
	if err != nil {
		return false
	}
	if !mountbroker.ObservedAbsent(snapshot, mountPoint) {
		return false
	}
	if controller != nil {
		cliNFSMu.Lock()
		if cliNFSCustody == controller {
			cliNFSCustody = nil
		}
		cliNFSMu.Unlock()
	}
	return true
}

var newCLINFSMountCreator = mountbroker.LocalCreator

type cliNFSController interface {
	Start(context.Context) error
	Stop(context.Context, time.Duration) error
}

var cliNFSMu sync.Mutex
var cliNFSCustody cliNFSController
var cliNFSStopping bool
var newCLINFSCustodyController = func(creator mountbroker.Creator, spec mountbroker.Spec, opts string, interactive bool) (cliNFSController, error) {
	return nfscustody.NewWithProvisioning(creator, spec, opts, interactive)
}

func waitForNFSMountAbsent(mountPoint string, signals <-chan os.Signal, interval time.Duration, inspect func(string) bool) {
	for !inspect(mountPoint) {
		jmlog.Warn("NFS shutdown incomplete; retaining serving dependencies", "mount_point", mountPoint)
		timer := time.NewTimer(interval)
		select {
		case <-signals:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
	}
}

func waitForCLICleanup(attempt func() error, signals <-chan os.Signal, interval time.Duration) error {
	for {
		err := attempt()
		if !errors.Is(err, serve.ErrCleanupIncomplete) {
			return err
		}
		jmlog.Warn("CLI cleanup incomplete; retaining serving dependencies", "error", err)
		timer := time.NewTimer(interval)
		select {
		case <-signals:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
	}
}

func jm5WhoAmI(instanceID, mountPoint, addr, dbPath string, served []string) cplane.WhoAmI {
	return cplane.WhoAmI{
		App:             "JuiceMount",
		Version:         version.Version,
		ContractVersion: cplane.ContractVersion,
		InstanceID:      instanceID,
		DeviceDigest:    cplane.DeviceDigest(),
		VolumeName:      filepath.Base(mountPoint),
		MountPoint:      mountPoint,
		NASRoot:         mountPoint,
		ControlPlane:    "http://" + addr,
		MetadataDBPath:  dbPath,
		Deployment:      "cli",
		WireTerms:       cplane.WireTerms,
		Capabilities:    cplane.DeriveCapabilities(served),
	}
}

// resolveJMEngineConfig reads JM_ENGINE. A level this command cannot run is an
// error: the engine socket of reads to writes lives in the mount that jm5
// starts itself, so --no-fuse has none.
func resolveJMEngineConfig(raw string, noFUSE bool) (engineLevel string, engineShadow bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false, nil
	}
	level, err := enginehost.ParseLevel(raw)
	if err != nil {
		return "", false, fmt.Errorf("JM_ENGINE: %w", err)
	}
	if noFUSE && level.NeedsDoor() {
		return "", false, fmt.Errorf("JM_ENGINE: engine level %q needs a mount that jm5 starts itself; it does not work with --no-fuse", level)
	}
	return level.String(), level == enginehost.LevelShadow, nil
}

func syncJuicefsBin() string {
	if p := os.Getenv("JM_SYNC_JUICEFS"); p != "" {
		return p
	}
	return "juicefs"
}
