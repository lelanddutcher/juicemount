//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// simMac is one Mac around the real intent record, mount journal, owner
// records, shutdown and start-up recovery. Simulated: the kernel mount table,
// the boot and login session, the owner process (real socket and lifetime lock,
// no FUSE) and the storage engine's Start.
type simMac struct {
	t             *testing.T
	base          string
	cfg           ServerConfig
	boot, login   int
	mounts        []mounttable.MountEntry
	generation    int
	owner         *simOwner
	declinePrompt bool
	folderGone    bool // the mount folder needs an administrator
	marked        bool // the folder holds the marker (nfscustody/target.go)
	prompts       int
	helperRefuses bool // the eject helper does not answer the service
	mountRuns     bool // a mount command of a killed service still runs
	tries         int  // recovery attempts of the present service
	afterTry      func()
	fileOpen      bool   // macOS refuses the unmount
	duringStop    func() // runs while a stop asks macOS
}

type simOwner struct {
	intent   volumeOwnerIntent
	lifetime *ownerLifetime
	server   *servicecontrol.Server
}

// simController is the NFS controller without a mount_nfs child.
type simController struct {
	mac     *simMac
	creator mountbroker.Creator
	spec    mountbroker.Spec
	record  *mountbroker.Record
	asks    bool
}

func (c *simController) Path() string                { return c.spec.MountPath }
func (c *simController) Record() *mountbroker.Record { return c.record }
func (c *simController) Active() bool                { return c.record != nil }
func (c *simController) Start(ctx context.Context) error {
	result := c.creator.CreateBound(ctx, c.spec, func(r mountbroker.Record) error {
		c.record = &r
		if c.mac.folderGone && !c.asks {
			return fmt.Errorf("mount folder: %w", nfscustody.ErrNeedsAdministrator)
		}
		if c.mac.folderGone {
			c.mac.prompts++
		}
		if c.mac.declinePrompt {
			return &nfscustody.PromptDeclinedError{Path: c.spec.MountPath, Mode: "create"}
		}
		c.mac.folderGone, c.mac.marked = false, true
		c.mac.generation++
		c.mac.mounts = append(c.mac.mounts, mounttable.MountEntry{Path: c.spec.MountPath, Source: c.spec.Source, Type: "nfs", FSID: [2]int32{int32(c.mac.generation), 9}})
		return nil
	})
	if err := result.Failure(); err != nil {
		return err
	}
	c.record = result.Record
	return nil
}
func (c *simController) Stop(ctx context.Context, _ time.Duration) error {
	if c.record == nil {
		return nil
	}
	if c.mac.duringStop != nil {
		c.mac.duringStop()
	}
	if c.mac.fileOpen && len(c.mac.mounts) != 0 {
		return errors.New("NFS detach refused: resource busy")
	}
	c.mac.unmount()
	return c.creator.Retire(ctx, *c.record, func() error { return nil })
}
func (c *simController) SettleFailedStart(ctx context.Context, d time.Duration) error {
	if len(c.mac.mounts) != 0 {
		return errors.New("mounted")
	}
	return c.Stop(ctx, d)
}

// unmount also does what macOS does then: it removes an empty mount folder.
func (m *simMac) unmount() {
	if len(m.mounts) != 0 {
		m.clearFolder()
	}
	m.mounts = []mounttable.MountEntry{}
}

func (m *simMac) clearFolder() { m.folderGone = m.folderGone || !m.marked }

func newSimMac(t *testing.T) *simMac {
	t.Helper()
	servingDesiredFixture(t)
	// A Unix socket path has a small limit, so not t.TempDir.
	base, err := os.MkdirTemp("", "lc")
	if err == nil {
		base, err = filepath.EvalSymlinks(base)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	selectedOwnerServiceSocketPath = func() (string, error) { return filepath.Join(base, "control.sock"), nil }
	t.Setenv("HOME", base)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(base, "config"))
	m := &simMac{t: t, base: base, boot: 1, login: 1, mounts: []mounttable.MountEntry{},
		cfg: ServerConfig{DBPath: filepath.Join(base, "metadata.db"), MountPoint: filepath.Join(base, "volume")}}
	journal, err := mountbroker.LocalJournalDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(journal, 0700); err != nil {
		t.Fatal(err)
	}
	if !servingEngineIdle() {
		t.Fatal("test requires an idle engine")
	}
	oldBuild, oldSession, oldObserve := version.Commit, loginSession, observeOwnedNFS
	oldCreator, oldController, oldOrphan := newNFSMountCreator, newNFSController, retireOrphanNFS
	oldEngine, oldRecovery, oldSocket := startServingEngine, startRecoveryEngine, shutdownOwnerSocketPath
	oldInspect, oldAbandoned, oldRelease := inspectRecoveryOwner, selectedOwnerAbandoned, releaseMountFolder
	oldCommand, oldWait := noMountCommand, waitForRecovery
	clearSettleReason()
	t.Cleanup(func() {
		m.dropEngine()
		m.killOwner()
		version.Commit, loginSession, observeOwnedNFS = oldBuild, oldSession, oldObserve
		newNFSMountCreator, newNFSController, retireOrphanNFS = oldCreator, oldController, oldOrphan
		startServingEngine, startRecoveryEngine, shutdownOwnerSocketPath = oldEngine, oldRecovery, oldSocket
		inspectRecoveryOwner, selectedOwnerAbandoned, releaseMountFolder = oldInspect, oldAbandoned, oldRelease
		noMountCommand, waitForRecovery = oldCommand, oldWait
		servingRecoveryDone.Store(nil)
		m.newProcess()
	})
	releaseMountFolder = func(path string) error {
		if path != m.cfg.MountPoint || len(m.mounts) != 0 {
			t.Errorf("released %s with %d mounts", path, len(m.mounts))
		}
		m.marked = false
		return nil
	}
	setRecoveryStatus("not-observed")
	m.newProcess()
	loginSession = func() string { return fmt.Sprintf("boot-%d/%d", m.boot, m.login) }
	observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
		return mounttable.Snapshot{Version: 1, BootID: fmt.Sprintf("boot-%d", m.boot), Entries: append([]mounttable.MountEntry{}, m.mounts...)}, nil
	}
	newNFSMountCreator = func() (mountbroker.Creator, error) {
		return mountbroker.Creator{Directory: journal, Observe: observeOwnedNFS}, nil
	}
	newNFSController = func(c mountbroker.Creator, s mountbroker.Spec, _ string, interactive bool) (nfsMountController, error) {
		return &simController{mac: m, creator: c, spec: s, asks: interactive}, nil
	}
	// The root helper ejects a dead service's volume; its proof retires the row.
	retireOrphanNFS = func(ctx context.Context, path string) (bool, error) {
		if m.helperRefuses {
			return false, errors.New("the helper refused")
		}
		rec, err := mountbroker.ReadRecordReadonly(journal, path)
		if err != nil || rec == nil || rec.State != mountbroker.Observed || rec.BootID != fmt.Sprintf("boot-%d", m.boot) {
			return false, nil
		}
		m.unmount()
		c, _ := newNFSMountCreator()
		return true, c.RetireWithHelperProof(ctx, *rec, mountbroker.HelperRetirement{OpID: mountbroker.HelperOpID(*rec), State: mountbroker.HelperRetiredState}, func() error { return nil })
	}
	noMountCommand = func() error {
		if m.mountRuns {
			return errors.New("a mount command runs")
		}
		return nil
	}
	recoveryPacing(t, 0, 0)
	// The simulated service gives up after some tries; a real one goes on.
	waitForRecovery = func(context.Context, time.Duration) bool {
		if m.afterTry != nil {
			m.afterTry()
		}
		m.tries++
		return m.tries%5 != 0
	}
	socket := filepath.Join(base, "o.sock") // the production path is too long under a test folder
	shutdownOwnerSocketPath = func() (string, error) { return socket, nil }
	selectedOwnerAbandoned = func(i volumeOwnerIntent) bool {
		scope, _, err := selectedOwnerScope()
		return err == nil && ownerAbandonedAt(scope, socket, i)
	}
	inspectRecoveryOwner = func(ServerConfig) (volumeOwnerIntent, error) {
		scope, _, err := selectedOwnerScope()
		if err != nil {
			return volumeOwnerIntent{}, err
		}
		i, err := readOwnerIntent(scope)
		if err == nil && !ownerSocketAnswers(socket, i) {
			err = errors.New("selected original owner unavailable")
		}
		return i, err
	}
	startServingEngine = func(raw string, _ func() string) string { return m.engine(raw, nil) }
	startRecoveryEngine = func(r servingDesiredRecord) error {
		raw, _ := json.Marshal(r.Config)
		if s := m.engine(string(raw), &r); strings.HasPrefix(s, "error:") {
			return errors.New(s)
		}
		return nil
	}
	return m
}

// engine is nfsServerStartSerialized without storage: the same intent, owner
// and mount steps in the same order. The caller holds globalLifecycleMu.
func (m *simMac) engine(raw string, recovery *servingDesiredRecord) string {
	fail := func(err error) string { return "error: " + err.Error() }
	var cfg ServerConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return fail(err)
	}
	level, err := engineLevel(cfg)
	if err != nil {
		return fail(err)
	}
	cfg, _, _ = resolveStartEngineConfigs(cfg, level) // what Start saves
	globalMu.Lock()
	busy := globalServer != nil || globalNFSController != nil
	globalMu.Unlock()
	if busy {
		return "error: server already running"
	}
	revision := uint64(0)
	if recovery != nil {
		revision = recovery.Revision
	} else {
		var err error
		if revision, err = beginServingDesired(cfg); err != nil {
			return fail(err)
		}
	}
	intent, err := m.selectOwner(cfg)
	if err != nil {
		return fail(err)
	}
	if err := updateServingDesired(revision, func(r *servingDesiredRecord) error { r.Owner = intent; return nil }); err != nil {
		return fail(err)
	}
	store, err := metadata.Open(cfg.DBPath)
	if err != nil {
		return fail(err)
	}
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		return fail(err)
	}
	srv := jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: filepath.Join(m.base, "unused")}, store)
	if err := srv.Start(); err != nil {
		return fail(err)
	}
	globalMu.Lock()
	globalServer, globalStore, globalDBPath = srv, store, cfg.DBPath
	globalOwner = &ownerFacade{intent: intent, client: &volumeOwnerClient{path: filepath.Join(m.base, "o.sock"), instance: intent.Instance, digest: intent.ConfigDigest, root: intent.Root}}
	globalMountFlights, globalWantMountPoint = newNFSMountFlights(), cfg.MountPoint
	globalMu.Unlock()
	flights := globalMountFlights
	settleEjectionAtStart()
	if flights.begin() { // like the real Start, a failed mount does not fail it
		_ = mountAtStart(servingStartUnattended(recovery), srv.Addr(), srv.ExportPath(), cfg.MountPoint)
		flights.end()
	}
	if err := confirmServingDesired(revision); err != nil {
		return fail(err)
	}
	return srv.Addr()
}

func (m *simMac) mountNow() error {
	globalMu.Lock()
	srv, flights := globalServer, globalMountFlights
	globalMu.Unlock()
	if srv == nil || !flights.begin() {
		return errors.New("NFS mount is stopping")
	}
	defer flights.end()
	return startOwnedNFSMount(srv.Addr(), srv.ExportPath(), m.cfg.MountPoint, true)
}

// selectOwner is selectVolumeOwner without the child process.
func (m *simMac) selectOwner(cfg ServerConfig) (volumeOwnerIntent, error) {
	scope, _, err := selectedOwnerScope()
	if err != nil {
		return volumeOwnerIntent{}, err
	}
	socket := filepath.Join(m.base, "o.sock")
	intent, created, err := createOwnerIntent(scope, cfg)
	if old, readErr := readOwnerIntent(scope); readErr == nil && (err != nil || !created) && !ownerSocketAnswers(socket, old) {
		servingOwnerSelection.Lock()
		intent, err = replaceAbandonedOwner(scope, cfg, old, socket)
		servingOwnerSelection.Unlock()
		created = err == nil
	}
	if err != nil || !created {
		return intent, err
	}
	m.killOwner() // the retired predecessor has exited
	lifetime, err := acquireOwnerLifetime(scope)
	if err != nil {
		return intent, err
	}
	manager := &shutdownOwnerManager{}
	process := &volumeOwner{instance: intent.Instance, root: scope.Root, config: intent.ConfigDigest, intentBound: true,
		intent: intent, manager: manager, status: manager, ops: make(map[string]*volumeOwnerOperation)}
	server, err := servicecontrol.Listen(socket)
	if err != nil {
		return intent, err
	}
	m.owner = &simOwner{intent: intent, lifetime: lifetime, server: server}
	go func() {
		_ = server.Serve(func(req servicecontrol.Request) servicecontrol.Response {
			resp := intent.ownBuild(process, req)
			if req.Method == "shutdown" && resp.Error == "" {
				if err := lifetime.publishRetired(intent, ownerShutdownID(intent)); err != nil {
					resp.Error = err.Error()
				}
				lifetime.close()
			}
			return resp
		})
	}()
	return intent, nil
}

// ownBuild: an owner keeps the build of the service that started it, also when
// the test goes on as the next version.
func (i volumeOwnerIntent) ownBuild(o *volumeOwner, req servicecontrol.Request) servicecontrol.Response {
	if req.Build != i.Build {
		return servicecontrol.Response{Version: servicecontrol.ProtocolVersion, Error: "volume owner build/protocol mismatch"}
	}
	now := version.Commit
	req.Build = now
	resp := o.dispatch(req)
	resp.Text = strings.ReplaceAll(resp.Text, `"build":"`+now+`"`, `"build":"`+i.Build+`"`)
	return resp
}

func (m *simMac) killOwner() {
	if m.owner == nil {
		return
	}
	_ = m.owner.server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = m.owner.server.WaitClosed(ctx)
	m.owner.lifetime.close()
	m.owner = nil
}

// dropEngine ends the service process without any orderly step.
func (m *simMac) dropEngine() {
	globalMu.Lock()
	srv, store := globalServer, globalStore
	globalServer, globalStore, globalOwner, globalOwnerStopID, globalNFSController = nil, nil, nil, "", nil
	globalMountPath, globalWantMountPoint, globalMountFlights, globalStopPending, globalDBPath = "", "", nil, false, ""
	globalMu.Unlock()
	if srv != nil {
		srv.Stop()
		srv.Handler().StopHandler()
	}
	if store != nil {
		_ = store.Close()
	}
	servingDesiredMu.Lock()
	servingDesiredActiveRevision = 0
	servingDesiredMu.Unlock()
}

// serviceStart is what launchd's fresh juicemount-service does first.
func (m *simMac) serviceStart() {
	done := make(chan struct{})
	servingRecoveryDone.Store(&done)
	select { // a new process
	case <-appStartFailed:
	default:
	}
	resumeConfirmedServingOnce(context.Background())
	firstRecoveryOver()
}

func (m *simMac) call(method string, ints ...int) servicecontrol.Response {
	m.t.Helper()
	req := servicecontrol.Request{Version: 1, Build: version.Commit, Method: method, Ints: ints}
	if strings.HasPrefix(method, "start") {
		raw, _ := json.Marshal(m.cfg)
		req.Strings = []string{string(raw)}
	}
	return dispatchServingRequest(req)
}

func (m *simMac) mounted() bool { return len(m.mounts) == 1 && m.mounts[0].Path == m.cfg.MountPoint }

// launch is the app's own launch sequence (App.swift).
func (m *simMac) launch() string {
	if m.call("is-running").Int != 0 {
		m.call("app-launched")
		m.settled()
		return "left alone"
	}
	if m.call("auto-start-eligible").Int != 1 {
		return "left alone"
	}
	if r := m.call("start-automatic"); strings.HasPrefix(r.Text, "error:") {
		return r.Text
	}
	m.settled()
	return "started"
}

// start is the user's button: Start, or Mount Now while the server runs.
func (m *simMac) start() string {
	if m.call("is-running").Int != 0 {
		if m.mounted() {
			return "already on"
		}
		if err := m.mountNow(); err != nil {
			return "error: " + err.Error()
		}
		return "mounted"
	}
	return m.call("start").Text
}

// newProcess: a fresh service process has not seen the app yet.
func (m *simMac) newProcess() {
	servingAppOpen.Store(false)
	mountWaitsForApp.Store(false)
	volumeEjected.Store(false)
}

// settled waits for a mount that the app's arrival started.
func (m *simMac) settled() {
	m.t.Helper()
	appMounts.Wait()
}

func (m *simMac) reboot() {
	m.dropEngine()
	m.killOwner()
	m.boot++
	m.login++
	m.unmount()
	m.clearFolder()
}

type lifecycleEvent struct {
	name  string
	apply func(*simMac)
	comes bool // the volume must come back at the next launch
	asks  bool // only after the user's Stop and a restart: the folder is gone
}

var lifecycleEvents = []lifecycleEvent{
	{"quit", func(m *simMac) { m.quit() }, true, false},
	{"logout", func(m *simMac) { m.quit(); m.dropEngine(); m.login++; m.serviceStart() }, true, false},
	{"restart", func(m *simMac) { m.quit(); m.reboot(); m.serviceStart() }, true, false},
	{"crash", func(m *simMac) { m.dropEngine(); m.serviceStart() }, true, false},
	// The helper never answers the new service. The old mount goes away after
	// some tries, or before the user's next step.
	{"crash without the helper", func(m *simMac) {
		m.dropEngine()
		m.helperRefuses = true
		m.afterTry = func() {
			if m.tries == 2 {
				m.unmount()
			}
		}
		m.serviceStart()
	}, true, false},
	{"crash without the helper, mount gone late", func(m *simMac) {
		m.dropEngine()
		m.helperRefuses = true
		m.serviceStart()
		if m.mounted() && globalServer != nil {
			m.t.Fatal("started over a mount that is still there")
		}
		m.unmount()
	}, true, false},
	{"crash with the owner, mount gone late", func(m *simMac) {
		m.dropEngine()
		m.killOwner()
		m.helperRefuses = true
		m.serviceStart()
		m.unmount()
	}, true, false},
	{"crash between mount and record, mount gone late", func(m *simMac) {
		m.pendingAdmission()
		m.dropEngine()
		m.helperRefuses = true
		m.serviceStart()
		m.unmount()
	}, true, false},
	{"crash between mount and record", func(m *simMac) {
		m.pendingAdmission()
		m.dropEngine()
		m.helperRefuses = true
		m.afterTry = func() { m.unmount() }
		m.serviceStart()
	}, true, false},
	{"power loss while mounting", func(m *simMac) {
		m.pendingAdmission()
		m.reboot()
		m.serviceStart()
	}, true, false},
	{"power loss", func(m *simMac) { m.reboot(); m.serviceStart() }, true, false},
	{"power loss, service not back yet", func(m *simMac) { m.reboot() }, true, false},
	{"update", func(m *simMac) { m.quit(); m.dropEngine(); version.Commit += "-next"; m.serviceStart() }, true, false},
	// The previous version's service ends while its volume is on. Its owner lives.
	{"update, old service killed", func(m *simMac) {
		m.dropEngine()
		version.Commit += "-next"
		m.serviceStart()
		m.backAtLogin()
	}, true, false},
	{"update, old service killed after the helper took its mount", func(m *simMac) {
		m.unmount()
		m.dropEngine()
		m.helperRefuses = true
		version.Commit += "-next"
		m.serviceStart()
		m.backAtLogin()
	}, true, false},
	{"update, old service killed, mount gone late", func(m *simMac) {
		m.dropEngine()
		m.helperRefuses = true
		m.afterTry = func() {
			if m.tries == 2 {
				// The cache under a volume that is still on must stay.
				if scope, _, err := selectedOwnerControlScope(); err != nil {
					m.t.Fatal(err)
				} else if l, err := acquireOwnerLifetime(scope); err == nil {
					l.close()
					m.t.Fatal("the owner ended before the volume was off")
				}
				m.unmount()
			}
		}
		version.Commit += "-next"
		m.serviceStart()
		m.backAtLogin()
	}, true, false},
	{"update, old service and owner killed", func(m *simMac) {
		m.dropEngine()
		m.killOwner()
		version.Commit += "-next"
		m.serviceStart()
		m.backAtLogin()
	}, true, false},
	{"update after a restart", func(m *simMac) { m.quit(); m.reboot(); version.Commit += "-next"; m.serviceStart() }, true, false},
	{"power loss, then update", func(m *simMac) { m.reboot(); version.Commit += "-next"; m.serviceStart() }, true, false},
	{"eject", func(m *simMac) { m.eject() }, true, false},
	{"eject, crash", func(m *simMac) {
		m.eject()
		m.dropEngine()
		m.serviceStart()
		m.awayAfterEject()
	}, true, false},
	{"eject, crash with the owner, twice", func(m *simMac) {
		m.eject()
		for range 2 {
			m.dropEngine()
			m.killOwner()
			m.serviceStart()
			m.awayAfterEject()
		}
	}, true, false},
	{"eject, logout", func(m *simMac) {
		m.eject()
		m.quit()
		m.dropEngine()
		m.login++
		m.serviceStart()
		m.backAtLogin()
	}, true, false},
	{"eject, power loss", func(m *simMac) { m.eject(); m.reboot(); m.serviceStart(); m.backAtLogin() }, true, false},
	{"eject, Mount Now, crash", func(m *simMac) { m.eject(); m.start(); m.dropEngine(); m.serviceStart(); m.backAtLogin() }, true, false},
	{"mount not written down yet", func(m *simMac) { m.pendingAdmission() }, true, false},
	{"refused stop", func(m *simMac) { m.refused("shutdown-forced") }, true, false},
	{"refused stop, crash", func(m *simMac) { m.refused("shutdown-forced"); m.crash() }, true, false},
	{"refused stop twice, crash with the owner", func(m *simMac) {
		m.refused("shutdown-forced")
		m.refused("shutdown-forced")
		m.killOwner()
		m.crash()
	}, true, false},
	{"refused quit, crash", func(m *simMac) { m.refused("quit", 1); m.crash() }, true, false},
	{"refused stop of the mount, power loss", func(m *simMac) { m.refused("stop-mount"); m.reboot(); m.serviceStart(); m.backAtLogin() }, true, false},
	{"refused stop, macOS drops the volume, Mount Now", func(m *simMac) { m.refused("shutdown-forced"); m.unmount(); m.start(); m.backAtLogin() }, true, false},
	{"refused stop, update", func(m *simMac) {
		m.refused("shutdown-forced")
		m.quit()
		m.dropEngine()
		version.Commit += "-next"
		m.serviceStart()
	}, true, false},
	{"refused stop, stop", func(m *simMac) { m.refused("shutdown-forced"); m.stop() }, false, false},
	{"refused quit, stop, quit", func(m *simMac) { m.refused("quit", 1); m.stop(); m.quit() }, false, false},
	// The person asked for a stop, and the service died before macOS answered,
	// or between the answer and the records. The volume stays stopped, and Start
	// brings it back.
	{"crash during a stop", func(m *simMac) { m.crashDuring("shutdown-forced") }, false, false},
	{"crash during a stop of the mount", func(m *simMac) { m.crashDuring("stop-mount") }, false, false},
	{"crash during a quit", func(m *simMac) { m.crashDuring("quit", 1) }, true, false},
	{"user stop", func(m *simMac) { m.stop() }, false, false},
	{"user stop, quit, restart, update", func(m *simMac) {
		m.stop()
		m.quit()
		m.reboot()
		version.Commit += "-next"
		m.serviceStart()
	}, false, true},
	{"prompt cancelled", func(m *simMac) {
		m.stop()
		m.declinePrompt = true
		m.start()
		m.declinePrompt = false
		if m.mounted() {
			m.t.Fatal("a cancelled prompt mounted the volume")
		}
	}, true, false},
}

func (m *simMac) quit() {
	m.t.Helper()
	was, _ := readServingDesired()
	stopped := was.Desired == "stopped" && was.Owner == (volumeOwnerIntent{}) && !automaticStartEligible()
	marked := m.marked
	if r := m.call("quit", 0); r.Int != 1 {
		m.t.Fatalf("Quit refused: %+v %+v", r, lastShutdownOutcome())
	}
	if m.marked != (marked && !stopped) {
		m.t.Fatalf("Quit after a Stop=%v: the folder is closed=%v, was %v", stopped, m.marked, marked)
	}
}
func (m *simMac) stop() {
	m.t.Helper()
	marked := m.marked
	if r := m.call("shutdown-forced"); r.Int != 1 {
		m.t.Fatalf("Stop refused: %+v %+v", r, lastShutdownOutcome())
	}
	if marked && !m.marked {
		m.t.Fatal("Stop opened the folder; a copy that still runs would go on to the Mac's own disk")
	}
}

// eject is Finder's eject: the mount goes, and the health monitor tells the
// bridge (health/eject.go).
func (m *simMac) eject() {
	m.t.Helper()
	m.unmount()
	e := volumeEjection{globalMountFlights}
	if !e.Held() || e.Ejected() {
		m.t.Fatalf("before the eject: held=%v ejected=%v", e.Held(), e.Ejected())
	}
	e.Eject("test")
	m.awayAfterEject()
}

func (m *simMac) awayAfterEject() {
	m.t.Helper()
	if m.mounted() || !volumeEjected.Load() || m.call("is-running").Int == 0 {
		m.t.Fatalf("the ejected volume: mounted=%v ejected=%v running=%d (%s)", m.mounted(), volumeEjected.Load(), m.call("is-running").Int, recoveryStatus())
	}
}

func (m *simMac) backAtLogin() {
	m.t.Helper()
	if !m.mounted() || volumeEjected.Load() {
		m.t.Fatalf("the volume did not come back: ejected=%v (%s)", volumeEjected.Load(), recoveryStatus())
	}
}

// refused: a file is open, so macOS refuses this stop. The volume goes on, and
// nothing else has changed.
func (m *simMac) refused(method string, ints ...int) {
	m.t.Helper()
	m.fileOpen = true
	if r := m.call(method, ints...); r.Int != 0 || !m.mounted() {
		m.t.Fatalf("%s with an open file: %+v mounted=%v", method, r, m.mounted())
	}
	m.fileOpen = false
	if got := lastShutdownOutcome(); got.Reason != shutdownReasonVolumeKept || !strings.Contains(got.Detail, "busy") {
		m.t.Fatalf("the reason of the refused %s: %+v", method, got)
	}
}

func (m *simMac) crash() { m.dropEngine(); m.serviceStart(); m.backAtLogin() }

// crashDuring kills the service at the moment when macOS is asked to unmount:
// what is on the disk then is what the next service finds.
func (m *simMac) crashDuring(method string, ints ...int) {
	m.t.Helper()
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		m.t.Fatal(err)
	}
	disk := map[string][]byte{}
	m.duringStop = func() {
		for _, leaf := range []string{servingDesiredLeaf, servingStopLeaf} {
			if disk[leaf], err = os.ReadFile(filepath.Join(scope.Root, leaf)); err != nil {
				m.t.Fatal(err)
			}
		}
	}
	m.refused(method, ints...)
	m.duringStop = nil
	for leaf, data := range disk {
		if err := writeServingLeaf(scope, leaf, data); err != nil {
			m.t.Fatal(err)
		}
	}
	m.dropEngine()
	m.serviceStart()
	if m.mounted() {
		m.t.Fatalf("the volume came back after a %s that was under way", method)
	}
}

func (m *simMac) tryQuit() { m.call("quit", 0) }
func (m *simMac) tryStop() { m.call("shutdown-forced") }

// pendingAdmission rewinds the intent to the moment before the mount finished.
func (m *simMac) pendingAdmission() {
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	r, err := readServingDesired()
	if err != nil {
		m.t.Fatal(err)
	}
	r.NFSPhase, r.NFSRecord = "pending", nil
	if err := writeServingDesired(r); err != nil {
		m.t.Fatal(err)
	}
}

// Every pair of (last event, next action). After each pair the user must still
// be able to Stop, and then to Start a mounted volume: no dead end.
func TestLifecycleEveryEventAndAction(t *testing.T) {
	for _, event := range lifecycleEvents {
		for _, action := range []string{"launch", "start", "stop", "quit"} {
			t.Run(event.name+"/"+action, func(t *testing.T) {
				m := newSimMac(t)
				if got := m.launch(); got != "started" || !m.mounted() {
					t.Fatalf("first launch: %s mounted=%v", got, m.mounted())
				}
				event.apply(m)
				t.Logf("after %s: mounted=%v service=%s", event.name, m.mounted(), recoveryStatus())
				switch action {
				case "launch":
					got := m.launch()
					if event.name == "prompt cancelled" {
						got = m.start() // the server runs; the menu offers Mount Now
					}
					if m.mounted() != event.comes {
						t.Fatalf("launch: %s mounted=%v want %v (%s)", got, m.mounted(), event.comes, recoveryStatus())
					}
				case "start":
					if got := m.start(); !m.mounted() {
						t.Fatalf("Start did not mount: %s", got)
					}
				case "stop":
					m.stop()
					if m.mounted() || m.launch() != "left alone" {
						t.Fatal("the user's Stop did not last")
					}
				case "quit":
					m.quit()
					if m.mounted() {
						t.Fatal("Quit left the volume mounted")
					}
					if m.launch(); m.mounted() != event.comes {
						t.Fatalf("launch after Quit: mounted=%v want %v", m.mounted(), event.comes)
					}
				}
				// The folder stays with its marker while the volume is away.
				if m.prompts > 0 && !event.asks {
					t.Fatalf("%d password prompts", m.prompts)
				}
				if len(m.mounts) > 1 {
					t.Fatalf("two mounts of one volume: %+v", m.mounts)
				}
				m.stop()
				m.quit()
				m.olderVersionStarts()
				if got := m.start(); !m.mounted() {
					t.Fatalf("dead end: Start after Stop gave %s", got)
				}
				m.stop()
			})
		}
	}
}
