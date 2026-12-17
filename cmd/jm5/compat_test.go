package main

import (
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// Test-only shims bridging legacy cmd/jm5 unit test names directly onto the
// canonical internal/serve implementations so every existing test exercises
// internal/serve with zero duplicated production code.
var errCLICleanupIncomplete = serve.ErrCleanupIncomplete

type cliStartupCleanup struct{ steps []func() }

func (c *cliStartupCleanup) add(step func()) { c.steps = append(c.steps, step) }

func openCheckedStore(path string) (*metadata.Store, error) {
	return serve.OpenCheckedStore(path)
}

func failCLIStartup(err error, retire func() error, quiesce, stopHandler func() bool,
	rollback func() error, cleanup *cliStartupCleanup) error {
	sc := serve.StartupCleanup{Steps: cleanup.steps}
	res := serve.FailStartup(err, retire, quiesce, stopHandler, rollback, &sc)
	cleanup.steps = sc.Steps
	return res
}

func runCLIStartup(prepareSpool, prepareFUSE func() error, syncMirror func(), startListener func() error,
	startWorkers func(), onFailure func(error) error) error {
	return serve.RunStartup(prepareSpool, prepareFUSE, syncMirror, startListener, startWorkers, onFailure)
}

func validateCLIReplacementRecovery(enabled, spoolConfigured bool) error {
	return serve.ValidateReplacementRecovery(enabled, spoolConfigured)
}

func newCLIReplacementLeases(enabled bool, redisURL string, spool *jmnfs.SpoolStore, drainer *jmnfs.Drainer) (*jmnfs.ProjectLeaseClient, error) {
	return serve.NewReplacementLeases(enabled, redisURL, spool, drainer)
}

func newHealthConfig(redisURL, minioURL, fusePath, mountPoint string, serverOnly bool) health.Config {
	return serve.BuildHealthConfig(redisURL, minioURL, fusePath, mountPoint, serverOnly)
}

func prepareServerOnlyShutdown(srv *jmnfs.Server, deadline time.Duration) bool {
	return serve.PrepareServerShutdown(srv, deadline)
}
