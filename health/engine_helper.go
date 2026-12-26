package health

import (
	"os/exec"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Engine helper (engine-direct step 1, `JM_ENGINE=shadow`): the flags and
// environment of `juicefs jm-engine`. The supervisor lives in
// internal/enginehost; this file only shares the juicefs child policy of
// this package with it, so the helper gets exactly the environment rules
// of `juicefs mount`.

// EngineHelperEnvironment is the helper's whole environment: the allow-list
// a juicefs mount child gets and the closed AWS credential chain. It holds
// no secret; the helper reads the Redis password and the object key from
// its private start pipe (wire.StartMessage).
func EngineHelperEnvironment() []string {
	return append(juiceFSChildEnvironment(), juiceFSNoAWSCredentialChain...)
}

// EngineHelperArgs returns the arguments after the juicefs binary for a
// step-1 helper and the Redis password split out of redisURL (it goes to
// the start message, never argv).
//
// Step 1 runs read-only with no block cache: --read-only and
// --cache-size 0 (the helper also forces both). It never shares the
// mount's cache folder, so the mount's cache has one owner. Later steps take
// over the mount's full flag set. --no-agent: no pprof debug listener on
// 127.0.0.1:6060-6099 (a port outside the socket's peer and token checks).
func EngineHelperArgs(redisURL, bucketOverride string) (args []string, metaPassword string) {
	metaURL, metaPassword := SplitMetaPassword(redisURL)
	args = []string{
		"jm-engine", metaURL,
		"--no-usage-report",
		"--no-agent",
		"--no-bgjob",
		"--max-deletes", "0",
		"--read-only",
		"--cache-size", "0",
	}
	if bucketOverride != "" {
		args = append(args, "--bucket", bucketOverride)
	}
	return args, metaPassword
}

// startWithEngineDoor prepares an EngineDoor launch and starts cmd with the
// door descriptors attached atomically under the launch's start lock. With no
// EngineDoor, or if Prepare fails, cmd starts normally without door flags.
func (fm *FUSEManager) startWithEngineDoor(cmd *exec.Cmd) (*enginehost.DoorLaunch, error) {
	if fm.cfg.EngineDoor == nil {
		return nil, cmd.Start()
	}
	launch, err := fm.cfg.EngineDoor.Prepare()
	if err != nil {
		jmlog.Warn("engine socket not prepared; reads stay on the mount", "error", err.Error())
		return nil, cmd.Start()
	}
	if err := launch.Start(cmd); err != nil {
		return nil, err
	}
	return launch, nil
}

// watchEngineDoorExit ends the door's launch when its mount child exits, so
// a handshake still waiting returns at once and the door reads as not ready.
// A nil launch (no door) starts nothing.
func watchEngineDoorExit(launch *enginehost.DoorLaunch, waitDone <-chan struct{}) {
	if launch == nil {
		return
	}
	go func() {
		<-waitDone
		launch.MountExited()
	}()
}

// DirectHelperEnvironment is EngineHelperEnvironment of the helper that serves the
// volume: it ends its calls when the server is gone (server_gone.go).
func DirectHelperEnvironment(serverGone string) []string {
	return append(EngineHelperEnvironment(), serverGoneEnv(serverGone)...)
}
