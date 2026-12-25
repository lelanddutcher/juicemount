package main

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
)

// The service starts a volume without the app at login and after a crash. It
// then never shows an administrator prompt: nobody asked for anything, and no
// window explains it. If the mount folder needs an administrator, the volume
// waits, and mounts when the app opens.

const recoveryWaitsForApp = "waiting-for-app"

var (
	servingResuming  bool        // a resume runs its Start; under globalLifecycleMu
	servingAppOpen   atomic.Bool // the app has called this service process
	mountWaitsForApp atomic.Bool
	appMounts        sync.WaitGroup
)

// servingStartUnattended: this Start is the service's own. The caller holds
// globalLifecycleMu.
func servingStartUnattended(recovery *servingDesiredRecord) bool {
	return recovery != nil || servingResuming
}

func mountAtStart(unattended bool, addr, export, path string) error {
	if volumeEjected.Load() {
		return errVolumeEjected
	}
	if !unattended || servingAppOpen.Load() {
		return mountNFSWithPrompt(addr, export, path)
	}
	err := mountNFSNonInteractive(addr, export, path)
	if errors.Is(err, nfscustody.ErrNeedsAdministrator) {
		jmlog.Info("the volume waits for the app: its mount folder needs an administrator", "mount_point", path)
		mountWaitsForApp.Store(true)
		if servingAppOpen.Load() {
			mountForApp()
		}
	}
	return err
}

// noteAppRequest: only the app sends requests with this build's name. One that
// ends the volume does not ask for it back.
func noteAppRequest(method string) {
	if strings.HasPrefix(method, "stop") || strings.HasPrefix(method, "shutdown") || strings.HasPrefix(method, "quit") {
		return
	}
	servingAppOpen.Store(true)
	appAskedAt.Store(time.Now().UnixNano())
	mountForApp()
}

// mountForApp runs the waiting mount once, as Mount Now does.
func mountForApp() {
	if mountWaitsForApp.CompareAndSwap(true, false) {
		mountInBackground()
	}
}

func mountInBackground() {
	appMounts.Go(func() {
		// The attempt that found the folder missing may still be returning.
		for deadline := time.Now().Add(15 * time.Second); !mountNowInFlight.CompareAndSwap(false, true); {
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		defer mountNowInFlight.Store(false)
		globalMu.Lock()
		flights, path := globalMountFlights, globalWantMountPoint
		globalMu.Unlock()
		if path == "" || !flights.begin() {
			return
		}
		defer flights.end()
		addr, export, running := mountNowDeps.server()
		if !running || mountNowDeps.isMounted(path) {
			return
		}
		if err := mountNowDeps.mount(addr, export, path); err != nil {
			jmlog.Warn("the waiting volume did not mount; Mount Now tries again", "mount_point", path, "error", err.Error())
			return
		}
		recordAndConfirmNFSMount(path)
	})
}
