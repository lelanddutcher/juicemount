package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
	"unsafe"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
)

// startSavedMethod starts the volume with the configuration of the last Start.
// It is for callers that must not hold credentials (jmctl, a login script):
// the request carries none, and the service restores them from the Keychain
// exactly as crash recovery does.
const startSavedMethod = "start-saved"

// startSavedCheckMethod reports whether start-saved would be admitted. A
// restart asks before it stops anything, so a refusal (or an older service
// without these methods) leaves the mounted volume as it was.
const startSavedCheckMethod = "start-saved-check"

// startSavedHelperReady is the app's rule for a new mount
// (UnmountHelperDecision.startGate): the privileged unmount helper must be
// approved and answering. Isolation never uses the helper. Tests replace it.
var startSavedHelperReady = func() error {
	if _, isolated, err := appisolation.Current(); err != nil {
		return err
	} else if isolated {
		return nil
	}
	h := processUnmountHelper()
	if h == nil {
		return errors.New("the unmount helper is unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := h.Ping(ctx)
	if err != nil {
		return errors.New("the unmount helper is not answering; open the app and allow JuiceMount in Login Items: " + err.Error())
	}
	if info.Role != "service" {
		return errors.New("the unmount helper admitted this service as role " + info.Role)
	}
	return nil
}

// startSavedEngine is the ordinary Start. Tests replace it.
var startSavedEngine = func(configJSON string) string {
	input := C.CString(configJSON)
	defer C.free(unsafe.Pointer(input))
	output := nfsServerStartSerialized(input, nil)
	if output == nil {
		return "error: Start returned no status"
	}
	defer C.free(unsafe.Pointer(output))
	return C.GoString(output)
}

// startSavedServing is a user's explicit Start, not a recovery: it is allowed
// after Stop, takes a new revision, and passes every check of an ordinary
// Start. It never edits the saved record itself and never chooses settings: with
// no readable saved configuration it refuses.
func startSavedServing() (string, error) {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	cfg, err := startSavedPreflight()
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(hydrateServingConfig(cfg))
	if err != nil {
		return "", err
	}
	status := startSavedEngine(string(data))
	if reason, failed := strings.CutPrefix(status, "error:"); failed {
		return "", errors.New(strings.TrimSpace(reason))
	}
	return status, nil
}

// startSavedPreflight reads the saved configuration (which holds no secret)
// and changes nothing.
func startSavedPreflight() (ServerConfig, error) {
	if serviceClientBuild || !servingProcessMode.Load() {
		return ServerConfig{}, errors.New("start-saved is available only in the serving service")
	}
	servingDesiredMu.Lock()
	saved, err := readServingDesired()
	servingDesiredMu.Unlock()
	if errors.Is(err, os.ErrNotExist) {
		return ServerConfig{}, errors.New("no saved configuration: start the volume once from the app")
	}
	if err != nil {
		return ServerConfig{}, errors.New("saved configuration unavailable: " + err.Error())
	}
	if saved.Config.RedisURL == "" || saved.Config.MountPoint == "" {
		return ServerConfig{}, errors.New("saved configuration is incomplete: start the volume once from the app")
	}
	return saved.Config, startSavedHelperReady()
}

func dispatchStartSaved() servicecontrol.Response {
	result := servicecontrol.Response{Version: 1}
	text, err := startSavedServing()
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.Text = text
	return result
}
