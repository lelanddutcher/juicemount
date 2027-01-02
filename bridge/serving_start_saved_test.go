//go:build !serviceclient

package main

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/credstore"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

func startSavedRequest() servicecontrol.Response {
	return dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: startSavedMethod})
}

func fakeStartSaved(t *testing.T, reply string) *[]string {
	t.Helper()
	oldEngine, oldLoad, oldHelper := startSavedEngine, loadServingCredential, startSavedHelperReady
	t.Cleanup(func() { startSavedEngine, loadServingCredential, startSavedHelperReady = oldEngine, oldLoad, oldHelper })
	startSavedHelperReady = func() error { return nil }
	calls := &[]string{}
	startSavedEngine = func(raw string) string { *calls = append(*calls, raw); return reply }
	loadServingCredential = func(slot credstore.Slot, account string) (string, error) {
		if slot == credstore.RedisPassword && account == "redis://mac-edit2@nas.local:30179" {
			return h8bRedisPassword, nil
		}
		return "", credstore.ErrNotFound
	}
	return calls
}

func TestStartSavedAfterStopUsesSavedConfigAndStoredCredential(t *testing.T) {
	base := servingDesiredFixture(t)
	calls := fakeStartSaved(t, "127.0.0.1:11049")
	cfg := h8bSecretConfig(base)
	cfg.NetControlURL, cfg.NetAuthKey, cfg.MountPoint = "", "", filepath.Join(base, "volume")
	if _, err := beginServingDesired(cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := stopServingDesired(); err != nil {
		t.Fatal(err)
	}
	before, err := readServingDesired()
	if err != nil {
		t.Fatal(err)
	}
	got := startSavedRequest()
	if got.Error != "" || got.Text != "127.0.0.1:11049" || len(*calls) != 1 {
		t.Fatalf("start-saved after Stop: %+v, %d engine calls", got, len(*calls))
	}
	var sent ServerConfig
	if err := json.Unmarshal([]byte((*calls)[0]), &sent); err != nil {
		t.Fatal(err)
	}
	if canonicalServerConfig(sent) != canonicalServerConfig(cfg) {
		t.Fatal("engine did not get the saved configuration with its stored credential")
	}
	if strings.Contains(got.Text+got.Error, "s3cr") {
		t.Fatal("reply exposes a credential")
	}
	after, err := readServingDesired()
	if err != nil || after.Revision != before.Revision || after.Desired != "stopped" {
		t.Fatalf("start-saved edited the record itself: %+v %v", after, err)
	}
}

func TestStartSavedRefusesWithoutUsableConfiguration(t *testing.T) {
	base := servingDesiredFixture(t)
	calls := fakeStartSaved(t, "unexpected")
	if got := startSavedRequest(); !strings.Contains(got.Error, "no saved configuration") {
		t.Fatalf("missing record: %+v", got)
	}
	if _, err := beginServingDesired(ServerConfig{DBPath: filepath.Join(base, "metadata.db")}); err != nil {
		t.Fatal(err)
	}
	if got := startSavedRequest(); !strings.Contains(got.Error, "incomplete") {
		t.Fatalf("incomplete record: %+v", got)
	}
	if got := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: startSavedMethod, Strings: []string{"{}"}}); got.Error != servingErrBadOperation {
		t.Fatalf("caller-supplied configuration accepted: %+v", got)
	}
	servingProcessMode.Store(false)
	if got := startSavedRequest(); got.Error == "" {
		t.Fatal("start-saved ran outside the serving service")
	}
	if len(*calls) != 0 {
		t.Fatal("a refused start-saved reached the engine")
	}
}

func TestStartSavedReportsEngineRefusal(t *testing.T) {
	base := servingDesiredFixture(t)
	fakeStartSaved(t, "error: server already running")
	if _, err := beginServingDesired(ServerConfig{RedisURL: "redis://nas.local/1", DBPath: filepath.Join(base, "metadata.db"), MountPoint: filepath.Join(base, "volume")}); err != nil {
		t.Fatal(err)
	}
	if got := startSavedRequest(); got.Error != "server already running" || got.Text != "" {
		t.Fatalf("engine refusal reported as success: %+v", got)
	}
	loadServingCredential = func(credstore.Slot, string) (string, error) { return "", errors.New("locked") }
	startSavedEngine = func(string) string { return "started_offline: unreachable" }
	if got := startSavedRequest(); got.Error != "" || !strings.HasPrefix(got.Text, "started_offline") {
		t.Fatalf("offline start: %+v", got)
	}
}

func TestStartSavedNeedsTheUnmountHelper(t *testing.T) {
	base := servingDesiredFixture(t)
	calls := fakeStartSaved(t, "127.0.0.1:11049")
	if _, err := beginServingDesired(ServerConfig{RedisURL: "redis://nas.local/1", DBPath: filepath.Join(base, "metadata.db"), MountPoint: filepath.Join(base, "volume")}); err != nil {
		t.Fatal(err)
	}
	check := servicecontrol.Request{Version: 1, Build: version.Commit, Method: startSavedCheckMethod}
	if got := dispatchServingRequest(check); got.Int != 1 || got.Error != "" {
		t.Fatalf("check refused a startable volume: %+v", got)
	}
	startSavedHelperReady = func() error { return errors.New("helper not approved") }
	for _, got := range []servicecontrol.Response{dispatchServingRequest(check), startSavedRequest()} {
		if got.Error != "helper not approved" {
			t.Fatalf("mount admitted without the helper: %+v", got)
		}
	}
	if len(*calls) != 0 {
		t.Fatal("the check, or a refused start, reached the engine")
	}
}
