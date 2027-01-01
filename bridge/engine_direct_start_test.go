//go:build !serviceclient

package main

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/juicefsbin"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// A real Start at level direct, on a backend that is down, builds the server
// over a DirectEngine with no FUSE manager and no FUSE path, and a shutdown
// takes it all down.
func TestEngineDirectStartHasNoFUSE(t *testing.T) {
	// HOME must sit outside the temp dir: the engine socket directory may not.
	realHome, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home directory")
	}
	home, err := os.MkdirTemp(realHome, "jm-")
	if err != nil {
		t.Skip("cannot make a home beside the real one")
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	root := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("JM_APP_ISOLATION", "")
	_ = os.Unsetenv("JM_APP_ISOLATION")
	_ = os.Unsetenv("JM_APP_ISOLATION_ROOT")
	t.Setenv("JM_ENGINE", "direct")
	t.Setenv("JM_SPOOL_ENABLE", "0")
	t.Setenv("JM_DEBUG_META_ADDR", "")
	t.Setenv("JM_CACHE_DIR", filepath.Join(root, "cache"))
	t.Setenv("JM_QL_PREWARM", "0")
	pin.SetOffline(false)
	t.Cleanup(func() { // runs before the home is removed: nothing may write there after it
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.SetOfflinePersistPath("")
	})
	bin, _ := fakeDirectBin(t)
	t.Cleanup(juicefsbin.SetForTest(bin))
	// An earlier FUSE session left its mount identity behind, a plain directory.
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	pin.SetFUSEIdentityPath(t.TempDir())
	staleGateActive := !pin.FUSEIdentityOK()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := free.Addr().String()
	_ = free.Close()
	mustNotTouch := filepath.Join(root, "must-not-touch", "fuse")
	raw, err := json.Marshal(ServerConfig{
		RedisURL: "redis://127.0.0.1:1/0", DBPath: filepath.Join(root, "metadata.db"),
		FUSEPath: mustNotTouch, ListenAddr: listenAddr, MetricsAddr: "127.0.0.1:0",
		LogLevel: "error", SpoolEnable: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	call := func(method string, strs ...string) servicecontrol.Response {
		return dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: method, Strings: strs})
	}
	if got := call("start", string(raw)).Text; got != "" && got[:7] == "error: " {
		t.Fatalf("start: %s", got)
	}
	globalMu.Lock()
	fuse, door, sup, srv := globalFUSE, globalEngineDoor, globalDirectEngine, globalServer
	fusePath := globalFUSEPath
	globalMu.Unlock()
	if fuse != nil || door != nil || fusePath != "" || sup == nil || srv == nil {
		t.Fatalf("start state: fuse=%v door=%v fusePath=%q helper=%v server=%v", fuse, door, fusePath, sup, srv)
	}
	if _, ok := srv.Handler().Engine().(*jmnfs.DirectEngine); !ok {
		t.Fatalf("handler engine = %T, want *nfs.DirectEngine", srv.Handler().Engine())
	}
	// There is no mount to read through: the pin worker reads through the helper.
	globalMu.Lock()
	pins := globalPrefetcher
	globalMu.Unlock()
	if pins == nil || pins.SourceForTest() == nil {
		t.Fatalf("the pin worker %p has no source beside the mount", pins)
	}
	if staleGateActive {
		if ok, reason := pin.FUSEIdentityState(); !ok {
			t.Fatalf("a stale FUSE identity path poisons the direct session: %q", reason)
		}
		pin.SetFUSEIdentityPath(t.TempDir()) // and the shutdown clears what is armed again
	}
	if _, err := os.Stat(filepath.Join(root, "must-not-touch")); !os.IsNotExist(err) {
		t.Fatalf("the FUSE path was touched: %v", err)
	}
	if r := call("shutdown"); r.Int != 1 {
		t.Fatalf("shutdown = %+v", r)
	}
	globalMu.Lock()
	left := globalDirectEngine
	globalMu.Unlock()
	if left != nil {
		t.Fatal("the helper survived a full shutdown")
	}
	if staleGateActive {
		if ok, reason := pin.FUSEIdentityState(); !ok {
			t.Fatalf("shutdown left a FUSE identity path armed: %q", reason)
		}
	}
}
