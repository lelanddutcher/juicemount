package nfs

import (
	"errors"
	"net"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

func TestServerRunningLifecycle(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "lifecycle.db"))
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer store.Close()
	initServerTestSpoolSchema(t, store)

	srv := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !srv.IsRunning() {
		t.Fatal("server must report running after successful listen")
	}
	if err := srv.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if srv.IsRunning() {
		t.Fatal("server must report stopped after listener close")
	}
}

func TestServerPreparedBeforeListenerStarts(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "prepared.db"))
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer store.Close()
	initServerTestSpoolSchema(t, store)

	srv := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
	defer srv.Handler().StopHandler()
	if srv.Handler() == nil {
		t.Fatal("handler must be available for dependency wiring before Start")
	}
	if srv.IsRunning() || srv.Addr() != "" {
		t.Fatalf("prepared server accepted traffic before Start: running=%v addr=%q", srv.IsRunning(), srv.Addr())
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()
	if !srv.IsRunning() || srv.Addr() == "" {
		t.Fatalf("started server did not publish listener: running=%v addr=%q", srv.IsRunning(), srv.Addr())
	}
}

func TestServerStartIsIdempotent(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "idempotent.db"))
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	defer store.Close()
	initServerTestSpoolSchema(t, store)

	srv := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
	defer srv.Handler().StopHandler()
	if err := srv.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	defer srv.Stop()
	firstAddr := srv.Addr()
	if err := srv.Start(); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	if got := srv.Addr(); got != firstAddr {
		t.Fatalf("idempotent Start replaced listener: first=%q second=%q", firstAddr, got)
	}
}

func initServerTestSpoolSchema(t *testing.T, store *metadata.Store) {
	t.Helper()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatalf("InitSpoolSchema: %v", err)
	}
}

func TestServerDisableRestartKeepsListenerUntilStop(t *testing.T) {
	listener := &shutdownTestListener{}
	srv := &Server{listener: listener}
	srv.running.Store(true)
	srv.DisableRestart()
	if !srv.IsRunning() {
		t.Fatal("listener closed before unmount handshake")
	}
	if listener.closed {
		t.Fatal("DisableRestart closed listener")
	}
	if err := srv.DisableStart(); err != nil {
		t.Fatal(err)
	}
	if srv.IsRunning() {
		t.Fatal("listener remained open after DisableStart")
	}
	if !listener.closed {
		t.Fatal("DisableStart did not close listener")
	}
	if err := srv.Start(); err == nil {
		t.Fatal("retired server reopened listener")
	}
}

func TestServerEnableRestartAfterDisableRestartAndNotAfterStop(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	srv := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
	if err := srv.Start(); err != nil {
		t.Fatalf("initial Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	srv.DisableRestart()
	if !srv.RestartDisabled() {
		t.Fatal("RestartDisabled was false after DisableRestart")
	}
	if err := srv.Start(); err == nil {
		t.Fatal("Start succeeded while restart disabled")
	}
	if !srv.EnableRestart() {
		t.Fatal("EnableRestart returned false on live server")
	}
	if srv.RestartDisabled() {
		t.Fatal("RestartDisabled stayed true after EnableRestart")
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed after EnableRestart on live server: %v", err)
	}

	if err := srv.DisableStart(); err != nil {
		t.Fatalf("DisableStart: %v", err)
	}
	if srv.EnableRestart() {
		t.Fatal("EnableRestart succeeded on stopped/retired server")
	}
	if !srv.RestartDisabled() {
		t.Fatal("stopped server lost startDisabled flag")
	}
	if err := srv.Start(); err == nil {
		t.Fatal("stopped server restarted after failed EnableRestart")
	}
}

type shutdownTestListener struct{ closed bool }

func (l *shutdownTestListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (l *shutdownTestListener) Close() error {
	l.closed = true
	return nil
}
func (l *shutdownTestListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestClosedListenerIsRecognizedAsNormalShutdown(t *testing.T) {
	err := &net.OpError{Op: "accept", Net: "tcp", Err: net.ErrClosed}
	if unexpectedServeError(err) {
		t.Fatal("wrapped listener close was classified as a server failure")
	}
	if unexpectedServeError(nil) {
		t.Fatal("nil serve result was classified as a server failure")
	}
	if !unexpectedServeError(errors.New("unexpected serve failure")) {
		t.Fatal("real serve error was suppressed")
	}
}
