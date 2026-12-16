package manager

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// simulateProxyRestart plays what a recreated jm-respproxy container does to
// the shared directory: its entrypoint re-renders principals.json (new
// argon2id salt for the server principals, so new bytes) and the proxy
// deletes its receipts on start.
func simulateProxyRestart(t *testing.T, dir string) {
	t.Helper()
	body := `{"principals":[{"name":"farm","kind":"farm","argon2id":"$argon2id$re-rendered-` +
		time.Now().Format("150405.000000000") + `"}]}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, proxyPrincipalsName), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{reloadAckName, legacyReloadAckName, reloadHeartbeatName} {
		_ = os.Remove(filepath.Join(dir, n))
	}
}

// TestProxyRestartStaleRequestRecovers reproduces the stuck handshake: the
// respproxy container restarts alone, principals.json changes, reload.request
// names the old bytes, so the proxy never acknowledges and proxy_live stays
// false. The Manager's sync tick must notice and write a request the proxy
// can apply, with no Manager restart.
func TestProxyRestartStaleRequestRecovers(t *testing.T) {
	old := peopleSyncEvery
	peopleSyncEvery = 20 * time.Millisecond
	t.Cleanup(func() { peopleSyncEvery = old })
	shortProxyAckWait(t)

	dir := t.TempDir()
	s, err := NewPrincipalStore(PrincipalStoreOptions{StatePath: filepath.Join(dir, "store.json"), ProxyDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	stopProxy := startFakeProxyAck(t, dir)
	waitProxyLive := func(want bool, within time.Duration) bool {
		deadline := time.Now().Add(within)
		for {
			s.mu.Lock()
			live := s.proxyLiveLocked()
			s.mu.Unlock()
			if live == want || time.Now().After(deadline) {
				return live == want
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Baseline: the first proxy acknowledged the startup request.
	s.mu.Lock()
	err = s.writeProxyFilesLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if !waitProxyLive(true, 3*time.Second) {
		t.Fatal("baseline: proxy never read live")
	}

	// The proxy container is recreated: entrypoint re-renders the file.
	stopProxy()
	simulateProxyRestart(t, dir)
	startFakeProxyAck(t, dir)

	// Without the reconcile tick nothing would ever make the request match.
	s.mu.Lock()
	if fixed, err := s.reconcileProxyRequestLocked(); err != nil || !fixed {
		s.mu.Unlock()
		t.Fatalf("reconcile after proxy restart = %v, %v; want true, nil", fixed, err)
	}
	if fixed, _ := s.reconcileProxyRequestLocked(); fixed {
		s.mu.Unlock()
		t.Fatal("reconcile rewrote again although reload.request matches")
	}
	s.mu.Unlock()
	if !waitProxyLive(true, 3*time.Second) {
		t.Fatal("proxy not live after reconcile")
	}
}

// TestProxyRestartRecoversThroughSyncTick: the same drift, healed by the
// background tick alone (StartPeopleSync), proving no manual restart.
func TestProxyRestartRecoversThroughSyncTick(t *testing.T) {
	old := peopleSyncEvery
	peopleSyncEvery = 20 * time.Millisecond
	t.Cleanup(func() { peopleSyncEvery = old })

	dir := t.TempDir()
	s, err := NewPrincipalStore(PrincipalStoreOptions{StatePath: filepath.Join(dir, "store.json"), ProxyDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	simulateProxyRestart(t, dir) // request now names the old bytes
	startFakeProxyAck(t, dir)
	time.Sleep(100 * time.Millisecond)
	s.mu.Lock()
	live := s.proxyLiveLocked()
	s.mu.Unlock()
	if live {
		t.Fatal("drifted request read as live before the tick ran")
	}
	stop := s.StartPeopleSync()
	t.Cleanup(stop)
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.mu.Lock()
		live = s.proxyLiveLocked()
		s.mu.Unlock()
		if live {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("proxy_live stayed false after a proxy restart; sync tick did not reconcile")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestReconcileNoProxyFile: nothing to reconcile before a proxy ever ran,
// or with no proxy directory.
func TestReconcileNoProxyFile(t *testing.T) {
	s := &PrincipalStore{}
	if fixed, err := s.reconcileProxyRequestLocked(); fixed || err != nil {
		t.Fatalf("no proxy dir: %v, %v", fixed, err)
	}
	s = &PrincipalStore{opts: PrincipalStoreOptions{ProxyDir: t.TempDir()}}
	if fixed, err := s.reconcileProxyRequestLocked(); fixed || err != nil {
		t.Fatalf("no principals file: %v, %v", fixed, err)
	}
}
