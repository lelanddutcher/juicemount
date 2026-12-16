package manager

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// reconcileProxyRequestLocked repairs a stale reload handshake.
//
// The respproxy entrypoint re-renders principals.json on every container
// start (fresh argon2id salts, so the bytes always change). The Manager
// wrote reload.request for the OLD bytes, so the proxy refuses to apply it
// ("reload request does not match principals bytes") and proxy_live stayed
// false until someone restarted the Manager. This runs on the people-sync
// tick: when reload.request does not name the sha256 of the principals file
// now on disk, it rewrites the files (the Manager's own table over the
// re-rendered server entries) and writes a fresh reload.request.
//
// It returns true when it rewrote the files. A missing principals file means
// no proxy has started yet; nothing is done (NewPrincipalStore wrote the
// first request). Only the Manager's own request file is repaired: a custom
// signaler does not write one. When the rewrite does not produce a new
// request (reload.request cannot be written) it returns an error, and does
// not try again for reconcileBackoff, returning the same error meanwhile so
// the caller logs it once instead of rewriting the files every tick.
// Caller holds s.mu.
func (s *PrincipalStore) reconcileProxyRequestLocked() (bool, error) {
	if s.opts.ProxyDir == "" {
		return false, nil
	}
	if _, ok := s.opts.Signal.(fileSignaler); !ok {
		return false, nil
	}
	body, err := os.ReadFile(filepath.Join(s.opts.ProxyDir, proxyPrincipalsName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	sum := sha256.Sum256(body)
	want := hex.EncodeToString(sum[:])
	if f := strings.Fields(requestLine(filepath.Join(s.opts.ProxyDir, reloadRequestName))); len(f) > 0 && f[0] == want {
		s.reconcileErr = nil
		return false, nil
	}
	if time.Now().Before(s.reconcileRetryAt) {
		return false, s.reconcileErr
	}
	before := s.issuedSeq
	err = s.writeProxyFilesLocked()
	if err == nil && s.issuedSeq == before {
		// writeProxyFilesLocked logs a failed signal and returns nil.
		err = errors.New("reload.request could not be written, so the proxy cannot be asked to reload")
	}
	if err != nil {
		s.reconcileRetryAt = time.Now().Add(reconcileBackoff)
		s.reconcileErr = err
		return false, err
	}
	s.reconcileErr = nil
	return true, nil
}

// reconcileBackoff: how long to wait after a failed reconcile before the
// next try. A variable for tests.
var reconcileBackoff = 30 * time.Second
