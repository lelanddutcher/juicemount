package manager

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
// first request). Caller holds s.mu.
func (s *PrincipalStore) reconcileProxyRequestLocked() (bool, error) {
	if s.opts.ProxyDir == "" {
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
		return false, nil
	}
	if err := s.writeProxyFilesLocked(); err != nil {
		return false, err
	}
	return true, nil
}
