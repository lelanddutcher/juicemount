package health

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// The app's setting "S3 endpoint override" is empty on most Macs. JuiceFS then
// takes the store's address from the volume's own settings in the metadata
// server, so whoever asks for the store must do the same.

// storeAddress is the address (scheme and host, never a login) of the store that
// JuiceFS uses, or "" when it is not known, or no server on a network.
func (m *HealthMonitor) storeAddress(ctx context.Context) string {
	if m.cfg.MinIOURL != "" {
		return m.cfg.MinIOURL
	}
	if known, ok := m.store.Load().(string); ok {
		return known
	}
	raw, err := m.rdb.Get(ctx, "setting").Bytes()
	if err != nil {
		return ""
	}
	var volume struct{ Storage, Bucket string } // the rest holds keys
	if json.Unmarshal(raw, &volume) != nil {
		return ""
	}
	bucket := volume.Bucket
	if m.cfg.StoreOverride != "" {
		bucket = m.cfg.StoreOverride
	}
	address := storeBase(volume.Storage, bucket)
	m.store.Store(address)
	return address
}

// storeBase follows the rules of JuiceFS for a bucket without a scheme
// (pkg/object/minio.go and s3.go).
func storeBase(storage, bucket string) string {
	storage, bucket = strings.ToLower(storage), strings.TrimSpace(bucket)
	if !strings.Contains(bucket, "://") {
		switch {
		case storage == "minio", storage == "s3" && strings.Contains(bucket, ".") && !strings.HasSuffix(bucket, ".amazonaws.com"):
			bucket = "http://" + bucket
		case storage == "s3":
			bucket = "https://" + bucket
		default:
			return "" // a folder, or a kind of store without a web address
		}
	}
	u, err := url.Parse(bucket)
	if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
		return ""
	}
	if storage == "s3" && strings.Trim(u.Path, "/") == "" && !strings.ContainsAny(u.Host, ".:") {
		return "" // only the name of a bucket at Amazon
	}
	return u.Scheme + "://" + u.Host
}

// askStore follows no redirect: the store itself has answered then.
var askStore = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// storeSilent asks without a login. Every answer counts, also "no access", and a
// certificate that this Mac does not know: it came from a server that is there.
// Without a known address nobody can say that the store is away.
func (m *HealthMonitor) storeSilent(ctx context.Context) bool {
	address := m.storeAddress(ctx)
	if address == "" {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address+"/minio/health/live", nil)
	if err != nil {
		return false
	}
	resp, err := askStore.Do(req)
	if err == nil {
		resp.Body.Close()
		return false
	}
	var certificate *tls.CertificateVerificationError
	var op *net.OpError // "remote error": the store ends the TLS talk, and says so
	return !errors.As(err, &certificate) && !errors.Is(err, http.ErrSchemeMismatch) && !(errors.As(err, &op) && op.Op == "remote error")
}

const learnStoreLimit = 2 * time.Second

// learnStore reads the store's address while the metadata server answers, so that
// the question at a Quit costs no extra round trip.
func (m *HealthMonitor) learnStore(ctx context.Context) {
	if m.cfg.MinIOURL != "" || m.store.Load() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, learnStoreLimit)
	defer cancel()
	m.storeAddress(ctx)
}
