package controlport

import (
	"net/http"
	"net/netip"
	"net/url"
	"time"
)

// Transport adds the user's token to calls to a control port on this machine.
// It reads the file for every call, so a service that restarted is no special
// case. Without a file (an older service, or none) the call goes out as it
// is.
type Transport struct{ Base http.RoundTripper }

// Client is an http.Client for the control port.
func Client(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: Transport{}}
}

func (t Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	token := tokenFor(r.URL)
	resp, err := base.RoundTrip(withToken(r, token))
	if err != nil || resp.Header.Get(RefusedHeader) == "" {
		return resp, err
	}
	// The service restarted between our read of the file and the call.
	again := tokenFor(r.URL)
	if again == "" || again == token || (r.Body != nil && r.GetBody == nil) {
		return resp, nil
	}
	retry := withToken(r, again)
	if r.GetBody != nil {
		if retry.Body, err = r.GetBody(); err != nil {
			return resp, nil
		}
	}
	resp.Body.Close()
	return base.RoundTrip(retry)
}

func withToken(r *http.Request, token string) *http.Request {
	if token == "" {
		return r
	}
	r = r.Clone(r.Context())
	r.Header.Set(Header, token)
	return r
}

// tokenFor returns "" for every address that is not a port on this machine.
// The name "localhost" gets no token: it can lead to ::1, and another user may
// hold the port there when the service only got 127.0.0.1.
func tokenFor(u *url.URL) string {
	ip, err := netip.ParseAddr(u.Hostname())
	if u.Scheme != "http" || err != nil || !ip.IsLoopback() {
		return ""
	}
	path, err := TokenFile(u.Port())
	if err != nil {
		return ""
	}
	token, _ := ReadToken(path)
	return token
}
