package controlport

import (
	"net/http"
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

// tokenFor returns "" for every address but 127.0.0.1, the only one the service
// writes its token for. Another user can hold the same port number at ::1 or at
// another 127.x address, and the name "localhost" can lead there.
func tokenFor(u *url.URL) string {
	if u.Scheme != "http" || u.Hostname() != Host {
		return ""
	}
	path, err := TokenFile(u.Port())
	if err != nil {
		return ""
	}
	token, _ := ReadToken(path)
	return token
}
