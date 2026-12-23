//go:build !nowebdav

/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package object

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/studio-b12/gowebdav"
)

// jmWebDAVAuth sends the WebDAV login (HTTP Basic) with every request
// (patch 0043). gowebdav's own negotiation keeps a copy of each upload body
// in memory so that it can send it again after a 401: a backup of a large
// file would need the file's size in RAM. An empty user sends no login.
type jmWebDAVAuth struct{ user, pass string }

func (a jmWebDAVAuth) NewAuthenticator(body io.Reader) (gowebdav.Authenticator, io.Reader) {
	return a, body
}

func (a jmWebDAVAuth) AddAuthenticator(string, gowebdav.AuthFactory) {}

func (a jmWebDAVAuth) Authorize(_ *http.Client, rq *http.Request, _ string) error {
	if a.user != "" {
		rq.SetBasicAuth(a.user, a.pass)
	}
	return nil
}

func (a jmWebDAVAuth) Verify(_ *http.Client, rs *http.Response, path string) (bool, error) {
	if rs.StatusCode == http.StatusUnauthorized {
		return false, gowebdav.NewPathError("Authorize", path, rs.StatusCode)
	}
	return false, nil
}

func (a jmWebDAVAuth) Clone() gowebdav.Authenticator { return a }
func (a jmWebDAVAuth) Close() error                  { return nil }
func (a jmWebDAVAuth) String() string                { return "Basic" }

// jmPut uploads one file of known length as a stream. gowebdav's WriteStream
// reads a body it cannot seek into memory first, to learn its length: a
// backup of a large file would need the file's size in RAM.
func (w *webdav) jmPut(key string, in *jmSizedReader) error {
	if dir := path.Dir(strings.TrimPrefix(key, dirSuffix)); dir != "." {
		if err := w.c.MkdirAll(dir, 0); err != nil {
			return err
		}
	}
	u := &url.URL{Scheme: w.endpoint.Scheme, Host: w.endpoint.Host, Path: path.Join(w.endpoint.Path, key)}
	body := in.Reader
	if in.size == 0 {
		body = http.NoBody
	}
	rq, err := http.NewRequest(http.MethodPut, u.String(), body)
	if err != nil {
		return err
	}
	rq.ContentLength = in.size
	if user := w.endpoint.User; user != nil {
		pass, _ := user.Password()
		rq.SetBasicAuth(user.Username(), pass)
	}
	rs, err := httpClient.Do(rq)
	if err != nil {
		return err
	}
	defer rs.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(rs.Body, 64<<10))
	switch rs.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return nil
	}
	return fmt.Errorf("PUT %s: HTTP %d", key, rs.StatusCode)
}
