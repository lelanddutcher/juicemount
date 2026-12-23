/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package cmd

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/juicedata/juicefs/pkg/sync"
)

// The WebDAV login comes from the environment when the URL has none, and
// reaches the server unchanged, whatever characters it holds.
func TestJMSyncLoginWebDAV(t *testing.T) {
	const user, pass = "dav user@lab", "d:v@/%41+&#? x"
	var gotUser, gotPass string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok {
			w.Header().Set("WWW-Authenticate", `Basic realm="lab"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		gotUser, gotPass = u, p
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	t.Setenv("JM_SYNC_USER", user)
	t.Setenv("JM_SYNC_PASSWORD", pass)
	host := strings.TrimPrefix(srv.URL, "http://")
	store, err := createSyncStorage("webdav://"+host+"/files/", &sync.Config{NoHTTPS: true})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = store.Head("a")
	if gotUser != user || gotPass != pass {
		t.Fatalf("server saw %q / %q", gotUser, gotPass)
	}
}

func TestJMSyncLogin(t *testing.T) {
	t.Setenv("JM_SYNC_USER", "env-user")
	t.Setenv("JM_SYNC_PASSWORD", "a+b %41")
	for _, c := range []struct{ name, user, pass, wantUser, wantPass string }{
		{"sftp", "u", "", "u", "a%2Bb+%2541"}, // pkg/object unescapes it
		{"sftp", "u", "url", "u", "url"},
		{"webdav", "u", "", "u", "a+b %41"},
		{"webdav", "", "", "env-user", "a+b %41"},
		{"s3", "", "", "", ""},
		{"minio", "ak", "sk", "ak", "sk"},
	} {
		if u, p := jmSyncLogin(c.name, c.user, c.pass); u != c.wantUser || p != c.wantPass {
			t.Errorf("%s %q/%q: got %q/%q", c.name, c.user, c.pass, u, p)
		}
	}
}
