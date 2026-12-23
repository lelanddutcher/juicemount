//go:build !nowebdav

/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package object

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// The login reaches the server unchanged on every request, ranged reads
// included, and an upload body is not copied into memory.
func TestJMWebDAVAuth(t *testing.T) {
	const user, pass = "dav user@lab", "d:v@/%41+&#? x"
	bad := 0
	var putPath string
	var putLen int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != user || p != pass {
			bad++
			w.Header().Set("WWW-Authenticate", `Basic realm="lab"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPut {
			putPath, putLen = r.URL.Path, r.ContentLength
			w.WriteHeader(http.StatusCreated)
			return
		}
		if r.Method == "MKCOL" {
			w.WriteHeader(http.StatusCreated)
			return
		}
		_, _ = w.Write([]byte("0123456789"))
	}))
	defer srv.Close()
	s, err := newWebDAV(srv.URL+"/", user, pass, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put("a", io.LimitReader(strings.NewReader("hello"), 5)); err != nil {
		t.Fatal(err)
	}
	// A sync's upload streams, with its length.
	const name = "d/50% off #1?.txt"
	src := &endless{}
	if err := s.Put(name, JMSized(s, io.LimitReader(src, 64<<20), 64<<20)); err != nil {
		t.Fatal(err)
	}
	if putPath != "/"+name || putLen != 64<<20 {
		t.Fatalf("PUT %q length %d", putPath, putLen)
	}
	if in := io.Reader(src); JMSized(&minio{endpoint: "x"}, in, 1) != in {
		t.Fatal("another store got a wrapped reader")
	}
	rc, err := s.Get("a", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "234" {
		t.Fatalf("ranged read = %q", b)
	}
	if bad != 0 {
		t.Fatalf("%d requests carried no or a changed login", bad)
	}
	body := io.LimitReader(strings.NewReader("x"), 1)
	if _, got := (jmWebDAVAuth{user, pass}).NewAuthenticator(body); got != body {
		t.Fatal("the upload body is wrapped (gowebdav would keep it in memory)")
	}

	wrong, _ := newWebDAV(srv.URL+"/", user, "wrong", "")
	if _, err := wrong.Head("a"); err == nil || os.IsNotExist(err) || !strings.Contains(err.Error(), "401") {
		t.Fatalf("wrong password: err = %v", err)
	}
}

type endless struct{}

func (*endless) Read(p []byte) (int, error) { return len(p), nil }
