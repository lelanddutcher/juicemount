//go:build !nowebdav

/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package object

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// The login reaches the server unchanged on every request, ranged reads
// included, and an upload body is not copied into memory.
func TestJMWebDAVAuth(t *testing.T) {
	const user, pass = "dav user@lab", "d:v@/%41+&#? x"
	bad := 0
	var putPath string
	var putLen int64
	var made []string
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
			made = append(made, strings.Trim(r.URL.Path, "/"))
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
	if !slices.Contains(made, "d") {
		t.Fatalf("the folder of the upload was not made: %q", made)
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

// An upload counts as done only when the server says that it stored the file.
func TestJMWebDAVPutAnswer(t *testing.T) {
	status := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPut {
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(status)
		}
	}))
	defer srv.Close()
	s, err := newWebDAV(srv.URL+"/", "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	for code, stored := range map[int]bool{200: true, 201: true, 204: true, 301: false, 302: false, 307: false,
		401: false, 403: false, 404: false, 409: false, 413: false, 423: false, 500: false, 507: false} {
		for _, body := range []string{"hello", ""} {
			status = code
			err := s.Put("a", JMSized(s, strings.NewReader(body), int64(len(body))))
			if (err == nil) != stored || err != nil && !strings.Contains(err.Error(), fmt.Sprint("HTTP ", code)) {
				t.Errorf("answer %d to %d bytes: err = %v", code, len(body), err)
			}
		}
	}
}

// slowReader waits before each piece of an upload.
type slowReader struct {
	pieces int
	wait   time.Duration
}

func (s *slowReader) Read(p []byte) (int, error) {
	if s.pieces == 0 {
		return 0, io.EOF
	}
	s.pieces--
	time.Sleep(s.wait)
	return copy(p, make([]byte, 1000)), nil
}

// A slow upload may take longer than httpClient.Timeout (1 hour, here 0.3 s).
// One that makes no progress ends.
func TestJMWebDAVUploadTime(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow-server": // takes 20 pieces of 1 MiB, one each 50 ms
			for n := int64(1); n > 0; time.Sleep(50 * time.Millisecond) {
				n, _ = io.CopyN(io.Discard, r.Body, 1<<20)
			}
		case "/dead":
			<-release
		default:
			_, _ = io.Copy(io.Discard, r.Body)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	defer close(release)
	oldLimit, oldStall := httpClient.Timeout, jmPutStall
	httpClient.Timeout, jmPutStall = 300*time.Millisecond, 600*time.Millisecond
	defer func() { httpClient.Timeout, jmPutStall = oldLimit, oldStall }()
	s, err := newWebDAV(srv.URL+"/", "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	put := func(name string, r io.Reader, size int64) (time.Duration, error) {
		start := time.Now()
		err := s.Put(name, JMSized(s, r, size))
		return time.Since(start), err
	}
	if took, err := put("slow-server", io.LimitReader(&endless{}, 20<<20), 20<<20); err != nil || took < 2*httpClient.Timeout {
		t.Errorf("slow server: err = %v after %s", err, took)
	}
	// Longer than the stall limit between two pieces: the source is slow
	// (or has a bandwidth limit), the connection is not dead.
	if took, err := put("slow-source", &slowReader{2, 900 * time.Millisecond}, 2000); err != nil {
		t.Errorf("slow source: err = %v after %s", err, took)
	}
	// Too large for the socket buffers: the server stops in the middle. Small
	// and empty: the server takes all and never answers.
	for _, size := range []int64{64 << 20, 10, 0} {
		took, err := put("dead", io.LimitReader(&endless{}, size), size)
		if err == nil || !strings.Contains(err.Error(), "no progress") || took > 10*time.Second {
			t.Errorf("dead server, %d bytes: err = %v after %s", size, err, took)
		}
	}
}

type endless struct{}

func (*endless) Read(p []byte) (int, error) { return len(p), nil }
