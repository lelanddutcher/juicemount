package controlport

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testHome gives the test its own home folder.
func testHome(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
}

func tokenPath(t *testing.T, port string) string {
	t.Helper()
	path, err := TokenFile(port)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTokenFileIsForThisUserOnly(t *testing.T) {
	testHome(t)
	path := tokenPath(t, "11050")
	token := NewToken()
	if err := Publish(path, token); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700 | os.ModeDir} {
		st, err := os.Lstat(p)
		if err != nil || st.Mode() != want {
			t.Errorf("%s: mode %v, %v; want %v", p, st.Mode(), err, want)
		}
	}
	if got, err := ReadToken(path); err != nil || got != token {
		t.Fatalf("read back a different token: %v", err)
	}
	data, _ := os.ReadFile(path)
	if string(data) != Header+": "+token+"\n" {
		t.Error("the file is not one header line for curl -H @file")
	}
	if NewToken() == token {
		t.Error("two services got the same token")
	}
}

// What an earlier service or somebody else left at the name is replaced, and
// a link is never followed.
func TestPublishReplacesWhatIsThere(t *testing.T) {
	for _, leaf := range []string{"", ".new"} {
		t.Run("name"+leaf, func(t *testing.T) {
			testHome(t)
			path := tokenPath(t, "11050")
			if err := Publish(path, NewToken()); err != nil { // makes the folder
				t.Fatal(err)
			}
			other := filepath.Join(t.TempDir(), "other")
			if err := os.WriteFile(other, []byte("keep"), 0o644); err != nil {
				t.Fatal(err)
			}
			for name, plant := range map[string]func() error{
				"link":      func() error { return os.Symlink(other, path+leaf) },
				"hard link": func() error { return os.Link(other, path+leaf) },
				"left over": func() error { return os.WriteFile(path+leaf, []byte("old"), 0o600) },
				"open file": func() error { return os.WriteFile(path+leaf, []byte("old"), 0o666) },
			} {
				_ = os.Remove(path + leaf)
				if err := plant(); err != nil {
					t.Fatal(name, err)
				}
				token := NewToken()
				if err := Publish(path, token); err != nil {
					t.Fatal(name, err)
				}
				if got, err := ReadToken(path); err != nil || got != token {
					t.Errorf("%s: token not readable: %v", name, err)
				}
				if data, _ := os.ReadFile(other); string(data) != "keep" {
					t.Errorf("%s: wrote through the link", name)
				}
				if st, err := os.Stat(other); err != nil || st.Mode().Perm() != 0o644 {
					t.Errorf("%s: changed the other file's rights", name)
				}
			}
		})
	}
}

func TestPublishRefusesAnOpenFolder(t *testing.T) {
	testHome(t)
	path := tokenPath(t, "11050")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Publish(path, NewToken()); err == nil {
		t.Error("published in a folder that others can list")
	}
	if err := os.Rename(filepath.Dir(path), filepath.Dir(path)+"-real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(path)+"-real", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(path)+"-real", filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	if err := Publish(path, NewToken()); err == nil {
		t.Error("published through a linked folder")
	}
}

func TestReadTokenRefusesAForeignFile(t *testing.T) {
	testHome(t)
	path := tokenPath(t, "11050")
	token := NewToken()
	if err := Publish(path, token); err != nil {
		t.Fatal(err)
	}
	real := path + ".real"
	good := Header + ": " + token + "\n"
	for name, plant := range map[string]func() error{
		"readable by others": func() error { return os.WriteFile(path, []byte(good), 0o644) },
		"a link": func() error {
			if err := os.WriteFile(real, []byte(good), 0o600); err != nil {
				return err
			}
			return os.Symlink(real, path)
		},
		"a folder":    func() error { return os.Mkdir(path, 0o700) },
		"other text":  func() error { return os.WriteFile(path, []byte("Authorization: x\n"), 0o600) },
		"short token": func() error { return os.WriteFile(path, []byte(Header+": abcd\n"), 0o600) },
		"empty":       func() error { return os.WriteFile(path, nil, 0o600) },
	} {
		_ = os.Remove(path)
		if err := plant(); err != nil {
			t.Fatal(name, err)
		}
		if name == "readable by others" {
			_ = os.Chmod(path, 0o644)
		}
		if got, err := ReadToken(path); err == nil || got != "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestWithdrawLeavesAnothersToken(t *testing.T) {
	testHome(t)
	path := tokenPath(t, "11050")
	mine, next := NewToken(), NewToken()
	if err := Publish(path, next); err != nil {
		t.Fatal(err)
	}
	Withdraw(path, mine)
	if got, _ := ReadToken(path); got != next {
		t.Fatal("removed the token of the service that runs now")
	}
	Withdraw(path, next)
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatal("own token file still there")
	}
}

func TestTokenFileNames(t *testing.T) {
	testHome(t)
	if tokenPath(t, "11050") == tokenPath(t, "21050") {
		t.Error("two ports share a file")
	}
	for _, port := range []string{"", "0", "http", "-1", "70000", "../x", "011050", "+1"} {
		if _, err := TokenFile(port); err == nil {
			t.Errorf("port %q accepted", port)
		}
	}
	if isolated := os.Getenv("JM_APP_ISOLATION"); isolated != "" {
		t.Skip("runs in an isolated namespace")
	}
	t.Setenv("JM_APP_ISOLATION", "1") // incomplete: must not fall back to the user's folder
	if _, err := TokenFile("11050"); err == nil {
		t.Error("an incomplete isolated namespace used the ordinary folder")
	}
}

// service is a listener on a fixed port with one private route.
func service(t *testing.T, addr string, publish bool) (string, *Guard, func()) {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/spool", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(append([]byte("ran "), body...))
	})
	g := &Guard{Mux: mux, Token: NewToken()}
	if publish {
		_, port, _ := net.SplitHostPort(l.Addr().String())
		if err := Publish(tokenPath(t, port), g.Token); err != nil {
			t.Fatal(err)
		}
	}
	srv := &http.Server{Handler: g}
	go func() { _ = srv.Serve(l) }()
	stop := func() { _ = srv.Close() }
	t.Cleanup(stop)
	return l.Addr().String(), g, stop
}

func call(t *testing.T, c *http.Client, addr, body string) (int, string) {
	t.Helper()
	resp, err := c.Post("http://"+addr+"/spool", "text/plain", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(got)
}

// The service is killed (its file stays) and a new one takes the port: the
// running client's next call works.
func TestClientSurvivesARestart(t *testing.T) {
	testHome(t)
	c := Client(3 * time.Second)
	addr, _, stop := service(t, "127.0.0.1:0", true)
	for i := range 3 {
		if code, body := call(t, c, addr, "x"); code != http.StatusOK || body != "ran x" {
			t.Fatalf("start %d: %d %q", i, code, body)
		}
		stop()
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
		_, _, stop = service(t, addr, true)
	}
}

// tokenAfterFirstCall lets the first call go out with the old token, as when
// the service restarts between reading the file and calling.
type tokenAfterFirstCall struct {
	publish func()
	calls   int
}

func (b *tokenAfterFirstCall) RoundTrip(r *http.Request) (*http.Response, error) {
	b.calls++
	if b.calls == 1 {
		b.publish()
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestClientRepeatsARefusedCallOnce(t *testing.T) {
	testHome(t)
	addr, g, _ := service(t, "127.0.0.1:0", false)
	_, port, _ := net.SplitHostPort(addr)
	path := tokenPath(t, port)
	old := NewToken()
	if err := Publish(path, old); err != nil {
		t.Fatal(err)
	}
	base := &tokenAfterFirstCall{publish: func() {
		if err := Publish(path, g.Token); err != nil {
			t.Error(err)
		}
	}}
	if code, body := call(t, &http.Client{Transport: Transport{Base: base}}, addr, "body"); code != http.StatusOK || body != "ran body" || base.calls != 2 {
		t.Fatalf("%d %q after %d calls, want the body to arrive on the second", code, body, base.calls)
	}
	// Another wrong token is tried once; the same one is not sent again.
	if err := Publish(path, old); err != nil {
		t.Fatal(err)
	}
	base = &tokenAfterFirstCall{publish: func() { _ = Publish(path, NewToken()) }}
	if code, _ := call(t, &http.Client{Transport: Transport{Base: base}}, addr, ""); code != http.StatusForbidden || base.calls != 2 {
		t.Fatalf("%d after %d calls", code, base.calls)
	}
	base = &tokenAfterFirstCall{publish: func() {}}
	if code, _ := call(t, &http.Client{Transport: Transport{Base: base}}, addr, ""); code != http.StatusForbidden || base.calls != 1 {
		t.Fatalf("%d after %d calls", code, base.calls)
	}
}

// The token goes to a port of this machine only, and an older service, which
// has no file, is called as before.
func TestClientSendsTheTokenOnlyHere(t *testing.T) {
	testHome(t)
	var got []string
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Values(Header)
	}))
	defer old.Close()
	if resp, err := Client(time.Second).Get(old.URL); err != nil || resp.StatusCode != http.StatusOK || len(got) != 0 {
		t.Fatalf("older service: %v, token headers %d", err, len(got))
	}
	if err := Publish(tokenPath(t, "11050"), NewToken()); err != nil {
		t.Fatal(err)
	}
	for u, want := range map[string]bool{
		"http://127.0.0.1:11050/spool":  true,
		"http://[::1]:11050/spool":      true,
		"http://127.0.0.1:11051/spool":  false,
		"http://localhost:11050/spool":  false,
		"http://192.0.2.1:11050/spool":  false,
		"http://example.com:11050/":     false,
		"https://127.0.0.1:11050/spool": false,
		"http://127.0.0.1/spool":        false,
	} {
		parsed, err := url.Parse(u)
		if err != nil {
			t.Fatal(err)
		}
		if (tokenFor(parsed) != "") != want {
			t.Errorf("%s: token sent %v, want %v", u, !want, want)
		}
	}
}

func TestRefusalsAreLoggedWithoutTheTokenAndNotOften(t *testing.T) {
	var lines []string
	g := &Guard{Mux: http.NewServeMux(), Token: NewToken()}
	g.Mux.HandleFunc("/spool", func(http.ResponseWriter, *http.Request) { t.Error("ran") })
	g.Log = func(route, why string, notLogged int) {
		if notLogged > 0 {
			why += " more"
		}
		lines = append(lines, route+" "+why)
	}
	ask := func(token string) {
		r := httptest.NewRequest(http.MethodGet, "/spool?file=secret-name", nil)
		if token != "" {
			r.Header.Set(Header, token)
		}
		g.ServeHTTP(httptest.NewRecorder(), r)
	}
	ask("")
	ask("wrong-token-text")
	for range 100 {
		ask("")
	}
	if len(lines) != logsPerTime || lines[0] != "/spool no token" || lines[1] != "/spool wrong token" {
		t.Fatalf("log lines: %q", lines)
	}
	g.windowStart = time.Now().Add(-logWindow)
	ask("")
	if len(lines) != logsPerTime+1 || !strings.HasSuffix(lines[logsPerTime], " more") {
		t.Fatalf("log lines a minute later: %q", lines)
	}
}

// The shell and the Python helper find the same file and are let in.
func TestScriptHelpers(t *testing.T) {
	testHome(t)
	addr, g, _ := service(t, "127.0.0.1:0", true)
	oldAddr, oldGuard, _ := service(t, "127.0.0.1:0", false)
	shell, err := filepath.Abs("../../scripts/control-curl")
	if err != nil {
		t.Fatal(err)
	}
	lib, err := filepath.Abs("../../test/perf/lib")
	if err != nil {
		t.Fatal(err)
	}
	const py = `import sys; sys.path.insert(0, sys.argv[1]); import control_port
print(control_port.urlopen(sys.argv[2], timeout=5).read().decode(), end="")`
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"curl", []string{"bash", shell, "-sSf"}},
		{"python3", []string{"python3", "-c", py, lib}},
	} {
		if _, err := exec.LookPath(tc.name); err != nil {
			t.Logf("no %s here: its helper is not tested", tc.name)
			continue
		}
		out, err := exec.Command(tc.args[0], append(tc.args[1:], "http://"+addr+"/spool")...).CombinedOutput()
		if err != nil || string(out) != "ran " {
			t.Errorf("%s: %v %s", tc.name, err, out)
		}
		out, err = exec.Command(tc.args[0], append(tc.args[1:], "http://"+oldAddr+"/spool")...).CombinedOutput()
		if err == nil || !strings.Contains(string(out), "403") {
			t.Errorf("%s without a file: %v %s", tc.name, err, out)
		}
		if tc.name == "curl" && !strings.Contains(string(out), "there is no token at") {
			t.Errorf("control-curl does not say what is missing: %s", out)
		}
		if strings.Contains(string(out), g.Token) || strings.Contains(string(out), oldGuard.Token) {
			t.Errorf("%s printed a token", tc.name)
		}
	}
}

func BenchmarkCall(b *testing.B) {
	home := b.TempDir()
	b.Setenv("HOME", home)
	mux := http.NewServeMux()
	mux.HandleFunc("/spool", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) })
	g := &Guard{Mux: mux, Token: NewToken()}
	for name, tc := range map[string]struct {
		handler http.Handler
		client  *http.Client
	}{
		"before": {mux, &http.Client{}},
		"after":  {g, Client(0)},
	} {
		b.Run(name, func(b *testing.B) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()
			_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
			path, err := TokenFile(port)
			if err == nil {
				err = Publish(path, g.Token)
			}
			if err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				resp, err := tc.client.Get(srv.URL + "/spool")
				if err != nil || resp.StatusCode != http.StatusOK {
					b.Fatal(err, resp)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		})
	}
}
