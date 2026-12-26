package controlport

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestSwiftClient runs the app's client (JM_CONTROL_PORT_PROBE, built from
// app/JuiceMount/Tests/ControlPortProbe.swift) against the real guard and the
// real token file. JM_CONTROL_PORT_SANDBOXED=1 says that the probe is signed
// with the thumbnail extension's entitlements: it may read the file of port
// 11050 and no other.
func TestSwiftClient(t *testing.T) {
	probe := os.Getenv("JM_CONTROL_PORT_PROBE")
	if probe == "" {
		t.Skip("needs JM_CONTROL_PORT_PROBE")
	}
	addr := "127.0.0.1:0"
	sandboxed := os.Getenv("JM_CONTROL_PORT_SANDBOXED") == "1"
	if sandboxed {
		addr = "127.0.0.1:11050"
	}
	ask := swiftProbe(t, probe)
	addr, g, stop := service(t, addr, true)
	_, port, _ := net.SplitHostPort(addr)
	path := tokenPath(t, port)
	t.Cleanup(func() { _ = os.Remove(path) })
	call := ask("http://" + addr + "/spool")
	if got := call(); got != "200 ran" {
		t.Fatalf("with the token file: %q", got)
	}

	stop()
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()
	_, g, _ = service(t, addr, true)
	if got := call(); got != "200 ran" {
		t.Fatalf("after a restart: %q", got)
	}

	// The restart falls between reading the file and the call.
	if err := Publish(path, NewToken()); err != nil {
		t.Fatal(err)
	}
	refusals := 0
	g.Log = func(string, string, int) {
		refusals++
		if err := Publish(path, g.Token); err != nil {
			t.Error(err)
		}
	}
	if got := call(); got != "200 ran" || refusals != 1 {
		t.Fatalf("restart during a call: %q after %d refusals", got, refusals)
	}

	home, _ := os.UserHomeDir()
	for _, dir := range []string{"com.juicemount.control-port-probe", filepath.Base(probe)} {
		_ = filepath.WalkDir(filepath.Join(home, "Library", "Caches", dir), func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			t.Log("cache file:", p)
			if data, _ := os.ReadFile(p); bytes.Contains(data, []byte(g.Token)) {
				t.Errorf("%s holds the token", p)
			}
			return nil
		})
	}

	g.Log = nil
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if got := call(); !strings.HasPrefix(got, "403 error ") {
		t.Fatalf("without a file: %q", got)
	}

	if !sandboxed {
		tokenOnlyTo127001(t, "Swift", func(u string) { ask(u)() })
	}
	if sandboxed {
		other, _, _ := service(t, "127.0.0.1:0", true)
		_, port, _ := net.SplitHostPort(other)
		t.Cleanup(func() { _ = os.Remove(tokenPath(t, port)) })
		if got := ask("http://" + other + "/spool")(); !strings.HasPrefix(got, "403 error ") {
			t.Fatalf("the extension's sandbox can read another file: %q", got)
		}
	}
}

// TestSwiftShowsARefusal runs the app's own calls (JM_CONTROL_REFUSAL_PROBE,
// built from app/JuiceMount/Tests/ControlRefusalProbe.swift) against the real
// guard. When it refuses them, every one must end in a sentence for the user.
func TestSwiftShowsARefusal(t *testing.T) {
	probe := os.Getenv("JM_CONTROL_REFUSAL_PROBE")
	if probe == "" {
		t.Skip("needs JM_CONTROL_REFUSAL_PROBE")
	}
	for _, mode := range []string{"refused", "accepted"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		g := &Guard{Mux: http.NewServeMux(), Token: NewToken()}
		for path, answer := range map[string]struct {
			status int
			body   string
		}{
			"/cache-clear": {200, `{"ok":true,"files_removed":3,"bytes_freed_gb":1.5}`},
			"/reclaim":     {500, `{"ok":false,"error":"tmutil failed"}`},
			"/verify-pins": {500, "not JSON"},
			"/spool": {200, `{"enabled":true,"pending_files":2,"pending_symlinks":0,"pending_bytes":10,"in_progress":0,
				"stalled_files":0,"failed_files":0,"declined_files":0,"entries":[]}`},
			"/eject-now": {200, `{"ok":true,"available":true,"state":"RETIRED"}`},
		} {
			g.Mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
				if mode == "refused" {
					t.Errorf("%s ran", path)
				}
				w.WriteHeader(answer.status)
				_, _ = w.Write([]byte(answer.body))
			})
		}
		_, port, _ := net.SplitHostPort(l.Addr().String())
		path := tokenPath(t, port)
		if mode == "accepted" {
			if err := Publish(path, g.Token); err != nil {
				t.Fatal(err)
			}
		}
		srv := &http.Server{Handler: g}
		go func() { _ = srv.Serve(l) }()
		out, err := exec.Command(probe, mode, l.Addr().String()).CombinedOutput()
		t.Logf("%s\n%s", mode, out)
		if err != nil {
			t.Errorf("%s: %v", mode, err)
		}
		_ = srv.Close()
		_ = os.Remove(path)
	}
}

func swiftProbe(t *testing.T, probe string) func(url string) func() string {
	return func(url string) func() string {
		t.Helper()
		cmd := exec.Command(probe, url)
		cmd.Stderr = os.Stderr
		in, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { in.Close(); _ = cmd.Wait() })
		lines := bufio.NewScanner(out)
		return func() string {
			t.Helper()
			fmt.Fprintln(in)
			if !lines.Scan() {
				t.Fatalf("the probe ended: %v", lines.Err())
			}
			return strings.TrimSpace(lines.Text())
		}
	}
}
