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
	if got := call(); !strings.HasPrefix(got, "403 ") {
		t.Fatalf("without a file: %q", got)
	}

	if sandboxed {
		other, _, _ := service(t, "127.0.0.1:0", true)
		_, port, _ := net.SplitHostPort(other)
		t.Cleanup(func() { _ = os.Remove(tokenPath(t, port)) })
		if got := ask("http://" + other + "/spool")(); !strings.HasPrefix(got, "403 ") {
			t.Fatalf("the extension's sandbox can read another file: %q", got)
		}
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
