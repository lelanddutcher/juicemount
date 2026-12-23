package metrics

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

func controlGet(t *testing.T, s *Server, path, token string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://"+s.Addr()+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set(controlport.Header, token)
	}
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func controlHome(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", "")
}

func tokenFileOf(t *testing.T, s *Server) string {
	t.Helper()
	_, port, err := net.SplitHostPort(s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	path, err := controlport.TokenFile(port)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func TestControlServerPublishesItsTokenWhileItRuns(t *testing.T) {
	controlHome(t)
	s := NewControlServer("127.0.0.1:0", NewRegistry())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	path := tokenFileOf(t, s)
	first, err := controlport.ReadToken(path)
	if err != nil || first != s.Token() {
		t.Fatalf("the token file does not hold the service's token: %v", err)
	}

	// A second service on this port cannot start, and leaves the file alone.
	second := NewControlServer(s.Addr(), NewRegistry())
	if err := second.Start(); err == nil {
		t.Fatal("two services on one port")
	}
	if got, _ := controlport.ReadToken(path); got != first {
		t.Fatal("a service that did not get the port changed the token file")
	}

	s.Stop()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Error("the token file outlives a clean stop")
	}
	again := NewControlServer("127.0.0.1:0", NewRegistry())
	if err := again.Start(); err != nil {
		t.Fatal(err)
	}
	defer again.Stop()
	if again.Token() == first {
		t.Error("the next start used the same token")
	}
}

// No token file, no controls; the volume's health stays visible.
func TestControlsStayClosedWithoutATokenFile(t *testing.T) {
	controlHome(t)
	t.Setenv("HOME", os.DevNull)
	s := NewControlServer("127.0.0.1:0", NewRegistry())
	s.ExtraRoutes = map[string]http.HandlerFunc{"/spool": func(http.ResponseWriter, *http.Request) { t.Error("ran") }}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	if code, _ := controlGet(t, s, "/spool", ""); code != http.StatusForbidden {
		t.Errorf("/spool: %d", code)
	}
	if code, _ := controlGet(t, s, "/health", ""); code != http.StatusServiceUnavailable {
		t.Errorf("/health: %d", code)
	}
}

// Monitoring sees the same status and fields without the token. The reasons
// lose the part that names an address or a path.
func TestHealthWithoutTheTokenNamesNoAddress(t *testing.T) {
	reg := NewRegistry()
	reg.SetHealthProvider(func() HealthSnapshot {
		return HealthSnapshot{Reason: "degraded", EngineLevel: "fuse", Components: map[string]string{
			"redis": "ping failed: dial tcp 192.0.2.7:6379: connect: connection refused",
			"minio": "ok",
			"fuse":  "not mounted (directory exists but no FUSE)",
			"nfs":   "stat /Volumes/studio failed",
			"other": ": /Users/somebody",
		}}
	})
	s := NewServer("127.0.0.1:0", reg)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	read := func(token string) HealthSnapshot {
		code, body := controlGet(t, s, "/health", token)
		var snap HealthSnapshot
		if err := json.Unmarshal([]byte(body), &snap); err != nil || code != http.StatusServiceUnavailable {
			t.Fatalf("%d %v", code, err)
		}
		return snap
	}
	plain := read("")
	for name, want := range map[string]string{"redis": "ping failed", "minio": "ok",
		"fuse": "not mounted (directory exists but no FUSE)", "nfs": "unhealthy", "other": "unhealthy"} {
		if got := plain.Components[name]; got != want {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
	if plain.Healthy || plain.Reason != "degraded" || plain.EngineLevel != "fuse" || len(plain.Components) != 5 {
		t.Errorf("fields changed: %+v", plain)
	}
	if got := read(s.Token()).Components["redis"]; !strings.Contains(got, "192.0.2.7") {
		t.Errorf("the user's own app lost the detail: %q", got)
	}
}

// /metrics is open because it has no names, paths, addresses or settings.
// This fails when a text value appears that looks like one.
func TestMetricsShowNothingPrivate(t *testing.T) {
	s := NewServer("127.0.0.1:0", Default())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	code, body := controlGet(t, s, "/metrics", "")
	if code != http.StatusOK {
		t.Fatal(code)
	}
	if m := regexp.MustCompile(`"[^"]*(/|\d+\.\d+\.\d+\.\d+)[^"]*"`).FindString(body); m != "" {
		t.Errorf("/metrics shows %s", m)
	}
}

func TestTheLogNeverHoldsTheToken(t *testing.T) {
	controlHome(t)
	logFile := t.TempDir() + "/juicemount.log"
	if err := jmlog.Init(jmlog.Config{LogFile: logFile}); err != nil {
		t.Fatal(err)
	}
	defer jmlog.Close()
	s := NewControlServer("127.0.0.1:0", NewRegistry())
	s.ExtraRoutes = map[string]http.HandlerFunc{"/spool": func(http.ResponseWriter, *http.Request) {}}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	almost := s.Token()[1:]
	controlGet(t, s, "/spool", s.Token())
	controlGet(t, s, "/spool?t="+s.Token(), almost)
	jmlog.Close()
	data, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte(`control call refused`)) || !bytes.Contains(data, []byte(`wrong token`)) {
		t.Errorf("the refusal is not in the log: %s", data)
	}
	if bytes.Contains(data, []byte(almost)) {
		t.Error("a token is in the log")
	}
}
