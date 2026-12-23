package perf

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// The scripts of this folder accept a Mac only when every component of /health
// says "ok". deploy_verify.sh rolls a build back otherwise. This runs their own
// code on the answer of a healthy Mac, which also names its engine level.
func TestHealthyMacPassesScriptRules(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("needs python3")
	}
	level := "fuse"
	reg := metrics.NewRegistry()
	reg.SetHealthProvider(func() metrics.HealthSnapshot {
		return metrics.HealthSnapshot{Healthy: true, EngineLevel: level, Components: map[string]string{
			"redis": "ok", "minio": "ok", "fuse": "ok", "nfs": "ok", "unmount_helper": "ok"}}
	})
	srv := metrics.NewServer("127.0.0.1:0", reg)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	res, err := http.Get("http://" + srv.Addr() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || !strings.Contains(string(body), fmt.Sprintf("%q: %q", "engine_level", level)) {
		t.Fatalf("/health does not name the level: %s %v", body, err)
	}
	script, err := os.ReadFile("deploy_verify.sh")
	if err != nil {
		t.Fatal(err)
	}
	oneLiner := regexp.MustCompile(`comps=.*python3 -c '([^']+)'`).FindSubmatch(script)
	if oneLiner == nil {
		t.Fatal("deploy_verify.sh has no components check")
	}
	synthetic, err := os.ReadFile("cellular_synthetic_acceptance.py")
	if err != nil {
		t.Fatal(err)
	}
	const rule = `all(value == "ok" for value in components.values())`
	if !strings.Contains(string(synthetic), rule) {
		t.Fatal("cellular_synthetic_acceptance.py has another components check: test that one here")
	}
	for name, code := range map[string]string{
		"deploy_verify.sh":              string(oneLiner[1]),
		"cellular_real_acceptance.py":   "import json,sys\nfrom cellular_real_acceptance import _complete_online_schema as f\nprint('ok' if f(json.load(sys.stdin), {})[0] else 'bad')",
		"cellular_synthetic_acceptance": "import json,sys\ncomponents=json.load(sys.stdin)['components']\nprint('ok' if components and " + rule + " else 'bad')",
	} {
		cmd := exec.Command("python3", "-B", "-c", code)
		cmd.Stdin = strings.NewReader(string(body))
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != "ok" {
			t.Errorf("%s calls a healthy Mac %q (%v)", name, strings.TrimSpace(string(out)), err)
		}
	}
}
