//go:build !serviceclient

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

const serviceFixtureEnv = "JUICEMOUNT_SERVICE_FIXTURE"

// A copy of this test program, started with serviceFixtureEnv, is the background
// service of the installed app and the volume owner that it starts: the same
// entry point, in its own processes.
func init() {
	if os.Getenv(serviceFixtureEnv) == "1" && len(os.Args) == 2 && (os.Args[1] == "--serve" || os.Args[1] == "--volume-owner") {
		if os.Args[1] == "--volume-owner" {
			slowOwnerFixture()
		}
		main()
		os.Exit(0)
	}
}

// slowOwnerFixture is a Mac that has just started: the first owner after the test
// has made the file fails, and the next ones need longer than some seconds.
func slowOwnerFixture() {
	_ = os.WriteFile(filepath.Join(os.Getenv("HOME"), "owner-pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	name := filepath.Join(os.Getenv("HOME"), "slow-owner")
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return
	}
	before, _ := os.ReadFile(name)
	_, _ = f.WriteString("x")
	_ = f.Close()
	if len(before) == 0 {
		os.Exit(1)
	}
	time.Sleep(6 * time.Second)
}

// volumeRedis is a backend that is reachable and has one empty volume: what the
// app must see before it lets the engine helper start.
func volumeRedis(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					n, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "*")))
					var name string
					for i := 0; i < n; i++ {
						size, err := r.ReadString('\n')
						if err != nil {
							return
						}
						want, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(size, "$")))
						word := make([]byte, want+2)
						if _, err := io.ReadFull(r, word); err != nil {
							return
						}
						if i == 0 {
							name = strings.ToUpper(string(word[:want]))
						}
					}
					reply := "-ERR not in this test\r\n"
					switch name {
					case "PING":
						reply = "+PONG\r\n"
					case "SELECT":
						reply = "+OK\r\n"
					case "EVAL", "GET":
						const volume = `{"Name":"test","UUID":"11111111-2222-4333-8444-555555555555","BlockSize":4096}`
						reply = "$" + strconv.Itoa(len(volume)) + "\r\n" + volume + "\r\n"
					case "SCAN":
						reply = "*2\r\n$1\r\n0\r\n*0\r\n"
					}
					if _, err := io.WriteString(c, reply); err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// The installed app serves from a background service, and another process, the
// volume owner, holds what must survive a crash of that service. At level direct
// that pair starts without any mount and names the level. After a crash it comes
// back at direct. A level that it cannot run is refused with a reason, and the
// way back to fuse is open.
func TestInstalledServiceRunsAtDirect(t *testing.T) {
	base := ""
	if runtime.GOOS == "darwin" {
		base = "/private/tmp" // a control socket path must stay short
	}
	root, err := os.MkdirTemp(base, "jms-")
	if err != nil {
		t.Fatal(err)
	}
	if root, err = filepath.EvalSymlinks(root); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	bin := filepath.Join(root, "b")
	for _, dir := range []string{bin, filepath.Join(root, "t"), filepath.Join(root, "c"), filepath.Join(root, "s")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// The service resolves the bundled juicefs beside its own executable.
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	service := filepath.Join(bin, "juicemount-service")
	if err := os.Link(self, service); err != nil {
		b, err := os.ReadFile(self)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(service, b, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	argsFile := filepath.Join(root, "argv")
	script := "#!/bin/sh\n[ \"$1\" = jm-engine ] || { echo \"$1\" >> '" + root + "/other-calls'; exit 1; }\nprintf '%s\\n' \"$@\" > '" + argsFile + ".part' && mv '" + argsFile + ".part' '" + argsFile + "'\nexec cat <&3 >/dev/null\n" // as the real helper: it ends when the app is gone
	if err := os.WriteFile(filepath.Join(bin, "juicefs"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	// The app's helper that reads the mount table: nothing is mounted here.
	probe := `#!/bin/sh
case "$1" in "") echo '{"version":1,"boot_id":"test-boot","entries":[]}' ;; *) exit 64 ;; esac
`
	if err := os.WriteFile(filepath.Join(bin, "juicemount-mount-probe"), []byte(probe), 0o700); err != nil {
		t.Fatal(err)
	}
	env := []string{serviceFixtureEnv + "=1", "HOME=" + root, "XDG_CONFIG_HOME=" + filepath.Join(root, "c"), "TMPDIR=" + filepath.Join(root, "t"),
		"JM_ENGINE=", "JM_SPOOL_ENABLE=0", "JM_QL_PREWARM=0", "PATH=" + os.Getenv("PATH")}
	control := filepath.Join(root, "c", "JuiceMount", "service")
	if runtime.GOOS == "darwin" {
		control = filepath.Join(root, "Library", "Application Support", "JuiceMount", "service")
	}

	log, err := os.Create(filepath.Join(root, "service.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	var service1 *exec.Cmd
	launch := func() *exec.Cmd {
		cmd := exec.Command(service, "--serve")
		cmd.Env, cmd.Stdout, cmd.Stderr = env, log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	call := func(method string, timeout time.Duration, values ...string) (servicecontrol.Response, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return servicecontrol.Call(ctx, filepath.Join(control, "control.sock"),
			servicecontrol.Request{Version: 1, Build: version.Commit, Method: method, Strings: values})
	}
	fail := func(format string, args ...any) {
		t.Helper()
		b, _ := os.ReadFile(log.Name())
		if len(b) > 6000 {
			b = b[len(b)-6000:]
		}
		t.Fatalf(format+"\nservice log:\n%s", append(args, b)...)
	}
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(25 * time.Millisecond) {
			if time.Now().After(end) {
				fail("timed out: %s", what)
			}
		}
	}
	service1 = launch()
	t.Cleanup(func() {
		_, _ = call("shutdown-forced", 30*time.Second)
		_ = service1.Process.Kill()
		_ = service1.Wait()
		if t.Failed() { // the volume owner outlives a failed test by design
			_ = exec.Command("pkill", "-f", "^"+service).Run()
		}
	})
	ready := func() bool { r, err := call("ready", time.Second); return err == nil && r.Int == 1 }
	waitFor("the service answers", ready)

	used := map[string]bool{}
	port := func() string {
		for {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			a := l.Addr().String()
			_ = l.Close()
			if !used[a] {
				used[a] = true
				return a
			}
		}
	}
	cfg := ServerConfig{RedisURL: "redis://" + volumeRedis(t) + "/1", DBPath: filepath.Join(root, "s", "metadata.db"),
		FUSEPath: filepath.Join(root, "never", "fuse"), ListenAddr: port(), MetricsAddr: port(), FUSEMetricsAddr: port(),
		LogFile: filepath.Join(root, "app.log"), LogLevel: "info", CacheSize: "1024"}
	start := func(level string) string {
		c := cfg
		c.EngineLevel = level
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		r, err := call("start", 90*time.Second, string(raw))
		if err != nil || r.Error != "" {
			fail("start at %q: %+v %v", level, r, err)
		}
		return r.Text
	}
	// As test/perf/deploy_verify.sh and the two acceptance scripts read it: each
	// component must be able to say "ok", so the level stands beside them.
	healthLevel := func() string {
		res, err := http.Get("http://" + cfg.MetricsAddr + "/health")
		if err != nil {
			return err.Error()
		}
		defer res.Body.Close()
		var h struct {
			EngineLevel string            `json:"engine_level"`
			Components  map[string]string `json:"components"`
		}
		_ = json.NewDecoder(res.Body).Decode(&h)
		if _, ok := h.Components["engine_level"]; ok {
			return "a component"
		}
		return h.EngineLevel
	}
	helperArgs := func() string { b, _ := os.ReadFile(argsFile); return string(b) }

	// What this app cannot run is refused by name, and nothing else starts.
	// The message offers only what this app runs, and says how to go back.
	for level, reason := range map[string]string{"bogus": `unknown engine level "bogus"`, "reads": `engine level "reads" does not work in the installed app`, "writes": `engine level "writes" does not work in the installed app`} {
		want := "error: " + reason + " (use fuse, shadow or direct); to go back: defaults delete com.juicemount.app engineLevel"
		if got := start(level); got != want {
			fail("start at %q = %q, want %q", level, got, want)
		}
	}
	if _, err := os.Stat(filepath.Join(control, servingDesiredLeaf)); !os.IsNotExist(err) {
		fail("a refused level changed the saved state: %v", err)
	}

	checkDirect := func(when string) volumeOwnerIntent {
		t.Helper()
		waitFor(when+": the helper starts", func() bool { return helperArgs() != "" })
		args := helperArgs()
		for _, want := range []string{"--jm-direct", "--no-bgjob", "--max-deletes=0", "--heartbeat=60s", "--fast-statfs"} {
			if !strings.Contains(args, want+"\n") {
				fail("%s: the helper runs without %s:\n%s", when, want, args)
			}
		}
		waitFor(when+": /health names the level", func() bool { return healthLevel() == "direct" })
		if b, _ := os.ReadFile(cfg.LogFile); !strings.Contains(string(b), `"msg":"engine level","level":"direct"`) {
			fail("%s: the log does not name the level", when)
		}
		if _, err := os.Stat(filepath.Join(root, "never")); !os.IsNotExist(err) {
			fail("%s: the FUSE path was touched: %v", when, err)
		}
		if b, err := os.ReadFile(filepath.Join(root, "other-calls")); err == nil && strings.Contains(string(b), "mount") {
			fail("%s: the app ran juicefs mount: %s", when, b)
		}
		intent, err := readOwnerIntent(appisolation.Scope{Root: control})
		if err != nil {
			fail("%s: owner intent: %v", when, err)
		}
		// The owner took the start as it does at every level: once, and done.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := servicecontrol.Call(ctx, filepath.Join(control, "o.sock"), servicecontrol.Request{Version: servicecontrol.ProtocolVersion,
			Build: version.Commit, Method: "inspect", Strings: []string{intent.Instance, intent.ConfigDigest}})
		var owner volumeOwnerReceipt
		if err != nil || res.Error != "" || json.Unmarshal([]byte(res.Text), &owner) != nil {
			fail("%s: the owner does not answer: %+v %v", when, res, err)
		}
		activated := false
		for _, op := range owner.Operations {
			activated = activated || op.ID == intent.MountID && op.State == "complete"
		}
		if !activated || owner.MountPath != "" {
			fail("%s: the owner was not activated, or has a mount: %+v", when, owner)
		}
		return intent
	}
	if got := start("direct"); strings.HasPrefix(got, "error: ") {
		fail("start at direct = %q", got)
	}
	first := checkDirect("first start")

	// The service crashes, and launchd starts it again with no app running.
	if err := os.Remove(argsFile); err != nil {
		t.Fatal(err)
	}
	_ = service1.Process.Kill()
	_ = service1.Wait()
	service1 = launch()
	waitFor("the service resumes", func() bool {
		r, err := call("recovery-status", time.Second)
		return err == nil && r.Text == "resumed"
	})
	if again := checkDirect("after a crash"); again != first {
		fail("recovery replaced a volume owner that was alive: %+v, %+v", first, again)
	}

	// The Mac restarts, and it is slow: the service and the owner are gone, their
	// sockets are still there, the first new owner fails and the next one takes
	// longer than the 5 seconds that once were the limit. The app asks too. The
	// volume comes back, and nobody starts another owner beside the slow one.
	pid, _ := os.ReadFile(filepath.Join(root, "owner-pid"))
	owner, err := strconv.Atoi(string(pid))
	if err != nil || owner < 2 {
		fail("the owner's process is not known: %q", pid)
	}
	if err := os.WriteFile(filepath.Join(root, "slow-owner"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(argsFile); err != nil {
		t.Fatal(err)
	}
	_ = service1.Process.Kill()
	_ = service1.Wait()
	_ = syscall.Kill(owner, syscall.SIGKILL)
	service1 = launch()
	waitFor("the service answers after the restart", ready)
	atDirect := cfg
	atDirect.EngineLevel = "direct"
	raw, err := json.Marshal(atDirect)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := call("start-automatic", 100*time.Second, string(raw)); err != nil || r.Error != "" || strings.HasPrefix(r.Text, "error:") && !strings.Contains(r.Text, "exited before ready") {
		fail("the app's start on a slow Mac: %+v %v", r, err)
	}
	waitFor("the volume is back after the restart", func() bool {
		r, err := call("is-running", time.Second)
		return err == nil && r.Int == 1
	})
	if b, _ := os.ReadFile(filepath.Join(root, "slow-owner")); len(b) != 2 {
		fail("%d owners were started, want the one that failed and the slow one", len(b))
	}
	if err := os.Remove(filepath.Join(root, "slow-owner")); err != nil {
		t.Fatal(err)
	}
	second := checkDirect("after a restart")
	if second == first {
		fail("the owner of before the restart is still selected")
	}
	first = second

	// Quit, then start at fuse again: a new owner with a mount of its own.
	if r, err := call("shutdown", 60*time.Second); err != nil || r.Int != 1 {
		fail("quit at direct: %+v %v", r, err)
	}
	if err := os.Remove(argsFile); err != nil {
		t.Fatal(err)
	}
	// The mount itself needs macFUSE, which a test machine does not have. The
	// start must get as far as that: a new owner, admitted, asked to mount.
	if got := start(""); strings.HasPrefix(got, "error: ") && !strings.Contains(got, "selected original FUSE activation: ") {
		fail("back to fuse = %q", got)
	}
	if next, err := readOwnerIntent(appisolation.Scope{Root: control}); err != nil || next == first {
		fail("back at fuse, the owner is still the one of direct: %+v %v", next, err)
	}
	if b, _ := os.ReadFile(cfg.LogFile); !strings.Contains(string(b), `"msg":"engine level","level":"fuse"`) {
		fail("the log does not name fuse")
	}
	if args := helperArgs(); args != "" {
		fail("a helper runs at fuse: %s", args)
	}
	if r, err := call("shutdown", 60*time.Second); err != nil || r.Int != 1 {
		fail("quit at fuse: %+v %v", r, err)
	}
	_ = os.RemoveAll(filepath.Join(root, "never")) // the fuse start may have made it
	if got := start("direct"); strings.HasPrefix(got, "error: ") {
		fail("direct again after fuse = %q", got)
	}
	checkDirect("direct after fuse")
	if r, err := call("shutdown", 60*time.Second); err != nil || r.Int != 1 {
		fail("last quit: %+v %v", r, err)
	}
}
