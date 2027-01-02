package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// The HTTP control plane exists only while the volume is being served, so
// these commands use the background service's own socket. No request carries a
// credential, and none is retried: after a lost reply the outcome is unknown.
type serviceCLI struct {
	call     func(method string, timeout time.Duration) (servicecontrol.Response, error)
	spool    func() (spoolState, error)
	health   func() (string, error)
	mounted  func(string) error
	out, err io.Writer
}

func newServiceCLI(c *client) *serviceCLI {
	return &serviceCLI{
		call: func(method string, timeout time.Duration) (servicecontrol.Response, error) {
			path, err := servicecontrol.SocketPath()
			if err != nil {
				return servicecontrol.Response{}, fmt.Errorf("%w: %w", servicecontrol.ErrNotSent, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			return servicecontrol.Call(ctx, path, servicecontrol.Request{Version: servicecontrol.ProtocolVersion, Build: version.Commit, Method: method})
		},
		spool: func() (spoolState, error) {
			data, status, err := c.do("GET", "/spool", "")
			if err != nil {
				return spoolState{}, err
			}
			return parseSpool(data, status)
		},
		health: func() (string, error) {
			data, _, err := c.do("GET", "/health", "")
			if err != nil {
				return "", err
			}
			var h struct {
				Healthy *bool  `json:"healthy"`
				Reason  string `json:"reason"`
			}
			if err := json.Unmarshal(data, &h); err != nil || h.Healthy == nil {
				return "", errors.New("unreadable /health response")
			}
			if *h.Healthy {
				return "healthy", nil
			}
			return strings.TrimSpace("not healthy " + h.Reason), nil
		},
		mounted: requireMountPoint, out: os.Stdout, err: os.Stderr,
	}
}

// spoolState is what decides whether stopping is safe. A field the server did
// not send is an unknown, never a zero.
type spoolState struct{ unfinished, failed int64 }

func parseSpool(data []byte, status int) (spoolState, error) {
	if status != http.StatusOK {
		return spoolState{}, fmt.Errorf("/spool answered HTTP %d", status)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return spoolState{}, errors.New("unreadable /spool response")
	}
	var enabled bool
	if err := json.Unmarshal(raw["enabled"], &enabled); err != nil || !enabled {
		return spoolState{}, errors.New("the save queue is off or did not report its state")
	}
	var message string
	if value, ok := raw["error"]; ok && (json.Unmarshal(value, &message) != nil || message != "") {
		return spoolState{}, errors.New("the save queue reports an error")
	}
	var s spoolState
	sum := func(total *int64, names ...string) error {
		for _, name := range names {
			var n *int64
			if json.Unmarshal(raw[name], &n) != nil || n == nil || *n < 0 {
				return fmt.Errorf("/spool did not report %s", name)
			}
			*total += *n
		}
		return nil
	}
	if err := sum(&s.unfinished, "pending_files", "pending_symlinks", "pending_folders", "pending_bytes", "in_progress", "stalled_files", "replacement_conflicts", "replacement_waiting"); err != nil {
		return spoolState{}, err
	}
	return s, sum(&s.failed, "failed_files", "declined_files")
}

// requireMountPoint proves that a volume is mounted exactly at dir, so a
// start cannot write a cache into the empty folder beneath it.
func requireMountPoint(dir string) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("-require-mount needs an absolute path, not %q", dir)
	}
	self, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	parent, err := os.Stat(filepath.Dir(filepath.Clean(dir)))
	if err != nil {
		return err
	}
	a, okA := self.Sys().(*syscall.Stat_t)
	b, okB := parent.Sys().(*syscall.Stat_t)
	if !self.IsDir() || !okA || !okB || a.Dev == b.Dev {
		return fmt.Errorf("no volume is mounted at %s", dir)
	}
	return nil
}

func (s *serviceCLI) fail(format string, args ...any) int {
	fmt.Fprintf(s.err, "jmctl: "+format+"\n", args...)
	return 1
}

func (s *serviceCLI) ask(method string, timeout time.Duration) (servicecontrol.Response, error) {
	r, err := s.call(method, timeout)
	if err != nil {
		if errors.Is(err, servicecontrol.ErrNotSent) {
			return r, fmt.Errorf("the background service is not reachable; nothing was sent: %w", err)
		}
		return r, fmt.Errorf("no reply to %q, so its outcome is unknown; run jmctl status: %w", method, err)
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	return r, nil
}

func (s *serviceCLI) run(cmd string, args []string) int {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(s.err)
	require := fs.String("require-mount", "", "refuse unless a volume is mounted at this directory")
	expectFailed := int64(0)
	if cmd == "restart" {
		fs.Int64Var(&expectFailed, "expect-failed", 0, "exact number of failed saves already known")
	}
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || expectFailed < 0 {
		fmt.Fprintf(s.err, "jmctl: invalid arguments for %s\n", cmd)
		return 2
	}
	if cmd == "status" {
		return s.status(*require)
	}
	if *require != "" {
		if err := s.mounted(*require); err != nil {
			return s.fail("%s refused, nothing changed: %v", cmd, err)
		}
	}
	running, err := s.ask("is-running", 5*time.Second)
	if err != nil {
		return s.fail("%s refused, nothing changed: %v", cmd, err)
	}
	if cmd == "start" && running.Int != 0 {
		fmt.Fprintln(s.out, "already running")
		return 0
	}
	if cmd == "restart" && running.Int != 0 {
		queue, err := s.spool()
		if err != nil {
			return s.fail("restart refused, nothing changed: cannot tell whether saves are finished: %v", err)
		}
		if queue.unfinished != 0 {
			return s.fail("restart refused, nothing changed: saves are still unfinished")
		}
		if queue.failed != expectFailed {
			return s.fail("restart refused, nothing changed: %d failed saves, expected %d", queue.failed, expectFailed)
		}
		// Last check before anything stops: would the start be admitted? An
		// older service does not know this method and is refused here too.
		if _, err := s.ask("start-saved-check", 30*time.Second); err != nil {
			return s.fail("restart refused, nothing changed: %v", err)
		}
		stopped, err := s.ask("shutdown", 4*time.Minute)
		if err != nil {
			return s.fail("stop: %v", err)
		}
		if stopped.Int != 1 {
			reason := "no reason given"
			if r, err := s.ask("shutdown-outcome", 5*time.Second); err == nil && r.Text != "" {
				reason = r.Text
			}
			return s.fail("stop is incomplete, so start was not sent: %s", reason)
		}
		fmt.Fprintln(s.out, "stopped")
	}
	started, err := s.ask("start-saved", 4*time.Minute)
	if err != nil {
		return s.fail("start: %v", err)
	}
	fmt.Fprintf(s.out, "started: %s\n", started.Text)
	if strings.HasPrefix(started.Text, "started_offline") {
		return s.fail("the volume started offline")
	}
	return 0
}

// status exits 0 only when the volume is healthy and every check passed.
func (s *serviceCLI) status(require string) int {
	code := 0
	line := func(name, value string, ok bool) {
		fmt.Fprintf(s.out, "%-9s %s\n", name+":", value)
		if !ok {
			code = 1
		}
	}
	running, err := s.ask("is-running", 5*time.Second)
	if err != nil {
		line("service", err.Error(), false)
	} else {
		line("service", "ready", true)
		if running.Int != 0 {
			line("volume", "running", true)
		} else {
			line("volume", "not running", false)
			if r, err := s.ask("recovery-status", 5*time.Second); err == nil {
				line("recovery", r.Text, true)
			}
		}
	}
	if err != nil || running.Int != 0 {
		if h, err := s.health(); err != nil {
			line("health", err.Error(), false)
		} else {
			line("health", h, h == "healthy")
		}
		if q, err := s.spool(); err != nil {
			line("saves", "unknown: "+err.Error(), false)
		} else if q.unfinished != 0 {
			line("saves", "unfinished", false)
		} else {
			line("saves", fmt.Sprintf("none waiting, %d failed", q.failed), true)
		}
	}
	if require != "" {
		if err := s.mounted(require); err != nil {
			line("mount", err.Error(), false)
		} else {
			line("mount", require, true)
		}
	}
	return code
}
