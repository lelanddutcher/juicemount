package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
)

const idleSpool = `{"enabled":true,"pending_files":0,"pending_symlinks":0,"pending_folders":0,"pending_bytes":0,"in_progress":0,"stalled_files":0,"replacement_conflicts":0,"replacement_waiting":0,"failed_files":0,"declined_files":0}`

type fakeService struct {
	replies map[string]servicecontrol.Response
	errs    map[string]error
	calls   []string
	spool   string
	status  int
	mount   error
	out     bytes.Buffer
}

func (f *fakeService) cli() *serviceCLI {
	return &serviceCLI{
		call: func(m string, _ time.Duration) (servicecontrol.Response, error) {
			f.calls = append(f.calls, m)
			return f.replies[m], f.errs[m]
		},
		spool:   func() (spoolState, error) { return parseSpool([]byte(f.spool), f.status) },
		health:  func() (string, error) { return "healthy", nil },
		mounted: func(string) error { return f.mount }, out: &f.out, err: &f.out,
	}
}

func service(running int) *fakeService {
	return &fakeService{spool: idleSpool, status: 200, errs: map[string]error{}, replies: map[string]servicecontrol.Response{
		"is-running": {Int: running}, "shutdown": {Int: 1}, "start-saved": {Text: "127.0.0.1:11049"}, "recovery-status": {Text: "held-no-confirmed-intent"}}}
}

func TestRestartRefusesUnlessSavesAreProvenFinished(t *testing.T) {
	cases := map[string]func(*fakeService){
		"http error": func(f *fakeService) { f.status = 503 }, "not json": func(f *fakeService) { f.spool = "x" },
		"empty": func(f *fakeService) { f.spool = "{}" }, "null": func(f *fakeService) { f.spool = "null" },
		"disabled":     func(f *fakeService) { f.spool = strings.Replace(idleSpool, `"enabled":true`, `"enabled":false`, 1) },
		"queue error":  func(f *fakeService) { f.spool = strings.Replace(idleSpool, `{`, `{"error":"db",`, 1) },
		"failed save":  func(f *fakeService) { f.spool = strings.Replace(idleSpool, `"failed_files":0`, `"failed_files":1`, 1) },
		"no status":    func(f *fakeService) { f.errs["is-running"] = errors.New("timeout") },
		"mount absent": func(f *fakeService) { f.mount = errors.New("absent") },
	}
	for _, field := range []string{"pending_files", "pending_symlinks", "pending_folders", "pending_bytes", "in_progress", "stalled_files", "replacement_conflicts", "replacement_waiting", "declined_files"} {
		cases[field] = func(f *fakeService) { f.spool = strings.Replace(idleSpool, `"`+field+`":0`, `"`+field+`":1`, 1) }
		cases[field+" missing"] = func(f *fakeService) { f.spool = strings.Replace(idleSpool, `"`+field+`":0`, `"x_`+field+`":0`, 1) }
		cases[field+" null"] = func(f *fakeService) { f.spool = strings.Replace(idleSpool, `"`+field+`":0`, `"`+field+`":null`, 1) }
	}
	for name, change := range cases {
		f := service(1)
		change(f)
		if code := f.cli().run("restart", []string{"-require-mount", "/cache"}); code != 1 {
			t.Errorf("%s: exit %d", name, code)
		}
		for _, m := range f.calls {
			if m != "is-running" {
				t.Errorf("%s: sent %s", name, m)
			}
		}
	}
}

func TestRestartOrderAndIncompleteStop(t *testing.T) {
	f := service(1)
	f.spool = strings.Replace(idleSpool, `"failed_files":0`, `"failed_files":1`, 1)
	if code := f.cli().run("restart", []string{"-expect-failed", "1"}); code != 0 || !reflect.DeepEqual(f.calls, []string{"is-running", "start-saved-check", "shutdown", "start-saved"}) {
		t.Fatalf("exit %d calls %v: %s", code, f.calls, f.out.String())
	}
	f = service(1)
	if code := f.cli().run("restart", []string{"-expect-failed", "1"}); code != 1 || len(f.calls) != 1 {
		t.Fatal("a wrong expected count was accepted")
	}
	for _, broken := range []func(*fakeService){
		func(f *fakeService) { f.replies["shutdown"] = servicecontrol.Response{} },
		func(f *fakeService) { f.errs["shutdown"] = errors.New("reply lost") },
		func(f *fakeService) { f.replies["shutdown"] = servicecontrol.Response{Int: 1, Error: "busy"} },
	} {
		f = service(1)
		broken(f)
		if code := f.cli().run("restart", nil); code != 1 || slices.Contains(f.calls, "start-saved") {
			t.Fatalf("start followed an unproven stop: %d %v", code, f.calls)
		}
	}
	f = service(0)
	if code := f.cli().run("restart", nil); code != 0 || !reflect.DeepEqual(f.calls, []string{"is-running", "start-saved"}) {
		t.Fatalf("restart while down: %d %v", code, f.calls)
	}
}

func TestRestartAsksBeforeItStops(t *testing.T) {
	// An older service, or a helper that is not approved.
	f := service(1)
	f.replies["start-saved-check"] = servicecontrol.Response{Error: "invalid serving service operation or arguments"}
	if code := f.cli().run("restart", nil); code != 1 || !reflect.DeepEqual(f.calls, []string{"is-running", "start-saved-check"}) {
		t.Fatalf("stopped a volume that could not be started again: %d %v", code, f.calls)
	}
}

func TestStart(t *testing.T) {
	f := service(1)
	if code := f.cli().run("start", nil); code != 0 || len(f.calls) != 1 {
		t.Fatal("start touched a running volume")
	}
	f = service(0)
	f.mount = errors.New("absent")
	if code := f.cli().run("start", []string{"-require-mount", "/cache"}); code != 1 || len(f.calls) != 0 {
		t.Fatal("start ignored the missing mount")
	}
	for _, reply := range []servicecontrol.Response{{Error: "invalid serving service operation or arguments"}, {Text: "started_offline: unreachable"}} {
		f = service(0)
		f.replies["start-saved"] = reply
		if code := f.cli().run("start", nil); code != 1 {
			t.Fatalf("reported success for %+v", reply)
		}
	}
	f = service(0)
	f.errs["start-saved"] = errors.New("reply lost")
	if code := f.cli().run("start", nil); code != 1 || len(f.calls) != 2 || !strings.Contains(f.out.String(), "unknown") {
		t.Fatalf("lost reply was retried or hidden: %v %s", f.calls, f.out.String())
	}
	if code := service(0).cli().run("start", []string{"extra"}); code != 2 {
		t.Fatal("extra argument accepted")
	}
}

func TestStatusNeverChangesAnything(t *testing.T) {
	for running, want := range map[int]int{0: 1, 1: 0} {
		f := service(running)
		if code := f.cli().run("status", nil); code != want {
			t.Fatalf("running=%d exit %d", running, code)
		}
		for _, m := range f.calls {
			if m != "is-running" && m != "recovery-status" {
				t.Fatalf("status sent %s", m)
			}
		}
	}
}

func TestRequireMountPoint(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(dir, "link")
	if err := os.Symlink("/dev", link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, link, filepath.Join(dir, "missing"), "relative"} {
		if requireMountPoint(path) == nil {
			t.Errorf("%s accepted as a mount point", path)
		}
	}
	if err := requireMountPoint("/dev"); err != nil {
		t.Errorf("/dev: %v", err)
	}
}
