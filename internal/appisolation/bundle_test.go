package appisolation

import (
	"errors"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"testing"
)

const plistHead = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>CFBundleName</key><string>JuiceMount</string>`
const plistTail = `</dict></plist>`

// bundleExecutable lays out Contents/Info.plist and points the executable
// lookup at Contents/MacOS/juicemount-service.
func bundleExecutable(t *testing.T, plist *string) {
	t.Helper()
	contents := filepath.Join(t.TempDir(), "JuiceMount.app", "Contents")
	if err := os.MkdirAll(filepath.Join(contents, "MacOS"), 0755); err != nil {
		t.Fatal(err)
	}
	if plist != nil {
		if err := os.WriteFile(filepath.Join(contents, "Info.plist"), []byte(*plist), 0644); err != nil {
			t.Fatal(err)
		}
	}
	exe := filepath.Join(contents, "MacOS", "juicemount-service")
	if err := os.WriteFile(exe, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	old := executablePath
	executablePath = func() (string, error) { return exe, nil }
	t.Cleanup(func() { executablePath = old })
}

func plistWith(extra string) *string {
	s := plistHead + extra + plistTail
	return &s
}

// validIsolationRoot is a private root that passes the full Current check.
// It sits directly under the account home because the environment guard
// refuses temporary storage.
func validIsolationRoot(t *testing.T) string {
	t.Helper()
	account, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", account.HomeDir)
	root, err := os.MkdirTemp(account.HomeDir, "jm-i-")
	if err != nil {
		t.Skipf("cannot create an isolation root under the account home: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "tmp"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, Marker), []byte(markerBody), 0600); err != nil {
		t.Fatal(err)
	}
	return root
}

func clearIsolationEnv(t *testing.T) {
	t.Helper()
	unsetIsolationEnv(t, "JM_APP_ISOLATION")
	unsetIsolationEnv(t, "JM_APP_ISOLATION_ROOT")
}

func TestBundleWithoutKeyRunsWithoutIsolation(t *testing.T) {
	clearIsolationEnv(t)
	for name, plist := range map[string]*string{
		"no key":      plistWith(""),
		"explicit no": plistWith(`<key>JMRequireIsolation</key><false/>`),
		"no plist":    nil,
	} {
		bundleExecutable(t, plist)
		for fn, current := range map[string]func() (Scope, bool, error){"Current": Current, "CurrentControl": CurrentControl} {
			if _, active, err := current(); err != nil || active {
				t.Fatalf("%s/%s: want allowed without isolation, got active=%v err=%v", name, fn, active, err)
			}
		}
	}
}

func TestRequiredBundleRefusesMissingOrBadIsolation(t *testing.T) {
	bundleExecutable(t, plistWith(`<key>JMRequireIsolation</key><true/>`))
	clearIsolationEnv(t)
	for fn, current := range map[string]func() (Scope, bool, error){"Current": Current, "CurrentControl": CurrentControl} {
		if _, active, err := current(); err == nil || active || !strings.Contains(err.Error(), "JMRequireIsolation") {
			t.Fatalf("%s: required bundle with no isolation env: active=%v err=%v", fn, active, err)
		}
	}
	for name, env := range map[string]map[string]string{
		"flag only":  {"JM_APP_ISOLATION": "1"},
		"root only":  {"JM_APP_ISOLATION_ROOT": "/nonexistent/root"},
		"flag is 0":  {"JM_APP_ISOLATION": "0", "JM_APP_ISOLATION_ROOT": "/nonexistent/root"},
		"bad root":   {"JM_APP_ISOLATION": "1", "JM_APP_ISOLATION_ROOT": "/nonexistent/root"},
		"empty root": {"JM_APP_ISOLATION": "1", "JM_APP_ISOLATION_ROOT": ""},
	} {
		clearIsolationEnv(t)
		for k, v := range env {
			t.Setenv(k, v)
		}
		if _, active, err := Current(); err == nil || active {
			t.Fatalf("%s: accepted: active=%v err=%v", name, active, err)
		}
	}
}

func TestRequiredBundleAllowsValidIsolation(t *testing.T) {
	bundleExecutable(t, plistWith(`<key>JMRequireIsolation</key><true/>`))
	root := validIsolationRoot(t)
	setIsolationEnv(t, root)
	if scope, active, err := Current(); err != nil || !active || scope.Root != root {
		t.Fatalf("valid isolation refused: %+v %v %v", scope, active, err)
	}
	if scope, active, err := CurrentControl(); err != nil || !active || scope.Root != root {
		t.Fatalf("valid control isolation refused: %+v %v %v", scope, active, err)
	}
}

func TestMalformedOrUnexpectedRequirementIsRefused(t *testing.T) {
	clearIsolationEnv(t)
	for name, plist := range map[string]string{
		"truncated":       plistHead + `<key>JMRequireIsolation</key><tr`,
		"binary":          "bplist00JMRequireIsolation",
		"string value":    plistHead + `<key>JMRequireIsolation</key><string>false</string>` + plistTail,
		"integer zero":    plistHead + `<key>JMRequireIsolation</key><integer>0</integer>` + plistTail,
		"nested key":      plistHead + `<key>x</key><dict><key>JMRequireIsolation</key><false/></dict>` + plistTail,
		"no value":        plistHead + `<key>JMRequireIsolation</key>` + plistTail,
		"later true":      plistHead + `<key>JMRequireIsolation</key><false/><key>JMRequireIsolation</key><true/>` + plistTail,
		"unquoted junk":   "<plist><dict><key>JMRequireIsolation</key><false/></dic",
		"duplicate false": plistHead + `<key>JMRequireIsolation</key><false/><key>JMRequireIsolation</key><false/>` + plistTail,
		"top-level array": `<plist><array><key>JMRequireIsolation</key><false/></array></plist>`,
		"false with body": plistHead + `<key>JMRequireIsolation</key><false>true</false>` + plistTail,
		"text before":     plistHead + `<key>JMRequireIsolation</key>true<false/>` + plistTail,
		"two dicts":       `<plist><dict></dict><dict><key>JMRequireIsolation</key><false/></dict></plist>`,
	} {
		bundleExecutable(t, &plist)
		if _, active, err := Current(); err == nil || active {
			t.Fatalf("%s: accepted: active=%v err=%v", name, active, err)
		}
	}
}

func TestUnreadablePlistFailsClosed(t *testing.T) {
	clearIsolationEnv(t)
	bundleExecutable(t, nil)
	// Info.plist is a directory: present but unreadable.
	if err := os.Mkdir(filepath.Join(filepath.Dir(mustExe(t)), "..", "Info.plist"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, active, err := Current(); err == nil || active {
		t.Fatalf("unreadable plist accepted: active=%v err=%v", active, err)
	}
}

func mustExe(t *testing.T) string {
	t.Helper()
	exe, err := executablePath()
	if err != nil {
		t.Fatal(err)
	}
	return exe
}

// A symlink outside the bundle (os.Executable on macOS reports the path the
// process was started through) must not hide the bundle's plist.
func TestSymlinkedExecutableStillSeesBundlePlist(t *testing.T) {
	clearIsolationEnv(t)
	bundleExecutable(t, plistWith(`<key>JMRequireIsolation</key><true/>`))
	real := mustExe(t)
	link := filepath.Join(t.TempDir(), "juicemount-service")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("cannot symlink: %v", err)
	}
	old := executablePath
	executablePath = func() (string, error) { return link, nil }
	t.Cleanup(func() { executablePath = old })
	for fn, current := range map[string]func() (Scope, bool, error){"Current": Current, "CurrentControl": CurrentControl} {
		if _, active, err := current(); err == nil || active || !strings.Contains(err.Error(), "JMRequireIsolation") {
			t.Fatalf("%s: symlinked required bundle accepted: active=%v err=%v", fn, active, err)
		}
	}
}

func TestSymlinkResolutionFailureFailsClosed(t *testing.T) {
	clearIsolationEnv(t)
	bundleExecutable(t, plistWith(""))
	old := evalSymlinks
	evalSymlinks = func(string) (string, error) { return "", errors.New("boom") }
	t.Cleanup(func() { evalSymlinks = old })
	if _, active, err := Current(); err == nil || active {
		t.Fatalf("unresolvable executable accepted: active=%v err=%v", active, err)
	}
}

// The real cause must surface, not a misleading JMRequireIsolation message.
func TestBundleInspectionErrorIsReported(t *testing.T) {
	clearIsolationEnv(t)
	bundleExecutable(t, nil)
	if err := os.Mkdir(filepath.Join(filepath.Dir(mustExe(t)), "..", "Info.plist"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Current(); err == nil || !strings.Contains(err.Error(), "cannot read the app bundle Info.plist") {
		t.Fatalf("want the read error, got %v", err)
	}
	old := executablePath
	executablePath = func() (string, error) { return "", errors.New("no exe") }
	t.Cleanup(func() { executablePath = old })
	if _, _, err := CurrentControl(); err == nil || !strings.Contains(err.Error(), "cannot locate the app bundle") {
		t.Fatalf("want the locate error, got %v", err)
	}
}
