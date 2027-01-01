package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLogFileStaysBoundedAcrossRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "Logs", "unmountd.log")
	l, err := openBoundedLog(path, os.Getuid(), 100)
	if err != nil {
		t.Fatal(err)
	}
	line := []byte("registered by process 42; forcing fsid 1:2\n") // 43 bytes
	for i := 0; i < 20; i++ {
		if _, err := l.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	for _, p := range []string{path, path + ".1"} {
		b, err := os.ReadFile(p)
		if err != nil || len(b) == 0 || len(b) > 100 || !bytes.HasSuffix(b, line) {
			t.Fatalf("%s: %d bytes, %v", p, len(b), err)
		}
		if fi, _ := os.Stat(p); fi.Mode().Perm() != 0o644 {
			t.Fatalf("%s: mode %v, want readable 0644", p, fi.Mode().Perm())
		}
	}
	if _, err := os.Stat(path + ".2"); !os.IsNotExist(err) {
		t.Fatal("more than one predecessor kept")
	}
	// A file already past the bound is rotated at launch, not appended to.
	if l, err = openBoundedLog(path, os.Getuid(), 10); err != nil || l.size != 0 {
		t.Fatalf("oversized log not rotated at open: %v", err)
	}
	l.Close()
}

func TestLogFileRefusesPlantedPaths(t *testing.T) {
	uid := os.Getuid()
	dir := t.TempDir()
	victim := filepath.Join(dir, "victim")
	if err := os.WriteFile(victim, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(string) string{
		"symlink": func(d string) string { p := filepath.Join(d, "l"); os.Symlink(victim, p); return p },
		"hard link": func(d string) string {
			p := filepath.Join(d, "l")
			os.Link(victim, p)
			return p
		},
		"shared folder": func(d string) string { os.Chmod(d, 0o777); return filepath.Join(d, "l") },
	}
	for name, plant := range cases {
		d := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if l, err := openBoundedLog(plant(d), uid, 1<<10); err == nil {
			l.Close()
			t.Fatalf("%s: log opened", name)
		}
	}
	if _, err := openBoundedLog(filepath.Join(dir, "x", "l"), uid+1, 1<<10); err == nil {
		t.Fatal("folder of another owner accepted")
	}
	if b, _ := os.ReadFile(victim); len(b) != 0 {
		t.Fatal("victim written through a planted path")
	}
}

func TestRunFallsBackToStderrWhenLogRefused(t *testing.T) {
	dir := t.TempDir() // owned by the test user, not uid 0
	var out bytes.Buffer
	run([]string{"-root", filepath.Join(dir, "r", "unmountd"), "-log", filepath.Join(dir, "unmountd.log")}, 0, &out)
	if os.Getuid() != 0 && !strings.Contains(out.String(), "unavailable, stderr only") {
		t.Fatalf("no fallback line: %q", out.String())
	}
}
