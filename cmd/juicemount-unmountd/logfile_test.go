package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var logLine = []byte("registered by uid=501; forcing op=a fsid=1:2\n") // 46 bytes

func TestLogFileStaysBoundedAcrossRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "Logs", "unmountd.log")
	l, err := openBoundedLog(path, os.Getuid(), 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		l.Write(logLine)
	}
	l.Close()
	for _, p := range []string{path, path + ".1"} {
		b, err := os.ReadFile(p)
		if err != nil || len(b) == 0 || len(b) > 100 || !bytes.HasSuffix(b, logLine) {
			t.Fatalf("%s: %d bytes, %v", p, len(b), err)
		}
		if fi, _ := os.Stat(p); fi.Mode().Perm() != 0o644 {
			t.Fatalf("%s: mode %v, want readable 0644", p, fi.Mode().Perm())
		}
	}
	// A file already past the bound is rotated at launch, not appended to.
	if l, err = openBoundedLog(path, os.Getuid(), 10); err != nil || l.size != 0 {
		t.Fatalf("oversized log not rotated at open: %v", err)
	}
	l.Close()

	// ".1" is a folder: rotation fails, the file is detached, not grown.
	os.Remove(path + ".1")
	os.MkdirAll(filepath.Join(path+".1", "x"), 0o755)
	l, _ = openBoundedLog(path, os.Getuid(), 100)
	var stderr bytes.Buffer
	tee := teeWriter{failingWriter{}, l, &stderr}
	for i := 0; i < 5; i++ {
		tee.Write(logLine)
	}
	l.Close()
	if fi, _ := os.Stat(path); fi.Size() > 100 || stderr.Len() != 5*len(logLine) {
		t.Fatalf("after failed rotation: file %d bytes, stderr %d", fi.Size(), stderr.Len())
	}
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("EPIPE") }

func TestLogFileRefusesPlantedPaths(t *testing.T) {
	uid := os.Getuid()
	dir := t.TempDir()
	victim, owned := filepath.Join(dir, "victim"), filepath.Join(dir, "owned")
	os.WriteFile(victim, nil, 0o600)
	os.Mkdir(owned, 0o755)
	for name, plant := range map[string]func(d, l string){
		"symlink file":   func(d, l string) { os.Symlink(victim, l) },
		"hard link":      func(d, l string) { os.Link(victim, l) },
		"shared folder":  func(d, l string) { os.Chmod(d, 0o777) },
		"symlink folder": func(d, l string) { os.Remove(d); os.Symlink(owned, d) },
		"other owner":    func(d, l string) {},
	} {
		d := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		os.Mkdir(d, 0o755)
		plant(d, filepath.Join(d, "l"))
		owner := uid + map[bool]int{true: 1}[name == "other owner"]
		if l, err := openBoundedLog(filepath.Join(d, "l"), owner, 1<<10); err == nil {
			l.Close()
			t.Fatalf("%s: log opened", name)
		}
	}
	if b, _ := os.ReadFile(victim); len(b) != 0 || fileExists(filepath.Join(owned, "l")) {
		t.Fatal("written through a planted path")
	}
}

func TestRunFallsBackToStderrWhenLogRefused(t *testing.T) {
	dir, out := t.TempDir(), bytes.Buffer{} // dir: owned by the test user, not uid 0
	run([]string{"-root", filepath.Join(dir, "r", "unmountd"), "-log", filepath.Join(dir, "unmountd.log")}, 0, &out)
	if os.Getuid() != 0 && !strings.Contains(out.String(), "unavailable, stderr only") {
		t.Fatalf("no fallback line: %q", out.String())
	}
}
