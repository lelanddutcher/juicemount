package derivatives

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestUnfinishedNamesCannotBeGuessed(t *testing.T) {
	a, b := unfinished("tmp", "manifest.json"), unfinished("tmp", "manifest.json")
	if a == b || len(a) != len(".tmp--manifest.json")+26 || !unfinishedName.MatchString(a) {
		t.Errorf("%s %s", a, b)
	}
	if n := unfinished("stage", "proxy.mp4"); !strings.HasPrefix(n, ".stage-") || filepath.Ext(n) != ".mp4" || !unfinishedName.MatchString(n) {
		t.Error(n)
	}
}

// What a killed farm left goes after a day. A file that is still being
// written, a folder, and a name that is not the farm's own stay.
func TestSweepUnfinished(t *testing.T) {
	p := t.TempDir()
	random := ".tmp-" + strings.Repeat("A", 26) + "-poster.jpg"
	left := []string{".tmp-65-8-poster.jpg", ".stage-60-5-proxy.mp4", random}
	stay := []string{"manifest.json", "poster.jpg", ".tmp-notes.txt", ".tmp-1-2-", ".DS_Store"}
	for _, n := range append(append([]string{}, left...), stay...) {
		if err := os.WriteFile(filepath.Join(p, n), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	stay = append(stay, ".tmp-1-3-a folder")
	if err := os.MkdirAll(filepath.Join(p, ".tmp-1-3-a folder", "inner"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("poster.jpg", filepath.Join(p, ".tmp-1-4-link.jpg")); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	names := func() string {
		es, _ := os.ReadDir(p)
		var out []string
		for _, e := range es {
			out = append(out, e.Name())
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}
	all := names()
	SweepUnfinished(d)
	sweepUnfinished(int(d.Fd()), time.Now().Add(unfinishedAge-time.Minute))
	if got := names(); got != all {
		t.Errorf("a file that can be in use was removed:\n%s\n%s", all, got)
	}
	sweepUnfinished(int(d.Fd()), time.Now().Add(unfinishedAge+time.Minute))
	sort.Strings(stay)
	if got := names(); got != strings.Join(stay, " ") {
		t.Errorf("left: %s", got)
	}
}
