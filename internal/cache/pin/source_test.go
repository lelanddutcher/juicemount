package pin

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

type recordingSource struct {
	PinSource
	opened []string
}

func (r *recordingSource) OpenPin(ctx context.Context, rel string) (PinFile, error) {
	r.opened = append(r.opened, rel)
	return r.PinSource.OpenPin(ctx, rel)
}

// Without a mount (engine level direct) the mount path is empty. A pin must
// then read through the source that was set, and end Ready.
func TestPinWithoutMountReadsThroughSource(t *testing.T) {
	s, p, path := pinnedFixture(t, "clip.mov", []byte("some frames"))
	src := &recordingSource{PinSource: mountSource{p.fusePath}}
	p.fusePath = ""
	p.SetSource(src)
	if err := claimAndPrefetch(t, s, p, path); err != nil {
		t.Fatal(err)
	}
	if e := pinEntry(t, s, path); e.Status != StatusReady {
		t.Fatalf("pin without a mount: %+v", e)
	}
	if len(src.opened) != 1 || src.opened[0] != "clip.mov" {
		t.Fatalf("opened %q", src.opened)
	}
}

// Through a mount, a pin counts only for the exact file it was asked for:
// inode, size and time, and the name must still lead to it.
func TestMountPinSourceChecksFile(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "clip.mov")
	if err := os.WriteFile(path, []byte("frames"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := mountSource{root}.OpenPin(context.Background(), "clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	want := ExpectedFile{Inode: info.Sys().(*syscall.Stat_t).Ino, Size: info.Size(), MtimeNS: info.ModTime().UnixNano()}
	if !f.Matches(want) || !f.NameCurrent() {
		t.Fatal("the file itself does not match")
	}
	for name, change := range map[string]func(*ExpectedFile){
		"inode": func(w *ExpectedFile) { w.Inode++ },
		"size":  func(w *ExpectedFile) { w.Size++ },
		"time":  func(w *ExpectedFile) { w.MtimeNS++ },
	} {
		w := want
		change(&w)
		if f.Matches(w) {
			t.Errorf("a file with another %s matches", name)
		}
	}
	// A teammate replaces the file under the same name.
	if err := os.WriteFile(path+".new", []byte("FRAMES"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
	if f.NameCurrent() {
		t.Error("the name leads to another file and still counts as current")
	}
}

type otherFileSource struct{ PinSource }
type otherFile struct{ PinFile }

func (s otherFileSource) OpenPin(ctx context.Context, rel string) (PinFile, error) {
	f, err := s.PinSource.OpenPin(ctx, rel)
	return otherFile{f}, err
}
func (otherFile) Matches(ExpectedFile) bool { return false }

// A file that is not the pinned one is not downloaded at all.
func TestPinOfOtherFileDownloadsNothing(t *testing.T) {
	s, p, path := pinnedFixture(t, "clip.mov", []byte("some frames"))
	p.SetSource(otherFileSource{mountSource{p.fusePath}})
	filler := &fakePinner{size: 11, steps: 1}
	p.SetBlockPinner(filler)
	if err := claimAndPrefetch(t, s, p, path); err == nil {
		t.Fatal("the pin of another file succeeded")
	}
	if len(filler.started) != 0 || pinEntry(t, s, path).Status == StatusReady {
		t.Fatalf("downloads started: %v, entry %+v", filler.started, pinEntry(t, s, path))
	}
}

// A mount that follows an engine helper reports its own counters.
func TestMountAfterHelperDropsHelperCounters(t *testing.T) {
	blockCache.mu.Lock()
	addr, source := blockCache.addr, blockCache.source
	blockCache.mu.Unlock()
	t.Cleanup(func() {
		SetBlockCacheMetricsAddr(addr)
		if source != nil {
			SetBlockCacheMetricsSource(source)
		}
	})
	calls := 0
	SetBlockCacheMetricsSource(func() ([]byte, bool) { calls++; return []byte("juicefs_blockcache_bytes 4096\n"), true })
	if n, ok := BlockCacheBytes(); !ok || n != 4096 || calls != 1 {
		t.Fatalf("with a helper: %d %v after %d calls", n, ok, calls)
	}
	for _, addr := range []string{"127.0.0.1:1", ""} { // a mount that does not answer; then none
		SetBlockCacheMetricsAddr(addr)
		if n, ok := BlockCacheBytes(); ok || calls != 1 {
			t.Fatalf("after the helper, address %q: %d %v, helper asked %d times", addr, n, ok, calls)
		}
	}
}
