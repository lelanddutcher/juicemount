package pin

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

// proverProvider answers the guard's questions about paths.
type proverProvider struct {
	*guardProvider
	fresh  map[string]bool // proven with today's folder dates
	answer map[string]PathAnswer
	asked  []string
}

func (p *proverProvider) PathOutdated(e Entry) bool { return !p.fresh[e.Path] }

func (p *proverProvider) ProvePaths(_ context.Context, entries []Entry) []PathAnswer {
	out := make([]PathAnswer, len(entries))
	for i, e := range entries {
		p.asked = append(p.asked, e.Path)
		out[i] = PathProven
		if a, ok := p.answer[e.Path]; ok {
			out[i] = a
		}
		p.fresh[e.Path] = out[i] == PathProven
	}
	return out
}

func readyFiles(t *testing.T, n int) (*Store, *Prefetcher, *proverProvider, []string) {
	t.Helper()
	s, p, first := pinnedFixture(t, "clip.mov", []byte("bytes"))
	pp := &proverProvider{guardProvider: &guardProvider{testOwnedPinProvider: p.provider.(*testOwnedPinProvider), inode: 4242},
		fresh: map[string]bool{}, answer: map[string]PathAnswer{}}
	p.provider = pp
	if _, err := s.Unpin(first); err != nil {
		t.Fatal(err)
	}
	var paths []string
	for i := range n {
		path := fmt.Sprintf("/Volumes/zpool/f/%05d.mov", i)
		if _, err := s.db.Exec(`INSERT INTO pinned_files(path,size,status,pinned_at,pin_root,pin_generation,authority,pin_inode) VALUES(?,5,?,1,'/Volumes/zpool/f',?,X'01',?)`,
			path, int(StatusReady), fmt.Sprintf("g%d", i), 5000+i); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	return s, p, pp, paths
}

// A folder that changes all the time makes every pin in it outdated again
// after each pass. Each pin still gets its turn, and a pass has a bound.
func TestProvePathsTakesTurns(t *testing.T) {
	s, p, pp, paths := readyFiles(t, 2*pathProofBatch+500)
	seen := map[string]int{}
	for pass := range 3 {
		pp.asked = nil
		p.provePaths(context.Background())
		if len(pp.asked) != pathProofBatch {
			t.Fatalf("pass %d asked about %d pins", pass, len(pp.asked))
		}
		for _, path := range pp.asked {
			seen[path]++
		}
		clear(pp.fresh) // the folder changed again
	}
	for _, path := range paths {
		if seen[path] == 0 {
			t.Fatalf("%s waited for more than 3 passes", path)
		}
	}
	// The pin where the last pass ended can go: the turn goes on after it.
	if _, err := s.Unpin(p.pathCursor); err != nil {
		t.Fatal(err)
	}
	next := paths[slices.Index(paths, p.pathCursor)+1]
	pp.asked = nil
	if p.provePaths(context.Background()); pp.asked[0] != next {
		t.Fatalf("went on with %s, not %s", pp.asked[0], next)
	}
}

// Only the server's own refusal sends a pin back to the workers. Its blocks
// stay pinned in juicefs meanwhile: the file may be the same after all.
func TestProvePathsActsOnlyOnARefusal(t *testing.T) {
	s, p, pp, paths := readyFiles(t, 4)
	pp.fresh[paths[3]] = true
	pp.answer = map[string]PathAnswer{paths[0]: PathRefused, paths[1]: PathNoAnswer}
	f := &fakePinner{size: 5, steps: 1}
	p.SetBlockPinner(f)
	if proven, refused := p.provePaths(context.Background()); proven != 1 || refused != 1 || !slices.Equal(pp.asked, paths[:3]) {
		t.Fatalf("proven %d, refused %d, asked %v", proven, refused, pp.asked)
	}
	for i, path := range paths {
		if e := pinEntry(t, s, path); (e.Status == StatusReady) != (i != 0) {
			t.Fatalf("%s: %v", path, e.Status)
		}
	}
	p.GuardPins(context.Background())
	if !slices.Contains(f.kept, 5000) {
		t.Fatalf("the sweep dropped the blocks of the refused pin: kept %v", f.kept)
	}
	// Nothing to ask: no question.
	pp.asked, pp.fresh = nil, map[string]bool{paths[1]: true, paths[2]: true, paths[3]: true}
	if p.provePaths(context.Background()); len(pp.asked) != 0 {
		t.Fatalf("asked about %v", pp.asked)
	}
}

// A path that is gone ends after the usual few tries.
func TestGonePathIsAMissingFile(t *testing.T) {
	if !missingFile("the file is not at this path any more (moved, renamed or deleted): no such file or directory: pin resident authority unavailable") {
		t.Fatal("a gone path is tried for ever")
	}
}
