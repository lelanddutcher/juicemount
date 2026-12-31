package pin

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"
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
	if proven, refused := p.provePaths(context.Background()); proven != 2 || refused != 1 || !slices.Equal(pp.asked, paths) {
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
}

// A pin that looks fine can be old when this Mac missed the file's news. Each one
// gets its turn: 256 in a pass, 64 on a thin link, beside the outdated ones.
func TestProvePathsAlsoAsksAboutPinsThatLookFine(t *testing.T) {
	for name, tc := range map[string]struct{ workers, each int }{"home": {4, 256}, "slow or metered": {1, 64}} {
		t.Run(name, func(t *testing.T) {
			_, p, pp, paths := readyFiles(t, 1000)
			p.SetFillWorkers(func() int { return tc.workers })
			for _, path := range paths {
				pp.fresh[path] = true
			}
			seen := map[string]bool{}
			for range (len(paths) + tc.each - 1) / tc.each {
				pp.asked = nil
				pp.fresh[paths[0]] = false // one that the folder made outdated
				p.provePaths(context.Background())
				if pp.asked[0] != paths[0] || len(pp.asked) > 1+tc.each {
					t.Fatalf("asked about %d pins, first %s", len(pp.asked), pp.asked[0])
				}
				for _, path := range pp.asked {
					seen[path] = true
				}
			}
			if len(seen) != len(paths) {
				t.Fatalf("asked about %d of %d pins", len(seen), len(paths))
			}
		})
	}
}

// A path that is gone ends after the usual few tries.
func TestGonePathIsAMissingFile(t *testing.T) {
	if !missingFile("the file is not at this path any more (moved, renamed or deleted): no such file or directory: pin resident authority unavailable") {
		t.Fatal("a gone path is tried for ever")
	}
}

// realisticPathProver leaves outdated state unchanged on PathNoAnswer (matching
// OwnedPinProvider), so silent passes exercise the exact sweep cursor bug.
type realisticPathProver struct {
	*guardProvider
	outdated map[string]bool
	answer   func(Entry) PathAnswer
	asked    []string
}

func (p *realisticPathProver) PathOutdated(e Entry) bool { return p.outdated[e.Path] }

func (p *realisticPathProver) ProvePaths(_ context.Context, entries []Entry) []PathAnswer {
	out := make([]PathAnswer, len(entries))
	for i, e := range entries {
		p.asked = append(p.asked, e.Path)
		out[i] = p.answer(e)
		if out[i] == PathProven {
			delete(p.outdated, e.Path)
		}
	}
	return out
}

// An unanswered guard pass keeps its turn instead of skipping those pins for a
// full 2.5+ hour rotation.
func TestProvePathsUnansweredPassKeepsTurn(t *testing.T) {
	_, p, pp, _ := readyFiles(t, 1000)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
	p.provider = rp
	p.SetFillWorkers(func() int { return 1 }) // thin link: 64/pass -> 16 answered passes for 1000 pins

	answered := map[string]bool{}
	var pass3First, pass6First string
	for pass := 1; pass <= 19; pass++ {
		rp.asked = nil
		silent := pass >= 3 && pass <= 5
		rp.answer = func(Entry) PathAnswer {
			if silent {
				return PathNoAnswer
			}
			return PathProven
		}
		p.provePaths(context.Background())
		if pass == 3 && len(rp.asked) > 0 {
			pass3First = rp.asked[0]
		}
		if pass == 6 && len(rp.asked) > 0 {
			pass6First = rp.asked[0]
		}
		if !silent {
			for _, path := range rp.asked {
				answered[path] = true
			}
		}
	}
	t.Logf("AFTER_C(pass=19): answered=%d/1000 pass3_first=%s pass6_first=%s", len(answered), pass3First, pass6First)
	if pass6First != pass3First {
		t.Fatalf("pass 6 skipped unanswered pass 3: pass3=%s pass6=%s", pass3First, pass6First)
	}
	if len(answered) != 1000 {
		t.Fatalf("after 16 answered passes + 3 silent passes: answered %d/1000, want 1000", len(answered))
	}
}

// When a pass gets partial answers (batch 1 succeeds, batch 2 times out), the
// cursor advances only through the answered prefix so the next pass retries the
// unanswered tail immediately.
func TestProvePathsPartialAnswerRetriesUnansweredTail(t *testing.T) {
	_, p, pp, paths := readyFiles(t, 200)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
	p.provider = rp
	p.SetFillWorkers(func() int { return 1 }) // 64 per pass

	call := 0
	rp.answer = func(e Entry) PathAnswer {
		idx := slices.Index(paths, e.Path)
		if call == 0 && idx >= 30 {
			return PathNoAnswer // tail timed out
		}
		return PathProven
	}
	out1 := p.provePathsWithOutcome(context.Background())
	if out1.proven != 30 || out1.unanswered != 34 || !out1.retryNeeded {
		t.Fatalf("pass 1 outcome = %+v", out1)
	}
	call = 1
	rp.asked = nil
	out2 := p.provePathsWithOutcome(context.Background())
	if out2.proven != 64 || out2.unanswered != 0 || out2.retryNeeded {
		t.Fatalf("pass 2 outcome = %+v", out2)
	}
	if len(rp.asked) == 0 || rp.asked[0] != paths[30] {
		t.Fatalf("pass 2 started at %v, want %s", rp.asked[:min(len(rp.asked), 3)], paths[30])
	}
}

// A single permanent PathNoAnswer (e.g. a hard-linked file) inside an otherwise
// answered batch never starves the remaining pins.
func TestProvePathsHardLinkDoesNotStarveLaterPins(t *testing.T) {
	_, p, pp, paths := readyFiles(t, 200)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
	p.provider = rp
	p.SetFillWorkers(func() int { return 1 }) // 64 per pass

	rp.answer = func(e Entry) PathAnswer {
		if e.Path == paths[0] {
			return PathNoAnswer
		}
		return PathProven
	}
	seen := map[string]bool{}
	for range 4 {
		rp.asked = nil
		out := p.provePathsWithOutcome(context.Background())
		if out.retryNeeded {
			t.Fatalf("mid-batch hard link falsely triggered retryNeeded: %+v", out)
		}
		for _, path := range rp.asked {
			if path != paths[0] {
				seen[path] = true
			}
		}
	}
	if len(seen) != 199 {
		t.Fatalf("answered %d/199 provable pins; hard link starved others", len(seen))
	}
}

// PinGuardLoop reschedules an unanswered pass with bounded backoff instead of
// waiting a full interval (or losing its turn for hours), and does not retry
// aggressively while offline.
func TestPinGuardLoopRetriesUnansweredPassPromptly(t *testing.T) {
	oldBase := pathProofRetryBase
	pathProofRetryBase = 15 * time.Millisecond
	t.Cleanup(func() { pathProofRetryBase = oldBase })
	SetOffline(false)
	t.Cleanup(func() { SetOffline(false) })

	_, p, pp, paths := readyFiles(t, 4)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
	p.provider = rp

	var calls atomic.Int32
	done := make(chan struct{})
	rp.answer = func(e Entry) PathAnswer {
		n := calls.Load()
		if e.Path == paths[0] {
			n = calls.Add(1)
		}
		if n <= 2 {
			return PathNoAnswer // transient timeout on first 2 attempts
		}
		if e.Path == paths[len(paths)-1] {
			select {
			case <-done:
			default:
				close(done)
			}
		}
		return PathProven
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Go(func() { p.PinGuardLoop(ctx, time.Hour) })
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("unanswered guard pass did not retry promptly (calls=%d)", calls.Load())
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected 3 attempts (2 silent + 1 success), got %d", got)
	}
}

// A full turn of permanently unprovable entries (e.g. hard links or
// non-admitted Ready rows after a failed RestoreReady) must advance the cursor
// instead of starving all remaining healthy Ready pins.
func TestProvePathsUnprovableTurnDoesNotStarveHealthyPins(t *testing.T) {
	_, p, pp, paths := readyFiles(t, 100)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
	p.provider = rp
	p.SetFillWorkers(func() int { return 1 }) // thin link: 64 per pass

	unprovable := make(map[string]bool, 64)
	for i := range 64 {
		unprovable[paths[i]] = true
	}
	rp.answer = func(e Entry) PathAnswer {
		if unprovable[e.Path] {
			return PathUnprovable
		}
		return PathProven
	}
	out1 := p.provePathsWithOutcome(context.Background())
	if out1.retryNeeded {
		t.Fatalf("unprovable turn triggered unnecessary retryNeeded: %+v", out1)
	}
	if p.sweepCursor != paths[63] {
		t.Fatalf("sweepCursor = %q, want %q", p.sweepCursor, paths[63])
	}
	out2 := p.provePathsWithOutcome(context.Background())
	if out2.proven != 36 || out2.retryNeeded {
		t.Fatalf("pass 2 outcome = %+v, want 36 healthy pins proven and retryNeeded=false", out2)
	}
}

// A single hard link alone in `outdated` must not trigger exponential retry
// storms in PinGuardLoop when the server is healthy and answering `fine`.
func TestProvePathsSingleHardLinkInOutdatedNoRetryStorm(t *testing.T) {
	oldBase := pathProofRetryBase
	pathProofRetryBase = 10 * time.Millisecond
	t.Cleanup(func() { pathProofRetryBase = oldBase })
	SetOffline(false)
	t.Cleanup(func() { SetOffline(false) })

	_, p, pp, paths := readyFiles(t, 20)
	rp := &realisticPathProver{guardProvider: pp.guardProvider, outdated: map[string]bool{paths[0]: true}}
	p.provider = rp
	var fineCalls atomic.Int32
	rp.answer = func(e Entry) PathAnswer {
		if e.Path == paths[0] {
			return PathNoAnswer // single hard link
		}
		fineCalls.Add(1)
		return PathProven // server is healthy and online
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Go(func() { p.PinGuardLoop(ctx, time.Hour) })
	time.Sleep(150 * time.Millisecond)
	cancel()
	if got := fineCalls.Load(); got != 19 {
		t.Fatalf("1 hard link in outdated caused %d healthy fine proofs in 150ms, want 19 (single initial pass)", got)
	}
}

type detailedTestProver struct {
	*guardProvider
	outdated map[string]bool
	batchFn  func(entries []Entry) ([]PathAnswer, []bool)
}

func (p *detailedTestProver) PathOutdated(e Entry) bool { return p.outdated[e.Path] }
func (p *detailedTestProver) ProvePaths(ctx context.Context, entries []Entry) []PathAnswer {
	ans, _ := p.ProvePathsBatch(ctx, entries)
	return ans
}
func (p *detailedTestProver) ProvePathsBatch(_ context.Context, entries []Entry) ([]PathAnswer, []bool) {
	return p.batchFn(entries)
}

// advanceTurnCursor must advance only through the contiguous handled prefix so
// a tail non-admitted/locally-handled row or mid-batch BUSY never skips
// earlier unanswered healthy pins or suppresses retryNeeded.
func TestProvePathsContiguousPrefixDoesNotSkipOnPartialFailureOrBusy(t *testing.T) {
	t.Run("single 64-entry batch with local tail skip and transport timeout", func(t *testing.T) {
		_, p, pp, _ := readyFiles(t, 100)
		dp := &detailedTestProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
		p.provider = dp
		p.SetFillWorkers(func() int { return 1 }) // thin link: 64 per pass

		dp.batchFn = func(entries []Entry) ([]PathAnswer, []bool) {
			ans := make([]PathAnswer, len(entries))
			handled := make([]bool, len(entries))
			handled[len(entries)-1] = true
			return ans, handled
		}
		out := p.provePathsWithOutcome(context.Background())
		if !out.retryNeeded || p.sweepCursor != "" {
			t.Fatalf("tail-handled timeout skipped batch: retryNeeded=%v cursor=%q, want retryNeeded=true cursor=\"\"",
				out.retryNeeded, p.sweepCursor)
		}
	})

	t.Run("multi-batch turn with batch-0 tail handled and transport failure", func(t *testing.T) {
		_, p, pp, _ := readyFiles(t, 200)
		dp := &detailedTestProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
		p.provider = dp

		dp.batchFn = func(entries []Entry) ([]PathAnswer, []bool) {
			ans := make([]PathAnswer, len(entries))
			handled := make([]bool, len(entries))
			handled[63] = true
			return ans, handled
		}
		out := p.provePathsWithOutcome(context.Background())
		if !out.retryNeeded || p.sweepCursor != "" {
			t.Fatalf("multi-batch tail-handled timeout skipped batch 0: retryNeeded=%v cursor=%q, want retryNeeded=true cursor=\"\"",
				out.retryNeeded, p.sweepCursor)
		}
	})

	t.Run("mid-batch BUSY stops cursor before first unhandled entry", func(t *testing.T) {
		_, p, pp, paths := readyFiles(t, 64)
		dp := &detailedTestProver{guardProvider: pp.guardProvider, outdated: map[string]bool{}}
		p.provider = dp
		p.SetFillWorkers(func() int { return 1 })

		// 0..15 proven, 16..31 transient BUSY (unhandled), 32..63 proven.
		dp.batchFn = func(entries []Entry) ([]PathAnswer, []bool) {
			ans := make([]PathAnswer, len(entries))
			handled := make([]bool, len(entries))
			for i := range entries {
				if i < 16 || i >= 32 {
					ans[i] = PathProven
					handled[i] = true
				}
			}
			return ans, handled
		}
		out := p.provePathsWithOutcome(context.Background())
		if !out.retryNeeded || p.sweepCursor != paths[15] {
			t.Fatalf("mid-batch BUSY cursor = %q retryNeeded=%v, want cursor=%q retryNeeded=true",
				p.sweepCursor, out.retryNeeded, paths[15])
		}
	})
}
