package pin

// pathproof.go: questions to the server about the paths of Ready pins, first the
// ones that were proven with an older date of a folder above them.
//
// Such a pin stays Ready: a folder gets a new date whenever anything is added
// beside the file. But the app may have missed that the file itself was
// replaced, and a save over the file that is made offline needs an up-to-date
// proof. So the guard asks the server once more about these pins, some in each
// pass, each in its turn.

import (
	"context"
	"slices"
	"strings"
	"time"
)

// PathAnswer is what the server says about the path of a Ready pin.
type PathAnswer uint8

const (
	PathNoAnswer PathAnswer = iota // no server, a busy one, or a change under way: nothing is known
	PathProven                     // the same file in the same version; the proof is up to date
	PathRefused                    // another file or version is at the path, or it must be read to know
)

// pathProver is an optional method pair of an OwnedAuthorityProvider.
type pathProver interface {
	// PathOutdated reports that a pin was Ready, and that its path is not proven
	// as it is now, or that its row was read again since. RAM only.
	PathOutdated(Entry) bool
	// ProvePaths asks the server about each entry and answers in their order.
	ProvePaths(context.Context, []Entry) []PathAnswer
}

// pathProofBatch is how many pins one guard pass asks about: 16 round trips.
// 10,000 pins in a folder that changes all the time take 10 passes, 10 minutes.
const pathProofBatch = 1024

// A pin that looks fine can be old too: this Mac missed the file's own news, and
// then its row, its list of blocks and its bytes are old together. Only the
// server can tell. So each pass also asks about some of these, in turn.
//
//	pins      home (256 a pass)    slow or metered link (64)
//	100       1 pass               2 passes
//	1,000     4                    16
//	10,000    40                   157
//
// A pass runs once a minute, and 64 pins are one round trip.
const (
	pathProofSweep     = 256
	pathProofSweepThin = 64
)

// pathProofRetryBase is the initial backoff before retrying a guard pass whose
// tail got PathNoAnswer (timeout or silent server) while online. Backoff doubles
// up to the guard loop interval so transient outages retry promptly without
// flooding Redis during a prolonged disconnect.
var pathProofRetryBase = 5 * time.Second

type pathProofOutcome struct {
	proven      int
	refused     int
	unanswered  int
	retryNeeded bool
}

// provePaths gives outdated Ready pins a new proof, and looks at some others. A
// pin that the server refuses goes back to the workers; its row keeps the inode,
// so its blocks stay pinned.
func (p *Prefetcher) provePaths(ctx context.Context) (proven, refused int) {
	out := p.provePathsWithOutcome(ctx)
	return out.proven, out.refused
}

func (p *Prefetcher) provePathsWithOutcome(ctx context.Context) (out pathProofOutcome) {
	prover, ok := p.provider.(pathProver)
	if !ok || p.refuseFUSEContentReads || ctx.Err() != nil {
		return out
	}
	entries, err := p.store.All()
	if err != nil {
		return out
	}
	var outdated, fine []Entry
	for _, e := range entries {
		switch {
		case e.Status != StatusReady:
		case prover.PathOutdated(e):
			outdated = append(outdated, e)
		default:
			fine = append(fine, e)
		}
	}
	sweep := pathProofSweep
	if p.workersForFill() == 1 { // the link class says slow or metered
		sweep = pathProofSweepThin
	}
	outdatedTurn := p.peekTurn(outdated, &p.pathCursor, pathProofBatch)
	fineTurn := p.peekTurn(fine, &p.sweepCursor, sweep)
	turn := slices.Concat(outdatedTurn, fineTurn)
	if len(turn) == 0 {
		return out
	}
	answers := prover.ProvePaths(ctx, turn)
	for i := range turn {
		answer := PathNoAnswer
		if i < len(answers) {
			answer = answers[i]
		}
		switch answer {
		case PathProven:
			out.proven++
		case PathRefused:
			if changed, err := p.store.RequeueForRepair(turn[i]); err == nil && changed {
				out.refused++
			}
		default:
			out.unanswered++
		}
	}
	// Advance each cursor only as far as the server actually answered, so a
	// silent or timed-out pass does not skip those pins for a full 2.5+ hour
	// rotation. Advancing to the last answered entry in the batch also ensures a
	// single unprovable entry (e.g. a hard link returning PathNoAnswer) in the
	// middle of an answered batch never starves later pins.
	outdatedEnd := min(len(answers), len(outdatedTurn))
	outdatedDone := len(outdatedTurn) == 0 || p.advanceTurnCursor(&p.pathCursor, outdatedTurn, answers[:outdatedEnd])
	var fineAnswers []PathAnswer
	if len(answers) > len(outdatedTurn) {
		fineAnswers = answers[len(outdatedTurn):min(len(answers), len(turn))]
	}
	fineDone := len(fineTurn) == 0 || p.advanceTurnCursor(&p.sweepCursor, fineTurn, fineAnswers)
	out.retryNeeded = !outdatedDone || !fineDone
	if out.refused > 0 {
		p.Wake()
	}
	return out
}

// peekTurn picks up to n entries in the order of their paths, from where the
// last answered turn ended, without advancing cursor yet.
func (p *Prefetcher) peekTurn(entries []Entry, cursor *string, n int) []Entry {
	if len(entries) == 0 || n <= 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	p.pinMu.Lock()
	last := *cursor
	p.pinMu.Unlock()
	from, found := slices.BinarySearchFunc(entries, last, func(e Entry, last string) int { return strings.Compare(e.Path, last) })
	if found {
		from++
	}
	turn := slices.Concat(entries[from:], entries[:from])
	return turn[:min(len(turn), n)]
}

// advanceTurnCursor moves cursor to the last entry in turn that received a real
// answer (PathProven or PathRefused). It reports true when the last entry in
// turn was answered (so no unanswered tail remains to retry).
func (p *Prefetcher) advanceTurnCursor(cursor *string, turn []Entry, answers []PathAnswer) bool {
	if len(turn) == 0 {
		return true
	}
	lastAnswered := -1
	for i := min(len(turn), len(answers)) - 1; i >= 0; i-- {
		if answers[i] == PathProven || answers[i] == PathRefused {
			lastAnswered = i
			break
		}
	}
	if lastAnswered < 0 {
		return false
	}
	p.pinMu.Lock()
	*cursor = turn[lastAnswered].Path
	p.pinMu.Unlock()
	return lastAnswered == len(turn)-1
}

// pathProofRetryDelay computes the bounded backoff for retrying an unanswered
// guard pass, or 0 when the regular guard interval is sooner.
func pathProofRetryDelay(attempt int, interval time.Duration) time.Duration {
	if attempt <= 0 || interval <= 0 {
		return 0
	}
	base := pathProofRetryBase
	if base <= 0 {
		base = 5 * time.Second
	}
	shift := min(attempt-1, 6)
	delay := base << shift
	if delay <= 0 || delay >= interval {
		return 0
	}
	return delay
}
