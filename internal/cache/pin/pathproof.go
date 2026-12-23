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

// provePaths gives outdated Ready pins a new proof, and looks at some others. A
// pin that the server refuses goes back to the workers; its row keeps the inode,
// so its blocks stay pinned.
func (p *Prefetcher) provePaths(ctx context.Context) (proven, refused int) {
	prover, ok := p.provider.(pathProver)
	if !ok || p.refuseFUSEContentReads || ctx.Err() != nil {
		return 0, 0
	}
	entries, err := p.store.All()
	if err != nil {
		return 0, 0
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
	turn := p.takeTurn(outdated, &p.pathCursor, pathProofBatch)
	turn = append(turn, p.takeTurn(fine, &p.sweepCursor, sweep)...)
	if len(turn) == 0 {
		return 0, 0
	}
	for i, answer := range prover.ProvePaths(ctx, turn) {
		switch answer {
		case PathProven:
			proven++
		case PathRefused:
			if changed, err := p.store.RequeueForRepair(turn[i]); err == nil && changed {
				refused++
			}
		}
	}
	if refused > 0 {
		p.Wake()
	}
	return proven, refused
}

// takeTurn picks up to n entries in the order of their paths, from where the last
// turn ended. So a folder that changes all the time cannot keep the others waiting.
func (p *Prefetcher) takeTurn(entries []Entry, cursor *string, n int) []Entry {
	if len(entries) == 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	p.pinMu.Lock()
	defer p.pinMu.Unlock()
	from, found := slices.BinarySearchFunc(entries, *cursor, func(e Entry, last string) int { return strings.Compare(e.Path, last) })
	if found {
		from++
	}
	turn := slices.Concat(entries[from:], entries[:from])
	turn = turn[:min(len(turn), n)]
	*cursor = turn[len(turn)-1].Path
	return turn
}
