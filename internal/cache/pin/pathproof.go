package pin

// pathproof.go: a Ready pin whose path was proven with an older date of a
// folder above it.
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

// provePaths gives outdated Ready pins a new proof. Pins are taken in the order
// of their paths, from where the last pass ended, so a folder that changes all
// the time cannot keep the others waiting. A pin that the server refuses goes
// back to the workers; its row keeps the inode, so its blocks stay pinned.
func (p *Prefetcher) provePaths(ctx context.Context) (proven, refused int) {
	prover, ok := p.provider.(pathProver)
	if !ok || p.refuseFUSEContentReads || ctx.Err() != nil {
		return 0, 0
	}
	entries, err := p.store.All()
	if err != nil {
		return 0, 0
	}
	entries = slices.DeleteFunc(entries, func(e Entry) bool { return e.Status != StatusReady || !prover.PathOutdated(e) })
	if len(entries) == 0 {
		return 0, 0
	}
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	p.pinMu.Lock()
	from, found := slices.BinarySearchFunc(entries, p.pathCursor, func(e Entry, last string) int { return strings.Compare(e.Path, last) })
	p.pinMu.Unlock()
	if found {
		from++
	}
	turn := slices.Concat(entries[from:], entries[:from])
	turn = turn[:min(len(turn), pathProofBatch)]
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
	p.pinMu.Lock()
	p.pathCursor = turn[len(turn)-1].Path
	p.pinMu.Unlock()
	if refused > 0 {
		p.Wake()
	}
	return proven, refused
}
