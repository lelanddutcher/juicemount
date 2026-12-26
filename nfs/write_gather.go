package nfs

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// MANY WRITEs INTO A FILE OF THE SERVER GO TOGETHER.
//
// A program changes many bytes inside a file that the server has: a database,
// `rsync --inplace`, `dd conv=notrunc`, the rest of an export after a pause.
// macOS cuts that into WRITEs of 128 KB to 1 MB and sends up to 128 of them at
// once. They take turns (write_turn.go), and each one was a whole operation: an
// open with a look at the name, a row in the journal, its bytes, a flush, a
// look, the end of the row. On a link with 200 ms that is seven round trips for
// 128 KB, so the link carried an eighth of what it can. On a fast link each one
// cost two commits of the local database, and the server got one small piece
// for each WRITE: JuiceFS then reads and writes the whole 64 MiB again after
// each 100 pieces.
//
// Now the WRITE that has the turn takes those along that wait behind it, as many
// as fit in a bound, and all of them are one operation: one open, one row, all
// bytes, one flush, one look. Each one then gets its own answer.
//
//   - Only WRITEs through the same handle go along, so the checks of the open
//     hold for each of them. Others at the name keep their own turn.
//   - Nothing is passed: the ones taken are the first WRITEs of the line, in
//     their order, and the taking ends at the first one that cannot go along.
//     A look (GETATTR, READ, COMMIT) that waits at the front stays there; it
//     came after these WRITEs, and it waits for one operation as before.
//   - Bytes that overlap are written in the order in which the WRITEs came.
//     When none overlap they go in the order of the file, so that pieces beside
//     each other become one piece on the server.
//   - Nobody is answered before the server has the bytes of all. When the
//     operation fails, nobody is: the ones taken along wait on as if nothing had
//     happened, and the same bytes go to the same place again. After a refusal of
//     the server (no room, an error) each of them gets a turn of its own, so that
//     each hears the answer to its own bytes, and the one that had the turn tries
//     once more by itself at once (WriteAlone). After "try later" (the helper
//     died, the link is gone) the client sends that one again as before, and the
//     next turn takes the others along again.
//   - No byte is copied: the bytes of a WRITE that waits are in memory already.
//     One operation holds one lane to the server (inPlaceAtOnce) and one place
//     of the NFS server, as one WRITE did.
//   - The bound follows the link: one operation shall take gatherAim, so that a
//     look and the program wait no longer than that.

const (
	// gatherMostBytes and gatherMostParts bound one operation. 128 is what one
	// macOS client has on the way.
	gatherMostBytes = 16 << 20
	gatherMostParts = 128
	// gatherFirstBytes is the bound before anything is measured, and
	// gatherLeastBytes the smallest one. The WRITE that has the turn always goes.
	gatherFirstBytes = 1 << 20
	gatherLeastBytes = 256 << 10
	// gatherLook is how often a WRITE that was taken along looks whether it still is.
	gatherLook = time.Second
)

// gatherAim is how long one operation shall take. A look at the file waits that
// long, and so does the program when all its WRITEs are on the way.
var gatherAim = 3500 * time.Millisecond

// gatherForget is the pause after which the bound of before says nothing any more.
var gatherForget = 10 * time.Second

// gatherPart is the bytes of one WRITE.
type gatherPart struct {
	file uint64 // of the handle that it came through
	off  int64
	data []byte
	// durable: the WRITE asks to be safe when it is answered (FILE_SYNC), as after
	// a COMMIT. The server has its bytes when it is answered in any case; the
	// turn that took it along then shows the date of the file (writeLead.end).
	durable bool
}

func (p *gatherPart) end() int64 { return p.off + int64(len(p.data)) }

// overlap reports whether two of the parts have a byte in common.
func overlap(parts []*gatherPart) bool {
	sorted := slices.Clone(parts)
	slices.SortFunc(sorted, func(a, b *gatherPart) int { return int(min(max(a.off-b.off, -1), 1)) })
	for i := 1; i < len(sorted); i++ {
		if sorted[i].off < sorted[i-1].end() {
			return true
		}
	}
	return false
}

// inOrder is the order in which the parts are written.
func inOrder(parts []*gatherPart) []*gatherPart {
	if len(parts) < 2 || overlap(parts) {
		return parts
	}
	sorted := slices.Clone(parts)
	slices.SortStableFunc(sorted, func(a, b *gatherPart) int { return int(min(max(a.off-b.off, -1), 1)) })
	return sorted
}

// claim gives the holder of the turn at path the WRITEs that wait behind it and
// that fits accepts, the first ones of the line, up to room bytes and most of
// them. They stay in the line and do not give up until settle. full: more of
// them wait than the bound lets in. alone: this holder takes nobody along, because
// an operation of several failed before it.
//
// again: the holder has taken some before, in this turn (write_rounds.go). It
// gets none while a look waits: the look came before the WRITEs that are still in
// the line, or wants to see what these did, and the turn has to end for it.
func (g *continuationGate) claim(path string, fits func(*gatherPart) bool, room int64, most int, again bool) (claimed []*continuationWaiter, full, alone bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	lane := g.lanes[path]
	if lane == nil || !lane.held || g.stopping {
		return nil, false, false
	}
	if lane.alone > 0 {
		if !again {
			lane.alone--
		}
		return nil, false, true
	}
	for _, w := range lane.queue {
		if w.look && again {
			return nil, false, false
		}
		if w.look {
			continue // it came after the WRITEs behind it, and waits for one operation
		}
		if w.claimed {
			continue // a round before this one has it, and it is still on its way
		}
		if w.part == nil || !fits(w.part) {
			break
		}
		if n := int64(len(w.part.data)); len(claimed) == most || n > room && (len(claimed) > 0 || !again) {
			return claimed, true, false
		} else {
			room -= n
		}
		w.claimed = true
		claimed = append(claimed, w)
	}
	return claimed, false, false
}

// settle ends a claim. done: the server has the bytes, and each one leaves the
// line with that answer. Else they wait on. alone: the next turns then go one by
// one, as many as were let go.
func (g *continuationGate) settle(path string, claimed []*continuationWaiter, done, alone bool) {
	if len(claimed) == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	lane := g.lanes[path]
	if done && lane != nil {
		lane.moved = time.Now() // the line moves: those behind wait on (writeTurnPatience)
	}
	for _, w := range claimed {
		w.claimed = false
		if !done {
			continue
		}
		w.taken = true
		if lane != nil {
			g.leaveLocked(lane, w)
		}
		select {
		case w.ready <- true:
		default: // it has an answer of beginStop, and looks at taken first
		}
	}
	if !done && alone && lane != nil {
		lane.alone = len(claimed)
	}
	g.signalLocked()
}

// writeLead is the turn of a WRITE that can take others along.
type writeLead struct {
	h     *JuiceMountHandler
	name  string
	alone bool // take nobody along: this is the next try after a failure with others
	broke bool // the last try had others with it and failed
	// with are the WRITEs whose bytes the server has. They get their answer when
	// the turn ends: the row and the name are free for their replies then.
	with []*continuationWaiter
	// answer, when set, answers the WRITE that has the turn before the turn ends
	// (write_rounds.go). false: it could not, and the WRITE is answered at the end.
	answer func() bool
	// durable: a WRITE that asked to be durable went along and has its answer.
	durable bool
}

// refusal reports that err is an answer of the server that can be about the bytes
// of one WRITE, and not "try later" (a helper that died, a link that is gone, a
// server that is away for a moment).
func refusal(err error) bool {
	return err != nil && !errors.Is(err, errFUSETimeout) && !errors.Is(err, errBackendBlip)
}

// took ends the claim of one operation. refused: it failed with a refusal: then
// each of them gets a turn of its own. After "try later" the next turn takes the
// others along again.
func (l *writeLead) took(with []*continuationWaiter, done, refused bool) {
	if len(with) == 0 {
		return
	}
	if done {
		l.with = append(l.with, with...)
		return
	}
	l.broke = refused
	l.h.writeTurns.settle(l.name, with, false, refused)
}

// end is the end of the turn. The WRITE that had it has done its own last step
// (internal/nfs writeOnce: a durable one shows the date of the file, as a COMMIT
// does). WRITEs that went along do nothing after their answer, so when one of them
// asked to be durable, the turn shows the date for them: once, and before the next
// operation has the name.
func (l *writeLead) end() {
	l.answered(l.with)
	if l.durable {
		l.durable = false
		if err := l.h.showInPlaceDate(l.name); err != nil {
			jmlog.Warn("the date of a change in place is not shown yet; the next COMMIT shows it", "path", l.name, "error", err.Error())
		}
	}
	l.h.writeTurns.settle(l.name, l.with, true, false)
	l.with = nil
}

// answered takes note of WRITEs that went along and are told "done".
func (l *writeLead) answered(with []*continuationWaiter) {
	for _, w := range with {
		if w.part != nil && w.part.durable {
			l.durable = true
		}
	}
}

// GatherTurn implements internal/nfs.WriteGatherer: WriteTurn for a WRITE of data
// at offset. taken: the WRITE that had the turn before wrote these bytes too.
func (jfs *juiceFS) GatherTurn(ctx context.Context, filename string, offset uint64, data []byte, durable bool, waits func()) (done func(), taken bool, err error) {
	var part *gatherPart
	if jfs.file != 0 && len(data) > 0 && offset <= math.MaxInt64-uint64(len(data)) {
		part = &gatherPart{file: jfs.file, off: int64(offset), data: data, durable: durable}
	}
	return jfs.writeTurn(ctx, filename, part, waits)
}

// AnswerEarly implements internal/nfs.WriteGatherer.
func (jfs *juiceFS) AnswerEarly(answer func() bool) {
	if jfs.lead != nil {
		jfs.lead.answer = answer
	}
}

// WriteAlone implements internal/nfs.WriteGatherer. It reports whether the WRITE
// that just failed had others with it. Its error can then be of their bytes (no
// room for all of them), so it is done once more by itself, with the turn that
// it still has.
func (jfs *juiceFS) WriteAlone() bool {
	l := jfs.lead
	if l == nil || !l.broke {
		return false
	}
	l.broke, l.alone = false, true
	return true
}

// gatherPace bounds the bytes of one operation so that it takes about gatherAim
// on the link as it is.
type gatherPace struct {
	mu   sync.Mutex
	room int64     // 0: gatherFirstBytes
	last time.Time // when it was measured last
}

func (p *gatherPace) most() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.roomLocked()
}

// roomLocked is the bound as it was measured. After a pause it begins small again: the Mac
// can have gone from the office to a train, and the first operation there would take 13 s
// with the bytes of the office. On a fast link it is large again after some operations of a
// few milliseconds.
func (p *gatherPace) roomLocked() int64 {
	if p.room == 0 {
		return gatherFirstBytes
	}
	if !p.last.IsZero() && time.Since(p.last) > gatherForget {
		return min(p.room, gatherFirstBytes)
	}
	return p.room
}

// note takes the measure of one operation that worked. One that took too long
// makes the bound smaller. The bound grows only when more WRITEs waited than it
// let in, and then to twice at most: a small operation says little about a
// large one, because each one has the same round trips.
func (p *gatherPace) note(bytes int64, took time.Duration, full bool) {
	if bytes <= 0 || took <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	room := p.roomLocked()
	p.last = time.Now()
	fit := int64(float64(bytes) * float64(gatherAim) / float64(took))
	switch {
	case took > gatherAim:
		room = min(room, fit)
	case full:
		room = min(max(fit, room), 2*room)
	}
	p.room = min(max(room, gatherLeastBytes), gatherMostBytes)
}

func logGathered(name string, parts int, bytes int64, took time.Duration, room int64) {
	if parts > 1 {
		jmlog.Debug("writes in place went together", "path", name, "writes", parts, "bytes", bytes,
			"ms", took.Milliseconds(), "bound", room)
	}
}
