package nfs

import (
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/metadata"
)

// AN OPERATION OF SEVERAL ROUNDS.
//
// write_gather.go makes one operation of the WRITEs that wait for a file: one row,
// their bytes, one flush, one look. On a far link the flush ends with two or more
// round trips to the server's database, the look is one more, and the next WRITE
// that gets the turn opens the file again. The link carries nothing in that time:
// a link of 10 Mbit/s with 200 ms carried 6.
//
// With a helper that can flush what is written so far while more is written
// (juicefs patch 0055) the WRITE that has the turn goes on. While the blocks of one
// round are uploaded, it takes the next WRITEs of the line along and gives the
// helper their bytes (the round is loaded). When that upload ends, the upload of
// the loaded round begins at once, and not four round trips later, while the
// server commits the round before.
//
//   - One round uploads at a time. Two uploads side by side would end together,
//     and the link would wait for both commits.
//   - The next round is loaded before its turn, because the helper asks the
//     server for the number of a new piece, one round trip. A link that carries
//     nothing for that long begins slowly again (TCP).
//
//   - A round is answered when the server has its bytes and a look has shown that
//     the file still has its name, as one operation was. Its WRITEs get their
//     answers then, and not at the end of the turn.
//   - The order holds. The helper commits the pieces of a file in the order in
//     which they were written. When a round fails, no later round is answered,
//     whatever the server did with it: its WRITEs wait on in the line, in their
//     order, and are written again after those of the round that failed.
//   - The first round is the operation that it was. When the helper dies in it,
//     its bytes go to the next helper. A later round is not tried again by this
//     turn; its WRITEs are in the line.
//   - Only a file that keeps its length goes in rounds. A WRITE that is answered
//     before the turn ends shows the attributes that the file had before the
//     operation (a look during an operation gets those: beforeTheWrite), and
//     they have the right length then. A file that grows is one round, as before.
//   - The whole operation is one row of the journal and one date, as one WRITE of
//     its bytes would be.
//   - The turn ends when no WRITE waits, when a look waits (it came before the
//     WRITEs that are still in the line, or wants to see what these did), when a
//     change of another file waits for a lane, after roundsFor, and after
//     roundsMostBytes.
//   - The second round that is on the way takes a second lane to the server
//     (inPlaceAtOnce) when one is free, and none when not: other files go first.

// roundsFor is how long the WRITE that has the turn takes others along, round
// after round, when it gets its own answer at the end. A request that runs for
// 22 s is reported as one that hangs (internal/nfs/inflight.go): this, and the
// two rounds that are loaded or on the way then, stay under it.
//
// A WRITE that the client did not ask to be durable at once (macOS asks that of
// none) is answered when the server has its own round (AnswerEarly). Its turn
// then goes on for roundsLong at most: each time a turn ends, the link carries
// nothing for five round trips, until the next WRITE has opened the file and
// the upload is fast again.
var (
	roundsFor  = 10 * time.Second
	roundsLong = time.Minute
)

// inRounds false: each operation is one round, as before.
var inRounds atomic.Bool

func init() { inRounds.Store(true) }

const (
	// roundsAtOnce: one round uploads while the server commits the one before.
	// One more can be loaded.
	roundsAtOnce = 2
	// writerOfAnUpload: JuiceFS treats a writer that has sent as much as a large
	// upload, which waits for a link that is gone and does not end (jmWorthKeeping).
	// A change in place must end.
	writerOfAnUpload = 64 << 20
)

// roundsMostBytes bounds one turn. The round that begins below it can still be of
// gatherMostBytes, and the two together stay under writerOfAnUpload.
var roundsMostBytes int64 = 48 << 20

// writeRound is the WRITEs that go to the server together.
type writeRound struct {
	no    int
	with  []*continuationWaiter // without the WRITE that has the turn
	parts []*gatherPart
	bytes int64
	full  bool // more waited than the bound let in
	since time.Time
	mark  uint64
	sent  chan struct{} // closed when its blocks are uploaded, or will not be
	kept  chan roundEnd
	// uploaded: the turn has seen sent.
	uploaded bool
}

type roundEnd struct {
	a   EngineMetaAttr
	err error
}

// goesInRounds reports whether the operation of f can have more rounds than one.
// full: WRITEs wait that did not fit in the first round. Without them the
// operation is what it was.
func (f *writeFile) goesInRounds(lead *writeLead, positioned, grows, full bool) bool {
	if f.inPlace == nil || lead == nil || lead.alone || !positioned || grows || !full || f.file == 0 ||
		!inRounds.Load() || f.handler.testSyncOnlineMutation != nil || f.handler.firstTries.tracks(f.name) {
		return false
	}
	_, ok := f.inPlace.marks()
	return ok
}

// noted takes note of what a put wrote, and names its error. n: the bytes of own.
func (f *writeFile) noted(op *namespaceOperation, parts []*gatherPart, wrote []int, own *gatherPart, err error) (n int, _ error) {
	for i, part := range parts {
		if wrote[i] == 0 {
			continue
		}
		if !op.mutated {
			op.mutated = true
			if hook := f.handler.testAfterInPlaceMutation; hook != nil {
				hook(f.name, "write")
			}
		}
		f.noteHole(part.off, part.off+int64(wrote[i]))
		metrics.Default().AddBytesWritten(int64(wrote[i]))
		if part == own {
			n = wrote[i]
		}
	}
	for i, part := range parts {
		if err == nil && wrote[i] != len(part.data) {
			err = io.ErrShortWrite
		}
	}
	if err != nil && !errors.Is(err, io.ErrShortWrite) {
		err = f.handler.classifyBlipError(err)
	}
	return n, err
}

// finish is the end of an operation whose bytes the mount or the helper has: the
// flush, the look, the end of the row.
func (f *writeFile) finish(op *namespaceOperation, m metadata.OnlineMutation, from time.Time, proof *inPlaceProof) error {
	if err := f.sync(); err != nil { // no stat before it: operationDate
		return f.handler.classifyBlipError(err)
	}
	to := time.Now()
	if err := f.verifyMutation(m); err != nil {
		return err
	}
	if err := f.publishMutation(m, from, to, proof); err != nil {
		return err
	}
	f.handler.refusedWrites.worked(f.file)
	op.poison = false
	return nil
}

// writeRounds is the rest of writeBound for an operation of several rounds. first
// is its first round, with the WRITE that has the turn (own) in its parts.
func (f *writeFile) writeRounds(op *namespaceOperation, m metadata.OnlineMutation, lead *writeLead, own *gatherPart, first *writeRound, from time.Time) (n int, err error) {
	in, gate, pace := f.inPlace, &f.handler.writeTurns, &f.handler.gatherPace
	refused := refusal
	ctx, release, err := in.hold()
	if err != nil {
		lead.took(first.with, false, false)
		return 0, f.handler.classifyBlipError(err)
	}
	defer release()
	wrote, h, mark, flushed, err := in.putFirst(ctx, first.parts)
	if n, err = f.noted(op, first.parts, wrote, own, err); err == nil && flushed {
		err = f.finish(op, m, from, nil) // a helper without marks: the operation that it was
	}
	if err != nil || flushed {
		lead.took(first.with, err == nil, err != nil && refused(err))
		return n, err
	}
	first.mark = mark

	lanes := 1 // to the server, that this turn holds
	defer func() {
		for ; lanes > 1; lanes-- {
			<-in.lanes
		}
	}()
	// waiting are the rounds whose upload has begun, in their order. loaded is the
	// one after them: the helper has its bytes, and its upload has not begun.
	var waiting []*writeRound
	var loaded *writeRound
	limit := roundsFor
	start := func(r *writeRound) {
		r.sent, r.kept = make(chan struct{}), make(chan roundEnd, 1)
		go func() {
			_ = in.sent(ctx, h, r.mark) // kept tells an error
			close(r.sent)
			a, err := in.kept(ctx, h, r.mark, m.TargetEOF)
			r.kept <- roundEnd{a, err}
		}()
		waiting = append(waiting, r)
	}
	start(first)
	// held is the round that was kept last, when none is behind it. Its WRITEs wait for
	// the end of the turn when no more come: their answers then bring the date of the
	// file, which is known only there, and the COMMIT behind them has none to bring.
	var held *writeRound
	answer := func(r *writeRound) {
		gate.settle(lead.name, r.with, true, false)
		if r == first && lead.answer != nil && lead.answer() {
			limit = roundsLong // the WRITE that has the turn has its answer too
		}
	}
	// failed is the first round that failed, and why. It and those after it are
	// not answered.
	failed, why := math.MaxInt, error(nil)
	fail := func(r *writeRound, err error) {
		if r.no < failed {
			failed, why = r.no, f.handler.classifyBlipError(err)
		}
	}
	fits := func(other *gatherPart) bool { return other.file == f.file && other.end() <= m.TargetEOF }
	var last EngineMetaAttr // what the look of the last good round saw
	sent, rounds := first.bytes, 1
	for {
		var newest *writeRound
		if len(waiting) > 0 {
			if newest = waiting[len(waiting)-1]; !newest.uploaded {
				select {
				case <-newest.sent:
					newest.uploaded = true
				default:
				}
			}
		}
		if loaded != nil && failed != math.MaxInt {
			gate.settle(lead.name, loaded.with, false, refused(why))
			loaded = nil
		}
		room := len(waiting) < roundsAtOnce && ctx.Err() == nil
		if loaded != nil && room && (newest == nil || newest.uploaded) {
			// The link is free: the upload of the loaded round begins.
			r := loaded
			loaded = nil
			mark, err := in.mark(ctx, h)
			if err != nil {
				fail(r, err)
				gate.settle(lead.name, r.with, false, refused(err))
				continue
			}
			r.mark, r.since = mark, time.Now()
			start(r)
			continue
		}
		if loaded == nil && room && failed == math.MaxInt && sent < roundsMostBytes && time.Since(from) < limit && in.waits.Load() == 0 {
			// The next WRITEs of the line.
			if lanes < roundsAtOnce {
				select {
				case in.lanes <- struct{}{}:
					lanes++
				default:
				}
			}
			var with []*continuationWaiter
			var full bool
			if lanes == roundsAtOnce {
				with, full, _ = gate.claim(lead.name, fits, pace.most(), gatherMostParts, true)
			}
			if len(with) > 0 {
				if held != nil {
					answer(held)
					held = nil
				}
				r := &writeRound{no: rounds, with: with, full: full}
				rounds++
				for _, w := range with {
					r.parts, r.bytes = append(r.parts, w.part), r.bytes+int64(len(w.part.data))
				}
				r.parts = inOrder(r.parts)
				wrote, err := in.putMore(ctx, h, r.parts)
				if _, err = f.noted(op, r.parts, wrote, nil, err); err != nil {
					fail(r, err)
					gate.settle(lead.name, with, false, refused(err))
					continue
				}
				sent += r.bytes
				loaded = r
				continue
			}
		}
		if len(waiting) == 0 {
			if loaded != nil { // the time of the operation is over
				fail(loaded, errFUSETimeout)
				gate.settle(lead.name, loaded.with, false, false)
			}
			break // nobody is on the way, and nobody to take along
		}
		var uploaded <-chan struct{}
		if !newest.uploaded {
			uploaded = newest.sent
		}
		r := waiting[0]
		var end roundEnd
		select {
		case <-uploaded:
			newest.uploaded = true
			continue
		case end = <-r.kept:
		}
		waiting = waiting[1:]
		if end.err != nil {
			fail(r, end.err)
		}
		done := r.no < failed
		if done {
			last = end.a
			took := time.Since(r.since)
			pace.note(r.bytes, took, r.full)
			logGathered(f.name, len(r.parts), r.bytes, took, pace.most())
		}
		// Each one answers now. A look at the name gets the attributes of
		// before the operation until the turn ends.
		switch {
		case !done && r != first:
			gate.settle(lead.name, r.with, false, refused(why))
		case done && len(waiting) == 0 && loaded == nil:
			held = r
		case done:
			answer(r)
		}
	}
	if held != nil {
		lead.took(held.with, true, false)
	}
	if failed == 0 {
		// The first round failed. A helper that died took its bytes along: they go
		// to the next one, as the bytes of one operation do.
		if errors.Is(why, errFUSETimeout) && ctx.Err() == nil {
			in.drop()
			wrote = make([]int, len(first.parts))
			err = in.changeOn(ctx, func(ctx context.Context) error {
				if err := putOn(ctx, in.h, first.parts, wrote); err != nil {
					return err
				}
				_, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, in.h.Sync(ctx, true) })
				return err
			})
			if n, err = f.noted(op, first.parts, wrote, own, err); err == nil {
				err = f.finish(op, m, from, nil)
			}
			lead.took(first.with, err == nil, err != nil && refused(err))
			return n, err
		}
		in.drop()
		lead.took(first.with, false, refused(why))
		return n, why
	}
	if failed != math.MaxInt {
		// A later round failed. The helper can still have bytes of it; the close
		// sends them or gives them up before the look that the row gets its date
		// from, and before the next WRITE opens the file.
		in.drop()
		in.seen = nil
	} else {
		in.see(last)
	}
	return n, f.finish(op, m, from, nil)
}
