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
//   - On a fast link one round uploads at a time and finishes quickly. When an
//     upload runs longer than roundsParallelAfter with a round smaller than one
//     JuiceFS block (4 MiB), staggered parallel uploads (up to roundsUploadMax)
//     keep a high-RTT, short-queue link saturated while another round commits.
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
	// roundsAtOnce bounds rounds in flight (uploading + committing) at once:
	// up to roundsUploadMax can upload side by side while one more commits, so
	// a committing round never stalls the upload connections.
	roundsAtOnce    = 4
	roundsUploadMax = 3
	// roundsBlockSize matches JuiceFS's 4 MiB object block size: a single round
	// at or above this already opens multiple parallel HTTP PUTs in the helper.
	roundsBlockSize = 4 << 20
	// roundsThirdMinBytes keeps slices large enough on very slow links to avoid
	// hitting JuiceFS's 100-slice compaction threshold per 64 MiB chunk.
	roundsThirdMinBytes = 768 << 10
	// writerOfAnUpload: JuiceFS treats a writer that has sent as much as a large
	// upload, which waits for a link that is gone and does not end (jmWorthKeeping).
	// A change in place must end.
	writerOfAnUpload = 64 << 20
)

// roundsParallelAfter is how long an upload runs before another loaded round
// starts uploading beside it. Fast LAN rounds finish before this and stay on
// one connection; on a slow high-RTT link with a short router queue, staggered
// extra connections open to fill the link without synchronizing into lockstep.
var roundsParallelAfter = 200 * time.Millisecond

// targetUploads is how many rounds may upload concurrently for the current
// round bound and held server lanes.
func targetUploads(bound int64, lanes int) int {
	if bound >= roundsBlockSize || lanes < 2 {
		return 1
	}
	want := 2
	if bound >= roundsThirdMinBytes && lanes >= 3 {
		want = roundsUploadMax
	}
	return min(want, lanes)
}

// roundsMostBytes bounds one turn. The round that begins below it can still be of
// gatherMostBytes, and the two together stay under writerOfAnUpload.
var roundsMostBytes int64 = 48 << 20

// writeRound is the WRITEs that go to the server together.
type writeRound struct {
	no     int
	with   []*continuationWaiter // without the WRITE that has the turn
	parts  []*gatherPart
	bytes  int64
	full   bool // more waited than the bound let in
	since  time.Time
	sentAt time.Time // set before sending on uploadedCh / r.kept
	mark   uint64
	kept   chan roundEnd
	// uploaded: the turn has seen sent (owned by the writeRounds loop).
	uploaded bool
}

type roundEnd struct {
	a      EngineMetaAttr
	err    error
	keptAt time.Time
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
	uploadedCh := make(chan *writeRound, roundsAtOnce+4)
	uploading := 0
	var lastUpload time.Time
	start := func(r *writeRound) {
		r.kept = make(chan roundEnd, 1)
		uploading++
		lastUpload = time.Now()
		go func() {
			_ = in.sent(ctx, h, r.mark) // kept tells an error
			r.sentAt = time.Now()
			uploadedCh <- r
			a, err := in.kept(ctx, h, r.mark, m.TargetEOF)
			r.kept <- roundEnd{a: a, err: err, keptAt: time.Now()}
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
	var prevKept time.Time
	sent, rounds := first.bytes, 1
	yielded := false
	for {
	drainUploaded:
		for {
			select {
			case u := <-uploadedCh:
				if !u.uploaded {
					u.uploaded = true
					uploading--
				}
			default:
				break drainUploaded
			}
		}
		if loaded != nil && failed != math.MaxInt {
			gate.settle(lead.name, loaded.with, false, refused(why))
			loaded = nil
		}
		if in.waits.Load() > 0 {
			yielded = true
			for in.waits.Load() > 0 && lanes > max(len(waiting), 1) {
				<-in.lanes
				lanes--
			}
		}
		room := len(waiting) < roundsAtOnce && ctx.Err() == nil
		wantUploads := targetUploads(pace.most(), lanes)
		canUpload := uploading == 0 || (uploading < wantUploads && time.Since(lastUpload) >= roundsParallelAfter)
		if loaded != nil && room && len(waiting) < lanes && canUpload {
			// Upload slot open: start uploading the loaded round.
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
		if !yielded && loaded == nil && room && failed == math.MaxInt && sent < roundsMostBytes && time.Since(from) < limit && in.waits.Load() == 0 {
			// The next WRITEs of the line. Acquire another lane if one is free so
			// multiple rounds can upload and commit concurrently without taking
			// lanes needed by other files.
			needLanes := min(max(len(waiting)+1, 2), roundsAtOnce)
		acquireLanes:
			for lanes < needLanes {
				select {
				case in.lanes <- struct{}{}:
					lanes++
				default:
					break acquireLanes
				}
			}
			var with []*continuationWaiter
			var full bool
			if lanes >= 2 && len(waiting) < lanes {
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
		var stagger <-chan time.Time
		var staggerTimer *time.Timer
		if loaded != nil && room && len(waiting) < lanes && failed == math.MaxInt && uploading > 0 && uploading < wantUploads {
			wait := roundsParallelAfter - time.Since(lastUpload)
			if wait <= 0 {
				wait = time.Nanosecond
			}
			staggerTimer = time.NewTimer(wait)
			stagger = staggerTimer.C
		}
		r := waiting[0]
		var end roundEnd
		select {
		case u := <-uploadedCh:
			if staggerTimer != nil {
				staggerTimer.Stop()
			}
			if !u.uploaded {
				u.uploaded = true
				uploading--
			}
			continue
		case <-stagger:
			continue
		case end = <-r.kept:
			if staggerTimer != nil {
				staggerTimer.Stop()
			}
		}
		if !r.uploaded {
			r.uploaded = true
			uploading--
		}
		waiting = waiting[1:]
		if end.err != nil {
			fail(r, end.err)
		}
		done := r.no < failed
		if done {
			last = end.a
			keptAt := end.keptAt
			if keptAt.IsZero() {
				keptAt = time.Now()
			}
			took := keptAt.Sub(r.since)
			if !prevKept.IsZero() && !r.sentAt.IsZero() && prevKept.After(r.sentAt) {
				// Exclude FIFO commit-queue wait behind the preceding round so a
				// pipelined or small tail round is measured on its own upload
				// and commit time.
				if queueWait := prevKept.Sub(r.sentAt); queueWait < took {
					took -= queueWait
				}
			}
			prevKept = keptAt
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
