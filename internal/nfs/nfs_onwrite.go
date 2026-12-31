package nfs

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// writeStability is the level of durability requested with the write
type writeStability uint32

const (
	unstable writeStability = 0
	dataSync writeStability = 1
	fileSync writeStability = 2
)

type writeArgs struct {
	Handle []byte
	Offset uint64
	Count  uint32
	How    uint32
	Data   []byte
}

// WriteAnnouncer is a filesystem that wants to know the bytes of a WRITE before
// the file is opened for it: it can refuse the open, and wait for the resend.
type WriteAnnouncer interface {
	AnnounceWrite(offset uint64, count uint32)
}

// PlaceGiver is a filesystem whose WRITE can wait for room on the disk. The WRITE then
// gives its place among the requests that the server works on back, with leave, and takes
// one again with back before it goes on. So requests that need no room are not held up.
type PlaceGiver interface {
	GivePlace(leave func(), back func() error)
}

// WriteOrderer is a filesystem in which only one WRITE at a time may change a
// file. WriteTurn waits for the turn of a WRITE to filename. The turn lasts
// until done is called: over the open, the write, the close and the attributes
// of the reply. waits is called once if the WRITE has to wait. The error is that
// of a WRITE that the client sends again; it also ends the wait of a WRITE whose
// connection is gone, because the client sends that one again too.
type WriteOrderer interface {
	WriteTurn(ctx context.Context, filename string, waits func()) (done func(), err error)
}

// DatedWriter is a file that knows which length and date its clients heard before a WRITE.
//
// A client takes a new date for its own doing only when the answer to its WRITE names the
// one before (pre_op_attr, RFC 1813). Else somebody else changed the file: macOS writes out
// all that it holds of it before it answers `ls`, and forgets what it has read. newest says
// whether this is the newest request that gets an answer: macOS ignores the date of others.
type DatedWriter interface {
	WriteAtDated(p []byte, off int64, newest func() bool) (n int, before Heard, err error)
}

// DateTeller is a filesystem whose files get a new date from the server with each WRITE.
// TellDate is asked right before the answer to a WRITE to filename: durable says that the
// WRITE asked to be safe itself, as a COMMIT. before is what the client has to know of the
// file for the date now to be its own doing, and says nothing when somebody else can have
// changed the file.
type DateTeller interface {
	TellDate(filename string, durable bool, newest func() bool) (before Heard, now time.Time)
}

// Heard is what clients know of a file. The zero value says nothing.
type Heard struct {
	Size  int64
	Date  time.Time
	Ctime time.Time
}

func (h Heard) wcc() *FileCacheAttribute {
	if h.Date.IsZero() {
		return nil
	}
	mt := ToNFSTime(h.Date)
	ct := mt
	if !h.Ctime.IsZero() && h.Ctime.UnixNano() > 0 {
		ct = ToNFSTime(h.Ctime)
	}
	return &FileCacheAttribute{Filesize: uint64(h.Size), Mtime: mt, Ctime: ct}
}

// WriteGatherer is a WriteOrderer in which the WRITE that has the turn can take
// those along that wait behind it, and write their bytes with its own in one
// operation.
type WriteGatherer interface {
	WriteOrderer
	// GatherTurn is WriteTurn for a WRITE of data at offset. taken: the WRITE that
	// had the turn before this one wrote these bytes too. The file has them as
	// that one's own, and this one holds no turn.
	GatherTurn(ctx context.Context, filename string, offset uint64, data []byte, waits func()) (done func(), taken bool, err error)
	// WriteAlone reports whether the WRITE of this request, which just failed,
	// had others with it. Its error can then be about their bytes, and it is
	// done once more by itself, with the turn that it still has.
	WriteAlone() bool
	// AnswerEarly gives the file system the way to answer the WRITE that has
	// the turn before its operation ends: when the server has its bytes, and the
	// operation goes on with the bytes of other WRITEs. answer reports whether
	// the client has its answer then. Without it the WRITE is answered when the
	// operation ends.
	AnswerEarly(answer func() bool)
}

func onWrite(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = wccDataErrorFormatter
	var req writeArgs
	if err := xdr.Read(w.req.Body, &req); err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	if len(req.Data) > math.MaxInt32 || req.Count > math.MaxInt32 {
		return &NFSStatusError{NFSStatusFBig, os.ErrInvalid}
	}
	if req.How != uint32(unstable) && req.How != uint32(dataSync) && req.How != uint32(fileSync) {
		return &NFSStatusError{NFSStatusInval, os.ErrInvalid}
	}

	var fs billy.Filesystem
	var path []string
	var writtenCount int
	stability := unstable
	done := func() {}
	defer func() { done() }()
	// early: the client has its answer, and the handler goes on with the bytes of
	// other WRITEs.
	early := false
	if err := followRename(userHandle, req.Handle, func(at billy.Filesystem, name []string) (err error) {
		fs, path = at, name
		if !billy.CapabilityCheck(fs, billy.WriteCapability) {
			return &NFSStatusError{NFSStatusROFS, os.ErrPermission}
		}
		if s, ok := fs.(WriteSenderSetter); ok {
			s.SetWriteSender(senderOf(w.req))
		}
		gatherer, _ := fs.(WriteGatherer)
		if o, ok := fs.(WriteOrderer); ok {
			var turn func()
			var taken bool
			var err error
			if gatherer != nil {
				turn, taken, err = gatherer.GatherTurn(ctx, fs.Join(path...), req.Offset, req.bytes(), w.slot.leave)
			} else {
				turn, err = o.WriteTurn(ctx, fs.Join(path...), w.slot.leave)
			}
			if err != nil {
				return nfsStatusErrorFrom(err)
			}
			if taken {
				writtenCount = len(req.bytes())
				dataXferCount.Add(1)
				// The server has the bytes, as durable as the WRITE asked.
				stability = writeStability(req.How)
				return nil
			}
			done = turn
			if err := w.slot.comeBack(ctx); err != nil {
				return &NFSStatusError{NFSStatusJukebox, err}
			}
			if gatherer != nil && req.How == uint32(unstable) {
				gatherer.AnswerEarly(func() bool {
					if early || writeReply(w, fs, path, len(req.bytes()), unstable) != nil || w.answerNow(ctx) != nil {
						return early
					}
					early = true
					dataXferCount.Add(1)
					// It is no request that can hang any more, and it needs no
					// place among the WRITEs that run: the lanes to the server
					// bound it (nfs/engine_inplace.go).
					w.slot.leave()
					return true
				})
			}
		}
		writtenCount, stability, err = writeOnce(ctx, w, fs, fs.Join(path...), &req)
		if err != nil && !early && gatherer != nil && gatherer.WriteAlone() && !tryLater(err) {
			writtenCount, stability, err = writeOnce(ctx, w, fs, fs.Join(path...), &req)
		}
		if early {
			if err != nil {
				Log.Errorf("write: after its answer, the operation of %s ended with: %v", fullPathOf(fs, path), err)
			}
			return nil // the client has "done" for these bytes, and the server has them
		}
		if err != nil {
			done() // not while the reason is looked for
			done = func() {}
		}
		return err
	}); err != nil {
		return err
	}
	if early {
		return nil
	}

	return writeReply(w, fs, path, writtenCount, stability)
}

func fullPathOf(fs billy.Filesystem, path []string) string {
	if fs == nil {
		return ""
	}
	return fs.Join(path...)
}

// bytes is what the request writes.
func (req *writeArgs) bytes() []byte {
	return req.Data[:min(int(req.Count), len(req.Data))]
}

// writeOnce writes the request's bytes to the file at fullPath, as durable as the
// request asks.
func writeOnce(ctx context.Context, w *response, fs billy.Filesystem, fullPath string, req *writeArgs) (int, writeStability, error) {
	if a, ok := fs.(WriteAnnouncer); ok {
		a.AnnounceWrite(req.Offset, min(req.Count, uint32(len(req.Data))))
	}

	if g, ok := fs.(PlaceGiver); ok && w.slot != nil {
		g.GivePlace(w.slot.leave, func() error { return w.slot.comeBack(ctx) })
	}

	// now the actual op.
	file, err := fs.OpenFile(fullPath, os.O_RDWR, 0644)
	if err != nil {
		// A WRITE RPC can be the moment the spool's capacity cap trips
		// (handler OpenFile → spool.OpenWrite → ErrSpoolFull, which
		// wraps syscall.ENOSPC). That must surface as NFS3ERR_NOSPC,
		// not EACCES. Everything else keeps the legacy Access mapping.
		if errors.Is(err, syscall.ENOSPC) {
			return 0, unstable, &NFSStatusError{NFSStatusNoSPC, err}
		}
		// A trailing WRITE (classically a faststart moov seek-back at the very
		// end of an export) can hit a just-finalized entry that is still
		// draining; handler OpenFile → spool.OpenWrite returns ErrSpoolBusy
		// (wraps pin.ErrSpoolBusy). Map it to the RETRYABLE NFS3ERR_JUKEBOX — as
		// its contract promises — so the client backs off and retries (the drain
		// evicts the shadow within a copy) instead of a hard EACCES that aborts
		// the export at its final write ("connection interrupted").
		if pin.IsSpoolBusy(err) {
			recordJukebox(inflightOpName(w.req))
			return 0, unstable, &NFSStatusError{NFSStatusJukebox, err}
		}
		if errors.Is(err, ErrNameBusy) {
			Log.Infof("WRITE %q open deferred (busy): %v", fullPath, err)
		} else {
			Log.Errorf("write OpenFile failed: path=%s off=%d err=%v", fullPath, req.Offset, err)
		}
		return 0, unstable, nfsStatusErrorFrom(err)
	}
	end := req.Count
	if len(req.Data) < int(end) {
		end = uint32(len(req.Data))
	}

	// QA-14 fix (2026-05-17): use WriteAt(data, offset) instead of
	// Seek+Write. Seek+Write is TWO separate syscalls that share the
	// fd's internal position. Under concurrent dispatch (iter 1's
	// change in 691f550), two parallel WRITE RPCs hitting the same
	// pooled fd would race on the offset: RPC_A.Seek(0) +
	// RPC_B.Seek(1MB) + RPC_A.Write + RPC_B.Write interleaves
	// chaotically and writes both RPC payloads at the WRONG offsets.
	// Result: file ends up at the right total size but with bytes
	// shuffled — the exact "size right, content wrong" pattern
	// QA-14 documented.
	//
	// WriteAt(p, off) is a single atomic positioned write (pwrite(2)
	// on Unix) — no fd-internal offset involved, no race possible.
	// billy.File doesn't require WriteAt, so we type-assert to
	// io.WriterAt. Our handler's writeFile implements it (see
	// nfs/handler.go:1112); billyFile embeds *os.File which has
	// WriteAt natively. The fallback path covers the contract.
	var writtenCount int
	if dw, ok := file.(DatedWriter); ok {
		writtenCount, w.before, err = dw.WriteAtDated(req.Data[:end], int64(req.Offset), w.newest)
	} else if wa, ok := file.(io.WriterAt); ok {
		writtenCount, err = wa.WriteAt(req.Data[:end], int64(req.Offset))
	} else {
		// Fallback for billy.File implementations without WriteAt.
		// NOT race-safe — but the only callers we care about
		// (writeFile, billyFile) both implement WriterAt. Logging
		// this branch so a regression is visible.
		Log.Errorf("write fallback: file %T missing WriteAt — RACE-PRONE; offset=%d", file, req.Offset)
		if req.Offset > 0 {
			if _, err := file.Seek(int64(req.Offset), io.SeekStart); err != nil {
				// Phase-1 BUG 2: every error return after a successful
				// OpenFile must Close — a dropped handle leaks the spool
				// entry's refcount and the entry never finalizes/drains.
				_ = file.Close()
				return 0, unstable, &NFSStatusError{NFSStatusIO, err}
			}
		}
		writtenCount, err = file.Write(req.Data[:end])
	}
	if err != nil {
		if pin.IsSpoolBusy(err) {
			recordJukebox(inflightOpName(w.req)) // it waits for room, for minutes perhaps
		} else {
			Log.Errorf("Error writing: %v", err)
		}
		_ = file.Close() // Phase-1 BUG 2: see Seek-error comment above
		// nfsStatusErrorFrom instead of a hard NFSStatusIO so a full
		// write spool (nfs.ErrSpoolFull wraps syscall.ENOSPC) reaches
		// the client as NFS3ERR_NOSPC — "disk full", actionable —
		// rather than a generic I/O error. Unmatched errors still IO.
		return 0, unstable, nfsStatusErrorFrom(err)
	}
	if err := file.Close(); err != nil {
		Log.Errorf("error closing: %v", err)
		return 0, unstable, writeRefusalStatus(err, NFSStatusIO)
	}
	if writtenCount > 0 {
		// [JM6] Mark data-transfer activity so the keep-awake assertion
		// holds for the duration of a copy. This is the data-loss-critical
		// path: a system sleep mid-write drops the loopback NFS server and
		// aborts the Finder copy ("device disappeared").
		dataXferCount.Add(1)
	}

	stability, err := stableWrite(fs, fullPath, req)
	if err != nil {
		return 0, unstable, err
	}
	return writtenCount, stability, nil
}

// stableWrite honors the requested write stability. UNSTABLE (the default, and
// what macOS uses for buffered copies) defers durability to a later COMMIT. But
// if the client asked for DATA_SYNC/FILE_SYNC it expects these bytes durable
// NOW, so force the spool fsync barrier before acking that stability —
// otherwise we'd claim a durability level we didn't provide and a power loss
// would lose acknowledged data.
func stableWrite(fs billy.Filesystem, fullPath string, req *writeArgs) (writeStability, error) {
	if req.How == uint32(unstable) {
		return unstable, nil
	}
	var cErr error
	if c, ok := fs.(StableWriter); ok {
		cErr = c.CommitWrite(fullPath)
	} else if c, ok := fs.(Committer); ok {
		cErr = c.CommitFile(fullPath)
	}
	if cErr != nil {
		return unstable, writeRefusalStatus(cErr, NFSStatusIO)
	}
	return writeStability(req.How), nil
}

func writeReply(w *response, fs billy.Filesystem, path []string, writtenCount int, stability writeStability) error {
	// [JM5] Use pooled response buffer instead of allocating.
	writer := getResponseBuffer()
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	before, now := w.before, time.Time{}
	if t, ok := fs.(DateTeller); ok && before.Date.IsZero() {
		before, now = t.TellDate(fs.Join(path...), stability != unstable, w.newest)
	}
	attrs := tryStat(fs, path)
	if !now.IsZero() && (attrs == nil || attrs.Mtime != ToNFSTime(now)) {
		before = Heard{} // the date moved again since: this one is not its successor
	}
	if err := WriteWcc(writer, before.wcc(), attrs); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := xdr.Write(writer, uint32(writtenCount)); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := xdr.Write(writer, stability); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := xdr.Write(writer, w.Server.ID); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	writeErr := w.Write(writer.Bytes())
	putResponseBuffer(writer)
	if writeErr != nil {
		return &NFSStatusError{NFSStatusServerFault, writeErr}
	}
	return nil
}
