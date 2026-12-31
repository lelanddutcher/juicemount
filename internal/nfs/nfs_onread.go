package nfs

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

type nfsReadArgs struct {
	Handle []byte
	Offset uint64
	Count  uint32
}

type nfsReadResponse struct {
	Count uint32
	EOF   uint32
	Data  []byte
}

// MaxRead is the advertised largest buffer the server is willing to read
const MaxRead = 1 << 24

// CheckRead is a size where - if a request to read is larger than this,
// the server will stat the file to learn it's actual size before allocating
// a buffer to read into.
const CheckRead = 1 << 15

// [JM6] subreadSize is the granularity at which a single NFS READ RPC is
// subdivided internally before checking the per-RPC deadline. The kernel
// NFS client gives the server a bounded window (with the macOS NFS mount
// flags we use, timeo=10 deciseconds × retrans=2 = ~3 s) before reporting
// EIO to the caller. If a single ReadAt for the full requested chunk
// blocks longer than that (e.g., JuiceFS fetching cold blocks from MinIO),
// the user's `cat`/`dd`/NLE-scrub hits "Operation timed out" — which is
// exactly what reproduced 2026-05-16 against a cold 5 GB file.
//
// Splitting into 256 KiB sub-reads lets us check the deadline between
// sub-reads and respond with whatever bytes we have so far when the
// budget is exhausted. NFS protocol allows short reads (RFC 1813 §3.3.6):
// the client uses the returned Count to know how much it got and reissues
// for the remainder. This effectively spreads cold-fetch latency across
// multiple kernel RPCs, none of which exceed the kernel's per-RPC budget.
//
// 256 KiB is the default/slow-link floor: small enough to bound cold-fetch
// overshoot on slow/medium/metered links and preserve the 3 ms throughput
// sampler floor (~85 MiB/s) on ClassMedium. On ClassFast links or when a
// FileHandle advertises local/warm offsets via SubreadSizer, effectiveSubreadSize
// raises the per-subread cap up to maxSubreadSize (1 MiB) to cut round-trips.
// Set JM_NFS_SUBREAD_ADAPTIVE=0 to pin all reads to subreadSize (256 KiB).
const subreadSize = 256 * 1024

// maxSubreadSize caps a single sub-read at 1 MiB (used on ClassFast links
// or when a FileHandle advertises a warm/local offset via SubreadSizer).
const maxSubreadSize = 1 << 20

// SubreadSizer allows a FileHandle to advertise its preferred sub-read
// granularity for a given read offset (e.g. 1 MiB for local spool or
// verified SSD cache hits even on a slow link). Values <= 0 fall back
// to link-class sizing; positive values are clamped to [subreadSize, maxSubreadSize].
// Disabled when JM_NFS_SUBREAD_ADAPTIVE=0.
type SubreadSizer interface {
	SubreadSize(offset int64) int
}

// effectiveSubreadSize returns the adaptive sub-read cap for fh at offset.
// It checks the JM_NFS_SUBREAD_ADAPTIVE=0 kill-switch first, then SubreadSizer,
// and only queries netprofile.Default().Class() when falling back to link class.
func effectiveSubreadSize(fh interface{}, offset int64) int {
	return effectiveSubreadSizeWithClass(fh, offset, func() netprofile.LinkClass {
		return netprofile.Default().Class()
	})
}

func effectiveSubreadSizeWithClass(fh interface{}, offset int64, classFn func() netprofile.LinkClass) int {
	if os.Getenv("JM_NFS_SUBREAD_ADAPTIVE") == "0" {
		return subreadSize
	}
	if s, ok := fh.(SubreadSizer); ok {
		if n := s.SubreadSize(offset); n > 0 {
			if n < subreadSize {
				return subreadSize
			}
			if n > maxSubreadSize {
				return maxSubreadSize
			}
			return n
		}
	}
	if classFn != nil && classFn() == netprofile.ClassFast {
		return maxSubreadSize
	}
	return subreadSize
}

// [JM6] subreadDeadline is the wall-clock budget for a single NFS READ
// RPC's handler-side work. Must be strictly less than the kernel's
// per-RPC timeout (~3 s on macOS with our mount opts) so we always
// surrender voluntarily rather than have the kernel surface EIO.
//
// 2 s gives 1 s of headroom over kernel timeo*retrans, and is long enough
// to absorb 1-2 MinIO round-trips for cold blocks while preventing the
// "stuck on one chunk for 4 s" failure mode we instrumented.
const subreadDeadline = 2 * time.Second

// [JM5] Pool for READ data buffers to avoid per-RPC allocation.
// The default capacity covers the common case (1MB rsize).
var readDataPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, 1<<20) // 1MB
		return &buf
	},
}

// smallReadData: a READ of at most this many bytes does not take a buffer of
// 1 MiB from readDataPool.
const smallReadData = 256 << 10

// readData is the buffer for the bytes of one READ. giveBack is nil when it is
// not from the pool.
func readData(count uint32) (data []byte, giveBack func()) {
	if count <= smallReadData || count > 1<<20 {
		return make([]byte, count), nil
	}
	bufPtr := readDataPool.Get().(*[]byte)
	return (*bufPtr)[:count], func() { readDataPool.Put(bufPtr) }
}

// offlineReadRefusal maps an offline-refused READ to the right NFS status for
// offline-transition resilience (task #71). A cold/un-pinned read can be refused
// with pin.ErrOfflineNotAvailable at ANY of three points in onRead — the per-RPC
// fs.Open, the size-clamp fs.Stat, or fh.ReadAt — and all three must behave the
// same. An IN-FLIGHT read (the client is mid-file → Offset>0) caught by an
// offline transition (a manual toggle OR a sustained-outage auto-offline) returns
// NFS3ERR_JUKEBOX within a bounded grace window: the hard-mounted client holds
// the RPC and retries, so when offline lifts the read resumes seamlessly and the
// copy survives. A brand-new cold read (Offset==0), or one past the window,
// returns terminal NXIO so deliberate offline browsing of un-cached media fails
// fast ("not available offline") and an in-flight read never hangs forever. NXIO
// (not Access/IO) preserves the kernel's file-handle cache across the gap so the
// file reappears without a remount. JUKEBOX is counted so the storm detector
// (inflight.go) isn't blinded during a transition with many in-flight reads.
func offlineReadRefusal(offset uint64, w *response, err error) *NFSStatusError {
	if offset > 0 && pin.WithinOfflineReadStallWindow() {
		recordJukebox(inflightOpName(w.req))
		return &NFSStatusError{NFSStatusJukebox, err}
	}
	return &NFSStatusError{NFSStatusNXIO, err}
}

func onRead(ctx context.Context, w *response, userHandle Handler) error {
	if nfsTrace {
		return onReadWithOpenTrace(ctx, w, userHandle, true, Log.Infof)
	}
	return onReadWithOpenTrace(ctx, w, userHandle, false, nil)
}

// onReadWithOpenTrace keeps the optional READ-open diagnostic per call. Tests
// inject a sink without changing the process-wide trace flag or logger.
func onReadWithOpenTrace(ctx context.Context, w *response, userHandle Handler, traceOpen bool, logf func(string, ...interface{})) error {
	w.errorFmt = opAttrErrorFormatter
	var obj nfsReadArgs
	err := xdr.Read(w.req.Body, &obj)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	for try := 0; ; try++ {
		err = readOnce(ctx, w, userHandle, obj, traceOpen, logf)
		if !pin.IsSpoolDrained(err) {
			return err
		}
		// The local copy went away between the open and the read: its upload has
		// just ended. The file is there, on the volume, so open it again. "No
		// such file" would reach the program.
		if try == resolveTries {
			recordJukebox(inflightOpName(w.req))
			return &NFSStatusError{NFSStatusJukebox, err}
		}
	}
}

// readOnce opens the file of one READ and answers it.
func readOnce(ctx context.Context, w *response, userHandle Handler, obj nfsReadArgs, traceOpen bool, logf func(string, ...interface{})) error {
	fs, path, err := userHandle.FromHandle(obj.Handle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}

	name := fs.Join(path...)
	var openStart time.Time
	if traceOpen {
		openStart = time.Now()
	}
	fh, err := fs.Open(name)
	for try := 0; err != nil && os.IsNotExist(err) && try < resolveTries; try++ {
		// Another client renamed it since the handle was resolved.
		now, moved, rerr := resolveAgain(userHandle, obj.Handle, path)
		if rerr != nil {
			return &NFSStatusError{NFSStatusStale, rerr}
		}
		if !moved {
			break
		}
		path, name = now, fs.Join(now...)
		fh, err = fs.Open(name)
	}
	if traceOpen {
		result := "ok"
		if err != nil {
			result = "error"
		}
		logf("TRACE read open xid=%d path=%q offset=%d count=%d elapsed_ms=%d result=%s err=%v",
			w.req.xid, name, obj.Offset, obj.Count, time.Since(openStart).Milliseconds(), result, err)
	}
	if err != nil {
		if os.IsNotExist(err) {
			return &NFSStatusError{NFSStatusNoEnt, err}
		}
		// Offline-refused open of an un-pinned file (the DOMINANT cold-read
		// refusal point — onRead re-opens per RPC): stall an in-flight read,
		// fail-fast a fresh cold read. Was NFSStatusAccess (EACCES) → "you don't
		// have permission to access some of the items", which aborted the copy.
		if pin.IsOfflineNotAvailable(err) {
			return offlineReadRefusal(obj.Offset, w, err)
		}
		return readTransientStatusError(w, err)
	}
	defer fh.Close()
	if asker, ok := fh.(serverAsker); ok {
		if ask := asker.ServerQuestion(obj.Offset, obj.Count); ask != nil {
			w.slot.leave()
			if err := ask(); err != nil {
				return readTransientStatusError(w, err) // this answer needs no place
			}
			if err := comeBackToRead(ctx, w); err != nil {
				return err
			}
		}
	}
	if giver, ok := fh.(ReadPlaceGiver); ok {
		giver.GiveReadPlace(w.slot.leave)
	}
	var checkReadAdmission func() error
	if provider, ok := fh.(readAdmissionProvider); ok {
		check, release, err := provider.BeginReadAdmission()
		if err != nil {
			return readTransientStatusError(w, err)
		}
		if release != nil {
			defer release()
		}
		checkReadAdmission = check
	}

	resp := nfsReadResponse{}
	// A qualified resident range can establish the local snapshot boundary
	// before the wide-read size clamp asks the backing descriptor for its size.
	// Preparation is all-or-nothing; a miss preserves the ordinary fallback.
	var prepared *ResidentRead
	if provider, ok := fh.(residentReadPreparer); ok && obj.Count > 0 && obj.Offset <= math.MaxInt64 {
		prepared, err = provider.PrepareResidentRead(obj.Offset, obj.Count)
		if err != nil {
			return readAdmissionStatusError(w, err)
		}
		if prepared != nil {
			limit := uint64(obj.Count)
			if limit > MaxRead {
				limit = MaxRead
			}
			if prepared.Size < 0 || prepared.Check == nil || uint64(len(prepared.Data)) > limit ||
				(obj.Offset >= uint64(prepared.Size) && len(prepared.Data) != 0) ||
				(obj.Offset < uint64(prepared.Size) &&
					(len(prepared.Data) == 0 || uint64(len(prepared.Data)) != uint64(prepared.Size)-obj.Offset)) {
				return &NFSStatusError{NFSStatusIO, syscall.EIO}
			}
		}
	}
	// A complete body is terminal evidence even for a small or zero-count
	// request. CachedInfo and fs.Stat may instead describe a stale mirror or
	// an active spool's high-water, so keep their allocation size separate.
	var terminalSize int64
	var haveTerminal bool
	if cached, ok := fh.(completeCachedSizer); ok {
		terminalSize, haveTerminal, err = cached.CompleteCachedSize()
		if err != nil {
			return readAdmissionStatusError(w, err)
		}
	}
	if prepared != nil {
		terminalSize, haveTerminal = prepared.Size, true
		obj.Count = uint32(len(prepared.Data))
	}

	// QA-31 (2026-05-25): fast-path the size-clamp via the handle's cached
	// info when available. The legacy fs.Stat path went through JM's
	// Stat() which contains a 2-second-budgeted FUSE Lstat for the
	// phantom-purge gate — a fixed per-RPC cost that dominated read
	// throughput on cached files. Cached size is a snapshot from Open
	// time; a stale HIGH-or-equal value only causes a benign short read
	// (clients reissue). A stale ZERO is NOT benign — see the size>0 guard.
	if prepared == nil && obj.Count > CheckRead {
		size, haveSize := terminalSize, haveTerminal
		if cp, ok := fh.(CachedInfoProvider); ok {
			// Trust the open-time snapshot ONLY when it fully satisfies this
			// request (cs >= end-of-request) — then it cannot truncate, and the
			// QA-31 syscall-free fast path holds. A snapshot SHORT of the request
			// is NOT trusted: that is either the size-0 drain-tail window or a
			// stale-LOW metadata-mirror size during an offline->online drain burst
			// (task #65), where the mirror lags the backend; trusting it would
			// SILENTLY truncate the read. A stale-HIGH snapshot is fine — a benign
			// short read, the client reissues.
			if info := cp.CachedInfo(); info != nil {
				if cs := info.Size(); !haveSize && cs > 0 && obj.Offset <= uint64(cs) && uint64(cs)-obj.Offset >= uint64(obj.Count) {
					size = cs
					haveSize = true
				}
			}
		}
		if !haveSize {
			if actual, ok := fh.(authoritativeSizer); ok {
				var err error
				size, err = actual.AuthoritativeSize()
				if err != nil {
					if pin.IsOfflineNotAvailable(err) {
						return offlineReadRefusal(obj.Offset, w, err)
					}
					return readTransientStatusError(w, err)
				}
				haveSize = true
				terminalSize, haveTerminal = size, true
			}
		}
		if !haveSize {
			// task #65: the snapshot would truncate. Get the AUTHORITATIVE size by
			// fstat'ing the open FUSE fd — the backend always holds the complete
			// file once drained, even when the metadata mirror is stale-LOW. Only
			// reached on the short-snapshot slow path, so steady-state cached reads
			// keep the QA-31 fast path. Bounded against a FUSE wedge inside LiveSize.
			if ls, ok := fh.(liveSizer); ok {
				if lv, ok2 := ls.LiveSize(); ok2 && lv >= 0 {
					size = lv
					haveSize = true
					terminalSize, haveTerminal = lv, true
				}
			}
		}
		if !haveSize {
			info, err := fs.Stat(fs.Join(path...))
			if err != nil {
				if pin.IsOfflineNotAvailable(err) {
					return offlineReadRefusal(obj.Offset, w, err)
				}
				return readTransientStatusError(w, err)
			}
			size = info.Size()
		}
		// QA-31 HIGH-2 fix: explicit EOF-at-or-past-end handling. Without
		// this, uint64(size)-obj.Offset underflows when Offset > size,
		// producing a huge spurious Count that downstream clamps to
		// MaxRead and wastes a 16 MiB allocation per such RPC. RFC 1813
		// §3.3.6: server should return zero-length result when reading
		// at or past EOF.
		if size >= 0 && obj.Offset >= uint64(size) {
			// EOF-at-or-past-end. Post-#85 `size` is the spool's WRITTEN high-water
			// (writtenEnd), DECOUPLED from the contiguous readable prefix. So a
			// not-yet-filled in-flight hole (off in [cend,wend), writer active) has
			// off < size and does NOT enter this branch — its JUKEBOX hold is now
			// enforced authoritatively in spoolReadFile.ReadAt (ErrSpoolIncomplete
			// → JUKEBOX at the ioErr conversion below). This IncompleteAt gate is
			// retained only as a defensive backstop for the off>=size path; for a
			// still-arriving file IncompleteAt returns false there (off>=wend), so
			// it no longer fires for spool holes — kept lest a future size source
			// regress `size` back to the contiguous prefix (task #65).
			if ir, ok := fh.(incompleteReader); ok && obj.Offset <= math.MaxInt64 && ir.IncompleteAt(int64(obj.Offset)) {
				recordJukebox(inflightOpName(w.req))
				return &NFSStatusError{NFSStatusJukebox, pin.ErrSpoolIncomplete}
			}
			// A fallback Stat may be a stale SQL mirror. It cannot suppress
			// a positive read: ReadAt must establish EOF or return actual bytes.
			// Otherwise an exact-end client can loop on zero bytes with EOF=0.
			if haveSize {
				obj.Count = 0
			}
		} else if haveSize && size >= 0 && obj.Offset <= math.MaxInt64 && size-int64(obj.Offset) < int64(obj.Count) {
			obj.Count = uint32(size - int64(obj.Offset))
		}
	}
	// The NFS offset is unsigned; a trusted at/past-end request must not
	// wrap into a negative ReaderAt offset, including small/zero-count reads.
	if haveTerminal && terminalSize >= 0 && obj.Offset >= uint64(terminalSize) {
		obj.Count = 0
	}
	if obj.Count > 0 && obj.Offset > math.MaxInt64 {
		return &NFSStatusError{NFSStatusInval, os.ErrInvalid}
	}
	if obj.Count > MaxRead {
		obj.Count = MaxRead
	}

	// [JM5] Use pooled buffer for read data when it fits the common 1MB case.
	// A small READ gets a buffer of its own length. Hundreds of them can wait
	// for a far server at the same moment (ReadPlaceGiver), and each would keep
	// 1 MiB of the pool.
	data, giveBack := readData(obj.Count)
	resp.Data = data
	if giveBack != nil {
		defer giveBack()
	}

	// [JM6] Subdivided read with per-RPC wall-clock budget. See
	// subreadSize and subreadDeadline at file top for rationale.
	//
	// Loop invariants:
	//   cnt counts bytes actually copied into resp.Data so far.
	//   start is the wall-clock origin for the deadline check.
	//
	// Termination cases:
	//   - reached obj.Count: full request fulfilled, normal response.
	//   - real I/O error from fh.ReadAt: propagate as NFSStatusIO.
	//   - EOF from fh.ReadAt: mark resp.EOF and stop early.
	//   - short read from fh.ReadAt: pass the short count through;
	//     the client will reissue at offset+cnt for the rest.
	//   - deadline exceeded between subreads: return what we have;
	//     resp.EOF stays 0 so the client knows more bytes remain.
	cnt := 0
	want := int(obj.Count)
	if prepared != nil {
		copy(resp.Data, prepared.Data)
		cnt = want
	}
	start := time.Now()
	var ioErr error
	hitEOF := false
	trace := ReadTimelineOn()
	subreads := 0
	if trace {
		ReadTimeline("rt nfs read start", "xid", w.req.xid, "path", name, "offset", obj.Offset,
			"count", obj.Count, "prepared", prepared != nil)
		defer func() {
			ReadTimeline("rt nfs read end", "xid", w.req.xid, "path", name, "offset", obj.Offset,
				"count", obj.Count, "returned", cnt, "subreads", subreads, "eof", hitEOF,
				"ms", time.Since(start).Milliseconds(), "err", errString(ioErr))
		}()
	}
	for cnt < want {
		// Deadline check between subreads. We commit to completing
		// the current subread once started — Go file I/O is not
		// interruptible at this level — so the worst-case latency is
		// subreadDeadline + one subread's duration. Default/slow links
		// use subreadSize (256 KiB; ~25 ms overshoot at ~10 MB/s), while
		// ClassFast or SubreadSizer-backed handles scale up to 1 MiB.
		if cnt > 0 && time.Since(start) >= subreadDeadline {
			break
		}
		if uint64(cnt) >= uint64(math.MaxInt64)-obj.Offset {
			hitEOF = true
			break
		}
		subOff := int64(obj.Offset) + int64(cnt)
		remaining := want - cnt
		chunk := remaining
		if maxSpan := math.MaxInt64 - subOff; int64(chunk) > maxSpan {
			chunk = int(maxSpan)
		}
		if chunk > subreadSize {
			if limit := effectiveSubreadSize(fh, subOff); chunk > limit {
				chunk = limit
			}
		}
		var subStart time.Time
		if trace {
			subStart = time.Now()
		}
		n, err := fh.ReadAt(resp.Data[cnt:cnt+chunk], subOff)
		subreads++
		if trace {
			ReadTimeline("rt nfs subread", "xid", w.req.xid, "offset", subOff,
				"len", chunk, "n", n, "ms", time.Since(subStart).Milliseconds(), "err", errString(err))
		}
		if n > 0 {
			cnt += n
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				hitEOF = true
				break
			}
			ioErr = err
			break
		}
		if n < chunk {
			// Underlying ReadAt returned a short count without an
			// error. Pass-through (likely backed by a partial cache
			// hit followed by an EOF or short-cached-block).
			break
		}
	}
	if ioErr != nil {
		// Offline-refused in-flight read → stall+resume; else genuine I/O error.
		// (see offlineReadRefusal — task #71.)
		if pin.IsOfflineNotAvailable(ioErr) {
			return offlineReadRefusal(obj.Offset, w, ioErr)
		}
		// task #65 spool-read sentinels — small reads (≤ CheckRead) reach ReadAt
		// directly, bypassing the size-clamp gate above:
		//   - incomplete in-flight hole → JUKEBOX hold (client retries until the
		//     bytes land), same outcome as the size-clamp path.
		//   - drained+evicted mid-read → the caller opens the file again and gets
		//     the now-drained FUSE copy (GAP A).
		if pin.IsSpoolIncomplete(ioErr) {
			recordJukebox(inflightOpName(w.req))
			return &NFSStatusError{NFSStatusJukebox, ioErr}
		}
		if pin.IsSpoolDrained(ioErr) {
			return ioErr
		}
		if errors.Is(ioErr, syscall.EAGAIN) || errors.Is(ioErr, context.DeadlineExceeded) {
			return readAdmissionStatusError(w, ioErr)
		}
		var statusErr *NFSStatusError
		if errors.As(ioErr, &statusErr) {
			return statusErr
		}
		return &NFSStatusError{NFSStatusIO, ioErr}
	}
	resp.Count = uint32(cnt)
	resp.Data = resp.Data[:resp.Count]
	// A cold complete-body read can establish a proof during ReadAt. Recheck
	// an existing proof as well: a mutation must refuse the response, never
	// combine bytes from one identity with the terminal size of its successor.
	if cached, ok := fh.(completeCachedSizer); ok && prepared == nil {
		size, available, err := cached.CompleteCachedSize()
		if err != nil {
			return readAdmissionStatusError(w, err)
		}
		if available {
			terminalSize, haveTerminal = size, true
		}
	}
	if haveTerminal && terminalSize >= 0 {
		end := uint64(terminalSize)
		reached := obj.Offset >= end || uint64(cnt) >= end-obj.Offset
		if hitEOF && !reached && cnt == 0 {
			return readAdmissionStatusError(w, pin.ErrSpoolIncomplete)
		}
		// A premature backend EOF must not truncate a body whose verified
		// boundary is farther away. Keep valid partial bytes; retry a zero read.
		hitEOF = reached
	}
	if hitEOF {
		resp.EOF = 1
	}
	// [JM5] Use pooled response buffer instead of allocating.
	writer := getResponseBuffer()
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	// QA-31 (2026-05-25): prefer the cached attrs from the open handle
	// over a fresh tryStat. Handles that implement CachedInfoProvider own
	// their descriptor/snapshot attributes: if they cannot supply one, omit
	// post_op_attr instead of issuing a separate path Lstat that could pair
	// this open file's bytes with another file's length and date.
	postAttrs, provided := tryCachedStat(fh, fs.Join(path...))
	if !provided {
		postAttrs = tryStat(fs, path)
	}
	if err := WritePostOpAttrs(writer, postAttrs); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if err := xdr.Write(writer, resp); err != nil {
		putResponseBuffer(writer)
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if checkReadAdmission != nil {
		if err := checkReadAdmission(); err != nil {
			clear(resp.Data)
			putResponseBuffer(writer)
			return readAdmissionStatusError(w, err)
		}
	}
	if prepared != nil && prepared.Check != nil {
		if err := prepared.Check(); err != nil {
			clear(resp.Data)
			putResponseBuffer(writer)
			return readAdmissionStatusError(w, err)
		}
	}
	if cnt == 0 && hitEOF {
		if obs, ok := fh.(eofReadObserver); ok {
			obs.NoteReadEOF(int64(obj.Offset))
		}
	}

	bodyBytes := writer.Bytes()
	writeErr := w.Write(bodyBytes)
	putResponseBuffer(writer)
	if writeErr != nil {
		return &NFSStatusError{NFSStatusServerFault, writeErr}
	}
	if cnt > 0 {
		dataXferCount.Add(1)
	}
	return nil
}

// A complete-cache proof may be revoked before sizing or after the body has
// been read. Both boundaries need the same retry semantics as a held subread.
func readAdmissionStatusError(w *response, err error) error {
	if pin.IsSpoolIncomplete(err) {
		recordJukebox(inflightOpName(w.req))
		return &NFSStatusError{NFSStatusJukebox, err}
	}
	return readTransientStatusError(w, err)
}

// A metadata timeout is retryable for READ alone. Other procedures retain the
// generic errno conversion, and non-transient READ errors keep their status.
func readTransientStatusError(w *response, err error) error {
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, context.DeadlineExceeded) {
		recordJukebox(inflightOpName(w.req))
		return &NFSStatusError{NFSStatusJukebox, err}
	}
	return nfsStatusErrorFrom(err)
}
