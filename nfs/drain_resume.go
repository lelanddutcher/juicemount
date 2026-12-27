package nfs

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Resuming an upload that wrote into the destination.
//
// An in-place upload empties the server file and then copies this Mac's bytes
// from the start. When it stops half way, the row holds a claim on the inode.
// The inode alone does not prove that only this row wrote the file since then:
// another client can edit it in place while this Mac is away. So a retry
// writes only where it can account for every byte on the server:
//
//	the file as it was before the first write  rewrite from the start
//	an empty file                               rewrite from the start
//	the file as this row's finished upload left it
//	                                            nothing, or a rewrite when the
//	                                            application saved again since
//	a start of this Mac's copy                  continue after it
//	a whole version that an upload of this row sent
//	                                            the whole new one takes its place
//	                                            (replacesOwn), or a rewrite
//	anything else                               conflict copy; not one byte changes
//
// Only the last three cases read from the server: at most what an earlier
// attempt sent, and once more for its checksum. The comparison stops at the first
// difference, and what it proves is not sent again.

// ownBytes is the result of reading the destination. It speaks for the file
// identity it was made for (st) and for no other.
type ownBytes struct {
	st     unix.Stat_t
	valid  bool
	landed bool   // an atomic save that already has its name
	sent   bool   // the file is an earlier save of this Mac, which an atomic save replaces
	keep   int64  // the server's bytes [0,keep) are this row's
	whole  bool   // the file is a whole version that an upload of this row sent
	shown  bool   // the file is the version that this Mac showed (shown_version.go)
	why    string // not this row's bytes: the reason for the conflict copy
	// changing: no comparison ended before the file changed again. Then why
	// holds for the file as it is at any time.
	changing bool
}

func (o *ownBytes) covers(st *unix.Stat_t) bool {
	return o.changing || o.valid && o.st.Ino == st.Ino && o.st.Size == st.Size &&
		o.st.Mtim.Nano() == st.Mtim.Nano() && o.st.Ctim.Nano() == st.Ctim.Nano()
}

// ownBytesProofLimit bounds how often one attempt starts the comparison again
// because the file changed under it.
const ownBytesProofLimit = 3

var errDestinationChanging = errors.New("the destination changes while its bytes are compared")

// claimedByRow reports whether st is the file this row claimed. A complete
// stage that this row installed is adopted without reading it, and a
// derivative follows its own overwrite rules.
func claimedByRow(row *metadata.SpoolRow, base metadata.SpoolBase, st *unix.Stat_t, tainted bool) bool {
	return base.Kind == metadata.SpoolBaseClaimed && !tainted && !isDerivativePath(row.NFSPath) &&
		st.Mode&unix.S_IFMT == unix.S_IFREG && uint64(st.Ino) == base.Ino && !stagedClaimAdoptable(row, base, st, tainted)
}

// claimedOriginal reports whether st is still the file that the claim describes:
// as it was before this row's first write to it (the app stopped between the
// claim and the truncate), or as this row's finished upload left it.
func claimedOriginal(base metadata.SpoolBase, st *unix.Stat_t) bool {
	return base.MtimeNs != 0 && base.CtimeNs != 0 && st.Size == base.Len &&
		st.Mtim.Nano() == base.MtimeNs && st.Ctim.Nano() == base.CtimeNs
}

// proveOwnBytes reads dest, so the caller must not hold the name's lease: a
// long read would block every operation on the name.
func (d *Drainer) proveOwnBytes(rt drainRoute, row *metadata.SpoolRow, base metadata.SpoolBase, dest string, st unix.Stat_t) (ownBytes, error) {
	own := ownBytes{st: st, valid: true}
	if d.blocksDecide(base, &st) {
		var err error
		own.shown, err = d.isShownVersion(row, base, &st)
		return own, err
	}
	why, err := d.bytesNow(rt, row, dest, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
	if err != nil {
		return ownBytes{}, err
	}
	if why != "" {
		own.why = why
		return own, nil
	}
	if base.Kind == metadata.SpoolBaseReplace {
		if own.landed, own.sent, err = d.ownReplaced(rt, row, base, dest, &st); err != nil {
			return ownBytes{}, err
		}
		return own, nil
	}
	if st.Size <= row.Size {
		same, err := d.serverStartsLocalCopy(rt, dest, row.SpoolFile, st.Size)
		if err != nil {
			return ownBytes{}, err
		}
		if same {
			own.keep = st.Size
			if base.Carried(st.Size, nil) { // these bytes are here too
				sum, err := hashStart(row.SpoolFile, st.Size)
				if err != nil {
					return ownBytes{}, err
				}
				own.whole = base.Carried(st.Size, sum)
			}
			return own, nil
		}
	}
	// The application saved into the row after an upload of it: the server's file
	// is then the version that this upload sent, and it may be rewritten.
	if !base.CarriedOnly(row.SHA256) && base.Carried(st.Size, nil) {
		sum, _, err := d.nsHashFile(rt, dest)
		if err != nil {
			return ownBytes{}, err
		}
		if base.Carried(st.Size, sum) {
			own.whole = true
			return own, nil
		}
	}
	own.why = "the file changed after this drain started writing it"
	return own, nil
}

// serverStartsLocalCopy reports whether the first size bytes of local are
// exactly the size bytes of dest.
func (d *Drainer) serverStartsLocalCopy(rt drainRoute, dest, local string, size int64) (bool, error) {
	mine, err := os.Open(local)
	if err != nil {
		return false, err
	}
	defer mine.Close()
	theirs, err := d.nsOpenRead(rt, dest)
	if err != nil {
		return false, err
	}
	defer theirs.Close()
	a, b := make([]byte, 1<<20), make([]byte, 1<<20)
	for off := int64(0); off < size; {
		n := int(min(int64(len(a)), size-off))
		if got, err := mine.ReadAt(a[:n], off); got != n {
			return false, fmt.Errorf("read the local copy at %d: %w", off, err)
		}
		if got, err := theirs.ReadAt(b[:n], off); got != n {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return false, fmt.Errorf("read the destination at %d: %w", off, err)
		}
		if !bytes.Equal(a[:n], b[:n]) {
			return false, nil
		}
		off += int64(n)
	}
	return true, nil
}

// replaceMayHaveLanded reports whether the replacing rename of an atomic save
// can already have landed: the app stopped between that rename and the record
// of it. The name then holds another inode with this save's length;
// proveOwnBytes compares the checksum. Without this check the save would
// conflict with itself. The date does not decide: an application can have set
// another one since.
func replaceMayHaveLanded(row *metadata.SpoolRow, base metadata.SpoolBase, st *unix.Stat_t) bool {
	return base.Kind == metadata.SpoolBaseReplace && st.Mode&unix.S_IFMT == unix.S_IFREG && uint64(st.Ino) != base.Ino &&
		st.Size == row.Size && len(row.SHA256) == sha256.Size
}

// startDrainWriteAt cuts f to keep bytes and puts the next Write there.
func startDrainWriteAt(f drainWriteFile, keep int64) error {
	if err := f.Truncate(keep); err != nil {
		return err
	}
	switch w := f.(type) {
	case *os.File:
		_, err := w.Seek(keep, io.SeekStart)
		return err
	case *engineWriteFile:
		w.mu.Lock()
		w.pos = keep
		w.mu.Unlock()
		return nil
	}
	if keep != 0 {
		return fmt.Errorf("resume at %d: unsupported destination %T", keep, f)
	}
	return nil
}

// resumeWriter drops the first skip bytes: they are on the server already.
// The caller still reads and hashes them, so the checksum covers the whole
// local file.
type resumeWriter struct {
	durableSyncWriter
	skip int64
}

func (w *resumeWriter) Write(p []byte) (int, error) {
	n := int(min(w.skip, int64(len(p))))
	w.skip -= int64(n)
	if n == len(p) {
		return n, nil
	}
	m, err := w.durableSyncWriter.Write(p[n:])
	return n + m, err
}

func (w *resumeWriter) Sync() error {
	if w.skip > 0 {
		return nil // nothing written yet
	}
	return w.durableSyncWriter.Sync()
}
