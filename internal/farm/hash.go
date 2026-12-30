package farm

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"

	"github.com/zeebo/xxh3"
)

// sampleWindow is how many bytes we read from each of the head and tail when
// content-hashing. A sampled hash (size + head + tail) is the right tradeoff for
// large media: full-file hashing a multi-GB camera original to stamp a thumbnail
// is wasteful, and media is effectively immutable once written (cameras/NLEs
// write a new file, they don't edit bytes in place). The size term catches
// truncation/append; head+tail catch header/trailer rewrites (e.g. moov atom
// relocation). For the slices where a stale derivative would actively mislead
// (AI embeddings, proxies), a full-file hash can be layered later behind the
// same source_hash field — the wire contract is identical.
const sampleWindow = 1 << 20 // 1 MiB

// SampleHash returns the xxh3 (64-bit, 16 hex chars — matching the contract's
// source_hash style) of size‖head‖tail. The producer writes this same value as
// both the asset's source_hash AND each derivative's hash, so a consumer's
// hash==source_hash gate is exact by construction.
func SampleHash(path string, size int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return SampleHashFile(f, size)
}

// SampleHashFile applies the portable derivative hash recipe to an already
// opened regular file. Keeping the descriptor held lets commit journals bind a
// receipt to the exact staged/final proxy bytes without re-resolving a path
// that another process could replace between validation and hashing.
func SampleHashFile(f *os.File, size int64) (string, error) {
	if f == nil {
		return "", fmt.Errorf("samplehash: nil file")
	}
	return SampleHashReader(f, size)
}

// SampleHashReader is the same recipe for a file that has no descriptor here.
func SampleHashReader(f io.ReaderAt, size int64) (string, error) {
	if size < 0 {
		return "", fmt.Errorf("samplehash: negative size %d", size)
	}

	h := xxh3.New()
	var sz [8]byte
	binary.LittleEndian.PutUint64(sz[:], uint64(size))
	_, _ = h.Write(sz[:])

	head := sampleWindow
	if int64(head) > size {
		head = int(size)
	}
	if head > 0 {
		buf := make([]byte, head)
		// A real I/O error MUST surface: silently hashing a short/zero-padded
		// buffer would yield a different hash than a clean re-read of the same
		// bytes, which then fails the consumer's hash==source_hash gate on a
		// perfectly valid derivative. ErrUnexpectedEOF here means the file
		// shrank between Stat and read (TOCTOU) — also an error worth surfacing.
		if _, err := f.ReadAt(buf, 0); err != nil {
			return "", fmt.Errorf("samplehash read head: %w", err)
		}
		_, _ = h.Write(buf)
	}
	// Tail only when it wouldn't overlap the head (file bigger than 2 windows).
	if size > int64(2*sampleWindow) {
		buf := make([]byte, sampleWindow)
		if _, err := f.ReadAt(buf, size-int64(sampleWindow)); err != nil {
			return "", fmt.Errorf("samplehash read tail: %w", err)
		}
		_, _ = h.Write(buf)
	}
	return fmt.Sprintf("%016x", h.Sum64()), nil
}
