package nfs

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
)

// errHashOff ends a checksum that nobody needs any more.
var errHashOff = errors.New("the checksum is not needed any more")

// hashStart returns the checksum of the first size bytes of the file at path.
func hashStart(path string, size int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("hashStart: open: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if n, err := io.Copy(h, io.LimitReader(f, size)); err != nil || n != size {
		return nil, fmt.Errorf("hashStart: %d of %d bytes: %w", n, size, errors.Join(err, io.ErrUnexpectedEOF))
	}
	return h.Sum(nil), nil
}

// hashSpoolFile streams a SHA-256 over the named file. Used by the
// drainer (slice B) to re-hash from disk when:
//   - the streaming SHA was invalidated by out-of-order WriteAt, OR
//   - the drainer wants to verify the file's at-rest content matches
//     what the streaming SHA recorded (defense against bit flip)
//
// Returns the hash and the byte count read. Uses a 1 MiB buffer; the
// io.CopyBuffer is intentional so we don't churn the GC on a default
// 32 KiB buffer for multi-GB files.
func hashSpoolFile(path string) ([]byte, int64, error) {
	return hashSpoolFileUnless(path, nil)
}

// hashSpoolFileUnless is hashSpoolFile that ends with errHashOff once off says so.
func hashSpoolFileUnless(path string, off func() bool) ([]byte, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("hashSpoolFile: open: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	var from io.Reader = f
	if off != nil {
		from = readerFunc(func(p []byte) (int, error) {
			if off() {
				return 0, errHashOff
			}
			return f.Read(p)
		})
	}
	n, err := io.CopyBuffer(h, from, buf)
	if err != nil {
		return nil, n, fmt.Errorf("hashSpoolFile: read: %w", err)
	}
	return h.Sum(nil), n, nil
}

type readerFunc func([]byte) (int, error)

func (r readerFunc) Read(p []byte) (int, error) { return r(p) }
