package nfs

import (
	"errors"
	"io"
	"os"
	"slices"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// resolveTries bounds how often one request starts over because another client
// renamed the file or folder while it ran.
const resolveTries = 3

// resolveAgain resolves handle once more after a request did not find path. It
// reports whether the handle names another path now.
func resolveAgain(h Handler, handle []byte, path []string) (now []string, moved bool, err error) {
	_, now, err = h.FromHandle(handle)
	return now, err == nil && !slices.Equal(now, path), err
}

// HandleSettler is optionally implemented by a Handler whose files other
// clients can rename. SettleHandle is asked when a change to the file of handle
// failed at name. nil: the handle is worth resolving again, because the file has
// another name by now. Else the error is the answer to the client.
type HandleSettler interface {
	SettleHandle(handle []byte, name string, cause error) error
}

// followRename runs change on the file of handle, and again under its new name
// when another client's rename overtook the request. change must be safe to
// repeat, and must not touch another file that has taken the name.
func followRename(h Handler, handle []byte, change func(fs billy.Filesystem, path []string) error) error {
	fs, path, err := h.FromHandle(handle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}
	for try := 0; ; try++ {
		cause := change(fs, path)
		if cause == nil || try == resolveTries {
			return cause
		}
		settler, settles := h.(HandleSettler)
		if settles {
			if err := settler.SettleHandle(handle, fs.Join(path...), cause); err != nil {
				return err
			}
		} else if !errors.Is(cause, os.ErrNotExist) {
			return cause
		}
		nowFS, now, err := h.FromHandle(handle)
		if err != nil {
			return &NFSStatusError{NFSStatusStale, err}
		}
		if !settles && slices.Equal(now, path) {
			return cause
		}
		fs, path = nowFS, now
	}
}

// writeHandleFollows writes an optional file handle: none when the name was
// gone again by the time the reply was made.
func writeHandleFollows(w io.Writer, handle []byte) error {
	if len(handle) == 0 {
		return xdr.Write(w, uint32(0))
	}
	if err := xdr.Write(w, uint32(1)); err != nil {
		return err
	}
	return xdr.Write(w, handle)
}
