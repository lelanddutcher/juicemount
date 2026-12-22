package nfs

import (
	"slices"

	"github.com/willscott/go-nfs-client/nfs/xdr"
	"io"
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
