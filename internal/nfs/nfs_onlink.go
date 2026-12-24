package nfs

import (
	"context"
	"errors"

	"github.com/willscott/go-nfs-client/nfs/xdr"
)

var errNoHardLinks = errors.New("the volume has no hard links")

// onLink refuses a second name for a file. The list of files knows one name for each,
// so a hard link is not supported, and FSINFO says so. A program gets ENOTSUP, as on
// other volumes without hard links, and makes a copy or renames.
func onLink(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = linkErrorFormatter
	file, err := xdr.ReadOpaque(w.req.Body) // LINK3args: the file, then folder and name
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	if _, _, err := userHandle.FromHandle(file); err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}
	return &NFSStatusError{NFSStatusNotSupp, errNoHardLinks}
}
