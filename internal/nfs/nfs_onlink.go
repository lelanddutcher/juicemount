package nfs

import (
	"context"
	"errors"
	"runtime"
	"syscall"

	"github.com/willscott/go-nfs-client/nfs/xdr"
)

var errNoHardLinks = errors.New("the volume has no hard links")

// noHardLinks is the answer to LINK. macOS gives a program the number of the answer as
// its error, but makes an I/O error of each number from 10001 on (nfs_maperr in Apple's
// nfs_subs.c), and NFS3ERR_NOTSUPP is 10004. So a Mac, which is always the one that we
// run on, gets the number of its own ENOTSUP.
func noHardLinks() NFSStatus {
	if runtime.GOOS == "darwin" {
		return NFSStatus(syscall.ENOTSUP)
	}
	return NFSStatusNotSupp
}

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
	return &NFSStatusError{noHardLinks(), errNoHardLinks}
}
