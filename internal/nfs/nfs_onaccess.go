package nfs

import (
	"bytes"
	"context"
	"os"
	"strings"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// AccessObserver is a filesystem that wants to know that a client asked what it
// may do with a file. It must return at once.
type AccessObserver interface {
	AccessAsked(path string)
}

// accessExtend is ACCESS3_EXTEND of RFC 1813: write new data to a file, or add to
// a folder.
const accessExtend = 0x8

// readOnlyDenies returns what the client may not do with a file or folder that a
// person made read-only (no write right for the owner). A client asks this when a
// program opens the file or adds to the folder, so the program gets the error at
// once and never sees a save accepted that the volume refuses later.
//
// Only EXTEND is denied. Both macOS and Linux need it to open a file for writing
// and to add to a folder. macOS wants MODIFY for a chmod, a date and an extended
// attribute, and without that nobody could make the file writable again. A WRITE
// is not checked: a program that creates a read-only file writes to it afterwards
// through the descriptor that it has.
//
// "._NAME" keeps the extended attributes of NAME and gets its rights from macOS.
// It stays writable: a Finder tag goes on a read-only file too.
func readOnlyDenies(attrs *FileAttribute, path []string) uint32 {
	if attrs == nil || (attrs.Type != FileTypeRegular && attrs.Type != FileTypeDirectory) {
		return 0
	}
	if !madeReadOnly(attrs.Mode()) {
		return 0
	}
	if len(path) > 0 && strings.HasPrefix(path[len(path)-1], "._") {
		return 0
	}
	return accessExtend
}

// madeReadOnly reports whether these are the rights of a thing that its owner may
// not write. No rights at all mean that they are not known. CREATE and MKDIR ask
// this about the folder: a client keeps the answer of ACCESS for up to a minute,
// and an entry taken in that time would never get to the volume.
func madeReadOnly(mode os.FileMode) bool {
	return mode.Perm() != 0 && mode.Perm()&0o200 == 0
}

func onAccess(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = opAttrErrorFormatter
	roothandle, err := xdr.ReadOpaque(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	fs, path, err := userHandle.FromHandle(roothandle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}
	mask, err := xdr.ReadUint32(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	writer := bytes.NewBuffer([]byte{})
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if a, ok := fs.(AccessObserver); ok {
		a.AccessAsked(fs.Join(path...))
	}
	attrs := tryStat(fs, path)
	if err := WritePostOpAttrs(writer, attrs); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if !billy.CapabilityCheck(fs, billy.WriteCapability) {
		mask = mask & (1 | 2 | 0x20)
	}
	mask &^= readOnlyDenies(attrs, path)

	if err := xdr.Write(writer, mask); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := w.Write(writer.Bytes()); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}
