package nfs

import (
	"bytes"
	"context"
	"errors"
	"os"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func onSymlink(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = wccDataErrorFormatter
	obj := DirOpArg{}
	err := xdr.Read(w.req.Body, &obj)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	attrs, err := ReadSetFileAttributes(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	target, err := xdr.ReadOpaque(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	fs, path, err := userHandle.FromHandle(obj.Handle)
	if err != nil {
		return &NFSStatusError{NFSStatusStale, err}
	}
	if !billy.CapabilityCheck(fs, billy.WriteCapability) {
		return &NFSStatusError{NFSStatusROFS, os.ErrPermission}
	}

	if len(string(obj.Filename)) > PathNameMax {
		return &NFSStatusError{NFSStatusNameTooLong, os.ErrInvalid}
	}

	newFilePath := fs.Join(append(path, string(obj.Filename))...)
	made := false // the same request made the link: before the crash, or in an earlier try
	if w.resent {
		at, err := fs.Readlink(newFilePath)
		made = err == nil && at == string(target)
	}
	if _, err := fs.Stat(newFilePath); err == nil && !made {
		if err := madeBefore(fs, newFilePath, string(target)); err != nil {
			return err
		}
		made = true
	}
	if s, err := fs.Stat(fs.Join(path...)); err != nil {
		return writeRefusalStatus(err, NFSStatusAccess)
	} else if !s.IsDir() {
		return &NFSStatusError{NFSStatusNotDir, nil}
	}

	if !made {
		err = fs.Symlink(string(target), newFilePath)
	}
	if err != nil {
		// task #70: jfs.Symlink is now bounded (symlinkWithTimeout). On a FUSE
		// wedge it returns ErrFUSETimeout — surface it raw so conn.handle maps it
		// to NFS3ERR_JUKEBOX (client retries) rather than burying it under
		// NFSStatusAccess (which only reached JUKEBOX via the Unwrap chain).
		if errors.Is(err, ErrFUSETimeout) {
			return err
		}
		// A JUKEBOX retry can race the prior attempt's goroutine actually
		// creating the symlink → EEXIST. That's an idempotent success, NOT
		// "permission denied": map to NFSStatusExist so Finder treats it as
		// already-created and the copy continues. (The pre-flight Stat at line 42
		// catches the common case; this catches the timeout-retry race.)
		if errors.Is(err, os.ErrExist) {
			return &NFSStatusError{NFSStatusExist, err}
		}
		return writeRefusalStatus(err, NFSStatusAccess)
	}

	fp := userHandle.ToHandle(fs, append(path, string(obj.Filename)))
	changer := userHandle.Change(fs)
	if changer != nil {
		// The link is there. "Try later" now would make the client's next try hear that
		// it exists, and nobody asks for the mode of a link.
		if err := attrs.Apply(changer, fs, newFilePath); tryLater(err) {
			Log.Warnf("onSymlink: %s is made, but its attributes could not be set in time: %v", newFilePath, err)
		} else if err != nil {
			return writeRefusalStatus(err, NFSStatusIO)
		}
	}

	writer := bytes.NewBuffer([]byte{})
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	// "handle follows"
	if err := writeHandleFollows(writer, fp); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := WritePostOpAttrs(writer, tryStat(fs, append(path, string(obj.Filename)))); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if err := WriteWcc(writer, nil, tryStat(fs, path)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if err := w.Write(writer.Bytes()); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}
