package nfs

import (
	"bytes"
	"context"
	"os"

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func onSetAttr(ctx context.Context, w *response, userHandle Handler) error {
	w.errorFmt = wccDataErrorFormatter
	handle, err := xdr.ReadOpaque(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}

	attrs, err := ReadSetFileAttributes(w.req.Body)
	if err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	}
	// see if there's a "guard"
	var guard *FileTime
	if guarded, err := xdr.ReadUint32(w.req.Body); err != nil {
		return &NFSStatusError{NFSStatusInval, err}
	} else if guarded != 0 {
		// read the ctime.
		guard = new(FileTime)
		if err := xdr.Read(w.req.Body, guard); err != nil {
			return &NFSStatusError{NFSStatusInval, err}
		}
	}

	var fs billy.Filesystem
	var path []string
	var info os.FileInfo
	if err := followRename(userHandle, handle, func(at billy.Filesystem, name []string) (err error) {
		fs, path = at, name
		info, err = setAttrOnce(userHandle, fs, fs.Join(path...), attrs, guard)
		return err
	}); err != nil {
		return err
	}
	fullPath := fs.Join(path...)

	preAttr := ToFileAttribute(info, fullPath).AsCache()

	writer := bytes.NewBuffer([]byte{})
	if err := xdr.Write(writer, uint32(NFSStatusOk)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	if err := WriteWcc(writer, preAttr, tryStat(fs, path)); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}

	if err := w.Write(writer.Bytes()); err != nil {
		return &NFSStatusError{NFSStatusServerFault, err}
	}
	return nil
}

func setAttrOnce(userHandle Handler, fs billy.Filesystem, fullPath string, attrs *SetFileAttributes, guard *FileTime) (os.FileInfo, error) {
	info, err := fs.Lstat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, &NFSStatusError{NFSStatusNoEnt, err}
		}
		return nil, &NFSStatusError{NFSStatusAccess, err}
	}
	if guard != nil && *guard != ToFileAttribute(info, fullPath).Ctime {
		return nil, &NFSStatusError{NFSStatusNotSync, nil}
	}
	if !billy.CapabilityCheck(fs, billy.WriteCapability) {
		return nil, &NFSStatusError{NFSStatusROFS, os.ErrPermission}
	}
	if err := attrs.Apply(userHandle.Change(fs), fs, fullPath); err != nil {
		// Apply wraps its own failures, but belt-and-braces here: a raw
		// error would fall through wccDataErrorFormatter to an RPC-level
		// SYSTEM_ERR reply with no SETATTR3resfail body — macOS reports
		// that as EBADRPC "RPC struct is bad" (Phase-1 BUG 4). Wrapping
		// guarantees the reply carries status + wcc_data per RFC 1813.
		return nil, nfsStatusErrorFrom(err)
	}
	return info, nil
}
