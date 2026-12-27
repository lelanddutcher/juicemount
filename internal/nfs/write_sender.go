package nfs

import (
	"bytes"
	"encoding/binary"
)

// WriteSenderSetter is a filesystem that wants to know which user sent a WRITE. named is
// false when the credential of the request names nobody (AUTH_NONE, which a client sends
// to an export that offers nothing else). The server gives or refuses nothing by it.
type WriteSenderSetter interface {
	SetWriteSender(uid uint32, named bool)
}

// senderOf reads the uid of an AUTH_SYS credential (RFC 5531, appendix A): a stamp, the
// name of the machine, the uid, the gid, more gids.
func senderOf(r *request) (uid uint32, named bool) {
	body := r.Header.Cred.Body
	if r.Header.Cred.Flavor != authSysFlavor || len(body) < 8 {
		return 0, false
	}
	name := binary.BigEndian.Uint32(body[4:8])
	if name > 255 { // the longest name of a machine
		return 0, false
	}
	at := 8 + (int(name)+3)&^3
	if len(body) < at+4 {
		return 0, false
	}
	return binary.BigEndian.Uint32(body[at : at+4]), true
}

// WriteArriver is a Handler that wants to know of a WRITE when the server has read it. The
// WRITE can then wait for a place among those that run, and for its turn at the file, before
// the file system sees it. done, unless it is nil, is called when the WRITE has ended or
// its client has gone.
type WriteArriver interface {
	WriteArrived(handle []byte) (done func())
	// FileAsked: a request for the attributes of the file, or for the rights to it, came. A
	// program that opens a file sends one, unless its system still knows them.
	FileAsked(handle []byte)
}

// requestArrived tells the handler of a WRITE, and of a request that an open can send. It
// reads the handle without taking it from the body.
func requestArrived(h Handler, r *request) (done func()) {
	if r.Header.Prog != nfsServiceID {
		return nil
	}
	proc := NFSProcedure(r.Header.Proc)
	if proc != NFSProcedureWrite && proc != NFSProcedureGetAttr && proc != NFSProcedureAccess {
		return nil
	}
	a, ok := h.(WriteArriver)
	body, isBytes := r.Body.(*bytes.Reader)
	if !ok || !isBytes {
		return nil
	}
	const longest = 64 // NFS3_FHSIZE
	var head [4 + longest]byte
	n, _ := body.ReadAt(head[:], body.Size()-int64(body.Len()))
	if n < 4 {
		return nil
	}
	size := binary.BigEndian.Uint32(head[:4])
	if size > longest || int(size) > n-4 {
		return nil
	}
	if proc != NFSProcedureWrite {
		a.FileAsked(head[4 : 4+size])
		return nil
	}
	return a.WriteArrived(head[4 : 4+size])
}
