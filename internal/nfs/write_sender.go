package nfs

import "encoding/binary"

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
