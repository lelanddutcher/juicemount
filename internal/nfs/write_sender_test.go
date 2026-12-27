package nfs

import (
	"bytes"
	"testing"

	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// The uid of a WRITE is read from an AUTH_SYS credential, whatever the length of the
// machine's name is. Any other credential names nobody.
func TestSenderOfAWrite(t *testing.T) {
	sys := func(machine string, uid uint32) rpc.Auth {
		var body bytes.Buffer
		if err := xdr.Write(&body, rpc.AuthUnix{Stamp: 7, Machinename: machine, Uid: uid, Gid: 20}); err != nil {
			t.Fatal(err)
		}
		return rpc.Auth{Flavor: authSysFlavor, Body: body.Bytes()}
	}
	for _, tc := range []struct {
		what  string
		cred  rpc.Auth
		uid   uint32
		named bool
	}{
		{"macOS sends no name of the machine", sys("", 501), 501, true},
		{"a name of one letter", sys("t", 0), 0, true},
		{"a name of four letters", sys("abcd", 1000), 1000, true},
		{"a name of five letters", sys("abcde", 1000), 1000, true},
		{"no credential", rpc.AuthNull, 0, false},
		{"a credential of another kind", rpc.Auth{Flavor: 6, Body: sys("", 501).Body}, 0, false},
		{"a credential that ends before the uid", rpc.Auth{Flavor: authSysFlavor, Body: sys("abcd", 501).Body[:12]}, 0, false},
		{"a name that is longer than the credential", rpc.Auth{Flavor: authSysFlavor, Body: []byte{0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0}}, 0, false},
	} {
		uid, named := senderOf(&request{Header: rpc.Header{Cred: tc.cred}})
		if uid != tc.uid || named != tc.named {
			t.Errorf("%s: uid %d, named %v; want %d, %v", tc.what, uid, named, tc.uid, tc.named)
		}
	}
}
