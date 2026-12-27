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

// arrivals is a Handler that notes what it is told of requests that came.
type arrivals struct {
	Handler
	writes, asked [][]byte
	ended         int
}

func (a *arrivals) WriteArrived(handle []byte) func() {
	a.writes = append(a.writes, bytes.Clone(handle))
	return func() { a.ended++ }
}

func (a *arrivals) FileAsked(handle []byte) { a.asked = append(a.asked, bytes.Clone(handle)) }

// The handler hears of a WRITE, and of a request that an open can send, with the handle of
// the file. The body stays whole for the request itself.
func TestHandlerHearsOfARequestThatCame(t *testing.T) {
	var body bytes.Buffer
	if err := xdr.Write(&body, []byte("the handle")); err != nil {
		t.Fatal(err)
	}
	body.WriteString("the rest")
	for _, tc := range []struct {
		proc          NFSProcedure
		body          []byte
		writes, asked int
	}{
		{NFSProcedureWrite, body.Bytes(), 1, 0},
		{NFSProcedureGetAttr, body.Bytes(), 0, 1},
		{NFSProcedureAccess, body.Bytes(), 0, 1},
		{NFSProcedureRead, body.Bytes(), 0, 0},
		{NFSProcedureCommit, body.Bytes(), 0, 0},
		{NFSProcedureWrite, body.Bytes()[:9], 0, 0},               // it ends within the handle
		{NFSProcedureWrite, []byte{0xff, 0xff, 0xff, 0xff}, 0, 0}, // longer than a handle can be
		{NFSProcedureWrite, nil, 0, 0},
	} {
		h := &arrivals{}
		r := bytes.NewReader(tc.body)
		done := requestArrived(h, &request{Header: rpc.Header{Prog: nfsServiceID, Proc: uint32(tc.proc)}, Body: r})
		if len(h.writes) != tc.writes || len(h.asked) != tc.asked || (done != nil) != (tc.writes == 1) {
			t.Errorf("%v with %d bytes: %d WRITEs, %d questions", tc.proc, len(tc.body), len(h.writes), len(h.asked))
		}
		for _, handle := range append(h.writes, h.asked...) {
			if string(handle) != "the handle" {
				t.Errorf("%v: the handle is %q", tc.proc, handle)
			}
		}
		if r.Len() != len(tc.body) {
			t.Errorf("%v: %d of %d bytes are left for the request", tc.proc, r.Len(), len(tc.body))
		}
	}
}
