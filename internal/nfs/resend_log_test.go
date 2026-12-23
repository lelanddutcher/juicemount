package nfs

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/willscott/go-nfs-client/nfs/rpc"
)

func resendRequest(proc NFSProcedure, args string) *request {
	return &request{Header: rpc.Header{Prog: nfsServiceID, Proc: uint32(proc)}, Body: bytes.NewReader([]byte(args))}
}

// A request that the run before had received and not answered is a resend in
// the next run, once: its first final answer ends it.
func TestResendLogKnowsTheRequestsOfTheRunBefore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.log")
	first, err := OpenResendLog(path, false)
	if err != nil {
		t.Fatal(err)
	}
	answered, _, resent := first.begin(resendRequest(NFSProcedureMkDir, "folder a"))
	if resent {
		t.Fatal("a new request counts as sent again")
	}
	first.end(answered, true)
	if _, noted, resent := first.begin(resendRequest(NFSProcedureRemove, "file b")); !noted || resent {
		t.Fatalf("noted=%v resent=%v for a new REMOVE", noted, resent)
	}
	later, _, _ := first.begin(resendRequest(NFSProcedureRename, "c to d"))
	first.end(later, false) // "try again later": its work goes on
	if _, noted, _ := first.begin(resendRequest(NFSProcedureWrite, "bytes")); noted {
		t.Fatal("a WRITE is noted; only requests that change names are")
	}
	// The service dies here: no Close.

	second, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent := second.begin(resendRequest(NFSProcedureMkDir, "folder a")); resent {
		t.Fatal("an answered request counts as sent again")
	}
	key, _, resent := second.begin(resendRequest(NFSProcedureRemove, "file b"))
	if !resent {
		t.Fatal("the unanswered REMOVE is not known")
	}
	if _, _, resent := second.begin(resendRequest(NFSProcedureRmDir, "file b")); resent {
		t.Fatal("another procedure with the same arguments counts as the same request")
	}
	second.end(key, true)
	if _, _, resent := second.begin(resendRequest(NFSProcedureRemove, "file b")); resent {
		t.Fatal("the request stays a resend after its answer")
	}
	if _, _, resent := second.begin(resendRequest(NFSProcedureRename, "c to d")); !resent {
		t.Fatal(`the RENAME that was answered "try again later" is not known`)
	}
	// A second crash before the RENAME is answered: it is still open.
	third, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent := third.begin(resendRequest(NFSProcedureRename, "c to d")); !resent {
		t.Fatal("the RENAME is forgotten after a second crash")
	}
	third.Close()

	// After an orderly stop nothing is a resend, and neither for a new mount.
	fourth, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent := fourth.begin(resendRequest(NFSProcedureRename, "c to d")); resent {
		t.Fatal("a request counts as sent again after an orderly stop")
	}
}

// A request that was answered "try again later" comes again in the same run,
// under a new xid. Its work may be done by then.
func TestResendLogKnowsARequestThatWasToldToComeLater(t *testing.T) {
	log, err := OpenResendLog(filepath.Join(t.TempDir(), "requests.log"), false)
	if err != nil {
		t.Fatal(err)
	}
	key, _, resent := log.begin(resendRequest(NFSProcedureMkDir, "folder"))
	if resent {
		t.Fatal("a new request counts as sent again")
	}
	log.end(key, false)
	key, _, resent = log.begin(resendRequest(NFSProcedureMkDir, "folder"))
	if !resent {
		t.Fatal("the request is not known when it comes again")
	}
	log.end(key, true)
	if _, _, resent := log.begin(resendRequest(NFSProcedureMkDir, "folder")); resent {
		t.Fatal("a new request with the same arguments counts as sent again after the answer")
	}
}
