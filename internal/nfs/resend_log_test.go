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
	answered, _, resent, _ := first.begin(resendRequest(NFSProcedureMkDir, "folder a"))
	if resent {
		t.Fatal("a new request counts as sent again")
	}
	first.end(answered, true)
	if _, noted, resent, _ := first.begin(resendRequest(NFSProcedureSymlink, "file b")); !noted || resent {
		t.Fatalf("noted=%v resent=%v for a new SYMLINK", noted, resent)
	}
	later, _, _, _ := first.begin(resendRequest(NFSProcedureRename, "c to d"))
	first.end(later, false) // "try again later": its work goes on
	for _, proc := range []NFSProcedure{NFSProcedureWrite, NFSProcedureRemove, NFSProcedureRmDir} {
		if _, noted, _, _ := first.begin(resendRequest(proc, "bytes")); noted {
			t.Fatalf("procedure %d is noted, and nothing asks for it", proc)
		}
	}
	// The service dies here: no Close.

	second, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent, _ := second.begin(resendRequest(NFSProcedureMkDir, "folder a")); resent {
		t.Fatal("an answered request counts as sent again")
	}
	key, _, resent, _ := second.begin(resendRequest(NFSProcedureSymlink, "file b"))
	if !resent {
		t.Fatal("the unanswered SYMLINK is not known")
	}
	if _, _, resent, _ := second.begin(resendRequest(NFSProcedureCreate, "file b")); resent {
		t.Fatal("another procedure with the same arguments counts as the same request")
	}
	second.end(key, true)
	if _, _, resent, _ := second.begin(resendRequest(NFSProcedureSymlink, "file b")); resent {
		t.Fatal("the request stays a resend after its answer")
	}
	if _, _, resent, _ := second.begin(resendRequest(NFSProcedureRename, "c to d")); !resent {
		t.Fatal(`the RENAME that was answered "try again later" is not known`)
	}
	// A second crash before the RENAME is answered: it is still open.
	third, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent, _ := third.begin(resendRequest(NFSProcedureRename, "c to d")); !resent {
		t.Fatal("the RENAME is forgotten after a second crash")
	}
	third.Close()

	// After an orderly stop nothing is a resend, and neither for a new mount.
	fourth, err := OpenResendLog(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resent, _ := fourth.begin(resendRequest(NFSProcedureRename, "c to d")); resent {
		t.Fatal("a request counts as sent again after an orderly stop")
	}
}

// A request that was answered "try again later" and comes again in the same run
// proves nothing: another file can have the name by then. Which of them ended
// late is known to the filesystem (nfs/mutation_retry.go).
func TestResendLogDoesNotVouchForARequestThatWasToldToComeLater(t *testing.T) {
	log, err := OpenResendLog(filepath.Join(t.TempDir(), "requests.log"), false)
	if err != nil {
		t.Fatal(err)
	}
	key, _, _, _ := log.begin(resendRequest(NFSProcedureCreate, "notes.txt"))
	log.end(key, false)
	if _, _, resent, _ := log.begin(resendRequest(NFSProcedureCreate, "notes.txt")); resent {
		t.Fatal("a request that did nothing yet counts as done before")
	}
}

// What a request was about outlives the crash, also a second one, and a CREATE
// that had no answer is found by its path.
func TestResendLogKeepsTheFileOfARequest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.log")
	first, err := OpenResendLog(path, false)
	if err != nil {
		t.Fatal(err)
	}
	rename, _, _, _ := first.begin(resendRequest(NFSProcedureRename, "a to b"))
	first.noteFile(rename, 4711)
	create, _, _, _ := first.begin(resendRequest(NFSProcedureCreate, "dir handle, new.txt"))
	first.noteFile(create, createdName("/clips/new.txt"))
	done, _, _, _ := first.begin(resendRequest(NFSProcedureCreate, "dir handle, old.txt"))
	first.noteFile(done, createdName("/clips/old.txt"))
	first.end(done, true)
	for range 2 {
		open := OpenCreates(path)
		if !open("clips/new.txt") || open("clips/old.txt") || open("clips/other.txt") {
			t.Fatal("the CREATE without an answer is not the one that is named")
		}
		next, err := OpenResendLog(path, true)
		if err != nil {
			t.Fatal(err)
		}
		_, _, resent, file := next.begin(resendRequest(NFSProcedureRename, "a to b"))
		if !resent || file != 4711 {
			t.Fatalf("the RENAME: resent=%v file=%d", resent, file)
		}
	}
}
