package main

import (
	"encoding/json"
	"io"
	"os"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
	"github.com/lelanddutcher/juicemount/internal/procid"
)

// The volume's owner holds its lifetime lock until it ends, and nothing starts
// the volume again before. A killed owner can hang in its end, when one of its
// threads waits for a dead mount: it runs no code any more, but it keeps the
// lock. Its process is written down, so that the service can tell this from an
// owner that lives, and does not promise that it only needs time.

const ownerProcessLeaf = "volume-owner-process.json"

type ownerProcess struct {
	Version  int       `json:"version"`
	Instance string    `json:"instance"`
	Process  procid.ID `json:"process"`
}

var ownerProcessGone = procid.ID.Gone

// noteOwnerProcess runs in the owner, under its lifetime lock. Without the note
// the service only waits, as before.
func noteOwnerProcess(l *ownerLifetime, i volumeOwnerIntent, process procid.ID) {
	if err := l.atomicRecord(ownerProcessLeaf, ownerProcess{Version: 1, Instance: i.Instance, Process: process}); err != nil {
		jmlog.Warn("could not write down the volume owner's process", "error", err.Error())
	}
}

// ownerHangsInItsEnd: the owner's process has provably ended or is ending, and
// its lifetime lock is still held. The lock is asked for last: an owner that has
// ended in between is no longer in the way.
func ownerHangsInItsEnd(i volumeOwnerIntent) bool {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return false
	}
	dir, err := os.Open(scope.Root)
	if err != nil {
		return false
	}
	defer dir.Close()
	f, err := privatefile.OpenAt(dir, ownerProcessLeaf, os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	var note ownerProcess
	if privateOwnerRecord(f, 4096) != nil || json.NewDecoder(io.LimitReader(f, 4096)).Decode(&note) != nil ||
		note.Version != 1 || note.Instance != i.Instance || !ownerProcessGone(note.Process) {
		return false
	}
	l, err := acquireOwnerLifetime(scope)
	if err == nil {
		l.close()
	}
	return err != nil
}
