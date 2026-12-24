package nfs

import (
	"encoding/binary"
	"errors"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A RENAME FAR FROM THE SERVER.
//
// A rename through the mount is the kernel's work. Before the kernel sends the
// rename it asks juicefs for the attributes of every folder on both paths (when
// its own copy is older than 10 s), then for the old name and for the new one.
// Each question is a round trip to the metadata server, and each waits for the
// one before. Eight folders deep, on a link with 200 ms, that was 13 round trips
// before the rename started: 2.6 s. Then the app answered the Mac "try later"
// (the bound for a change is 2 s there), and the Mac came back 4 s later.
//
// The app knows all these questions in advance, and it has the server's number
// for every folder and file on the way in its own list (the mirror). So it tells
// juicefs (message 1108, JMAskAhead, patch 0046): "these names, and I expect
// these numbers". Juicefs asks the server for all of them in ONE round trip and
// gives the kernel's questions that follow those answers.
//
// What keeps this safe (third_party/juicefs/pkg/meta/redis_jm_ahead.go has the
// rules in full):
//
//   - The answers are asked after the program's request, for this request. They
//     live 2 s, each serves eight questions, and juicefs forgets the ones about
//     a name or a folder as soon as this Mac sends a change of it.
//   - A number of the mirror is only a guess. Where the server has another file
//     at a name, juicefs keeps no answer for it, and the kernel asks as before.
//   - The rename itself reads everything again in its own transaction on the
//     server. The server decides who wins.
//   - The look before an overwrite (fresh_look.go) is not answered from here: it
//     is the app's own question to Redis.
//
// Without the message (an older juicefs, a busy control lane, a timeout) the
// rename runs as it did before.
//
// The engine without a mount has no kernel in between. It resolves each path in
// one round trip instead (engine_direct_path.go).

// jfsMsgAskAhead is meta.JMAskAhead (patch 0046).
const jfsMsgAskAhead = 1108

const (
	jfsAskAheadVersion  = 1
	jfsAskAheadReplyLen = 1 + 2
	// askAheadMaxLinks is juicefs's limit for one message.
	askAheadMaxLinks = 64
	// jfsMaxName is meta.MaxName, and jfsFirstOwnInode the first of the file
	// numbers that juicefs keeps for itself.
	jfsMaxName       = 255
	jfsFirstOwnInode = 0x7FFFFFFF00000000
)

// askAheadTimeout bounds the one exchange. The rename goes on without it.
var askAheadTimeout = 1500 * time.Millisecond

// askAheadWanted: JM_ASK_AHEAD=0 turns the message off (for a comparison).
func askAheadWanted() bool { return os.Getenv("JM_ASK_AHEAD") != "0" }

// aheadLink is one name that the kernel is about to ask juicefs for.
type aheadLink struct {
	parent, expect uint64 // expect 0: the app has no file there
	name           string
}

// askable reports that juicefs takes l. It refuses the whole message for one
// link about a file of its own, and that answer is the same as the one of a
// juicefs without the message: the app would never ask again.
func (l aheadLink) askable() bool {
	if l.name == "" || len(l.name) > jfsMaxName || l.parent >= jfsFirstOwnInode || l.expect >= jfsFirstOwnInode {
		return false
	}
	if l.parent != directRootInode {
		return true
	}
	switch l.name {
	case ".control", ".jmcontrol", ".accesslog", ".stats", ".config", ".trash":
		return false
	}
	return true
}

// askAheadState is what the handler remembers about the message.
type askAheadState struct {
	unsupported atomic.Bool  // this juicefs does not know it
	sent, kept  atomic.Int64 // messages, and answers that juicefs kept
	late        atomic.Int64 // renames that went on without the answer
}

// askAheadMessage is the body of JMAskAhead for links.
func askAheadMessage(links []aheadLink) []byte {
	body := []byte{jfsAskAheadVersion, 0, 0}
	binary.BigEndian.PutUint16(body[1:], uint16(len(links)))
	for _, l := range links {
		body = binary.BigEndian.AppendUint64(body, l.parent)
		body = binary.BigEndian.AppendUint64(body, l.expect)
		body = binary.BigEndian.AppendUint16(body, uint16(len(l.name)))
		body = append(body, l.name...)
	}
	return append(controlHeader(jfsMsgAskAhead, len(body)), body...)
}

// serverNumber is the server's number of e, or 0 when the mirror has none: no row,
// or a row for something that is only on this Mac yet.
// A file that this Mac saved in place keeps its number here, and has another one on
// the server (fileOf).
func (h *JuiceMountHandler) serverNumber(e *metadata.Entry) uint64 {
	if e == nil || e.LocalOnly {
		return 0
	}
	if ino := h.fileOf(e.Inode); !syntheticInode(ino) {
		return ino
	}
	return 0
}

// aheadChain adds the folders on the way to dir, from the top, and returns the
// number of dir. ok is false where the mirror does not know the way: the names
// before that point are still worth asking.
func (h *JuiceMountHandler) aheadChain(links []aheadLink, seen map[string]bool, dir string) ([]aheadLink, uint64, bool) {
	parent := directRootInode
	if dir == "." || dir == "" {
		return links, parent, true
	}
	at := ""
	for _, name := range strings.Split(dir, "/") {
		at = path.Join(at, name)
		e := h.store.LookupByPath(at)
		ino := h.serverNumber(e)
		if ino == 0 || !e.IsDir || e.Mode&os.ModeSymlink != 0 {
			return links, 0, false
		}
		if !seen[at] {
			seen[at] = true
			links = append(links, aheadLink{parent: parent, expect: ino, name: name})
		}
		parent = ino
	}
	return links, parent, true
}

// renameAheadLinks is what the kernel asks for a rename of oldpath to newpath:
// the folders of both paths and the two names. source and destination are the
// mirror's rows (nil: none).
func (h *JuiceMountHandler) renameAheadLinks(oldpath, newpath string, source, destination *metadata.Entry) []aheadLink {
	seen := map[string]bool{}
	var links []aheadLink
	links, from, okFrom := h.aheadChain(links, seen, path.Dir(oldpath))
	links, to, okTo := h.aheadChain(links, seen, path.Dir(newpath))
	if okFrom {
		links = append(links, aheadLink{parent: from, expect: h.serverNumber(source), name: path.Base(oldpath)})
	}
	if okTo && oldpath != newpath {
		links = append(links, aheadLink{parent: to, expect: h.serverNumber(destination), name: path.Base(newpath)})
	}
	links = slices.DeleteFunc(links, func(l aheadLink) bool { return !l.askable() })
	if len(links) > askAheadMaxLinks {
		return nil // deeper than one message holds: as before
	}
	return links
}

// askAheadRename tells juicefs what the kernel is about to ask for this rename.
// It never fails the rename. The question travels while the rename does its
// local work; the function that it returns waits for the answer, and the
// rename calls it just before it goes to the kernel. It may call it more than
// once: all the waits together end when the time for the exchange is up.
func (h *JuiceMountHandler) askAheadRename(oldpath, newpath string, source, destination *metadata.Entry) (wait func()) {
	if h.metaRoute() != nil || h.fusePath == "" || h.askAhead.unsupported.Load() || pin.IsOffline() || !askAheadWanted() {
		return func() {}
	}
	links := h.renameAheadLinks(oldpath, newpath, source, destination)
	if len(links) == 0 {
		return func() {}
	}
	done := make(chan struct{})
	// The lane takes one message at a time, and the wait for it has no bound
	// of its own. The rename does not wait longer than the exchange may take.
	timeout := askAheadTimeout
	late := make(chan struct{})
	timer := time.AfterFunc(timeout, func() { close(late) })
	go func() {
		defer close(done)
		kept, err := h.askAheadNow(links, timeout)
		switch {
		case errors.Is(err, errControlUnsupported):
			h.askAhead.unsupported.Store(true)
			jmlog.Info("rename: this juicefs does not take questions ahead; renames run as before")
		case err != nil:
			jmlog.Info("rename: the questions were not asked ahead", "old", oldpath, "new", newpath, "error", err.Error())
		default:
			if h.askAhead.sent.Add(1) == 1 {
				jmlog.Info("rename: juicefs answers the kernel's questions ahead", "asked", len(links), "kept", kept)
			}
			h.askAhead.kept.Add(int64(kept))
		}
	}()
	var once sync.Once
	return func() {
		select {
		case <-done:
			timer.Stop()
		case <-late:
			once.Do(func() { h.askAhead.late.Add(1) })
		}
	}
}

// askAheadNow sends one JMAskAhead and returns how many answers juicefs kept.
func (h *JuiceMountHandler) askAheadNow(links []aheadLink, timeout time.Duration) (int, error) {
	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		ch = refreshJFSControl(h.fusePath)
	}
	reply, err := exchangeOver(ch, askAheadMessage(links), jfsAskAheadReplyLen, func(r []byte) int {
		if len(r) > 0 && r[0] != 0 {
			return 1
		}
		return jfsAskAheadReplyLen
	}, timeout)
	switch {
	case err != nil:
		return 0, err
	case len(reply) == 0:
		return 0, errors.New("juicefs ask ahead: empty reply")
	case syscall.Errno(reply[0]) == syscall.EINVAL:
		// A juicefs without patch 0046 refuses the unknown message with one
		// EINVAL byte. The app never sends a body that a patched one refuses
		// (askable).
		return 0, errControlUnsupported
	}
	if err := controlErrno(reply[0]); err != nil {
		return 0, err
	}
	if len(reply) < jfsAskAheadReplyLen {
		return 0, errors.New("juicefs ask ahead: short reply")
	}
	return int(binary.BigEndian.Uint16(reply[1:3])), nil
}
