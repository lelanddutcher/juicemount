package nfs

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

func TestAskAheadMessageMatchesJuiceFS(t *testing.T) {
	if jfsMsgAskAhead != meta.JMAskAhead {
		t.Fatalf("app message %d, juicefs %d", jfsMsgAskAhead, meta.JMAskAhead)
	}
}

// aheadLane stands in for the control lane of the mount at root. It keeps
// every JMAskAhead body and answers with reply.
type aheadLane struct {
	mu     sync.Mutex
	bodies [][]byte
	reply  []byte
	before func() // runs while the message is "on its way"
}

func (l *aheadLane) sent() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.bodies)
}

func useAheadLane(t *testing.T, root string) *aheadLane {
	t.Helper()
	wasOffline := pin.IsOffline()
	pin.SetOffline(false)
	lane := &aheadLane{reply: []byte{0, 0, 9}}
	c := &jfsControl{root: root, testExchange: func(msg []byte, _ int) ([]byte, error) {
		if binary.BigEndian.Uint32(msg) != jfsMsgAskAhead {
			return []byte{uint8(syscall.EINVAL)}, nil
		}
		if lane.before != nil {
			lane.before()
		}
		lane.mu.Lock()
		defer lane.mu.Unlock()
		lane.bodies = append(lane.bodies, append([]byte(nil), msg[8:]...))
		return lane.reply, nil
	}}
	jfsControlsMu.Lock()
	jfsLanes[root] = c
	jfsControlsMu.Unlock()
	t.Cleanup(func() {
		jfsControlsMu.Lock()
		delete(jfsLanes, root)
		jfsControlsMu.Unlock()
		pin.SetOffline(wasOffline)
	})
	return lane
}

// decodeAhead reads a JMAskAhead body as juicefs does (pkg/vfs/jm_ask_ahead.go).
func decodeAhead(t *testing.T, body []byte) []aheadLink {
	t.Helper()
	if len(body) < 3 || body[0] != jfsAskAheadVersion {
		t.Fatalf("body % x", body)
	}
	n := int(binary.BigEndian.Uint16(body[1:]))
	body = body[3:]
	var links []aheadLink
	for i := 0; i < n; i++ {
		if len(body) < 18 {
			t.Fatalf("link %d is cut short", i)
		}
		l := aheadLink{parent: binary.BigEndian.Uint64(body), expect: binary.BigEndian.Uint64(body[8:])}
		nl := int(binary.BigEndian.Uint16(body[16:]))
		if len(body) < 18+nl {
			t.Fatalf("name %d is cut short", i)
		}
		l.name = string(body[18 : 18+nl])
		links = append(links, l)
		body = body[18+nl:]
	}
	if len(body) != 0 {
		t.Fatalf("%d bytes after the last link", len(body))
	}
	return links
}

func aheadRow(t *testing.T, s *metadata.Store, p string, ino uint64, dir, localOnly bool) {
	t.Helper()
	mode := os.FileMode(0o644)
	if dir {
		mode = os.ModeDir | 0o755
	}
	if err := s.Insert(&metadata.Entry{Path: p, Name: filepath.Base(p), ParentPath: filepath.Dir(p),
		Inode: ino, IsDir: dir, Mode: mode, Mtime: time.Unix(1700000000, 0), LocalOnly: localOnly}); err != nil {
		t.Fatalf("row %s: %v", p, err)
	}
}

// The message names every folder on both paths once, from the top, then the
// two names, each with the number the mirror has for it.
func TestAskAheadLinksFollowTheMirror(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	aheadRow(t, h.store, "a", 10, true, false)
	aheadRow(t, h.store, "a/b", 11, true, false)
	aheadRow(t, h.store, "a/c", 12, true, false)
	aheadRow(t, h.store, "a/b/old", 20, false, false)
	aheadRow(t, h.store, "a/c/new", 21, false, false)
	aheadRow(t, h.store, "a/b/draft", 22, false, true) // only on this Mac

	src, dst := h.store.LookupByPath("a/b/old"), h.store.LookupByPath("a/c/new")
	got := h.renameAheadLinks("a/b/old", "a/c/new", src, dst)
	want := []aheadLink{{1, 10, "a"}, {10, 11, "b"}, {10, 12, "c"}, {11, 20, "old"}, {12, 21, "new"}}
	if len(got) != len(want) {
		t.Fatalf("links %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("link %d is %+v, want %+v", i, got[i], want[i])
		}
	}
	if round := decodeAhead(t, askAheadMessage(got)[8:]); len(round) != len(want) || round[4] != want[4] {
		t.Fatalf("the body does not carry the links: %+v", round)
	}

	// A file that is only on this Mac, and a name without a row, are asked
	// for with "I have none there": juicefs keeps the answer only when the
	// server has none either.
	got = h.renameAheadLinks("a/b/draft", "a/b/free", h.store.LookupByPath("a/b/draft"), nil)
	want = []aheadLink{{1, 10, "a"}, {10, 11, "b"}, {11, 0, "draft"}, {11, 0, "free"}}
	if len(got) != len(want) || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("links %+v, want %+v", got, want)
	}

	// A folder that the mirror does not have ends the chain: the names below
	// it have no folder number to be asked under.
	got = h.renameAheadLinks("a/b/old", "a/x/y/new", src, nil)
	want = []aheadLink{{1, 10, "a"}, {10, 11, "b"}, {11, 20, "old"}}
	if len(got) != len(want) || got[2] != want[2] {
		t.Fatalf("links %+v, want %+v", got, want)
	}

	// At the top of the volume there is no folder to ask for.
	aheadRow(t, h.store, "top", 30, false, false)
	got = h.renameAheadLinks("top", "top2", h.store.LookupByPath("top"), nil)
	if len(got) != 2 || got[0] != (aheadLink{1, 30, "top"}) || got[1] != (aheadLink{1, 0, "top2"}) {
		t.Fatalf("links %+v", got)
	}
}

// A rename through the mount sends the questions before it goes to the kernel,
// and after the request arrived: the old name is still there when juicefs gets
// the message.
func TestRenameAsksAheadBeforeTheMove(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	lane := useAheadLane(t, root)
	if err := os.MkdirAll(filepath.Join(root, "a/b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a/b/old"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	h := jfs.handler
	aheadRow(t, h.store, "a", 10, true, false)
	aheadRow(t, h.store, "a/b", 11, true, false)
	aheadRow(t, h.store, "a/b/old", 20, false, false)
	oldThere := false
	lane.before = func() {
		// The message is on its way for a while: a rename that did not wait
		// for the answer has moved the file by now.
		time.Sleep(100 * time.Millisecond)
		_, err := os.Lstat(filepath.Join(root, "a/b/old"))
		oldThere = err == nil
	}
	if err := jfs.Rename("a/b/old", "a/b/new"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if lane.sent() != 1 {
		t.Fatalf("%d messages, want 1", lane.sent())
	}
	if !oldThere {
		t.Fatal("the message came after the move")
	}
	want := []aheadLink{{1, 10, "a"}, {10, 11, "b"}, {11, 20, "old"}, {11, 0, "new"}}
	got := decodeAhead(t, lane.bodies[0])
	if len(got) != len(want) {
		t.Fatalf("links %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("link %d is %+v, want %+v", i, got[i], want[i])
		}
	}
	if h.askAhead.sent.Load() != 1 || h.askAhead.kept.Load() != 9 {
		t.Fatalf("counters: sent %d kept %d", h.askAhead.sent.Load(), h.askAhead.kept.Load())
	}
	if _, err := os.Lstat(filepath.Join(root, "a/b/new")); err != nil {
		t.Fatalf("the file has no new name: %v", err)
	}
}

// Offline nothing is asked: the volume is not there, and the rename has its
// own rules (rule "an offline Mac behaves as now").
func TestRenameAsksNothingOffline(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	lane := useAheadLane(t, root)
	h := jfs.handler
	aheadRow(t, h.store, "old", 20, false, false)
	pin.SetOffline(true)
	wait := h.askAheadRename("old", "new", h.store.LookupByPath("old"), nil)
	wait()
	if lane.sent() != 0 {
		t.Fatal("a question went out offline")
	}
	pin.SetOffline(false)
	t.Setenv("JM_ASK_AHEAD", "0")
	h.askAheadRename("old", "new", h.store.LookupByPath("old"), nil)()
	if lane.sent() != 0 {
		t.Fatal("JM_ASK_AHEAD=0 did not turn the message off")
	}
}

// A juicefs that does not know the message says EINVAL. The app asks once and
// then leaves it.
func TestAskAheadOlderJuiceFS(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	lane := useAheadLane(t, root)
	lane.reply = []byte{uint8(syscall.EINVAL)}
	h := jfs.handler
	aheadRow(t, h.store, "old", 20, false, false)
	if err := os.WriteFile(filepath.Join(root, "old"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Rename("old", "new"); err != nil {
		t.Fatalf("rename with an older juicefs: %v", err)
	}
	if !h.askAhead.unsupported.Load() || lane.sent() != 1 {
		t.Fatalf("unsupported %v after %d messages", h.askAhead.unsupported.Load(), lane.sent())
	}
	if err := jfs.Rename("new", "newer"); err != nil {
		t.Fatalf("second rename: %v", err)
	}
	if lane.sent() != 1 {
		t.Fatal("the app asked an older juicefs again")
	}
}

// A lane that does not answer does not hold the rename longer than the bound,
// and the rename still happens.
func TestRenameDoesNotWaitForALateAnswer(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	lane := useAheadLane(t, root)
	old := askAheadTimeout
	askAheadTimeout = 50 * time.Millisecond
	t.Cleanup(func() { askAheadTimeout = old })
	release := make(chan struct{})
	lane.before = func() { <-release }
	t.Cleanup(func() { close(release) })
	if err := os.WriteFile(filepath.Join(root, "old"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	aheadRow(t, jfs.handler.store, "old", 20, false, false)
	start := time.Now()
	if err := jfs.Rename("old", "new"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the rename waited %s for the lane", took)
	}
	if jfs.handler.askAhead.late.Load() != 1 {
		t.Fatal("the late answer was not counted")
	}
	if _, err := os.Lstat(filepath.Join(root, "new")); err != nil {
		t.Fatalf("the file has no new name: %v", err)
	}
}

// A save whose upload has begun has a file on the volume, and the rename looks
// at it through the kernel. That look waits for the questions asked ahead too;
// a save whose upload has not begun asks the volume nothing and waits for
// nothing.
func TestRenameAsksAheadBeforeTheUploadedLook(t *testing.T) {
	u := startEndless(t, "refused", smallFile, false, nil)
	lane := useAheadLane(t, u.root)
	h := u.jfs.handler
	answered, looks, early := false, 0, 0
	lane.before = func() {
		time.Sleep(100 * time.Millisecond) // the message is on its way
		answered = true
	}
	h.testUploadedLook = func() {
		looks++
		if !answered {
			early++
		}
	}
	if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if lane.sent() != 1 || looks != 1 {
		t.Fatalf("%d messages and %d looks at the uploaded file, want 1 and 1", lane.sent(), looks)
	}
	if early != 0 {
		t.Fatal("the rename looked at the uploaded file before the answers were in")
	}
	u.name = "final.mov"
	u.ends(u.first, 0)

	// No upload has begun: nothing waits.
	waited := 0
	if up, err := h.uploadedAt("no-such-save.mov", func() { waited++ }); up != nil || err != nil || waited != 0 {
		t.Fatalf("a name with no waiting save: %v, %v, waited %d times", up, err, waited)
	}
}

// A rename can wait for the answers twice: before the look at an uploaded save
// and before the move. The time for the exchange bounds both waits together.
func TestAskAheadWaitsShareOneBound(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	lane := useAheadLane(t, root)
	old := askAheadTimeout
	askAheadTimeout = 50 * time.Millisecond
	t.Cleanup(func() { askAheadTimeout = old })
	release := make(chan struct{})
	lane.before = func() { <-release }
	h := jfs.handler
	aheadRow(t, h.store, "old", 20, false, false)
	asked := h.askAheadRename("old", "new", h.store.LookupByPath("old"), nil)
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		asked()
		asked()
		asked()
	}()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Error("a later wait has no bound")
	}
	close(release)
	<-waited
	if n := h.askAhead.late.Load(); n != 1 {
		t.Fatalf("one rename without the answer counts as %d", n)
	}
}

// juicefs refuses the whole message for one name or number of its own, and the
// app takes that answer for a juicefs that does not know the message. So such
// a link is never sent, and one odd name does not end the questions.
func TestAskAheadLeavesOutWhatJuiceFSRefuses(t *testing.T) {
	own := []string{".control", ".jmcontrol", ".accesslog", ".stats", ".config", meta.TrashName}
	for _, name := range own {
		if !vfs.IsSpecialName(name) {
			t.Fatalf("%q is no name of juicefs", name)
		}
		if (aheadLink{parent: directRootInode, name: name}).askable() {
			t.Errorf("%q at the top is sent", name)
		}
		if !(aheadLink{parent: 11, name: name}).askable() {
			t.Errorf("%q in a folder is an ordinary name and is not sent", name)
		}
	}
	first := uint64(jfsFirstOwnInode)
	if !vfs.IsSpecialNode(meta.Ino(first)) || vfs.IsSpecialNode(meta.Ino(first-1)) {
		t.Fatalf("the first number that juicefs keeps is not %x", first)
	}
	if jfsMaxName != meta.MaxName {
		t.Fatalf("the longest name is %d here and %d in juicefs", jfsMaxName, meta.MaxName)
	}
	for _, c := range []struct {
		l    aheadLink
		want bool
	}{
		{aheadLink{first, 0, "a"}, false},
		{aheadLink{first - 1, 0, "a"}, true},
		{aheadLink{11, first, "a"}, false},
		{aheadLink{11, first - 1, "a"}, true},
		{aheadLink{11, 0, strings.Repeat("x", 256)}, false},
		{aheadLink{11, 0, strings.Repeat("x", 255)}, true},
		{aheadLink{11, 0, ""}, false},
	} {
		if got := c.l.askable(); got != c.want {
			t.Errorf("parent %x expect %x, name of %d bytes: askable %v", c.l.parent, c.l.expect, len(c.l.name), got)
		}
	}

	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	aheadRow(t, h.store, "old", 20, false, false)
	src := h.store.LookupByPath("old")
	for _, to := range []string{".config", strings.Repeat("x", 256)} {
		got := h.renameAheadLinks("old", to, src, nil)
		if len(got) != 1 || got[0] != (aheadLink{1, 20, "old"}) {
			t.Fatalf("a rename to %.20q asks %+v, want the old name alone", to, got)
		}
	}
}
