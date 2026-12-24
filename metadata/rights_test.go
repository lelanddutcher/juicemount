package metadata

import (
	"context"
	"encoding/binary"
	"io/fs"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// attrWithRights is a file's or folder's attributes as juicefs stores them.
func attrWithRights(typ byte, perm uint16, size uint64) string {
	b := make([]byte, 71)
	binary.BigEndian.PutUint16(b[1:], uint16(typ)<<12|perm)
	binary.BigEndian.PutUint32(b[3:], 501)
	binary.BigEndian.PutUint64(b[23:], 1700000000)
	binary.BigEndian.PutUint64(b[35:], 1700000000)
	binary.BigEndian.PutUint32(b[47:], 1) // nlink
	binary.BigEndian.PutUint64(b[51:], size)
	binary.BigEndian.PutUint64(b[63:], 1) // parent
	return string(b)
}

func TestRightsOfAnAttribute(t *testing.T) {
	for _, c := range []struct {
		mode fs.FileMode
		typ  byte
		perm uint16
		want fs.FileMode
	}{
		{0o644, 1, 0o444, 0o444},
		{0o644, 1, 0o6755, 0o755},
		{0o755 | fs.ModeDir, 2, 0o1555, 0o555 | fs.ModeDir},
		{0o444, 1, 0, 0o444}, // not known
		{0o644 | fs.ModeSymlink, 3, 0o777, 0o644 | fs.ModeSymlink},
	} {
		if got := withRights(c.mode, []byte(attrWithRights(c.typ, c.perm, 1))); got != c.want {
			t.Errorf("%v with %o = %v, want %v", c.mode, c.perm, got, c.want)
		}
	}
	if got := withRights(0o644, []byte("short")); got != 0o644 {
		t.Errorf("a short attribute gave %v", got)
	}
}

// The mirror has the rights of the volume after a folder read, after an event of
// the attributes and after a client's question; what does not say them keeps them.
func TestMirrorHasTheRightsOfTheVolume(t *testing.T) {
	db := liveRedisOrSkip(t)
	ctx := context.Background()
	store, err := Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store, stopCh: make(chan struct{})}
	rc.rdb.Store(db)
	const folder, file, sub = 880001, 880002, 880003
	key := func(ino uint64) string { return "i" + strconv.FormatUint(ino, 10) }
	entry := func(typ byte, ino uint64) []byte { return binary.BigEndian.AppendUint64([]byte{typ}, ino) }
	clean := func() { db.Del(ctx, "d880001", key(folder), key(file), key(sub)) }
	clean()
	t.Cleanup(clean)
	db.HSet(ctx, "d880001", "clip.mov", entry(1, file), "sub", entry(2, sub))
	db.Set(ctx, key(file), attrWithRights(1, 0o444, 7), 0)
	db.Set(ctx, key(sub), attrWithRights(2, 0o555, 4096), 0)
	if err := store.Insert(MakeEntry("theirs", true, 4096, time.Unix(1700000000, 0), folder)); err != nil {
		t.Fatal(err)
	}
	want := func(when string, of, below fs.FileMode) {
		t.Helper()
		f, d := store.LookupByPath("theirs/clip.mov"), store.LookupByPath("theirs/sub")
		if f == nil || d == nil || f.Mode != of || d.Mode != below|fs.ModeDir {
			t.Fatalf("%s: the file is %+v and the folder %+v, want %v and %v", when, f, d, of, below)
		}
		var mode uint32
		if err := store.db.QueryRow(`SELECT mode FROM entries WHERE path='theirs/clip.mov'`).Scan(&mode); err != nil || fs.FileMode(mode) != of {
			t.Fatalf("%s: the stored mode is %o, %v", when, mode, err)
		}
	}
	generation, _, _ := rc.backendAdmission()
	read := func() {
		t.Helper()
		if err := rc.reconcileDirWithBackend(folder, generation); err != nil {
			t.Fatal(err)
		}
	}
	read()
	want("a new file", 0o444, 0o555)

	// Only the rights changed.
	db.Set(ctx, key(file), attrWithRights(1, 0o600, 7), 0)
	db.Set(ctx, key(sub), attrWithRights(2, 0o700, 4096), 0)
	read()
	want("a folder read", 0o600, 0o700)

	db.Set(ctx, key(file), attrWithRights(1, 0o444, 7), 0)
	db.Set(ctx, key(sub), attrWithRights(2, 0o555, 4096), 0)
	if retry, _, err := rc.reconcileFileAttrsOwned([]uint64{file, sub}, generation); err != nil || len(retry) != 0 {
		t.Fatalf("retry %v, %v", retry, err)
	}
	want("an event of the attributes", 0o444, 0o555)

	// With new content.
	db.Set(ctx, key(file), attrWithRights(1, 0o640, 9), 0)
	if _, _, err := rc.reconcileFileAttrsOwned([]uint64{file}, generation); err != nil {
		t.Fatal(err)
	}
	want("an event with new content", 0o640, 0o555)
	if f := store.LookupByPath("theirs/clip.mov"); f.Size != 9 {
		t.Fatalf("the size is %d", f.Size)
	}

	// A question, asked once; the feed brings the rest.
	db.Set(ctx, key(file), attrWithRights(1, 0o444, 9), 0)
	rc.AskRights(file)
	waitRights := func(of fs.FileMode) bool {
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if store.LookupByPath("theirs/clip.mov").Mode == of {
				return true
			}
		}
		return false
	}
	if !waitRights(0o444) {
		t.Fatal("the question brought nothing")
	}
	want("a question", 0o444, 0o555)
	rc.attrRetryWG.Wait()
	rc.AskRights(file)
	rc.rights.mu.Lock()
	if rc.rights.busy || len(rc.rights.next) != 0 {
		t.Error("the same file was asked for twice")
	}
	rc.rights.mu.Unlock()
	db.Set(ctx, key(file), attrWithRights(1, 0o600, 9), 0)
	rc.forgetRights() // a gap in the feed
	rc.AskRights(file)
	if !waitRights(0o600) {
		t.Fatal("after a gap the question brought nothing")
	}
	rc.attrRetryWG.Wait()

	// An event of another Mac has no rights in it.
	rc.applyEvent(MetadataEvent{Op: "update", Path: "theirs/clip.mov", Size: 11, Mtime: 1700000100, Inode: file})
	want("another Mac's event", 0o600, 0o555)
	rc.applyEvent(MetadataEvent{Op: "rename", OldPath: "theirs/clip.mov", Path: "theirs/cut.mov", Size: 11, Mtime: 1700000100, Inode: file})
	if f := store.LookupByPath("theirs/cut.mov"); f == nil || f.Mode != 0o600 {
		t.Fatalf("after a rename the file is %+v", f)
	}
}

// What changed here since the question wins, and so does a save that waits here.
func TestRightsDoNotOvertakeThisMac(t *testing.T) {
	store, err := Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store}
	insert := func(name string, ino uint64) *Entry {
		if err := store.Insert(MakeEntry(name, false, 5, time.Unix(1700000000, 0), ino)); err != nil {
			t.Fatal(err)
		}
		return store.LookupByPath(name).snapshot()
	}
	attr := []byte(attrWithRights(1, 0o444, 5))
	var seen []seenRights
	seen = sawRights(seen, insert("plain", 11), attr)
	seen = sawRights(seen, insert("changed", 12), attr)
	seen = sawRights(seen, insert("waits", 13), attr)
	seen = sawRights(seen, insert("in hand", 14), attr)
	seen = sawRights(seen, insert("._plain", 15), attr) // its rights are macOS's
	if err := store.UpdateMode("changed", 0o600); err != nil {
		t.Fatal(err)
	}
	probe := func(p string) bool { return p == "waits" }
	rc.SetUploadProbe(probe)
	owner := foregroundOwnerFunc(func(p string) bool { return p == "in hand" })
	store.foregroundOwner.Store(&owner)
	rc.takeRights(seen)
	for name, want := range map[string]fs.FileMode{"plain": 0o444, "changed": 0o600, "waits": 0o644, "in hand": 0o644, "._plain": 0o644} {
		if got := store.LookupByPath(name).Mode; got != want {
			t.Errorf("%q has %v, want %v", name, got, want)
		}
	}
}

// The full SCAN does not read the rights. A file whose size changed is written
// anew then, and keeps those that are known.
func TestScanKeepsTheRights(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	row := l.rc.store.LookupByPath("media/a.mov")
	if row == nil {
		t.Fatal("the lab has no media/a.mov")
	}
	l.rc.takeRights(sawRights(nil, row.snapshot(), []byte(attrWithRights(1, 0o444, 0))))
	l.tree.put(10, "a.mov", feedChild{inode: 11, size: 4321, mtime: 1700000999}) // no event
	if err := l.rc.syncMetadata(); err != nil {
		t.Fatal(err)
	}
	if e := l.rc.store.LookupByPath("media/a.mov"); e == nil || e.Size != 4321 || e.Mode != 0o444 {
		t.Errorf("after the SCAN the file is %+v", e)
	}
}

// A change of the rights during a cut of the feed is not lost: after it, a
// client's question is asked again.
func TestCutOfTheFeedForgetsTheQuestions(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.rc.rights.mu.Lock()
	l.rc.rights.asked = map[uint64]struct{}{4242: {}} // answered long ago
	l.rc.rights.mu.Unlock()
	l.srv.cut()
	l.wait("the question is forgotten", func() bool {
		l.rc.rights.mu.Lock()
		defer l.rc.rights.mu.Unlock()
		_, done := l.rc.rights.asked[4242]
		return !done
	})
}

// Rights belong to one file. A row that shows another file by now, or that is of
// another kind, does not get them and does not hand its own on.
func TestRightsStayWithTheirFile(t *testing.T) {
	store, err := Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store}
	at := time.Unix(1700000000, 0)

	// A listing that was read ahead of the database: its rows have no version.
	store.InsertToCache(MakeEntry("shot.mov", false, 5, at, 21))
	seen := sawRights(nil, store.LookupByPath("shot.mov").snapshot(), []byte(attrWithRights(1, 0o444, 5)))
	store.InsertToCache(MakeEntry("shot.mov", false, 5, at, 22))
	rc.takeRights(seen)
	if e := store.LookupByPath("shot.mov"); e.Inode != 22 || e.Mode != 0o644 {
		t.Errorf("the next file at the name is %d with %v", e.Inode, e.Mode)
	}

	row := func(name string, ino uint64, mode fs.FileMode) {
		t.Helper()
		e := MakeEntry(name, false, 5, at, ino)
		e.Mode = mode
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	event := func(ino uint64, name string) fs.FileMode {
		rc.applyEvent(MetadataEvent{Op: "update", Path: name, Size: 7, Mtime: at.Unix() + 100, Inode: ino})
		return store.LookupByPath(name).Mode
	}
	row("clip.mov", 31, 0o444)
	if got := event(31, "clip.mov"); got != 0o444 {
		t.Errorf("the same file has %v after an event", got)
	}
	if got := event(32, "clip.mov"); got != 0o644 {
		t.Errorf("a file that replaced a read-only one has %v", got)
	}
	row("link", 41, 0o777|fs.ModeSymlink)
	if got := event(41, "link"); got != 0o644 { // from a version that does not say what is a link
		t.Errorf("a thing of another kind handed on its rights: %v", got)
	}
}

// New rights are a change of the row: clients get the new attributes, and an answer
// from before does not overwrite what comes later.
func TestNewRightsAreAChangeOfTheRow(t *testing.T) {
	store, err := Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store}
	if err := store.Insert(MakeEntry("clip.mov", false, 5, time.Unix(1700000000, 0), 11)); err != nil {
		t.Fatal(err)
	}
	before := store.LookupByPath("clip.mov").snapshot()
	store.LookupByPath("clip.mov").CacheGetAttr([]byte("644"))
	saw := func(perm uint16) []seenRights { return sawRights(nil, before, []byte(attrWithRights(1, perm, 5))) }
	rc.takeRights(saw(0o444))
	now := store.LookupByPath("clip.mov")
	if now.Mode != 0o444 || now.CachedGetAttr() != nil {
		t.Errorf("mode %v, clients are told %q", now.Mode, now.CachedGetAttr())
	}
	if token, err := store.CaptureMirror("clip.mov"); err != nil || token == before.Version {
		t.Errorf("the row still has the version %+v, %v", token, err)
	}
	rc.takeRights(saw(0o600)) // of the same time as the first one
	if got := store.LookupByPath("clip.mov").Mode; got != 0o444 {
		t.Errorf("an older answer made it %v", got)
	}
}

// Redis did not answer: a client's question is asked again the next time, and the
// rights of a folder are read again by the feed.
func TestRightsAreAskedAgainAfterAFailure(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	store := l.rc.store
	dead := &RedisClient{store: store, stopCh: make(chan struct{})}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	defer client.Close()
	dead.rdb.Store(client)
	dead.AskRights(11)
	dead.attrRetryWG.Wait()
	dead.rights.mu.Lock()
	if _, asked := dead.rights.asked[11]; asked {
		t.Error("a question without an answer counts as asked")
	}
	dead.rights.mu.Unlock()
	generation, _, _ := dead.backendAdmission()
	if retry, _, err := dead.reconcileFileAttrsOwned([]uint64{10}, generation); err != nil || len(retry) != 1 || retry[0] != 10 {
		t.Errorf("folders to read again: %v, %v", retry, err)
	}
}

// The full SCAN finds another file at the name of a read-only one.
func TestScanGivesNoRightsOfTheFormerFile(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	l.rc.takeRights(sawRights(nil, l.rc.store.LookupByPath("media/a.mov").snapshot(), []byte(attrWithRights(1, 0o444, 0))))
	l.tree.put(10, "a.mov", feedChild{inode: 77, size: 4321, mtime: 1700000999}) // no event
	if err := l.rc.syncMetadata(); err != nil {
		t.Fatal(err)
	}
	if e := l.rc.store.LookupByPath("media/a.mov"); e == nil || e.Inode != 77 || e.Mode != 0o644 {
		t.Errorf("after the SCAN the file is %+v", e)
	}
}
