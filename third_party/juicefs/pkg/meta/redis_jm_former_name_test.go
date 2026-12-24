/*
 * JuiceMount-owned test (patch 0045). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"syscall"
	"testing"

	"github.com/redis/go-redis/v9"
)

type hideTest struct {
	*testing.T
	m    *redisMeta
	wc   *writeCounter
	free *redis.Client // not counted
	dirs map[string]Ino
}

func newHideTest(t *testing.T) *hideTest {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	h := &hideTest{T: t, m: m, wc: wc, free: uncounted(m), dirs: map[string]Ino{}}
	t.Cleanup(func() { _ = h.free.Close() })
	for _, d := range []string{"film", "other"} {
		var ino Ino
		h.ok(m.Mkdir(Background(), RootInode, d, 0755, 0, 0, &ino, &Attr{}), "mkdir")
		h.dirs[d] = ino
	}
	return h
}

func (h *hideTest) ok(st syscall.Errno, what string) {
	h.Helper()
	if st != 0 {
		h.Fatalf("%s: %v", what, st)
	}
}

func (h *hideTest) file(dir, name string) Ino {
	h.Helper()
	var ino Ino
	h.ok(h.m.Mknod(Background(), h.dirs[dir], name, TypeFile, 0644, 0, 0, "", &ino, &Attr{}), "mknod "+name)
	return ino
}

// mv renames and returns the round trips and the HSET and HDEL calls it took.
func (h *hideTest) mv(fromDir, from, toDir, to string) (trips, hset, hdel int) {
	h.Helper()
	s0, d0 := h.calls()
	h.wc.n.Store(0)
	h.ok(h.m.doRename(Background(), h.dirs[fromDir], from, h.dirs[toDir], to, 0, new(Ino), new(Ino), &Attr{}, &Attr{}), "rename "+from)
	trips = int(h.wc.n.Load())
	s1, d1 := h.calls()
	return trips, s1 - s0, d1 - d0
}

func (h *hideTest) calls() (hset, hdel int) {
	h.Helper()
	info, err := h.free.Info(Background(), "commandstats").Result()
	if err != nil {
		h.Fatal(err)
	}
	for _, l := range strings.Split(info, "\r\n") {
		_, _ = fmt.Sscanf(l, "cmdstat_hset:calls=%d,", &hset)
		_, _ = fmt.Sscanf(l, "cmdstat_hdel:calls=%d,", &hdel)
	}
	return hset, hdel
}

func (h *hideTest) want(ino Ino, val string) {
	h.Helper()
	got, err := h.free.HGet(Background(), "x"+ino.String(), JMFormerNameAttr).Result()
	if err != nil && err != redis.Nil {
		h.Fatal(err)
	}
	if got != val {
		h.Errorf("former name %q, want %q", got, val)
	}
}

// The name goes into the transaction of the rename, in the bytes of the
// volume, and costs no round trip. An ordinary rename has no command more.
func TestJMFormerNameOfAHiddenFile(t *testing.T) {
	h := newHideTest(t)
	film := h.dirs["film"].String()
	// Something in the background can add a round trip, so the least counts.
	plain, least := 99, 99
	h.file("film", "plain0")
	for i := 0; i < 6; i++ {
		trips, sets, dels := h.mv("film", fmt.Sprint("plain", i), "film", fmt.Sprint("plain", i+1))
		if sets != 1 || dels != 1 {
			t.Errorf("an ordinary rename: %d HSET, %d HDEL", sets, dels)
		}
		plain = min(plain, trips)
	}
	for i, name := range []string{"shot.png", "cafe\u0301.prproj", "caf\u00e9.prproj", "caf\xe9.prproj", " a/b "[:2], strings.Repeat("n", MaxName)} {
		hidden := fmt.Sprintf(".nfs.%08X", 0x20051234+i)
		ino := h.file("film", name)
		trips, sets, dels := h.mv("film", name, "film", hidden)
		if sets != 2 || dels != 1 {
			t.Errorf("%q: %d HSET, %d HDEL", name, sets, dels)
		}
		least = min(least, trips)
		h.want(ino, film+"/"+name)
		// From one hidden name to another it stays.
		h.mv("film", hidden, "film", hidden+"0")
		h.want(ino, film+"/"+name)
	}
	if plain != 3 || least != plain {
		t.Errorf("%d round trips to a hidden name, %d to another one, want 3 and 3", least, plain)
	}
	ino := h.file("film", "linux.png")
	h.mv("film", "linux.png", "film", ".nfs00000000000a1b2c00000001")
	h.want(ino, film+"/linux.png")
	assertNoWatches(t, h.m)
}

func TestJMFormerNameIsNotWritten(t *testing.T) {
	h := newHideTest(t)
	for i, c := range []struct{ from, toDir, to string }{
		{"a.png", "other", ".nfs.00000001"}, // it would not count there
		{"._a.png", "film", ".nfs.00000002"},
		{".juicemount-streaming-7-a.png", "film", ".nfs.00000003"},
		{"b.png", "film", ".nfs"},
		{"c.png", "film", ".nfs.0000000g"},
		{"d.png", "film", "x.nfs.00000004"},
		{"e.png", "film", ".nfs.00000005~"},
	} {
		ino := h.file("film", c.from)
		if _, sets, dels := h.mv("film", c.from, c.toDir, c.to); sets != 1 || dels != 1 {
			t.Errorf("%d %s: %d HSET, %d HDEL", i, c.from, sets, dels)
		}
		h.want(ino, "")
	}
	// A folder, a link.
	var dir, link Ino
	h.ok(h.m.Mkdir(Background(), h.dirs["film"], "sub", 0755, 0, 0, &dir, &Attr{}), "mkdir")
	h.ok(h.m.Symlink(Background(), h.dirs["film"], "link.png", "a.png", &link, &Attr{}), "symlink")
	for name, ino := range map[string]Ino{"sub": dir, "link.png": link} {
		if _, sets, dels := h.mv("film", name, "film", ".nfs.6"+ino.String()); sets != 1 || dels != 1 {
			t.Errorf("%s: %d HSET, %d HDEL", name, sets, dels)
		}
		h.want(ino, "")
	}
	// A file with another name too: also what it had is taken off.
	ino := h.file("film", "two.png")
	h.ok(h.m.Link(Background(), ino, h.dirs["film"], "names.png", &Attr{}), "link")
	h.ok(h.m.SetXattr(Background(), ino, JMFormerNameAttr, []byte("1/old"), 0), "setxattr")
	h.mv("film", "two.png", "film", ".nfs.00000007")
	h.want(ino, "")
	// Once it has one name again, it is written.
	h.ok(h.m.Unlink(Background(), h.dirs["film"], "names.png"), "unlink")
	h.mv("film", ".nfs.00000007", "film", "one.png")
	h.mv("film", "one.png", "film", ".nfs.00000008")
	h.want(ino, h.dirs["film"].String()+"/one.png")
}

// A file that gets a normal name again loses the attribute, and nothing else:
// else a later hidden name could give it to the wrong file.
func TestJMFormerNameGoesWithANormalName(t *testing.T) {
	h := newHideTest(t)
	for i, to := range []struct{ dir, name string }{{"film", "a.png"}, {"film", "other.png"}, {"other", "a.png"}} {
		ino := h.file("film", "a.png")
		h.ok(h.m.SetXattr(Background(), ino, "user.tag", []byte("red"), 0), "setxattr")
		hidden := fmt.Sprintf(".nfs.%08X", i+1)
		h.mv("film", "a.png", "film", hidden)
		h.want(ino, h.dirs["film"].String()+"/a.png")
		if _, sets, dels := h.mv("film", hidden, to.dir, to.name); sets != 1 || dels != 2 {
			t.Errorf("%s: %d HSET, %d HDEL", to.name, sets, dels)
		}
		h.want(ino, "")
		if tag, _ := h.free.HGet(Background(), "x"+ino.String(), "user.tag").Result(); tag != "red" {
			t.Errorf("another attribute: %q", tag)
		}
		h.mv(to.dir, to.name, "film", fmt.Sprintf("done%d", i))
	}
}

// A hidden file that comes back from the trash with its name keeps it.
func TestJMFormerNameStaysInTheTrash(t *testing.T) {
	h := newHideTest(t)
	if err := h.m.Init(&Format{Name: "watchbatch", UUID: "watch-batch-test", BlockSize: 4096, TrashDays: 1}, true); err != nil {
		t.Fatal(err)
	}
	ino := h.file("film", "a.png")
	h.mv("film", "a.png", "film", ".nfs.00000001")
	h.ok(h.m.Unlink(Background(), h.dirs["film"], ".nfs.00000001"), "unlink")
	var attr Attr
	h.ok(h.m.doGetAttr(Background(), ino, &attr), "getattr")
	if !attr.Parent.IsTrash() {
		t.Fatalf("not in the trash: %+v", attr)
	}
	h.dirs["trash"] = attr.Parent
	want := h.dirs["film"].String() + "/a.png"
	h.want(ino, want)
	h.mv("trash", h.m.trashEntry(h.dirs["film"], ino, ".nfs.00000001"), "film", ".nfs.00000001")
	h.want(ino, want)
}

// A server that does not let this login write attributes: the rename is done
// all the same, and the program sees no error.
func TestJMFormerNameRefused(t *testing.T) {
	h := newHideTest(t)
	ctx := Background()
	if err := h.free.Do(ctx, "ACL", "SETUSER", "jmnoxattr", "reset", "on", ">pw", "~[^x]*", "&*", "+@all").Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.free.Do(ctx, "ACL", "DELUSER", "jmnoxattr") })
	opt := *h.free.Options()
	opt.Username, opt.Password = "jmnoxattr", "pw"
	h.m.rdb = redis.NewClient(&opt)
	before := jmNotesRefused.Load()
	for i := 0; i < 3; i++ {
		name, hidden := fmt.Sprintf("a%d.png", i), fmt.Sprintf(".nfs.%08X", i)
		ino := h.file("film", name)
		h.mv("film", name, "film", hidden)
		h.want(ino, "")
		var got Ino
		if st := h.m.doLookup(ctx, h.dirs["film"], hidden, &got, &Attr{}); st != 0 || got != ino {
			t.Errorf("%s: %d %v", hidden, got, st)
		}
	}
	if n := jmNotesRefused.Load() - before; n != 3 {
		t.Errorf("%d refusals counted, want 3", n)
	}
	// Any other error can come after the change: it is never tried again.
	for _, err := range []error{nil, redis.TxFailedErr, io.EOF, syscall.EIO, errors.New("ERR no"), errors.New("OOM command not allowed"),
		errors.New("NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call.")} {
		if jmNoteRefused(err) {
			t.Errorf("%v counts as a refusal", err)
		}
	}
}
