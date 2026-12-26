package respproxy

// A rename on a far link (juicefs patch 0046) reaches the proxy in new forms:
// every WATCH and read of a rename in one pipeline, a pipeline of HGET and MGET
// that is asked ahead of the kernel, and the path script. Nothing that writes
// changed: the commands between MULTI and EXEC are those of before. This runs
// the vendored JuiceFS meta client through the real proxy on Redis in enforce
// mode, as a Mac that holds project A (3): none of the forms may be refused,
// and a rename that the Mac has no right to stays refused with them.

import (
	"context"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
)

type renameAheadClient interface {
	JMAskAhead(ctx meta.Context, links []meta.JMAheadLink) (int, syscall.Errno)
	JMRenameGuess(parentSrc meta.Ino, nameSrc string, src meta.Ino, parentDst meta.Ino, nameDst string, dst meta.Ino, dstDir bool)
}

func TestRenameAheadFormsPassTheProxy(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	mctx := meta.Background()
	mac := scopeClient(t, r, "mac1", nil)
	if err := mac.NewSession(true); err != nil { // as a mount: it loads the two read-only scripts
		t.Fatalf("session: %v", err)
	}
	ahead, ok := mac.(renameAheadClient)
	if !ok {
		t.Fatal("the meta client has no rename guesses (juicefs patch 0046)")
	}
	at := func(dir uint64, name string) uint64 {
		t.Helper()
		v, err := db.HGet(ctx, "d"+inoStr(dir), name).Bytes()
		if err != nil {
			return 0
		}
		ino, _ := entryInode(v)
		return ino
	}
	create := func(name string) meta.Ino {
		t.Helper()
		var ino meta.Ino
		var attr meta.Attr
		if st := mac.Create(mctx, 3, name, 0644, 0, 0, &ino, &attr); st != 0 {
			t.Fatalf("create %s: %v", name, st)
		}
		return ino
	}
	rename := func(ps meta.Ino, ns string, pd meta.Ino, nd string, src, dst meta.Ino, dstDir bool) syscall.Errno {
		var ino meta.Ino
		var attr meta.Attr
		ahead.JMRenameGuess(ps, ns, src, pd, nd, dst, dstDir)
		return mac.Rename(mctx, ps, ns, pd, nd, 0, &ino, &attr)
	}
	a, old, victim := create("a"), create("old"), create("victim")
	var folder meta.Ino
	var fattr meta.Attr
	if st := mac.Mkdir(mctx, 3, "folder", 0755, 0, 0, &folder, &fattr); st != 0 {
		t.Fatalf("mkdir: %v", st)
	}

	// Each kind, with the right guess: one pipeline of WATCH and reads, EXEC.
	for _, c := range []struct {
		what     string
		ps       meta.Ino
		ns       string
		pd       meta.Ino
		nd       string
		src, dst meta.Ino
	}{
		{"a free name", 3, "a", 3, "b", a, 0},
		{"over a file", 3, "old", 3, "victim", old, victim},
		{"into another folder", 3, "b", 5, "b", a, 0},
		{"a folder", 3, "folder", 3, "folder2", folder, 0},
	} {
		if st := rename(c.ps, c.ns, c.pd, c.nd, c.src, c.dst, false); st != 0 {
			t.Fatalf("rename (%s): %v", c.what, st)
		}
		if got := at(uint64(c.pd), c.nd); got != uint64(c.src) {
			t.Fatalf("rename (%s): the new name has inode %d, want %d", c.what, got, c.src)
		}
		noRefusals(t, r, "mac1", "rename with a guess ("+c.what+")")
	}
	// A wrong guess, which watches the keys of a file that is not part of the
	// rename (here one of another project), is no reason for a refusal either.
	if st := rename(3, "victim", 3, "victim2", 11, 0, false); st != 0 || at(3, "victim2") != uint64(old) {
		t.Fatalf("rename with a wrong guess: %v", st)
	}
	noRefusals(t, r, "mac1", "rename with a wrong guess")

	// Asked ahead: the folders of the path and both names, then the lookups
	// and the rename that the kernel would send.
	kept, st := ahead.JMAskAhead(mctx, []meta.JMAheadLink{
		{Parent: 1, Name: "Projects", Expect: 2}, {Parent: 2, Name: "A", Expect: 3},
		{Parent: 3, Name: "victim2", Expect: old}, {Parent: 3, Name: "victim3", Expect: 0},
	})
	if st != 0 || kept == 0 {
		t.Fatalf("ask ahead: %v, kept %d", st, kept)
	}
	var ino meta.Ino
	var attr meta.Attr
	if st := mac.Lookup(mctx, 3, "victim2", &ino, &attr, true); st != 0 || ino != old {
		t.Fatalf("lookup after ask ahead: %v, inode %d", st, ino)
	}
	if st := mac.Rename(mctx, 3, "victim2", 3, "victim3", 0, &ino, &attr); st != 0 || at(3, "victim3") != uint64(old) {
		t.Fatalf("rename after ask ahead: %v", st)
	}
	noRefusals(t, r, "mac1", "ask ahead, then a rename")

	// The whole path in one round trip.
	if st := mac.Resolve(mctx, 1, "Projects/A/sub/b", &ino, &attr); st != 0 || ino != a {
		t.Fatalf("resolve: %v, inode %d, want %d", st, ino, a)
	}
	noRefusals(t, r, "mac1", "resolve")

	// Rights are as before: project B (4) belongs to mac2. With a guess the
	// rename into it is refused all the same, and nothing moved.
	if st := rename(3, "victim3", 4, "stolen", old, 0, false); st == 0 {
		t.Fatal("a rename into a project of another Mac passed with a guess")
	}
	if at(3, "victim3") != uint64(old) || at(4, "stolen") != 0 {
		t.Fatal("a refused rename changed a name")
	}
	// And over a file of project B, guessed right.
	if st := rename(3, "victim3", 4, "g", old, 11, false); st == 0 {
		t.Fatal("a rename over a file of another Mac's project passed with a guess")
	}
	if at(4, "g") != 11 {
		t.Fatal("a refused rename replaced a file of another project")
	}
}
