package teamstest

import (
	"path"
	"strings"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
	"github.com/redis/go-redis/v9"
)

func TestHistoryReadOnly(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, mode, nil)
			ctx := meta.Background()
			mac, bg := e.client("mac-john"), e.client("bg1")
			system := path.Dir(historypath.Dir)
			e.ino[system] = e.mustMkdir(mac, "/", path.Base(system))
			e.ino[historypath.Dir] = e.mustMkdir(bg, system, path.Base(historypath.Dir))
			root := e.ino[historypath.Dir]
			area := path.Join(historypath.Dir, "2")
			e.ino[area] = e.mustMkdir(bg, historypath.Dir, "2")
			dir := e.mustMkdir(bg, area, "edit")
			project := e.ino["/Clients/A"]
			var ino meta.Ino
			var attr meta.Attr
			must := func(st syscall.Errno) {
				t.Helper()
				if st != 0 {
					t.Fatalf("%v (last refusal %+v)", st, e.lastRefusal())
				}
			}
			var count, total uint64
			for _, who := range []string{"bg1", "admin1"} {
				m := e.client(who)
				// Promote from the trash, then restore via a temporary file in history.
				must(m.Create(ctx, project, who, 0o644, 0, 0, &ino, &attr))
				must(m.Close(ctx, ino))
				must(m.SetXattr(ctx, ino, "user.tag", []byte(who), 0))
				must(m.Unlink(ctx, project, who))
				trash, name := e.trashed(ino)
				must(m.Rename(ctx, trash, name, dir, who, 0, &ino, &attr))
				kept := e.lookup(dir, who)
				must(m.Clone(ctx, root, kept, root, ".restoring", meta.CLONE_MODE_PRESERVE_ATTR, 0, &count, &total))
				must(m.Rename(ctx, root, ".restoring", project, who, 0, &ino, &attr))
				if kept == e.lookup(project, who) || kept != e.lookup(dir, who) {
					t.Fatal("restore moved the original")
				}
				for _, file := range []meta.Ino{kept, e.lookup(project, who)} {
					var value []byte
					must(mac.GetXattr(ctx, file, "user.tag", &value))
					if string(value) != who {
						t.Fatalf("read %q, want %q", value, who)
					}
				}
			}
			kept := e.lookup(dir, "bg1")
			blocked := 0
			for range 100 {
				if mac.SetXattr(ctx, kept, "user.tag", []byte("changed"), 0) == syscall.EROFS && e.lastRefusal().Reason == respproxy.ReasonServerOnly {
					blocked++
				}
			}
			var tag []byte
			must(e.admin.GetXattr(ctx, kept, "user.tag", &tag))
			t.Logf("2 promotions, 2 restores, 4 reads, %d/100 direct changes refused, stored tag %q", blocked, tag)
			if blocked != 100 || string(tag) != "bg1" {
				t.Fatal("history writable")
			}
			refused := func(what string, st syscall.Errno) {
				t.Helper()
				if r := e.lastRefusal(); st != syscall.EROFS || r.Reason != respproxy.ReasonServerOnly {
					t.Errorf("%s: %v, last refusal %+v", what, st, r)
				}
			}
			for _, who := range []string{"farm1", "mgr1"} {
				refused(who, e.client(who).RemoveXattr(ctx, kept, "user.tag"))
			}
			source := e.ino["/Clients/A/g.txt"]
			refused("create", mac.Create(ctx, dir, "new", 0o644, 0, 0, &ino, &attr))
			refused("mkdir", mac.Mkdir(ctx, dir, "sub", 0o755, 0, 0, &ino, &attr))
			refused("truncate", mac.Truncate(ctx, kept, 0, 42, &attr, false))
			refused("chmod", mac.SetAttr(ctx, kept, meta.SetAttrMode, 0, &meta.Attr{Mode: 0o600}))
			refused("link in", mac.Link(ctx, source, dir, "new", &attr))
			refused("link out", mac.Link(ctx, kept, project, "new", &attr))
			refused("symlink", mac.Symlink(ctx, dir, "new", "target", &ino, &attr))
			refused("clone", mac.Clone(ctx, project, source, dir, "new", 0, 0, &count, &total))
			refused("rename in", mac.Rename(ctx, project, "g.txt", dir, "new", 0, &ino, &attr))
			refused("rename out", mac.Rename(ctx, dir, "bg1", project, "new", 0, &ino, &attr))
			refused("move folder out", mac.Rename(ctx, e.ino[area], "edit", project, "new", 0, &ino, &attr))
			refused("unlink", mac.Unlink(ctx, dir, "bg1"))
			raw := e.rawClient("mac-john")
			denied := func(err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "JMDENY SERVER_ONLY") {
					t.Errorf("want SERVER_ONLY, got %v", err)
				}
			}
			denied(raw.Del(ctx, inoKey("i", kept)).Err())
			denied(raw.Del(ctx, inoKey("c", kept)+"_0").Err())
			denied(raw.HDel(ctx, "d1", path.Base(system)).Err())
			denied(raw.HDel(ctx, inoKey("d", e.ino[system]), path.Base(historypath.Dir)).Err())
			denied(raw.HSet(ctx, inoKey("d", project), "alias", "\x01"+be64(kept)).Err())
			must(bg.Link(ctx, kept, project, "outside", &attr))
			refused("via live hard link", mac.SetXattr(ctx, e.lookup(project, "outside"), "user.tag", []byte("changed"), 0))
			denied(raw.HDel(ctx, inoKey("p", kept), istr(dir)).Err())
			_, err := raw.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.HSet(ctx, inoKey("x", source), "user.partial", "1")
				p.HSet(ctx, inoKey("x", kept), "user.tag", "changed")
				p.HDel(ctx, "d999999", "bad")
				return nil
			})
			denied(err)
			denied(raw.HIncrBy(ctx, "dirUsedSpace", istr(dir), 1).Err())
			must(e.admin.GetXattr(ctx, kept, "user.tag", &tag))
			if string(tag) != "bg1" || e.rdb.HExists(ctx, inoKey("x", source), "user.partial").Val() || e.lookup(dir, "bg1") != kept || e.exists(dir, "new") {
				t.Fatal("refused unit changed the volume")
			}
		})
	}
}

// Cache the missing path, then move it away and recreate it with a different
// inode. At depth one a path below .juicemount doesn't bump the grant epoch.
func TestHistoryPathChanges(t *testing.T) {
	e := &env{volume: newVolume(t), mode: respproxy.ModePassthrough}
	ctx := meta.Background()
	e.rdb.HSet(ctx, respproxy.ConfigKey, "depth", 1)
	e.startProxy(nil)
	mac, admin := e.client("mac-john"), e.client("admin1")
	system, name := path.Dir(historypath.Dir), path.Base(historypath.Dir)
	parent := e.mustMkdir(mac, "/", path.Base(system))
	e.ino[system] = parent
	var ino meta.Ino
	var attr meta.Attr
	if st := mac.Mkdir(ctx, parent, name, 0o755, 0, 0, &ino, &attr); st != syscall.EROFS || e.exists(parent, name) {
		t.Fatalf("client creates history: %v", st)
	}
	first := e.mustMkdir(admin, system, name)
	tag := func(n meta.Ino) syscall.Errno { return mac.SetXattr(ctx, n, "user.name", []byte("x"), 0) }
	if st := tag(first); st != syscall.EROFS {
		t.Fatalf("first tree: %v", st)
	}
	if st := admin.Rename(ctx, parent, name, parent, "moved", 0, &ino, &attr); st != 0 {
		t.Fatal(st)
	}
	if st := tag(first); st != 0 {
		t.Fatalf("moved tree: %v", st)
	}
	second := e.mustMkdir(admin, system, name)
	if st := tag(second); st != syscall.EROFS {
		t.Fatalf("second tree: %v", st)
	}
	e.mustMkdir(mac, system, "derivatives")
}
