package teamstest

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
	"github.com/redis/go-redis/v9"
)

var allModes = []respproxy.Mode{respproxy.ModePassthrough, respproxy.ModeObserve, respproxy.ModeEnforce}

// lastRefusal is the newest refusal in the proxy's stats.
func (e *env) lastRefusal() respproxy.DecisionLog {
	r := e.proxy.Stats.Snapshot().Recent
	if len(r) == 0 {
		return respproxy.DecisionLog{}
	}
	return r[len(r)-1]
}

// TestOnlyTheServerTakesTheBackupTurn: the record of the last backup is what
// every juicefs backup job reads first and writes before its dump. The server's
// logins write it; a client login is refused in every mode, by each command that
// can change it, and keeps the other attributes of the root folder.
func TestOnlyTheServerTakesTheBackupTurn(t *testing.T) {
	const old, now = "2026-01-02T03:04:05Z", "2026-01-02T09:04:05Z"
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, mode, nil)
			ctx := meta.Background()
			// As juicefs's Backup does it: inode 0, "create or replace".
			turn := func(who, at string) syscall.Errno {
				return e.client(who).SetXattr(ctx, 0, "lastBackup", []byte(at), meta.XattrCreateOrReplace)
			}
			record := func() string {
				var v []byte
				e.admin.GetXattr(ctx, 0, "lastBackup", &v)
				return string(v)
			}
			clients := []string{"mac-john", "farm1", "mgr1"}
			for _, who := range clients {
				if st := turn(who, now); st != syscall.EROFS || record() != "" {
					t.Errorf("%s takes the first turn: %v, record %q; want EROFS and none", who, st, record())
				}
				if r := e.lastRefusal(); r.Reason != respproxy.ReasonServerOnly || r.Principal != who || !strings.Contains(r.Detail, "backup turn") {
					t.Errorf("%s: the stats show %+v", who, r)
				}
			}
			for _, who := range []string{"bg1", "admin1"} {
				if st := turn(who, old); st != 0 || record() != old {
					t.Fatalf("%s takes the turn: %v, record %q", who, st, record())
				}
			}
			for _, who := range clients {
				if st := turn(who, now); st != syscall.EROFS || record() != old {
					t.Errorf("%s takes a later turn: %v, record %q; want EROFS and %q", who, st, record(), old)
				}
			}
			mac := e.client("mac-john")
			if st := mac.RemoveXattr(ctx, 0, "lastBackup"); st != syscall.EROFS || record() != old {
				t.Errorf("a client removes the record: %v, record %q", st, record())
			}
			if st := mac.SetXattr(ctx, meta.RootInode, "com.apple.FinderInfo", []byte("x"), meta.XattrCreateOrReplace); st != 0 {
				t.Errorf("another attribute of the root folder: %v", st)
			}
			if st := mac.RemoveXattr(ctx, meta.RootInode, "com.apple.FinderInfo"); st != 0 {
				t.Errorf("removing another attribute of the root folder: %v", st)
			}
			if st := mac.SetXattr(ctx, e.ino["/Clients/A/g.txt"], "lastBackup", []byte("x"), meta.XattrCreateOrReplace); st != 0 {
				t.Errorf("an attribute of that name on a user's file: %v", st)
			}
			raw := e.rawClient("mac-john")
			for _, c := range [][]any{
				{"HSET", "x1", "a", "1", "lastBackup", now}, {"HMSET", "x1", "lastBackup", now}, {"HSETNX", "x1", "lastBackup", now},
				{"HINCRBY", "x1", "lastBackup", 1}, {"HINCRBYFLOAT", "x1", "lastBackup", 1}, {"HDEL", "x1", "a", "lastBackup"},
				{"DEL", "x1"}, {"UNLINK", "x1"}, {"RENAME", "x5", "x1"}, {"COPY", "x5", "x1", "REPLACE"}, {"EXPIRE", "x1", 1},
				{"HEXPIRE", "x1", 1, "FIELDS", 1, "lastBackup"}, {"SET", "x1", "a"},
			} {
				if err := raw.Do(context.Background(), c...).Err(); err == nil || !strings.HasPrefix(err.Error(), "JMDENY SERVER_ONLY ") {
					t.Errorf("%v: %v, want JMDENY SERVER_ONLY", c, err)
				}
			}
			// Beside a write that the proxy cannot place, which passthrough and
			// observe only log.
			if _, err := raw.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.HSet(ctx, "x1", "lastBackup", now)
				p.Do(ctx, "RENAME", "d999999", "d999998")
				return nil
			}); err == nil || !strings.Contains(err.Error(), "SERVER_ONLY") {
				t.Errorf("beside a write that has no place: %v, want SERVER_ONLY", err)
			}
			if record() != old {
				t.Errorf("the record is %q, want %q", record(), old)
			}
		})
	}
}

// TestDerivativeFoldersHoldFilesOnly: in every mode a Mac login makes and
// deletes an asset's folder and works with files in it, and no folder gets into
// one or leaves the tree. The farm and the server's logins are not limited.
func TestDerivativeFoldersHoldFilesOnly(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) { derivativeFolders(t, mode) })
	}
}

func derivativeFolders(t *testing.T, mode respproxy.Mode) {
	e := newEnv(t, mode, nil)
	ctx := meta.Background()
	mac, farm := e.client("mac-john"), e.client("farm1")
	root, A := meta.Ino(meta.RootInode), e.ino["/Clients/A"]
	var ino meta.Ino
	var attr meta.Attr
	mkdir := func(m meta.Meta, parent meta.Ino, name string) (meta.Ino, syscall.Errno) {
		var n meta.Ino
		st := m.Mkdir(ctx, parent, name, 0o755, 0o022, 0, &n, &attr)
		return n, st
	}
	create := func(m meta.Meta, parent meta.Ino, name string) syscall.Errno {
		var n meta.Ino
		st := m.Create(ctx, parent, name, 0o644, 0o022, 0, &n, &attr)
		if st == 0 {
			m.Close(ctx, n)
		}
		return st
	}
	must := func(n meta.Ino, st syscall.Errno) meta.Ino {
		t.Helper()
		if st != 0 {
			t.Fatal(st)
		}
		return n
	}
	ok := func(what string, st syscall.Errno) {
		t.Helper()
		if st != 0 {
			t.Errorf("%s: %v, want success (%+v)", what, st, e.lastRefusal())
		}
	}
	refused := func(what string, st syscall.Errno) {
		t.Helper()
		if r := e.lastRefusal(); st != syscall.EROFS || r.Reason != respproxy.ReasonFilesOnly {
			t.Errorf("%s: %v, last refusal %q %q; want EROFS and FILES_ONLY", what, st, r.Reason, r.Detail)
		}
	}
	mv := func(m meta.Meta, from meta.Ino, a string, to meta.Ino, b string, flags uint32) syscall.Errno {
		return m.Rename(ctx, from, a, to, b, flags, &ino, &attr)
	}

	// A folder that is not the tree may not become it.
	must(mkdir(mac, A, "tree"))
	refused("a full folder becomes .juicemount", mv(mac, A, "tree", root, ".juicemount", 0))

	// A client is the first to write: it makes all three levels.
	system := must(mkdir(mac, root, ".juicemount"))
	refused("a folder becomes derivatives", mv(mac, A, "tree", system, "derivatives", 0))
	tree := must(mkdir(mac, system, "derivatives"))
	asset := must(mkdir(mac, tree, "101"))
	other := must(mkdir(mac, tree, "102"))

	// Files as before.
	ok("create a file", create(mac, asset, ".tmp-1-poster.jpg"))
	ok("rename it", mv(mac, asset, ".tmp-1-poster.jpg", asset, "poster.jpg", 0))
	ok("create a second file", create(mac, asset, "strip.jpg"))
	ok("exchange two files", mv(mac, asset, "poster.jpg", asset, "strip.jpg", meta.RenameExchange))
	ok("a file in from a project", mv(mac, A, "g.txt", asset, "g.txt", 0))
	ok("a file out to a project", mv(mac, asset, "g.txt", A, "g.txt", 0))
	ok("chmod the asset's folder", func() syscall.Errno {
		attr.Mode = 0o775
		return mac.SetAttr(ctx, asset, meta.SetAttrMode, 0, &attr)
	}())
	ok("delete a file", mac.Unlink(ctx, asset, "strip.jpg"))

	// No folder gets in.
	must(mkdir(mac, A, "mine"))
	_, st := mkdir(mac, asset, "sub")
	refused("create a folder", st)
	refused("move a folder in", mv(mac, A, "mine", asset, "poster.jpg.d", 0))
	refused("exchange a folder with a file", mv(mac, A, "mine", asset, "poster.jpg", meta.RenameExchange))
	refused("exchange a file with a folder", mv(mac, asset, "poster.jpg", A, "mine", meta.RenameExchange))
	refused("move a folder in as an asset", mv(mac, A, "mine", tree, "103", 0))
	refused("exchange an asset's folder with another", mv(mac, A, "mine", tree, "101", meta.RenameExchange))
	refused("move an asset's folder into another", mv(mac, tree, "102", asset, "102", 0))
	mine := e.lookup(A, "mine")
	raw := e.rawClient("mac-john")
	for what, entry := range map[string]string{"a folder's entry": "\x02", "an entry that calls a folder a file": "\x01"} {
		if err := raw.HSet(ctx, inoKey("d", asset), "raw", entry+be64(mine)).Err(); err == nil || !strings.HasPrefix(err.Error(), "JMDENY FILES_ONLY ") {
			t.Errorf("%s: %v, want JMDENY FILES_ONLY", what, err)
		}
	}
	folderAttr := e.rdb.Get(ctx, inoKey("i", mine)).Val()
	if _, err := raw.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, inoKey("i", mine), folderAttr, 0)
		p.HSet(ctx, inoKey("d", asset), "raw", "\x01"+be64(mine))
		return nil
	}); err == nil || !strings.Contains(err.Error(), "FILES_ONLY") {
		t.Errorf("a folder with an entry that calls it a file: %v, want FILES_ONLY", err)
	}
	must(mkdir(mac, A, "copied"))
	must(mkdir(mac, must(mkdir(mac, A, "copied2")), "inner"))
	var count, total uint64
	refused("clone an empty folder in", mac.Clone(ctx, A, e.lookup(A, "copied"), asset, "clone", 0, 0o022, &count, &total))
	refused("clone a folder as an asset", mac.Clone(ctx, A, e.lookup(A, "copied"), tree, "105", 0, 0o022, &count, &total))
	refused("clone a folder in", mac.Clone(ctx, A, e.lookup(A, "copied2"), asset, "clone", 0, 0o022, &count, &total))
	if st := mac.Rmdir(ctx, A, "copied"); st != 0 {
		t.Fatal(st)
	}
	if !e.exists(asset, "poster.jpg") || !e.exists(A, "mine") || e.exists(asset, "sub") || e.exists(asset, "clone") {
		t.Error("a refused change is in the volume")
	}

	// The tree stays in its place, and so do the assets' folders in it.
	refused("move an asset's folder out", mv(mac, tree, "102", A, "102", 0))
	for _, c := range []struct {
		dir  meta.Ino
		name string
	}{{system, "derivatives"}, {root, ".juicemount"}} {
		refused("move "+c.name+" out", mv(mac, c.dir, c.name, A, "gone", 0))
	}
	ok("rename an asset's folder", mv(mac, tree, "102", tree, "104", 0))
	ok("rename it back", mv(mac, tree, "104", tree, "102", 0))
	ok("delete an empty asset folder", mac.Rmdir(ctx, tree, "102"))

	// Out of the trash: back into the tree, and to no other place.
	trash, name := e.trashed(other)
	refused("restore an asset's folder elsewhere", mv(mac, trash, name, A, "102", 0))
	ok("restore an asset's folder", mv(mac, trash, name, tree, "102", 0))
	ok("delete a user's folder", mac.Rmdir(ctx, A, "mine"))
	trash, name = e.trashEntry(func(s string) bool { return strings.HasSuffix(s, "-mine") })
	refused("restore a user's folder into the tree", mv(mac, trash, name, asset, "mine", 0))

	// Folders outside the tree as before.
	n := must(mkdir(mac, A, "x"))
	must(mkdir(mac, n, "y"))
	ok("move a folder in a project", mv(mac, n, "y", A, "y", 0))
	must(mkdir(mac, system, "other"))

	// The farm and the server are not limited; what they made, a Mac deletes.
	for _, m := range []meta.Meta{farm, e.client("mgr1"), e.client("bg1"), e.client("admin1")} {
		sub, st := mkdir(m, asset, "made")
		ok("the server's login makes a folder", st)
		ok("the server's login moves a folder", mv(m, asset, "made", asset, "moved", 0))
		ok("a file in that folder", create(mac, sub, "f"))
		ok("a Mac deletes a file in it", mac.Unlink(ctx, sub, "f"))
		refused("a Mac renames that folder", mv(mac, asset, "moved", asset, "made", 0))
		ok("a Mac deletes it", mac.Rmdir(ctx, asset, "moved"))
	}
}

// TestDerivativeRuleFollowsTheTree: the rule holds for a tree that was deleted
// and made again while the proxy runs, also when other folders move in between.
func TestDerivativeRuleFollowsTheTree(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, mode, nil)
			ctx := meta.Background()
			mac, admin := e.client("mac-john"), e.client("admin1")
			A := e.ino["/Clients/A"]
			var ino, sub meta.Ino
			var attr meta.Attr
			do := func(st syscall.Errno) {
				t.Helper()
				if st != 0 {
					t.Fatal(st)
				}
			}
			mkdir := func(m meta.Meta, parent meta.Ino, name string) meta.Ino {
				t.Helper()
				do(m.Mkdir(ctx, parent, name, 0o777, 0, 0, &ino, &attr))
				return ino
			}
			mkdir(mac, A, "p")
			move := func() {
				t.Helper()
				do(mac.Rename(ctx, A, "p", A, "q", 0, &ino, &attr))
				do(mac.Rename(ctx, A, "q", A, "p", 0, &ino, &attr))
			}
			for range 3 {
				move()
				system := mkdir(mac, meta.RootInode, ".juicemount")
				tree := mkdir(mac, system, "derivatives")
				asset := mkdir(mac, tree, "101")
				move()
				if st := mac.Mkdir(ctx, asset, "sub", 0o777, 0, 0, &sub, &attr); st != syscall.EROFS {
					t.Errorf("a folder in the new tree: %v, want EROFS", st)
				}
				do(admin.Rmdir(ctx, tree, "101"))
				do(admin.Rmdir(ctx, system, "derivatives"))
				do(admin.Rmdir(ctx, meta.RootInode, ".juicemount"))
			}
		})
	}
}

// TestDerivativeRuleAtDepthOne: in a volume whose projects are the folders of
// the root, the rule holds as well, and it ends when the tree moves away.
func TestDerivativeRuleAtDepthOne(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := &env{volume: newVolume(t), mode: mode}
			e.rdb.HSet(context.Background(), respproxy.ConfigKey, "depth", 1)
			e.startProxy(nil)
			ctx := meta.Background()
			mac, admin := e.client("mac-john"), e.client("admin1")
			var ino meta.Ino
			var attr meta.Attr
			mkdir := func(m meta.Meta, parent meta.Ino, name string, want syscall.Errno) meta.Ino {
				t.Helper()
				if st := m.Mkdir(ctx, parent, name, 0o777, 0, 0, &ino, &attr); st != want {
					t.Errorf("mkdir %s: %v, want %v (%+v)", name, st, want, e.lastRefusal())
				}
				return ino
			}
			system := mkdir(mac, meta.RootInode, ".juicemount", 0)
			mkdir(mac, system, "before", 0) // the proxy looks for the tree: none yet
			tree := mkdir(mac, system, "derivatives", 0)
			asset := mkdir(mac, tree, "101", 0)
			mkdir(mac, asset, "sub", syscall.EROFS)
			if st := admin.Rename(ctx, system, "derivatives", e.lookup(system, "before"), "old", 0, &ino, &attr); st != 0 {
				t.Fatal(st)
			}
			mkdir(mac, asset, "sub", 0) // no derivative folder any more
			asset = mkdir(mac, mkdir(mac, system, "derivatives", 0), "101", 0)
			mkdir(mac, asset, "sub", syscall.EROFS)
		})
	}
}

// asKind is a stored inode record with another type and parent.
func asKind(record string, typ byte, parent meta.Ino) string {
	b := []byte(record)
	b[1] = typ<<4 | b[1]&0x0f
	binary.BigEndian.PutUint64(b[63:71], uint64(parent))
	return string(b)
}

// TestAnInodeKeepsItsKind: in every mode a folder stays a folder and a file
// stays a file, whatever a client writes. The derivative rule builds on it.
func TestAnInodeKeepsItsKind(t *testing.T) {
	const file, folder = 1, 2
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, mode, nil)
			ctx := meta.Background()
			mac, farm, raw := e.client("mac-john"), e.client("farm1"), e.rawClient("mac-john")
			A := e.ino["/Clients/A"]
			var attr meta.Attr
			mkdir := func(m meta.Meta, parent meta.Ino, name string) (n meta.Ino) {
				t.Helper()
				if st := m.Mkdir(ctx, parent, name, 0o777, 0, 0, &n, &attr); st != 0 {
					t.Fatalf("mkdir %s: %v (%+v)", name, st, e.lastRefusal())
				}
				return n
			}
			asset := mkdir(farm, mkdir(farm, mkdir(farm, meta.RootInode, ".juicemount"), "derivatives"), "101")
			dir, clip := mkdir(mac, A, "dir"), e.ino["/Clients/A/g.txt"]
			if st := mac.Link(ctx, clip, asset, "poster.jpg", &attr); st != 0 {
				t.Fatal(st)
			}
			get := func(n meta.Ino) string { return e.rdb.Get(ctx, inoKey("i", n)).Val() }
			dirRec, clipRec := get(dir), get(clip)
			dirAsFile, clipAsDir := asKind(dirRec, file, asset), asKind(clipRec, folder, A)
			ent := func(typ byte, n meta.Ino) string { return string([]byte{typ}) + be64(n) }
			set := func(n meta.Ino, rec string) []any { return []any{"SET", inoKey("i", n), rec} }
			for _, c := range []struct {
				what string
				cmds [][]any
			}{
				{"a folder comes in as a file", [][]any{{"HDEL", inoKey("d", A), "dir"}, {"HSET", inoKey("d", asset), "x", ent(file, dir)}, set(dir, dirAsFile)}},
				{"a folder's record says file", [][]any{set(dir, dirAsFile)}},
				{"a file with two names gets a third as a folder", [][]any{{"HSET", inoKey("d", A), "third", ent(folder, clip)}, set(clip, clipAsDir)}},
				{"a file's record says folder", [][]any{set(clip, clipAsDir)}},
				{"a longer record, as juicefs 1.4 writes it", [][]any{set(clip, clipAsDir+"\x01")}},
				{"a file's record says folder, then file", [][]any{set(clip, clipAsDir), {"SETNX", inoKey("i", clip), clipRec}}},
				{"an entry calls a file a folder", [][]any{{"HSET", inoKey("d", A), "third", ent(folder, clip)}}},
				{"an entry calls a new file a folder", [][]any{{"HSET", inoKey("d", A), "new", ent(folder, 900001)}, set(900001, asKind(clipRec, file, A))}},
				{"a part of a record", [][]any{{"SETRANGE", inoKey("i", clip), 1, "\x21"}}},
				{"two records at once", [][]any{{"MSET", inoKey("i", clip), clipAsDir, inoKey("i", dir), dirAsFile}}},
			} {
				_, err := raw.TxPipelined(ctx, func(p redis.Pipeliner) error {
					for _, a := range c.cmds {
						p.Do(ctx, a...)
					}
					return nil
				})
				if err == nil || !strings.Contains(err.Error(), "FILES_ONLY") {
					t.Errorf("%s: %v, want FILES_ONLY", c.what, err)
				}
			}
			if get(dir) != dirRec || get(clip) != clipRec {
				t.Error("a refused change is in the volume")
			}
			// Both as before; the records keep their kind.
			for n, rec := range map[meta.Ino]string{dir: dirRec, clip: clipRec} {
				if err := raw.Set(ctx, inoKey("i", n), rec, 0).Err(); err != nil {
					t.Errorf("a record of the same kind: %v", err)
				}
			}
			if st := mac.Unlink(ctx, asset, "poster.jpg"); st != 0 {
				t.Errorf("delete the second name: %v (%+v)", st, e.lastRefusal())
			}
			// A delete without the trash takes the record away.
			var tmp meta.Ino
			if st := mac.Create(ctx, A, "tmp", 0o666, 0, 0, &tmp, &attr); st != 0 {
				t.Fatal(st)
			}
			mac.Close(ctx, tmp)
			if st := mac.Unlink(ctx, A, "tmp", true); st != 0 || get(tmp) != "" {
				t.Errorf("delete a file without the trash: %v (%+v)", st, e.lastRefusal())
			}
		})
	}
}

// TestNumbersOfAReloadedVolume: after a load from a backup, a number can mean
// something else than the proxy remembers. That is no change of kind.
func TestNumbersOfAReloadedVolume(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, mode, nil)
			ctx := meta.Background()
			mac, raw := e.client("mac-john"), e.rawClient("mac-john")
			A := e.ino["/Clients/A"]
			var dir, file meta.Ino
			var attr meta.Attr
			if st := mac.Mkdir(ctx, A, "dir", 0o777, 0, 0, &dir, &attr); st != 0 {
				t.Fatal(st)
			}
			if st := mac.Create(ctx, A, "file", 0o666, 0, 0, &file, &attr); st != 0 {
				t.Fatal(st)
			}
			mac.Close(ctx, file)
			dirRec, fileRec := e.rdb.Get(ctx, inoKey("i", dir)).Val(), e.rdb.Get(ctx, inoKey("i", file)).Val()
			// The older volume has neither; both numbers are given out again.
			e.rdb.Del(ctx, inoKey("i", dir), inoKey("i", file))
			e.rdb.HDel(ctx, inoKey("d", A), "dir", "file")
			for _, c := range []struct {
				name string
				n    meta.Ino
				typ  byte
				rec  string
			}{{"new file", dir, 1, fileRec}, {"new folder", file, 2, dirRec}} {
				if _, err := raw.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.HSet(ctx, inoKey("d", A), c.name, string([]byte{c.typ})+be64(c.n))
					p.Set(ctx, inoKey("i", c.n), c.rec, 0)
					return nil
				}); err != nil && !strings.Contains(err.Error(), "UNKNOWN_KEY") || !e.exists(A, c.name) && mode != respproxy.ModeEnforce {
					t.Errorf("%s: %v (%+v)", c.name, err, e.lastRefusal())
				}
				if r := e.lastRefusal(); r.Reason == respproxy.ReasonFilesOnly {
					t.Errorf("%s: %+v", c.name, r)
				}
			}
			if st := mac.SetAttr(ctx, dir, meta.SetAttrMode, 0, &attr); st == syscall.EROFS {
				t.Errorf("a later write to the new file: %v (%+v)", st, e.lastRefusal())
			}
		})
	}
}

func be64(n meta.Ino) string { return string(binary.BigEndian.AppendUint64(nil, uint64(n))) }

func (e *env) lookup(parent meta.Ino, name string) meta.Ino {
	e.t.Helper()
	var n meta.Ino
	var attr meta.Attr
	if st := e.admin.Lookup(meta.Background(), parent, name, &n, &attr, false); st != 0 {
		e.t.Fatalf("lookup %s: %v", name, st)
	}
	return n
}

// trashed finds the trash entry of inode n.
func (e *env) trashed(n meta.Ino) (dir meta.Ino, name string) {
	e.t.Helper()
	return e.trashEntry(func(entry string) bool { return strings.Contains(entry, "-"+istr(n)+"-") })
}

func (e *env) trashEntry(match func(string) bool) (dir meta.Ino, name string) {
	e.t.Helper()
	var hours []*meta.Entry
	if st := e.admin.Readdir(meta.Background(), meta.TrashInode, 0, &hours); st != 0 {
		e.t.Fatal(st)
	}
	for _, h := range hours {
		if bytes.HasPrefix(h.Name, []byte(".")) {
			continue
		}
		for entry := range e.rdb.HGetAll(context.Background(), "d"+istr(h.Inode)).Val() {
			if match(entry) {
				return h.Inode, entry
			}
		}
	}
	e.t.Fatal("not in the trash")
	return 0, ""
}

// TestFolderNeverTakesTheFarmsName: a name that the farm removes is never a
// Mac's folder.
func TestFolderNeverTakesTheFarmsName(t *testing.T) {
	e := newEnv(t, respproxy.ModePassthrough, nil)
	ctx := meta.Background()
	mac, farm := e.client("mac-john"), e.client("farm1")
	var attr meta.Attr
	var ino, count = meta.Ino(0), uint64(0)
	dir := meta.Ino(meta.RootInode)
	for _, n := range []string{".juicemount", "derivatives", "101"} {
		if st := farm.Mkdir(ctx, dir, n, 0o777, 0, 0, &ino, &attr); st != 0 {
			t.Fatal(st)
		}
		dir = ino
	}
	lost, swapped := 0, 0
	A := e.ino["/Clients/A"]
	for range 100 {
		var folder, inner meta.Ino
		if st := mac.Mkdir(ctx, A, "y", 0o755, 0, 0, &folder, &attr); st != 0 && st != syscall.EEXIST {
			t.Fatal(st)
		} else if st == 0 {
			mac.Mkdir(ctx, folder, "inner", 0o755, 0, 0, &inner, &attr)
		}
		if st := farm.Create(ctx, dir, "x", 0o644, 0, 0, &ino, &attr); st != 0 {
			t.Fatal(st)
		}
		farm.Close(ctx, ino)
		if st := mac.Rename(ctx, A, "y", dir, "x", meta.RenameExchange, &ino, &attr); st == 0 {
			swapped++
		}
		farm.Remove(ctx, dir, "x", true, 1, &count)
		if !e.exists(A, "y") {
			lost++
		}
	}
	if lost != 0 || swapped != 0 {
		t.Fatalf("of 100 rounds the folder took the name in %d and was removed in %d, want 0 and 0", swapped, lost)
	}
}
