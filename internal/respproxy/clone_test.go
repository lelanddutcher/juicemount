package respproxy

import "testing"

func TestCloneBoundaries(t *testing.T) {
	create := []string{"SET", "i9", mkAttr(typeDir, 6)}
	add := []string{"ZADD", "detachedNodes", "123", "9"}
	entry := []string{"HSET", "d6", "branch", mkEntry(typeDir, 9)}
	parent := []string{"SET", "i6", mkAttr(typeDir, 5)}
	remove := []string{"ZREM", "detachedNodes", "9"}
	check := func(kind Kind, mode Mode, existing, marked bool, cmds ...[]string) *Denial {
		e, side := ruleEngine(2)
		if existing {
			side.kv["i9"] = mkAttr(typeDir, 6)
		}
		if marked {
			side.kv["detachedNodes 9"] = "123"
		}
		p := Principal{Name: "test", Kind: kind}
		u := scopeUnit(UnitTxn, 0, nil, cmds...)
		u.Mode = mode
		if d, _ := NewGuard(nil, nil).Check(p, u); d != nil {
			return d
		}
		v := e.Decide(p, u)
		v.Done(Outcome{})
		return v.Deny
	}
	for _, kind := range []Kind{KindBG, KindAdmin} {
		if d := check(kind, ModeEnforce, false, false, create, add); d != nil {
			t.Errorf("%s create: %v", kind, d)
		}
		if d := check(kind, ModeEnforce, true, true, entry, parent, remove); d != nil {
			t.Errorf("%s attach: %v", kind, d)
		}
		for _, tc := range []struct {
			name           string
			exists, marked bool
			cmds           [][]string
		}{
			{"no marker", false, false, [][]string{create}},
			{"other member", false, false, [][]string{create, {"ZADD", "detachedNodes", "123", "8"}}},
			{"trash", false, false, [][]string{{"SET", "i9", mkAttr(typeDir, TrashInode)}, add}},
			{"unknown parent", false, false, [][]string{{"SET", "i9", mkAttr(typeDir, 77)}, add}},
			{"missing membership", true, false, [][]string{entry, parent, remove}},
			{"different parent", true, true, [][]string{{"HSET", "d5", "branch", mkEntry(typeDir, 9)}, {"SET", "i5", mkAttr(typeDir, 1)}, remove}},
			{"wrong removal", true, true, [][]string{entry, parent, {"ZREM", "detachedNodes", "8"}}},
		} {
			if d := check(kind, ModeEnforce, tc.exists, tc.marked, tc.cmds...); d == nil {
				t.Errorf("%s allowed %s", kind, tc.name)
			}
		}
	}
	for _, kind := range []Kind{KindMac, KindManager, KindFarm} {
		for _, mode := range []Mode{ModeObserve, ModePassthrough, ModeEnforce} {
			for i, cmds := range [][][]string{{create, add}, {entry, parent, remove}} {
				if d := check(kind, mode, i == 1, i == 1, cmds...); d == nil || (d.Reason != ReasonBGOnly && d.Reason != ReasonServerOnly) {
					t.Errorf("%s %s marker %d: %v", kind, mode, i, d)
				}
			}
			for i, cmds := range [][][]string{{create}, {entry, parent}, {{"HSET", "d6", "branch", mkEntry(typeFile, 9)}}} {
				if d := check(kind, mode, i != 0, i != 0, cmds...); d == nil || !enforcedInEveryMode(d.Reason) {
					t.Errorf("%s %s unmarked %d: %v", kind, mode, i, d)
				}
			}
		}
	}
}

func TestCloneChildSharesFence(t *testing.T) {
	for _, history := range []bool{false, true} {
		e, side := ruleEngine(2)
		side.kv["d2 history"] = mkEntry(typeDir, 7)
		side.kv["i7"] = mkAttr(typeDir, 2)
		dir := uint64(6)
		if history {
			dir = 7
		}
		p := Principal{Name: "bg", Kind: KindBG}
		u := scopeUnit(UnitTxn, 0, nil, []string{"SET", "i9", mkAttr(typeFile, dir)}, []string{"HSET", "d" + inoStr(dir), "file", mkEntry(typeFile, 9)})
		if d, _ := NewGuard(nil, nil).Check(p, u); d != nil {
			t.Fatal(d)
		}
		v := e.Decide(p, u)
		shared := e.topo.TryRLock()
		if shared {
			e.topo.RUnlock()
		}
		v.Done(Outcome{})
		if v.Deny != nil || shared == history {
			t.Errorf("history=%v shared=%v denial=%v", history, shared, v.Deny)
		}
	}
}

// Exercise the wire decision as well as Redis state. Observe and passthrough
// may log a lease refusal and still commit the unit.
func TestCloneClientIsolation(t *testing.T) {
	for _, mode := range []Mode{ModePassthrough, ModeObserve, ModeEnforce} {
		t.Run(string(mode), func(t *testing.T) {
			r := startLeaseRig(t, mode)
			db := directLeaseView(t, r)
			ctx := ctx5(t)
			mac, mgr, bg := r.conn(t, "mac1"), r.conn(t, "mgr1"), r.conn(t, "bg1")
			n, _ := allocInodes(t, mac)
			n += 100 // skip the fixture inodes in the first allocation batch
			key := "i" + inoStr(n)
			attr := mkAttr(typeDir, 3)
			createDir := []string{"SET", key, attr}
			name := []string{"HSET", "d3", "tmp", mkEntry(typeDir, n)}
			refuse := func(rc *rawConn, cmds ...[]string) {
				t.Helper()
				mustDeny(t, txn(rc, cmds...), ReasonServerOnly, cmds[0][0]+" "+cmds[0][1])
			}
			refuse(mac, []string{"HSET", "d3", "alias", mkEntry(typeDir, 5)}, []string{"HSET", "d3", "junk", "x"})
			for _, cmd := range [][]string{
				{"MSET", key, attr}, {"MSETNX", key, attr}, {"SETEX", key, "60", attr}, {"PSETEX", key, "60000", attr}, {"GETSET", key, attr}, {"COPY", "i5", key},
			} {
				refuse(mgr, cmd)
			}
			refuse(mac, []string{"SET", key, attr + "123456789"})
			for _, last := range [][]string{{"HDEL", "d3", "tmp"}, {"HSET", "d3", "tmp", mkEntry(typeFile, 10)}, {"HSET", "d3", "extra", mkEntry(typeDir, n)}} {
				refuse(mac, createDir, name, last)
			}
			if db.Exists(ctx, key).Val() != 0 || db.HExists(ctx, "d3", "alias").Val() {
				t.Fatal("refused directory reached Redis")
			}
			// Stage a real root and child after the empty marker cache was used.
			mustOK(t, txn(bg, []string{"SET", "i90", attr}, []string{"ZADD", "detachedNodes", "1", "90"}), "stage")
			mustOK(t, txn(bg, []string{"SET", "i91", mkAttr(typeDir, 90)}, []string{"HSET", "d90", "child", mkEntry(typeDir, 91)}), "populate")
			for _, ino := range []string{"90", "91"} {
				refuse(mac, []string{"DEL", "i" + ino})
				refuse(mgr, []string{"SET", "i" + ino, attr})
				refuse(mac, []string{"HSET", "d" + ino, "extra", mkEntry(typeFile, 10)})
				if db.HExists(ctx, "d"+ino, "extra").Val() {
					t.Fatal("detached tree changed")
				}
			}
			mustOK(t, txn(bg, []string{"HSET", "d3", "branch", mkEntry(typeDir, 90)}, []string{"SET", "i3", mkAttr(typeDir, 2)}, []string{"ZREM", "detachedNodes", "90"}), "publish")
			mustOK(t, txn(mac, []string{"SET", "i91", mkAttr(typeDir, 90)}), "published child writable")
		})
	}
}

func TestCloneClientInodeRules(t *testing.T) {
	for _, kind := range []Kind{KindManager, KindFarm, KindWebDAV, KindMac} {
		for _, mode := range []Mode{ModePassthrough, ModeObserve, ModeEnforce} {
			e, side := ruleEngine(2)
			side.kv["i20"] = mkAttr(typeFile, 6)
			side.kv["i21"] = mkAttr(typeDir, 6)
			refuse := func(reason Reason, cmds ...[]string) {
				t.Helper()
				u := scopeUnit(UnitTxn, 0, nil, cmds...)
				u.Mode = mode
				for i, c := range u.Cmds {
					u.Project = append(u.Project, KeyWrite{Cmd: i, Key: c.Info.Keys[0], Raw: cmds[i][1]})
				}
				d := e.serverRules(Principal{Kind: kind}, u, analyzeUnit(u))
				if d == nil || d.Reason != reason {
					t.Fatalf("%s %s %s: got %v, want %s", kind, mode, cmds[0][1], d, reason)
				}
			}
			want := ReasonServerOnly
			if kind == KindMac {
				want = ReasonFilesOnly
			}
			refuse(want, []string{"SET", "i20", mkAttr(typeDir, 6)})
			refuse(want, []string{"SET", "i21", mkAttr(typeFile, 6)})
			side.kv["detachedNodes 9"] = "123"
			side.kv["i22"] = mkAttr(typeDir, 9)
			e.detached.Store(nil)
			refuse(ReasonServerOnly, []string{"SETNX", "i23", mkAttr(typeFile, 9)})
			refuse(ReasonServerOnly, []string{"SET", "i20", mkAttr(typeFile, 22)}, []string{"SETNX", "i20", mkAttr(typeFile, 6)})
		}
	}
	e, side := ruleEngine(2)
	side.fail = "ZRANGE"
	if d := judge(e, []string{"SET", "i20", mkAttr(typeFile, 6)}); d == nil || d.Reason != ReasonServerOnly {
		t.Fatalf("unreadable markers: %v", d)
	}
}

func TestClientDirectoryRefreshesStaleKind(t *testing.T) {
	e, side := ruleEngine(2)
	side.kv["i20"] = mkAttr(typeFile, 6)
	u := scopeUnit(UnitTxn, 0, nil, []string{"SET", "i20", side.kv["i20"]})
	u.Project = []KeyWrite{{Key: u.Cmds[0].Info.Keys[0], Raw: "i20"}}
	f := analyzeUnit(u)
	f.placements = map[uint64]placement{20: {exists: true, isDir: true}}
	if d := e.clientDirectories(u, f); d != nil || side.gets == 0 {
		t.Fatalf("stale directory placement: denial %v, reads %d", d, side.gets)
	}
}
