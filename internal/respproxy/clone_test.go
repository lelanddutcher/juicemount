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
