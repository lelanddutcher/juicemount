package respproxy

import (
	"errors"
	"testing"
)

// fakeSide is a small Redis for the proxy's own reads: GET i<n> and HGET d<n>.
type fakeSide struct {
	kv   map[string]string // "i5", "d1 name"
	fail string            // this command gets no answer
	gets int               // GETs so far
}

func (s *fakeSide) Do(_ int, args ...[]byte) (Value, error) {
	if string(args[0]) == "ZRANGE" {
		v := Value{Type: '*'}
		if _, ok := s.kv["detachedNodes 9"]; ok {
			v.Elems = []Value{{Type: '$', Str: []byte("9")}}
		}
		return v, nil
	}
	key := string(args[1])
	if len(args) > 2 {
		key += " " + string(args[2])
	}
	if string(args[0]) == "GET" {
		s.gets++
	}
	if string(args[0]) == s.fail {
		return Value{}, errors.New("no answer")
	}
	v, ok := s.kv[key]
	return Value{Type: '$', Str: []byte(v), Null: !ok}, nil
}

// ruleEngine knows /.juicemount (2), derivatives (3), an asset's folder (4) and
// a project folder (6) in /Clients (5), each at the given project depth.
func ruleEngine(depth int) (*LeaseEngine, *fakeSide) {
	side := &fakeSide{kv: map[string]string{"d1 .juicemount": mkEntry(typeDir, 2), "d2 derivatives": mkEntry(typeDir, 3)}}
	e := NewLeaseEngine(LeaseConfig{Side: side, Logf: func(string, ...any) {}})
	e.anc = newAncestry(side, 0, depth, 100)
	e.anc.learnBootstrap([]unitEdge{{1, 2, true, ".juicemount"}, {2, 3, true, "derivatives"}, {3, 4, true, "101"}, {1, 5, true, "Clients"}, {5, 6, true, "A"}})
	return e, side
}

// judge is what the server rules say about a unit of a Mac.
func judge(e *LeaseEngine, cmds ...[]string) *Denial {
	u := &Unit{Kind: UnitTxn}
	for i, c := range cmds {
		info := Classify(strArgs(c...))
		u.Cmds = append(u.Cmds, Cmd{Args: strArgs(c...), Info: info})
		u.Project = append(u.Project, KeyWrite{Cmd: i, Key: info.Keys[0], Raw: c[1]})
	}
	return e.serverRules(Principal{Name: "m", Kind: KindMac}, u, analyzeUnit(u))
}

// TestServerRulesWithoutAnAnswer: a folder that the proxy cannot place is
// refused. If the history path is unreadable even file writes must fail.
func TestServerRulesWithoutAnAnswer(t *testing.T) {
	folder := [][]string{{"SET", "i9", mkAttr(typeDir, 6)}, {"HSET", "d6", "x", mkEntry(typeDir, 9)}}
	for _, c := range []struct {
		what, fail string
		want       Reason
		cmds       [][]string
	}{
		{"new folder", "", "", folder},
		{"new folder, its number unread", "GET", ReasonFilesOnly, folder},
		{"new folder, the tree unread", "HGET", ReasonFilesOnly, folder},
		{"new folder before its entry, the tree unread", "HGET", ReasonFilesOnly, folder[:1]},
		{"entry of a folder, its number unread", "GET", ReasonFilesOnly, [][]string{{"HSET", "d" + inoStr(TrashInode+1), "6-9-x", mkEntry(typeDir, 9)}}},
		{"write to a file, its number unread", "GET", "", [][]string{{"SET", "i9", mkAttr(typeFile, 6)}}},
		{"write to a known folder", "GET", "", [][]string{{"SET", "i6", mkAttr(typeDir, 5)}}},
		{"new file, the tree unread", "HGET", ReasonServerOnly, [][]string{{"SET", "i9", mkAttr(typeFile, 6)}, {"HSET", "d6", "x", mkEntry(typeFile, 9)}}},
	} {
		e, side := ruleEngine(2)
		side.fail = c.fail
		if d := judge(e, c.cmds...); d == nil && c.want != "" || d != nil && d.Reason != c.want {
			t.Errorf("%s: %+v, want reason %q", c.what, d, c.want)
		}
	}
}

// TestNewFolderWithAKnownNumber: the proxy remembers the number as a file from
// before the volume was loaded anew. A Mac makes an asset's folder with it.
func TestNewFolderWithAKnownNumber(t *testing.T) {
	e, side := ruleEngine(2)
	mkdir := [][]string{{"SET", "i9", mkAttr(typeDir, 3)}, {"HSET", "d3", "102", mkEntry(typeDir, 9)}}
	if d := judge(e, mkdir...); d != nil || side.gets != 1 {
		t.Errorf("a new number: %v, %d reads of it; want no refusal and 1", d, side.gets)
	}
	e.anc.cacheFile(9, 6, e.anc.tomb.now())
	if d := judge(e, mkdir...); d != nil {
		t.Errorf("a number that Redis does not have: %v (%s)", d, d.Detail)
	}
	side.kv["i9"] = mkAttr(typeFile, 6)
	if d := judge(e, mkdir...); d == nil || d.Reason != ReasonFilesOnly {
		t.Errorf("the number of a file: %v, want FILES_ONLY", d)
	}
	side.kv["i9"] = mkAttr(typeDir, 6)
	if d := judge(e, []string{"SET", "i9", mkAttr(typeDir, 6)}); d != nil {
		t.Errorf("a number that is a folder in Redis: %v (%s)", d, d.Detail)
	}
}

// TestDerivativeTreeIsReadAgain: a committed unit that makes one of the two
// folders is known at once, before anything else tells of the change.
func TestDerivativeTreeIsReadAgain(t *testing.T) {
	for _, depth := range []int{1, 2} {
		e, side := ruleEngine(depth)
		check := func(wantSystem, wantTree uint64) {
			t.Helper()
			if system, tree, err := e.derivativeTree(); system != wantSystem || tree != wantTree || err != nil {
				t.Errorf("depth %d: the folders are %d and %d (%v), want %d and %d", depth, system, tree, err, wantSystem, wantTree)
			}
		}
		check(2, 3)
		side.kv = map[string]string{"d1 .juicemount": mkEntry(typeDir, 12)}
		e.anc.learnCommitted(&unitFacts{edges: []unitEdge{{1, 12, true, ".juicemount"}}})
		check(12, 0)
		side.kv["d12 derivatives"] = mkEntry(typeDir, 13)
		e.anc.learnCommitted(&unitFacts{edges: []unitEdge{{12, 13, true, "derivatives"}}})
		check(12, 13)
	}
}

func TestHistoryAnchors(t *testing.T) {
	for _, depth := range []int{1, 2, 4} {
		e, side := ruleEngine(depth)
		side.kv["d2 history"] = mkEntry(typeDir, 7)
		side.kv["i7"] = mkAttr(typeDir, 2)
		side.kv["i8"] = mkAttr(typeDir, 7)
		side.kv["i9"] = mkAttr(typeFile, 8)
		for _, cmd := range [][]string{
			{"SET", "i9", mkAttr(typeFile, 6)},
			{"SET", "i10", mkAttr(typeDir, 8)},
			{"HINCRBY", "p10", "8", "1"},
			{"HSET", "d6", "alias", mkEntry(typeFile, 8)},
			{"HSET", "d2", "history", "bad entry"},
			{"DEL", "d8"}, {"DEL", "i2"}, {"DEL", "s9"},
			{"HDEL", "dirQuota", "8"},
		} {
			u := scopeUnit(UnitTxn, 0, nil, cmd)
			p := Principal{Name: "a", Kind: "agent"}
			if d, _ := NewGuard(nil, nil).Check(p, u); d != nil {
				t.Fatal(d)
			}
			if d := e.serverRules(p, u, analyzeUnit(u)); d == nil || d.Reason != ReasonServerOnly {
				t.Errorf("depth %d, %s %s: %v", depth, cmd[0], cmd[1], d)
			}
		}
		if d := judge(e, []string{"SET", "i10", mkAttr(typeFile, 8)}, []string{"SETNX", "i10", mkAttr(typeFile, 6)}); d == nil || d.Reason != ReasonServerOnly {
			t.Errorf("detached file hidden by SETNX: %v", d)
		}
		if d := judge(e, []string{"HSET", "d6", "history", mkEntry(typeFile, 10)}, []string{"SET", "i10", mkAttr(typeFile, 6)}); d != nil {
			t.Errorf("unrelated history name: %v", d)
		}
		side.fail = "GET"
		if d := judge(e, []string{"HDEL", "x11", "user.name"}); d == nil || d.Reason != ReasonServerOnly {
			t.Errorf("unreadable placement: %v", d)
		}
	}
}

// A client with an open file may still address the old number. No client
// decision may run between the server's admission and its commit reply.
func TestHistoryPromotionFence(t *testing.T) {
	e, side := ruleEngine(2)
	side.kv["d2 history"] = mkEntry(typeDir, 7)
	side.kv["i7"] = mkAttr(typeDir, 2)
	side.kv["i9"] = mkAttr(typeFile, 6)
	side.kv["d6 old"] = mkEntry(typeFile, 9)
	write := []string{"HSET", "x9", "user.tag", "change"}
	if d := judge(e, write); d != nil {
		t.Fatal(d)
	}
	p := Principal{Name: "bg", Kind: KindBG}
	u := scopeUnit(UnitTxn, 0, nil, []string{"HDEL", "d6", "old"},
		[]string{"HSET", "d7", "saved", mkEntry(typeFile, 9)},
		[]string{"SET", "i9", mkAttr(typeFile, 7)})
	if d, _ := NewGuard(nil, nil).Check(p, u); d != nil {
		t.Fatal(d)
	}
	v := e.Decide(p, u)
	if v.Deny != nil {
		v.Done(Outcome{})
		t.Fatal(v.Deny)
	}
	if e.topo.TryRLock() {
		e.topo.RUnlock()
		t.Error("client may commit against the old placement")
	}
	side.kv["i9"] = mkAttr(typeFile, 7)
	v.Done(Outcome{Committed: true})
	if d := judge(e, write); d == nil || d.Reason != ReasonServerOnly {
		t.Fatalf("old number after promotion: %v", d)
	}
}

// CleanupTrashBefore unlinks files directly in the hourly directory and
// recursively under trashed folders. Those folders have ordinary inode
// numbers: their HDEL and the new trash entry both reach Decide.
func TestHistoryCleanupSharesFence(t *testing.T) {
	hour := uint64(TrashInode + 1)
	for _, tc := range []struct {
		name   string
		kind   Kind
		parent uint64
		cmds   [][]string
	}{
		{"hourly", KindBG, hour, [][]string{{"HDEL", "d" + inoStr(hour), "6-9-file"}, {"DEL", "i9"}}},
		{"nested", KindBG, 8, [][]string{{"HDEL", "d8", "file"}, {"HSET", "d" + inoStr(hour+1), "8-9-file", mkEntry(typeFile, 9)}, {"SET", "i9", mkAttr(typeFile, hour+1)}}},
		{"admin", KindAdmin, 8, [][]string{{"HDEL", "d8", "file"}, {"DEL", "i9"}}},
		{"unrelated name", KindMac, 6, [][]string{{"HDEL", "d6", "history"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, side := ruleEngine(2)
			side.kv["d2 history"] = mkEntry(typeDir, 7)
			side.kv["i8"] = mkAttr(typeDir, hour)
			side.kv["i9"] = mkAttr(typeFile, tc.parent)
			side.kv[tc.cmds[0][1]+" "+tc.cmds[0][2]] = mkEntry(typeFile, 9)
			dirs, err := e.historyDirs()
			if err != nil {
				t.Fatal(err)
			}
			u := scopeUnit(UnitTxn, 0, nil, tc.cmds...)
			u.Mode = ModePassthrough
			p := Principal{Name: "p", Kind: tc.kind}
			if d, _ := NewGuard(nil, nil).Check(p, u); d != nil {
				t.Fatal(d)
			}
			v := e.Decide(p, u)
			if v.Deny != nil {
				v.Done(Outcome{})
				t.Fatal(v.Deny)
			}
			if e.topo.TryRLock() {
				e.topo.RUnlock()
			} else {
				t.Error("removal blocks unrelated writes")
			}
			v.Done(Outcome{Committed: true})
			if e.history.Load() != dirs {
				t.Error("unrelated removal evicted history")
			}
		})
	}
}
