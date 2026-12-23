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

// judge is what the two rules say about a unit of a Mac.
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
// refused. A write to a file is left to the rules that place it.
func TestServerRulesWithoutAnAnswer(t *testing.T) {
	folder := [][]string{{"SET", "i9", mkAttr(typeDir, 6)}, {"HSET", "d6", "x", mkEntry(typeDir, 9)}}
	for _, c := range []struct {
		what, fail string
		refused    bool
		cmds       [][]string
	}{
		{"new folder", "", false, folder},
		{"new folder, its number unread", "GET", true, folder},
		{"new folder, the tree unread", "HGET", true, folder},
		{"new folder before its entry, the tree unread", "HGET", true, folder[:1]},
		{"entry of a folder, its number unread", "GET", true, [][]string{{"HSET", "d" + inoStr(TrashInode+1), "6-9-x", mkEntry(typeDir, 9)}}},
		{"write to a file, its number unread", "GET", false, [][]string{{"SET", "i9", mkAttr(typeFile, 6)}}},
		{"write to a known folder", "GET", false, [][]string{{"SET", "i6", mkAttr(typeDir, 5)}}},
		{"new file, the tree unread", "HGET", false, [][]string{{"SET", "i9", mkAttr(typeFile, 6)}, {"HSET", "d6", "x", mkEntry(typeFile, 9)}}},
	} {
		e, side := ruleEngine(2)
		side.fail = c.fail
		if d := judge(e, c.cmds...); (d != nil) != c.refused || d != nil && d.Reason != ReasonFilesOnly {
			t.Errorf("%s: %+v, want a refusal: %v", c.what, d, c.refused)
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
