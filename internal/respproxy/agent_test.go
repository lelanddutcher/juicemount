package respproxy

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
)

func agentTable(t *testing.T, grants, projects string) *Principals {
	t.Helper()
	hash, err := HashPassword(passOf("mac1"), 1, 64, 1)
	if err != nil {
		t.Fatal(err)
	}
	ps, err := ParsePrincipals([]byte(fmt.Sprintf(`{"version":2,"people":[{"id":"editor","access":"granted","grants":%s}],
 "principals":[{"name":"mac1","kind":"agent","person":"editor","agent":"0123456789abcdef","agent_name":"Render",
 "projects":%s,"write_budget_bytes":4096,"argon2id":%q}]}`, grants, projects, hash)))
	if err != nil {
		t.Fatal(err)
	}
	return ps
}

func TestAgentWrites(t *testing.T) {
	dir := t.TempDir()
	w, err := auditlog.Open(dir, auditlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	const both = `["/Projects/A","/Projects/B"]`
	const onlyA = `["/Projects/A"]`
	ps := agentTable(t, both, onlyA)
	r := startLeaseRigP(t, ModeEnforce, func(c *Config) { c.Audit = w; c.Principals = ps })
	a := r.conn(t, "mac1")
	checkAgentShapes(t, r, a)
	mustDeny(t, a.do("SET", "i13", mkAttr(typeFile, 0)), ReasonNotGranted, "hard link spans projects")
	mustOK(t, a.do("SET", "i10", mkAttr(typeFile, 3)), "inside project")
	al := a.do("INCRBY", "nextchunk", "4096")
	if al.Type != ':' {
		t.Fatalf("allocation: %q", al.Str)
	}
	write := func(c *rawConn, id int64, size uint32) Value {
		return txn(c, []string{"RPUSH", "c10_0", mkSlice(uint64(id), size)}, []string{"SET", "i10", mkAttr(typeFile, 3)})
	}
	if v := write(a, al.Int, 4096); v.Type != '*' || v.Null || len(v.Elems) != 2 || v.Elems[0].Type != ':' {
		t.Fatalf("write: %+v", v)
	}
	b := r.conn(t, "mac1")
	mustDeny(t, write(b, al.Int-1, 1), Reason("WRITE_BUDGET"), "one byte over budget")
	if v := b.do("LLEN", "c10_0"); v.Int != 1 {
		t.Fatalf("chunk list: %+v", v)
	}
	t.Log("4096/4096 bytes committed, 1 additional byte refused across connections")
	r.tp.Auth.Swap(agentTable(t, onlyA, both))
	mustDeny(t, r.conn(t, "mac1").do("SET", "i11", mkAttr(typeFile, 4)), ReasonNotGranted, "outside owner grants")
	r.tp.Close()
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	page, err := auditlog.Query(dir, auditlog.Filter{}, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var intents, modified int
	for _, rec := range page.Records {
		switch rec.Type {
		case auditlog.TypeIntent:
			intents++
		case auditlog.TypeModified:
			modified++
			if rec.Inode != 10 || rec.Committed != 1 {
				t.Fatalf("modified: %+v", rec)
			}
		default:
			continue
		}
		if rec.Agent != "0123456789abcdef" || rec.AgentName != "Render" || rec.Person != "editor" || rec.Kind != "agent" {
			t.Fatalf("attribution: %+v", rec)
		}
	}
	if intents != 1 || modified != 1 {
		t.Fatalf("intent=%d modified=%d", intents, modified)
	}
	t.Log("1 intent and 1 modified record matched token ID, agent name and owner")
}

func TestAgentBudgetReservation(t *testing.T) {
	const projects = `["/Projects/A"]`
	ps := agentTable(t, projects, projects)
	w, err := auditlog.Open(t.TempDir(), auditlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	r := startLeaseRigP(t, ModeEnforce, func(c *Config) { c.Audit = w; c.Principals = ps })
	a, b := r.conn(t, "mac1"), r.conn(t, "mac1")
	al := a.do("INCRBY", "nextchunk", "4096")
	if al.Type != ':' {
		t.Fatalf("allocation: %q", al.Str)
	}
	write := func(c *rawConn, id int64) Value {
		return txn(c, []string{"RPUSH", "c10_0", mkSlice(uint64(id), 4096)}, []string{"SET", "i10", mkAttr(typeFile, 3)})
	}
	mustOK(t, a.do("WATCH", "i10"), "watch")
	mustOK(t, b.do("SET", "i10", mkAttr(typeFile, 3)), "break watch")
	if v := write(a, al.Int); !v.Null {
		t.Fatalf("expected aborted transaction: %+v", v)
	}
	results := make(chan Value, 2)
	go func() { results <- write(a, al.Int-1) }()
	go func() { results <- write(b, al.Int-2) }()
	x, y := <-results, <-results
	if isDeny(x, ReasonWriteBudget) {
		x, y = y, x
	}
	if x.Type != '*' || x.Null || len(x.Elems) != 2 || x.Elems[0].Type != ':' || !isDeny(y, ReasonWriteBudget) {
		t.Fatalf("concurrent results: %+v %+v", x, y)
	}
	t.Log("WATCH abort refunded, exactly 1 of 2 concurrent 4096-byte writes committed")
}

func TestAgentNeedsAuditAndScope(t *testing.T) {
	const projects = `["/Projects/A"]`
	ps := agentTable(t, projects, projects)
	r := startLeaseRigP(t, ModeEnforce, func(c *Config) { c.Principals = ps })
	mustDeny(t, r.conn(t, "mac1").do("SET", "i10", mkAttr(typeFile, 3)), ReasonAuditUnavailable, "audit disabled")
	r.tp.Auth.Swap(agentTable(t, `["/Projects/B"]`, projects))
	mustDeny(t, r.conn(t, "mac1").do("SET", "i10", mkAttr(typeFile, 3)), ReasonNotGranted, "empty intersection")
}

func checkAgentShapes(t *testing.T, r *leaseRig, a *rawConn) {
	db := direct2(redisAddr(t, true))
	defer db.Close()
	ctx := ctx5(t)
	trash := uint64(TrashInode + 1)
	pipe := db.Pipeline()
	pipe.HSet(ctx, "d1", ".juicemount", mkEntry(typeDir, 20))
	pipe.Set(ctx, "i20", mkAttr(typeDir, 1), 0)
	pipe.HSet(ctx, "d20", "history", mkEntry(typeDir, 21), "derivatives", mkEntry(typeDir, 22))
	for _, id := range []uint64{21, 22} {
		pipe.Set(ctx, "i"+inoStr(id), mkAttr(typeDir, 20), 0)
	}
	pipe.HSet(ctx, "d"+inoStr(trash), "4-23-old", mkEntry(typeFile, 23))
	pipe.Set(ctx, "i23", mkAttr(typeFile, trash), 0)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	id, _ := allocInodes(t, a)
	al := a.do("INCRBY", "nextchunk", "4096")
	if al.Type != ':' {
		t.Fatal("slice allocation failed")
	}
	cases := []struct {
		name string
		cmds [][]string
	}{
		{"rename in", [][]string{{"HDEL", "d4", "g"}, {"HSET", "d3", "g", mkEntry(typeFile, 11)}, {"SET", "i11", mkAttr(typeFile, 3)}}},
		{"rename out", [][]string{{"HDEL", "d3", "f"}, {"HSET", "d4", "f", mkEntry(typeFile, 10)}, {"SET", "i10", mkAttr(typeFile, 4)}}},
		{"create", [][]string{{"HSET", "d4", "new", mkEntry(typeFile, id)}, {"SET", "i" + inoStr(id), mkAttr(typeFile, 4)}}},
		{"delete", [][]string{{"HDEL", "d4", "g"}, {"DEL", "i11"}}},
		{"xattr", [][]string{{"HSET", "x11", "user.k", "v"}}},
		{"setattr", [][]string{{"SET", "i11", mkAttr(typeFile, 4)}}},
		{"chunk", [][]string{{"RPUSH", "c11_0", mkSlice(uint64(al.Int), 1024)}, {"SET", "i11", mkAttr(typeFile, 4)}}},
		{"trash restore", [][]string{{"HDEL", "d" + inoStr(trash), "4-23-old"}, {"HSET", "d3", "old", mkEntry(typeFile, 23)}, {"SET", "i23", mkAttr(typeFile, 3)}}},
		{"quota", [][]string{{"HSET", "dirQuotaUsedSpace", "4", "1"}}},
		{"history", [][]string{{"HSET", "x21", "user.k", "v"}}},
		{"derivatives", [][]string{{"HSET", "x22", "user.k", "v"}}},
		{"detached", [][]string{{"ZADD", "detachedNodes", "123", "4"}}},
	}
	for i := 0; i < 124; i++ {
		tc := cases[i%len(cases)]
		mode := ModeEnforce
		if i >= 100 {
			mode = ModeObserve
		}
		if i >= 112 {
			mode = ModePassthrough
		}
		r.tp.setMode(mode, "test")
		v := txn(a, tc.cmds...)
		want := ReasonNotGranted
		if tc.name == "detached" {
			want = ReasonBGOnly
		}
		if !isDeny(v, want) {
			t.Fatalf("%s %s: %+v", mode, tc.name, v)
		}
	}
	r.tp.setMode(ModeEnforce, "test")
	t.Log("12 shapes refused: 100/100 enforce, 12/12 observe, 12/12 passthrough")
}

func TestAgentSliceCharges(t *testing.T) {
	const projects = `["/Projects/A"]`
	ps := agentTable(t, projects, projects)
	w, err := auditlog.Open(t.TempDir(), auditlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	r := startLeaseRigP(t, ModeEnforce, func(c *Config) { c.Audit = w; c.Principals = ps })
	a := r.conn(t, "mac1")
	db := direct2(redisAddr(t, true))
	defer db.Close()
	ctx := ctx5(t)
	const counter = "jmlease:v1:agentbytes:0123456789abcdef"
	attr := []byte(mkAttr(typeFile, 3))
	binary.BigEndian.PutUint64(attr[51:59], 10<<30)
	if err := db.Set(ctx, "i10", attr, 0).Err(); err != nil {
		t.Fatal(err)
	}
	var trim [][]string
	for i := 0; i < 160; i++ {
		key := fmt.Sprintf("c10_%d", i)
		if err := db.RPush(ctx, key, mkSlice(uint64(i+1), 64<<20)).Err(); err != nil {
			t.Fatal(err)
		}
		trim = append(trim, []string{"RPUSHX", key, mkSlice(0, 64<<20)})
	}
	trim = append(trim, []string{"SET", "i10", mkAttr(typeFile, 3)})
	if v := txn(a, trim...); v.Type != '*' || len(v.Elems) != len(trim) {
		t.Fatalf("truncate: %q", v.Str)
	}
	if got, err := db.Get(ctx, "i10").Result(); err != nil || got != mkAttr(typeFile, 3) {
		t.Fatalf("truncate did not reset length: %v", err)
	}
	if n, err := db.Exists(ctx, counter).Result(); err != nil || n != 0 {
		t.Fatalf("hole charge: %d %v", n, err)
	}
	raw := []byte(mkSlice(1, 64<<20))
	binary.BigEndian.PutUint32(raw[20:], 1024)
	v := txn(a, []string{"RPUSH", "c12_0", string(raw)}, []string{"HINCRBY", "sliceRef", "k1_67108864", "1"}, []string{"SET", "i12", mkAttr(typeFile, 5)})
	if v.Type != '*' || len(v.Elems) != 3 || v.Elems[0].Type != ':' {
		t.Fatalf("partial copy: %+v", v)
	}
	if n, err := db.Get(ctx, counter).Int64(); err != nil || n != 1024 {
		t.Fatalf("copy charge: %d %v", n, err)
	}
	al := a.do("INCRBY", "nextchunk", "4096")
	if al.Type != ':' {
		t.Fatal("allocation failed")
	}
	fresh := []byte(mkSlice(uint64(al.Int), 3072))
	binary.BigEndian.PutUint32(fresh[20:], 512)
	v = txn(a, []string{"RPUSH", "c12_0", string(fresh)}, []string{"SET", "i12", mkAttr(typeFile, 5)})
	if v.Type != '*' || len(v.Elems) != 2 || v.Elems[0].Type != ':' {
		t.Fatalf("first use: %+v", v)
	}
	if n, err := db.Get(ctx, counter).Int64(); err != nil || n != 4096 {
		t.Fatalf("total after first use: %d %v", n, err)
	}
	t.Log("10 GiB truncate charged 0 bytes, 1 KiB copy charged 1024 bytes, first use charged all 3072 allocated bytes")
}

func TestAgentInvalidRows(t *testing.T) {
	hash, err := HashPassword("test-pass", 1, 64, 1)
	if err != nil {
		t.Fatal(err)
	}
	f := principalsFile{Version: 2, People: []PersonEntry{{ID: "owner", Access: AccessAll}}, Principals: []PrincipalEntry{{Name: "mac", Kind: KindMac, Argon2id: hash}}}
	for _, expiry := range []string{`"2030-01-01T00:00:00Z"`, `"bad"`, "null"} {
		f.Principals[0].ExpiresAt = json.RawMessage(expiry)
		body, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParsePrincipals(body); err == nil {
			t.Errorf("accepted expires_at %s on a Mac", expiry)
		}
	}
	f.Principals[0].ExpiresAt = nil
	for _, name := range []string{"valid", "expired", "badDate", "null", "wrongType", "orphan", "empty", "invalid", "badHash", "dup1", "dup2"} {
		e := PrincipalEntry{Name: name, Kind: KindAgent, Argon2id: hash, Agent: name, AgentName: name, Person: "owner", Projects: []string{"/Projects/A"}}
		switch name {
		case "expired":
			e.ExpiresAt = json.RawMessage(`"2000-01-01T00:00:00Z"`)
		case "badDate":
			e.ExpiresAt = json.RawMessage(`"tomorrow"`)
		case "null":
			e.ExpiresAt = json.RawMessage("null")
		case "wrongType":
			e.ExpiresAt = json.RawMessage("{}")
		case "orphan":
			e.Person = "gone"
		case "empty":
			e.Projects = nil
		case "invalid":
			e.Projects = []string{"/Projects/../B"}
		case "badHash":
			e.Argon2id = "bad"
		case "dup1", "dup2":
			e.Agent = "duplicate"
		}
		f.Principals = append(f.Principals, e)
	}
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	ps, err := ParsePrincipals(data)
	if err != nil {
		t.Fatal(err)
	}
	auth := NewAuthenticator(ps)
	for _, e := range f.Principals {
		_, result := auth.Authenticate("localhost", e.Name, "test-pass")
		if (result == AuthOK) != (e.Name == "valid" || e.Name == "mac") {
			t.Errorf("login %s: %v", e.Name, result)
		}
	}
}

// No command arrives to trigger the command-loop check on a subscribed or
// blocked transport. Its deadline must still retire the session.
func TestAgentIdleExpiry(t *testing.T) {
	ps := agentTable(t, `["/Projects/A"]`, `["/Projects/A"]`)
	rec := ps.byName["mac1"]
	now := time.Now()
	rec.expires = now.Add(50 * time.Millisecond)
	ps.byName["mac1"] = rec
	a := NewAuthenticator(ps)
	a.Now = func() time.Time { return now }
	ticket, result := a.authenticateTicket("localhost", "mac1", passOf("mac1"))
	server, client := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &conn{client: server, dead: make(chan struct{})}
	if result != AuthOK || !a.bind(c, ticket) {
		t.Fatal("bind failed")
	}
	defer a.unbind(c)
	select {
	case <-c.dead:
		if !c.revoked.Load() {
			t.Fatal("idle connection closed without expiry")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("idle connection survived expiry")
	}
}
