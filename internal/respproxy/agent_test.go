package respproxy

import (
	"fmt"
	"testing"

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
	for i := 0; i < 100; i++ {
		mustDeny(t, a.do("SET", "i11", mkAttr(typeFile, 4)), ReasonNotGranted, "outside project")
	}
	t.Log("100/100 outside-project writes refused")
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
